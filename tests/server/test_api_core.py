import json
import os
import sqlite3

import pytest

from tests.helpers import activity_def
from tests.http_helpers import ServerEnv
from workflow_fabric.client import FabricClient
from workflow_fabric.clock import ManualClock
from workflow_fabric.errors import Conflict, Forbidden, NotFound, Unauthorized, ValidationFailed


# ---- probes, identity, metrics --------------------------------------------------------------

def test_probes_need_no_token_and_report_state(server):
    anon = FabricClient(server.url)
    assert anon.health() == {"status": "ok"}
    r = anon.ready()
    assert r["status"] == "ready" and r["schema_version"] == 4


def test_whoami_reports_roles_and_permissions(server):
    me = server.admin.whoami()
    assert me["tenant"] is None and me["roles"] == ["platform_admin"] and "platform" in me["permissions"]
    viewer = server.tenant("acme", ("viewer",))
    me = viewer.whoami()
    assert me["tenant"] == "acme" and me["permissions"] == ["read"]


def test_metrics_need_the_metrics_permission_and_expose_http_and_engine_series(server):
    server.admin.list_tenants()
    text = server.admin.metrics()
    assert 'fabric_http_requests_total{method="GET",route="/v1/admin/tenants",status="200"}' in text
    assert "fabric_executions{status=\"running\"}" in text and "fabric_database_bytes" in text
    with pytest.raises(Forbidden):
        server.tenant("acme", ("tenant_admin",)).metrics()
    mon = FabricClient(server.url, server.admin.create_token(["metrics"], "prom", platform=True)["token"])
    assert "fabric_http_request_seconds_bucket" in mon.metrics()
    with pytest.raises(Unauthorized):
        FabricClient(server.url).metrics()


# ---- tenants -----------------------------------------------------------------------------------

def test_tenant_create_update_and_validation(server):
    t = server.admin.create_tenant("acme", name="Acme", weight=2.0, quotas={"max_running_executions": 5})
    assert t["weight"] == 2.0 and t["quotas"]["max_running_executions"] == 5
    with pytest.raises(Conflict):
        server.admin.create_tenant("acme")
    for bad in ("Bad Id", "", "x" * 60, "UPPER"):
        with pytest.raises(ValidationFailed):
            server.admin.create_tenant(bad)
    assert server.admin.update_tenant("acme", weight=3.0)["weight"] == 3.0
    with pytest.raises(ValidationFailed):
        server.admin.update_tenant("acme", quotas={"nope": 1})
    with pytest.raises(NotFound):
        server.admin.get_tenant("ghost")
    assert [x["id"] for x in server.admin.list_tenants()] == ["acme"]


def test_disabled_tenant_tokens_stop_working_immediately(server):
    c = server.tenant("acme")
    assert c.list_executions()["executions"] == []
    server.admin.update_tenant("acme", disabled=True)
    with pytest.raises(Unauthorized):
        c.list_executions()
    server.admin.update_tenant("acme", disabled=False)
    assert c.list_executions()["executions"] == []


# ---- tokens ----------------------------------------------------------------------------------------

def test_token_lifecycle_creation_listing_revocation(server):
    admin = server.tenant("acme")
    tok = admin.create_token(["operator"], "ci")
    assert tok["token"].startswith("fab_") and tok["tenant"] == "acme"
    op = FabricClient(server.url, tok["token"], retries=0)
    assert op.list_executions()["executions"] == []
    listed = admin.list_tokens()
    assert tok["id"] in [t["id"] for t in listed] and "token" not in json.dumps(listed)  # secrets are never listed
    admin.revoke_token(tok["id"])
    with pytest.raises(Unauthorized):
        op.list_executions()
    with pytest.raises(NotFound):
        admin.revoke_token(tok["id"] + "0")


def test_token_expiry_follows_the_clock():
    clock = ManualClock(1_800_000_000.0)
    env = ServerEnv(clock=clock)
    try:
        c = env.tenant("acme")
        short = FabricClient(env.url, c.create_token(["viewer"], "temp", ttl=60)["token"], retries=0)
        assert short.list_executions()
        clock.advance(61)
        with pytest.raises(Unauthorized):
            short.list_executions()
    finally:
        env.close()


def test_role_validation_blocks_privilege_escalation_through_token_creation(server):
    admin = server.tenant("acme")
    for roles in (["platform_admin"], ["metrics"], ["nonsense"], [], "tenant_admin", ["viewer", 3]):
        with pytest.raises(ValidationFailed):
            admin.create_token(roles, "x")
    with pytest.raises(ValidationFailed):
        server.admin.create_token(["tenant_admin"], "bad", tenant=None, platform=True)  # tenant roles need a tenant
    with pytest.raises(ValidationFailed):
        server.admin.create_token(["platform_admin"], "bad", tenant="acme", platform=True)
    with pytest.raises(NotFound):
        server.admin.create_token(["viewer"], "bad", tenant="ghost", platform=True)
    assert admin.create_token(["approver:underwriter"], "uw")["roles"] == ["approver:underwriter"]
    with pytest.raises(ValidationFailed):
        admin.create_token(["approver:bad name!"], "uw")


def test_bootstrap_token_is_idempotent_and_weak_tokens_are_refused(tmp_path):
    from workflow_fabric.server.app import App, JsonLog, ServerConfig
    from workflow_fabric.server import auth
    _, tok, _ = auth.new_token()
    path = str(tmp_path / "b.db")
    for _ in range(2):  # restart with the same environment token
        app = App(ServerConfig(path, port=0, admin_token=tok), log=JsonLog(open(os.devnull, "w"))).start()
        assert FabricClient(app.url, tok).whoami()["roles"] == ["platform_admin"]
        app.stop()
    with pytest.raises(ValidationFailed):
        App(ServerConfig(path, port=0, admin_token="short"), log=JsonLog(open(os.devnull, "w")))


# ---- definitions -------------------------------------------------------------------------------------------

def test_definitions_put_get_list_status_compare_validate(server):
    c = server.tenant("acme")
    d1 = activity_def("wf", 1)
    assert c.put_definition(d1)["created"] is True
    assert c.put_definition(d1)["created"] is False  # same body: idempotent
    with pytest.raises(Conflict):
        c.put_definition(activity_def("wf", 1, steps=[{"id": "b", "type": "activity", "activity": "other"}]))
    d2 = activity_def("wf", 2, steps=[{"id": "a", "type": "activity", "activity": "do.a"}, {"id": "b", "type": "activity", "activity": "do.b", "after": ["a"]}])
    c.put_definition(d2)
    assert c.get_definition("wf")["version"] == 2 and c.get_definition("wf", 1)["version"] == 1
    assert c.list_definitions() == [{"name": "wf", "versions": [{"version": 1, "status": "active"}, {"version": 2, "status": "active"}]}]
    c.set_definition_status("wf", 1, "deprecated")
    assert c.get_definition("wf", 1)["status"] == "deprecated"
    with pytest.raises(ValidationFailed):
        c.set_definition_status("wf", 1, "weird")
    with pytest.raises(NotFound):
        c.get_definition("missing")
    assert c.compare_definitions(d1, d2)
    ok = c.validate_definition(d2)
    assert ok["valid"] and ok["levels"] == [["a"], ["b"]]
    bad = c.validate_definition({"name": "x", "version": 1, "steps": [
        {"id": "a", "type": "activity", "activity": "t", "after": ["b"]}, {"id": "b", "type": "activity", "activity": "t", "after": ["a"]}]})
    assert not bad["valid"] and any("cycle" in p for p in bad["problems"])


def test_invalid_definition_is_a_400_with_every_problem_listed(server):
    c = server.tenant("acme")
    with pytest.raises(ValidationFailed) as ei:
        c.put_definition({"name": "x", "version": 1, "steps": [{"id": "a", "type": "nope"}]})
    assert ei.value.code == "invalid_definition" and ei.value.details["problems"]


def test_viewer_cannot_define_but_can_read(server):
    admin, viewer = server.tenant("acme"), server.tenant("acme", ("viewer",))
    admin.put_definition(activity_def("wf"))
    assert viewer.get_definition("wf")["name"] == "wf"
    with pytest.raises(Forbidden):
        viewer.put_definition(activity_def("wf2"))


# ---- protocol hygiene -------------------------------------------------------------------------------------------

def test_errors_are_json_with_request_ids_and_stable_codes(server):
    st, h, body = server.raw("GET", "/v1/nope", token=server.admin_token)
    assert st == 404 and body["error"]["code"] == "not_found" and h["x-request-id"] == body["error"]["request_id"]
    st, h, body = server.raw("DELETE", "/v1/executions", token=server.admin_token)
    assert st == 405 and h["allow"] == "GET, POST"
    st, h, body = server.raw("GET", "/v1/whoami", headers={"X-Request-Id": "my-trace-1"}, token=server.admin_token)
    assert st == 200 and h["x-request-id"] == "my-trace-1"
    st, h, _ = server.raw("GET", "/v1/whoami", headers={"X-Request-Id": "bad id with spaces"}, token=server.admin_token)
    assert h["x-request-id"] != "bad id with spaces" and len(h["x-request-id"]) == 32
    assert h["cache-control"] == "no-store" and h["x-content-type-options"] == "nosniff"


@pytest.mark.parametrize("raw_body", [b"{", b'{"a":1,"a":2}', b'{"a":NaN}', b'{"a":Infinity}', b"\xff\xfe", b"[" * 5000 + b"]" * 5000, b'"str"', b"[1]"])
def test_malformed_or_non_object_bodies_are_400_not_500(server, raw_body):
    c = server.tenant("acme")
    st, _, body = server.raw("POST", "/v1/executions", raw_body=raw_body, token=c.token, headers={"X-Fabric-Tenant": "acme"})
    assert st == 400 and body["error"]["code"] == "validation_failed"


def test_content_type_and_size_and_framing_rules(server):
    c = server.tenant("acme")
    st, _, _ = server.raw("POST", "/v1/executions", raw_body=b'{"workflow":"x"}', token=c.token, headers={"Content-Type": "text/plain"})
    assert st == 415
    big = b'{"workflow":"x","input":"' + b"a" * 3_000_000 + b'"}'
    st, _, body = server.raw("POST", "/v1/executions", raw_body=big, token=c.token)
    assert st == 413 and body["error"]["code"] == "payload_too_large"
    st, _, _ = server.raw("POST", "/v1/executions", raw_body=b"{}", token=c.token, headers={"Transfer-Encoding": "chunked"})
    assert st == 400
    st, _, _ = server.raw("POST", "/v1/executions", raw_body=b"{}", token=c.token, headers={"Content-Length": "abc"})
    assert st == 400


def test_ids_with_slashes_and_odd_characters_round_trip_through_the_url(server):
    c = server.tenant("acme")
    c.put_definition(activity_def("wf"))
    eid = "order/2026#a:b~c@d"
    out = c.start_execution("wf", None, execution_id=eid)
    assert out["id"] == eid
    assert c.describe(eid)["id"] == eid
    assert c.signal(eid, "go", {"x": 1}, dedupe_id="d1")["delivered"]
    assert [e["type"] for e in c.history(eid)].count("SignalReceived") == 1


# ---- audit ----------------------------------------------------------------------------------------------------------

def test_privileged_actions_are_audited_atomically_with_the_action(server):
    admin = server.tenant("acme")
    admin.put_definition(activity_def("wf"))
    eid = admin.start_execution("wf")["id"]
    admin.terminate(eid, "test")
    tok = admin.create_token(["viewer"], "v")
    admin.revoke_token(tok["id"])
    actions = [(e["action"], e["target"]) for e in admin.audit_log()]
    assert any(a == "definition.put" for a, _ in actions)
    assert ("execution.terminate", eid) in actions and ("token.create", tok["id"]) in actions and ("token.revoke", tok["id"]) in actions
    # a failing action leaves no audit row
    before = len(admin.audit_log(limit=1000))
    with pytest.raises(NotFound):
        admin.terminate("does-not-exist")
    assert len(admin.audit_log(limit=1000)) == before
    plat = [e["action"] for e in server.admin.audit_log(platform=True, limit=1000)]
    assert "tenant.create" in plat
    assert all(e["tenant"] == "acme" for e in admin.audit_log(limit=1000))  # tenants see only their own trail


# ---- backup and integrity ----------------------------------------------------------------------------------------------

def test_online_backup_is_a_consistent_openable_database(server):
    c = server.tenant("acme")
    c.put_definition(activity_def("wf"))
    c.start_execution("wf", execution_id="e1")
    out = server.admin.backup("snap1")
    assert out["bytes"] > 0 and os.path.dirname(out["path"]) == server.cfg.backup_dir
    conn = sqlite3.connect(out["path"])
    try:
        assert conn.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
        assert conn.execute("SELECT COUNT(*) FROM executions").fetchone()[0] == 1
    finally:
        conn.close()
    with pytest.raises(Conflict):
        server.admin.backup("snap1")
    for bad in ("../evil", "a/b", ".hidden", "x" * 200, "", "x.lock"):
        with pytest.raises(ValidationFailed):
            server.admin.backup(bad)
    assert server.admin.integrity() == {"problems": [], "database": []}


def test_backup_without_a_configured_directory_is_refused(tmp_path):
    env = ServerEnv(str(tmp_path), backup_dir=None)
    try:
        with pytest.raises(Conflict):
            env.admin.backup("x")
    finally:
        env.close()


def test_replies_are_not_held_back_by_nagle_and_delayed_ack(server):
    """Regression: headers and body are separate writes, and without TCP_NODELAY every reply on a kept-alive
    connection waited about 40 ms for the client's delayed ACK. The median of many sequential requests shows it."""
    import http.client
    import statistics
    import time
    conn = http.client.HTTPConnection(server.app.host, server.app.port, timeout=10)
    times = []
    for _ in range(40):
        t0 = time.perf_counter()
        conn.request("GET", "/healthz")
        r = conn.getresponse()
        r.read()
        times.append(time.perf_counter() - t0)
        assert r.status == 200
    conn.close()
    assert statistics.median(times) < 0.025, f"median {statistics.median(times) * 1000:.1f} ms"
