"""Security tests for the HTTP server: authentication, authorisation, tenant isolation, forgery, hostile input."""
import json
import os
import socket
import time

import pytest

from tests.helpers import activity_def
from tests.http_helpers import ServerEnv
from workflow_fabric.client import FabricClient
from workflow_fabric.clock import ManualClock
from workflow_fabric.core import signing
from workflow_fabric.errors import Forbidden, NotFound, Unauthorized
from workflow_fabric.server import auth

WF = {"name": "wf", "version": 1, "steps": [{"id": "a", "type": "activity", "activity": "x"}]}


def concrete(route):
    path = route.pattern
    for part in route.segs:
        if part.startswith("{"):
            path = path.replace(part, "1" if part == "{task_id}" else "x")
    return path


def all_routes(env):
    return env.app.router.routes


# ---- authentication ----------------------------------------------------------------------------------

def test_every_protected_route_rejects_a_missing_token_with_401(server):
    protected = [r for r in all_routes(server) if r.scope != "public"]
    assert len(protected) > 50
    for r in protected:
        st, hdrs, body = server.raw(r.method, concrete(r), {} if r.method != "GET" else None)
        assert st == 401, (r.method, r.pattern, st)
        assert hdrs["www-authenticate"].startswith("Bearer") and body["error"]["code"] == "unauthorized"


@pytest.mark.parametrize("header", ["", "Bearer", "Bearer ", "Basic abc", "bearer", "Token fab_x", "Bearer a b",
                                    "Bearer fab_000000000000_" + "A" * 42, "Bearer fab_000000000000_" + "A" * 44,
                                    "Bearer FAB_000000000000_" + "A" * 43, "Bearer fab_00000000000g_" + "A" * 43, "Bearer " + "A" * 600])
def test_malformed_credentials_are_401(server, header):
    st, _, body = server.raw("GET", "/v1/whoami", headers={"Authorization": header})
    assert st == 401 and body["error"]["message"] == "invalid or missing credentials"


def test_unknown_wrong_revoked_expired_and_disabled_all_look_identical():
    clock = ManualClock(1_800_000_000.0)
    env = ServerEnv(clock=clock)
    try:
        c = env.tenant("acme")
        good = c.create_token(["viewer"], "v", ttl=100)
        wrong_secret = good["token"][:-3] + ("AAA" if not good["token"].endswith("AAA") else "BBB")
        unknown = "fab_" + "0" * 12 + "_" + "A" * 43
        revoked = c.create_token(["viewer"], "r")
        c.revoke_token(revoked["id"])
        outcomes = set()
        for tok in (wrong_secret, unknown, revoked["token"]):
            st, _, body = env.raw("GET", "/v1/whoami", token=tok)
            outcomes.add((st, json.dumps(body["error"]["message"])))
        clock.advance(101)
        st, _, body = env.raw("GET", "/v1/whoami", token=good["token"])
        outcomes.add((st, json.dumps(body["error"]["message"])))
        assert outcomes == {(401, '"invalid or missing credentials"')}
    finally:
        env.close()


def test_repeated_bad_credentials_trigger_a_lockout_that_expires():
    clock = ManualClock(1_800_000_000.0)
    env = ServerEnv(clock=clock, auth_fail_limit=3, auth_fail_window=60.0)
    try:
        bad = "fab_" + "0" * 12 + "_" + "A" * 43
        assert [env.raw("GET", "/v1/whoami", token=bad)[0] for _ in range(3)] == [401, 401, 401]
        st, hdrs, body = env.raw("GET", "/v1/whoami", token=env.admin_token)  # even a valid token waits out the lockout
        assert st == 429 and body["error"]["code"] == "rate_limited" and int(hdrs["retry-after"]) >= 1
        assert env.raw("GET", "/healthz")[0] == 200  # probes stay reachable
        clock.advance(61)
        assert env.raw("GET", "/v1/whoami", token=env.admin_token)[0] == 200
    finally:
        env.close()


# ---- authorisation: the permission each route declares is the permission that is enforced ------------------------------------

ROLES = [["viewer"], ["operator"], ["tenant_admin"], ["worker"], ["approver:underwriter"]]


@pytest.mark.parametrize("roles", ROLES, ids=lambda r: r[0])
def test_tenant_token_roles_match_the_declared_route_permissions(server, roles):
    c = server.tenant("acme", tuple(roles))
    have = auth.perms_for(frozenset(roles))
    checked = 0
    for r in all_routes(server):
        if r.scope == "public" or r.pattern == "/metrics":
            continue
        body = {} if r.method in ("POST", "PUT", "PATCH") else None
        st, _, resp = server.raw(r.method, concrete(r), body, token=c.token)
        allowed = r.perm is None or r.perm in have
        if allowed:
            assert st != 403 and st != 401, (roles, r.method, r.pattern, st, resp)
        else:
            assert st == 403, (roles, r.method, r.pattern, st)
        checked += 1
    assert checked > 50


def test_platform_routes_are_closed_to_every_tenant_role_and_tenant_routes_need_a_tenant(server):
    for roles in (["tenant_admin"], ["operator"], ["worker"]):
        c = server.tenant("acme", tuple(roles))
        for path in ("/v1/admin/tenants", "/v1/admin/tokens", "/v1/admin/integrity", "/v1/admin/stats", "/v1/admin/audit"):
            assert server.raw("GET", path, token=c.token)[0] == 403
        assert server.raw("POST", "/v1/admin/backup", {"name": "x"}, token=c.token)[0] == 403
    # a platform token must say which tenant it acts in, and cannot act as a worker
    assert server.raw("GET", "/v1/executions", token=server.admin_token)[0] == 400
    assert server.raw("GET", "/v1/executions", token=server.admin_token, headers={"X-Fabric-Tenant": "acme"})[0] == 200
    st, _, _ = server.raw("POST", "/v1/workers/w/poll", {}, token=server.admin_token)
    assert st == 403
    shared_metrics = server.admin.create_token(["metrics"], "m", platform=True)["token"]
    assert server.raw("GET", "/v1/executions", token=shared_metrics, headers={"X-Fabric-Tenant": "acme"})[0] == 403
    assert server.raw("GET", "/v1/admin/tenants", token=shared_metrics)[0] == 403


def test_approver_identity_comes_from_the_token_not_from_the_request_body(server):
    admin = server.tenant("acme")
    admin.put_definition({"name": "ap", "version": 1, "steps": [{"id": "s", "type": "approval", "approvers": ["risk"]}], "output": {"$expr": "steps.s.output"}})
    eid = admin.start_execution("ap")["id"]
    risk = server.tenant("acme", ("approver:risk",))
    st, _, _ = server.raw("POST", f"/v1/executions/{eid}/approvals/s", {"decision": "approved", "by": "ceo@example.test", "roles": ["tenant_admin"]},
                          token=risk.token)
    assert st == 200
    assert admin.wait(eid, 5)["result"]["by"] == "acme-approver:risk"


# ---- tenant isolation -------------------------------------------------------------------------------------------------------------------

def test_tenant_b_cannot_see_or_touch_anything_of_tenant_a(server):
    a, b = server.tenant("acme"), server.tenant("globex")
    a.put_definition(WF)
    a.start_execution("wf", execution_id="secret-exec")
    a.create_schedule("sched", "wf", every=3600)
    a.create_webhook("hook", {"type": "start", "workflow": "wf", "input": {}})
    a.create_trigger("trig", "t.*", "wf", {})
    atok = a.create_token(["viewer"], "a-viewer")
    # reads: B sees nothing of A
    assert b.list_executions()["executions"] == [] and b.list_definitions() == [] and b.list_schedules() == []
    assert b.list_webhooks() == [] and b.list_triggers() == [] and b.list_approvals() == [] and b.queue_stats() == []
    assert [t["tenant"] for t in b.list_tokens()] == ["globex"] and atok["id"] not in [t["id"] for t in b.list_tokens()]
    # direct access by id: indistinguishable from "does not exist"
    for call in (lambda: b.describe("secret-exec"), lambda: b.history("secret-exec"), lambda: b.get_definition("wf"),
                 lambda: b.get_schedule("sched"), lambda: b.signal("secret-exec", "x"), lambda: b.cancel("secret-exec"),
                 lambda: b.terminate("secret-exec"), lambda: b.pause("secret-exec"), lambda: b.redecide("secret-exec"),
                 lambda: b.delete_schedule("sched"), lambda: b.delete_webhook("hook"), lambda: b.delete_trigger("trig"),
                 lambda: b.rotate_webhook_secret("hook"), lambda: b.revoke_token(atok["id"]), lambda: b.pause_schedule("sched")):
        with pytest.raises(NotFound):
            call()
    # B cannot start A's workflow by name either
    with pytest.raises(Exception) as ei:
        b.start_execution("wf")
    assert getattr(ei.value, "status", 0) == 404
    # and nothing of A changed
    assert a.describe("secret-exec")["status"] == "running" and len(a.history("secret-exec")) >= 2
    assert [s["id"] for s in a.list_schedules()] == ["sched"] and [h["id"] for h in a.list_webhooks()] == ["hook"]
    assert server.admin.integrity()["problems"] == []


def test_a_token_cannot_be_pointed_at_another_tenant_with_the_tenant_header(server):
    a, b = server.tenant("acme"), server.tenant("globex")
    a.put_definition(WF)
    a.start_execution("wf", execution_id="e")
    st, _, body = server.raw("GET", "/v1/executions/e", token=b.token, headers={"X-Fabric-Tenant": "acme"})
    assert st == 403 and body["error"]["code"] == "forbidden"
    assert server.raw("GET", "/v1/executions/e", token=b.token, headers={"X-Fabric-Tenant": "globex"})[0] == 404
    assert server.raw("GET", "/v1/executions/e", token=a.token, headers={"X-Fabric-Tenant": "acme"})[0] == 200


def test_workers_of_one_tenant_cannot_receive_or_complete_another_tenants_tasks(server):
    a, b = server.tenant("acme"), server.tenant("globex")
    a.put_definition(WF)
    a.start_execution("wf", execution_id="e")
    wa = FabricClient(server.url, server.admin.create_token(["worker"], "wa", tenant="acme", platform=True)["token"], retries=0)
    wb = FabricClient(server.url, server.admin.create_token(["worker"], "wb", tenant="globex", platform=True)["token"], retries=0)
    wb.register_worker("w", ["default"], [], 5)
    assert wb.poll("w", 5) == []  # nothing for globex
    wa.register_worker("w", ["default"], [], 5)
    task = wa.poll("w", 1)[0]
    with pytest.raises(NotFound):
        wb.complete("w", task["task_id"], task["attempt"], "stolen")
    with pytest.raises(NotFound):
        wb.heartbeat("w", task["task_id"], task["attempt"])
    with pytest.raises(NotFound):
        wb.fail("w", task["task_id"], task["attempt"], {"type": "X", "message": "sabotage"})
    assert wa.complete("w", task["task_id"], task["attempt"], "ok")["accepted"]
    assert a.describe("e")["status"] == "completed"


def test_disabled_tenants_lose_api_access_but_other_tenants_are_unaffected(server):
    a, b = server.tenant("acme"), server.tenant("globex")
    server.admin.update_tenant("acme", disabled=True)
    with pytest.raises(Unauthorized):
        a.list_executions()
    assert b.list_executions()["executions"] == []


# ---- webhook forgery --------------------------------------------------------------------------------------------------------------------------

def hook_env(server):
    c = server.tenant("acme")
    c.put_definition({"name": "wf", "version": 1, "steps": [{"id": "a", "type": "activity", "activity": "x"}]})
    h = c.create_webhook("h", {"type": "start", "workflow": "wf", "input": {"v": {"$expr": "payload.v"}}})
    return c, h


def post_hook(server, body, sig, tenant="acme", hook="h", extra=None):
    hdrs = {"Content-Type": "application/octet-stream", **({"X-Fabric-Signature": sig} if sig is not None else {}), **(extra or {})}
    return server.raw("POST", f"/v1/hooks/{tenant}/{hook}", raw_body=body, headers=hdrs)


def test_forged_tampered_replayed_and_unsigned_webhooks_are_all_the_same_401(server):
    c, h = hook_env(server)
    body = b'{"v": 1}'
    now = int(time.time())
    good = signing.sign(h["secret"], now, body)
    assert post_hook(server, body, good)[0] == 200
    cases = [
        post_hook(server, b'{"v": 2}', good, extra={"X-Fabric-Event-Id": "e2"}),                       # body altered after signing
        post_hook(server, body, signing.sign(h["secret"], now - 10_000, body), extra={"X-Fabric-Event-Id": "e3"}),   # stale timestamp
        post_hook(server, body, signing.sign(h["secret"], now + 10_000, body), extra={"X-Fabric-Event-Id": "e4"}),   # future timestamp
        post_hook(server, body, signing.sign("z" * 40, now, body), extra={"X-Fabric-Event-Id": "e5"}),               # wrong secret
        post_hook(server, body, None, extra={"X-Fabric-Event-Id": "e6"}),                                           # unsigned
        post_hook(server, body, "t=abc,v1=zz", extra={"X-Fabric-Event-Id": "e7"}),                                  # garbage header
        post_hook(server, body, good.replace("v1=", "v2="), extra={"X-Fabric-Event-Id": "e8"}),                      # unknown scheme
        post_hook(server, body, good, hook="nope", extra={"X-Fabric-Event-Id": "e9"}),                              # unknown hook
        post_hook(server, body, good, tenant="globex", extra={"X-Fabric-Event-Id": "e10"}),                         # unknown tenant
    ]
    assert {(st, json.dumps(b["error"]["message"])) for st, _, b in cases} == {(401, '"invalid webhook signature"')}
    assert len(c.list_executions()["executions"]) == 1  # only the genuine delivery acted


def test_oversized_webhook_bodies_are_refused_before_any_signature_work(server):
    hook_env(server)
    st, _, body = post_hook(server, b"x" * 300_000, "t=1,v1=" + "0" * 64)
    assert st == 413


def test_repeated_webhook_forgeries_are_throttled_per_client():
    clock = ManualClock(1_800_000_000.0)
    env = ServerEnv(clock=clock, auth_fail_limit=3)
    try:
        hook_env(env)
        codes = [post_hook(env, b"{}", "t=1,v1=" + "0" * 64)[0] for _ in range(5)]
        assert codes == [401, 401, 401, 429, 429]
    finally:
        env.close()


# ---- hostile input ----------------------------------------------------------------------------------------------------------------------------------

HOSTILE_IDS = ["' OR 1=1 --", "'; DROP TABLE executions; --", "%00", "a\x00b", "../../etc/passwd", "..%2f..%2fetc", "<script>alert(1)</script>",
               "x" * 5000, "‮", "💥", "a b", "%", "%zz", "{{7*7}}", "${jndi:ldap://x}"]


@pytest.mark.parametrize("hostile", HOSTILE_IDS)
def test_hostile_identifiers_never_cause_a_server_error_or_damage(server, hostile):
    from urllib.parse import quote
    c = server.tenant("acme")
    c.put_definition(WF)
    c.start_execution("wf", execution_id="victim")
    q = quote(hostile, safe="") if "\x00" not in hostile else hostile.replace("\x00", "%00")
    for method, path, body in [
        ("GET", f"/v1/executions/{q}", None), ("GET", f"/v1/executions/{q}/history", None), ("POST", f"/v1/executions/{q}/signal", {"name": "x"}),
        ("GET", f"/v1/definitions/{q}", None), ("DELETE", f"/v1/schedules/{q}", None), ("POST", f"/v1/queues/{q}/pause", None),
        ("PUT", f"/v1/concurrency/{q}", {"max_concurrent": 1}), ("POST", f"/v1/workers/{q}/register", {"queues": ["default"]}),
        ("GET", f"/v1/executions?status={q}&workflow={q}", None), ("POST", "/v1/executions", {"workflow": hostile, "execution_id": hostile}),
        ("POST", "/v1/schedules", {"id": hostile, "workflow": "wf", "every": 60}), ("POST", "/v1/events", {"id": hostile, "type": hostile}),
    ]:
        st, _, resp = server.raw(method, path, body, token=c.token)
        assert st < 500, (method, path, st, resp)
    assert [x["id"] for x in c.list_executions()["executions"]] == ["victim"]
    assert server.admin.integrity() == {"problems": [], "database": []}
    assert server.engine.db.one("SELECT COUNT(*) AS n FROM executions")["n"] == 1


def test_too_many_or_malformed_query_parameters_are_400(server):
    c = server.tenant("acme")
    assert server.raw("GET", "/v1/executions?" + "&".join(f"p{i}=1" for i in range(100)), token=c.token)[0] == 400
    assert server.raw("GET", "/v1/executions?status=a&status=b", token=c.token)[0] == 400
    assert server.raw("GET", "/v1/executions?status=%ff%fe", token=c.token)[0] == 400


def test_routing_edge_cases_never_match_unintended_handlers(server):
    for path in ("//v1/whoami", "/v1//whoami", "/v1/../v1/whoami", "/v1/%2e%2e/v1/whoami", "/V1/whoami", "/v1/whoami/", "/v1/whoami/extra",
                 "/v1/executions/%2F", "/v1/executions/", "/%00"):
        st, _, _ = server.raw("GET", path, token=server.admin_token)
        assert st in (404, 400), (path, st)  # one canonical spelling per route, so path-based proxy rules cannot be bypassed
    assert server.raw("GET", "/v1/whoami", token=server.admin_token)[0] == 200


def test_raw_protocol_abuse_leaves_the_server_healthy(server):
    def send(data: bytes) -> bytes:
        s = socket.create_connection((server.app.host, server.app.port), timeout=3)
        try:
            s.sendall(data)
            out = b""
            try:
                while chunk := s.recv(4096):
                    out += chunk
            except (socket.timeout, OSError):
                pass
            return out
        finally:
            s.close()

    big_header = b"GET /healthz HTTP/1.1\r\nHost: x\r\nX-A: " + b"a" * 70_000 + b"\r\n\r\n"
    many_headers = b"GET /healthz HTTP/1.1\r\nHost: x\r\n" + b"".join(b"X-%d: 1\r\n" % i for i in range(300)) + b"\r\n"
    cases = {
        "garbage": b"\x00\x01\x02\xff\xfe\r\n\r\n",
        "no version": b"GET /healthz\r\n\r\n",
        "bad version": b"GET /healthz HTTP/9.9\r\n\r\n",
        "long target": b"GET /" + b"a" * 70_000 + b" HTTP/1.1\r\nHost: x\r\n\r\n",
        "long header": big_header,
        "many headers": many_headers,
        "unknown method": b"BREW /healthz HTTP/1.1\r\nHost: x\r\n\r\n",
        "CONNECT": b"CONNECT example.com:443 HTTP/1.1\r\nHost: x\r\n\r\n",
        "both CL and TE": b"POST /v1/executions HTTP/1.1\r\nHost: x\r\nContent-Length: 2\r\nTransfer-Encoding: chunked\r\n\r\n{}",
        "two different CL": b"POST /v1/executions HTTP/1.1\r\nHost: x\r\nContent-Length: 2\r\nContent-Length: 50\r\n\r\n{}",
        "negative CL": b"POST /v1/executions HTTP/1.1\r\nHost: x\r\nContent-Length: -5\r\n\r\n",
        "huge CL": b"POST /v1/executions HTTP/1.1\r\nHost: x\r\nContent-Length: 99999999999999999999\r\n\r\n",
        "absolute uri": b"GET http://evil.test/healthz HTTP/1.1\r\nHost: x\r\n\r\n",
        "crlf in id": b"GET /healthz HTTP/1.1\r\nHost: x\r\nX-Request-Id: a\r\nSet-Cookie: pwned=1\r\n\r\n",
    }
    for name, data in cases.items():
        out = send(data)
        assert b"Set-Cookie" not in out.split(b"\r\n\r\n")[0], name
        assert not out.startswith(b"HTTP/1.1 500"), name
    assert send(b"GET /healthz HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n").startswith(b"HTTP/1.1 200")
    assert server.raw("GET", "/readyz")[0] == 200


def test_smuggled_second_request_in_a_rejected_body_is_never_executed(server):
    c = server.tenant("acme")
    c.put_definition(WF)
    s = socket.create_connection((server.app.host, server.app.port), timeout=3)
    inner = f"POST /v1/executions HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer {c.token}\r\nContent-Type: application/json\r\nContent-Length: 27\r\n\r\n" \
            '{"workflow":"wf","execution_id":"smuggled"}'
    s.sendall((f"POST /v1/executions HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\nAuthorization: Bearer {c.token}\r\n"
               f"Content-Type: application/json\r\n\r\n0\r\n\r\n{inner}").encode())
    try:
        s.recv(4096)
    except OSError:
        pass
    s.close()
    time.sleep(0.2)
    assert c.list_executions()["executions"] == []


# ---- information disclosure and secret storage ---------------------------------------------------------------------------------------------------------

def test_internal_errors_return_a_generic_500_and_log_the_detail_server_side(server, monkeypatch):
    c = server.tenant("acme")

    def boom(*a, **k):
        raise RuntimeError("secret-internal-detail /srv/app/engine.py")

    monkeypatch.setattr(server.engine, "describe", boom)
    st, _, body = server.raw("GET", "/v1/executions/x", token=c.token)
    assert st == 500 and body["error"]["message"] == "internal error" and "secret-internal-detail" not in json.dumps(body)
    assert "secret-internal-detail" in server.logs() and body["error"]["request_id"] in server.logs()


def test_token_secrets_are_stored_only_as_hashes_and_never_in_the_audit_trail(server):
    c = server.tenant("acme")
    tok = c.create_token(["viewer"], "stored")
    secret_part = tok["token"].rsplit("_", 1)[1]
    server.engine.db.checkpoint()
    for fname in os.listdir(server.dir):
        path = os.path.join(server.dir, fname)
        if fname.startswith("f.db") and os.path.isfile(path):
            assert secret_part.encode() not in open(path, "rb").read(), fname
    rows = server.engine.db.query("SELECT detail, target, action FROM audit")
    assert secret_part not in json.dumps([tuple(r) for r in rows])


def test_authenticate_does_the_same_work_for_unknown_ids_and_wrong_secrets(server):
    store = server.app.tokens
    t = server.admin.create_token(["viewer"], "x", tenant=server.tenant("acme").whoami()["tenant"], platform=True)
    for bad in (t["token"][:-1] + ("A" if t["token"][-1] != "A" else "B"), "fab_" + "1" * 12 + "_" + "A" * 43, None, "", "garbage"):
        with pytest.raises(Unauthorized) as ei:
            store.authenticate(bad)
        assert ei.value.message == "invalid or missing credentials"


def test_platform_admin_cannot_be_minted_through_a_tenant_endpoint_or_via_roles_smuggled_in_other_fields(server):
    admin = server.tenant("acme")
    st, _, body = server.raw("POST", "/v1/tokens", {"roles": ["viewer"], "name": "x", "tenant": None, "tenant_id": "other", "perms": ["platform"]}, token=admin.token)
    assert st == 201 and body["tenant"] == "acme" and body["roles"] == ["viewer"]
    me = FabricClient(server.url, body["token"]).whoami()
    assert me["permissions"] == ["read"]
    with pytest.raises(Forbidden):
        FabricClient(server.url, body["token"]).create_token(["viewer"], "escalate")
