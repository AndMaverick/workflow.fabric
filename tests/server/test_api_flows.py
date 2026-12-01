"""Workflows driven entirely through HTTP: client, worker protocol, controls, integrations."""
import json
import threading
import time
from contextlib import contextmanager

import pytest

from tests.helpers import activity_def
from tests.http_helpers import ServerEnv
from workflow_fabric.client import FabricClient
from workflow_fabric.clock import ManualClock
from workflow_fabric.core import signing
from workflow_fabric.errors import Conflict, Forbidden, InvalidState, NotFound, StaleLease, ValidationFailed
from workflow_fabric.worker.sdk import Worker

TWO_STEP = {"name": "two", "version": 1, "steps": [
    {"id": "a", "type": "activity", "activity": "double", "input": {"n": {"$expr": "input.n"}}},
    {"id": "b", "type": "activity", "activity": "double", "after": ["a"], "input": {"n": {"$expr": "steps.a.output"}}}],
    "output": {"$expr": "steps.b.output"}}


@contextmanager
def http_worker(env, tenant, handlers, *, worker_id="w1", slots=4, queues=None, poll_wait=0.2):
    tok = env.admin.create_token(["worker"], f"worker-{worker_id}", tenant=tenant, platform=True)["token"]
    client = FabricClient(env.url, tok, poll_wait=poll_wait)
    w = Worker(client, worker_id, queues, slots=slots, poll_interval=0.02)
    for name, fn in handlers.items():
        w.register(name, fn)
    with w:
        yield w


def double(ctx, i):
    return i["n"] * 2


def wait_until(cond, timeout=10.0, what="condition"):
    end = time.time() + timeout
    while time.time() < end:
        if cond():
            return
        time.sleep(0.01)
    raise AssertionError(f"timed out waiting for {what}")


def test_workflow_runs_end_to_end_over_http_with_a_remote_worker(server):
    c = server.tenant("acme")
    c.put_definition(TWO_STEP)
    with http_worker(server, "acme", {"double": double}):
        out = c.start_execution("two", {"n": 5}, execution_id="e1")
        assert out["already_started"] is False
        d = c.wait("e1", timeout=10)
    assert d["status"] == "completed" and d["result"] == 20
    types = [e["type"] for e in c.history("e1")]
    assert types[0] == "ExecutionStarted" and "ExecutionCompleted" in types and types.count("ActivityCompleted") == 2
    assert server.admin.integrity()["problems"] == []


def test_start_is_idempotent_by_execution_id_and_status_codes_distinguish(server):
    c = server.tenant("acme")
    c.put_definition(TWO_STEP)
    st1, _, b1 = server.raw("POST", "/v1/executions", {"workflow": "two", "input": {"n": 1}, "execution_id": "same"}, token=c.token)
    st2, _, b2 = server.raw("POST", "/v1/executions", {"workflow": "two", "input": {"n": 1}, "execution_id": "same"}, token=c.token)
    assert (st1, b1["already_started"], st2, b2["already_started"]) == (201, False, 200, True)
    with pytest.raises(Conflict):  # same id, different input
        c.start_execution("two", {"n": 2}, execution_id="same")
    with pytest.raises(ValidationFailed):  # input violates the schema-less definition? wrong type for id
        c.start_execution("two", None, execution_id="bad id with spaces")


def test_listing_paginates_and_filters(server):
    c = server.tenant("acme")
    c.put_definition(TWO_STEP)
    ids = [c.start_execution("two", {"n": i}, execution_id=f"e{i:02d}")["id"] for i in range(5)]
    c.terminate("e03")
    seen, cursor = [], None
    while True:
        page = c.list_executions(limit=2, cursor=cursor)
        seen += [x["id"] for x in page["executions"]]
        cursor = page["next_cursor"]
        if not cursor:
            break
    assert seen == ids
    assert [x["id"] for x in c.list_executions(status="terminated")["executions"]] == ["e03"]
    assert len(c.list_executions(workflow="two", limit=500)["executions"]) == 5
    with pytest.raises(ValidationFailed):
        c.list_executions(limit=0)
    with pytest.raises(ValidationFailed):
        c.list_executions(cursor="garbage")


def test_long_poll_returns_as_soon_as_work_arrives_and_times_out_empty_otherwise(server):
    c = server.tenant("acme")
    c.put_definition(TWO_STEP)
    wk = FabricClient(server.url, server.admin.create_token(["worker"], "w", tenant="acme", platform=True)["token"])
    wk.register_worker("w1", ["default"], [], 2)
    t0 = time.monotonic()
    assert wk.poll("w1", 1, wait=0.4) == []
    assert 0.35 <= time.monotonic() - t0 < 2.0
    threading.Timer(0.3, lambda: c.start_execution("two", {"n": 1})).start()
    t0 = time.monotonic()
    got = wk.poll("w1", 1, wait=10)
    assert len(got) == 1 and got[0]["activity"] == "double" and time.monotonic() - t0 < 3.0


def test_worker_protocol_attempts_are_fenced_and_completion_is_idempotent(server):
    c = server.tenant("acme")
    c.put_definition(TWO_STEP)
    eid = c.start_execution("two", {"n": 1})["id"]
    wk = FabricClient(server.url, server.admin.create_token(["worker"], "w", tenant="acme", platform=True)["token"], retries=0)
    wk.register_worker("w1", ["default"], [], 2)
    t = wk.poll("w1", 1)[0]
    assert t["idempotency_key"] == f"acme/{eid}/s:a" and t["attempt"] == 1
    assert wk.heartbeat("w1", t["task_id"], 1, {"p": 1})["cancel_requested"] is False
    with pytest.raises(StaleLease):
        wk.complete("w1", t["task_id"], 2, 1)  # wrong attempt
    assert wk.complete("w1", t["task_id"], 1, 2) == {"accepted": True, "duplicate": False}
    assert wk.complete("w1", t["task_id"], 1, 2) == {"accepted": True, "duplicate": True}
    t2 = wk.poll("w1", 1)[0]
    assert t2["key"] == "s:b" and t2["input"] == {"n": 2}
    assert wk.fail("w1", t2["task_id"], 1, {"type": "Boom", "message": "x", "non_retryable": True}) == {"accepted": True, "retry": False}
    assert c.describe(eid)["status"] == "failed"
    wk.deregister_worker("w1")
    with pytest.raises(NotFound):
        wk.poll("w1", 1)  # a deregistered worker must register again


def test_release_and_deregister_return_tasks_without_spending_an_attempt(server):
    c = server.tenant("acme")
    c.put_definition(TWO_STEP)
    c.start_execution("two", {"n": 1})
    wk = FabricClient(server.url, server.admin.create_token(["worker"], "w", tenant="acme", platform=True)["token"], retries=0)
    wk.register_worker("w1", ["default"], [], 2)
    t = wk.poll("w1")[0]
    wk.release("w1", t["task_id"], t["attempt"])
    t = wk.poll("w1")[0]
    assert t["attempt"] == 1
    assert wk.deregister_worker("w1") == {"released": 1}
    wk.register_worker("w2", ["default"], [], 1)
    assert wk.poll("w2")[0]["attempt"] == 1


def test_a_shared_platform_worker_serves_every_tenant(server):
    for t in ("acme", "globex"):
        c = server.tenant(t)
        c.put_definition(TWO_STEP)
        c.start_execution("two", {"n": 1}, execution_id=f"{t}-1")
    shared = FabricClient(server.url, server.admin.create_token(["worker"], "shared", platform=True)["token"], poll_wait=0.1)
    w = Worker(shared, "shared-1", slots=2, poll_interval=0.02)
    w.register("double", double)
    with w:
        for t in ("acme", "globex"):
            assert server.tenant(t, ("viewer",)).wait(f"{t}-1", timeout=10)["status"] == "completed"


def test_controls_signal_cancel_pause_resume_terminate_redecide(server):
    c = server.tenant("acme")
    c.put_definition({"name": "waiter", "version": 1, "steps": [
        {"id": "w", "type": "signal", "signal": "go"},
        {"id": "a", "type": "activity", "activity": "double", "after": ["w"], "input": {"n": {"$expr": "steps.w.output.n"}}}]})
    a, b, d, e = (c.start_execution("waiter", execution_id=x)["id"] for x in "abde")
    assert c.signal(a, "go", {"n": 2}, dedupe_id="s1") == {"delivered": True, "duplicate": False}
    assert c.signal(a, "go", {"n": 2}, dedupe_id="s1") == {"delivered": False, "duplicate": True}
    with pytest.raises(ValidationFailed):
        c.signal(a, "bad name!")
    assert c.pause(b)["paused"] is True and c.resume(b)["paused"] is False
    assert c.cancel(d, "no longer needed")["status"] == "cancelled"
    assert c.terminate(e, "ops")["status"] == "terminated"
    with pytest.raises(InvalidState):
        c.signal(e, "go")
    with pytest.raises(InvalidState):
        c.pause(e)
    assert c.redecide(b)["stuck"] is None
    with pytest.raises(NotFound):
        c.describe("ghost")


def test_version_migration_over_http(server):
    c = server.tenant("acme")
    v1 = activity_def("m", 1, steps=[{"id": "a", "type": "activity", "activity": "x"}, {"id": "b", "type": "activity", "activity": "y", "after": ["a"]}])
    v2 = activity_def("m", 2, steps=[*v1["steps"], {"id": "c", "type": "activity", "activity": "z", "after": ["b"]}])
    v3 = activity_def("m", 3, steps=[{"id": "a", "type": "activity", "activity": "RENAMED"}, v1["steps"][1]])
    for d in (v1, v2, v3):
        c.put_definition(d)
    eid = c.start_execution("m", version=1)["id"]
    with pytest.raises(Conflict) as ei:
        c.migrate(eid, 3)
    assert "not compatible" in ei.value.message
    assert c.migrate(eid, 2, dry_run=True)["migrated"] is False
    assert c.migrate(eid, 2)["diff"]["added"] == ["c"] and c.describe(eid)["version"] == 2


def test_approvals_require_the_named_approver_role(server):
    admin = server.tenant("acme")
    admin.put_definition({"name": "loan", "version": 1, "steps": [{"id": "uw", "type": "approval", "approvers": ["underwriter"]}], "output": {"$expr": "steps.uw.output"}})
    eid = admin.start_execution("loan")["id"]
    uw = server.tenant("acme", ("approver:underwriter",))
    other = server.tenant("acme", ("approver:finance",))
    ops = server.tenant("acme", ("operator",))
    assert admin.list_approvals()[0]["execution_id"] == eid and uw.list_approvals()
    with pytest.raises(Forbidden):
        other.decide_approval(eid, "uw", "approved")
    with pytest.raises(Forbidden):
        ops.decide_approval(eid, "uw", "approved")  # operators hold no approval permission at all
    with pytest.raises(ValidationFailed):
        uw.decide_approval(eid, "uw", "maybe")
    uw.decide_approval(eid, "uw", "approved", "ok by me")
    d = admin.wait(eid, timeout=5)
    assert d["result"]["decision"] == "approved" and d["result"]["comment"] == "ok by me"
    assert d["result"]["by"] == "acme-approver:underwriter"  # the authenticated token's name, never a client-supplied value
    assert any(e["action"] == "approval.decide" for e in admin.audit_log())


def test_schedules_triggers_queues_limits_and_workers_over_http():
    clock = ManualClock(1_800_000_000.0)
    env = ServerEnv(clock=clock)
    try:
        c = env.tenant("acme")
        c.put_definition(TWO_STEP)
        s = c.create_schedule("every-min", "two", {"n": 1}, every=60, overlap="allow")
        assert [x["id"] for x in c.list_schedules()] == ["every-min"] and s["fired"] == 0
        clock.advance(61)
        wait_until(lambda: c.get_schedule("every-min")["fired"] == 1, what="schedule to fire on the ticker")
        assert c.pause_schedule("every-min")["paused"] is True
        clock.advance(300)
        time.sleep(0.2)
        assert c.get_schedule("every-min")["fired"] == 1
        assert c.resume_schedule("every-min")["paused"] is False
        c.delete_schedule("every-min")
        with pytest.raises(NotFound):
            c.get_schedule("every-min")

        c.create_trigger("on-order", "order.created", "two", {"n": {"$expr": "event.data.qty"}}, filter="event.data.qty > 1")
        assert c.publish_event("ev1", "order.created", {"qty": 1}) == {"duplicate": False, "started": []}  # filtered out
        out = c.publish_event("ev2", "order.created", {"qty": 7})
        assert out["started"] == ["trg:on-order:ev2"]
        assert c.publish_event("ev2", "order.created", {"qty": 7}) == {"duplicate": True, "started": []}
        assert c.describe("trg:on-order:ev2")["input"] == {"n": 7}
        assert [t["id"] for t in c.list_triggers()] == ["on-order"]
        c.delete_trigger("on-order")

        c.pause_queue("default")
        e1 = c.start_execution("two", {"n": 1})["id"]
        wk = FabricClient(env.url, env.admin.create_token(["worker"], "w", tenant="acme", platform=True)["token"], retries=0)
        wk.register_worker("w1", ["default"], [], 2)
        assert wk.poll("w1", 5) == []  # paused queue dispatches nothing
        assert any(q["state"] == "queued" for q in c.queue_stats())
        c.resume_queue("default")
        assert len(wk.poll("w1", 5)) >= 1
        c.set_concurrency_limit("db", 2)
        c.set_concurrency_limit("db", None)
        with pytest.raises(ValidationFailed):
            c.set_concurrency_limit("db", -1)
        assert [w["id"] for w in c.list_workers()] == ["w1"]
        assert e1
    finally:
        env.close()


def test_webhooks_signed_deliveries_over_http_with_rotation(server):
    c = server.tenant("acme")
    c.put_definition(TWO_STEP)
    hook = c.create_webhook("orders", {"type": "start", "workflow": "two", "input": {"n": {"$expr": "payload.n"}}})
    assert hook["url_path"] == "/v1/hooks/acme/orders" and "secret" in hook
    assert "secret" not in json.dumps(c.list_webhooks())

    def deliver(secret, body, event_id, ts=None):
        raw = json.dumps(body).encode()
        sig = signing.sign(secret, int(ts or time.time()), raw)
        return server.raw("POST", hook["url_path"], raw_body=raw, headers={"X-Fabric-Signature": sig, "X-Fabric-Event-Id": event_id,
                                                                           "Content-Type": "application/octet-stream"})

    st, _, body = deliver(hook["secret"], {"n": 3}, "evt-1")
    assert st == 200 and body["accepted"] and not body["duplicate"]
    st, _, body = deliver(hook["secret"], {"n": 3}, "evt-1")
    assert st == 200 and body["duplicate"] is True
    assert deliver("x" * 32, {"n": 3}, "evt-2")[0] == 401  # wrong secret
    assert deliver(hook["secret"], {"n": 3}, "evt-3", ts=time.time() - 3600)[0] == 401  # outside the replay window
    new = c.rotate_webhook_secret("orders")["secret"]
    assert deliver(hook["secret"], {"n": 4}, "evt-4")[0] == 200  # previous secret still valid after one rotation
    assert deliver(new, {"n": 5}, "evt-5")[0] == 200
    c.delete_webhook("orders")
    assert deliver(new, {"n": 5}, "evt-6")[0] == 401  # unknown hooks look exactly like bad signatures
    assert len(c.list_executions()["executions"]) == 3
