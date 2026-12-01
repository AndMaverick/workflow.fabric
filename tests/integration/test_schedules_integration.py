import json
import datetime as dt

import pytest

from tests.helpers import activity_def, drain, make_engine, status
from workflow_fabric.core import signing
from workflow_fabric.core.cron import parse_cron
from workflow_fabric.engine.integration import Integration
from workflow_fabric.engine.schedules import Schedules
from workflow_fabric.errors import Conflict, NotFound, Unauthorized, ValidationFailed


def ts(*a):
    return dt.datetime(*a, tzinfo=dt.timezone.utc).timestamp()


# ---- cron ------------------------------------------------------------------------

@pytest.mark.parametrize("expr,after,expected", [
    ("*/15 * * * *", ts(2026, 1, 1, 10, 7), ts(2026, 1, 1, 10, 15)),
    ("0 0 * * *", ts(2026, 1, 1, 0, 0), ts(2026, 1, 2, 0, 0)),
    ("30 9 * * mon-fri", ts(2026, 1, 2, 10, 0), ts(2026, 1, 5, 9, 30)),   # Fri -> next Mon
    ("0 12 1 * *", ts(2026, 1, 15, 0, 0), ts(2026, 2, 1, 12, 0)),
    ("0 0 29 2 *", ts(2026, 1, 1, 0, 0), ts(2028, 2, 29, 0, 0)),           # leap day
    ("0 0 13 * fri", ts(2026, 1, 1, 0, 0), ts(2026, 1, 2, 0, 0)),          # dom OR dow
    ("@hourly", ts(2026, 6, 1, 5, 59, 59), ts(2026, 6, 1, 6, 0)),
    ("5,10 1-2 * jan,mar 0", ts(2026, 1, 1, 0, 0), ts(2026, 1, 4, 1, 5)),   # first Sunday
    ("0 0 * * 7", ts(2026, 1, 1, 0, 0), ts(2026, 1, 4, 0, 0)),             # 7 == Sunday
])
def test_cron_next(expr, after, expected):
    assert parse_cron(expr).next_after(after) == expected


@pytest.mark.parametrize("bad", ["", "* * * *", "60 * * * *", "* 24 * * *", "* * 0 * *", "* * * 13 *", "*/0 * * * *",
                                 "a * * * *", "5-1 * * * *", "* * * * mon-xyz", ",5 * * * *", "0 0 31 2 *"])
def test_cron_rejects(bad):
    with pytest.raises(ValidationFailed):
        parse_cron(bad).next_after(0)


def test_cron_matches_is_consistent_with_next_after():
    c = parse_cron("*/7 3-5 * * *")
    t = ts(2026, 3, 3, 0, 0)
    for _ in range(50):
        t = c.next_after(t)
        assert c.matches(t)


# ---- schedules ---------------------------------------------------------------------

def sched_env(**kw):
    e = make_engine(**kw)
    e.put_definition("acme", activity_def(steps=[{"id": "a", "type": "activity", "activity": "x"}]))
    return e, Schedules(e)


def test_interval_schedule_fires_with_deterministic_ids_and_counts_missed_runs():
    e, s = sched_env()
    s.create("acme", "every-min", "wf", {"k": 1}, every=60, overlap="allow")
    e.clock.advance(59)
    assert e.tick()["schedules"] == 0
    e.clock.advance(1)
    assert e.tick()["schedules"] == 1
    got = s.get("acme", "every-min")
    assert got["fired"] == 1 and got["last_execution"].startswith("sched:every-min:")
    e.clock.advance(60 * 5 + 5)  # the server was "down" for five periods
    assert e.tick()["schedules"] == 1  # one catch-up run, the rest are counted not replayed
    assert s.get("acme", "every-min")["missed"] == 4  # slots 180, 240, 300, 360 were skipped; slot 120 ran


def test_cron_schedule_and_overlap_skip_vs_allow():
    e, s = sched_env()
    s.create("acme", "skip", "wf", None, every=10, overlap="skip")
    s.create("acme", "allow", "wf", None, every=10, overlap="allow")
    for _ in range(3):
        e.clock.advance(10)
        e.tick()
    assert s.get("acme", "skip")["fired"] == 1 and s.get("acme", "skip")["skipped_overlap"] == 2
    assert s.get("acme", "allow")["fired"] == 3
    drain(e, "acme", lambda t: 1)
    e.clock.advance(10)
    e.tick()
    assert s.get("acme", "skip")["fired"] == 2  # the previous run finished, so the next one starts


def test_duplicate_fire_for_same_slot_cannot_create_a_second_execution():
    e, s = sched_env()
    s.create("acme", "x", "wf", None, every=10)
    e.clock.advance(10)
    e.tick()
    row = e.db.one("SELECT * FROM schedules")
    # simulate a crash that lost the schedule row update but kept the execution (cannot happen in one tx, but ids guard it)
    e.db.execute("UPDATE schedules SET next_fire=?, last_execution=NULL WHERE id='x'", (row["last_fire"],))
    e.tick()
    assert len(e.list_executions("acme")["executions"]) == 1


def test_schedule_pause_resume_delete_and_validation():
    e, s = sched_env()
    s.create("acme", "p", "wf", None, cron="* * * * *")
    s.set_paused("acme", "p", True)
    e.clock.advance(600)
    assert e.tick()["schedules"] == 0
    s.set_paused("acme", "p", False)
    assert e.tick()["schedules"] == 0  # no replay of the paused period
    with pytest.raises(Conflict):
        s.create("acme", "p", "wf", None, every=5)
    for bad in (dict(), dict(cron="* * * * *", every=5), dict(every=0), dict(cron="nope"), dict(every=5, overlap="x")):
        with pytest.raises(ValidationFailed):
            s.create("acme", "bad", "wf", None, **bad)
    s.delete("acme", "p")
    with pytest.raises(NotFound):
        s.get("acme", "p")
    from workflow_fabric.errors import WorkflowNotRegistered
    with pytest.raises(WorkflowNotRegistered):
        s.create("acme", "q", "ghost", None, every=5)


# ---- signatures and webhooks ------------------------------------------------------------

SECRET = "s3cret-s3cret-s3cret"


def test_signature_roundtrip_and_tamper_cases():
    body = b'{"a":1}'
    hdr = signing.sign(SECRET, 1000, body)
    assert signing.verify([SECRET], hdr, body, 1000)
    assert not signing.verify([SECRET], hdr, b'{"a":2}', 1000)             # body altered
    assert not signing.verify(["other-secret-other-secret"], hdr, body, 1000)
    assert not signing.verify([SECRET], hdr, body, 1000 + 301)             # replay outside tolerance
    assert not signing.verify([SECRET], hdr, body, 1000 - 301)             # from the future
    assert not signing.verify([SECRET], hdr.replace("t=1000", "t=1001"), body, 1001)  # timestamp swapped
    for junk in (None, "", "garbage", "t=1000", "v1=" + "0" * 64, "t=x,v1=" + "0" * 64, "t=1000,v1=zz", "t=" + "9" * 40 + ",v1=" + "0" * 64):
        assert not signing.verify([SECRET], junk, body, 1000)
    assert not signing.verify([], hdr, body, 1000)


def hook_env():
    e = make_engine()
    e.put_definition("acme", activity_def(name="order", steps=[{"id": "w", "type": "signal", "signal": "paid"}],
                                          input_schema={"type": "object"}))
    return e, Integration(e)


def deliver(e, integ, tenant, hook, payload, secret, event_id=None, now=None):
    body = json.dumps(payload).encode()
    h = {"X-Fabric-Signature": signing.sign(secret, int(now or e.clock.now()), body)}
    if event_id:
        h["X-Fabric-Event-Id"] = event_id
    return integ.ingest_webhook(tenant, hook, body, h)


def test_webhook_starts_workflow_with_mapped_input_and_dedupes_redelivery():
    e, integ = hook_env()
    h = integ.create_hook("acme", "orders", {"type": "start", "workflow": "order", "input": {"id": {"$expr": "payload.order.id"}}}, SECRET)
    r1 = deliver(e, integ, "acme", "orders", {"order": {"id": 7}}, SECRET, "evt-1")
    r2 = deliver(e, integ, "acme", "orders", {"order": {"id": 7}}, SECRET, "evt-1")  # provider retry
    assert r1["duplicate"] is False and r2["duplicate"] is True
    assert len(e.list_executions("acme")["executions"]) == 1
    assert e.list_executions("acme")["executions"][0]["input"] == {"id": 7}
    assert h["url_path"] == "/v1/hooks/acme/orders"


def test_webhook_signals_existing_execution():
    e, integ = hook_env()
    eid = e.start_execution("acme", "order", {})["id"]
    integ.create_hook("acme", "pay", {"type": "signal", "signal": "paid", "execution_id": {"$expr": "payload.order_id"},
                                      "payload": {"amount": {"$expr": "payload.amount"}}}, SECRET)
    deliver(e, integ, "acme", "pay", {"order_id": eid, "amount": 5}, SECRET, "p1")
    assert status(e, eid) == "completed" and e.describe("acme", eid)["result"] == {"w": {"amount": 5}}
    assert deliver(e, integ, "acme", "pay", {"order_id": eid, "amount": 5}, SECRET, "p1")["duplicate"] is True


def test_webhook_rejections_are_indistinguishable_and_have_no_side_effects():
    e, integ = hook_env()
    integ.create_hook("acme", "orders", {"type": "start", "workflow": "order", "input": {}}, SECRET)
    body = b"{}"
    bad = [("orders", {"X-Fabric-Signature": signing.sign("wrong-wrong-wrong-wrong", int(e.clock.now()), body)}),
           ("orders", {}), ("ghost", {"X-Fabric-Signature": signing.sign(SECRET, int(e.clock.now()), body)}),
           ("orders", {"X-Fabric-Signature": signing.sign(SECRET, int(e.clock.now()) - 4000, body)})]
    msgs = set()
    for hook, headers in bad:
        with pytest.raises(Unauthorized) as ei:
            integ.ingest_webhook("acme", hook, body, headers)
        msgs.add(ei.value.message)
    assert msgs == {"invalid webhook signature"}
    assert e.list_executions("acme")["executions"] == []
    assert e.metrics.value("fabric_webhook_rejected_total") == 4


def test_webhook_cannot_reach_another_tenant_even_with_a_valid_signature_for_its_own_hook():
    e = make_engine(tenants=("acme", "globex"))
    integ = Integration(e)
    integ.create_hook("globex", "h", {"type": "start", "workflow": "x", "input": {}}, SECRET) if False else None
    e.put_definition("globex", activity_def(name="x"))
    integ.create_hook("globex", "h", {"type": "start", "workflow": "x", "input": {}}, SECRET)
    body = b"{}"
    with pytest.raises(Unauthorized):
        integ.ingest_webhook("acme", "h", body, {"X-Fabric-Signature": signing.sign(SECRET, int(e.clock.now()), body)})


def test_secret_rotation_keeps_previous_secret_valid_for_one_generation():
    e, integ = hook_env()
    integ.create_hook("acme", "h", {"type": "start", "workflow": "order", "input": {}}, SECRET)
    new = integ.rotate_secret("acme", "h")["secret"]
    deliver(e, integ, "acme", "h", {"n": 1}, SECRET, "a")       # old secret still accepted
    deliver(e, integ, "acme", "h", {"n": 2}, new, "b")          # new secret accepted
    integ.rotate_secret("acme", "h")
    with pytest.raises(Unauthorized):
        deliver(e, integ, "acme", "h", {"n": 3}, SECRET, "c")   # two generations back: rejected


def test_webhook_input_validation():
    e, integ = hook_env()
    for bad in ({"type": "nope"}, {"type": "start", "workflow": 3}, {"type": "start", "workflow": "w", "input": {"$expr": "zzz"}},
                {"type": "signal", "signal": "s", "execution_id": "x", "payload": {"$expr": "(("}}):
        with pytest.raises(ValidationFailed):
            integ.create_hook("acme", "bad", bad, SECRET)
    with pytest.raises(ValidationFailed):
        integ.create_hook("acme", "bad", {"type": "start", "workflow": "order"}, "short")
    integ.create_hook("acme", "h", {"type": "start", "workflow": "order", "input": {}}, SECRET)
    body = b"not json"
    with pytest.raises(ValidationFailed):
        integ.ingest_webhook("acme", "h", body, {"X-Fabric-Signature": signing.sign(SECRET, int(e.clock.now()), body)})
    big = b'{"x":"' + b"a" * 300_000 + b'"}'
    with pytest.raises(ValidationFailed):
        integ.ingest_webhook("acme", "h", big, {"X-Fabric-Signature": signing.sign(SECRET, int(e.clock.now()), big)})
    with pytest.raises(Conflict):
        integ.create_hook("acme", "h", {"type": "start", "workflow": "order", "input": {}}, SECRET)
    integ.delete_hook("acme", "h")
    with pytest.raises(NotFound):
        integ.delete_hook("acme", "h")


# ---- event triggers ----------------------------------------------------------------------

def test_event_triggers_filter_map_and_deliver_once():
    e, integ = hook_env()
    integ.create_trigger("acme", "big-orders", "order.created", "order", {"total": {"$expr": "event.data.total"}},
                         filter="event.data.total > 100")
    integ.create_trigger("acme", "all-orders", "order.*", "order", {"k": {"$expr": "event.id"}})
    r = integ.publish_event("acme", "e1", "order.created", {"total": 500})
    assert len(r["started"]) == 2
    r = integ.publish_event("acme", "e2", "order.created", {"total": 5})
    assert len(r["started"]) == 1  # filter excluded the first trigger
    assert integ.publish_event("acme", "e1", "order.created", {"total": 500}) == {"duplicate": True, "started": []}
    assert integ.publish_event("acme", "e3", "invoice.paid", {})["started"] == []
    assert len(e.list_executions("acme")["executions"]) == 3


def test_trigger_validation():
    e, integ = hook_env()
    with pytest.raises(ValidationFailed):
        integ.create_trigger("acme", "t", "x", "order", {"a": {"$expr": "nope"}})
    with pytest.raises(ValidationFailed):
        integ.create_trigger("acme", "t", "x", "order", {}, filter="((")
    integ.create_trigger("acme", "t", "x", "order", {})
    with pytest.raises(Conflict):
        integ.create_trigger("acme", "t", "x", "order", {})
    assert [t["id"] for t in integ.list_triggers("acme")] == ["t"]
    integ.delete_trigger("acme", "t")
    with pytest.raises(ValidationFailed):
        integ.publish_event("acme", "bad id", "x")
