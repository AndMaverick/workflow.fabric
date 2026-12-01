"""Retries, leases, heartbeats, timeouts: all driven by a controllable clock."""
import pytest

from tests.helpers import activity_def, make_engine, put_and_start, status, types
from workflow_fabric.errors import NotFound, StaleLease


def one_activity(**opts):
    return activity_def(steps=[{"id": "a", "type": "activity", "activity": "x", **opts}])


def worker(e, wid="w1", slots=10, **kw):
    e.tasks.register_worker("acme", wid, kw.get("queues", ["default"]), kw.get("caps", []), slots)
    return wid


def test_retry_uses_exponential_backoff_and_keeps_the_same_idempotency_key():
    e = make_engine()
    eid = put_and_start(e, one_activity(retry={"max_attempts": 4, "initial_interval": 10, "backoff": 2}))
    worker(e)
    keys, times = [], []
    for expect_delay in (None, 10, 20):
        if expect_delay:
            assert e.tasks.poll("acme", "w1") == []  # not yet available
            e.clock.advance(expect_delay - 1)
            assert e.tasks.poll("acme", "w1") == []
            e.clock.advance(1)
        t = e.tasks.poll("acme", "w1")[0]
        keys.append(t["idempotency_key"])
        times.append(t["attempt"])
        r = e.tasks.fail("acme", "w1", t["task_id"], t["attempt"], {"type": "Flaky", "message": "no"})
        assert r["retry"] is True
    assert times == [1, 2, 3] and len(set(keys)) == 1
    e.clock.advance(40)
    t = e.tasks.poll("acme", "w1")[0]
    assert t["attempt"] == 4
    e.tasks.complete("acme", "w1", t["task_id"], 4, "ok")
    assert status(e, eid) == "completed"
    assert types(e, eid).count("ActivityAttemptFailed") == 3
    assert e.check_integrity() == []


def test_exhausted_attempts_fail_the_activity():
    e = make_engine()
    eid = put_and_start(e, one_activity(retry={"max_attempts": 2, "initial_interval": 0}))
    worker(e)
    for _ in range(2):
        t = e.tasks.poll("acme", "w1")[0]
        e.tasks.fail("acme", "w1", t["task_id"], t["attempt"], {"type": "E", "message": "x"})
    assert status(e, eid) == "failed"
    assert e.tasks.poll("acme", "w1") == []


def test_lease_expiry_requeues_and_stale_worker_is_fenced_out():
    e = make_engine()
    eid = put_and_start(e, one_activity(timeouts={"heartbeat": 30}, retry={"max_attempts": 3}))
    worker(e, "a")
    worker(e, "b")
    t1 = e.tasks.poll("acme", "a")[0]
    e.clock.advance(29)
    e.tick()
    assert e.tasks.poll("acme", "b") == []  # lease still valid
    e.clock.advance(2)
    stats = e.tick()
    assert stats["leases"] == 1
    t2 = e.tasks.poll("acme", "b")[0]
    assert t2["attempt"] == 2 and t2["idempotency_key"] == t1["idempotency_key"]
    with pytest.raises(StaleLease):  # the first worker wakes up late
        e.tasks.complete("acme", "a", t1["task_id"], t1["attempt"], "late")
    with pytest.raises(StaleLease):
        e.tasks.heartbeat("acme", "a", t1["task_id"], t1["attempt"])
    e.tasks.complete("acme", "b", t2["task_id"], 2, "fresh")
    d = e.describe("acme", eid)
    assert d["result"] == {"a": "fresh"}
    assert e.check_integrity() == []


def test_heartbeat_extends_lease_and_details_survive_to_next_attempt():
    e = make_engine()
    put_and_start(e, one_activity(timeouts={"heartbeat": 10}))
    worker(e)
    t = e.tasks.poll("acme", "w1")[0]
    for _ in range(5):
        e.clock.advance(8)
        assert e.tick()["leases"] == 0
        e.tasks.heartbeat("acme", "w1", t["task_id"], t["attempt"], {"progress": _})
    e.clock.advance(11)
    assert e.tick()["leases"] == 1
    t2 = e.tasks.poll("acme", "w1")[0]
    assert t2["attempt"] == 2 and t2["heartbeat_details"] == {"progress": 4}


def test_lease_expiry_exhausting_attempts_times_out_the_activity():
    e = make_engine()
    eid = put_and_start(e, one_activity(timeouts={"heartbeat": 5}, retry={"max_attempts": 2}))
    worker(e)
    for _ in range(2):
        e.tasks.poll("acme", "w1")
        e.clock.advance(6)
        e.tick()
    d = e.describe("acme", eid)
    assert d["status"] == "failed" and d["error"]["type"] == "TimeoutError"
    assert "ActivityTimedOut" in types(e, eid)


def test_start_to_close_timeout_applies_even_with_heartbeats():
    e = make_engine()
    eid = put_and_start(e, one_activity(timeouts={"start_to_close": 100, "heartbeat": 30}, retry={"max_attempts": 1}))
    worker(e)
    t = e.tasks.poll("acme", "w1")[0]
    for _ in range(3):
        e.clock.advance(25)
        e.tasks.heartbeat("acme", "w1", t["task_id"], t["attempt"])
        e.tick()
    assert status(e, eid) == "running"
    e.clock.advance(25)  # 100s since the attempt started: the hard cap applies although the lease is healthy
    e.tick()
    assert status(e, eid) == "failed"
    with pytest.raises(StaleLease):
        e.tasks.complete("acme", "w1", t["task_id"], t["attempt"], 1)


def test_schedule_to_close_bounds_total_time_including_retries_and_queueing():
    e = make_engine()
    eid = put_and_start(e, one_activity(timeouts={"schedule_to_close": 50}, retry={"max_attempts": 10, "initial_interval": 10}))
    e.clock.advance(51)  # nobody picked it up
    e.tick()
    d = e.describe("acme", eid)
    assert d["status"] == "failed" and "schedule_to_close" in str(types(e, eid)) or d["error"]["type"] == "TimeoutError"
    assert e.check_integrity() == []


def test_retry_is_not_scheduled_beyond_the_schedule_to_close_deadline():
    e = make_engine()
    eid = put_and_start(e, one_activity(timeouts={"schedule_to_close": 15}, retry={"max_attempts": 5, "initial_interval": 20}))
    worker(e)
    t = e.tasks.poll("acme", "w1")[0]
    r = e.tasks.fail("acme", "w1", t["task_id"], 1, {"type": "E", "message": "x"})
    assert r["retry"] is False and status(e, eid) == "failed"


def test_duplicate_completion_delivery_is_idempotent():
    e = make_engine()
    put_and_start(e, one_activity())
    worker(e)
    t = e.tasks.poll("acme", "w1")[0]
    assert e.tasks.complete("acme", "w1", t["task_id"], 1, "r")["duplicate"] is False
    assert e.tasks.complete("acme", "w1", t["task_id"], 1, "r")["duplicate"] is True


def test_wrong_worker_or_tenant_cannot_report_on_a_task():
    e = make_engine(tenants=("acme", "globex"))
    put_and_start(e, one_activity())
    worker(e, "a")
    worker(e, "b")
    e.tasks.register_worker("globex", "g", ["default"], [], 1)
    t = e.tasks.poll("acme", "a")[0]
    with pytest.raises(StaleLease):
        e.tasks.complete("acme", "b", t["task_id"], 1, "stolen")
    with pytest.raises(NotFound):
        e.tasks.complete("globex", "g", t["task_id"], 1, "x")


def test_graceful_release_does_not_consume_an_attempt():
    e = make_engine()
    put_and_start(e, one_activity(retry={"max_attempts": 1}))
    worker(e)
    t = e.tasks.poll("acme", "w1")[0]
    e.tasks.release("acme", "w1", t["task_id"], t["attempt"])
    t2 = e.tasks.poll("acme", "w1")[0]
    assert t2["attempt"] == 1


def test_deregister_returns_in_flight_tasks():
    e = make_engine()
    put_and_start(e, one_activity())
    worker(e, "a")
    e.tasks.poll("acme", "a")
    assert e.tasks.deregister_worker("acme", "a") == 1
    worker(e, "b")
    assert e.tasks.poll("acme", "b")[0]["attempt"] == 1


def test_cancel_requested_is_visible_via_heartbeat_and_worker_can_ack():
    e = make_engine()
    eid = put_and_start(e, one_activity())
    worker(e)
    t = e.tasks.poll("acme", "w1")[0]
    e.cancel("acme", eid, "stop")
    assert e.describe("acme", eid)["status"] == "running"  # waits for the worker
    assert e.tasks.heartbeat("acme", "w1", t["task_id"], 1)["cancel_requested"] is True
    e.tasks.fail("acme", "w1", t["task_id"], 1, {"type": "Cancelled", "message": ""}, cancelled=True)
    assert status(e, eid) == "cancelled"


def test_lease_expiry_while_cancelling_resolves_the_cancellation():
    e = make_engine()
    eid = put_and_start(e, one_activity(timeouts={"heartbeat": 5}))
    worker(e)
    e.tasks.poll("acme", "w1")
    e.cancel("acme", eid)
    e.clock.advance(6)
    e.tick()
    assert status(e, eid) == "cancelled"


def test_worker_registration_validation_and_unregistered_poll():
    e = make_engine()
    for bad in (dict(queues=[], capabilities=[], slots=1), dict(queues=["q"], capabilities=[], slots=0),
                dict(queues=["q"], capabilities="gpu", slots=1)):
        with pytest.raises(Exception):
            e.tasks.register_worker("acme", "w", **bad)
    with pytest.raises(NotFound):
        e.tasks.poll("acme", "never-registered")


def test_lost_workers_are_marked_by_tick():
    e = make_engine(worker_ttl=60)
    worker(e)
    e.clock.advance(61)
    e.tick()
    assert e.tasks.list_workers("acme")[0]["status"] == "lost"
    e.tasks.poll("acme", "w1")
    assert e.tasks.list_workers("acme")[0]["status"] == "active"
