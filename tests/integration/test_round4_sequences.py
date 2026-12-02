"""Unusual event sequences, checked against the replay contract (Round IV).

Every test ends by replaying the stored history under the workflow code and requiring exactly the recorded commands
(`can_replay`) and a consistent database (`check_integrity`). Most of these passed on the first run: they are
characterisations of behaviour the review attacked, kept as regression guards.
"""
import pytest

from tests.helpers import activity_def, make_engine, put_and_start, types
from workflow_fabric.clock import ManualClock
from workflow_fabric.core.compat import can_replay
from workflow_fabric.errors import InvalidState, StaleLease


def settled(e, eid, tenant="acme"):
    d = e.describe(tenant, eid)
    res = e.registry.resolve(tenant, d["workflow"], d["version"])
    ok, why = can_replay(res.fn, eid, e._load_events(tenant, eid))
    assert ok, why
    assert e.check_integrity() == []
    return d


def worker(e, wid="w", slots=10):
    e.tasks.register_worker("acme", wid, ["default"], [], slots)
    return wid


def test_timers_started_in_one_decision_fire_in_deadline_order_not_declaration_order():
    clock = ManualClock(1_000_000.0)
    e = make_engine(clock)
    eid = put_and_start(e, activity_def(steps=[{"id": "slow", "type": "timer", "duration": 30},
                                               {"id": "fast", "type": "timer", "duration": 10},
                                               {"id": "mid", "type": "timer", "duration": 20}]))
    clock.advance(40)  # all three are due in the same tick
    e.tick()
    fired = [x["data"]["key"] for x in e.history("acme", eid)["events"] if x["type"] == "TimerFired"]
    assert fired == ["s:fast", "s:mid", "s:slow"]
    assert settled(e, eid)["status"] == "completed"


def test_signals_that_arrive_before_the_wait_are_buffered_and_consumed_in_order():
    clock = ManualClock(1_000_000.0)
    e = make_engine(clock)
    eid = put_and_start(e, activity_def(steps=[
        {"id": "pause", "type": "timer", "duration": 5},
        {"id": "one", "type": "signal", "signal": "go", "after": ["pause"]},
        {"id": "two", "type": "signal", "signal": "go", "after": ["one"]}],
        output={"first": {"$expr": "steps.one.output"}, "second": {"$expr": "steps.two.output"}}))
    e.signal("acme", eid, "go", "A")
    e.signal("acme", eid, "go", "B")
    e.signal("acme", eid, "go", "A", dedupe_id="x")
    assert e.signal("acme", eid, "go", "A", dedupe_id="x")["duplicate"] is True  # redelivery is a no-op
    clock.advance(6)
    e.tick()
    d = settled(e, eid)
    # three distinct signals were delivered; two are consumed in arrival order and the third stays buffered
    assert d["status"] == "completed" and d["result"] == {"first": "A", "second": "B"}


def test_a_late_report_from_an_expired_attempt_is_fenced_and_a_repeat_of_the_winning_report_is_a_noop():
    clock = ManualClock(1_000_000.0)
    e = make_engine(clock)
    eid = put_and_start(e, activity_def(steps=[{"id": "a", "type": "activity", "activity": "x"}]))
    old, new = worker(e, "old"), worker(e, "new")
    first = e.tasks.poll("acme", old, 1)[0]
    clock.advance(31)  # past the 30 s lease
    e.tick()
    second = e.tasks.poll("acme", new, 1)[0]
    assert (first["attempt"], second["attempt"]) == (1, 2)
    with pytest.raises(StaleLease):
        e.tasks.complete("acme", old, first["task_id"], first["attempt"], "late")
    with pytest.raises(StaleLease):  # even claiming the new attempt number does not help: wrong owner
        e.tasks.complete("acme", old, first["task_id"], 2, "forged")
    assert e.tasks.complete("acme", new, second["task_id"], 2, "ok")["duplicate"] is False
    assert e.tasks.complete("acme", new, second["task_id"], 2, "ok again")["duplicate"] is True
    ev = types(e, eid)
    assert ev.count("ActivityCompleted") == 1 and ev.count("ActivityAttemptFailed") == 1
    assert settled(e, eid)["status"] == "completed"


def test_cancellation_racing_a_running_activity_still_compensates_in_reverse_order():
    clock = ManualClock(1_000_000.0)
    e = make_engine(clock)
    eid = put_and_start(e, activity_def(cancel_policy="compensate", steps=[
        {"id": "a", "type": "activity", "activity": "do.a", "compensate": {"activity": "undo.a"}},
        {"id": "b", "type": "activity", "activity": "do.b", "after": ["a"], "compensate": {"activity": "undo.b"}}]))
    w = worker(e)
    a = e.tasks.poll("acme", w, 1)[0]
    e.tasks.complete("acme", w, a["task_id"], a["attempt"], 1)
    b = e.tasks.poll("acme", w, 1)[0]
    e.cancel("acme", eid, "operator")
    assert e.tasks.heartbeat("acme", w, b["task_id"], b["attempt"])["cancel_requested"] is True
    e.tasks.complete("acme", w, b["task_id"], b["attempt"], 2)  # the worker finished before it could stop
    ran = []
    while True:
        t = e.tasks.poll("acme", w, 1)
        if not t:
            break
        ran.append(t[0]["activity"])
        e.tasks.complete("acme", w, t[0]["task_id"], t[0]["attempt"], None)
    assert ran == ["undo.b", "undo.a"]
    assert settled(e, eid)["status"] == "cancelled"


def test_a_failing_compensation_is_reported_and_the_remaining_compensations_still_run():
    clock = ManualClock(1_000_000.0)
    e = make_engine(clock)
    eid = put_and_start(e, activity_def(steps=[
        {"id": "a", "type": "activity", "activity": "do.a", "compensate": {"activity": "undo.a"}},
        {"id": "b", "type": "activity", "activity": "do.b", "after": ["a"], "compensate": {"activity": "undo.b"}},
        {"id": "c", "type": "activity", "activity": "do.c", "after": ["b"], "retry": {"max_attempts": 1}}]))
    w = worker(e)
    done = []
    for _ in range(20):
        e.tick()
        clock.advance(2)
        t = e.tasks.poll("acme", w, 1)
        if not t:
            continue
        t = t[0]
        done.append(t["activity"])
        if t["activity"] in ("do.c", "undo.b"):
            e.tasks.fail("acme", w, t["task_id"], t["attempt"], {"type": "Boom", "message": "no", "non_retryable": True})
        else:
            e.tasks.complete("acme", w, t["task_id"], t["attempt"], {"ok": 1})
    d = settled(e, eid)
    assert done == ["do.a", "do.b", "do.c", "undo.b", "undo.a"]
    assert d["status"] == "failed"
    report = d["error"]["details"]["compensation"]
    assert [(r["step"], r["status"]) for r in report] == [("b", "failed"), ("a", "compensated")]


def test_retry_delays_follow_the_policy_and_a_task_is_not_offered_before_its_backoff_ends():
    clock = ManualClock(1_000_000.0)
    e = make_engine(clock)
    eid = put_and_start(e, activity_def(steps=[{"id": "a", "type": "activity", "activity": "x", "retry": {
        "max_attempts": 5, "initial_interval": 1, "backoff": 2.0, "max_interval": 5}}]))
    w = worker(e)
    waited = []
    for attempt in range(1, 5):
        t = e.tasks.poll("acme", w, 1)
        assert t and t[0]["attempt"] == attempt
        e.tasks.fail("acme", w, t[0]["task_id"], attempt, {"type": "Boom", "message": "x"})
        due = e.db.one("SELECT available_at FROM tasks")["available_at"]
        waited.append(due - clock.now())
        assert e.tasks.poll("acme", w, 1) == []  # still backing off
        clock.advance(due - clock.now())
    assert waited == [1.0, 2.0, 4.0, 5.0]
    assert settled(e, eid)["status"] == "running"


def test_an_approval_cannot_be_decided_twice_or_after_it_timed_out():
    clock = ManualClock(1_000_000.0)
    e = make_engine(clock)
    e.put_definition("acme", activity_def("ap", steps=[
        {"id": "s", "type": "approval", "approvers": ["risk"], "timeout": 10, "on_timeout": "reject", "reject_policy": "fail"}]))
    quick = e.start_execution("acme", "ap", execution_id="quick")["id"]
    slow = e.start_execution("acme", "ap", execution_id="slow")["id"]
    e.decide_approval("acme", quick, "s", "approved", "kim", None, {"approver:risk"})
    with pytest.raises(InvalidState):
        e.decide_approval("acme", quick, "s", "rejected", "lee", None, {"approver:risk"})
    clock.advance(11)
    e.tick()
    with pytest.raises(InvalidState):
        e.decide_approval("acme", slow, "s", "approved", "kim", None, {"approver:risk"})
    assert settled(e, quick)["status"] == "completed"
    d = settled(e, slow)
    err = d["error"]["details"]["error"]  # on_timeout "reject" with reject_policy "fail": a timeout is a recorded rejection
    assert d["status"] == "failed" and err["type"] == "ApprovalRejected" and err["details"]["timed_out"] is True


def test_a_lease_committed_but_never_delivered_is_recovered_when_it_expires_and_costs_one_attempt():
    """The 30 s tail seen after SIGKILL of the server: the lease was committed, the reply never reached the worker.
    Nothing can tell the server the worker never saw it, so the task waits out its heartbeat timeout (default 30 s),
    holds the worker's slot meanwhile, and then comes back immediately (no backoff) as the next attempt."""
    clock = ManualClock(1_000_000.0)
    e = make_engine(clock)
    eid = put_and_start(e, activity_def(steps=[{"id": "a", "type": "activity", "activity": "x"}]))
    w = worker(e, slots=1)
    e.tasks.poll("acme", w, 1)  # committed; the response is lost with the connection
    clock.advance(29)
    e.tick()
    assert e.tasks.poll("acme", w, 1) == []  # the slot is still held by the orphan
    clock.advance(2)
    e.tick()
    again = e.tasks.poll("acme", w, 1)
    assert again and again[0]["attempt"] == 2
    e.tasks.complete("acme", w, again[0]["task_id"], 2, "ok")
    assert types(e, eid).count("ActivityAttemptFailed") == 1
    assert settled(e, eid)["status"] == "completed"


def test_a_paused_execution_holds_a_cancellation_until_it_is_resumed():
    clock = ManualClock(1_000_000.0)
    e = make_engine(clock)
    eid = put_and_start(e, activity_def(steps=[{"id": "t", "type": "timer", "duration": 50}]))
    e.pause("acme", eid)
    e.cancel("acme", eid, "stop")
    assert e.describe("acme", eid)["status"] == "running"  # decisions are held while paused, as documented
    e.terminate("acme", eid, "operator")  # the way out of a paused execution without resuming it
    assert settled(e, eid)["status"] == "terminated"
