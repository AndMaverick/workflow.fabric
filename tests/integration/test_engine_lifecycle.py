import pytest

from tests.helpers import activity_def, drain, make_engine, put_and_start, status, types
from workflow_fabric.core.runner import ActivityFailure, WorkflowFailure
from workflow_fabric.errors import Conflict, InvalidState, NotFound, ValidationFailed


def test_timers_fire_on_tick_in_time_order():
    e = make_engine()
    eid = put_and_start(e, activity_def(steps=[{"id": "a", "type": "timer", "duration": 100},
                                                {"id": "b", "type": "timer", "duration": 50},
                                                {"id": "c", "type": "compute", "value": 1, "after": ["a", "b"]}]))
    e.clock.advance(60)
    assert e.tick()["timers"] == 1 and status(e, eid) == "running"
    e.clock.advance(40)
    assert e.tick()["timers"] == 1 and status(e, eid) == "completed"
    fired = [x["data"]["key"] for x in e.history("acme", eid)["events"] if x["type"] == "TimerFired"]
    assert fired == ["s:b", "s:a"]


def test_execution_timeout_terminates_and_cleans_up():
    e = make_engine()
    eid = put_and_start(e, activity_def(execution_timeout=60, steps=[{"id": "a", "type": "activity", "activity": "x"},
                                                                       {"id": "t", "type": "timer", "duration": 1000}]))
    e.clock.advance(61)
    assert e.tick()["deadlines"] == 1
    d = e.describe("acme", eid)
    assert d["status"] == "timed_out" and d["error"]["reason"] == "execution timeout"
    assert e.stats()["tasks"].get("queued", 0) == 0
    assert e.check_integrity() == []


def test_signal_wakes_a_waiting_workflow_and_dedupes():
    e = make_engine()
    eid = put_and_start(e, activity_def(steps=[{"id": "s", "type": "signal", "signal": "go"}]))
    assert e.signal("acme", eid, "go", {"v": 1}, dedupe_id="d1")["delivered"]
    dup = e.signal("acme", eid, "go", {"v": 1}, dedupe_id="d1")
    assert dup == {"delivered": False, "duplicate": True}
    assert e.describe("acme", eid)["result"] == {"s": {"v": 1}}
    with pytest.raises(InvalidState):
        e.signal("acme", eid, "go")
    with pytest.raises(ValidationFailed):
        e.signal("acme", eid, "bad name!")


def test_cancel_is_idempotent_and_cancel_of_closed_is_a_noop():
    e = make_engine()
    eid = put_and_start(e, activity_def(steps=[{"id": "t", "type": "timer", "duration": 100}]))
    assert e.cancel("acme", eid)["status"] == "cancelled"
    assert e.cancel("acme", eid)["status"] == "cancelled"
    assert types(e, eid).count("CancelRequested") == 1


def test_pause_holds_decisions_and_dispatch_resume_catches_up():
    e = make_engine()
    eid = put_and_start(e, activity_def(steps=[{"id": "a", "type": "activity", "activity": "x"},
                                                {"id": "b", "type": "activity", "activity": "y", "after": ["a"]}]))
    e.tasks.register_worker("acme", "w", ["default"], [], 5)
    t = e.tasks.poll("acme", "w")[0]
    e.pause("acme", eid)
    e.tasks.complete("acme", "w", t["task_id"], 1, "A")  # in-flight results are still accepted
    assert e.describe("acme", eid)["paused"] and e.tasks.poll("acme", "w") == []  # but nothing new is decided
    e.resume("acme", eid)
    t2 = e.tasks.poll("acme", "w")[0]
    assert t2["activity"] == "y"
    e.tasks.complete("acme", "w", t2["task_id"], 1, "B")
    assert status(e, eid) == "completed"
    assert e.check_integrity() == []


def test_paused_execution_does_not_dispatch_queued_tasks():
    e = make_engine()
    eid = put_and_start(e, activity_def())
    e.tasks.register_worker("acme", "w", ["default"], [], 5)
    e.pause("acme", eid)
    assert e.tasks.poll("acme", "w") == []
    e.resume("acme", eid)
    assert len(e.tasks.poll("acme", "w")) == 1
    with pytest.raises(NotFound):
        e.pause("acme", "nope")
    e.terminate("acme", eid)
    with pytest.raises(InvalidState):
        e.pause("acme", eid)


def test_timers_that_fire_while_paused_are_applied_on_resume():
    e = make_engine()
    eid = put_and_start(e, activity_def(steps=[{"id": "t", "type": "timer", "duration": 10}]))
    e.pause("acme", eid)
    e.clock.advance(20)
    e.tick()
    assert status(e, eid) == "running"
    e.resume("acme", eid)
    assert status(e, eid) == "completed"


def test_terminate_closes_without_running_workflow_code_and_cancels_children():
    e = make_engine()
    e.put_definition("acme", activity_def(name="child", steps=[{"id": "a", "type": "activity", "activity": "x"}]))
    eid = put_and_start(e, activity_def(name="parent", steps=[{"id": "k", "type": "child", "workflow": "child"}]))
    cid = f"{eid}/s:k"
    assert status(e, cid) == "running"
    e.terminate("acme", eid, "ops")
    d = e.describe("acme", eid)
    assert d["status"] == "terminated" and status(e, cid) == "cancelled"
    assert e.stats()["tasks"].get("queued", 0) == 0
    assert e.check_integrity() == []


# ---- children ------------------------------------------------------------------

def test_child_workflow_result_flows_to_parent():
    e = make_engine()
    e.put_definition("acme", activity_def(name="child", steps=[{"id": "a", "type": "activity", "activity": "sq", "input": {"$expr": "input.n"}}],
                                          output={"$expr": "steps.a.output"}))
    eid = put_and_start(e, activity_def(name="parent", steps=[
        {"id": "k", "type": "child", "workflow": "child", "input": {"n": {"$expr": "input.n"}}},
        {"id": "z", "type": "compute", "value": {"$expr": "steps.k.output + 1"}}], output={"$expr": "steps.z.output"}), {"n": 6})
    drain(e, "acme", lambda t: t["input"] ** 2)
    assert e.describe("acme", eid)["result"] == 37
    assert e.describe("acme", eid)["children"] == [f"{eid}/s:k"]
    assert e.check_integrity() == []


def test_child_failure_fails_parent_and_compensates():
    e = make_engine()
    e.put_definition("acme", activity_def(name="child", steps=[{"id": "a", "type": "activity", "activity": "boom", "retry": {"max_attempts": 1}}]))
    eid = put_and_start(e, activity_def(name="parent", steps=[
        {"id": "pre", "type": "activity", "activity": "pre", "compensate": "undo.pre"},
        {"id": "k", "type": "child", "workflow": "child", "after": ["pre"]}]))
    seen = []

    def h(t):
        seen.append(t["activity"])
        if t["activity"] == "boom":
            raise RuntimeError("child broke")
    drain(e, "acme", h)
    assert seen == ["pre", "boom", "undo.pre"]
    assert status(e, eid) == "failed"


def test_cancelling_parent_cancels_running_child():
    e = make_engine()
    e.put_definition("acme", activity_def(name="child", steps=[{"id": "t", "type": "timer", "duration": 999}]))
    eid = put_and_start(e, activity_def(name="parent", steps=[{"id": "k", "type": "child", "workflow": "child"}]))
    e.cancel("acme", eid)
    assert status(e, eid) == "cancelled" and status(e, f"{eid}/s:k") == "cancelled"


def test_child_with_unknown_workflow_fails_the_step_not_the_engine():
    e = make_engine()
    eid = put_and_start(e, activity_def(name="parent", steps=[{"id": "k", "type": "child", "workflow": "ghost"}]))
    d = e.describe("acme", eid)
    assert d["status"] == "failed" and d["error"]["type"] == "workflow_not_registered"
    assert e.check_integrity() == []


def test_nested_three_levels_complete_synchronously_in_one_transaction():
    e = make_engine()
    e.put_definition("acme", activity_def(name="l3", steps=[{"id": "c", "type": "compute", "value": 3}], output={"$expr": "steps.c.output"}))
    e.put_definition("acme", activity_def(name="l2", steps=[{"id": "k", "type": "child", "workflow": "l3"}], output={"$expr": "steps.k.output + 10"}))
    eid = put_and_start(e, activity_def(name="l1", steps=[{"id": "k", "type": "child", "workflow": "l2"}], output={"$expr": "steps.k.output + 100"}))
    assert e.describe("acme", eid)["result"] == 113


# ---- code workflows, nondeterminism, versions ------------------------------------

def test_code_workflow_runs_and_registration_enforces_determinism():
    e = make_engine()

    def wf(ctx, input):
        a = yield ctx.activity("x", input)
        yield ctx.sleep(5)
        return {"a": a, "t": ctx.now()}
    e.registry.register_code("code-wf", 1, wf)

    def bad(ctx, input):
        import time
        return time.time()
    with pytest.raises(ValidationFailed, match="determinism"):
        e.registry.register_code("bad-wf", 1, bad)
    eid = e.start_execution("acme", "code-wf", 4)["id"]
    drain(e, "acme", lambda t: t["input"] + 1)
    e.clock.advance(5)
    e.tick()
    r = e.describe("acme", eid)["result"]
    assert r["a"] == 5 and r["t"] >= 1_000_005


def test_nondeterministic_deploy_marks_execution_stuck_then_redecide_after_fix():
    e = make_engine()

    def v1(ctx, input):
        yield ctx.activity("a")
        yield ctx.activity("b")
        return "done"

    def broken(ctx, input):
        yield ctx.activity("a")
        yield ctx.activity("DIFFERENT")
        return "done"
    e.registry.register_code("wf", 1, v1)
    eid = e.start_execution("acme", "wf", None)["id"]
    e.tasks.register_worker("acme", "w", ["default"], [], 1)
    t = e.tasks.poll("acme", "w")[0]
    e.tasks.complete("acme", "w", t["task_id"], 1, None)  # activity a done; b is scheduled
    t = e.tasks.poll("acme", "w")[0]
    e.registry.code["wf"][1] = broken  # bad deploy while b is running
    e.registry.invalidate()
    e.tasks.complete("acme", "w", t["task_id"], 1, None)  # this completion triggers a decision under the broken code
    d = e.describe("acme", eid)
    assert d["status"] == "running" and "NondeterminismError" in d["stuck"]
    assert "DecisionFailed" in types(e, eid)
    assert e.check_integrity() == []
    e.registry.code["wf"][1] = v1  # fix and roll back
    e.registry.invalidate()
    assert e.redecide("acme", eid)["stuck"] is None
    drain(e, "acme", lambda t: None)
    assert status(e, eid) == "completed"


def test_stuck_executions_are_retried_by_recover():
    e = make_engine()

    def wf(ctx, i):
        yield ctx.sleep(1)
        return 1
    e.registry.register_code("wf", 1, wf)
    eid = e.start_execution("acme", "wf", None)["id"]
    e.db.execute("UPDATE executions SET stuck='simulated' WHERE id=?", (eid,))
    e.clock.advance(1)
    e.tick()
    assert status(e, eid) == "running"  # the timer fired but the decision is withheld while stuck
    e.recover()
    assert status(e, eid) == "completed"


def test_missing_workflow_code_marks_stuck_instead_of_crashing():
    e = make_engine()

    def wf(ctx, i):
        yield ctx.sleep(1)
    e.registry.register_code("wf", 1, wf)
    eid = e.start_execution("acme", "wf", None)["id"]
    del e.registry.code["wf"]
    e.registry.invalidate()
    e.clock.advance(1)
    e.tick()
    assert "WorkflowNotRegistered" in e.describe("acme", eid)["stuck"]


def test_inflight_execution_stays_on_its_pinned_version():
    e = make_engine()
    e.put_definition("acme", activity_def(steps=[{"id": "a", "type": "activity", "activity": "old"}]))
    eid = e.start_execution("acme", "wf", None)["id"]
    e.put_definition("acme", activity_def(version=2, steps=[{"id": "a", "type": "activity", "activity": "new"}]))
    seen = []
    drain(e, "acme", lambda t: seen.append(t["activity"]))
    assert seen == ["old"] and e.describe("acme", eid)["version"] == 1


def test_migrate_allowed_for_additive_change_and_rejected_for_conflicting_one():
    e = make_engine()
    v1 = activity_def(steps=[{"id": "a", "type": "activity", "activity": "a"}, {"id": "b", "type": "activity", "activity": "b", "after": ["a"]}])
    v2_ok = activity_def(version=2, steps=[*v1["steps"], {"id": "c", "type": "activity", "activity": "c", "after": ["b"]}])
    v3_bad = activity_def(version=3, steps=[{"id": "a", "type": "activity", "activity": "RENAMED"}, v1["steps"][1]])
    for d in (v2_ok, v3_bad):
        e.put_definition("acme", d)
    eid = put_and_start(e, v1, version=1)
    with pytest.raises(Conflict) as ei:
        e.migrate("acme", eid, 3)
    assert "not compatible" in ei.value.message
    assert e.migrate("acme", eid, 2, dry_run=True)["migrated"] is False and e.describe("acme", eid)["version"] == 1
    res = e.migrate("acme", eid, 2)
    assert res["compatible"] and res["diff"]["added"] == ["c"] and res["diff"]["backward_compatible"]
    seen = []
    drain(e, "acme", lambda t: seen.append(t["activity"]))
    assert seen == ["a", "b", "c"] and status(e, eid) == "completed"
    with pytest.raises(InvalidState):
        e.migrate("acme", eid, 2)


# ---- atomicity and limits -----------------------------------------------------------

def test_crash_inside_a_decision_rolls_back_the_whole_transaction():
    e = make_engine()
    e.put_definition("acme", activity_def(steps=[{"id": "a", "type": "activity", "activity": "x"}, {"id": "b", "type": "activity", "activity": "y", "after": ["a"]}]))
    eid = e.start_execution("acme", "wf", None)["id"]
    e.tasks.register_worker("acme", "w", ["default"], [], 5)
    t = e.tasks.poll("acme", "w")[0]
    before = e.history("acme", eid)["events"]

    def crash(point):
        if point == "before_decision_completed":
            raise RuntimeError("power loss")
    e.faults = crash
    with pytest.raises(RuntimeError):
        e.tasks.complete("acme", "w", t["task_id"], 1, "A")
    e.faults = None
    assert e.history("acme", eid)["events"] == before  # neither the result nor the half-made decision survived
    assert e.check_integrity() == []
    e.clock.advance(31)
    e.tick()  # the lease expires and the activity is retried: no work is lost
    t2 = e.tasks.poll("acme", "w")[0]
    assert t2["attempt"] == 2
    e.tasks.complete("acme", "w", t2["task_id"], 2, "A")
    assert e.tasks.poll("acme", "w")[0]["activity"] == "y"


def test_history_limit_terminates_runaway_execution():
    e = make_engine(max_history_events=30)

    def loop(ctx, i):
        while True:
            yield ctx.sleep(0)
    e.registry.register_code("loop", 1, loop)
    eid = e.start_execution("acme", "loop", None)["id"]
    for _ in range(40):
        e.tick()
        if status(e, eid) != "running":
            break
    d = e.describe("acme", eid)
    assert d["status"] == "terminated" and d["error"]["reason"] == "history_limit_exceeded"


def test_integrity_checker_detects_corruption():
    e = make_engine()
    eid = put_and_start(e, activity_def())
    assert e.check_integrity() == []
    e.db.execute("DELETE FROM tasks WHERE exec_id=?", (eid,))
    assert any("open tasks" in p for p in e.check_integrity())
    e.db.execute("DELETE FROM events WHERE exec_id=? AND seq=2", (eid,))
    assert any("contiguous" in p for p in e.check_integrity())


def test_unknown_definition_status_and_missing_definition():
    e = make_engine()
    with pytest.raises(NotFound):
        e.get_definition("acme", "ghost")
    with pytest.raises(NotFound):
        e.set_definition_status("acme", "ghost", 1, "deprecated")
    with pytest.raises(ValidationFailed):
        e.set_definition_status("acme", "ghost", 1, "weird")


def test_approval_flow_through_engine_with_role_check():
    e = make_engine()
    from workflow_fabric.errors import Forbidden
    eid = put_and_start(e, activity_def(steps=[{"id": "ap", "type": "approval", "approvers": ["risk"]},
                                                {"id": "go", "type": "activity", "activity": "x", "when": "steps.ap.output.decision == 'approved'"}]))
    assert e.list_approvals("acme") == [{"execution_id": eid, "step": "ap", "approvers": ["risk"], "requested_at": 1_000_000.0}]
    with pytest.raises(Forbidden):
        e.decide_approval("acme", eid, "ap", "approved", "mallory", None, {"approver:finance"})
    e.decide_approval("acme", eid, "ap", "approved", "kim", "lgtm", {"approver:risk"})
    assert e.list_approvals("acme") == []
    with pytest.raises(InvalidState):
        e.decide_approval("acme", eid, "ap", "approved", "kim", None, {"tenant_admin"})
    drain(e, "acme", lambda t: 1)
    d = e.describe("acme", eid)
    assert d["status"] == "completed" and d["result"]["ap"] == {"decision": "approved", "by": "kim", "comment": "lgtm"}


def test_a_damaged_history_quarantines_the_execution_instead_of_failing_every_request():
    """Regression: replay raised a raw KeyError on an event missing its fields, so every call touching the execution failed."""
    e = make_engine()
    eid = put_and_start(e, activity_def())
    e.db.execute("UPDATE events SET data='{}' WHERE tenant='acme' AND exec_id=? AND type='ActivityScheduled'", (eid,))
    e.signal("acme", eid, "go", 1)  # must not raise
    d = e.describe("acme", eid)  # a damaged execution can still be inspected
    assert d["status"] == "running" and "history is malformed" in d["stuck"] and "malformed" in d["history_error"]
    assert "DecisionFailed" in types(e, eid)
    assert any("malformed" in p for p in e.check_integrity())  # and the integrity check reports it rather than crashing
