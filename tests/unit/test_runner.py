"""Code workflows, replay semantics and nondeterminism detection."""
import pytest

from workflow_fabric.core import events as ev
from workflow_fabric.core.runner import (ActivityFailure, FutureCancelled, WorkflowCancelled, WorkflowCodeError,
                                         WorkflowFailure, replay)
from workflow_fabric.errors import NondeterminismError
from workflow_fabric.testing import Simulator


def seq_wf(ctx, input):
    a = yield ctx.activity("first", {"n": input})
    b = yield ctx.activity("second", {"a": a})
    return {"a": a, "b": b}


def test_sequential_activities_and_replay_is_stable():
    s = Simulator(seq_wf, 5)
    assert list(s.open_activities) == ["c1"]
    s.complete("c1", 10)
    assert s.open_activities["c2"]["input"] == {"a": 10}
    s.complete("c2", 20)
    assert s.result == {"a": 10, "b": 20}
    d = replay(seq_wf, "sim-1", s.history)  # replaying a closed history issues nothing and does not raise
    assert d.commands == [] and d.closed


def test_all_waits_for_every_future_and_preserves_order():
    def wf(ctx, input):
        fs = [ctx.activity("w", {"i": i}) for i in range(3)]
        return (yield ctx.all(fs))
    s = Simulator(wf)
    s.complete("c3", "C")
    s.complete("c1", "A")
    assert s.status == "running"
    s.complete("c2", "B")
    assert s.result == ["A", "B", "C"]


def test_all_fails_fast_and_return_exceptions_collects():
    def failfast(ctx, input):
        return (yield ctx.all([ctx.activity("a"), ctx.activity("b")]))

    def collect(ctx, input):
        out = yield ctx.all([ctx.activity("a"), ctx.activity("b")], return_exceptions=True)
        return [isinstance(x, ActivityFailure) for x in out]
    s = Simulator(failfast)
    s.fail("c2", "x")
    assert s.status == "failed"
    s = Simulator(collect)
    s.fail("c1")
    s.complete("c2", 1)
    assert s.result == [True, False]


def test_any_returns_lowest_ready_index_and_value():
    def wf(ctx, input):
        i, v = yield ctx.any([ctx.activity("slow"), ctx.sleep(10)])
        return {"winner": i, "value": v}
    s = Simulator(wf)
    s.advance(10)
    assert s.result == {"winner": 1, "value": None}


def test_activity_failure_can_be_caught_and_workflow_continues():
    def wf(ctx, input):
        try:
            yield ctx.activity("risky")
        except ActivityFailure as e:
            return {"caught": e.type}
    s = Simulator(wf)
    s.fail("c1", "x", "Flaky")
    assert s.result == {"caught": "Flaky"}


def test_uncaught_activity_failure_fails_workflow_with_source():
    s = Simulator(lambda ctx, i: (yield ctx.activity("risky")))
    s.fail("c1", "x", "Flaky")
    assert s.status == "failed" and s.error["type"] == "Flaky" and s.error["source"] == "activity"


def test_workflow_failure_carries_type_and_details():
    def wf(ctx, input):
        raise WorkflowFailure("nope", "BusinessRule", {"code": 7})
        yield
    s = Simulator(wf)
    assert s.error == {"type": "BusinessRule", "message": "nope", "details": {"code": 7}}


def test_non_generator_workflow_completes_immediately():
    s = Simulator(lambda ctx, i: {"echo": i}, 3)
    assert s.result == {"echo": 3}


def test_non_json_result_fails_workflow():
    s = Simulator(lambda ctx, i: {"x": object()})
    assert s.status == "failed" and s.error["type"] == "InvalidResult"


def test_unhandled_exception_is_a_code_defect_not_a_workflow_outcome():
    def wf(ctx, input):
        yield ctx.sleep(1)
        raise KeyError("oops")
    s = Simulator(wf)
    with pytest.raises(WorkflowCodeError):
        s.advance(1)
    assert s.status == "running"  # nothing was recorded for the broken decision


def test_yielding_a_non_future_is_a_defect():
    def wf(ctx, input):
        yield 5
    with pytest.raises(WorkflowCodeError, match="only futures"):
        Simulator(wf)


def test_signals_buffer_until_awaited_and_are_consumed_in_order():
    def wf(ctx, input):
        yield ctx.sleep(5)
        a = yield ctx.wait_signal("n")
        b = yield ctx.wait_signal("n")
        return [a, b]
    s = Simulator(wf)
    s.signal("n", 1)
    s.signal("n", 2)
    s.advance(5)
    assert s.result == [1, 2]


def test_signal_with_timeout_pattern_and_waiter_cancel():
    def wf(ctx, input):
        sig, timer = ctx.wait_signal("go"), ctx.sleep(10)
        i, v = yield ctx.any([sig, timer])
        if i == 1:
            sig.cancel()
        else:
            timer.cancel()
        nxt = yield ctx.wait_signal("go")
        return {"first": i, "second": nxt}
    s = Simulator(wf)
    s.advance(10)
    s.signal("go", "late")
    assert s.result == {"first": 1, "second": "late"}


def test_cancel_uncaught_cancels_execution_and_cleans_outstanding_commands():
    s = Simulator(lambda ctx, i: (yield ctx.sleep(100)))
    s.cancel("stop")
    assert s.status == "cancelled" and not s.open_timers


def test_cancel_can_be_caught_for_cleanup():
    def wf(ctx, input):
        try:
            yield ctx.sleep(100)
        except WorkflowCancelled:
            assert ctx.cancel_requested
            yield ctx.activity("cleanup")
            return "cleaned"
    s = Simulator(wf)
    s.cancel()
    assert list(s.open_activities) == ["c2"]
    s.complete("c2")
    assert s.status == "completed" and s.result == "cleaned"


def test_cancelled_child_future_raises_future_cancelled():
    def wf(ctx, input):
        f = ctx.activity("a")
        f.cancel()
        try:
            yield f
        except FutureCancelled:
            return "cancelled-future"
    s = Simulator(wf)
    assert s.result == "cancelled-future"


def test_child_workflow_command_and_failure_propagation():
    def wf(ctx, input):
        try:
            return (yield ctx.child("sub", {"x": 1}, version=2))
        except ActivityFailure as e:
            return {"child_failed": e.type}
    s = Simulator(wf)
    assert s.open_children["c1"]["workflow"] == "sub" and s.open_children["c1"]["version"] == 2
    s.resolve_child("c1", "failed", error={"type": "Bad", "message": "m"})
    assert s.result == {"child_failed": "Bad"}


# ---- deterministic facilities -------------------------------------------------

def test_now_random_uuid_are_stable_across_replays():
    seen = []

    def wf(ctx, input):
        seen.append((ctx.now(), ctx.random(), ctx.uuid()))
        yield ctx.sleep(1)
        seen.append((ctx.now(), ctx.random(), ctx.uuid()))
        yield ctx.sleep(1)
        return seen[-1]
    s = Simulator(wf, execution_id="same")
    s.advance(1)
    s.advance(1)
    first, second = seen[0], seen[-1]
    # every re-execution of the same prefix reproduced identical values
    assert seen.count(first) >= 3 and first[0] != second[0]
    s2 = Simulator(wf, execution_id="other")
    assert seen[-1] != first and s2.status == "running"


def test_side_effect_runs_once_and_is_replayed_from_history():
    calls = []

    def wf(ctx, input):
        v = ctx.side_effect("token", lambda: calls.append(1) or "tok-%d" % len(calls))
        yield ctx.sleep(1)
        yield ctx.sleep(1)
        return v
    s = Simulator(wf)
    s.advance(1)
    s.advance(1)
    assert s.result == "tok-1" and len(calls) == 1


def test_marker_recorded_in_history():
    def wf(ctx, input):
        ctx.marker("audit", {"who": "x"})
        return 1
    s = Simulator(wf)
    assert any(e.type == ev.MARKER_RECORDED and e.data["value"] == {"who": "x"} for e in s.history)


def test_patched_is_true_for_new_executions_false_for_old_histories():
    def old(ctx, input):
        yield ctx.activity("legacy")
        return "old"

    def new(ctx, input):
        if ctx.patched("use-new-step"):
            yield ctx.activity("modern")
        else:
            yield ctx.activity("legacy")
        return "done"
    fresh = Simulator(new)
    assert fresh.open_activities["c1"]["activity"] == "modern"
    in_flight = Simulator(old)  # started before the deploy
    in_flight.fn = new          # the new code is deployed
    d = replay(new, "sim-1", in_flight.history)
    assert d.commands == []  # replay under new code agrees with the old history: no divergence
    in_flight.complete("c1", 1)
    assert in_flight.status == "completed"


# ---- nondeterminism detection ---------------------------------------------------

def history_of(fn, drive):
    s = Simulator(fn)
    drive(s)
    return s


def test_changed_activity_name_is_detected():
    def v1(ctx, i):
        yield ctx.activity("a")
        yield ctx.activity("b")

    def v2(ctx, i):
        yield ctx.activity("a")
        yield ctx.activity("CHANGED")
    s = history_of(v1, lambda s: s.complete("c1"))
    with pytest.raises(NondeterminismError) as ei:
        replay(v2, "sim-1", s.history)
    assert ei.value.details["changed"] == ["c2"] or ei.value.details["changed"] == []


def test_changed_input_is_detected():
    def v1(ctx, i):
        yield ctx.activity("a", {"x": 1})

    def v2(ctx, i):
        yield ctx.activity("a", {"x": 2})
    s = Simulator(v1)
    with pytest.raises(NondeterminismError, match="changed"):
        replay(v2, "sim-1", s.history)


def test_extra_command_in_historical_batch_is_detected():
    def v1(ctx, i):
        yield ctx.activity("a")

    def v2(ctx, i):
        ctx.activity("extra")
        yield ctx.activity("a")
    s = Simulator(v1)
    s.complete("c1")
    with pytest.raises(NondeterminismError, match="unexpected"):
        replay(v2, "sim-1", s.history)


def test_missing_command_is_detected():
    def v1(ctx, i):
        yield ctx.activity("a")
        yield ctx.activity("b")

    def v2(ctx, i):
        yield ctx.sleep(1)
    s = Simulator(v1)
    with pytest.raises(NondeterminismError):
        replay(v2, "sim-1", s.history)


def test_result_that_differs_on_replay_is_detected():
    def v1(ctx, i):
        yield ctx.sleep(1)
        return "A"

    def v2(ctx, i):
        yield ctx.sleep(1)
        return "B"
    s = Simulator(v1)
    s.advance(1)
    with pytest.raises(NondeterminismError):
        replay(v2, "sim-1", s.history)


def test_nondeterministic_input_derived_from_wall_clock_is_detected():
    import time as _t

    def wf(ctx, i):
        yield ctx.sleep(1)
        yield ctx.activity("a", {"t": _t.time_ns()})  # violates the contract
    s = Simulator(wf)
    s.advance(1)
    with pytest.raises(NondeterminismError):
        replay(wf, "sim-1", s.history)


def test_resolution_for_unknown_command_key_is_detected():
    s = Simulator(seq_wf, 1)
    s.append(ev.ACTIVITY_COMPLETED, {"key": "c99", "result": 1})
    with pytest.raises(NondeterminismError, match="never issued"):
        replay(seq_wf, "sim-1", s.history)


def test_duplicate_resolution_is_detected():
    s = Simulator(seq_wf, 1)
    s.complete("c1", 1)
    s.append(ev.ACTIVITY_COMPLETED, {"key": "c1", "result": 2})
    with pytest.raises(NondeterminismError, match="twice"):
        replay(seq_wf, "sim-1", s.history)


def test_duplicate_explicit_key_is_rejected():
    def wf(ctx, i):
        ctx.activity("a", key="same")
        ctx.activity("b", key="same")
        yield ctx.sleep(1)
    with pytest.raises(NondeterminismError, match="twice"):
        Simulator(wf)


def test_sleep_argument_validation():
    from workflow_fabric.core.runner import WorkflowError

    def wf(ctx, i):
        yield ctx.sleep(-1)
    with pytest.raises(WorkflowCodeError):
        Simulator(wf)
    assert issubclass(WorkflowError, Exception)


def test_events_after_forced_termination_do_not_wake_code():
    s = Simulator(lambda ctx, i: (yield ctx.sleep(5)))
    s.append(ev.EXECUTION_TERMINATED, {})
    s.append(ev.TIMER_FIRED, {"key": "c1"})
    d = replay(s.fn, "sim-1", s.history)
    assert d.closed and d.commands == []
