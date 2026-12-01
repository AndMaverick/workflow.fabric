"""Declarative workflows executed through the in-memory simulator."""
import pytest

from workflow_fabric.core.definition import Definition
from workflow_fabric.core.dsl import expr
from workflow_fabric.testing import Simulator


def D(steps, **kw):
    return Definition.from_dict({"name": "wf", "version": 1, "steps": steps, **kw})


def act(i, **kw):
    return {"id": i, "type": "activity", "activity": "do." + i, **kw}


def test_parallel_branches_are_scheduled_together_and_join_waits_for_both():
    s = Simulator(D([act("a"), act("b"), act("j", after=["a", "b"])]))
    assert sorted(s.open_activities) == ["s:a", "s:b"]
    s.complete("s:a", 1)
    assert sorted(s.open_activities) == ["s:b"]
    s.complete("s:b", 2)
    assert sorted(s.open_activities) == ["s:j"]
    s.complete("s:j", 3)
    assert s.status == "completed" and s.result == {"a": 1, "b": 2, "j": 3}


def test_input_mapping_between_steps():
    s = Simulator(D([act("a", input={"x": expr("input.n + 1")}), act("b", input=expr("steps.a.output"))]), {"n": 1})
    assert s.open_activities["s:a"]["input"] == {"x": 2}
    s.complete("s:a", {"y": 7})
    assert s.open_activities["s:b"]["input"] == {"y": 7}


def test_conditional_skip_unblocks_dependents():
    d = D([act("a"), act("b", when="steps.a.output > 5"), act("c", after=["b"])])
    s = Simulator(d)
    s.complete("s:a", 1)
    assert sorted(s.open_activities) == ["s:c"]
    s.complete("s:c", "x")
    assert s.result == {"a": 1, "c": "x"}  # skipped steps are absent from the default output


def test_conditional_taken_branch():
    s = Simulator(D([act("a"), act("b", when="steps.a.output > 5")]))
    s.complete("s:a", 9)
    assert "s:b" in s.open_activities


def test_compute_and_output_expression():
    d = D([act("a"), {"id": "c", "type": "compute", "value": {"$expr": "steps.a.output * 2"}}],
          output={"total": {"$expr": "steps.c.output"}})
    s = Simulator(d)
    s.complete("s:a", 21)
    assert s.result == {"total": 42}


def test_input_schema_violation_fails_without_scheduling():
    d = D([act("a")], input_schema={"type": "object", "required": ["n"]})
    s = Simulator(d, {})
    assert s.status == "failed" and s.error["type"] == "InvalidInput" and not s.open_activities


def test_timer_step():
    s = Simulator(D([{"id": "t", "type": "timer", "duration": 60}, act("a", after=["t"])]))
    assert "s:a" not in s.open_activities
    s.advance(59)
    assert "s:a" not in s.open_activities
    s.advance(1)
    assert "s:a" in s.open_activities


def test_dynamic_timer_duration_from_expression():
    s = Simulator(D([{"id": "t", "type": "timer", "duration": {"$expr": "input.wait"}}]), {"wait": 5})
    s.advance(5)
    assert s.status == "completed"


def test_invalid_dynamic_duration_fails_workflow():
    s = Simulator(D([{"id": "t", "type": "timer", "duration": {"$expr": "input.wait"}}]), {"wait": "soon"})
    assert s.status == "failed" and s.error["type"] == "ExpressionError"


def test_signal_step_receives_payload_and_cancels_timeout():
    d = D([{"id": "s", "type": "signal", "signal": "doc", "timeout": 100}, act("a", input=expr("steps.s.output"))])
    s = Simulator(d)
    s.signal("doc", {"id": 7})
    assert s.open_activities["s:a"]["input"] == {"id": 7}
    assert not s.open_timers  # timeout timer was cancelled


def test_signal_arriving_before_step_starts_is_buffered():
    d = D([act("a"), {"id": "s", "type": "signal", "signal": "early", "after": ["a"]}])
    s = Simulator(d)
    s.signal("early", "hi")
    s.complete("s:a")
    assert s.status == "completed" and s.result["s"] == "hi"


@pytest.mark.parametrize("on_timeout,status", [("fail", "failed"), ("continue", "completed")])
def test_signal_timeout_policy(on_timeout, status):
    s = Simulator(D([{"id": "s", "type": "signal", "signal": "x", "timeout": 10, "on_timeout": on_timeout}]))
    s.advance(10)
    assert s.status == status
    s.signal("x", 1)  # late signal is not an error


def test_late_signal_after_timeout_is_not_swallowed_by_abandoned_waiter():
    d = D([{"id": "s1", "type": "signal", "signal": "x", "timeout": 10, "on_timeout": "continue"},
           {"id": "s2", "type": "signal", "signal": "x", "after": ["s1"]}])
    s = Simulator(d)
    s.advance(10)
    s.signal("x", "for-s2")
    assert s.result["s2"] == "for-s2"


def approval_def(**kw):
    return D([{"id": "ap", "type": "approval", "approvers": ["risk"], **kw}, act("go", when="steps.ap.output.decision == 'approved'")])


def test_approval_approved_and_marker_recorded():
    s = Simulator(approval_def())
    assert any(e.type == "MarkerRecorded" and e.data["name"] == "approval.requested" for e in s.history)
    s.signal("approval.ap", {"decision": "approved", "by": "kim", "comment": "ok"})
    assert "s:go" in s.open_activities
    s.complete("s:go")
    assert s.result["ap"] == {"decision": "approved", "by": "kim", "comment": "ok"}


def test_approval_rejected_skips_dependents():
    s = Simulator(approval_def())
    s.signal("approval.ap", {"decision": "rejected", "by": "kim"})
    assert s.status == "completed" and "go" not in s.result


def test_approval_reject_policy_fail():
    s = Simulator(approval_def(reject_policy="fail"))
    s.signal("approval.ap", {"decision": "rejected"})
    assert s.status == "failed" and s.error["type"] == "ApprovalRejected"


@pytest.mark.parametrize("on_timeout,expect", [("reject", "rejected"), ("approve", "approved")])
def test_approval_timeout(on_timeout, expect):
    s = Simulator(approval_def(timeout=3600, on_timeout=on_timeout))
    s.advance(3600)
    out = s.result["ap"] if s.status == "completed" else None
    if expect == "rejected":
        assert out == {"decision": "rejected", "timed_out": True}
    else:
        assert "s:go" in s.open_activities


def test_approval_timeout_fail():
    s = Simulator(approval_def(timeout=5, on_timeout="fail"))
    s.advance(5)
    assert s.status == "failed" and s.error["type"] == "ApprovalTimeout"


def fan_def(**kw):
    body = {"activity": "work", "input": {"$expr": "item"}}
    return D([{"id": "f", "type": "fanout", "items": {"$expr": "input.xs"}, "body": body, "max_concurrency": 2, **kw},
              {"id": "tot", "type": "compute", "value": {"$expr": "sum(steps.f.output)"}}],
             output={"$expr": "steps.tot.output"})


def test_fanout_respects_max_concurrency_and_preserves_order():
    s = Simulator(fan_def(), {"xs": [1, 2, 3, 4, 5]})
    assert sorted(s.open_activities) == ["s:f#0", "s:f#1"]
    s.complete("s:f#1", 20)
    assert sorted(s.open_activities) == ["s:f#0", "s:f#2"]
    s.complete("s:f#0", 10)
    s.complete("s:f#2", 30)
    s.complete("s:f#3", 40)
    s.complete("s:f#4", 50)
    assert s.result == 150


def test_fanout_empty_list_completes_immediately():
    s = Simulator(fan_def(), {"xs": []})
    assert s.result == 0


def test_fanout_item_failure_fails_step_and_cancels_queued_siblings():
    s = Simulator(fan_def(), {"xs": [1, 2, 3, 4]})
    s.fail("s:f#0", "bad item")
    assert s.status == "failed" and s.error["details"]["error"]["index"] == 0
    assert not s.open_activities or all(k.startswith("c:") for k in s.open_activities)


def test_fanout_item_failure_continue_keeps_going():
    d = D([{"id": "f", "type": "fanout", "items": {"$expr": "input.xs"}, "on_item_failure": "continue",
            "body": {"activity": "work", "input": {"$expr": "item"}}},
           {"id": "tot", "type": "compute", "value": {"$expr": "sum([x for x in steps.f.output if x is not None])"}}],
          output={"$expr": "steps.tot.output"})
    s = Simulator(d, {"xs": [1, 2, 3]})
    s.fail("s:f#0")
    s.complete("s:f#1", 2)
    s.complete("s:f#2", 3)
    assert s.status == "completed" and s.result == 5


def test_fanout_items_must_be_list_and_bounded():
    s = Simulator(fan_def(), {"xs": "nope"})
    assert s.status == "failed" and s.error["type"] == "ExpressionError"
    s = Simulator(fan_def(), {"xs": list(range(10_001))})
    assert s.status == "failed" and s.error["type"] == "FanoutTooLarge"


def test_fanout_item_expression_error_after_partial_issue_is_clean():
    d = D([{"id": "f", "type": "fanout", "items": {"$expr": "input.xs"}, "max_concurrency": 5,
            "body": {"activity": "w", "input": {"$expr": "item.v"}}}])
    s = Simulator(d, {"xs": [{"v": 1}, {"nov": 2}]})
    assert s.status == "failed"
    assert all(k.startswith("s:f#") for k in s.open_activities) or not s.open_activities


def test_child_step_success_and_failure():
    d = D([{"id": "k", "type": "child", "workflow": "sub", "input": {"a": 1}}])
    s = Simulator(d)
    assert s.open_children["s:k"]["workflow"] == "sub"
    s.resolve_child("s:k", "completed", {"ok": True})
    assert s.result == {"k": {"ok": True}}
    s = Simulator(d)
    s.resolve_child("s:k", "failed", error={"type": "Boom", "message": "x"})
    assert s.status == "failed" and s.error["type"] == "Boom"


def test_on_failure_continue_lets_dependents_see_the_error():
    d = D([act("a", on_failure="continue"), act("b", after=["a"], input=expr("steps.a.error.message"))])
    s = Simulator(d)
    s.fail("s:a", "flaky")
    assert s.open_activities["s:b"]["input"] == "flaky"
    s.complete("s:b")
    assert s.status == "completed"


def test_activity_timeout_surfaces_as_failure():
    s = Simulator(D([act("a")]))
    s.time_out("s:a", "schedule_to_close")
    assert s.status == "failed" and s.error["type"] == "TimeoutError"


def test_runtime_expression_error_fails_step_not_engine():
    s = Simulator(D([act("a", input=expr("input.missing"))]), {})
    assert s.status == "failed" and s.error["type"] == "ExpressionError"


# ---- saga compensation -------------------------------------------------------

def saga():
    return D([act("a", compensate="undo.a"), act("b", after=["a"], compensate="undo.b"),
              act("c", after=["b"], compensate={"activity": "undo.c", "input": {"id": {"$expr": "result.id"}}}),
              act("d", after=["c"], compensate="undo.d")])


def test_compensation_runs_in_reverse_completion_order_and_only_for_completed_steps():
    s = Simulator(saga())
    for k, r in (("s:a", 1), ("s:b", 2), ("s:c", {"id": 33})):
        s.complete(k, r)
    s.fail("s:d", "disk full")
    order = []
    while s.open_activities:
        k = next(iter(s.open_activities))
        order.append((k, s.open_activities[k]["activity"], s.open_activities[k]["input"]))
        s.complete(k)
    assert [o[0] for o in order] == ["c:c", "c:b", "c:a"]
    assert order[0][2] == {"id": 33}  # templated compensation input
    assert order[1][2] == 2  # default compensation input is the step's result
    assert s.status == "failed"
    assert [r["status"] for r in s.error["details"]["compensation"]] == ["compensated"] * 3


def test_compensation_order_follows_completion_order_not_definition_order():
    d = D([act("a", compensate="u.a"), act("b", compensate="u.b"), act("c", after=["a", "b"], input=1)])
    s = Simulator(d)
    s.complete("s:b", 1)
    s.complete("s:a", 1)  # b completed first, then a
    s.fail("s:c")
    first = next(iter(s.open_activities))
    assert first == "c:a"  # reverse of completion: a was last to complete
    s.complete("c:a")
    assert next(iter(s.open_activities)) == "c:b"


def test_compensation_failure_is_reported_and_remaining_compensations_still_run():
    s = Simulator(saga())
    for k in ("s:a", "s:b", "s:c"):
        s.complete(k, {"id": 1})
    s.fail("s:d")
    s.fail("c:c", "undo failed")
    s.complete("c:b")
    s.complete("c:a")
    rep = s.error["details"]["compensation"]
    assert [(r["step"], r["status"]) for r in rep] == [("c", "failed"), ("b", "compensated"), ("a", "compensated")]


def test_failure_policy_fail_skips_compensation():
    d = D([act("a", compensate="u"), act("b", after=["a"])], failure_policy="fail")
    s = Simulator(d)
    s.complete("s:a")
    s.fail("s:b")
    assert s.status == "failed" and not s.open_activities


def test_in_flight_sibling_that_completes_after_failure_is_compensated():
    d = D([act("a", compensate="u.a"), act("b", compensate="u.b")])
    s = Simulator(d)
    s.lease("s:a")  # a is mid-execution on a worker; cannot be recalled
    s.fail("s:b", "x")
    assert "s:a" in s.open_activities and s.status == "running"
    s.complete("s:a", "done-late")
    assert list(s.open_activities) == ["c:a"]
    s.complete("c:a")
    assert s.status == "failed"


def test_queued_sibling_is_cancelled_when_another_step_fails():
    d = D([act("a"), act("b")])
    s = Simulator(d)
    s.fail("s:a")
    assert s.status == "failed" and "ActivityCancelled" in s.event_types()


def test_fanout_items_are_compensated_in_reverse_order():
    body = {"activity": "w", "input": {"$expr": "item"}, "compensate": {"activity": "undo", "input": {"$expr": "result"}}}
    d = D([{"id": "f", "type": "fanout", "items": {"$expr": "input.xs"}, "body": body, "max_concurrency": 3},
           act("z", after=["f"])])
    s = Simulator(d, {"xs": ["p", "q", "r"]})
    for i, v in ((1, "Q"), (0, "P"), (2, "R")):
        s.complete(f"s:f#{i}", v)
    s.fail("s:z")
    seen = []
    while s.open_activities:
        k = next(iter(s.open_activities))
        seen.append((k, s.open_activities[k]["input"]))
        s.complete(k)
    assert seen == [("c:f#2", "R"), ("c:f#0", "P"), ("c:f#1", "Q")]


# ---- cancellation ------------------------------------------------------------

def test_cancel_cancels_queued_work_then_compensates_completed_steps():
    d = D([act("a", compensate="u.a"), act("b", after=["a"]), act("c", after=["b"])])
    s = Simulator(d)
    s.complete("s:a", 1)
    s.cancel("user asked")
    assert list(s.open_activities) == ["c:a"]  # b was queued, so it is cancelled immediately
    s.complete("c:a")
    assert s.status == "cancelled"


def test_cancel_waits_for_leased_activity_to_report():
    s = Simulator(D([act("a", compensate="u.a")]))
    s.lease("s:a")
    s.cancel()
    assert s.status == "running" and "ActivityCancelRequested" in s.event_types()
    s.complete("s:a", "finished anyway")
    assert list(s.open_activities) == ["c:a"]
    s.complete("c:a")
    assert s.status == "cancelled"


def test_cancel_policy_none_skips_compensation():
    s = Simulator(D([act("a", compensate="u.a"), act("b", after=["a"])], cancel_policy="none"))
    s.complete("s:a")
    s.cancel()
    assert s.status == "cancelled" and not s.open_activities


def test_cancel_during_compensation_does_not_abandon_the_saga():
    d = D([act("a", compensate="u.a"), act("b", after=["a"], compensate="u.b"), act("c", after=["b"])])
    s = Simulator(d)
    s.complete("s:a")
    s.complete("s:b")
    s.fail("s:c")
    s.cancel()  # arrives while c:b is running
    assert list(s.open_activities) == ["c:b"]
    s.complete("c:b")
    s.complete("c:a")
    assert s.status == "failed"


def test_cancel_pending_timer_and_signal_wait():
    s = Simulator(D([{"id": "t", "type": "timer", "duration": 1000}]))
    s.cancel()
    assert s.status == "cancelled" and not s.open_timers
