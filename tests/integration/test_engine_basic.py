import pytest

from tests.helpers import NonRetryable, activity_def, drain, make_engine, put_and_start, status, types
from workflow_fabric.errors import Conflict, NotFound, QuotaExceeded, ValidationFailed


def test_start_runs_activity_and_completes_with_result():
    e = make_engine()
    eid = put_and_start(e, activity_def(steps=[{"id": "a", "type": "activity", "activity": "x", "input": {"$expr": "input.n"}}]), {"n": 7})
    seen = []
    drain(e, "acme", lambda t: seen.append(t["input"]) or {"doubled": t["input"] * 2})
    d = e.describe("acme", eid)
    assert d["status"] == "completed" and d["result"] == {"a": {"doubled": 14}} and seen == [7]
    assert types(e, eid) == ["ExecutionStarted", "ActivityScheduled", "DecisionCompleted", "ActivityCompleted",
                             "ExecutionCompleted", "DecisionCompleted"]
    assert e.check_integrity() == []


def test_start_is_idempotent_by_execution_id():
    e = make_engine()
    e.put_definition("acme", activity_def())
    a = e.start_execution("acme", "wf", {"k": 1}, execution_id="order-1")
    b = e.start_execution("acme", "wf", {"k": 1}, execution_id="order-1")
    assert a["id"] == b["id"] and b["already_started"] and not a["already_started"]
    assert len(e.list_executions("acme")["executions"]) == 1
    with pytest.raises(Conflict):
        e.start_execution("acme", "wf", {"k": 2}, execution_id="order-1")


def test_input_is_validated_before_anything_is_created():
    e = make_engine()
    e.put_definition("acme", activity_def(input_schema={"type": "object", "required": ["n"]}))
    with pytest.raises(ValidationFailed):
        e.start_execution("acme", "wf", {})
    assert e.list_executions("acme")["executions"] == []
    with pytest.raises(ValidationFailed):
        e.start_execution("acme", "wf", {"n": float("nan")})
    with pytest.raises(ValidationFailed):
        e.start_execution("acme", "wf", {"n": 1}, execution_id="bad id!")


def test_definition_versions_are_immutable_and_idempotent():
    e = make_engine()
    assert e.put_definition("acme", activity_def())["created"] is True
    assert e.put_definition("acme", activity_def())["created"] is False
    with pytest.raises(Conflict):
        e.put_definition("acme", activity_def(steps=[{"id": "z", "type": "timer", "duration": 1}]))
    e.put_definition("acme", activity_def(version=2, steps=[{"id": "z", "type": "timer", "duration": 1}]))
    assert e.start_execution("acme", "wf", None)["version"] == 2  # latest active
    e.set_definition_status("acme", "wf", 2, "deprecated")
    assert e.start_execution("acme", "wf", None)["version"] == 1
    assert e.start_execution("acme", "wf", None, version=2)["version"] == 2  # explicit pin still allowed


def test_unknown_workflow_and_unknown_tenant():
    e = make_engine()
    from workflow_fabric.errors import WorkflowNotRegistered
    with pytest.raises(WorkflowNotRegistered):
        e.start_execution("acme", "nope", None)
    with pytest.raises(NotFound):
        e.start_execution("ghost", "wf", None)


def test_running_execution_quota():
    e = make_engine()
    e.update_tenant("acme", quotas={"max_running_executions": 2})
    e.put_definition("acme", activity_def())
    e.start_execution("acme", "wf", None)
    e.start_execution("acme", "wf", None)
    with pytest.raises(QuotaExceeded):
        e.start_execution("acme", "wf", None)
    drain(e, "acme", lambda t: 1)
    e.start_execution("acme", "wf", None)  # capacity freed once executions close


def test_tenant_isolation_in_every_read_and_control():
    e = make_engine(tenants=("acme", "globex"))
    e.put_definition("acme", activity_def())
    eid = e.start_execution("acme", "wf", None)["id"]
    for call in (lambda: e.describe("globex", eid), lambda: e.history("globex", eid), lambda: e.cancel("globex", eid),
                 lambda: e.signal("globex", eid, "x"), lambda: e.terminate("globex", eid), lambda: e.pause("globex", eid)):
        with pytest.raises(NotFound):
            call()
    assert e.list_executions("globex")["executions"] == []
    from workflow_fabric.errors import WorkflowNotRegistered
    with pytest.raises(WorkflowNotRegistered):
        e.start_execution("globex", "wf", None)  # definitions are per tenant
    e.tasks.register_worker("globex", "w", ["default"], [], 1)
    assert e.tasks.poll("globex", "w") == []


def test_list_executions_pagination_and_filters():
    e = make_engine()
    e.put_definition("acme", activity_def())
    ids = [e.start_execution("acme", "wf", {"i": i}, execution_id=f"e{i}")["id"] for i in range(5)]
    e.cancel("acme", "e0")
    seen, cursor = [], None
    while True:
        page = e.list_executions("acme", limit=2, cursor=cursor)
        seen += [x["id"] for x in page["executions"]]
        cursor = page["next_cursor"]
        if not cursor:
            break
    assert seen == ids
    assert [x["id"] for x in e.list_executions("acme", status="cancelled")["executions"]] == ["e0"]
    assert len(e.list_executions("acme", workflow="wf", status="running")["executions"]) == 4
    with pytest.raises(ValidationFailed):
        e.list_executions("acme", cursor="garbage")


def test_activity_failure_without_retry_fails_execution():
    e = make_engine()
    eid = put_and_start(e, activity_def(steps=[{"id": "a", "type": "activity", "activity": "x", "retry": {"max_attempts": 1}}]))

    def boom(t):
        raise RuntimeError("kaput")
    drain(e, "acme", boom)
    d = e.describe("acme", eid)
    assert d["status"] == "failed" and d["error"]["details"]["error"]["message"] == "kaput"


def test_non_retryable_error_skips_remaining_attempts():
    e = make_engine()
    eid = put_and_start(e, activity_def(steps=[{"id": "a", "type": "activity", "activity": "x", "retry": {"max_attempts": 5, "initial_interval": 0}}]))
    calls = []

    def h(t):
        calls.append(t["attempt"])
        raise NonRetryable("fatal")
    drain(e, "acme", h)
    assert calls == [1] and status(e, eid) == "failed"


def test_history_listing_supports_after_and_limit():
    e = make_engine()
    eid = put_and_start(e, activity_def())
    h = e.history("acme", eid, after=1, limit=2)["events"]
    assert [x["seq"] for x in h] == [2, 3]


def test_describe_shows_open_work():
    e = make_engine()
    eid = put_and_start(e, activity_def(steps=[{"id": "t", "type": "timer", "duration": 30}, {"id": "a", "type": "activity", "activity": "x", "after": ["t"]}]))
    d = e.describe("acme", eid)
    assert d["open_timers"][0]["key"] == "s:t" and d["open_activities"] == []
    e.clock.advance(30)
    e.tick()
    d = e.describe("acme", eid)
    assert d["open_activities"][0]["activity"] == "x" and d["open_activities"][0]["state"] == "queued"
