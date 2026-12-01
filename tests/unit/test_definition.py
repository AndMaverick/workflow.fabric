import json

import pytest

from workflow_fabric.core.definition import ActivityOptions, Definition, topological_order
from workflow_fabric.core.dsl import Workflow, expr
from workflow_fabric.errors import DefinitionError, ValidationFailed


def mk(steps, **kw):
    return {"name": "wf", "version": 1, "steps": steps, **kw}


def act(i, **kw):
    return {"id": i, "type": "activity", "activity": "a." + i, **kw}


def problems(d):
    with pytest.raises(DefinitionError) as ei:
        Definition.from_dict(d)
    return ei.value.problems


def test_dependencies_inferred_from_expressions_and_explicit_after():
    d = Definition.from_dict(mk([
        act("a"), act("b", input={"x": expr("steps.a.output")}), act("c", after=["a"], when="steps.b.output > 1"),
        {"id": "t", "type": "timer", "duration": 5},
    ]))
    assert d.deps == {"a": (), "b": ("a",), "c": ("a", "b"), "t": ()}
    assert d.levels() == [["a", "t"], ["b"], ["c"]]


def test_cycle_detected_with_path():
    p = problems(mk([act("a", after=["c"]), act("b", after=["a"]), act("c", after=["b"])]))
    assert any("cycle" in x for x in p)
    cyc = next(x for x in p if "cycle" in x).split(": ")[1].split(" -> ")
    assert cyc[0] == cyc[-1] and set(cyc) == {"a", "b", "c"}


def test_self_dependency_and_unknown_reference():
    p = problems(mk([act("a", after=["a"]), act("b", input={"$expr": "steps.ghost.output"})]))
    assert any("depends on itself" in x for x in p)
    assert any("unknown step 'ghost'" in x for x in p)


@pytest.mark.parametrize("raw,fragment", [
    ([], "must be a JSON object"),
    ({"name": "x", "version": 1, "steps": []}, "non-empty"),
    ({"name": "9x", "version": 1, "steps": [act("a")]}, "name must match"),
    ({"name": "x", "version": 0, "steps": [act("a")]}, "version"),
    (mk([act("a"), act("a")]), "duplicate step id"),
    (mk([{"id": "a", "type": "magic"}]), "type must be one of"),
    (mk([{"id": "a b", "type": "timer", "duration": 1}]), "id must match"),
    (mk([act("a", bogus=1)]), "unknown key 'bogus'"),
    (mk([act("a")], bogus=1), "unknown top-level key"),
    (mk([{"id": "t", "type": "timer"}]), "duration required"),
    (mk([{"id": "t", "type": "timer", "duration": -1}]), "duration"),
    (mk([act("a", retry={"max_attempts": 0})]), "max_attempts"),
    (mk([act("a", priority=500)]), "priority"),
    (mk([act("a", timeouts={"start_to_close": -1})]), "timeouts"),
    (mk([act("a", when="1 +")]), "syntax error"),
    (mk([act("a", input={"$expr": "nope.x"})]), "unknown name"),
    (mk([act("a", compensate={"activity": ""})]), "compensate"),
    (mk([{"id": "f", "type": "fanout", "items": [1], "body": {"activity": ""}}]), "body activity"),
    (mk([{"id": "f", "type": "fanout", "items": [1], "body": 3}]), "body must be an object"),
    (mk([{"id": "f", "type": "fanout", "items": [1], "body": {"activity": "x"}, "max_concurrency": 0}]), "max_concurrency"),
    (mk([{"id": "s", "type": "signal", "signal": "x y"}]), "signal name"),
    (mk([{"id": "p", "type": "approval", "approvers": "bob"}]), "approvers"),
    (mk([{"id": "c", "type": "child", "workflow": "bad name"}]), "workflow name"),
    (mk([act("a")], execution_timeout=-5), "execution_timeout"),
    (mk([act("a")], failure_policy="maybe"), "failure_policy"),
    (mk([act("a")], input_schema={"type": "bogus"}), "invalid type"),
    (mk([act("a")], defaults={"cost": 0}), "defaults"),
    (mk([act("a")], output={"$expr": "steps.ghost.output"}), "output references unknown"),
    (mk([act("a", compensate={"activity": "u", "input": {"$expr": "steps.ghost.output"}})]), "unknown step 'ghost'"),
])
def test_invalid_definitions_report_problems(raw, fragment):
    assert any(fragment in p for p in problems(raw)), problems(raw)


def test_all_problems_are_reported_together():
    p = problems(mk([act("a", bogus=1), act("a"), {"id": "c", "type": "nope"}]))
    assert len(p) == 3


def test_roundtrip_is_stable_for_every_step_type():
    d = Definition.from_dict(mk([
        act("a", compensate={"activity": "undo", "input": {"$expr": "result"}}, retry={"max_attempts": 4},
            timeouts={"heartbeat": 10}, capabilities=["gpu"], concurrency_key="pay", cost=2, priority=5),
        {"id": "t", "type": "timer", "duration": 3},
        {"id": "s", "type": "signal", "signal": "go", "timeout": 5, "on_timeout": "continue"},
        {"id": "p", "type": "approval", "approvers": ["risk"], "timeout": 60, "on_timeout": "approve"},
        {"id": "k", "type": "child", "workflow": "sub", "version": 2, "input": {"x": 1}},
        {"id": "f", "type": "fanout", "items": {"$expr": "input.xs"}, "max_concurrency": 3,
         "body": {"activity": "w", "input": {"$expr": "item"}, "compensate": {"activity": "wu"}}},
        {"id": "c", "type": "compute", "value": {"$expr": "len(steps.f.output)"}},
    ], output={"$expr": "steps.c.output"}, defaults={"retry": {"max_attempts": 2}}, execution_timeout=100))
    again = Definition.from_dict(json.loads(json.dumps(d.to_dict())))
    assert again.to_dict() == d.to_dict() and again.canonical() == d.canonical()


def test_dsl_builds_same_as_json():
    d1 = (Workflow("w", 3).activity("a", "x").timer("t", 1, after=["a"]).compute("c", expr("1+1")).build())
    d2 = Definition.from_dict(d1.to_dict())
    assert d1.to_dict() == d2.to_dict() and d1.version == 3


def test_options_overlay_defaults():
    d = Definition.from_dict(mk([act("a", priority=3)], defaults={"task_queue": "q9", "retry": {"max_attempts": 7}}))
    o = d.options_for(d.step("a").options)
    assert (o.task_queue, o.priority, o.retry.max_attempts) == ("q9", 3, 7)


def test_activity_options_validation():
    for bad in ({"task_queue": "bad queue"}, {"capabilities": "gpu"}, {"cost": True}, {"concurrency_key": 1},
                {"timeouts": {"nope": 1}}, {"unknown": 1}, [1]):
        with pytest.raises(ValidationFailed):
            ActivityOptions.from_dict(bad)


def test_topological_order_is_stable_and_detects_cycles():
    order, cyc = topological_order(["c", "b", "a"], {"c": (), "b": ("c",), "a": ("b",)})
    assert order == ["c", "b", "a"] and cyc == []
    order, cyc = topological_order(["a", "b"], {"a": ("b",), "b": ("a",)})
    assert order == [] and cyc[0] == cyc[-1]


def test_step_count_limit():
    with pytest.raises(DefinitionError):
        Definition.from_dict(mk([{"id": f"s{i}", "type": "timer", "duration": 1} for i in range(501)]))
