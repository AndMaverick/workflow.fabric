"""Dispatch: priority, capabilities, slots, concurrency controls, fairness (measured)."""
from collections import Counter

import pytest

from tests.helpers import activity_def, make_engine, put_and_start
from workflow_fabric.errors import ValidationFailed


def fan_def(n, **opts):
    return activity_def(name="fan", steps=[{"id": "f", "type": "fanout", "items": {"$expr": "range(%d)" % n}, "max_concurrency": 1000,
                                             "body": {"activity": "work", "input": {"$expr": "item"}, **opts}}])


def start_backlog(e, tenant, n, **opts):
    e.put_definition(tenant, fan_def(n, **opts))
    return e.start_execution(tenant, "fan", None)["id"]


def test_higher_priority_task_is_dispatched_first_within_a_tenant():
    e = make_engine()
    e.put_definition("acme", activity_def(name="lo", steps=[{"id": "a", "type": "activity", "activity": "lo", "priority": -5}]))
    e.put_definition("acme", activity_def(name="hi", steps=[{"id": "a", "type": "activity", "activity": "hi", "priority": 50}]))
    e.put_definition("acme", activity_def(name="mid", steps=[{"id": "a", "type": "activity", "activity": "mid"}]))
    for n in ("lo", "mid", "hi"):
        e.start_execution("acme", n, None)
    e.tasks.register_worker("acme", "w", ["default"], [], 10)
    assert [t["activity"] for t in e.tasks.poll("acme", "w", 3)] == ["hi", "mid", "lo"]


def test_equal_priority_is_fifo():
    e = make_engine()
    e.put_definition("acme", activity_def(steps=[{"id": "a", "type": "activity", "activity": "x", "input": {"$expr": "input.i"}}]))
    for i in range(5):
        e.start_execution("acme", "wf", {"i": i})
    e.tasks.register_worker("acme", "w", ["default"], [], 10)
    assert [t["input"] for t in e.tasks.poll("acme", "w", 5)] == [0, 1, 2, 3, 4]


def test_capability_based_dispatch_and_queue_selection():
    e = make_engine()
    e.put_definition("acme", activity_def(name="gpu", steps=[{"id": "a", "type": "activity", "activity": "train", "capabilities": ["gpu"]}]))
    e.put_definition("acme", activity_def(name="mail", steps=[{"id": "a", "type": "activity", "activity": "send", "task_queue": "mail"}]))
    e.start_execution("acme", "gpu", None)
    e.start_execution("acme", "mail", None)
    e.tasks.register_worker("acme", "cpu", ["default", "mail"], ["x86"], 5)
    e.tasks.register_worker("acme", "gpu", ["default"], ["gpu", "x86"], 5)
    assert [t["activity"] for t in e.tasks.poll("acme", "cpu", 5)] == ["send"]  # cannot take the gpu task
    assert [t["activity"] for t in e.tasks.poll("acme", "gpu", 5)] == ["train"]  # does not serve the mail queue


def test_worker_slots_bound_in_flight_cost():
    e = make_engine()
    start_backlog(e, "acme", 6, cost=2)
    e.tasks.register_worker("acme", "w", ["default"], [], 5)
    got = e.tasks.poll("acme", "w", 10)
    assert len(got) == 2  # cost 2 each, 5 slots: only two fit
    assert e.tasks.poll("acme", "w") == []
    e.tasks.complete("acme", "w", got[0]["task_id"], 1, None)
    assert len(e.tasks.poll("acme", "w", 10)) == 1
    assert e.tasks.list_workers("acme")[0]["in_use"] == 4


def test_concurrency_key_limit_caps_parallel_executions_of_a_resource():
    e = make_engine()
    start_backlog(e, "acme", 6, concurrency_key="gateway")
    e.tasks.set_concurrency_limit("acme", "gateway", 2)
    e.tasks.register_worker("acme", "w", ["default"], [], 50)
    first = e.tasks.poll("acme", "w", 10)
    assert len(first) == 2
    e.tasks.complete("acme", "w", first[0]["task_id"], 1, None)
    assert len(e.tasks.poll("acme", "w", 10)) == 1
    e.tasks.set_concurrency_limit("acme", "gateway", None)
    assert len(e.tasks.poll("acme", "w", 10)) == 3
    with pytest.raises(ValidationFailed):
        e.tasks.set_concurrency_limit("acme", "gateway", -1)


def test_tenant_concurrent_activity_quota():
    e = make_engine()
    e.update_tenant("acme", quotas={"max_concurrent_activities": 3})
    start_backlog(e, "acme", 10)
    e.tasks.register_worker("acme", "w", ["default"], [], 50)
    assert len(e.tasks.poll("acme", "w", 10)) == 3
    assert e.tasks.poll("acme", "w") == []


def test_paused_queue_holds_tasks_without_losing_them():
    e = make_engine()
    start_backlog(e, "acme", 3)
    e.tasks.register_worker("acme", "w", ["default"], [], 50)
    e.tasks.set_queue_paused("acme", "default", True)
    assert e.tasks.poll("acme", "w", 10) == []
    e.tasks.set_queue_paused("acme", "default", False)
    assert len(e.tasks.poll("acme", "w", 10)) == 3


def test_disabled_tenant_tasks_are_not_dispatched_to_shared_workers():
    e = make_engine(tenants=("a", "b"))
    start_backlog(e, "a", 2)
    start_backlog(e, "b", 2)
    e.update_tenant("a", disabled=True)
    e.tasks.register_worker(None, "shared", ["default"], [], 10)
    assert {t["tenant"] for t in e.tasks.poll(None, "shared", 10)} == {"b"}


def test_tenant_scoped_worker_never_sees_other_tenants_tasks():
    e = make_engine(tenants=("a", "b"))
    start_backlog(e, "a", 3)
    start_backlog(e, "b", 3)
    e.tasks.register_worker("a", "w", ["default"], [], 50)
    assert {t["tenant"] for t in e.tasks.poll("a", "w", 50)} == {"a"}


def share_of(e, n_dispatch, tenants):
    e.tasks.register_worker(None, "shared", ["default"], [], 10)
    counts = Counter()
    for _ in range(n_dispatch):
        t = e.tasks.poll(None, "shared", 1)[0]
        counts[t["tenant"]] += 1
        e.tasks.complete(None, "shared", t["task_id"], t["attempt"], None)
    return {t: counts[t] / n_dispatch for t in tenants}


def test_equal_weight_tenants_get_equal_shares_even_when_one_has_a_far_larger_backlog():
    e = make_engine(tenants=("big", "small"))
    start_backlog(e, "big", 900)
    start_backlog(e, "small", 100)
    shares = share_of(e, 150, ["big", "small"])
    assert abs(shares["big"] - 0.5) < 0.02 and abs(shares["small"] - 0.5) < 0.02, shares


def test_weighted_shares_follow_weights():
    e = make_engine(tenants=("a", "b", "c"))
    e.update_tenant("a", weight=1)
    e.update_tenant("b", weight=2)
    e.update_tenant("c", weight=5)
    for t in "abc":
        start_backlog(e, t, 400)
    shares = share_of(e, 400, "abc")
    for t, w in (("a", 1 / 8), ("b", 2 / 8), ("c", 5 / 8)):
        assert abs(shares[t] - w) < 0.02, shares


def test_priority_does_not_let_one_tenant_starve_another():
    e = make_engine(tenants=("greedy", "polite"))
    start_backlog(e, "greedy", 200, priority=100)
    start_backlog(e, "polite", 200, priority=-100)
    shares = share_of(e, 100, ["greedy", "polite"])
    assert abs(shares["polite"] - 0.5) < 0.03, shares


def test_idle_tenant_does_not_bank_credit_while_away():
    e = make_engine(tenants=("busy", "late"))
    start_backlog(e, "busy", 600)
    e.tasks.register_worker(None, "shared", ["default"], [], 10)
    for _ in range(200):  # busy runs alone for a long time
        t = e.tasks.poll(None, "shared", 1)[0]
        e.tasks.complete(None, "shared", t["task_id"], 1, None)
    start_backlog(e, "late", 600)
    counts = Counter()
    for _ in range(100):
        t = e.tasks.poll(None, "shared", 1)[0]
        counts[t["tenant"]] += 1
        e.tasks.complete(None, "shared", t["task_id"], 1, None)
    # no burst for the latecomer: it gets its fair half, not a catch-up monopoly
    assert 45 <= counts["late"] <= 55, counts


def test_fairness_with_unit_costs_differing_between_tenants():
    e = make_engine(tenants=("cheap", "dear"))
    start_backlog(e, "cheap", 400, cost=1)
    start_backlog(e, "dear", 400, cost=4)
    e.tasks.register_worker(None, "shared", ["default"], [], 10)
    spent = Counter()
    for _ in range(200):
        t = e.tasks.poll(None, "shared", 1)[0]
        spent[t["tenant"]] += 4 if t["tenant"] == "dear" else 1
        e.tasks.complete(None, "shared", t["task_id"], 1, None)
    assert abs(spent["cheap"] - spent["dear"]) / (spent["cheap"] + spent["dear"]) < 0.05, spent
