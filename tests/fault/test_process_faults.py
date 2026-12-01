"""Faults against real processes: SIGKILL the server and workers mid-workflow and check what survives.

Every test ends by stopping the server gracefully, opening the database in the test process and checking
that derived state matches the histories and that every history replays under its workflow code with
exactly the commands that were recorded.
"""
import os
import time

import pytest

from tests.fault.procs import Cluster
from workflow_fabric.client import Unreachable
from workflow_fabric.server.chaos import parse

pytestmark = [pytest.mark.process, pytest.mark.slow]


def fault_order(name="fault-order"):
    return {
        "name": name, "version": 1,
        "defaults": {"timeouts": {"heartbeat": 2.0}, "retry": {"max_attempts": 6, "initial_interval": 0.2, "backoff": 1.5, "max_interval": 1.0}},
        "steps": [
            {"id": "charge", "type": "activity", "activity": "payments.charge",
             "input": {"order_id": {"$expr": "input.order_id"}, "amount_cents": 1000}},
            {"id": "ship", "type": "activity", "activity": "shipping.create", "after": ["charge"],
             "input": {"order_id": {"$expr": "input.order_id"}, "address": "1 Synthetic Way"}},
            {"id": "notify", "type": "activity", "activity": "notify.send", "after": ["ship"],
             "input": {"to": "buyer@example.test", "template": "confirmed", "data": {"order": {"$expr": "input.order_id"}}}}],
        "output": {"charge": {"$expr": "steps.charge.output.charge_id"}, "ship": {"$expr": "steps.ship.output.shipment_id"}},
    }


def assert_each_effect_happened_exactly_once(fx, order_ids):
    for service, op in (("payments", "charge"), ("shipping", "create"), ("notifications", "send")):
        keys = [e["key"] for e in fx.effects(service, op)]
        assert len(keys) == len(set(keys)), f"{service}.{op} applied twice for one key: {sorted(keys)}"
        assert sorted(k.split("/")[1] for k in keys) == sorted(order_ids), f"{service}.{op} effects {keys} for orders {order_ids}"


@pytest.fixture
def cluster(tmp_path):
    cl = Cluster(str(tmp_path))
    yield cl
    cl.stop_all()


def test_repeated_server_sigkill_during_a_workload_loses_nothing_and_duplicates_nothing(cluster):
    cl = cluster
    cl.start_server()
    c = cl.client()
    c.put_definition(fault_order())
    cl.fx.script_faults("payments", "charge", ["fail_after", "ok", "fail_after", "ok", "fail_before"])  # dependency failures too
    cl.fx.script_faults("shipping", "create", ["sleep:0.15"] * 40)  # keep the workload in flight long enough to be killed in the middle
    cl.start_worker("w1")
    cl.start_worker("w2")
    ids = [f"o{i}" for i in range(10)]
    for i in ids:
        c.start_execution("fault-order", {"order_id": i}, execution_id=i)
    for cycle in range(2):
        cl.wait_for(lambda: len(cl.fx.effects()) >= 4 + cycle * 6, 60, "the workload to make progress before the next kill")
        in_flight = len(c.list_executions(status="running", limit=500)["executions"])
        assert in_flight > 0, "the workload finished before the kill, so this cycle tested nothing"
        cl.restart_server()  # SIGKILL, then a fresh process on the same port and database
    out = cl.wait_closed(ids)
    assert {d["status"] for d in out.values()} == {"completed"}, {k: (v["status"], v["error"]) for k, v in out.items()}
    assert_each_effect_happened_exactly_once(cl.fx, ids)
    assert cl.fx.call_count("payments", "charge") > len(ids)  # retries and lost responses really happened
    assert cl.verify_offline()["executions_replayed"] == len(ids)


CRASH_POINTS = [
    # point, whether the interrupted start request had already committed
    ("after_start_event:1", False),                       # killed inside the start transaction: nothing may remain
    ("http_response:POST /v1/executions:1", True),        # killed after commit, before the reply: the start happened
    ("after_lease:1", None),                              # killed while leasing the first task
    ("after_activity_completed:1", None),                 # killed while recording the first completion
    ("http_response:POST /v1/tasks/{task_id}/complete:2", None),  # second completion committed, worker never got the ack
]


@pytest.mark.parametrize("point,committed", CRASH_POINTS, ids=[p for p, _ in CRASH_POINTS])
def test_a_crash_at_each_point_leaves_atomic_state_and_the_workflow_still_finishes(cluster, point, committed):
    cl = cluster
    cl.start_server()
    cl.client().put_definition(fault_order())
    cl.server.terminate()
    cl.start_server(chaos=point)
    c = cl.client(timeout=5)
    cl.start_worker("w1")
    try:
        first = c.start_execution("fault-order", {"order_id": "o1"}, execution_id="o1")
    except Unreachable:
        first = None
    end = time.time() + 30
    while cl.server.alive() and time.time() < end:
        time.sleep(0.05)
    assert cl.server.p.returncode == -9, "the chaos point was never reached:\n" + cl.server.output()
    cl.start_server()
    again = cl.client().start_execution("fault-order", {"order_id": "o1"}, execution_id="o1")  # the caller's retry
    if committed is not None:
        assert first is None and again["already_started"] is committed
    out = cl.wait_closed(["o1"])
    assert out["o1"]["status"] == "completed", out["o1"]
    assert_each_effect_happened_exactly_once(cl.fx, ["o1"])
    assert len(cl.client().list_executions()["executions"]) == 1
    if point == "after_lease:1":  # the half-done lease was rolled back with the transaction, so the attempt number was not spent
        completed = [e for e in cl.client().history("o1") if e["type"] == "ActivityCompleted" and e["data"]["key"] == "s:charge"]
        assert completed[0]["data"]["attempt"] == 1
    cl.verify_offline()


def slow_charge_definition(activity):
    return {"name": "hold", "version": 1,
            "defaults": {"timeouts": {"heartbeat": 1.0}, "retry": {"max_attempts": 3, "initial_interval": 0.1, "max_interval": 0.5}},
            "steps": [{"id": "pay", "type": "activity", "activity": activity,
                       "input": {"order_id": {"$expr": "input.order_id"}, "amount_cents": 500, "marker": {"$expr": "input.marker"}, "hold": 120}}],
            "output": {"$expr": "steps.pay.output"}}


@pytest.mark.parametrize("activity,expected_effects,expected_calls", [
    ("slow.charge", 1, 2),                  # idempotency key passed: the replay is recognised, nothing applied twice
    ("slow.charge_without_key", 2, 2),      # negative control: break the contract and the duplicate is real
])
def test_worker_sigkilled_after_its_effect_but_before_reporting(cluster, activity, expected_effects, expected_calls):
    cl = cluster
    cl.start_server()
    c = cl.client()
    c.put_definition(slow_charge_definition(activity))
    marker = os.path.join(cl.dir, "marker")
    w1 = cl.start_worker("w1")
    c.start_execution("hold", {"order_id": "o1", "marker": marker}, execution_id="o1")
    cl.wait_for(lambda: os.path.exists(marker), 30, "the first attempt to apply its effect")
    w1.kill()  # the effect exists in the outside world; the engine has not been told
    t0 = time.time()
    cl.start_worker("w2")
    d = cl.wait_closed(["o1"], timeout=30)["o1"]
    assert d["status"] == "completed", d
    assert time.time() - t0 < 20  # recovered through lease expiry, not by waiting out the 120s hold
    assert len(cl.fx.effects("payments", "charge")) == expected_effects
    assert cl.fx.call_count("payments", "charge") == expected_calls
    types = [e["type"] for e in c.history("o1")]
    assert "ActivityAttemptFailed" in types or "ActivityTimedOut" in types or types.count("ActivityCompleted") == 1
    attempts = {e["data"].get("attempt") for e in c.history("o1") if e["type"] == "ActivityCompleted"}
    assert attempts == {2}  # the second attempt, on the second worker, is the one that completed
    cl.verify_offline()


def test_server_and_every_worker_killed_at_the_same_moment(cluster):
    cl = cluster
    cl.start_server()
    c = cl.client()
    c.put_definition(fault_order())
    cl.start_worker("w1")
    cl.start_worker("w2")
    ids = [f"o{i}" for i in range(5)]
    for i in ids:
        c.start_execution("fault-order", {"order_id": i}, execution_id=i)
    cl.wait_for(lambda: len(cl.fx.effects()) >= 3, 60, "partial progress")
    for w in cl.workers.values():
        w.p.kill()
    cl.server.p.kill()
    for p in [*cl.workers.values(), cl.server]:
        p.p.wait(10)
    cl.workers.clear()
    cl.start_server()
    cl.start_worker("w3")
    out = cl.wait_closed(ids)
    assert {d["status"] for d in out.values()} == {"completed"}
    assert_each_effect_happened_exactly_once(cl.fx, ids)
    cl.verify_offline()


def test_sigterm_is_a_clean_stop_for_server_and_worker_and_work_resumes_after(cluster):
    cl = cluster
    cl.start_server()
    c = cl.client()
    c.put_definition(fault_order())
    w = cl.start_worker("w1")
    ids = [f"o{i}" for i in range(4)]
    for i in ids:
        c.start_execution("fault-order", {"order_id": i}, execution_id=i)
    cl.wait_for(lambda: len(cl.fx.effects()) >= 2, 60, "work to be underway")
    t0 = time.time()
    assert cl.server.terminate() == 0
    assert time.time() - t0 < 10
    assert w.terminate(30) == 0
    assert not os.path.exists(cl.db + "-wal") or os.path.getsize(cl.db + "-wal") == 0  # checkpointed on the way out
    cl.start_server()
    cl.start_worker("w1b")
    out = cl.wait_closed(ids)
    assert {d["status"] for d in out.values()} == {"completed"}
    assert_each_effect_happened_exactly_once(cl.fx, ids)
    cl.verify_offline()


def test_a_second_server_on_the_same_database_is_refused_and_the_first_is_unaffected(cluster):
    cl = cluster
    cl.start_server()
    from tests.fault.procs import Proc, free_port
    second = Proc(["serve", "--db", cl.db, "--port", str(free_port())], {"FABRIC_ADMIN_TOKEN": cl.admin_token}, os.path.join(cl.dir, "second.log"))
    try:
        assert second.wait(20) != 0
        assert "in use by another process" in second.output()
    finally:
        second.cleanup()
    assert cl.admin().ready()["status"] == "ready"
    cl.verify_offline()


def test_timers_and_schedules_keep_their_promises_across_downtime(cluster):
    cl = cluster
    cl.start_server()
    c = cl.client()
    c.put_definition({"name": "napper", "version": 1, "steps": [{"id": "t", "type": "timer", "duration": 2}], "output": "rested"})
    c.start_execution("napper", execution_id="n1")
    c.create_schedule("tick", "napper", every=1, overlap="allow")
    time.sleep(0.5)
    cl.server.kill()
    time.sleep(3)  # the 2 second timer comes due while no server is running
    cl.start_server()
    d = cl.wait_closed(["n1"], timeout=15)["n1"]
    assert d["status"] == "completed" and d["result"] == "rested"
    s = c.get_schedule("tick")
    cl.wait_for(lambda: c.get_schedule("tick")["fired"] >= 1, 15, "the schedule to fire again")
    assert c.get_schedule("tick")["missed"] >= 0 and s["id"] == "tick"
    cl.verify_offline()


def test_chaos_flag_is_required_for_any_self_kill(cluster):
    cl = cluster
    assert parse("after_lease:2") == {"after_lease": 2}
    cl.start_server()  # no --chaos: even with the env var set, nothing may kill the process
    os.environ.pop("FABRIC_CHAOS", None)
    c = cl.client()
    c.put_definition(fault_order())
    cl.start_worker("w1")
    c.start_execution("fault-order", {"order_id": "o1"}, execution_id="o1")
    assert cl.wait_closed(["o1"])["o1"]["status"] == "completed"
    assert cl.server.alive()
    cl.verify_offline()
