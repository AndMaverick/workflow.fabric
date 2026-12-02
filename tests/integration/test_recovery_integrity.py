"""Recovery and deterministic replay at the engine level.

Part one damages the derived tables one way at a time and requires the integrity checker to say so.
Part two stops an engine mid-workflow (the database file is closed with work in flight), opens a new engine on
the same file, and requires the finished history to be identical to the history of a run that was never
interrupted. Part three restores a backup and finishes the work from it.
"""
import os

import pytest

from tests.helpers import activity_def, drain, make_engine, put_and_start
from workflow_fabric.clock import ManualClock
from workflow_fabric.core.compat import can_replay
from workflow_fabric.engine.service import Engine
from workflow_fabric.errors import FabricError
from workflow_fabric.store.db import Database

TWO_STEPS = activity_def(name="two", steps=[
    {"id": "a", "type": "activity", "activity": "do.a"},
    {"id": "t", "type": "timer", "duration": 30, "after": ["a"]},
    {"id": "b", "type": "activity", "activity": "do.b", "after": ["t"]}],
    output={"b": {"$expr": "steps.b.output"}})


def waiting_on_activity():
    e = make_engine()
    eid = put_and_start(e, activity_def(steps=[{"id": "a", "type": "activity", "activity": "x"}]))
    return e, eid


def waiting_on_timer():
    e = make_engine()
    eid = put_and_start(e, activity_def(steps=[{"id": "t", "type": "timer", "duration": 60}]))
    return e, eid


def finished():
    e, eid = waiting_on_activity()
    drain(e, "acme", lambda t: "ok")
    assert e.describe("acme", eid)["status"] == "completed"
    return e, eid


DAMAGE = [
    ("an open activity lost its task row", waiting_on_activity, "DELETE FROM tasks", "open tasks"),
    ("a timer row vanished", waiting_on_timer, "DELETE FROM timers", "timer rows"),
    ("a timer row with no timer in the history", waiting_on_activity,
     "INSERT INTO timers(tenant,exec_id,key,fire_at) SELECT tenant,exec_id,'ghost',1 FROM tasks", "timer rows"),
    ("event_count disagrees with the history", waiting_on_activity, "UPDATE executions SET event_count=999", "event_count"),
    ("the row says completed but the history is open", waiting_on_activity, "UPDATE executions SET status='completed', closed_at=1", "status"),
    ("the pending flag was lost", waiting_on_activity, "UPDATE executions SET pending=1", "pending flag"),
    ("a closed execution kept a live task", finished, "UPDATE tasks SET state='queued'", "live tasks"),
    ("a closed execution kept a timer", finished,
     "INSERT INTO timers(tenant,exec_id,key,fire_at) SELECT tenant,id,'late',1 FROM executions", "timers"),
    ("a task spent more attempts than allowed", waiting_on_activity, "UPDATE tasks SET attempt=max_attempts+1", "exceeds max"),
    ("an event vanished from the middle of a history", finished, "DELETE FROM events WHERE seq=2", "contiguous"),
]


@pytest.mark.parametrize("what,build,sql,expect", DAMAGE, ids=[d[0] for d in DAMAGE])
def test_the_integrity_checker_reports_each_kind_of_damaged_derived_state(what, build, sql, expect):
    e, eid = build()
    assert e.check_integrity() == []  # healthy before the damage
    e.db.conn.execute("PRAGMA foreign_keys=OFF")
    e.db.execute(sql)
    problems = e.check_integrity()
    assert problems, f"damage went unnoticed: {what}"
    assert any(expect in p and eid in p for p in problems), problems


def run_two_steps(e: Engine, clock: ManualClock, handler=lambda t: {"from": t["activity"]}) -> str:
    eid = e.start_execution("acme", "two", {}, execution_id="w1")["id"]
    drain(e, "acme", handler, worker_id="wk")
    clock.advance(31)
    e.tick()
    drain(e, "acme", handler, worker_id="wk")
    return eid


def signature(e: Engine, eid: str):
    """What a history means: event types in order with the keys they refer to, ignoring wall-clock stamps."""
    return [(x["type"], x["data"].get("key")) for x in e.history("acme", eid, limit=5000)["events"]]


def test_an_engine_stopped_mid_workflow_and_reopened_finishes_with_the_history_of_an_uninterrupted_run(tmp_path):
    # reference run, never interrupted
    c0 = ManualClock(1_000_000.0)
    ref = Engine(Database(str(tmp_path / "ref.db")), c0)
    ref.create_tenant("acme")
    ref.put_definition("acme", TWO_STEPS)
    run_two_steps(ref, c0)
    expected = signature(ref, "w1")
    assert ref.describe("acme", "w1")["status"] == "completed"
    ref.db.close()

    # interrupted run: stop after step a, while the timer is open, then again while b is leased
    path = str(tmp_path / "run.db")
    clock = ManualClock(1_000_000.0)
    e1 = Engine(Database(path), clock)
    e1.create_tenant("acme")
    e1.put_definition("acme", TWO_STEPS)
    e1.start_execution("acme", "two", {}, execution_id="w1")
    drain(e1, "acme", lambda t: {"from": t["activity"]}, worker_id="wk")
    assert e1.describe("acme", "w1")["open_timers"]
    e1.db.close()  # "crash" with the timer pending

    clock.advance(31)  # downtime longer than the timer
    e2 = Engine(Database(path), clock)
    e2.recover()  # what the server does at start: the overdue timer fires now
    e2.tasks.register_worker("acme", "wk", ["default"], [], 10)
    leased = e2.tasks.poll("acme", "wk", 1)
    assert [t["activity"] for t in leased] == ["do.b"]
    e2.db.close()  # crash again with a lease held and no result reported

    clock.advance(1000)  # the lease is long expired
    e3 = Engine(Database(path), clock)
    e3.recover()
    drain(e3, "acme", lambda t: {"from": t["activity"]}, worker_id="wk")
    d = e3.describe("acme", "w1")
    assert d["status"] == "completed", d
    got = signature(e3, "w1")
    # the interrupted run has the extra failed attempt that the lease expiry caused; everything else is identical
    assert [g for g in got if g[0] != "ActivityAttemptFailed"] == [x for x in expected if x[0] != "ActivityAttemptFailed"]
    assert sum(1 for g in got if g[0] == "ActivityAttemptFailed") == 1
    assert d["result"] == {"b": {"from": "do.b"}}
    assert e3.check_integrity() == []
    res = e3.registry.resolve("acme", "two", 1)
    ok, why = can_replay(res.fn, "w1", e3._load_events("acme", "w1"))
    assert ok, why
    e3.db.close()


def test_replaying_a_finished_history_is_stable_and_detects_an_edited_workflow(tmp_path):
    clock = ManualClock(1_000_000.0)
    e = Engine(Database(str(tmp_path / "a.db")), clock)
    e.create_tenant("acme")
    e.put_definition("acme", TWO_STEPS)
    run_two_steps(e, clock)
    res = e.registry.resolve("acme", "two", 1)
    events = e._load_events("acme", "w1")
    for _ in range(3):  # replay is a pure function of the history
        assert can_replay(res.fn, "w1", events) == (True, "")
    # the same history against a different workflow of the same name must be refused, not silently accepted
    other = make_engine()
    other.put_definition("acme", activity_def(name="two", steps=[
        {"id": "a", "type": "activity", "activity": "do.DIFFERENT"},
        {"id": "t", "type": "timer", "duration": 30, "after": ["a"]},
        {"id": "b", "type": "activity", "activity": "do.b", "after": ["t"]}]))
    ok, why = can_replay(other.registry.resolve("acme", "two", 1).fn, "w1", events)
    assert not ok and why
    e.db.close()


def test_restoring_a_backup_and_starting_an_engine_on_it_finishes_the_work(tmp_path):
    clock = ManualClock(1_000_000.0)
    live = Engine(Database(str(tmp_path / "live.db")), clock)
    live.create_tenant("acme")
    live.put_definition("acme", TWO_STEPS)
    for i in range(5):
        live.start_execution("acme", "two", {}, execution_id=f"w{i}")
    drain(live, "acme", lambda t: "ok", worker_id="wk")  # all five are at their timers
    backup = str(tmp_path / "snapshot.db")
    live.db.backup(backup)
    live.db.close()  # the live database is lost
    os.remove(str(tmp_path / "live.db"))

    clock.advance(31)
    restored = Engine(Database(backup), clock)
    assert restored.db.integrity_check() == [] and restored.check_integrity() == []
    restored.recover()
    drain(restored, "acme", lambda t: "ok", worker_id="wk")
    done = restored.list_executions("acme", status="completed", limit=100)
    assert len(done["executions"]) == 5
    assert restored.check_integrity() == []
    restored.db.close()


def test_a_database_written_by_a_newer_build_is_refused(tmp_path):
    path = str(tmp_path / "future.db")
    db = Database(path)
    db.conn.execute("INSERT INTO schema_migrations(version,name,applied_at) VALUES (999,'from the future',0)")
    db.close()
    with pytest.raises(FabricError, match="newer than this build"):
        Database(path)


def test_a_failed_nested_transaction_does_not_doom_the_next_unrelated_commit():
    """Regression: an inner failure marked the transaction poisoned and the flag outlived the rolled-back outer
    transaction, so the next successful commit was silently rolled back (acknowledged to the caller, never stored)."""
    db = Database(":memory:")
    db.conn.execute("CREATE TABLE t(x)")
    with pytest.raises(KeyError):
        with db.tx():
            try:
                with db.tx():
                    raise ValueError("inner failure handled by the outer code")
            except ValueError:
                pass
            raise KeyError("then the outer one fails too")
    with db.tx():
        db.execute("INSERT INTO t VALUES (1)")
    assert db.one("SELECT COUNT(*) AS n FROM t")["n"] == 1
    # Round IV (R4-01): a handled inner failure no longer turns the outer commit into a silent rollback.
    # Only the failed inner scope is discarded; the outer transaction keeps and commits its own writes.
    with db.tx():
        db.execute("INSERT INTO t VALUES (2)")
        try:
            with db.tx():
                db.execute("INSERT INTO t VALUES (99)")
                raise ValueError("inner")
        except ValueError:
            pass
    assert sorted(r["x"] for r in db.query("SELECT x FROM t")) == [1, 2]
    with db.tx():
        db.execute("INSERT INTO t VALUES (3)")
    assert sorted(r["x"] for r in db.query("SELECT x FROM t")) == [1, 2, 3]
