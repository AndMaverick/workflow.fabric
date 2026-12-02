"""Regression tests for the defects found by the Round IV independent review (see docs/REVIEW.md, R4-01 to R4-08).

Each test was written first and seen to fail on the code at commit 2bc80a9.
"""
import sqlite3
import threading

import pytest

from tests.helpers import activity_def, make_engine, put_and_start, types
from workflow_fabric.clock import ManualClock
from workflow_fabric.core.retry import RetryPolicy
from workflow_fabric.engine.integration import Integration
from workflow_fabric.engine.schedules import Schedules
from workflow_fabric.engine.service import Engine
from workflow_fabric.engine.tasks import SCAN_LIMIT
from workflow_fabric.errors import ValidationFailed
from workflow_fabric.store.db import Database


# ---- R4-01: a handled failure in a nested transaction silently rolled back the whole outer transaction ------------------

def _db():
    db = Database(":memory:")
    db.conn.execute("CREATE TABLE t(x)")
    return db


def _n(db):
    return db.one("SELECT COUNT(*) AS n FROM t")["n"]


def test_a_handled_inner_failure_discards_only_the_inner_scope():
    db = _db()
    with db.tx():
        db.execute("INSERT INTO t VALUES (1)")
        try:
            with db.tx():
                db.execute("INSERT INTO t VALUES (2)")
                raise ValueError("inner")
        except ValueError:
            pass
        db.execute("INSERT INTO t VALUES (3)")
    assert sorted(r["x"] for r in db.query("SELECT x FROM t")) == [1, 3]


def test_an_inner_failure_that_propagates_still_rolls_back_everything():
    db = _db()
    with pytest.raises(ValueError):
        with db.tx():
            db.execute("INSERT INTO t VALUES (1)")
            with db.tx():
                db.execute("INSERT INTO t VALUES (2)")
                raise ValueError("inner")
    assert _n(db) == 0
    with db.tx():
        db.execute("INSERT INTO t VALUES (9)")
    assert _n(db) == 1


def test_three_levels_of_nesting_unwind_one_scope_at_a_time():
    db = _db()
    with db.tx():
        db.execute("INSERT INTO t VALUES (1)")
        with db.tx():
            db.execute("INSERT INTO t VALUES (2)")
            try:
                with db.tx():
                    db.execute("INSERT INTO t VALUES (3)")
                    raise KeyError("deepest")
            except KeyError:
                pass
            db.execute("INSERT INTO t VALUES (4)")
    assert sorted(r["x"] for r in db.query("SELECT x FROM t")) == [1, 2, 4]


def test_a_base_exception_in_an_inner_scope_is_contained_the_same_way():
    db = _db()
    with db.tx():
        db.execute("INSERT INTO t VALUES (1)")
        try:
            with db.tx():
                db.execute("INSERT INTO t VALUES (2)")
                raise KeyboardInterrupt
        except KeyboardInterrupt:
            pass
    assert _n(db) == 1


def test_a_failing_inner_transaction_inside_a_savepoint_does_not_doom_the_outer_commit():
    db = _db()
    with db.tx():
        db.execute("INSERT INTO t VALUES (1)")
        try:
            with db.savepoint():
                with db.tx():
                    raise ValueError("inner")
        except ValueError:
            pass
    assert _n(db) == 1


def test_a_savepoint_outside_a_transaction_is_a_real_atomic_transaction():
    db = _db()
    with pytest.raises(ValueError):
        with db.savepoint():
            db.execute("INSERT INTO t VALUES (1)")
            raise ValueError
    assert _n(db) == 0 and not db.conn.in_transaction
    with db.savepoint():
        db.execute("INSERT INTO t VALUES (1)")
    assert _n(db) == 1 and not db.conn.in_transaction


class _FlakyConn:
    """Wraps the real connection and fails chosen statements after running them, as an I/O error would report."""

    def __init__(self, conn):
        self._c = conn
        self.fail_once: set[str] = set()

    def execute(self, sql, *a):
        out = self._c.execute(sql, *a)
        if sql in self.fail_once:
            self.fail_once.discard(sql)
            raise sqlite3.OperationalError("disk I/O error")
        return out

    def __getattr__(self, name):
        return getattr(self._c, name)


def test_a_rollback_that_itself_fails_leaves_no_poison_behind():
    db = _db()
    flaky = _FlakyConn(db.conn)
    db.conn = flaky
    with pytest.raises(KeyError):  # the caller still sees its own error, not the secondary one from ROLLBACK
        with db.tx():
            try:
                with db.tx():
                    raise ValueError("inner, handled")
            except ValueError:
                pass
            flaky.fail_once.add("ROLLBACK")
            raise KeyError("then the outer one fails and its ROLLBACK fails too")
    with db.tx():
        db.execute("INSERT INTO t VALUES (1)")
    assert _n(db) == 1  # the next acknowledged commit is stored


def test_a_failed_commit_does_not_wedge_the_database():
    db = Database(":memory:")
    db.conn.execute("CREATE TABLE p(id INTEGER PRIMARY KEY)")
    db.conn.execute("CREATE TABLE c(pid INTEGER REFERENCES p(id) DEFERRABLE INITIALLY DEFERRED)")
    with pytest.raises(sqlite3.IntegrityError):
        with db.tx():
            db.execute("INSERT INTO c VALUES (99)")  # violates the deferred constraint: COMMIT itself fails
    assert not db.conn.in_transaction
    with db.tx():  # used to fail forever with "cannot start a transaction within a transaction"
        db.execute("INSERT INTO p VALUES (1)")
    assert db.one("SELECT COUNT(*) AS n FROM p")["n"] == 1 and db.one("SELECT COUNT(*) AS n FROM c")["n"] == 0


def test_a_stray_open_transaction_is_cleared_before_the_next_one_begins():
    db = _db()
    db.conn.execute("BEGIN")  # something abandoned a transaction on the shared connection
    db.conn.execute("INSERT INTO t VALUES (1)")
    with db.tx():
        db.execute("INSERT INTO t VALUES (2)")
    assert [r["x"] for r in db.query("SELECT x FROM t")] == [2]


def test_threads_that_handle_nested_failures_never_lose_or_leak_rows():
    db = _db()
    errors = []

    def run(i):
        for j in range(40):
            try:
                with db.tx():
                    db.execute("INSERT INTO t VALUES (?)", (i * 1000 + j,))
                    try:
                        with db.tx():
                            db.execute("INSERT INTO t VALUES (-1)")
                            raise ValueError
                    except ValueError:
                        pass
                    if j % 5 == 0:
                        raise KeyError
            except KeyError:
                pass
            except BaseException as e:  # noqa: BLE001
                errors.append(e)
                return

    threads = [threading.Thread(target=run, args=(i,)) for i in range(6)]
    for th in threads:
        th.start()
    for th in threads:
        th.join()
    assert not errors
    rows = [r["x"] for r in db.query("SELECT x FROM t")]
    assert -1 not in rows
    assert sorted(rows) == sorted(i * 1000 + j for i in range(6) for j in range(40) if j % 5 != 0)


def test_an_exception_raised_by_a_fault_hook_inside_a_transaction_leaves_nothing_behind():
    """The fault hook stands in for a crash between two statements of one transaction."""
    boom = {"on": True}

    def faults(point):
        if boom["on"] and point == "after_activity_completed":
            raise RuntimeError("crash")

    e = Engine(Database(":memory:"), ManualClock(1_000_000.0), faults=faults)
    e.create_tenant("acme")
    eid = put_and_start(e, activity_def(steps=[{"id": "a", "type": "activity", "activity": "x"}]))
    e.tasks.register_worker("acme", "w", ["default"], [], 1)
    t = e.tasks.poll("acme", "w", 1)[0]
    with pytest.raises(RuntimeError):
        e.tasks.complete("acme", "w", t["task_id"], t["attempt"], 1)
    assert "ActivityCompleted" not in types(e, eid) and e.describe("acme", eid)["status"] == "running"
    boom["on"] = False
    e.tasks.complete("acme", "w", t["task_id"], t["attempt"], 1)  # the retry of the same report is accepted
    assert e.describe("acme", eid)["status"] == "completed"
    assert e.check_integrity() == []


# ---- R4-01 consequences in the engine: publish_event and schedules swallow a nested failure on purpose -----------------

def test_publish_event_reports_only_executions_that_were_really_started():
    e = make_engine()
    integ = Integration(e)
    e.put_definition("acme", activity_def("first"))
    e.put_definition("acme", activity_def("second"))
    integ.create_trigger("acme", "t1", "order.created", "first", {})
    integ.create_trigger("acme", "t2", "order.created", "second", {})
    e.update_tenant("acme", quotas={"max_running_executions": 1})  # the second start is refused
    out = integ.publish_event("acme", "ev-1", "order.created", {})
    persisted = [x["id"] for x in e.list_executions("acme")["executions"]]
    assert out["started"] == persisted == ["trg:t1:ev-1"]
    assert e.db.one("SELECT COUNT(*) AS n FROM event_deliveries")["n"] == 1  # the event is recorded as delivered


def test_a_schedule_whose_start_fails_advances_and_counts_the_miss_instead_of_retrying_every_tick():
    clock = ManualClock(1_000_000.0)
    e = make_engine(clock)
    sch = Schedules(e)
    e.put_definition("acme", activity_def("good"))
    sch.create("acme", "s1", "good", {}, every=10)
    e.update_tenant("acme", quotas={"max_running_executions": 0})
    clock.advance(11)
    e.tick()
    s = sch.get("acme", "s1")
    assert s["next_fire"] > clock.now()
    e.tick()
    e.tick()
    assert sch.get("acme", "s1")["next_fire"] == s["next_fire"]  # not re-attempted on every tick
    e.update_tenant("acme", quotas={"max_running_executions": 10})
    clock.advance(10)
    e.tick()
    assert sch.get("acme", "s1")["fired"] == 1


# ---- R4-02: eligible tasks behind 200 ineligible candidates were never dispatched --------------------------------------------

def _step(**kw):
    return [{"id": "a", "type": "activity", "activity": "x", **kw}]


def _starved(e, n):
    e.put_definition("acme", activity_def("good", steps=_step()))
    e.start_execution("acme", "good", execution_id="good-1")
    e.tasks.register_worker("acme", "w", ["slow", "default"], [], 1)
    return [t["execution_id"] for t in e.tasks.poll("acme", "w", 1)]


@pytest.mark.parametrize("why", ["capability", "paused-queue", "concurrency-limit-zero", "cost-above-free-slots"])
def test_eligible_work_behind_a_full_window_of_ineligible_tasks_still_runs(why):
    e = make_engine(ManualClock(1_000_000.0))
    n = SCAN_LIMIT + 5
    opts = {"capability": dict(capabilities=["gpu"]), "paused-queue": dict(task_queue="slow"),
            "concurrency-limit-zero": dict(concurrency_key="k"), "cost-above-free-slots": dict(cost=5)}[why]
    e.put_definition("acme", activity_def("bad", steps=_step(priority=10, **opts)))
    for i in range(n):
        e.start_execution("acme", "bad", execution_id=f"bad-{i}")
    if why == "paused-queue":
        e.tasks.set_queue_paused("acme", "slow", True)
    if why == "concurrency-limit-zero":
        e.tasks.set_concurrency_limit("acme", "k", 0)
    assert _starved(e, n) == ["good-1"]


def test_the_scan_still_respects_priority_and_arrival_order_across_pages():
    e = make_engine(ManualClock(1_000_000.0))
    e.put_definition("acme", activity_def("gpu", steps=_step(capabilities=["gpu"])))
    for i in range(SCAN_LIMIT + 3):
        e.start_execution("acme", "gpu", execution_id=f"g-{i}")
    e.put_definition("acme", activity_def("cpu", steps=_step()))
    for i in range(3):
        e.start_execution("acme", "cpu", execution_id=f"c-{i}")
    e.tasks.register_worker("acme", "w", ["default"], [], 10)
    got = [t["execution_id"] for t in e.tasks.poll("acme", "w", 3)]
    assert got == ["c-0", "c-1", "c-2"]


# ---- R4-03: retry delay overflowed ----------------------------------------------------------------------------------------------

@pytest.mark.parametrize("backoff,attempt", [(3.0, 700), (10.0, 400), (10.0, 1000)])
def test_retry_delay_never_overflows(backoff, attempt):
    p = RetryPolicy(max_attempts=1000, initial_interval=1, backoff=backoff, max_interval=60)
    assert p.delay(attempt) == 60
    assert RetryPolicy(max_attempts=1000, initial_interval=1, backoff=backoff, max_interval=60, jitter=0.5).delay(attempt, "s") <= 60


def test_an_activity_can_fail_hundreds_of_times_with_a_large_backoff_without_wedging_the_engine():
    clock = ManualClock(1_000_000.0)
    e = make_engine(clock)
    eid = put_and_start(e, activity_def(steps=[{"id": "a", "type": "activity", "activity": "x", "timeouts": {"heartbeat": 5},
                                                "retry": {"max_attempts": 700, "initial_interval": 1, "backoff": 3.0, "max_interval": 2}}]))
    e.tasks.register_worker("acme", "w", ["default"], [], 1)
    for _ in range(700):
        clock.advance(3)
        e.tick()
        t = e.tasks.poll("acme", "w", 1)
        assert t, "the task must come back after its backoff"
        e.tasks.fail("acme", "w", t[0]["task_id"], t[0]["attempt"], {"type": "Boom", "message": "x"})
    assert e.describe("acme", eid)["status"] == "failed"


# ---- R4-04: a signal named approval.<step> bypassed the approval API --------------------------------------------------------------

def _approval_wf():
    e = make_engine()
    eid = put_and_start(e, activity_def("ap", steps=[{"id": "s", "type": "approval", "approvers": ["risk"]}],
                                        output={"$expr": "steps.s.output"}))
    return e, eid


def test_an_approval_cannot_be_given_by_sending_the_reserved_signal_directly():
    e, eid = _approval_wf()
    with pytest.raises(ValidationFailed, match="reserved"):
        e.signal("acme", eid, "approval.s", {"decision": "approved", "by": "mallory"})
    assert e.describe("acme", eid)["status"] == "running" and e.list_approvals("acme")


def test_an_approval_sent_before_the_request_exists_cannot_be_buffered():
    e = make_engine()
    e.put_definition("acme", activity_def("late-ap", steps=[
        {"id": "w", "type": "timer", "duration": 5},
        {"id": "s", "type": "approval", "approvers": ["risk"], "after": ["w"]}], output={"$expr": "steps.s.output"}))
    eid = e.start_execution("acme", "late-ap")["id"]
    with pytest.raises(ValidationFailed):
        e.signal("acme", eid, "approval.s", {"decision": "approved"})
    e.clock.advance(6)
    e.tick()
    assert e.describe("acme", eid)["status"] == "running"


def test_the_approvals_api_still_works_and_other_signal_names_are_unaffected():
    e, eid = _approval_wf()
    e.decide_approval("acme", eid, "s", "approved", "kim", None, {"approver:risk"})
    assert e.describe("acme", eid)["result"]["decision"] == "approved"
    e2 = make_engine()
    e2.put_definition("acme", activity_def("sg", steps=[{"id": "w", "type": "signal", "signal": "approvals.ok"}]))
    sid = e2.start_execution("acme", "sg")["id"]
    e2.signal("acme", sid, "approvals.ok", 1)
    assert e2.describe("acme", sid)["status"] == "completed"


def test_a_webhook_cannot_be_configured_to_deliver_an_approval_signal():
    e = make_engine()
    with pytest.raises(ValidationFailed, match="reserved"):
        Integration(e).create_hook("acme", "h", {"type": "signal", "signal": "approval.s", "execution_id": "payload.id"})


def test_approvals_api_over_http_is_the_only_route_for_an_operator_to_see_an_approval_move(server):
    admin = server.tenant("acme")
    admin.put_definition({"name": "ap", "version": 1, "steps": [{"id": "s", "type": "approval", "approvers": ["risk"]}],
                          "output": {"$expr": "steps.s.output"}})
    eid = admin.start_execution("ap")["id"]
    operator = server.tenant("acme", ("operator",))
    st, _, body = server.raw("POST", f"/v1/executions/{eid}/signal", {"name": "approval.s", "payload": {"decision": "approved"}},
                             token=operator.token)
    assert st == 400 and "reserved" in body["error"]["message"]
    assert admin.describe(eid)["status"] == "running"


# ---- R4-05: one damaged or poisoned item stopped the engine's clock for everyone --------------------------------------------------

def _two_timers(clock):
    e = make_engine(clock)
    tdef = lambda n, d: activity_def(n, steps=[{"id": "t", "type": "timer", "duration": d}])  # noqa: E731
    e.put_definition("acme", tdef("a", 10))
    e.put_definition("acme", tdef("b", 20))
    e.start_execution("acme", "a", execution_id="A")
    e.start_execution("acme", "b", execution_id="B")
    return e


def test_an_execution_with_a_damaged_history_is_quarantined_and_does_not_block_the_tick():
    clock = ManualClock(1_000_000.0)
    e = _two_timers(clock)
    e.db.execute("UPDATE events SET data='{not json' WHERE exec_id='A' AND seq=1")
    clock.advance(30)
    e.tick()  # used to raise JSONDecodeError on every tick, forever
    assert e.describe("acme", "B")["status"] == "completed"
    a = e.describe("acme", "A")
    assert a["status"] == "running" and a["stuck"] and "HistoryCorrupt" in a["stuck"]
    e.tick()  # and keeps ticking


def test_an_unexpected_failure_in_one_item_does_not_stop_the_others(monkeypatch):
    clock = ManualClock(1_000_000.0)
    e = _two_timers(clock)
    real = e._decide

    def flaky(tenant, eid):
        if eid == "A":
            raise RuntimeError("unexpected defect while deciding A")
        return real(tenant, eid)

    monkeypatch.setattr(e, "_decide", flaky)
    clock.advance(30)
    out = e.tick()
    assert e.describe("acme", "B")["status"] == "completed"
    assert out["timers"] == 1
    assert e.metrics.render().count("fabric_tick_item_failures_total") >= 1


# ---- R4-06: a user could squat the id of a future child execution and wedge the parent and the engine ------------------

def test_a_child_whose_execution_id_is_taken_fails_cleanly_and_the_engine_keeps_ticking():
    clock = ManualClock(1_000_000.0)
    e = make_engine(clock)
    e.put_definition("acme", activity_def("kid", steps=[{"id": "t", "type": "timer", "duration": 5}]))
    e.put_definition("acme", activity_def("parent", steps=[
        {"id": "w", "type": "timer", "duration": 5},
        {"id": "c", "type": "child", "workflow": "kid", "after": ["w"]}]))
    e.put_definition("acme", activity_def("other", steps=[{"id": "t", "type": "timer", "duration": 6}]))
    e.start_execution("acme", "kid", execution_id="P/s:c")  # squats the id the child will need
    e.start_execution("acme", "parent", execution_id="P")
    e.start_execution("acme", "other", execution_id="O")
    clock.advance(6)
    e.tick()  # used to raise sqlite3.IntegrityError
    p = e.describe("acme", "P")
    assert p["status"] == "failed" and p["error"]["details"]["error"]["type"] == "conflict"
    assert e.describe("acme", "O")["status"] == "completed"
    squatter = e.describe("acme", "P/s:c")  # the squatter ran its own course: it was not adopted, notified or cancelled by P
    assert squatter["status"] == "completed" and squatter["parent_id"] is None
    assert e.check_integrity() == []
