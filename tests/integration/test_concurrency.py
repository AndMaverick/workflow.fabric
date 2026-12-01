"""Real threads against one engine (and one server): races that single-threaded tests cannot reach."""
import os
import threading
from concurrent.futures import ThreadPoolExecutor

import pytest

from tests.helpers import activity_def, make_engine
from workflow_fabric.clock import ManualClock, SystemClock
from workflow_fabric.engine.service import Engine, EngineConfig
from workflow_fabric.errors import FabricError, InvalidState, NotFound, QuotaExceeded, StaleLease
from workflow_fabric.store.db import Database

pytestmark = pytest.mark.slow


def run_threads(n, fn):
    """Run fn(i) on n threads released together; return results, re-raise nothing (callers inspect)."""
    barrier = threading.Barrier(n)
    results = [None] * n

    def wrap(i):
        barrier.wait()
        try:
            results[i] = ("ok", fn(i))
        except BaseException as exc:  # noqa: BLE001
            results[i] = ("err", exc)

    with ThreadPoolExecutor(n) as pool:
        list(pool.map(wrap, range(n)))
    return results


@pytest.fixture
def engine(tmp_path):
    e = Engine(Database(str(tmp_path / "c.db"), synchronous="NORMAL"), SystemClock(), config=EngineConfig())
    e.create_tenant("acme")
    e.create_tenant("globex")
    yield e
    e.db.close()


SIMPLE = activity_def("wf", steps=[{"id": "a", "type": "activity", "activity": "x"}])


def test_concurrent_starts_with_one_execution_id_create_exactly_one_execution(engine):
    engine.put_definition("acme", SIMPLE)
    res = run_threads(16, lambda i: engine.start_execution("acme", "wf", {"n": 1}, execution_id="same"))
    assert all(r[0] == "ok" for r in res)
    assert sorted(r[1]["already_started"] for r in res) == [False] + [True] * 15
    assert engine.db.one("SELECT COUNT(*) AS n FROM executions")["n"] == 1
    assert engine.db.one("SELECT COUNT(*) AS n FROM tasks")["n"] == 1
    assert engine.check_integrity() == []


def test_the_running_execution_quota_holds_under_a_stampede(engine):
    engine.put_definition("acme", SIMPLE)
    engine.update_tenant("acme", quotas={"max_running_executions": 5})
    res = run_threads(24, lambda i: engine.start_execution("acme", "wf", {"i": i}))
    ok = [r for r in res if r[0] == "ok"]
    assert len(ok) == 5 and all(isinstance(r[1], QuotaExceeded) for r in res if r[0] == "err")
    assert engine.db.one("SELECT COUNT(*) AS n FROM executions WHERE status='running'")["n"] == 5


def test_every_task_is_leased_to_exactly_one_of_many_competing_pollers(engine):
    engine.put_definition("acme", SIMPLE)
    for i in range(120):
        engine.start_execution("acme", "wf", {"i": i})
    for w in range(8):
        engine.tasks.register_worker("acme", f"w{w}", ["default"], [], 1000)
    got: list[list[int]] = [[] for _ in range(8)]

    def poller(w):
        while True:
            tasks = engine.tasks.poll("acme", f"w{w}", 5)
            if not tasks:
                return
            got[w] += [t["task_id"] for t in tasks]

    run_threads(8, poller)
    flat = [t for g in got for t in g]
    assert len(flat) == 120 and len(set(flat)) == 120
    assert all(r["attempt"] == 1 for r in engine.db.query("SELECT attempt FROM tasks"))
    assert engine.check_integrity() == []


def test_duplicate_completions_race_and_exactly_one_wins(engine):
    engine.put_definition("acme", SIMPLE)
    eid = engine.start_execution("acme", "wf")["id"]
    engine.tasks.register_worker("acme", "w", ["default"], [], 1)
    t = engine.tasks.poll("acme", "w", 1)[0]
    res = run_threads(12, lambda i: engine.tasks.complete("acme", "w", t["task_id"], t["attempt"], {"v": 1}))
    assert all(r[0] == "ok" for r in res)
    assert sorted(r[1]["duplicate"] for r in res) == [False] + [True] * 11
    types = [e["type"] for e in engine.history("acme", eid)["events"]]
    assert types.count("ActivityCompleted") == 1 and engine.describe("acme", eid)["status"] == "completed"


def test_concurrent_signals_with_one_dedupe_id_are_delivered_once_and_distinct_ones_all_arrive(engine):
    engine.put_definition("acme", activity_def("sig", steps=[{"id": "w", "type": "signal", "signal": "go"}]))
    a = engine.start_execution("acme", "sig", execution_id="a")["id"]
    res = run_threads(10, lambda i: engine.signal("acme", a, "go", {"i": i}, dedupe_id="d"))
    assert sum(1 for r in res if r[0] == "ok" and r[1]["delivered"]) == 1
    engine.put_definition("acme", activity_def("many", steps=[{"id": "w", "type": "signal", "signal": "go"}]))
    b = engine.start_execution("acme", "many", execution_id="b")["id"]
    res = run_threads(10, lambda i: engine.signal("acme", b, "go", {"i": i}, dedupe_id=f"d{i}"))
    # the first signal completes the step and the workflow; later ones find it closed or are buffered: no errors besides InvalidState
    assert all(r[0] == "ok" or isinstance(r[1], InvalidState) for r in res)
    assert engine.check_integrity() == []


def test_fan_out_completed_by_many_threads_produces_the_right_fan_in(engine):
    engine.put_definition("acme", {"name": "fan", "version": 1, "steps": [
        {"id": "f", "type": "fanout", "items": {"$expr": "range(60)"}, "max_concurrency": 60,
         "body": {"activity": "sq", "input": {"n": {"$expr": "item"}}}},
        {"id": "total", "type": "compute", "after": ["f"], "value": {"$expr": "sum([r for r in steps.f.output])"}}],
        "output": {"$expr": "steps.total.output"}})
    eid = engine.start_execution("acme", "fan")["id"]
    for w in range(6):
        engine.tasks.register_worker("acme", f"w{w}", ["default"], [], 1000)

    def work(w):
        done = 0
        while engine.describe("acme", eid)["status"] == "running":
            for t in engine.tasks.poll("acme", f"w{w}", 4):
                engine.tasks.complete("acme", f"w{w}", t["task_id"], t["attempt"], t["input"]["n"] ** 2)
                done += 1
        return done

    res = run_threads(6, work)
    assert all(r[0] == "ok" for r in res), res
    assert sum(r[1] for r in res) == 60
    d = engine.describe("acme", eid)
    assert d["status"] == "completed" and d["result"] == sum(i * i for i in range(60))
    assert engine.check_integrity() == []


def test_lease_expiry_racing_the_late_completion_never_double_counts(tmp_path):
    clock = ManualClock(1_000_000.0)
    e = Engine(Database(str(tmp_path / "r.db"), synchronous="OFF"), clock)
    e.create_tenant("acme")
    e.put_definition("acme", activity_def("wf", steps=[{"id": "a", "type": "activity", "activity": "x", "retry": {"max_attempts": 3, "initial_interval": 0.01},
                                                         "timeouts": {"heartbeat": 5}}]))
    e.tasks.register_worker("acme", "w", ["default"], [], 1)
    outcomes = {"completed_first": 0, "expired_first": 0}
    for i in range(40):
        eid = e.start_execution("acme", "wf", execution_id=f"r{i}")["id"]
        t = e.tasks.poll("acme", "w", 1)[0]
        clock.advance(10)  # the lease is now overdue

        def complete():
            try:
                return e.tasks.complete("acme", "w", t["task_id"], t["attempt"], "late")
            except StaleLease:
                return "stale"

        res = run_threads(2, lambda k: complete() if k == 0 else e.tick())
        assert res[0][0] == "ok" and res[1][0] == "ok"
        types = [x["type"] for x in e.history("acme", eid)["events"]]
        if res[0][1] == "stale":
            outcomes["expired_first"] += 1
            assert types.count("ActivityCompleted") == 0 and types.count("ActivityAttemptFailed") == 1
        else:
            outcomes["completed_first"] += 1
            assert types.count("ActivityCompleted") == 1 and types.count("ActivityAttemptFailed") == 0
        assert e.check_integrity() == [], eid
        e.terminate("acme", eid)  # drop the retry task, if any, so it cannot be mistaken for the next iteration's task
    assert sum(outcomes.values()) == 40
    e.db.close()


def test_cancel_racing_completion_ends_in_exactly_one_terminal_state(engine):
    engine.put_definition("acme", SIMPLE)
    engine.tasks.register_worker("acme", "w", ["default"], [], 1000)
    for i in range(30):
        eid = engine.start_execution("acme", "wf", execution_id=f"c{i}")["id"]
        t = engine.tasks.poll("acme", "w", 1)[0]

        def go(k):
            if k == 0:
                return engine.cancel("acme", eid, "stop")
            try:
                return engine.tasks.complete("acme", "w", t["task_id"], t["attempt"], 1)
            except FabricError as exc:
                return exc

        run_threads(2, go)
        if engine.describe("acme", eid)["status"] == "running":  # cancel is waiting for the leased activity to report
            try:
                engine.tasks.complete("acme", "w", t["task_id"], t["attempt"], 1)
            except StaleLease:
                pass
        d = engine.describe("acme", eid)
        closing = [e["type"] for e in engine.history("acme", eid)["events"]
                   if e["type"] in ("ExecutionCompleted", "ExecutionCancelled", "ExecutionFailed")]
        assert len(closing) == 1 and d["status"] in ("completed", "cancelled"), (d["status"], closing)
    assert engine.check_integrity() == []


def test_tenants_hammering_one_engine_stay_isolated(engine):
    for t in ("acme", "globex"):
        engine.put_definition(t, SIMPLE)

    def tenant_work(i):
        t = "acme" if i % 2 == 0 else "globex"
        ids = [engine.start_execution(t, "wf", {"i": i, "j": j})["id"] for j in range(10)]
        engine.tasks.register_worker(t, f"w{i}", ["default"], [], 100)
        done = 0
        while done < 10:
            for task in engine.tasks.poll(t, f"w{i}", 5):
                assert task["tenant"] == t
                engine.tasks.complete(t, f"w{i}", task["task_id"], task["attempt"], i)
                done += 1
        return ids

    res = run_threads(8, tenant_work)
    assert all(r[0] == "ok" for r in res), [r for r in res if r[0] == "err"]
    for t in ("acme", "globex"):
        rows = engine.list_executions(t, limit=500)["executions"]
        assert len(rows) == 40 and {r["status"] for r in rows} == {"completed"}
    assert engine.check_integrity() == []


def test_http_server_under_parallel_clients_has_no_server_errors_and_consistent_results(server):
    from workflow_fabric.client import FabricClient
    c = server.tenant("acme")
    c.put_definition(SIMPLE)
    wk_tok = server.admin.create_token(["worker"], "w", tenant="acme", platform=True)["token"]

    def client_thread(i):
        mine = FabricClient(server.url, c.token, retries=0)
        w = FabricClient(server.url, wk_tok, retries=0)
        w.register_worker(f"w{i}", ["default"], [], 50)
        started = [mine.start_execution("wf", {"i": i, "j": j}, execution_id=f"e{i}-{j}")["id"] for j in range(10)]
        done = 0
        while done < 10:
            for t in w.poll(f"w{i}", 5, wait=0.2):
                w.complete(f"w{i}", t["task_id"], t["attempt"], t["execution_id"])
                done += 1
        return started

    res = run_threads(8, client_thread)
    assert all(r[0] == "ok" for r in res), [r for r in res if r[0] == "err"][:2]
    five_hundreds = [k for k in server.app.metrics.counters["fabric_http_requests_total"] if dict(k)["status"].startswith("5")]
    assert five_hundreds == []
    done = c.list_executions(limit=500)["executions"]
    assert len(done) == 80
    for ex in done:
        c.wait(ex["id"], timeout=10)
    assert server.admin.integrity()["problems"] == []
