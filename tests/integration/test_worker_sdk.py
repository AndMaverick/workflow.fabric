"""Worker SDK behaviours: failure mapping, cancellation, heartbeats, lease loss, reconnection, graceful stop."""
import threading
import time

import pytest

from tests.helpers import activity_def, make_engine
from workflow_fabric.clock import SystemClock
from workflow_fabric.engine.service import Engine
from workflow_fabric.errors import FabricError, NotFound
from workflow_fabric.store.db import Database
from workflow_fabric.worker.sdk import ActivityCancelled, LocalTransport, NonRetryableError, Worker

pytestmark = pytest.mark.slow


def real_engine():
    e = Engine(Database(":memory:"), SystemClock())
    e.create_tenant("acme")
    return e


class Ticker:
    def __init__(self, e):
        self.e, self.stop = e, threading.Event()
        self.t = threading.Thread(target=self.run, daemon=True)

    def run(self):
        while not self.stop.is_set():
            self.e.tick()
            time.sleep(0.02)

    def __enter__(self):
        self.t.start()
        return self

    def __exit__(self, *a):
        self.stop.set()
        self.t.join(2)


def wait_status(e, eid, want=("completed", "failed", "cancelled"), timeout=10):
    end = time.time() + timeout
    while time.time() < end:
        d = e.describe("acme", eid)
        if d["status"] in want:
            return d
        time.sleep(0.01)
    raise AssertionError(e.describe("acme", eid))


def one_step(activity="x", **opts):
    return activity_def("wf", steps=[{"id": "a", "type": "activity", "activity": activity, **opts}])


def attempts(e, eid):
    return [x["data"]["attempt"] for x in e.history("acme", eid)["events"] if x["type"] in ("ActivityAttemptFailed", "ActivityFailed")]


def test_unknown_activity_is_retried_to_exhaustion_but_a_non_retryable_error_stops_at_once():
    e = real_engine()
    e.put_definition("acme", one_step("missing", retry={"max_attempts": 4, "initial_interval": 0.01}))
    e.put_definition("acme", activity_def("wf2", steps=[{"id": "a", "type": "activity", "activity": "nr", "retry": {"max_attempts": 5, "initial_interval": 0.01}}]))
    w = Worker(LocalTransport(e, "acme"), "w", poll_interval=0.005)

    @w.activity("nr")
    def nr(ctx, i):
        raise NonRetryableError("never again")

    with Ticker(e), w:
        a = e.start_execution("acme", "wf")["id"]
        b = e.start_execution("acme", "wf2")["id"]
        da, db = wait_status(e, a), wait_status(e, b)
    assert da["status"] == "failed" and da["error"]["type"] == "UnknownActivity" and attempts(e, a) == [1, 2, 3, 4]
    assert db["status"] == "failed" and db["error"]["type"] == "NonRetryableError" and attempts(e, b) == [1]
    assert w.failed == 5


def test_cancelling_a_running_activity_reaches_the_code_through_heartbeat():
    e = real_engine()
    e.put_definition("acme", one_step("loop", timeouts={"heartbeat": 0.3}))
    w = Worker(LocalTransport(e, "acme"), "w", poll_interval=0.005)
    started = threading.Event()

    @w.activity("loop")
    def loop(ctx, i):
        started.set()
        for _ in range(500):
            ctx.heartbeat({"progress": 1})  # raises ActivityCancelled once the server says so
            time.sleep(0.01)
        return "finished"

    with Ticker(e), w:
        eid = e.start_execution("acme", "wf")["id"]
        assert started.wait(5)
        e.cancel("acme", eid, "stop")
        d = wait_status(e, eid)
    assert d["status"] == "cancelled"


def test_heartbeat_details_survive_into_the_next_attempt():
    e = real_engine()
    e.put_definition("acme", one_step("resume", retry={"max_attempts": 3, "initial_interval": 0.01}))
    w = Worker(LocalTransport(e, "acme"), "w", poll_interval=0.005)
    seen = []

    @w.activity("resume")
    def resume(ctx, i):
        seen.append(ctx.previous_heartbeat)
        if ctx.attempt == 1:
            ctx.heartbeat({"offset": 42})
            raise RuntimeError("crash after checkpoint")
        return ctx.previous_heartbeat["offset"]

    with Ticker(e), w:
        d = wait_status(e, e.start_execution("acme", "wf")["id"])
    assert d["status"] == "completed" and d["result"] == {"a": 42}
    assert seen == [None, {"offset": 42}]


def test_an_attempt_that_lost_its_lease_does_not_report_and_the_retry_wins():
    e = real_engine()
    e.put_definition("acme", one_step("slow", timeouts={"heartbeat": 0.15}, retry={"max_attempts": 3, "initial_interval": 0.01}))
    t = LocalTransport(e, "acme")
    block, release = threading.Event(), threading.Event()
    slow = Worker(t, "slow", poll_interval=0.005)
    # a worker that never heartbeats on its own: replace its heartbeat loop by stopping it from beating
    slow.handlers["slow"] = lambda ctx, i: (block.set(), release.wait(5), "late-result-from-lost-attempt")[2]
    fast = Worker(t, "fast", poll_interval=0.005)
    fast.handlers["slow"] = lambda ctx, i: "result-from-retry"
    with Ticker(e):
        slow.start()
        eid = e.start_execution("acme", "wf")["id"]
        assert block.wait(5)
        slow._stop.set()  # stop its poll and heartbeat loops so the lease lapses while the activity is still running
        fast.start()
        d = wait_status(e, eid)
        release.set()
        time.sleep(0.2)
        fast.stop()
        slow.stop(graceful=False)
    assert d["status"] == "completed" and d["result"] == {"a": "result-from-retry"}
    hist = [x["type"] for x in e.history("acme", eid)["events"]]
    assert hist.count("ActivityCompleted") == 1 and "ActivityAttemptFailed" in hist


def test_worker_reregisters_when_the_server_forgot_it_and_survives_transport_errors():
    e = real_engine()
    e.put_definition("acme", one_step("ok"))
    real = LocalTransport(e, "acme")
    fails = {"n": 3}

    class Flaky:
        def __getattr__(self, name):
            fn = getattr(real, name)
            if name != "poll":
                return fn

            def poll(*a, **k):
                if fails["n"] > 0:
                    fails["n"] -= 1
                    raise ConnectionError("network down")
                return fn(*a, **k)
            return poll

    w = Worker(Flaky(), "w", poll_interval=0.005)
    w.register("ok", lambda ctx, i: "done")
    with Ticker(e), w:
        e.tasks.deregister_worker("acme", "w")  # server restart with a fresh worker table
        d = wait_status(e, e.start_execution("acme", "wf")["id"])
    assert d["status"] == "completed" and fails["n"] == 0


def test_result_delivery_retries_server_errors_and_drops_client_errors():
    e = real_engine()
    real = LocalTransport(e, "acme")
    calls = {"complete": 0}

    class T:
        def __getattr__(self, name):
            return getattr(real, name)

        def complete(self, worker_id, task_id, attempt, result):
            calls["complete"] += 1
            if calls["complete"] < 3:
                raise FabricError("temporarily unavailable")  # status 500
            return real.complete(worker_id, task_id, attempt, result)

    e.put_definition("acme", one_step("ok"))
    w = Worker(T(), "w", poll_interval=0.005)
    w.register("ok", lambda ctx, i: 1)
    with Ticker(e), w:
        wait_status(e, e.start_execution("acme", "wf")["id"])
    assert calls["complete"] == 3

    e2 = real_engine()
    e2.put_definition("acme", one_step("ok"))
    real2 = LocalTransport(e2, "acme")
    dropped = {"n": 0}

    class Gone:
        def __getattr__(self, name):
            return getattr(real2, name)

        def complete(self, *a):
            dropped["n"] += 1
            raise NotFound("gone")

    w2 = Worker(Gone(), "w", poll_interval=0.005)
    w2.register("ok", lambda ctx, i: 1)
    with Ticker(e2), w2:
        e2.start_execution("acme", "wf")
        time.sleep(0.4)
    assert dropped["n"] == 1  # a client-side rejection is not retried


def test_graceful_stop_waits_for_running_work_and_deregisters():
    e = real_engine()
    e.put_definition("acme", one_step("slowish"))
    w = Worker(LocalTransport(e, "acme"), "w", poll_interval=0.005)
    started = threading.Event()

    def slowish(ctx, i):
        started.set()
        time.sleep(0.3)
        return "done"

    w.register("slowish", slowish)
    with Ticker(e):
        w.start()
        eid = e.start_execution("acme", "wf")["id"]
        assert started.wait(5)
        w.stop(graceful=True, timeout=5)
        assert e.describe("acme", eid)["status"] == "completed"
    assert e.tasks.list_workers("acme") == []


def test_activity_decorator_defaults_to_the_function_name():
    e = make_engine()
    w = Worker(LocalTransport(e, "acme"), "w")

    @w.activity()
    def charge_card(ctx, i):
        return 1

    assert "charge_card" in w.handlers


def test_a_freed_slot_is_refilled_at_once_not_after_the_poll_interval():
    """Regression: with every slot busy the poll loop slept a full poll interval, so a one-slot worker
    could start at most one activity per interval however fast its activities were."""
    e = real_engine()
    steps = [{"id": f"s{i}", "type": "activity", "activity": "fast", **({"after": [f"s{i - 1}"]} if i else {})} for i in range(8)]
    e.put_definition("acme", activity_def(steps=steps))
    eid = e.start_execution("acme", "wf", {})["id"]
    w = Worker(LocalTransport(e, "acme"), "w1", slots=1, poll_interval=1.0)
    w.register("fast", lambda ctx, i: "ok")
    t0 = time.time()
    with Ticker(e), w:
        d = wait_status(e, eid, timeout=20)
    assert d["status"] == "completed"
    assert time.time() - t0 < 4.0, "eight sequential activities took longer than a few poll intervals"
