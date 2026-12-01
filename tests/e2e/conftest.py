import threading
import time

import pytest

from tests.helpers import make_engine
from workflow_fabric.sim.services import Effects, Inventory, Lending, Payments
from workflow_fabric.worker.sdk import LocalTransport, Worker
from workflow_fabric.workflows import install
from workflow_fabric.workflows.activities import register_business_activities


class Env:
    def __init__(self, slots: int = 8, workers: int = 1):
        self.engine = make_engine()
        self.fx = Effects(":memory:")
        install(self.engine, "acme")
        self.workers = []
        for i in range(workers):
            w = Worker(LocalTransport(self.engine, "acme"), f"w{i}", slots=slots, poll_interval=0.005)
            register_business_activities(w, self.fx)
            self.workers.append(w)
        self.pay, self.inv = Payments(self.fx), Inventory(self.fx)
        self._ticker_stop = threading.Event()
        self._ticker = threading.Thread(target=self._tick_loop, daemon=True)

    def _tick_loop(self):
        while not self._ticker_stop.is_set():
            self.engine.clock.advance(0.02)  # retry backoff is measured on the engine clock, so let it run
            self.engine.tick()
            time.sleep(0.01)

    def __enter__(self):
        for w in self.workers:
            w.start()
        self._ticker.start()
        return self

    def __exit__(self, *a):
        self._ticker_stop.set()
        self._ticker.join(2)
        for w in self.workers:
            w.stop()

    def start(self, workflow, input, **kw):
        return self.engine.start_execution("acme", workflow, input, **kw)["id"]

    def wait(self, eid, timeout=10.0, until=("completed", "failed", "cancelled", "terminated", "timed_out")):
        end = time.time() + timeout
        while time.time() < end:
            d = self.engine.describe("acme", eid)
            if d["status"] in until:
                return d
            time.sleep(0.01)
        raise AssertionError(f"timeout waiting for {eid}: {self.engine.describe('acme', eid)}")

    def wait_for(self, cond, timeout=10.0, what="condition"):
        end = time.time() + timeout
        while time.time() < end:
            if cond():
                return
            time.sleep(0.01)
        raise AssertionError(f"timeout waiting for {what}")

    def effect_ops(self):
        return [(e["service"], e["op"]) for e in self.fx.effects()]


@pytest.fixture
def env():
    with Env() as e:
        yield e


def find_applicant(pred):
    for i in range(10_000):
        a = f"applicant-{i}"
        if pred(Lending.score_for(a)):
            return a
    raise AssertionError("no applicant found")
