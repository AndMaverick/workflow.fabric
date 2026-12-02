"""Stateful property test: random interleavings of everything that can happen to running workflows.

A worker completes, fails, heartbeats, repeats and mis-reports tasks; the clock jumps and the engine ticks (timers,
lease expiry, retries, deadlines fire in whatever order that produces); signals, approvals, cancellations, pauses,
resumes, terminations and re-decisions arrive at arbitrary moments, including right after each other and after the
execution has closed. After every step these must hold:

* the derived tables agree with the histories (`check_integrity`);
* no execution is stuck, and every history replays under its workflow code with exactly the commands recorded
  (deterministic replay) and no divergence;
* a completion is recorded at most once per activity, however often it is reported;
* a report that is refused leaves the history untouched.
"""
from hypothesis import settings
from hypothesis import strategies as st
from hypothesis.stateful import RuleBasedStateMachine, invariant, rule

from tests.helpers import make_engine
from workflow_fabric.clock import ManualClock
from workflow_fabric.core.compat import can_replay
from workflow_fabric.errors import FabricError

KID = {"name": "kid", "version": 1, "steps": [{"id": "k", "type": "activity", "activity": "act.k"}],
       "output": {"v": {"$expr": "steps.k.output"}}}

MIX = {
    "name": "mix", "version": 1, "failure_policy": "compensate", "cancel_policy": "compensate", "execution_timeout": 400,
    "defaults": {"retry": {"max_attempts": 3, "initial_interval": 1, "backoff": 2.0, "max_interval": 10},
                 "timeouts": {"heartbeat": 15}},
    "steps": [
        {"id": "a", "type": "activity", "activity": "act.a", "compensate": {"activity": "undo.a"}},
        {"id": "t", "type": "timer", "duration": 20},
        {"id": "s", "type": "signal", "signal": "go", "timeout": 60, "on_timeout": "continue"},
        {"id": "ap", "type": "approval", "approvers": ["risk"], "after": ["a"], "timeout": 90, "on_timeout": "reject"},
        {"id": "f", "type": "fanout", "items": [1, 2, 3], "max_concurrency": 2, "after": ["a"],
         "body": {"activity": "act.f", "input": {"n": {"$expr": "item"}}, "compensate": {"activity": "undo.f"}}},
        {"id": "k", "type": "child", "workflow": "kid", "after": ["t"]},
        {"id": "z", "type": "activity", "activity": "act.z", "after": ["s", "ap", "f", "k"], "compensate": {"activity": "undo.z"}},
    ],
}


class EngineMachine(RuleBasedStateMachine):
    def __init__(self):
        super().__init__()
        self.clock = ManualClock(1_000_000.0)
        self.e = make_engine(self.clock)
        self.e.put_definition("acme", KID)
        self.e.put_definition("acme", MIX)
        self.e.tasks.register_worker("acme", "w", ["default"], [], 1000)
        self.held: list[dict] = []   # leased and not yet reported
        self.reported: list[dict] = []  # reported successfully at least once
        self.started = 0

    # -- helpers
    def _ids(self):
        return [r["id"] for r in self.e.db.query("SELECT id FROM executions WHERE tenant='acme' ORDER BY created_at, id")]

    def _pick(self, data, seq):
        return seq[data % len(seq)] if seq else None

    def _events(self, eid):
        return self.e.history("acme", eid, limit=5000)["events"]

    # -- rules
    @rule()
    def start(self):
        if self.started < 3:
            self.started += 1
            self.e.start_execution("acme", "mix", {}, execution_id=f"m{self.started}")

    @rule(n=st.integers(1, 4))
    def poll(self, n):
        self.held.extend(self.e.tasks.poll("acme", "w", n))

    @rule()
    def a_well_behaved_worker_finishes_everything_it_can(self):
        """Without this, random choices cancel or terminate most executions before they get anywhere."""
        for _ in range(12):
            got = self.e.tasks.poll("acme", "w", 5)
            if not got:
                return
            for t in got:
                self.e.tasks.complete("acme", "w", t["task_id"], t["attempt"], 1)
                self.reported.append(t)

    @rule(i=st.integers(0, 50), result=st.integers(0, 9))
    def complete(self, i, result):
        t = self._pick(i, self.held)
        if t is None:
            return
        try:
            out = self.e.tasks.complete("acme", "w", t["task_id"], t["attempt"], result)
        except FabricError:
            self.held.remove(t)  # lost its lease (expired, cancelled or execution closed)
            return
        self.held.remove(t)
        self.reported.append(t)
        assert out["accepted"]

    @rule(i=st.integers(0, 50), hard=st.booleans())
    def fail(self, i, hard):
        t = self._pick(i, self.held)
        if t is None:
            return
        try:
            self.e.tasks.fail("acme", "w", t["task_id"], t["attempt"],
                              {"type": "Boom", "message": "x", "non_retryable": hard})
        except FabricError:
            pass
        self.held.remove(t)

    @rule(i=st.integers(0, 50))
    def repeat_a_report(self, i):
        t = self._pick(i, self.reported)
        if t is None:
            return
        before = [x for x in self._events(t["execution_id"])]
        try:
            out = self.e.tasks.complete("acme", "w", t["task_id"], t["attempt"], 123)
            assert out["duplicate"] is True
        except FabricError:
            pass  # the execution has closed or the attempt is no longer ours: refused is fine
        assert self._events(t["execution_id"]) == before, "a repeated completion changed the history"

    @rule(i=st.integers(0, 50), bump=st.integers(1, 3))
    def report_the_wrong_attempt(self, i, bump):
        t = self._pick(i, self.held)
        if t is None:
            return
        before = self._events(t["execution_id"])
        try:
            # far above max_attempts: this one worker may legitimately own a later attempt of the same task
            self.e.tasks.complete("acme", "w", t["task_id"], t["attempt"] + 1000 * bump, 1)
            raise AssertionError("a wrong attempt was accepted")
        except FabricError:
            pass
        assert self._events(t["execution_id"]) == before

    @rule(i=st.integers(0, 50))
    def heartbeat(self, i):
        t = self._pick(i, self.held)
        if t is None:
            return
        try:
            self.e.tasks.heartbeat("acme", "w", t["task_id"], t["attempt"], {"p": 1})
        except FabricError:
            self.held.remove(t)

    @rule(seconds=st.sampled_from([1, 3, 10, 25, 70, 200]))
    def advance_and_tick(self, seconds):
        self.clock.advance(seconds)
        self.e.tick()

    @rule(i=st.integers(0, 50), dedupe=st.booleans())
    def signal(self, i, dedupe):
        eid = self._pick(i, self._ids())
        if eid is None:
            return
        try:
            self.e.signal("acme", eid, "go", {"x": 1}, dedupe_id=f"d{i % 3}" if dedupe else None)
        except FabricError:
            pass

    @rule(i=st.integers(0, 50), decision=st.sampled_from(["approved", "approved", "approved", "rejected"]))
    def approve(self, i, decision):
        eid = self._pick(i, self._ids())
        if eid is None:
            return
        try:
            self.e.decide_approval("acme", eid, "ap", decision, "kim", None, {"approver:risk"})
        except FabricError:
            pass

    @rule(i=st.integers(0, 50), rare=st.integers(0, 5))
    def cancel(self, i, rare):
        eid = self._pick(i, self._ids())
        if eid is not None and rare == 0:  # rare, so that executions get far enough to be interesting
            self.e.cancel("acme", eid, "stop")

    @rule(i=st.integers(0, 50), rare=st.integers(0, 3))
    def pause(self, i, rare):
        eid = self._pick(i, self._ids())
        if eid is not None and rare == 0:
            try:
                self.e.pause("acme", eid)
            except FabricError:
                pass

    @rule(i=st.integers(0, 50))
    def resume(self, i):
        eid = self._pick(i, self._ids())
        if eid is not None:
            try:
                self.e.resume("acme", eid)
            except FabricError:
                pass

    @rule(i=st.integers(0, 50), rare=st.integers(0, 10))
    def terminate(self, i, rare):
        if rare == 0:  # rare: it ends most interesting runs
            eid = self._pick(i, self._ids())
            if eid is not None:
                self.e.terminate("acme", eid, "operator")

    @rule(i=st.integers(0, 50))
    def redecide(self, i):
        eid = self._pick(i, self._ids())
        if eid is not None:
            try:
                self.e.redecide("acme", eid)
            except FabricError:
                pass

    # -- invariants
    @invariant()
    def derived_state_matches_histories(self):
        assert self.e.check_integrity() == []

    @invariant()
    def every_history_replays_exactly(self):
        for eid in self._ids():
            d = self.e.describe("acme", eid)
            assert not d["stuck"], f"{eid} is stuck: {d['stuck']}"
            res = self.e.registry.resolve("acme", d["workflow"], d["version"])
            ok, why = can_replay(res.fn, eid, self.e._load_events("acme", eid))
            assert ok, f"{eid} does not replay: {why}"

    @invariant()
    def a_completion_is_recorded_at_most_once_per_activity(self):
        for eid in self._ids():
            seen: dict[str, int] = {}
            for x in self._events(eid):
                if x["type"] in ("ActivityCompleted", "ActivityFailed", "ActivityCancelled", "ActivityTimedOut"):
                    seen[x["data"]["key"]] = seen.get(x["data"]["key"], 0) + 1
            assert all(n == 1 for n in seen.values()), f"{eid}: an activity was resolved twice: {seen}"


EngineMachine.TestCase.settings = settings(stateful_step_count=60, deadline=None)
TestEngineInterleavings = EngineMachine.TestCase
