"""In-memory workflow simulator for unit-testing workflow code and definitions.

The simulator applies the same decision protocol as the server (replay,
persist commands, `DecisionCompleted`) but resolves activities, timers and
children only when the test says so. It needs no database, threads or network.
"""

from __future__ import annotations

from typing import Any, Callable

from .clock import ManualClock
from .core import events as ev
from .core.dag import make_workflow
from .core.definition import Definition
from .core.runner import Decision, replay


class Simulator:
    def __init__(self, workflow: Callable[..., Any] | Definition, input: Any = None,
                 execution_id: str = "sim-1", clock: ManualClock | None = None, autostart: bool = True):
        self.fn = make_workflow(workflow) if isinstance(workflow, Definition) else workflow
        self.execution_id = execution_id
        self.clock = clock or ManualClock(1_000.0)
        self.history: list[ev.Event] = []
        self.open_activities: dict[str, dict[str, Any]] = {}
        self.leased: set[str] = set()
        self.open_timers: dict[str, float] = {}
        self.open_children: dict[str, dict[str, Any]] = {}
        self.decisions = 0
        self.append(ev.EXECUTION_STARTED, {"input": input})
        if autostart:
            self.decide()

    # -- history plumbing
    def append(self, type_: str, data: dict[str, Any] | None = None) -> ev.Event:
        e = ev.Event(len(self.history) + 1, type_, self.clock.now(), data or {})
        self.history.append(e)
        return e

    @property
    def status(self) -> str:
        for e in reversed(self.history):
            if e.type in ev.STATUS_BY_CLOSING_EVENT:
                return ev.STATUS_BY_CLOSING_EVENT[e.type]
        return ev.RUNNING

    @property
    def closing_event(self) -> ev.Event | None:
        for e in reversed(self.history):
            if e.type in ev.CLOSING_EVENTS:
                return e
        return None

    @property
    def result(self) -> Any:
        c = self.closing_event
        return None if c is None else c.data.get("result")

    @property
    def error(self) -> Any:
        c = self.closing_event
        return None if c is None else c.data.get("error")

    def event_types(self) -> list[str]:
        return [e.type for e in self.history]

    # -- decision loop
    def decide(self) -> Decision | None:
        last: Decision | None = None
        while self.status == ev.RUNNING and self._pending_inputs():
            d = replay(self.fn, self.execution_id, self.history)
            last = d
            self.decisions += 1
            followups: list[tuple[str, dict[str, Any]]] = []
            for c in d.commands:
                self._apply_command(c, followups)
            self.append(ev.DECISION_COMPLETED)
            for t, data in followups:  # engine-made inputs land after the marker: they start the next batch
                self.append(t, data)
            if d.closed:
                self._close_cleanup()
        return last

    def _pending_inputs(self) -> bool:
        for e in reversed(self.history):
            if e.type == ev.DECISION_COMPLETED:
                return False
            if e.type in ev.INPUT_EVENTS:
                return True
        return False

    def _apply_command(self, c: Any, followups: list[tuple[str, dict[str, Any]]]) -> None:
        data = c.to_event_data()
        t = c.event_type()
        if c.kind == "activity":
            self.open_activities[c.key] = data
        elif c.kind == "timer":
            data["fire_at"] = self.clock.now() + data["seconds"]
            self.open_timers[c.key] = data["fire_at"]
        elif c.kind == "child":
            self.open_children[c.key] = data
        self.append(t, data)
        if c.kind == "cancel_activity":
            k = data["target"]
            if k in self.open_activities and k not in self.leased:
                del self.open_activities[k]
                followups.append((ev.ACTIVITY_CANCELLED, {"key": k}))
        elif c.kind == "cancel_timer":
            k = data["target"]
            if self.open_timers.pop(k, None) is not None:
                followups.append((ev.TIMER_CANCELLED, {"key": k}))
        elif c.kind == "cancel_child":
            if self.open_children.pop(data["target"], None) is not None:
                followups.append((ev.CHILD_CANCELLED, {"key": data["target"]}))

    def _close_cleanup(self) -> None:
        self.open_activities.clear()
        self.open_timers.clear()

    # -- driving from tests
    def lease(self, key: str) -> None:
        """Mark an activity as picked up by a worker (cancellation then waits for it)."""
        self.leased.add(key)

    def complete(self, key: str, result: Any = None) -> None:
        self._take_activity(key)
        self.append(ev.ACTIVITY_COMPLETED, {"key": key, "result": result})
        self.decide()

    def fail(self, key: str, message: str = "boom", type: str = "ActivityError") -> None:
        self._take_activity(key)
        self.append(ev.ACTIVITY_FAILED, {"key": key, "error": {"type": type, "message": message}})
        self.decide()

    def time_out(self, key: str, kind: str = "start_to_close") -> None:
        self._take_activity(key)
        self.append(ev.ACTIVITY_TIMED_OUT, {"key": key, "kind": kind})
        self.decide()

    def _take_activity(self, key: str) -> None:
        if key not in self.open_activities:
            raise KeyError(f"no open activity {key!r}; open: {sorted(self.open_activities)}")
        del self.open_activities[key]
        self.leased.discard(key)

    def signal(self, name: str, payload: Any = None) -> None:
        self.append(ev.SIGNAL_RECEIVED, {"name": name, "payload": payload})
        self.decide()

    def cancel(self, reason: str = "") -> None:
        self.append(ev.CANCEL_REQUESTED, {"reason": reason})
        self.decide()

    def advance(self, seconds: float) -> None:
        self.clock.advance(seconds)
        for key, at in sorted(self.open_timers.items(), key=lambda kv: (kv[1], kv[0])):
            if at <= self.clock.now() and self.status == ev.RUNNING:
                del self.open_timers[key]
                self.append(ev.TIMER_FIRED, {"key": key})
        self.decide()

    def resolve_child(self, key: str, outcome: str = "completed", result: Any = None, error: Any = None) -> None:
        self.open_children.pop(key, None)
        t = {"completed": ev.CHILD_COMPLETED, "failed": ev.CHILD_FAILED, "cancelled": ev.CHILD_CANCELLED}[outcome]
        data: dict[str, Any] = {"key": key}
        if outcome == "completed":
            data["result"] = result
        if outcome == "failed":
            data["error"] = error or {"type": "ChildError", "message": "child failed"}
        self.append(t, data)
        self.decide()

    def run_all(self, handler: Callable[[str, Any], Any], limit: int = 10_000) -> None:
        """Complete every activity with `handler(activity_name, input)` until quiescent.

        If the handler raises, the activity is failed with the exception text.
        """
        for _ in range(limit):
            if self.status != ev.RUNNING or not self.open_activities:
                return
            key = sorted(self.open_activities)[0]
            d = self.open_activities[key]
            try:
                out = handler(d["activity"], d["input"])
            except Exception as exc:  # noqa: BLE001
                self.fail(key, str(exc), type(exc).__name__)
            else:
                self.complete(key, out)
        raise RuntimeError("run_all exceeded its step limit")
