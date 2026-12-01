"""Pure fold of an event history into the execution's derived state."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from ..errors import HistoryCorrupt
from . import events as ev


@dataclass
class ExecState:
    status: str = ev.RUNNING
    input: Any = None
    result: Any = None
    error: Any = None
    started_at: float | None = None
    closed_at: float | None = None
    open_activities: dict[str, dict[str, Any]] = field(default_factory=dict)
    open_timers: dict[str, dict[str, Any]] = field(default_factory=dict)
    open_children: dict[str, dict[str, Any]] = field(default_factory=dict)
    cancel_requested: bool = False
    paused: bool = False
    pending_input: bool = False  # input events exist after the last DecisionCompleted
    signals: int = 0
    last_seq: int = 0
    waiting_approvals: dict[str, dict[str, Any]] = field(default_factory=dict)

    def summary(self) -> dict[str, Any]:
        return {
            "status": self.status, "result": self.result, "error": self.error,
            "open_activities": sorted(self.open_activities), "open_timers": sorted(self.open_timers),
            "open_children": sorted(self.open_children), "cancel_requested": self.cancel_requested,
            "paused": self.paused, "pending_input": self.pending_input,
            "waiting_approvals": sorted(self.waiting_approvals), "signals": self.signals,
        }


def project(events: list[ev.Event]) -> ExecState:
    s = ExecState()
    try:
        for e in events:
            apply_event(s, e)
    except (KeyError, TypeError, AttributeError, ValueError) as exc:
        raise HistoryCorrupt(f"event {e.seq} ({e.type}) is malformed: {type(exc).__name__}: {exc}") from None
    return s


def apply_event(s: ExecState, e: ev.Event) -> None:
    t, d = e.type, e.data
    s.last_seq = e.seq
    if t == ev.EXECUTION_STARTED:
        s.input, s.started_at = d.get("input"), e.ts
    elif t == ev.ACTIVITY_SCHEDULED:
        s.open_activities[d["key"]] = d
    elif t == ev.TIMER_STARTED:
        s.open_timers[d["key"]] = d
    elif t == ev.CHILD_STARTED:
        s.open_children[d["key"]] = d
    elif t in (ev.ACTIVITY_COMPLETED, ev.ACTIVITY_FAILED, ev.ACTIVITY_TIMED_OUT, ev.ACTIVITY_CANCELLED):
        s.open_activities.pop(d["key"], None)
    elif t in (ev.TIMER_FIRED, ev.TIMER_CANCELLED):
        s.open_timers.pop(d["key"], None)
    elif t in (ev.CHILD_COMPLETED, ev.CHILD_FAILED, ev.CHILD_CANCELLED):
        s.open_children.pop(d["key"], None)
    elif t == ev.SIGNAL_RECEIVED:
        s.signals += 1
    elif t == ev.CANCEL_REQUESTED:
        s.cancel_requested = True
    elif t == ev.EXECUTION_PAUSED:
        s.paused = True
    elif t == ev.EXECUTION_RESUMED:
        s.paused = False
    elif t == ev.MARKER_RECORDED:
        if d.get("name") == "approval.requested":
            s.waiting_approvals[d["value"]["step"]] = d["value"]
        elif d.get("name") == "approval.resolved":
            s.waiting_approvals.pop(d["value"]["step"], None)
    if t == ev.DECISION_COMPLETED:
        s.pending_input = False
    elif t in ev.INPUT_EVENTS:
        s.pending_input = True
    if t in ev.CLOSING_EVENTS:
        s.status = ev.STATUS_BY_CLOSING_EVENT[t]
        s.closed_at = e.ts
        s.result, s.error = d.get("result"), d.get("error")
        s.open_activities.clear()
        s.open_timers.clear()
        s.open_children.clear()
        s.waiting_approvals.clear()
        s.pending_input = False
