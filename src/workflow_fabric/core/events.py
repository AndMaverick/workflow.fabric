"""History event types and the Event record."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

# Inputs: appended by the engine or API; they wake the workflow.
EXECUTION_STARTED = "ExecutionStarted"
SIGNAL_RECEIVED = "SignalReceived"
CANCEL_REQUESTED = "CancelRequested"
ACTIVITY_COMPLETED = "ActivityCompleted"
ACTIVITY_FAILED = "ActivityFailed"
ACTIVITY_TIMED_OUT = "ActivityTimedOut"
ACTIVITY_CANCELLED = "ActivityCancelled"
TIMER_FIRED = "TimerFired"
TIMER_CANCELLED = "TimerCancelled"
CHILD_COMPLETED = "ChildWorkflowCompleted"
CHILD_FAILED = "ChildWorkflowFailed"
CHILD_CANCELLED = "ChildWorkflowCancelled"

# Commands: appended as the result of a decision.
ACTIVITY_SCHEDULED = "ActivityScheduled"
TIMER_STARTED = "TimerStarted"
CHILD_STARTED = "ChildWorkflowStarted"
MARKER_RECORDED = "MarkerRecorded"
ACTIVITY_CANCEL_REQUESTED = "ActivityCancelRequested"
TIMER_CANCEL_REQUESTED = "TimerCancelRequested"
CHILD_CANCEL_REQUESTED = "ChildCancelRequested"
EXECUTION_COMPLETED = "ExecutionCompleted"
EXECUTION_FAILED = "ExecutionFailed"
EXECUTION_CANCELLED = "ExecutionCancelled"

# Bookkeeping and operator events (never wake workflow code).
DECISION_COMPLETED = "DecisionCompleted"
DECISION_FAILED = "DecisionFailed"
ACTIVITY_ATTEMPT_FAILED = "ActivityAttemptFailed"
EXECUTION_PAUSED = "ExecutionPaused"
EXECUTION_RESUMED = "ExecutionResumed"
EXECUTION_MIGRATED = "ExecutionMigrated"
EXECUTION_TERMINATED = "ExecutionTerminated"
EXECUTION_TIMED_OUT = "ExecutionTimedOut"

COMMAND_EVENTS = {
    ACTIVITY_SCHEDULED, TIMER_STARTED, CHILD_STARTED, MARKER_RECORDED,
    ACTIVITY_CANCEL_REQUESTED, TIMER_CANCEL_REQUESTED, CHILD_CANCEL_REQUESTED,
    EXECUTION_COMPLETED, EXECUTION_FAILED, EXECUTION_CANCELLED,
}
TERMINAL_COMMAND_EVENTS = {EXECUTION_COMPLETED, EXECUTION_FAILED, EXECUTION_CANCELLED}
FORCED_TERMINAL_EVENTS = {EXECUTION_TERMINATED, EXECUTION_TIMED_OUT}
CLOSING_EVENTS = TERMINAL_COMMAND_EVENTS | FORCED_TERMINAL_EVENTS
INPUT_EVENTS = {
    EXECUTION_STARTED, SIGNAL_RECEIVED, CANCEL_REQUESTED, ACTIVITY_COMPLETED, ACTIVITY_FAILED,
    ACTIVITY_TIMED_OUT, ACTIVITY_CANCELLED, TIMER_FIRED, TIMER_CANCELLED, CHILD_COMPLETED,
    CHILD_FAILED, CHILD_CANCELLED,
}
RESOLUTION_EVENTS = INPUT_EVENTS - {EXECUTION_STARTED, SIGNAL_RECEIVED, CANCEL_REQUESTED}

# Status values stored on the execution record.
RUNNING, COMPLETED, FAILED, CANCELLED, TERMINATED, TIMED_OUT = (
    "running", "completed", "failed", "cancelled", "terminated", "timed_out")
STATUS_BY_CLOSING_EVENT = {
    EXECUTION_COMPLETED: COMPLETED, EXECUTION_FAILED: FAILED, EXECUTION_CANCELLED: CANCELLED,
    EXECUTION_TERMINATED: TERMINATED, EXECUTION_TIMED_OUT: TIMED_OUT,
}


@dataclass
class Event:
    seq: int
    type: str
    ts: float
    data: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {"seq": self.seq, "type": self.type, "ts": self.ts, "data": self.data}
