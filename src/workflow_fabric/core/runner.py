"""Deterministic replay of workflow code against an event history.

Workflow code is a generator function ``fn(ctx, input)``. It issues commands
through ``ctx`` (activities, timers, child workflows, markers) which return
futures, and suspends with ``yield future``. The runner re-executes the code
from the start on every decision, feeding it the recorded history batch by
batch (a batch ends at a ``DecisionCompleted`` marker). For every historical
batch the commands the code issues must equal the commands recorded in that
batch; any difference raises ``NondeterminismError``. Commands issued in the
final, pending batch are new and are returned to the engine to be persisted.
"""

from __future__ import annotations

import random
import uuid
from dataclasses import dataclass, field
from typing import Any, Callable, Generator

from ..errors import NondeterminismError
from ..util import canonical_json, check_json, fingerprint
from . import events as ev
from .definition import ActivityOptions
from .retry import RetryPolicy

# ---- exceptions visible to workflow code ------------------------------------


class WorkflowError(Exception):
    """Base class for errors thrown into or raised by workflow code."""


class WorkflowFailure(WorkflowError):
    """Raise from workflow code to fail the execution with a typed error."""

    def __init__(self, message: str, type: str = "WorkflowFailure", details: Any = None):
        super().__init__(message)
        self.type, self.message, self.details = type, message, details

    def to_error(self) -> dict[str, Any]:
        e = {"type": self.type, "message": self.message}
        if self.details is not None:
            e["details"] = self.details
        return e


class ActivityFailure(WorkflowError):
    """An activity (or timeout of an activity) failed after all retries."""

    def __init__(self, error: dict[str, Any], key: str = ""):
        super().__init__(error.get("message", "activity failed"))
        self.error, self.key = error, key

    @property
    def type(self) -> str:
        return str(self.error.get("type", "ActivityFailure"))


class ChildWorkflowFailure(ActivityFailure):
    pass


class FutureCancelled(WorkflowError):
    """The awaited command was cancelled."""


class WorkflowCancelled(WorkflowError):
    """Thrown into workflow code when cancellation of the execution is requested."""


# ---- futures ----------------------------------------------------------------

PENDING, DONE, FAILED, CANCELLED = "pending", "done", "failed", "cancelled"


class Future:
    state = PENDING
    value: Any = None
    error: BaseException | None = None
    resolved_seq: int = -1

    def ready(self) -> bool:
        return self.state != PENDING

    def done(self) -> bool:
        return self.state == DONE

    def failed(self) -> bool:
        return self.state == FAILED

    def cancelled(self) -> bool:
        return self.state == CANCELLED

    def result(self) -> Any:
        """Value of a resolved future; raises its failure; error if still pending."""
        if self.state == DONE:
            return self.value
        if self.state == FAILED:
            assert self.error is not None
            raise self.error
        if self.state == CANCELLED:
            raise FutureCancelled("cancelled")
        raise WorkflowError("future is not resolved yet; yield it first")

    def cancel(self) -> None:  # overridden
        pass

    def _resolve(self, state: str, value: Any = None, error: BaseException | None = None, seq: int = -1) -> None:
        self.state, self.value, self.error, self.resolved_seq = state, value, error, seq


class CommandFuture(Future):
    def __init__(self, ctx: "WorkflowContext", kind: str, key: str):
        self.ctx, self.kind, self.key = ctx, kind, key
        self.cancel_issued = False

    def cancel(self) -> None:
        if self.state != PENDING or self.cancel_issued or self.kind == "marker":
            return
        self.cancel_issued = True
        self.ctx._issue(f"cancel_{self.kind}", f"cancel:{self.key}", {"target": self.key})


class SignalFuture(Future):
    def __init__(self, ctx: "WorkflowContext", name: str):
        self.ctx, self.name = ctx, name

    def cancel(self) -> None:
        if self.state == PENDING:
            self.ctx._signal_waiters.remove(self)
            self._resolve(CANCELLED)


class Composite(Future):
    """all()/any() over futures; evaluated lazily from child states."""

    def __init__(self, mode: str, children: list[Future], return_exceptions: bool = False):
        self.mode, self.children, self.return_exceptions = mode, children, return_exceptions

    def ready(self) -> bool:
        self._eval()
        return self.state != PENDING

    def _eval(self) -> None:
        if self.state != PENDING:
            return
        ch = self.children
        if self.mode == "any":
            for i, c in enumerate(ch):
                if c.ready():
                    self._resolve(DONE, (i, _outcome(c)), seq=c.resolved_seq)
                    return
            return
        if not self.return_exceptions:
            for c in ch:
                if c.state == FAILED:
                    self._resolve(FAILED, error=c.error, seq=c.resolved_seq)
                    return
                if c.state == CANCELLED:
                    self._resolve(FAILED, error=FutureCancelled("a child future was cancelled"), seq=c.resolved_seq)
                    return
        if all(c.ready() for c in ch):
            vals = [_outcome(c) for c in ch]
            self._resolve(DONE, vals, seq=max((c.resolved_seq for c in ch), default=-1))

    def cancel(self) -> None:
        for c in self.children:
            c.cancel()


def _outcome(f: Future) -> Any:
    if f.state == DONE:
        return f.value
    if f.state == FAILED:
        return f.error
    return FutureCancelled("cancelled")


# ---- commands ---------------------------------------------------------------

@dataclass
class Command:
    kind: str  # activity|timer|child|marker|cancel_activity|cancel_timer|cancel_child|complete|fail|cancel
    key: str
    data: dict[str, Any]
    fp: str = ""

    def event_type(self) -> str:
        return {
            "activity": ev.ACTIVITY_SCHEDULED, "timer": ev.TIMER_STARTED, "child": ev.CHILD_STARTED,
            "marker": ev.MARKER_RECORDED, "cancel_activity": ev.ACTIVITY_CANCEL_REQUESTED,
            "cancel_timer": ev.TIMER_CANCEL_REQUESTED, "cancel_child": ev.CHILD_CANCEL_REQUESTED,
            "complete": ev.EXECUTION_COMPLETED, "fail": ev.EXECUTION_FAILED, "cancel": ev.EXECUTION_CANCELLED,
        }[self.kind]

    def to_event_data(self) -> dict[str, Any]:
        d = dict(self.data)
        d["key"] = self.key
        d["fp"] = self.fp
        return d


@dataclass
class Decision:
    commands: list[Command] = field(default_factory=list)
    closed: bool = False  # the workflow reached a terminal state (or was already closed)
    now: float = 0.0


TERMINAL_KEY = "$terminal"


def terminal_fp(kind: str, payload: Any) -> str:
    return fingerprint({"t": kind, "p": payload})


# ---- context ----------------------------------------------------------------

class WorkflowContext:
    """Handle passed to workflow code. Everything on it is deterministic."""

    def __init__(self, run: "_Run"):
        self._run = run
        self._signal_waiters: list[SignalFuture] = []
        self._signal_buffer: list[tuple[str, Any]] = []
        self._rng: random.Random | None = None

    # -- read-only facts
    @property
    def execution_id(self) -> str:
        return self._run.execution_id

    @property
    def cancel_requested(self) -> bool:
        return self._run.cancel_requested

    @property
    def replaying(self) -> bool:
        return not self._run.at_tip

    def now(self) -> float:
        """Timestamp of the latest history event applied: identical on replay."""
        return self._run.now

    def random(self) -> float:
        if self._rng is None:
            self._rng = random.Random(self._run.execution_id)
        return self._rng.random()

    def uuid(self) -> str:
        if self._rng is None:
            self._rng = random.Random(self._run.execution_id)
        return str(uuid.UUID(int=self._rng.getrandbits(128), version=4))

    # -- commands
    def activity(self, name: str, input: Any = None, *, key: str | None = None,
                 options: ActivityOptions | None = None, retry: RetryPolicy | dict[str, Any] | None = None,
                 **opts: Any) -> CommandFuture:
        if options is None:
            o = dict(opts)
            if retry is not None:
                o["retry"] = retry.to_dict() if isinstance(retry, RetryPolicy) else retry
            timeouts = {k: o.pop(k) for k in ("start_to_close", "schedule_to_close", "heartbeat") if k in o}
            if timeouts:
                o["timeouts"] = timeouts
            options = ActivityOptions.from_dict(o)
        check_json(input, what="activity input")
        data = {"activity": name, "input": input, "options": options.to_dict()}
        fp = fingerprint({"k": "activity", "n": name, "i": input})
        return self._run.command("activity", key, data, fp)

    def sleep(self, seconds: float, *, key: str | None = None) -> CommandFuture:
        if isinstance(seconds, bool) or not isinstance(seconds, (int, float)) or not 0 <= seconds <= 31_536_000:
            raise WorkflowError("sleep needs a number of seconds in 0..31536000")
        return self._run.command("timer", key, {"seconds": float(seconds)}, fingerprint({"k": "timer", "s": float(seconds)}))

    timer = sleep

    def child(self, workflow: str, input: Any = None, *, version: int | None = None, key: str | None = None,
              task_queue: str = "default", priority: int = 0) -> CommandFuture:
        check_json(input, what="child input")
        data = {"workflow": workflow, "version": version, "input": input,
                "options": {"task_queue": task_queue, "priority": priority}}
        return self._run.command("child", key, data, fingerprint({"k": "child", "w": workflow, "v": version, "i": input}))

    def wait_signal(self, name: str) -> SignalFuture:
        f = SignalFuture(self, name)
        for i, (n, payload) in enumerate(self._signal_buffer):
            if n == name:
                del self._signal_buffer[i]
                f._resolve(DONE, payload, seq=self._run.last_seq)
                return f
        self._signal_waiters.append(f)
        return f

    def all(self, futures: list[Future], return_exceptions: bool = False) -> Composite:
        return Composite("all", list(futures), return_exceptions)

    def any(self, futures: list[Future]) -> Composite:
        if not futures:
            raise WorkflowError("any() needs at least one future")
        return Composite("any", list(futures))

    def marker(self, name: str, value: Any = None, *, key: str | None = None) -> Any:
        """Record a deterministic value in history (also usable for audit trails)."""
        run = self._run
        k = key or run.next_key()
        rec = run.recorded.get(k)
        if rec is not None:
            if rec.get("fp") != fingerprint({"k": "marker", "n": name}):
                raise NondeterminismError(f"marker {k!r} was recorded with a different name")
            run.issued_keys.add(k)
            run.batch_issued[k] = rec["fp"]
            return rec.get("value")
        check_json(value, what="marker value")
        run.command("marker", k, {"name": name, "value": value}, fingerprint({"k": "marker", "n": name}))
        return value

    def side_effect(self, name: str, fn: Callable[[], Any]) -> Any:
        """Run `fn` once, record its (JSON) result, and return the recorded value on replay."""
        run = self._run
        k = run.next_key()
        rec = run.recorded.get(k)
        if rec is not None:
            return self.marker(name, None, key=k)
        return self.marker(name, fn(), key=k)

    def patched(self, change_id: str) -> bool:
        """Version-safe code branching. True for executions that reach this call
        for the first time on current code, False for histories recorded before
        the change existed."""
        run = self._run
        k = f"patch:{change_id}"
        if change_id in run.patch_state:
            return run.patch_state[change_id]
        if k in run.recorded:
            run.patch_state[change_id] = True
            run.issued_keys.add(k)
            run.batch_issued[k] = run.recorded[k]["fp"]
            return True
        if run.at_tip:
            run.patch_state[change_id] = True
            run.command("marker", k, {"name": k, "value": True}, fingerprint({"k": "marker", "n": k}))
            return True
        run.patch_state[change_id] = False
        return False

    def _issue(self, kind: str, key: str, data: dict[str, Any]) -> None:
        self._run.command(kind, key, data, fingerprint({"k": kind, "t": data.get("target")}))


# ---- the run ----------------------------------------------------------------

class _Run:
    def __init__(self, fn: Callable[..., Any], execution_id: str):
        self.fn = fn
        self.execution_id = execution_id
        self.ctx = WorkflowContext(self)
        self.gen: Generator[Any, Any, Any] | None = None
        self.waiting: Future | None = None
        self.futures: dict[str, CommandFuture] = {}
        self.issued_keys: set[str] = set()
        self.batch_issued: dict[str, str] = {}
        self.new_commands: list[Command] = []
        self.recorded: dict[str, dict[str, Any]] = {}
        self.patch_state: dict[str, bool] = {}
        self.cancel_requested = False
        self.pending_throw: BaseException | None = None
        self.closed = False
        self.at_tip = False
        self.now = 0.0
        self.last_seq = -1
        self.seq_counter = 0
        self.input: Any = None
        self.needs_first = False

    def next_key(self) -> str:
        self.seq_counter += 1
        return f"c{self.seq_counter}"

    def command(self, kind: str, key: str | None, data: dict[str, Any], fp: str) -> CommandFuture:
        k = key if key is not None else self.next_key()
        if k in self.issued_keys:
            raise NondeterminismError(f"command key {k!r} issued twice")
        self.issued_keys.add(k)
        self.batch_issued[k] = fp
        fut = CommandFuture(self.ctx, kind, k)
        if kind in ("activity", "timer", "child"):
            self.futures[k] = fut
        cmd = Command(kind, k, data, fp)
        self.new_commands.append(cmd)
        if kind == "marker":
            fut._resolve(DONE, data.get("value"))
        return fut

    # -- applying history events
    def apply(self, e: ev.Event) -> None:
        self.now, self.last_seq = e.ts, e.seq
        t, d = e.type, e.data
        if t == ev.EXECUTION_STARTED:
            self.input = d.get("input")
            self.gen = None
            self._start()
        elif t == ev.SIGNAL_RECEIVED:
            for w in self.ctx._signal_waiters:
                if w.name == d["name"]:
                    self.ctx._signal_waiters.remove(w)
                    w._resolve(DONE, d.get("payload"), seq=e.seq)
                    break
            else:
                self.ctx._signal_buffer.append((d["name"], d.get("payload")))
        elif t == ev.CANCEL_REQUESTED:
            if not self.cancel_requested:
                self.cancel_requested = True
                self.pending_throw = WorkflowCancelled(d.get("reason") or "cancelled")
        elif t in ev.RESOLUTION_EVENTS:
            self._resolve_command(e)

    def _resolve_command(self, e: ev.Event) -> None:
        key = e.data.get("key")
        fut = self.futures.get(key)
        if fut is None:
            raise NondeterminismError(f"history resolves command {key!r} which the workflow never issued")
        if fut.state != PENDING:
            raise NondeterminismError(f"command {key!r} resolved twice")
        t, d = e.type, e.data
        if t in (ev.ACTIVITY_COMPLETED, ev.CHILD_COMPLETED):
            fut._resolve(DONE, d.get("result"), seq=e.seq)
        elif t == ev.TIMER_FIRED:
            fut._resolve(DONE, None, seq=e.seq)
        elif t == ev.ACTIVITY_FAILED:
            fut._resolve(FAILED, error=ActivityFailure(d.get("error") or {}, key), seq=e.seq)
        elif t == ev.ACTIVITY_TIMED_OUT:
            err = {"type": "TimeoutError", "message": f"activity timed out ({d.get('kind', 'timeout')})",
                   "kind": d.get("kind")}
            fut._resolve(FAILED, error=ActivityFailure(err, key), seq=e.seq)
        elif t == ev.CHILD_FAILED:
            fut._resolve(FAILED, error=ChildWorkflowFailure(d.get("error") or {}, key), seq=e.seq)
        else:  # ActivityCancelled, TimerCancelled, ChildWorkflowCancelled
            fut._resolve(CANCELLED, seq=e.seq)

    # -- driving the generator
    def _start(self) -> None:
        try:
            out = self.fn(self.ctx, self.input)
        except BaseException as exc:  # noqa: BLE001 - classified in _finish_exc
            self._finish_exc(exc)
            return
        if isinstance(out, Generator):
            self.gen = out
            self.waiting = None
            self.needs_first = True
        else:
            self._finish_ok(out)

    def advance(self) -> None:
        if self.closed or self.gen is None:
            return
        first, self.needs_first = self.needs_first, False
        while not self.closed:
            try:
                if self.pending_throw is not None:
                    exc, self.pending_throw = self.pending_throw, None
                    nxt = self.gen.throw(exc)
                elif first:
                    first = False
                    nxt = next(self.gen)
                else:
                    w = self.waiting
                    if w is None or not w.ready():
                        return
                    if w.state == DONE:
                        nxt = self.gen.send(w.value)
                    elif w.state == FAILED:
                        nxt = self.gen.throw(w.error)  # type: ignore[arg-type]
                    else:
                        nxt = self.gen.throw(FutureCancelled("cancelled"))
            except StopIteration as si:
                self._finish_ok(si.value)
                return
            except BaseException as exc:  # noqa: BLE001
                self._finish_exc(exc)
                return
            if not isinstance(nxt, Future):
                self._finish_exc(WorkflowError(f"workflow code yielded {type(nxt).__name__}; only futures may be yielded"), bug=True)
                return
            self.waiting = nxt

    def _finish_ok(self, result: Any) -> None:
        try:
            check_json(result, what="workflow result")
        except Exception as e:  # noqa: BLE001
            self._finish_exc(WorkflowFailure(f"workflow result is not valid JSON: {e}", "InvalidResult"))
            return
        self._terminal("complete", result)

    def _finish_exc(self, exc: BaseException, bug: bool = False) -> None:
        if isinstance(exc, NondeterminismError):
            raise exc
        if isinstance(exc, WorkflowCancelled):
            self._terminal("cancel", {"reason": str(exc)})
        elif isinstance(exc, WorkflowFailure):
            self._terminal("fail", exc.to_error())
        elif isinstance(exc, ActivityFailure):
            err = dict(exc.error)
            err.setdefault("type", "ActivityFailure")
            err["source"] = "child" if isinstance(exc, ChildWorkflowFailure) else "activity"
            err["key"] = exc.key
            self._terminal("fail", err)
        elif isinstance(exc, FutureCancelled):
            self._terminal("fail", {"type": "FutureCancelled", "message": "a cancelled future was awaited"})
        else:
            # Unhandled exception in workflow code is a code defect, not a workflow outcome.
            raise WorkflowCodeError(f"{type(exc).__name__}: {exc}") from exc

    def _terminal(self, kind: str, payload: Any) -> None:
        self.closed = True
        data = {"result": payload} if kind == "complete" else {"error": payload} if kind == "fail" else dict(payload)
        cmd = Command(kind, TERMINAL_KEY, data, terminal_fp(kind, payload))
        self.new_commands.append(cmd)
        self.issued_keys.add(TERMINAL_KEY)
        self.batch_issued[TERMINAL_KEY] = cmd.fp


class WorkflowCodeError(Exception):
    """Workflow code raised an unexpected exception (a defect, not an outcome)."""


# ---- replay entry point ------------------------------------------------------

def _split_batches(events: list[ev.Event]) -> tuple[list[list[ev.Event]], list[ev.Event]]:
    done: list[list[ev.Event]] = []
    cur: list[ev.Event] = []
    for e in events:
        if e.type == ev.DECISION_COMPLETED:
            done.append(cur)
            cur = []
        else:
            cur.append(e)
    return done, cur


def _recorded_commands(batch: list[ev.Event]) -> dict[str, dict[str, Any]]:
    rec: dict[str, dict[str, Any]] = {}
    for e in batch:
        if e.type in ev.TERMINAL_COMMAND_EVENTS:
            rec[TERMINAL_KEY] = {"fp": e.data.get("fp"), "type": e.type}
        elif e.type in ev.COMMAND_EVENTS:
            rec[e.data["key"]] = e.data
    return rec


def replay(fn: Callable[..., Any], execution_id: str, events: list[ev.Event]) -> Decision:
    """Replay `events` through workflow code `fn`; return the new commands."""
    run = _Run(fn, execution_id)
    try:
        historical, tip = _split_batches(events)
        for batch in historical:
            _run_batch(run, batch, at_tip=False)
            if run.closed:
                break
        if run.closed:
            return Decision([], True, run.now)
        if any(e.type in ev.FORCED_TERMINAL_EVENTS for e in tip):
            return Decision([], True, run.now)
        if not tip:
            return Decision([], False, run.now)
        _run_batch(run, tip, at_tip=True)
    except (KeyError, TypeError, AttributeError, ValueError, IndexError) as exc:
        # Events the engine wrote always have the expected shape, so this means the stored history was damaged or
        # written by something else. Report it like any other divergence (the execution is quarantined, not retried forever).
        raise NondeterminismError(f"history is malformed: {type(exc).__name__}: {exc}") from None
    return Decision(run.new_commands, run.closed, run.now)


def _run_batch(run: _Run, batch: list[ev.Event], at_tip: bool) -> None:
    run.at_tip = at_tip
    run.recorded = {} if at_tip else _recorded_commands(batch)
    run.batch_issued = {}
    run.new_commands = []
    for e in batch:
        if e.type in ev.COMMAND_EVENTS or e.type in (ev.DECISION_FAILED, ev.EXECUTION_PAUSED, ev.EXECUTION_RESUMED,
                                                      ev.EXECUTION_MIGRATED):
            if e.type in ev.COMMAND_EVENTS:
                run.last_seq = e.seq
            continue
        if run.closed:
            continue
        run.apply(e)
    run.advance()
    if not at_tip:
        issued = run.batch_issued
        rec = {k: v.get("fp") for k, v in run.recorded.items()}
        if issued != rec:
            missing = sorted(set(rec) - set(issued))
            extra = sorted(set(issued) - set(rec))
            changed = sorted(k for k in set(rec) & set(issued) if rec[k] != issued[k])
            raise NondeterminismError(
                "workflow code diverged from recorded history: "
                f"commands not reissued={missing} unexpected commands={extra} changed={changed}",
                details={"missing": missing, "unexpected": extra, "changed": changed})
