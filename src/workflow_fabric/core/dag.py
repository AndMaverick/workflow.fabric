"""Interpreter that executes a declarative `Definition` as workflow code.

The interpreter is an ordinary replayable workflow generator, so declarative
workflows get the same durability, determinism checking and cancellation
behaviour as hand-written ones. Command keys are derived from step ids
(``s:<id>``, ``s:<id>#<n>`` for fan-out items, ``c:<id>`` for compensations) so
adding unrelated steps to a definition does not renumber existing commands.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Callable, Generator

from ..errors import ExpressionError
from . import schema as schema_mod
from .definition import MAX_FANOUT, Definition, Step
from .runner import (ActivityFailure, Future, FutureCancelled, WorkflowCancelled, WorkflowContext,
                     WorkflowFailure)

PENDING, RUNNING, DONE, SKIPPED, FAILED, CANCELLED = "pending", "running", "done", "skipped", "failed", "cancelled"
CONTINUED = "continued"  # failed, but on_failure=continue lets dependents run
TERMINAL_OK = {DONE, SKIPPED, CONTINUED}


@dataclass
class CompRecord:
    seq: int
    step: str
    index: int | None
    activity: str
    options: dict[str, Any]
    input_tpl_field: str
    result: Any
    item: Any = None


class StepFailed(Exception):
    def __init__(self, error: dict[str, Any]):
        super().__init__(error.get("message", ""))
        self.error = error


class _StepRun:
    """Base class: one executing step."""

    def __init__(self, it: "_Interp", step: Step):
        self.it, self.step = it, step
        self.status = RUNNING
        self.output: Any = None
        self.error: dict[str, Any] | None = None
        self.stopping = False

    def waitables(self) -> list[Future]:
        return []

    def poll(self) -> None:
        raise NotImplementedError

    def cancel(self) -> None:
        self.stopping = True
        for f in self.waitables():
            f.cancel()

    def finish_ok(self, output: Any) -> None:
        self.status, self.output = DONE, output

    def finish_failed(self, err: dict[str, Any]) -> None:
        self.status, self.error = FAILED, err


def _err_of(exc: BaseException, step_id: str) -> dict[str, Any]:
    if isinstance(exc, ActivityFailure):
        e = dict(exc.error)
        e.setdefault("type", "ActivityFailure")
        e.setdefault("message", str(exc))
    elif isinstance(exc, ExpressionError):
        e = {"type": "ExpressionError", "message": exc.message}
    else:
        e = {"type": type(exc).__name__, "message": str(exc)}
    e["step"] = step_id
    return e


class _CmdStep(_StepRun):
    """activity or child step."""

    def __init__(self, it: "_Interp", step: Step):
        super().__init__(it, step)
        scope = it.scope()
        payload = it.defn.template(step.id, "input").render(scope)
        self.fut = it.issue(step, f"s:{step.id}", payload)

    def waitables(self) -> list[Future]:
        return [] if self.fut.ready() else [self.fut]

    def poll(self) -> None:
        if not self.fut.ready():
            return
        if self.fut.done():
            self.finish_ok(self.fut.value)
            self.it.record_comp(self.step, None, self.fut, self.output, None)
        elif self.fut.failed():
            self.finish_failed(_err_of(self.fut.error, self.step.id))  # type: ignore[arg-type]
        else:
            self.status = CANCELLED


class _TimerStep(_StepRun):
    def __init__(self, it: "_Interp", step: Step):
        super().__init__(it, step)
        d = it.defn.template(step.id, "duration").render(it.scope())
        if isinstance(d, bool) or not isinstance(d, (int, float)) or not 0 <= d <= 31_536_000:
            raise StepFailed({"type": "ExpressionError", "message": f"timer duration invalid: {d!r}", "step": step.id})
        self.fut = it.ctx.sleep(d, key=f"s:{step.id}")

    def waitables(self) -> list[Future]:
        return [] if self.fut.ready() else [self.fut]

    def poll(self) -> None:
        if self.fut.ready():
            if self.fut.done():
                self.finish_ok(None)
            else:
                self.status = CANCELLED


class _SignalStep(_StepRun):
    def __init__(self, it: "_Interp", step: Step):
        super().__init__(it, step)
        self.sig = it.ctx.wait_signal(step.signal or "")
        self.timer = it.ctx.sleep(step.timeout, key=f"s:{step.id}:t") if step.timeout is not None else None

    def waitables(self) -> list[Future]:
        return [f for f in (self.sig, self.timer) if f is not None and not f.ready()]

    def poll(self) -> None:
        if self.sig.done():
            self.finish_ok(self.sig.value)
            if self.timer is not None:
                self.timer.cancel()
        elif self.timer is not None and self.timer.done():
            self.sig.cancel()
            if self.step.on_timeout == "continue":
                self.finish_ok(None)
            else:
                self.finish_failed({"type": "SignalTimeout", "message": f"signal {self.step.signal!r} not received in time",
                                    "step": self.step.id})
        elif self.sig.cancelled() or (self.timer is not None and self.timer.cancelled() and not self.sig.ready()):
            self.status = CANCELLED


class _ApprovalStep(_StepRun):
    def __init__(self, it: "_Interp", step: Step):
        super().__init__(it, step)
        it.ctx.marker("approval.requested", {"step": step.id, "approvers": list(step.approvers)}, key=f"s:{step.id}:req")
        self.sig = it.ctx.wait_signal(f"approval.{step.id}")
        self.timer = it.ctx.sleep(step.timeout, key=f"s:{step.id}:t") if step.timeout is not None else None

    def waitables(self) -> list[Future]:
        return [f for f in (self.sig, self.timer) if f is not None and not f.ready()]

    def _decide(self, decision: str, extra: dict[str, Any]) -> None:
        out = {"decision": decision, **extra}
        self.it.ctx.marker("approval.resolved", {"step": self.step.id, "decision": decision}, key=f"s:{self.step.id}:res")
        if decision == "rejected" and self.step.reject_policy == "fail":
            self.finish_failed({"type": "ApprovalRejected", "message": f"approval {self.step.id!r} was rejected",
                                "step": self.step.id, "details": out})
        else:
            self.finish_ok(out)

    def poll(self) -> None:
        if self.sig.done():
            p = self.sig.value if isinstance(self.sig.value, dict) else {}
            ok = p.get("decision") == "approved"
            self._decide("approved" if ok else "rejected", {k: p[k] for k in ("by", "comment") if k in p})
            if self.timer is not None:
                self.timer.cancel()
        elif self.timer is not None and self.timer.done():
            self.sig.cancel()
            on = self.step.on_timeout
            if on == "fail":
                self.finish_failed({"type": "ApprovalTimeout", "message": f"approval {self.step.id!r} timed out",
                                    "step": self.step.id})
            else:
                self._decide("approved" if on == "approve" else "rejected", {"timed_out": True})
        elif self.sig.cancelled():
            self.status = CANCELLED


class _FanoutStep(_StepRun):
    def __init__(self, it: "_Interp", step: Step):
        super().__init__(it, step)
        items = it.defn.template(step.id, "items").render(it.scope())
        if not isinstance(items, list):
            raise StepFailed({"type": "ExpressionError", "message": "fanout items must evaluate to a list", "step": step.id})
        if len(items) > MAX_FANOUT:
            raise StepFailed({"type": "FanoutTooLarge", "message": f"{len(items)} items exceeds {MAX_FANOUT}", "step": step.id})
        self.items = items
        self.results: list[Any] = [None] * len(items)
        self.errors: list[dict[str, Any]] = []
        self.next = 0
        self.active: dict[int, Future] = {}
        self.failed_item: dict[str, Any] | None = None
        self.fill()
        self.check_done()

    def fill(self) -> None:
        body = self.step.body or {}
        while not self.stopping and self.next < len(self.items) and len(self.active) < self.step.max_concurrency:
            i = self.next
            self.next += 1
            scope = self.it.scope()
            scope.update({"item": self.items[i], "index": i})
            try:
                payload = self.it.defn.template(self.step.id, "body_input").render(scope)
            except ExpressionError as exc:
                err = _err_of(exc, self.step.id)
                err["index"] = i
                self.failed_item, self.stopping = err, True
                for f in self.active.values():
                    f.cancel()
                return
            self.active[i] = self.it.issue_body(self.step, body, f"s:{self.step.id}#{i}", payload)

    def waitables(self) -> list[Future]:
        return [f for f in self.active.values() if not f.ready()]

    def poll(self) -> None:
        for i in sorted(self.active):
            f = self.active[i]
            if not f.ready():
                continue
            del self.active[i]
            if f.done():
                self.results[i] = f.value
                self.it.record_comp(self.step, i, f, f.value, self.items[i])
            elif f.failed():
                err = _err_of(f.error, self.step.id)  # type: ignore[arg-type]
                err["index"] = i
                self.errors.append(err)
                if self.step.on_item_failure == "fail" and self.failed_item is None:
                    self.failed_item = err
                    self.stopping = True
                    self.cancel()
        self.fill()
        self.check_done()

    def check_done(self) -> None:
        if self.active or self.status != RUNNING:
            return
        if self.failed_item is not None:
            self.finish_failed(self.failed_item)
        elif self.stopping:
            self.status = CANCELLED
        elif self.next >= len(self.items):
            self.finish_ok(self.results)

    def cancel(self) -> None:
        self.stopping = True
        for f in list(self.active.values()):
            f.cancel()
        self.check_done()


_STEP_CLASSES: dict[str, type[_StepRun]] = {
    "activity": _CmdStep, "child": _CmdStep, "timer": _TimerStep, "signal": _SignalStep,
    "approval": _ApprovalStep, "fanout": _FanoutStep,
}


class _Interp:
    def __init__(self, defn: Definition, ctx: WorkflowContext, input: Any):
        self.defn, self.ctx, self.input = defn, ctx, input
        self.steps_view: dict[str, dict[str, Any]] = {
            sid: {"status": PENDING, "output": None, "error": None} for sid in defn.topo}
        self.runs: dict[str, _StepRun] = {}
        self.comps: list[CompRecord] = []

    def scope(self) -> dict[str, Any]:
        return {"input": self.input, "steps": self.steps_view}

    def issue(self, step: Step, key: str, payload: Any) -> Future:
        if step.type == "child":
            o = self.defn.options_for(step.options)
            return self.ctx.child(step.workflow or "", payload, version=step.version, key=key,
                                  task_queue=o.task_queue, priority=o.priority)
        return self.ctx.activity(step.activity or "", payload, key=key, options=self.defn.options_for(step.options))

    def issue_body(self, step: Step, body: dict[str, Any], key: str, payload: Any) -> Future:
        o = self.defn.options_for(body.get("options"))
        if body.get("type") == "child":
            return self.ctx.child(body["workflow"], payload, version=body.get("version"), key=key,
                                  task_queue=o.task_queue, priority=o.priority)
        return self.ctx.activity(body["activity"], payload, key=key, options=o)

    def record_comp(self, step: Step, index: int | None, fut: Future, result: Any, item: Any) -> None:
        if step.type == "fanout":
            c = (step.body or {}).get("compensate")
            field_name = "body_compensate"
        else:
            c = {"activity": step.compensate.activity, "options": step.compensate.options} if step.compensate else None
            field_name = "compensate"
        if c:
            self.comps.append(CompRecord(fut.resolved_seq, step.id, index, c["activity"], c.get("options", {}),
                                         field_name, result, item))

    def sync_view(self, sid: str, status: str, output: Any = None, error: Any = None) -> None:
        v = self.steps_view[sid]
        v["status"], v["output"], v["error"] = status, output, error


def make_workflow(defn: Definition) -> Callable[[WorkflowContext, Any], Generator[Any, Any, Any]]:
    """Compile a definition into replayable workflow code."""

    def workflow(ctx: WorkflowContext, input: Any) -> Generator[Any, Any, Any]:
        problems = schema_mod.validate(defn.input_schema, input)
        if problems:
            raise WorkflowFailure("input does not match schema: " + "; ".join(problems[:3]), "InvalidInput",
                                  {"problems": problems})
        it = _Interp(defn, ctx, input)
        failure: dict[str, Any] | None = None
        cancelling = False
        status: dict[str, str] = {sid: PENDING for sid in defn.topo}

        def start_ready() -> bool:
            nonlocal failure
            started = False
            for sid in defn.topo:
                if failure or cancelling:
                    break
                if status[sid] != PENDING or not all(status[d] in TERMINAL_OK for d in defn.deps[sid]):
                    continue
                step = defn.step(sid)
                started = True
                try:
                    if step.when is not None and not defn.template(sid, "when").exprs[0].evaluate(it.scope()):
                        status[sid] = SKIPPED
                        it.sync_view(sid, SKIPPED)
                        continue
                    if step.type == "compute":
                        out = defn.template(sid, "value").render(it.scope())
                        status[sid] = DONE
                        it.sync_view(sid, DONE, out)
                        continue
                    it.runs[sid] = _STEP_CLASSES[step.type](it, step)
                    status[sid] = RUNNING
                    it.sync_view(sid, RUNNING)
                except (ExpressionError, StepFailed) as exc:
                    err = exc.error if isinstance(exc, StepFailed) else _err_of(exc, sid)
                    step_failed(step, err)
            return started

        def step_failed(step: Step, err: dict[str, Any]) -> None:
            nonlocal failure
            if step.on_failure == "continue":
                status[step.id] = CONTINUED
                it.sync_view(step.id, FAILED, None, err)
            else:
                status[step.id] = FAILED
                it.sync_view(step.id, FAILED, None, err)
                if failure is None:
                    failure = err

        def abort_running() -> None:
            for run in it.runs.values():
                if run.status == RUNNING:
                    run.cancel()

        while True:
            changed = True
            while changed:  # run to a fixed point before suspending
                changed = start_ready()
                if failure or cancelling:
                    abort_running()
                for r in list(it.runs.values()):
                    r.poll()
                    if r.status == RUNNING:
                        continue
                    changed = True
                    sid = r.step.id
                    if r.status == DONE:
                        status[sid] = DONE
                        it.sync_view(sid, DONE, r.output)
                    elif r.status == FAILED:
                        step_failed(r.step, r.error or {})
                    else:
                        status[sid] = CANCELLED
                        it.sync_view(sid, CANCELLED)
                    del it.runs[sid]
            if not it.runs:
                break
            waits = [f for r in it.runs.values() for f in r.waitables()]
            if not waits:
                raise WorkflowFailure("interpreter stalled: running steps with nothing to wait on", "InternalError")
            try:
                yield ctx.any(waits)
            except WorkflowCancelled:
                cancelling = True

        if ctx.cancel_requested:
            cancelling = True
        if failure is None and not cancelling:
            if any(s == PENDING for s in status.values()):
                raise WorkflowFailure("workflow ended with unreachable steps", "InternalError")
            return _render_output(defn, it)

        report: list[dict[str, Any]] = []
        do_comp = (defn.cancel_policy == "compensate") if (cancelling and failure is None) else (defn.failure_policy == "compensate")
        if do_comp and it.comps:
            for rec in sorted(it.comps, key=lambda r: -r.seq):
                label = rec.step if rec.index is None else f"{rec.step}#{rec.index}"
                scope = it.scope()
                scope["result"] = rec.result
                if rec.index is not None:
                    scope.update({"item": rec.item, "index": rec.index})
                try:
                    payload = defn.template(rec.step, rec.input_tpl_field).render(scope)
                    f = ctx.activity(rec.activity, payload, key=f"c:{label}", options=defn.options_for(rec.options))
                except ExpressionError as exc:
                    report.append({"step": label, "status": "failed", "error": {"type": "ExpressionError", "message": exc.message}})
                    continue
                while True:
                    try:
                        yield f
                        report.append({"step": label, "status": "compensated"})
                        break
                    except WorkflowCancelled:
                        cancelling = True  # keep compensating; cancellation does not abandon a saga midway
                    except (ActivityFailure, FutureCancelled) as exc:
                        report.append({"step": label, "status": "failed", "error": _err_of(exc, label)})
                        break
        if failure is None:
            raise WorkflowCancelled("cancelled")
        raise WorkflowFailure(failure.get("message", "step failed"), failure.get("type", "StepFailed"),
                              {"step": failure.get("step"), "error": failure, "compensation": report})

    return workflow


def _render_output(defn: Definition, it: _Interp) -> Any:
    if defn.output is None:
        return {sid: it.steps_view[sid]["output"] for sid in defn.topo if it.steps_view[sid]["status"] == DONE}
    try:
        return defn.template("$output", "output").render(it.scope())
    except ExpressionError as exc:
        raise WorkflowFailure(f"output expression failed: {exc.message}", "ExpressionError") from None
