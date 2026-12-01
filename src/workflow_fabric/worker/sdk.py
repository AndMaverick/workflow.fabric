"""Worker SDK: runs activities with automatic lease heartbeats.

A worker registers with the server, polls for tasks it has capacity and
capability for, runs each in a thread pool, and renews every running task's
lease in the background. Delivery is at-least-once: if a worker dies, the
lease expires and the activity runs again, with the same `idempotency_key`.
Activities that cause external effects must pass that key to the effect.
"""

from __future__ import annotations

import logging
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Callable, Protocol

from ..errors import FabricError, NotFound, StaleLease

log = logging.getLogger("fabric.worker")


class Transport(Protocol):
    def register_worker(self, worker_id: str, queues: list[str], capabilities: list[str], slots: int) -> Any: ...
    def poll(self, worker_id: str, max_tasks: int = 1) -> list[dict[str, Any]]: ...
    def heartbeat(self, worker_id: str, task_id: int, attempt: int, details: Any = None) -> dict[str, Any]: ...
    def complete(self, worker_id: str, task_id: int, attempt: int, result: Any) -> Any: ...
    def fail(self, worker_id: str, task_id: int, attempt: int, error: dict[str, Any], cancelled: bool = False) -> Any: ...
    def release(self, worker_id: str, task_id: int, attempt: int) -> Any: ...
    def deregister_worker(self, worker_id: str) -> Any: ...


class NonRetryableError(Exception):
    """Fail the activity without consuming further attempts."""


class ActivityCancelled(Exception):
    """Raise from an activity that noticed `ctx.cancelled` and stopped."""


class LocalTransport:
    """In-process transport straight onto an Engine (tests, benchmarks, embedded use)."""

    def __init__(self, engine: Any, tenant: str | None):
        self.e, self.tenant = engine, tenant

    def register_worker(self, worker_id, queues, capabilities, slots):
        return self.e.tasks.register_worker(self.tenant, worker_id, queues, capabilities, slots)

    def poll(self, worker_id, max_tasks=1):
        return self.e.tasks.poll(self.tenant, worker_id, max_tasks)

    def heartbeat(self, worker_id, task_id, attempt, details=None):
        return self.e.tasks.heartbeat(self.tenant, worker_id, task_id, attempt, details)

    def complete(self, worker_id, task_id, attempt, result):
        return self.e.tasks.complete(self.tenant, worker_id, task_id, attempt, result)

    def fail(self, worker_id, task_id, attempt, error, cancelled=False):
        return self.e.tasks.fail(self.tenant, worker_id, task_id, attempt, error, cancelled=cancelled)

    def release(self, worker_id, task_id, attempt):
        return self.e.tasks.release(self.tenant, worker_id, task_id, attempt)

    def deregister_worker(self, worker_id):
        return self.e.tasks.deregister_worker(self.tenant, worker_id)


class ActivityContext:
    def __init__(self, worker: "Worker", task: dict[str, Any]):
        self._worker = worker
        self.task = task
        self.cancelled = threading.Event()
        self.lease_lost = threading.Event()
        self.activity: str = task["activity"]
        self.execution_id: str = task["execution_id"]
        self.attempt: int = task["attempt"]
        self.idempotency_key: str = task["idempotency_key"]
        self.previous_heartbeat: Any = task.get("heartbeat_details")
        self.last_beat = time.time()
        if task.get("cancel_requested"):
            self.cancelled.set()

    def heartbeat(self, details: Any = None) -> None:
        """Renew the lease now, optionally recording progress for a later attempt."""
        self._worker._beat(self, details)
        if self.cancelled.is_set():
            raise ActivityCancelled()


class Worker:
    def __init__(self, transport: Transport, worker_id: str, queues: list[str] | None = None,
                 capabilities: list[str] | None = None, slots: int = 4, poll_interval: float = 0.1):
        self.t = transport
        self.worker_id = worker_id
        self.queues = queues or ["default"]
        self.capabilities = capabilities or []
        self.slots = slots
        self.poll_interval = poll_interval
        self.handlers: dict[str, Callable[..., Any]] = {}
        self._running: dict[int, ActivityContext] = {}
        self._lock = threading.Lock()
        self._stop = threading.Event()
        self._wake = threading.Event()  # set when a slot frees or the worker stops, so the poll loop does not sleep through it
        self._threads: list[threading.Thread] = []
        self._pool: ThreadPoolExecutor | None = None
        self.completed = 0
        self.failed = 0

    # -- registration of activity code
    def activity(self, name: str | None = None) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
        def deco(fn: Callable[..., Any]) -> Callable[..., Any]:
            self.handlers[name or fn.__name__] = fn
            return fn
        return deco

    def register(self, name: str, fn: Callable[..., Any]) -> None:
        self.handlers[name] = fn

    # -- lifecycle
    def start(self) -> "Worker":
        self.t.register_worker(self.worker_id, self.queues, self.capabilities, self.slots)
        self._stop.clear()
        self._pool = ThreadPoolExecutor(max_workers=self.slots, thread_name_prefix=f"act-{self.worker_id}")
        for target, name in ((self._poll_loop, "poll"), (self._heartbeat_loop, "hb")):
            th = threading.Thread(target=target, name=f"{self.worker_id}-{name}", daemon=True)
            th.start()
            self._threads.append(th)
        return self

    def stop(self, graceful: bool = True, timeout: float = 30.0) -> None:
        """Stop polling; with `graceful`, wait for running activities, then deregister."""
        self._stop.set()
        self._wake.set()
        for th in self._threads:
            th.join(timeout=5)
        if self._pool is not None:
            self._pool.shutdown(wait=graceful, cancel_futures=True)
        if graceful:
            deadline = time.time() + timeout
            while self._running and time.time() < deadline:
                time.sleep(0.02)
            try:
                self.t.deregister_worker(self.worker_id)
            except FabricError:
                pass
        self._threads.clear()

    def __enter__(self) -> "Worker":
        return self.start()

    def __exit__(self, *exc: Any) -> None:
        self.stop()

    # -- loops
    def _free(self) -> int:
        with self._lock:
            return self.slots - len(self._running)

    def _poll_loop(self) -> None:
        backoff = self.poll_interval
        while not self._stop.is_set():
            got = 0
            try:
                free = self._free()
                if free > 0:
                    for task in self.t.poll(self.worker_id, free):
                        got += 1
                        ctx = ActivityContext(self, task)
                        with self._lock:
                            self._running[task["task_id"]] = ctx
                        assert self._pool is not None
                        self._pool.submit(self._execute, ctx)
                backoff = self.poll_interval
            except NotFound:
                try:  # the server forgot us (restart with a fresh database, or we were marked lost)
                    self.t.register_worker(self.worker_id, self.queues, self.capabilities, self.slots)
                except Exception:  # noqa: BLE001
                    pass
            except Exception as exc:  # noqa: BLE001 - network blips must not kill the loop
                log.warning("poll failed: %s", exc)
                backoff = min(backoff * 2, 5.0)
            if got == 0:
                self._wake.wait(backoff)
                self._wake.clear()

    def _heartbeat_loop(self) -> None:
        while not self._stop.is_set():
            with self._lock:
                ctxs = list(self._running.values())
            now = time.time()
            for ctx in ctxs:
                period = max(0.05, ctx.task["heartbeat_timeout"] / 3.0)
                if now - ctx.last_beat >= period:
                    try:
                        self._beat(ctx, None)
                    except Exception as exc:  # noqa: BLE001
                        log.warning("heartbeat failed: %s", exc)
            self._stop.wait(0.05)

    def _beat(self, ctx: ActivityContext, details: Any) -> None:
        ctx.last_beat = time.time()
        try:
            r = self.t.heartbeat(self.worker_id, ctx.task["task_id"], ctx.attempt, details)
        except StaleLease:
            ctx.lease_lost.set()
            ctx.cancelled.set()
            return
        if r.get("cancel_requested"):
            ctx.cancelled.set()

    # -- execution
    def _execute(self, ctx: ActivityContext) -> None:
        task = ctx.task
        tid, attempt = task["task_id"], ctx.attempt
        try:
            fn = self.handlers.get(task["activity"])
            if fn is None:
                self._report_fail(tid, attempt, {"type": "UnknownActivity", "message": f"no handler for {task['activity']!r}"})
                return
            try:
                result = fn(ctx, task["input"])
            except ActivityCancelled:
                self._report(lambda: self.t.fail(self.worker_id, tid, attempt, {"type": "Cancelled", "message": ""}, True))
                return
            except NonRetryableError as exc:
                self._report_fail(tid, attempt, {"type": type(exc).__name__, "message": str(exc), "non_retryable": True})
                return
            except Exception as exc:  # noqa: BLE001
                self._report_fail(tid, attempt, {"type": getattr(exc, "code", None) or type(exc).__name__, "message": str(exc),
                                                 "non_retryable": bool(getattr(exc, "non_retryable", False))})
                return
            if ctx.lease_lost.is_set():
                return  # another worker owns this attempt now; our result would be rejected anyway
            self._report(lambda: self.t.complete(self.worker_id, tid, attempt, result))
            self.completed += 1
        finally:
            with self._lock:
                self._running.pop(tid, None)
            self._wake.set()

    def _report_fail(self, tid: int, attempt: int, err: dict[str, Any]) -> None:
        self.failed += 1
        self._report(lambda: self.t.fail(self.worker_id, tid, attempt, err))

    def _report(self, call: Callable[[], Any]) -> None:
        """Deliver a result, retrying transient transport errors; drop it if the lease is gone."""
        delay = 0.05
        for _ in range(8):
            try:
                call()
                return
            except StaleLease:
                log.info("result dropped: lease no longer held")
                return
            except NotFound:
                return
            except FabricError as exc:
                if exc.status < 500:
                    log.warning("result rejected: %s", exc)
                    return
            except Exception as exc:  # noqa: BLE001
                log.warning("result delivery failed (%s); retrying", exc)
            time.sleep(delay)
            delay = min(delay * 2, 2.0)
