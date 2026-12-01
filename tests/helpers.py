"""Shared test helpers (importable as tests.helpers)."""
from __future__ import annotations

from typing import Any, Callable

from workflow_fabric.clock import ManualClock
from workflow_fabric.core.definition import Definition
from workflow_fabric.engine.service import Engine, EngineConfig
from workflow_fabric.store.db import Database


def make_engine(clock: ManualClock | None = None, tenants: tuple[str, ...] = ("acme",), **cfg: Any) -> Engine:
    e = Engine(Database(":memory:"), clock or ManualClock(1_000_000.0), config=EngineConfig(**cfg))
    for t in tenants:
        e.create_tenant(t)
    return e


def activity_def(name: str = "wf", version: int = 1, steps: list[dict[str, Any]] | None = None, **kw: Any) -> dict[str, Any]:
    return {"name": name, "version": version, "steps": steps or [{"id": "a", "type": "activity", "activity": "do.a"}], **kw}


def drain(e: Engine, tenant: str | None, handler: Callable[[dict[str, Any]], Any], *, worker_id: str = "w1",
          queues: tuple[str, ...] = ("default",), caps: tuple[str, ...] = (), slots: int = 100, max_rounds: int = 10_000,
          tick: bool = True) -> int:
    """Poll and process tasks until none are available. Handler exceptions fail the attempt."""
    e.tasks.register_worker(tenant, worker_id, list(queues), list(caps), slots)
    n = 0
    for _ in range(max_rounds):
        if tick:
            e.tick()
        tasks = e.tasks.poll(tenant, worker_id, 1)
        if not tasks:
            return n
        t = tasks[0]
        n += 1
        try:
            out = handler(t)
        except Exception as exc:  # noqa: BLE001
            e.tasks.fail(tenant, worker_id, t["task_id"], t["attempt"],
                         {"type": type(exc).__name__, "message": str(exc), "non_retryable": getattr(exc, "non_retryable", False)})
        else:
            e.tasks.complete(tenant, worker_id, t["task_id"], t["attempt"], out)
    raise AssertionError("drain did not converge")


class NonRetryable(Exception):
    non_retryable = True


def put_and_start(e: Engine, raw: dict[str, Any], input: Any = None, tenant: str = "acme", **kw: Any) -> str:
    e.put_definition(tenant, raw)
    return e.start_execution(tenant, raw["name"], input, **kw)["id"]


def types(e: Engine, eid: str, tenant: str = "acme") -> list[str]:
    return [x["type"] for x in e.history(tenant, eid, limit=5000)["events"]]


def status(e: Engine, eid: str, tenant: str = "acme") -> str:
    return e.describe(tenant, eid)["status"]


__all__ = ["make_engine", "activity_def", "drain", "NonRetryable", "put_and_start", "types", "status", "Definition"]
