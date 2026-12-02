"""The engine: executions, decisions, commands, lifecycle controls and timers.

Every public method is one atomic transaction. A decision (replay, persisting
its commands, the `DecisionCompleted` marker) happens inside the same
transaction as the event that triggered it, so a crash can never leave a
half-applied decision: after restart the history either contains the whole
decision or none of it.
"""

from __future__ import annotations

import json
import logging
import re
import time as _time
from contextlib import contextmanager
from dataclasses import dataclass, field
from typing import Any, Callable, Iterator

from ..clock import Clock, SystemClock
from ..core import events as ev
from ..core.compat import can_replay, diff
from ..core.definition import Definition
from ..core.runner import Command, WorkflowCodeError, replay
from ..errors import (Conflict, FabricError, Forbidden, HistoryCorrupt, InvalidState, NondeterminismError, NotFound,
                      QuotaExceeded, ValidationFailed, WorkflowNotRegistered)
from ..metrics import Metrics
from ..store.db import Database
from ..util import check_json, dumps, loads, new_id
from .registry import Registry, Resolved
from .tasks import TaskQueue

log = logging.getLogger("fabric.engine")

ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:/#~@-]{0,199}$")
TENANT_RE = re.compile(r"^[a-z][a-z0-9_-]{0,47}$")
RESERVED_SIGNAL_PREFIX = "approval."  # signals that decide approval steps: only `decide_approval` may send them
DEFAULT_QUOTAS = {"max_running_executions": 10_000, "max_concurrent_activities": 10_000, "max_history_events": 50_000}


@dataclass
class EngineConfig:
    max_history_events: int = 50_000
    max_payload_bytes: int = 1_048_576
    default_quotas: dict[str, int] = field(default_factory=lambda: dict(DEFAULT_QUOTAS))
    worker_ttl: float = 60.0
    tick_batch: int = 500
    max_decisions_per_call: int = 10_000


def _j(v: Any) -> str | None:
    return None if v is None else dumps(v)


class Engine:
    def __init__(self, db: Database, clock: Clock | None = None, registry: Registry | None = None,
                 config: EngineConfig | None = None, metrics: Metrics | None = None,
                 faults: Callable[[str], None] | None = None):
        self.db = db
        self.clock = clock or SystemClock()
        self.registry = registry or Registry(db)
        self.config = config or EngineConfig()
        self.metrics = metrics or Metrics()
        self.faults = faults
        self.tasks = TaskQueue(self)
        self._deciding: set[tuple[str, str]] = set()
        self._deferred: dict[tuple[str, str], list[tuple[str, dict[str, Any]]]] = {}
        self.schedules: Any = None  # set by engine.schedules.Schedules
        m = self.metrics
        m.describe("fabric_executions_started_total", "Executions started")
        m.describe("fabric_executions_closed_total", "Executions closed by final status")
        m.describe("fabric_decisions_total", "Workflow decisions taken")
        m.describe("fabric_decision_seconds", "Replay+persist time per decision")
        m.describe("fabric_decision_failures_total", "Decisions that failed (stuck executions)")
        m.describe("fabric_tick_item_failures_total", "Timers, leases, deadlines or schedules a tick could not process (left due, retried next tick)")
        self._warned: dict[str, float] = {}

    def fault(self, point: str) -> None:
        """Test hook: lets a test raise at a named point to simulate a crash."""
        if self.faults is not None:
            self.faults(point)

    @contextmanager
    def isolate(self, what: str) -> Iterator[None]:
        """Contain an unexpected failure in one due item of a tick so it cannot stop the items behind it.

        Wrap this around the item's own transaction: the transaction rolls back first, the item stays due and is
        tried again next tick, and the failure is counted and logged (at most once a minute per kind).
        """
        try:
            yield
        except Exception as exc:  # noqa: BLE001 - one bad item must not stop time from advancing for everyone else
            self.metrics.inc("fabric_tick_item_failures_total", what=what)
            now = _time.monotonic()
            if now - self._warned.get(what, -1e9) >= 60.0:
                self._warned[what] = now
                log.warning("tick: %s failed and will be retried: %s: %s", what, type(exc).__name__, exc, exc_info=True)

    # ---- tenants ---------------------------------------------------------------
    def create_tenant(self, tenant_id: str, name: str | None = None, weight: float = 1.0,
                      quotas: dict[str, int] | None = None) -> dict[str, Any]:
        if not TENANT_RE.match(tenant_id):
            raise ValidationFailed("tenant id must match " + TENANT_RE.pattern)
        self._check_weight_quotas(weight, quotas or {})
        with self.db.tx():
            if self.db.one("SELECT 1 FROM tenants WHERE id=?", (tenant_id,)):
                raise Conflict(f"tenant {tenant_id!r} already exists")
            self.db.execute("INSERT INTO tenants(id,name,weight,quotas,created_at) VALUES (?,?,?,?,?)",
                            (tenant_id, name or tenant_id, float(weight), dumps(quotas or {}), self.clock.now()))
        return self.get_tenant(tenant_id)

    def update_tenant(self, tenant_id: str, *, weight: float | None = None, quotas: dict[str, int] | None = None,
                      disabled: bool | None = None) -> dict[str, Any]:
        with self.db.tx():
            row = self._tenant_row(tenant_id, allow_disabled=True)
            w = row["weight"] if weight is None else weight
            q = loads(row["quotas"]) if quotas is None else quotas
            self._check_weight_quotas(w, q)
            self.db.execute("UPDATE tenants SET weight=?, quotas=?, disabled=? WHERE id=?",
                            (float(w), dumps(q), row["disabled"] if disabled is None else int(disabled), tenant_id))
        return self.get_tenant(tenant_id)

    @staticmethod
    def _check_weight_quotas(weight: Any, quotas: dict[str, Any]) -> None:
        if isinstance(weight, bool) or not isinstance(weight, (int, float)) or not 0 < weight <= 1_000_000:
            raise ValidationFailed("weight must be a positive number")
        if not isinstance(quotas, dict) or set(quotas) - set(DEFAULT_QUOTAS):
            raise ValidationFailed(f"quotas may only contain {sorted(DEFAULT_QUOTAS)}")
        for k, v in quotas.items():
            if isinstance(v, bool) or not isinstance(v, int) or v < 0:
                raise ValidationFailed(f"quota {k} must be a non-negative integer")

    def get_tenant(self, tenant_id: str) -> dict[str, Any]:
        row = self._tenant_row(tenant_id, allow_disabled=True)
        return {"id": row["id"], "name": row["name"], "weight": row["weight"], "disabled": bool(row["disabled"]),
                "quotas": {**self.config.default_quotas, **loads(row["quotas"])}, "created_at": row["created_at"]}

    def list_tenants(self) -> list[dict[str, Any]]:
        return [self.get_tenant(r["id"]) for r in self.db.query("SELECT id FROM tenants ORDER BY id")]

    def _tenant_row(self, tenant_id: str, allow_disabled: bool = False) -> Any:
        row = self.db.one("SELECT * FROM tenants WHERE id=?", (tenant_id,))
        if row is None:
            raise NotFound(f"tenant {tenant_id!r} not found")
        if row["disabled"] and not allow_disabled:
            raise Forbidden(f"tenant {tenant_id!r} is disabled")
        return row

    def quota(self, tenant_id: str, name: str) -> int:
        row = self._tenant_row(tenant_id, allow_disabled=True)
        return int({**self.config.default_quotas, **loads(row["quotas"])}[name])

    # ---- definitions ------------------------------------------------------------
    def put_definition(self, tenant: str, raw: Any) -> dict[str, Any]:
        d = Definition.from_dict(raw)
        canon = d.canonical()
        with self.db.tx():
            self._tenant_row(tenant)
            row = self.db.one("SELECT body FROM definitions WHERE tenant=? AND name=? AND version=?",
                              (tenant, d.name, d.version))
            if row:
                if Definition.from_dict(loads(row["body"])).canonical() != canon:
                    raise Conflict(f"{d.name} v{d.version} already exists with a different body; versions are immutable")
                return {"name": d.name, "version": d.version, "created": False}
            self.db.execute("INSERT INTO definitions(tenant,name,version,body,created_at) VALUES (?,?,?,?,?)",
                            (tenant, d.name, d.version, dumps(d.to_dict()), self.clock.now()))
        return {"name": d.name, "version": d.version, "created": True}

    def get_definition(self, tenant: str, name: str, version: int | None = None) -> dict[str, Any]:
        if version is None:
            row = self.db.one("SELECT * FROM definitions WHERE tenant=? AND name=? ORDER BY version DESC LIMIT 1", (tenant, name))
        else:
            row = self.db.one("SELECT * FROM definitions WHERE tenant=? AND name=? AND version=?", (tenant, name, version))
        if row is None:
            raise NotFound(f"definition {name!r} not found")
        return {"name": name, "version": row["version"], "status": row["status"], "definition": loads(row["body"])}

    def list_definitions(self, tenant: str) -> list[dict[str, Any]]:
        out: dict[str, list[dict[str, Any]]] = {}
        for r in self.db.query("SELECT name,version,status FROM definitions WHERE tenant=? ORDER BY name,version", (tenant,)):
            out.setdefault(r["name"], []).append({"version": r["version"], "status": r["status"]})
        return [{"name": n, "versions": v} for n, v in out.items()]

    def set_definition_status(self, tenant: str, name: str, version: int, status: str) -> None:
        if status not in ("active", "deprecated"):
            raise ValidationFailed("status must be active or deprecated")
        with self.db.tx():
            cur = self.db.execute("UPDATE definitions SET status=? WHERE tenant=? AND name=? AND version=?",
                                  (status, tenant, name, version))
            if cur.rowcount == 0:
                raise NotFound(f"definition {name!r} v{version} not found")

    def compare_definitions(self, old: Any, new: Any) -> dict[str, Any]:
        return diff(Definition.from_dict(old), Definition.from_dict(new)).to_dict()

    # ---- starting ----------------------------------------------------------------
    def start_execution(self, tenant: str, workflow: str, input: Any = None, *, version: int | None = None,
                        execution_id: str | None = None, task_queue: str = "default", priority: int = 0,
                        timeout: float | None = None, trace_id: str | None = None) -> dict[str, Any]:
        check_json(input, what="input", max_bytes=self.config.max_payload_bytes)
        if execution_id is not None and not ID_RE.match(execution_id):
            raise ValidationFailed("execution_id must match " + ID_RE.pattern)
        if timeout is not None and (isinstance(timeout, bool) or not isinstance(timeout, (int, float)) or timeout <= 0):
            raise ValidationFailed("timeout must be a positive number of seconds")
        if isinstance(priority, bool) or not isinstance(priority, int) or not -100 <= priority <= 100:
            raise ValidationFailed("priority must be an integer in -100..100")
        with self.db.tx():
            self._tenant_row(tenant)
            eid = execution_id or new_id("wf-")
            existing = self._exec_row(tenant, eid)
            res = self.registry.resolve(tenant, workflow, version)
            if existing is not None:
                if existing["workflow"] != workflow or loads(existing["input"]) != input:
                    raise Conflict(f"execution {eid!r} already exists with different parameters")
                return {**self._exec_dict(existing), "already_started": True}
            if res.definition is not None:
                from ..core import schema as schema_mod
                problems = schema_mod.validate(res.definition.input_schema, input)
                if problems:
                    raise ValidationFailed("input does not match the workflow's schema", details={"problems": problems})
            running = self.db.one("SELECT COUNT(*) AS n FROM executions WHERE tenant=? AND status='running'", (tenant,))["n"]
            if running >= self.quota(tenant, "max_running_executions"):
                self.metrics.inc("fabric_quota_rejections_total", tenant=tenant, quota="max_running_executions")
                raise QuotaExceeded(f"tenant {tenant!r} has {running} running executions (quota reached)")
            self._start_internal(tenant, res, eid, input, parent=None, task_queue=task_queue, priority=priority,
                                 timeout=timeout, trace_id=trace_id)
            return {**self._exec_dict(self._exec_row(tenant, eid)), "already_started": False}

    def _start_internal(self, tenant: str, res: Resolved, eid: str, input: Any, *, parent: tuple[str, str] | None,
                        task_queue: str, priority: int, timeout: float | None, trace_id: str | None) -> None:
        now = self.clock.now()
        timeout = timeout if timeout is not None else (res.definition.execution_timeout if res.definition else None)
        self.db.execute(
            "INSERT INTO executions(tenant,id,workflow,version,status,input,created_at,deadline,parent_id,parent_key,"
            "task_queue,priority,trace_id) VALUES (?,?,?,?,'running',?,?,?,?,?,?,?,?)",
            (tenant, eid, res.name, res.version, _j(input), now, None if timeout is None else now + timeout,
             parent[0] if parent else None, parent[1] if parent else None, task_queue, priority, trace_id))
        self._append(tenant, eid, ev.EXECUTION_STARTED, {
            "workflow": res.name, "version": res.version, "input": input,
            "parent": {"execution_id": parent[0], "key": parent[1]} if parent else None,
            "task_queue": task_queue, "priority": priority, "trace_id": trace_id})
        self.metrics.inc("fabric_executions_started_total", workflow=res.name)
        self.fault("after_start_event")
        self._decide(tenant, eid)

    # ---- reads -------------------------------------------------------------------
    def _exec_row(self, tenant: str, eid: str) -> Any:
        return self.db.one("SELECT * FROM executions WHERE tenant=? AND id=?", (tenant, eid))

    def _require_exec(self, tenant: str, eid: str) -> Any:
        row = self._exec_row(tenant, eid)
        if row is None:
            raise NotFound(f"execution {eid!r} not found")
        return row

    @staticmethod
    def _exec_dict(r: Any) -> dict[str, Any]:
        return {
            "id": r["id"], "workflow": r["workflow"], "version": r["version"], "status": r["status"],
            "input": loads(r["input"]), "result": loads(r["result"]), "error": loads(r["error"]),
            "created_at": r["created_at"], "closed_at": r["closed_at"], "deadline": r["deadline"],
            "parent_id": r["parent_id"], "paused": bool(r["paused"]), "cancel_requested": bool(r["cancel_requested"]),
            "stuck": r["stuck"], "event_count": r["event_count"], "task_queue": r["task_queue"],
            "priority": r["priority"], "trace_id": r["trace_id"],
        }

    def describe(self, tenant: str, eid: str) -> dict[str, Any]:
        from ..core.projection import project
        row = self._require_exec(tenant, eid)
        out = self._exec_dict(row)
        try:
            st = project(self._load_events(tenant, eid))
        except HistoryCorrupt as exc:  # still describable: operators need to see a damaged execution to deal with it
            return {**out, "open_activities": [], "open_timers": [], "open_children": [], "waiting_approvals": [],
                    "children": [], "history_error": exc.message}
        tasks = {r["key"]: r for r in self.db.query(
            "SELECT * FROM tasks WHERE tenant=? AND exec_id=? AND state IN ('queued','leased')", (tenant, eid))}
        out["open_activities"] = [{
            "key": k, "activity": d["activity"], "state": tasks[k]["state"] if k in tasks else "unknown",
            "attempt": tasks[k]["attempt"] if k in tasks else 0, "worker": tasks[k]["lease_owner"] if k in tasks else None,
            "last_error": loads(tasks[k]["last_error"]) if k in tasks else None,
        } for k, d in sorted(st.open_activities.items())]
        out["open_timers"] = [{"key": k, "fire_at": d.get("fire_at")} for k, d in sorted(st.open_timers.items())]
        out["open_children"] = [{"key": k, "execution_id": d.get("child_execution_id")} for k, d in sorted(st.open_children.items())]
        out["waiting_approvals"] = sorted(st.waiting_approvals.values(), key=lambda v: v["step"])
        out["children"] = [r["id"] for r in self.db.query(
            "SELECT id FROM executions WHERE tenant=? AND parent_id=? ORDER BY created_at, id", (tenant, eid))]
        return out

    def list_executions(self, tenant: str, *, status: str | None = None, workflow: str | None = None,
                        limit: int = 50, cursor: str | None = None) -> dict[str, Any]:
        limit = max(1, min(int(limit), 500))
        sql, params = "SELECT * FROM executions WHERE tenant=?", [tenant]
        if status:
            sql += " AND status=?"
            params.append(status)
        if workflow:
            sql += " AND workflow=?"
            params.append(workflow)
        if cursor:
            try:
                ts, _, last = cursor.partition("|")
                sql += " AND (created_at > ? OR (created_at = ? AND id > ?))"
                params += [float(ts), float(ts), last]
            except ValueError:
                raise ValidationFailed("invalid cursor") from None
        sql += " ORDER BY created_at, id LIMIT ?"
        params.append(limit + 1)
        rows = self.db.query(sql, tuple(params))
        nxt = None
        if len(rows) > limit:
            rows = rows[:limit]
            nxt = f"{rows[-1]['created_at']!r}|{rows[-1]['id']}"
        return {"executions": [self._exec_dict(r) for r in rows], "next_cursor": nxt}

    def history(self, tenant: str, eid: str, after: int = 0, limit: int = 1000) -> dict[str, Any]:
        self._require_exec(tenant, eid)
        limit = max(1, min(int(limit), 5000))
        rows = self.db.query("SELECT seq,type,ts,data FROM events WHERE tenant=? AND exec_id=? AND seq>? ORDER BY seq LIMIT ?",
                             (tenant, eid, int(after), limit))
        return {"events": [{"seq": r["seq"], "type": r["type"], "ts": r["ts"], "data": loads(r["data"])} for r in rows]}

    def _load_events(self, tenant: str, eid: str) -> list[ev.Event]:
        rows = self.db.query("SELECT seq,type,ts,data FROM events WHERE tenant=? AND exec_id=? ORDER BY seq", (tenant, eid))
        try:
            return [ev.Event(r["seq"], r["type"], r["ts"], json.loads(r["data"])) for r in rows]
        except ValueError as exc:  # stored text that is not JSON: the database was damaged or edited
            raise HistoryCorrupt(f"stored event data is not valid JSON: {exc}") from None

    def _append(self, tenant: str, eid: str, type_: str, data: dict[str, Any]) -> ev.Event:
        now = self.clock.now()
        if type_ == ev.DECISION_COMPLETED:
            pend = ", pending=0"
        elif type_ in ev.INPUT_EVENTS:
            pend = ", pending=1"
        else:
            pend = ""
        row = self.db.one(f"UPDATE executions SET event_count=event_count+1{pend} WHERE tenant=? AND id=? RETURNING event_count",
                          (tenant, eid))
        seq = row["event_count"]
        self.db.execute("INSERT INTO events(tenant,exec_id,seq,type,ts,data) VALUES (?,?,?,?,?,?)",
                        (tenant, eid, seq, type_, now, dumps(data)))
        return ev.Event(seq, type_, now, data)

    # ---- decisions ------------------------------------------------------------------
    def _decide(self, tenant: str, eid: str) -> None:
        key = (tenant, eid)
        if key in self._deciding:
            return
        self._deciding.add(key)
        try:
            for _ in range(self.config.max_decisions_per_call):
                ex = self._exec_row(tenant, eid)
                if ex is None or ex["status"] != "running" or ex["paused"] or not ex["pending"] or ex["stuck"]:
                    return
                if ex["event_count"] > min(self.config.max_history_events, self.quota(tenant, "max_history_events")):
                    self._force_close(tenant, eid, ev.EXECUTION_TERMINATED,
                                      {"reason": "history_limit_exceeded", "events": ex["event_count"]})
                    return
                t0 = _time.perf_counter()
                try:
                    events = self._load_events(tenant, eid)
                    res = self.registry.resolve(tenant, ex["workflow"], ex["version"])
                    decision = replay(res.fn, eid, events)
                except (NondeterminismError, WorkflowCodeError, WorkflowNotRegistered, HistoryCorrupt) as exc:
                    self._mark_stuck(tenant, eid, exc)
                    return
                followups: list[tuple[str, dict[str, Any]]] = []
                for c in decision.commands:
                    self._persist_command(tenant, eid, ex, c, followups)
                self.fault("before_decision_completed")
                self._append(tenant, eid, ev.DECISION_COMPLETED, {})
                self.metrics.inc("fabric_decisions_total")
                self.metrics.observe("fabric_decision_seconds", _time.perf_counter() - t0)
                self.fault("after_decision_completed")
                deferred = self._deferred.pop(key, [])
                if decision.closed:
                    return
                for t, d in followups + deferred:
                    self._append(tenant, eid, t, d)
                if not followups and not deferred:
                    return
            raise FabricError(f"decision loop for {eid!r} did not converge")
        finally:
            self._deciding.discard(key)
            self._deferred.pop(key, None)

    def _mark_stuck(self, tenant: str, eid: str, exc: BaseException) -> None:
        msg = exc.message if isinstance(exc, FabricError) else str(exc)
        self.db.execute("UPDATE executions SET stuck=? WHERE tenant=? AND id=?", (f"{type(exc).__name__}: {msg}"[:2000], tenant, eid))
        self._append(tenant, eid, ev.DECISION_FAILED, {"error": {"type": type(exc).__name__, "message": msg},
                                                      "details": getattr(exc, "details", None)})
        self.metrics.inc("fabric_decision_failures_total", kind=type(exc).__name__)

    def _persist_command(self, tenant: str, eid: str, ex: Any, c: Command, followups: list[tuple[str, dict[str, Any]]]) -> None:
        now = self.clock.now()
        data = c.to_event_data()
        k = c.kind
        if k == "activity":
            o = data["options"]
            self._append(tenant, eid, ev.ACTIVITY_SCHEDULED, {**data, "scheduled_at": now})
            s2c = o["timeouts"]["schedule_to_close"]
            self.db.execute(
                "INSERT INTO tasks(tenant,exec_id,key,activity,queue,priority,cost,capabilities,concurrency_key,input,state,"
                "max_attempts,retry,available_at,enqueued_at,heartbeat_timeout,start_to_close,schedule_deadline) "
                "VALUES (?,?,?,?,?,?,?,?,?,?,'queued',?,?,?,?,?,?,?)",
                (tenant, eid, c.key, data["activity"], o["task_queue"], o["priority"], o["cost"], dumps(o["capabilities"]),
                 o["concurrency_key"], _j(data["input"]), o["retry"]["max_attempts"], dumps(o["retry"]), now, now,
                 o["timeouts"]["heartbeat"], o["timeouts"]["start_to_close"], None if s2c is None else now + s2c))
        elif k == "timer":
            fire_at = now + data["seconds"]
            self._append(tenant, eid, ev.TIMER_STARTED, {**data, "fire_at": fire_at})
            self.db.execute("INSERT INTO timers(tenant,exec_id,key,fire_at) VALUES (?,?,?,?)", (tenant, eid, c.key, fire_at))
        elif k == "child":
            self._start_child(tenant, eid, ex, c, data, followups)
        elif k == "marker":
            self._append(tenant, eid, ev.MARKER_RECORDED, data)
        elif k == "cancel_activity":
            self._append(tenant, eid, ev.ACTIVITY_CANCEL_REQUESTED, data)
            self.tasks.request_cancel(tenant, eid, data["target"], followups)
        elif k == "cancel_timer":
            self._append(tenant, eid, ev.TIMER_CANCEL_REQUESTED, data)
            cur = self.db.execute("DELETE FROM timers WHERE tenant=? AND exec_id=? AND key=?", (tenant, eid, data["target"]))
            if cur.rowcount:
                followups.append((ev.TIMER_CANCELLED, {"key": data["target"]}))
        elif k == "cancel_child":
            self._append(tenant, eid, ev.CHILD_CANCEL_REQUESTED, data)
            child = self._exec_row(tenant, f"{eid}/{data['target']}")
            if child is not None and child["status"] == "running":
                self._request_cancel(tenant, child["id"], "parent requested cancellation")
        elif k in ("complete", "fail", "cancel"):
            t = {"complete": ev.EXECUTION_COMPLETED, "fail": ev.EXECUTION_FAILED, "cancel": ev.EXECUTION_CANCELLED}[k]
            self._append(tenant, eid, t, data)
            self._finish(tenant, eid, ev.STATUS_BY_CLOSING_EVENT[t], data.get("result"), data.get("error") or (
                {"reason": data.get("reason")} if k == "cancel" else None))

    def _start_child(self, tenant: str, eid: str, ex: Any, c: Command, data: dict[str, Any],
                     followups: list[tuple[str, dict[str, Any]]]) -> None:
        child_id = f"{eid}/{c.key}"
        data = {**data, "child_execution_id": child_id, "resolved_version": None}
        recorded = False
        try:
            res = self.registry.resolve(tenant, data["workflow"], data.get("version"))
            data["resolved_version"] = res.version
            self._append(tenant, eid, ev.CHILD_STARTED, data)
            recorded = True
            if self._exec_row(tenant, child_id) is not None:  # someone started an execution with the id this child needs
                raise Conflict(f"execution {child_id!r} already exists")
            with self.db.savepoint():
                self._start_internal(tenant, res, child_id, data["input"], parent=(eid, c.key),
                                     task_queue=data["options"]["task_queue"], priority=data["options"]["priority"],
                                     timeout=None, trace_id=ex["trace_id"])
        except FabricError as exc:
            if not recorded:
                self._append(tenant, eid, ev.CHILD_STARTED, data)
            followups.append((ev.CHILD_FAILED, {"key": c.key, "error": {"type": exc.code, "message": exc.message}}))

    # ---- closing --------------------------------------------------------------------
    def _finish(self, tenant: str, eid: str, status: str, result: Any, error: Any) -> None:
        now = self.clock.now()
        self.db.execute("UPDATE executions SET status=?, result=?, error=?, closed_at=?, pending=0 WHERE tenant=? AND id=?",
                        (status, _j(result), _j(error), now, tenant, eid))
        self.tasks.cancel_all(tenant, eid)
        self.db.execute("DELETE FROM timers WHERE tenant=? AND exec_id=?", (tenant, eid))
        self.metrics.inc("fabric_executions_closed_total", status=status)
        for ch in self.db.query("SELECT id FROM executions WHERE tenant=? AND parent_id=? AND status='running'", (tenant, eid)):
            self._request_cancel(tenant, ch["id"], "parent closed")
        row = self._exec_row(tenant, eid)
        if row["parent_id"]:
            t, d = self._parent_notification(row, status, result, error)
            self._notify(tenant, row["parent_id"], t, d)

    @staticmethod
    def _parent_notification(row: Any, status: str, result: Any, error: Any) -> tuple[str, dict[str, Any]]:
        key = row["parent_key"]
        if status == ev.COMPLETED:
            return ev.CHILD_COMPLETED, {"key": key, "result": result}
        if status == ev.CANCELLED:
            return ev.CHILD_CANCELLED, {"key": key}
        if status == ev.FAILED:
            return ev.CHILD_FAILED, {"key": key, "error": error}
        return ev.CHILD_FAILED, {"key": key, "error": {"type": "Child" + status.title().replace("_", ""),
                                                       "message": f"child execution {status}"}}

    def _notify(self, tenant: str, eid: str, type_: str, data: dict[str, Any]) -> None:
        key = (tenant, eid)
        parent = self._exec_row(tenant, eid)
        if parent is None or parent["status"] != "running":
            return
        if key in self._deciding:
            self._deferred.setdefault(key, []).append((type_, data))
            return
        self._append(tenant, eid, type_, data)
        self._decide(tenant, eid)

    def _force_close(self, tenant: str, eid: str, type_: str, data: dict[str, Any]) -> None:
        row = self._exec_row(tenant, eid)
        if row is None or row["status"] != "running":
            return
        self._append(tenant, eid, type_, data)
        self._finish(tenant, eid, ev.STATUS_BY_CLOSING_EVENT[type_], None, data)

    # ---- external controls -------------------------------------------------------------
    def signal(self, tenant: str, eid: str, name: str, payload: Any = None, dedupe_id: str | None = None) -> dict[str, Any]:
        if isinstance(name, str) and name.startswith(RESERVED_SIGNAL_PREFIX):
            # Approval steps wait on `approval.<step>`. Letting any caller with the execute permission send it would
            # decide an approval without the approve permission, the approver role check or the audit record.
            raise ValidationFailed(f"signal names starting with {RESERVED_SIGNAL_PREFIX!r} are reserved for the approvals API")
        return self._signal(tenant, eid, name, payload, dedupe_id)

    def _signal(self, tenant: str, eid: str, name: str, payload: Any = None, dedupe_id: str | None = None) -> dict[str, Any]:
        if not isinstance(name, str) or not re.match(r"^[A-Za-z][A-Za-z0-9_.:-]{0,127}$", name):
            raise ValidationFailed("invalid signal name")
        check_json(payload, what="signal payload", max_bytes=self.config.max_payload_bytes)
        with self.db.tx():
            row = self._require_exec(tenant, eid)
            if dedupe_id is not None and self.db.one(
                    "SELECT 1 FROM signal_dedupe WHERE tenant=? AND exec_id=? AND dedupe_id=?", (tenant, eid, dedupe_id)):
                return {"delivered": False, "duplicate": True}  # a redelivery is a no-op even after the execution closed
            if row["status"] != "running":
                raise InvalidState(f"execution {eid!r} is {row['status']}")
            if dedupe_id is not None:
                self.db.execute("INSERT INTO signal_dedupe(tenant,exec_id,dedupe_id) VALUES (?,?,?)", (tenant, eid, dedupe_id))
            self._append(tenant, eid, ev.SIGNAL_RECEIVED, {"name": name, "payload": payload})
            self._decide(tenant, eid)
        return {"delivered": True, "duplicate": False}

    def cancel(self, tenant: str, eid: str, reason: str = "") -> dict[str, Any]:
        with self.db.tx():
            row = self._require_exec(tenant, eid)
            if row["status"] == "running":
                self._request_cancel(tenant, eid, reason)
            return self._exec_dict(self._exec_row(tenant, eid))

    def _request_cancel(self, tenant: str, eid: str, reason: str) -> None:
        row = self._exec_row(tenant, eid)
        if row is None or row["status"] != "running" or row["cancel_requested"]:
            return
        self.db.execute("UPDATE executions SET cancel_requested=1 WHERE tenant=? AND id=?", (tenant, eid))
        self._append(tenant, eid, ev.CANCEL_REQUESTED, {"reason": reason})
        self._decide(tenant, eid)

    def terminate(self, tenant: str, eid: str, reason: str = "") -> dict[str, Any]:
        with self.db.tx():
            row = self._require_exec(tenant, eid)
            if row["status"] == "running":
                self._force_close(tenant, eid, ev.EXECUTION_TERMINATED, {"reason": reason or "terminated by operator"})
            return self._exec_dict(self._exec_row(tenant, eid))

    def pause(self, tenant: str, eid: str) -> dict[str, Any]:
        with self.db.tx():
            row = self._require_exec(tenant, eid)
            if row["status"] != "running":
                raise InvalidState(f"execution {eid!r} is {row['status']}")
            if not row["paused"]:
                self.db.execute("UPDATE executions SET paused=1 WHERE tenant=? AND id=?", (tenant, eid))
                self._append(tenant, eid, ev.EXECUTION_PAUSED, {})
            return self._exec_dict(self._exec_row(tenant, eid))

    def resume(self, tenant: str, eid: str) -> dict[str, Any]:
        with self.db.tx():
            row = self._require_exec(tenant, eid)
            if row["status"] != "running":
                raise InvalidState(f"execution {eid!r} is {row['status']}")
            if row["paused"]:
                self.db.execute("UPDATE executions SET paused=0 WHERE tenant=? AND id=?", (tenant, eid))
                self._append(tenant, eid, ev.EXECUTION_RESUMED, {})
                self._decide(tenant, eid)
            return self._exec_dict(self._exec_row(tenant, eid))

    def redecide(self, tenant: str, eid: str) -> dict[str, Any]:
        """Clear a stuck marker and try the pending decision again (after fixing code)."""
        with self.db.tx():
            row = self._require_exec(tenant, eid)
            if row["status"] != "running":
                raise InvalidState(f"execution {eid!r} is {row['status']}")
            self.db.execute("UPDATE executions SET stuck=NULL WHERE tenant=? AND id=?", (tenant, eid))
            self._decide(tenant, eid)
            return self._exec_dict(self._exec_row(tenant, eid))

    def migrate(self, tenant: str, eid: str, to_version: int, *, dry_run: bool = False) -> dict[str, Any]:
        """Move a running execution to another version of the same workflow.

        Allowed only if the new code replays the execution's recorded history
        without divergence. The static diff is returned for information.
        """
        with self.db.tx():
            row = self._require_exec(tenant, eid)
            if row["status"] != "running":
                raise InvalidState(f"execution {eid!r} is {row['status']}")
            old = self.registry.resolve(tenant, row["workflow"], row["version"])
            new = self.registry.resolve(tenant, row["workflow"], to_version)
            ok, why = can_replay(new.fn, eid, self._load_events(tenant, eid))
            report = diff(old.definition, new.definition).to_dict() if old.definition and new.definition else None
            if not ok:
                raise Conflict(f"version {to_version} is not compatible with this execution's history: {why}",
                               details={"diff": report})
            if not dry_run:
                self.db.execute("UPDATE executions SET version=?, stuck=NULL WHERE tenant=? AND id=?", (to_version, tenant, eid))
                self._append(tenant, eid, ev.EXECUTION_MIGRATED, {"from_version": row["version"], "to_version": to_version})
                self._decide(tenant, eid)
            return {"compatible": True, "diff": report, "migrated": not dry_run}

    # ---- approvals ------------------------------------------------------------------------
    def list_approvals(self, tenant: str) -> list[dict[str, Any]]:
        rows = self.db.query("""
            SELECT e.exec_id AS exec_id, e.data AS data, e.ts AS ts FROM events e
            JOIN executions x ON x.tenant=e.tenant AND x.id=e.exec_id
            WHERE e.tenant=? AND e.type='MarkerRecorded' AND x.status='running'
              AND json_extract(e.data,'$.name')='approval.requested'
              AND NOT EXISTS (SELECT 1 FROM events r WHERE r.tenant=e.tenant AND r.exec_id=e.exec_id
                              AND r.type='MarkerRecorded' AND json_extract(r.data,'$.name')='approval.resolved'
                              AND json_extract(r.data,'$.value.step')=json_extract(e.data,'$.value.step'))
            ORDER BY e.ts, e.exec_id""", (tenant,))
        return [{"execution_id": r["exec_id"], "step": loads(r["data"])["value"]["step"],
                 "approvers": loads(r["data"])["value"]["approvers"], "requested_at": r["ts"]} for r in rows]

    def decide_approval(self, tenant: str, eid: str, step: str, decision: str, by: str, comment: str | None,
                        roles: set[str] | frozenset[str]) -> dict[str, Any]:
        if decision not in ("approved", "rejected"):
            raise ValidationFailed("decision must be 'approved' or 'rejected'")
        with self.db.tx():
            self._require_exec(tenant, eid)
            pending = [a for a in self.list_approvals(tenant) if a["execution_id"] == eid and a["step"] == step]
            if not pending:
                raise InvalidState(f"no pending approval {step!r} on execution {eid!r}")
            allowed = pending[0]["approvers"]
            if allowed and not ({f"approver:{a}" for a in allowed} & set(roles)) and "tenant_admin" not in roles:
                raise Forbidden(f"approval {step!r} requires one of the approver roles {allowed}")
            payload = {"decision": decision, "by": by}
            if comment:
                payload["comment"] = comment
            return self._signal(tenant, eid, f"{RESERVED_SIGNAL_PREFIX}{step}", payload)

    # ---- time -------------------------------------------------------------------------------
    def tick(self) -> dict[str, int]:
        """Advance time-driven state: timers, lease expiry, timeouts, deadlines, schedules."""
        now = self.clock.now()
        n = self.config.tick_batch
        stats = {"timers": 0, "deadlines": 0, "leases": 0, "timeouts": 0, "schedules": 0, "stuck_retried": 0}
        for r in self.db.query("SELECT tenant,exec_id,key FROM timers WHERE fire_at<=? ORDER BY fire_at LIMIT ?", (now, n)):
            with self.isolate("timer"), self.db.tx():
                cur = self.db.execute("DELETE FROM timers WHERE tenant=? AND exec_id=? AND key=?", (r["tenant"], r["exec_id"], r["key"]))
                if cur.rowcount:
                    self._append(r["tenant"], r["exec_id"], ev.TIMER_FIRED, {"key": r["key"]})
                    self._decide(r["tenant"], r["exec_id"])
                    stats["timers"] += 1
        for r in self.db.query("SELECT tenant,id FROM executions WHERE status='running' AND deadline IS NOT NULL AND deadline<=? LIMIT ?", (now, n)):
            with self.isolate("deadline"), self.db.tx():
                self._force_close(r["tenant"], r["id"], ev.EXECUTION_TIMED_OUT, {"reason": "execution timeout"})
                stats["deadlines"] += 1
        t = self.tasks.expire(now, n)
        stats.update(leases=t["leases"], timeouts=t["timeouts"])
        if self.schedules is not None:
            stats["schedules"] = self.schedules.fire_due(now)
        self.tasks.mark_lost_workers(now, self.config.worker_ttl)
        return stats

    def recover(self) -> dict[str, int]:
        """Startup recovery: retry decisions of executions marked stuck, then run a tick."""
        retried = 0
        for r in self.db.query("SELECT tenant,id FROM executions WHERE status='running' AND stuck IS NOT NULL"):
            with self.db.tx():
                self.db.execute("UPDATE executions SET stuck=NULL WHERE tenant=? AND id=?", (r["tenant"], r["id"]))
                self._decide(r["tenant"], r["id"])
                retried += 1
        for r in self.db.query("SELECT tenant,id FROM executions WHERE status='running' AND pending=1 AND paused=0"):
            with self.db.tx():
                self._decide(r["tenant"], r["id"])
        return {"stuck_retried": retried, **self.tick()}

    # ---- integrity -----------------------------------------------------------------------------
    def check_integrity(self) -> list[str]:
        """Cross-check derived tables against event histories. Empty list means consistent."""
        from ..core.projection import project
        bad: list[str] = []
        for ex in self.db.query("SELECT * FROM executions"):
            t, eid = ex["tenant"], ex["id"]
            events = self._load_events(t, eid)
            tag = f"{t}/{eid}"
            if [e.seq for e in events] != list(range(1, len(events) + 1)):
                bad.append(f"{tag}: event sequence is not contiguous")
            if ex["event_count"] != len(events):
                bad.append(f"{tag}: event_count {ex['event_count']} != {len(events)}")
            try:
                st = project(events)
            except HistoryCorrupt as exc:
                bad.append(f"{tag}: {exc.message}")
                continue
            if st.status != ex["status"]:
                bad.append(f"{tag}: status {ex['status']} but history says {st.status}")
            live = {r["key"] for r in self.db.query("SELECT key FROM tasks WHERE tenant=? AND exec_id=? AND state IN ('queued','leased')", (t, eid))}
            if ex["status"] == "running":
                if live != set(st.open_activities):
                    bad.append(f"{tag}: open tasks {sorted(live)} != open activities {sorted(st.open_activities)}")
                timers = {r["key"] for r in self.db.query("SELECT key FROM timers WHERE tenant=? AND exec_id=?", (t, eid))}
                if timers != set(st.open_timers):
                    bad.append(f"{tag}: timer rows {sorted(timers)} != open timers {sorted(st.open_timers)}")
                if bool(ex["pending"]) != st.pending_input and not ex["stuck"]:
                    bad.append(f"{tag}: pending flag {ex['pending']} != history {st.pending_input}")
            else:
                if live:
                    bad.append(f"{tag}: closed execution still has live tasks {sorted(live)}")
                if self.db.one("SELECT 1 FROM timers WHERE tenant=? AND exec_id=?", (t, eid)):
                    bad.append(f"{tag}: closed execution still has timers")
            for tk in self.db.query("SELECT key,attempt,max_attempts,state FROM tasks WHERE tenant=? AND exec_id=?", (t, eid)):
                if tk["attempt"] > tk["max_attempts"]:
                    bad.append(f"{tag}: task {tk['key']} attempt {tk['attempt']} exceeds max {tk['max_attempts']}")
        return bad

    def stats(self) -> dict[str, Any]:
        q = self.db.query("SELECT state, COUNT(*) AS n FROM tasks GROUP BY state")
        e = self.db.query("SELECT status, COUNT(*) AS n FROM executions GROUP BY status")
        return {"tasks": {r["state"]: r["n"] for r in q}, "executions": {r["status"]: r["n"] for r in e}}
