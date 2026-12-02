"""Durable activity task queue: registration, fair dispatch, leases, retries, timeouts."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from ..core import events as ev
from ..core.retry import RetryPolicy
from ..errors import NotFound, StaleLease, ValidationFailed
from ..util import check_json, dumps, loads

if TYPE_CHECKING:
    from .service import Engine

SCAN_LIMIT = 200
SHARED = ""  # tenant column value for platform-operated (cross-tenant) workers


def worker_key(tenant: str | None, worker_id: str) -> str:
    return f"{tenant or SHARED}/{worker_id}"


class TaskQueue:
    def __init__(self, engine: "Engine"):
        self.e = engine
        self.db = engine.db

    # ---- workers ----------------------------------------------------------------
    def register_worker(self, tenant: str | None, worker_id: str, queues: list[str], capabilities: list[str],
                        slots: int = 1) -> dict[str, Any]:
        if not (isinstance(worker_id, str) and 1 <= len(worker_id) <= 128 and "/" not in worker_id):
            raise ValidationFailed("worker_id must be 1-128 characters without '/'")
        if not (isinstance(queues, list) and queues and all(isinstance(q, str) and q for q in queues)):
            raise ValidationFailed("queues must be a non-empty list of names")
        if not (isinstance(capabilities, list) and all(isinstance(c, str) for c in capabilities)):
            raise ValidationFailed("capabilities must be a list of strings")
        if isinstance(slots, bool) or not isinstance(slots, int) or not 1 <= slots <= 10_000:
            raise ValidationFailed("slots must be an integer in 1..10000")
        now = self.e.clock.now()
        with self.db.tx():
            if tenant is not None:
                self.e._tenant_row(tenant)
            self.db.execute(
                "INSERT INTO workers(tenant,id,queues,capabilities,slots,registered_at,last_seen,status) VALUES (?,?,?,?,?,?,?,'active') "
                "ON CONFLICT(tenant,id) DO UPDATE SET queues=excluded.queues, capabilities=excluded.capabilities, "
                "slots=excluded.slots, last_seen=excluded.last_seen, status='active'",
                (tenant or SHARED, worker_id, dumps(sorted(set(queues))), dumps(sorted(set(capabilities))), slots, now, now))
        return {"worker_id": worker_id, "queues": sorted(set(queues)), "capabilities": sorted(set(capabilities)), "slots": slots}

    def deregister_worker(self, tenant: str | None, worker_id: str) -> int:
        """Remove a worker and hand its in-flight tasks back without spending an attempt."""
        wk = worker_key(tenant, worker_id)
        with self.db.tx():
            rows = self.db.query("SELECT id FROM tasks WHERE state='leased' AND lease_owner=?", (wk,))
            for r in rows:
                self.db.execute("UPDATE tasks SET state='queued', attempt=attempt-1, lease_owner=NULL, lease_expires=NULL, "
                                "started_at=NULL, available_at=? WHERE id=?", (self.e.clock.now(), r["id"]))
            self.db.execute("DELETE FROM workers WHERE tenant=? AND id=?", (tenant or SHARED, worker_id))
            return len(rows)

    def list_workers(self, tenant: str | None) -> list[dict[str, Any]]:
        sql = "SELECT * FROM workers" + ("" if tenant is None else " WHERE tenant IN (?,?)")
        rows = self.db.query(sql + " ORDER BY tenant,id", () if tenant is None else (tenant, SHARED))
        out = []
        for r in rows:
            busy = self.db.one("SELECT COALESCE(SUM(cost),0) AS c FROM tasks WHERE state='leased' AND lease_owner=?",
                               (worker_key(r["tenant"] or None, r["id"]),))["c"]
            out.append({"id": r["id"], "tenant": r["tenant"] or None, "queues": loads(r["queues"]),
                        "capabilities": loads(r["capabilities"]), "slots": r["slots"], "in_use": busy,
                        "last_seen": r["last_seen"], "status": r["status"]})
        return out

    def mark_lost_workers(self, now: float, ttl: float) -> int:
        with self.db.tx():
            cur = self.db.execute("UPDATE workers SET status='lost' WHERE status='active' AND last_seen<?", (now - ttl,))
            self.e.metrics.gauge("fabric_workers_lost", cur.rowcount if cur.rowcount else 0)
            return cur.rowcount

    # ---- controls --------------------------------------------------------------------
    def set_queue_paused(self, tenant: str, queue: str, paused: bool) -> None:
        with self.db.tx():
            self.e._tenant_row(tenant)
            self.db.execute("INSERT INTO queue_controls(tenant,queue,paused) VALUES (?,?,?) "
                            "ON CONFLICT(tenant,queue) DO UPDATE SET paused=excluded.paused", (tenant, queue, int(paused)))

    def set_concurrency_limit(self, tenant: str, key: str, max_concurrent: int | None) -> None:
        with self.db.tx():
            self.e._tenant_row(tenant)
            if max_concurrent is None:
                self.db.execute("DELETE FROM concurrency_limits WHERE tenant=? AND key=?", (tenant, key))
            else:
                if isinstance(max_concurrent, bool) or not isinstance(max_concurrent, int) or max_concurrent < 0:
                    raise ValidationFailed("max_concurrent must be a non-negative integer")
                self.db.execute("INSERT INTO concurrency_limits(tenant,key,max_concurrent) VALUES (?,?,?) "
                                "ON CONFLICT(tenant,key) DO UPDATE SET max_concurrent=excluded.max_concurrent",
                                (tenant, key, max_concurrent))

    def queue_stats(self, tenant: str | None) -> list[dict[str, Any]]:
        sql = "SELECT tenant,queue,state,COUNT(*) AS n FROM tasks WHERE state IN ('queued','leased')"
        params: tuple = ()
        if tenant is not None:
            sql += " AND tenant=?"
            params = (tenant,)
        rows = self.db.query(sql + " GROUP BY tenant,queue,state ORDER BY tenant,queue,state", params)
        return [{"tenant": r["tenant"], "queue": r["queue"], "state": r["state"], "count": r["n"]} for r in rows]

    # ---- dispatch -----------------------------------------------------------------------
    def poll(self, tenant: str | None, worker_id: str, max_tasks: int = 1) -> list[dict[str, Any]]:
        """Lease up to `max_tasks` tasks for a registered worker, fairly across tenants."""
        max_tasks = max(1, min(int(max_tasks), 100))
        wk = worker_key(tenant, worker_id)
        out: list[dict[str, Any]] = []
        with self.db.tx():
            now = self.e.clock.now()
            w = self.db.one("SELECT * FROM workers WHERE tenant=? AND id=?", (tenant or SHARED, worker_id))
            if w is None:
                raise NotFound(f"worker {worker_id!r} is not registered")
            self.db.execute("UPDATE workers SET last_seen=?, status='active' WHERE tenant=? AND id=?", (now, tenant or SHARED, worker_id))
            queues, caps = loads(w["queues"]), set(loads(w["capabilities"]))
            used = self.db.one("SELECT COALESCE(SUM(cost),0) AS c FROM tasks WHERE state='leased' AND lease_owner=?", (wk,))["c"]
            for _ in range(max_tasks):
                picked = self._select(tenant, queues, caps, w["slots"] - used, now)
                if picked is None:
                    break
                row, eff, weight = picked
                used += row["cost"]
                self._lease(row, wk, now, eff, weight)
                out.append(self._task_dict(self.db.one("SELECT * FROM tasks WHERE id=?", (row["id"],))))
        return out

    def _select(self, tenant: str | None, queues: list[str], caps: set[str], free: int, now: float) -> tuple[Any, float, float] | None:
        if free <= 0:
            return None
        ph = ",".join("?" * len(queues))
        tf, tp = ("", ()) if tenant is None else (" AND te.id=?", (tenant,))
        # One index probe per tenant that stops at its first eligible task, so the cost does not grow with queue depth.
        tenants = [r["id"] for r in self.db.query(
            f"SELECT te.id FROM tenants te WHERE EXISTS (SELECT 1 FROM tasks t JOIN executions e ON e.tenant=t.tenant AND e.id=t.exec_id "
            f"WHERE t.tenant=te.id AND t.state='queued' AND t.available_at<=? AND t.queue IN ({ph}) AND e.paused=0){tf}", (now, *queues, *tp))]
        if not tenants:
            return None
        vtime = self.db.one("SELECT vtime FROM sched_global WHERE id=1")["vtime"]
        passes = {r["tenant"]: r["pass"] for r in self.db.query(
            f"SELECT tenant,pass FROM sched_state WHERE tenant IN ({','.join('?' * len(tenants))})", tuple(tenants))}
        ranked = sorted(tenants, key=lambda t: (max(passes.get(t, 0.0), vtime), t))
        for t in ranked:
            trow = self.db.one("SELECT weight,disabled,quotas FROM tenants WHERE id=?", (t,))
            if trow is None or trow["disabled"]:
                continue
            leased = self.db.one("SELECT COUNT(*) AS n FROM tasks WHERE tenant=? AND state='leased'", (t,))["n"]
            if leased >= self.e.quota(t, "max_concurrent_activities"):
                continue
            paused = {r["queue"] for r in self.db.query("SELECT queue FROM queue_controls WHERE tenant=? AND paused=1", (t,))}
            limits = {r["key"]: r["max_concurrent"] for r in self.db.query("SELECT key,max_concurrent FROM concurrency_limits WHERE tenant=?", (t,))}
            in_flight: dict[str, int] = {}
            after: tuple[int, int] | None = None  # (priority, id) of the last candidate seen: keyset paging past the window
            while True:
                page_sql = ("" if after is None else " AND (t.priority < ? OR (t.priority = ? AND t.id > ?))")
                page_params = () if after is None else (after[0], after[0], after[1])
                # Paused queues and tasks too large for the free slots can never be picked, so they are filtered here
                # rather than occupying the window; capabilities and concurrency limits are checked below.
                excl = f" AND t.queue NOT IN ({','.join('?' * len(paused))})" if paused else ""
                cand = self.db.query(
                    f"SELECT t.* FROM tasks t JOIN executions e ON e.tenant=t.tenant AND e.id=t.exec_id "
                    f"WHERE t.tenant=? AND t.state='queued' AND t.available_at<=? AND t.queue IN ({ph}) AND e.paused=0 "
                    f"AND t.cost<=?{excl}{page_sql} ORDER BY t.priority DESC, t.id LIMIT {SCAN_LIMIT}",
                    (t, now, *queues, free, *sorted(paused), *page_params))
                for row in cand:
                    if not set(loads(row["capabilities"])) <= caps:
                        continue
                    ck = row["concurrency_key"]
                    if ck is not None and ck in limits:
                        if ck not in in_flight:
                            in_flight[ck] = self.db.one("SELECT COUNT(*) AS n FROM tasks WHERE tenant=? AND state='leased' AND concurrency_key=?", (t, ck))["n"]
                        if in_flight[ck] >= limits[ck]:
                            continue
                    return row, max(passes.get(t, 0.0), vtime), trow["weight"]
                if len(cand) < SCAN_LIMIT:
                    break  # the whole queue was examined: nothing here is eligible
                after = (cand[-1]["priority"], cand[-1]["id"])
        return None

    def _lease(self, row: Any, wk: str, now: float, eff: float, weight: float) -> None:
        cur = self.db.execute(
            "UPDATE tasks SET state='leased', attempt=attempt+1, lease_owner=?, lease_expires=?, started_at=? WHERE id=? AND state='queued'",
            (wk, now + row["heartbeat_timeout"], now, row["id"]))
        assert cur.rowcount == 1
        self.db.execute("INSERT INTO sched_state(tenant,pass) VALUES (?,?) ON CONFLICT(tenant) DO UPDATE SET pass=excluded.pass",
                        (row["tenant"], eff + row["cost"] / weight))
        self.db.execute("UPDATE sched_global SET vtime=MAX(vtime,?) WHERE id=1", (eff,))
        self.e.metrics.inc("fabric_tasks_dispatched_total", tenant=row["tenant"])
        self.e.metrics.observe("fabric_dispatch_wait_seconds", max(0.0, now - row["available_at"]))
        self.e.fault("after_lease")

    @staticmethod
    def _task_dict(r: Any) -> dict[str, Any]:
        return {
            "task_id": r["id"], "tenant": r["tenant"], "execution_id": r["exec_id"], "key": r["key"],
            "activity": r["activity"], "input": loads(r["input"]), "attempt": r["attempt"],
            "max_attempts": r["max_attempts"], "queue": r["queue"], "priority": r["priority"],
            "idempotency_key": f"{r['tenant']}/{r['exec_id']}/{r['key']}",
            "heartbeat_timeout": r["heartbeat_timeout"], "start_to_close": r["start_to_close"],
            "lease_expires": r["lease_expires"], "cancel_requested": bool(r["cancel_requested"]),
            "heartbeat_details": loads(r["heartbeat_details"]),
        }

    # ---- worker reports ---------------------------------------------------------------------
    def _owned(self, tenant: str | None, wk: str, task_id: int, attempt: int, *, allow_done: bool = False) -> Any:
        row = self.db.one("SELECT * FROM tasks WHERE id=?", (task_id,))
        if row is None or (tenant is not None and row["tenant"] != tenant):
            raise NotFound(f"task {task_id} not found")
        if row["attempt"] != attempt or row["lease_owner"] != wk:
            raise StaleLease(f"task {task_id} attempt {attempt} is no longer held by this worker")
        if row["state"] == "leased" or (allow_done and row["state"] == "done"):
            return row
        raise StaleLease(f"task {task_id} is {row['state']}")

    def heartbeat(self, tenant: str | None, worker_id: str, task_id: int, attempt: int, details: Any = None) -> dict[str, Any]:
        check_json(details, what="heartbeat details", max_bytes=65_536)
        with self.db.tx():
            row = self._owned(tenant, worker_key(tenant, worker_id), task_id, attempt)
            now = self.e.clock.now()
            self.db.execute("UPDATE tasks SET lease_expires=?, heartbeat_details=COALESCE(?,heartbeat_details) WHERE id=?",
                            (now + row["heartbeat_timeout"], None if details is None else dumps(details), task_id))
            self.db.execute("UPDATE workers SET last_seen=? WHERE tenant=? AND id=?", (now, tenant or SHARED, worker_id))
            return {"cancel_requested": bool(row["cancel_requested"]), "lease_expires": now + row["heartbeat_timeout"]}

    def complete(self, tenant: str | None, worker_id: str, task_id: int, attempt: int, result: Any) -> dict[str, Any]:
        check_json(result, what="activity result", max_bytes=self.e.config.max_payload_bytes)
        with self.db.tx():
            row = self._owned(tenant, worker_key(tenant, worker_id), task_id, attempt, allow_done=True)
            if row["state"] == "done":
                return {"accepted": True, "duplicate": True}
            self.db.execute("UPDATE tasks SET state='done', lease_expires=NULL WHERE id=?", (task_id,))
            self.e._append(row["tenant"], row["exec_id"], ev.ACTIVITY_COMPLETED,
                           {"key": row["key"], "result": result, "attempt": attempt})
            self.e.metrics.inc("fabric_activities_completed_total")
            self.e.fault("after_activity_completed")
            self.e._decide(row["tenant"], row["exec_id"])
        return {"accepted": True, "duplicate": False}

    def fail(self, tenant: str | None, worker_id: str, task_id: int, attempt: int, error: dict[str, Any],
             *, cancelled: bool = False) -> dict[str, Any]:
        if not isinstance(error, dict):
            raise ValidationFailed("error must be an object with type and message")
        err = {"type": str(error.get("type", "ActivityError"))[:200], "message": str(error.get("message", ""))[:4000]}
        if error.get("non_retryable"):
            err["non_retryable"] = True
        if "details" in error:
            check_json(error["details"], what="error details", max_bytes=65_536)
            err["details"] = error["details"]
        with self.db.tx():
            row = self._owned(tenant, worker_key(tenant, worker_id), task_id, attempt)
            if cancelled:
                self.db.execute("UPDATE tasks SET state='cancelled', lease_expires=NULL WHERE id=?", (task_id,))
                self.e._append(row["tenant"], row["exec_id"], ev.ACTIVITY_CANCELLED, {"key": row["key"]})
                self.e._decide(row["tenant"], row["exec_id"])
                return {"accepted": True, "retry": False}
            retrying = self.attempt_failed(row, err)
        return {"accepted": True, "retry": retrying}

    def release(self, tenant: str | None, worker_id: str, task_id: int, attempt: int) -> None:
        """Give a leased task back unprocessed (graceful shutdown); the attempt is not consumed."""
        with self.db.tx():
            row = self._owned(tenant, worker_key(tenant, worker_id), task_id, attempt)
            self.db.execute("UPDATE tasks SET state='queued', attempt=attempt-1, lease_owner=NULL, lease_expires=NULL, "
                            "started_at=NULL, available_at=? WHERE id=?", (self.e.clock.now(), row["id"]))

    def attempt_failed(self, row: Any, err: dict[str, Any], *, kind: str = "error", immediate: bool = False) -> bool:
        """Record a failed attempt: retry with backoff or resolve the activity. Returns True if retrying."""
        now = self.e.clock.now()
        tenant, eid, key = row["tenant"], row["exec_id"], row["key"]
        policy = RetryPolicy.from_dict(loads(row["retry"]))
        attempt = row["attempt"]
        if row["cancel_requested"]:
            self.db.execute("UPDATE tasks SET state='cancelled', lease_expires=NULL WHERE id=?", (row["id"],))
            self.e._append(tenant, eid, ev.ACTIVITY_CANCELLED, {"key": key})
            self.e._decide(tenant, eid)
            return False
        delay = 0.0 if immediate else policy.delay(attempt, seed=f"{tenant}/{eid}/{key}")
        deadline = row["schedule_deadline"]
        can_retry = (attempt < row["max_attempts"] and policy.retryable(err.get("type")) and not err.get("non_retryable")
                     and (deadline is None or now + delay < deadline))
        self.e.metrics.inc("fabric_task_attempt_failures_total", reason=kind)
        if can_retry:
            self.db.execute("UPDATE tasks SET state='queued', available_at=?, lease_owner=NULL, lease_expires=NULL, "
                            "started_at=NULL, last_error=? WHERE id=?", (now + delay, dumps(err), row["id"]))
            self.e._append(tenant, eid, ev.ACTIVITY_ATTEMPT_FAILED,
                           {"key": key, "attempt": attempt, "error": err, "retry_at": now + delay})
            return True
        self.db.execute("UPDATE tasks SET state='failed', lease_expires=NULL, last_error=? WHERE id=?", (dumps(err), row["id"]))
        if kind in ("heartbeat", "start_to_close"):
            self.e._append(tenant, eid, ev.ACTIVITY_TIMED_OUT, {"key": key, "kind": kind, "attempt": attempt, "last_error": err})
        else:
            self.e._append(tenant, eid, ev.ACTIVITY_FAILED, {"key": key, "error": err, "attempt": attempt})
        self.e._decide(tenant, eid)
        return False

    # ---- engine-side helpers ----------------------------------------------------------------------
    def request_cancel(self, tenant: str, eid: str, key: str, followups: list[tuple[str, dict[str, Any]]]) -> None:
        row = self.db.one("SELECT id,state FROM tasks WHERE tenant=? AND exec_id=? AND key=?", (tenant, eid, key))
        if row is None:
            return
        if row["state"] == "queued":
            self.db.execute("UPDATE tasks SET state='cancelled' WHERE id=?", (row["id"],))
            followups.append((ev.ACTIVITY_CANCELLED, {"key": key}))
        elif row["state"] == "leased":
            self.db.execute("UPDATE tasks SET cancel_requested=1 WHERE id=?", (row["id"],))

    def cancel_all(self, tenant: str, eid: str) -> None:
        self.db.execute("UPDATE tasks SET state='cancelled', lease_expires=NULL WHERE tenant=? AND exec_id=? AND state IN ('queued','leased')",
                        (tenant, eid))

    def expire(self, now: float, limit: int) -> dict[str, int]:
        out = {"leases": 0, "timeouts": 0}
        for r in self.db.query("SELECT id FROM tasks WHERE state='leased' AND lease_expires<=? ORDER BY lease_expires LIMIT ?", (now, limit)):
            with self.e.isolate("lease_expiry"), self.db.tx():
                row = self.db.one("SELECT * FROM tasks WHERE id=? AND state='leased' AND lease_expires<=?", (r["id"], now))
                if row:
                    self.e.metrics.inc("fabric_lease_expirations_total")
                    self.attempt_failed(row, {"type": "LeaseExpired", "message": "worker stopped heartbeating"},
                                        kind="heartbeat", immediate=True)
                    out["leases"] += 1
        for r in self.db.query("SELECT id FROM tasks WHERE state='leased' AND start_to_close IS NOT NULL AND started_at+start_to_close<=? LIMIT ?", (now, limit)):
            with self.e.isolate("start_to_close"), self.db.tx():
                row = self.db.one("SELECT * FROM tasks WHERE id=? AND state='leased' AND start_to_close IS NOT NULL AND started_at+start_to_close<=?", (r["id"], now))
                if row:
                    self.attempt_failed(row, {"type": "TimeoutError", "message": "start_to_close exceeded"}, kind="start_to_close")
                    out["timeouts"] += 1
        for r in self.db.query("SELECT id FROM tasks WHERE state IN ('queued','leased') AND schedule_deadline IS NOT NULL AND schedule_deadline<=? LIMIT ?", (now, limit)):
            with self.e.isolate("schedule_to_close"), self.db.tx():
                row = self.db.one("SELECT * FROM tasks WHERE id=? AND state IN ('queued','leased') AND schedule_deadline<=?", (r["id"], now))
                if row:
                    self.db.execute("UPDATE tasks SET state='failed', lease_expires=NULL WHERE id=?", (row["id"],))
                    self.e._append(row["tenant"], row["exec_id"], ev.ACTIVITY_TIMED_OUT,
                                   {"key": row["key"], "kind": "schedule_to_close", "attempt": row["attempt"]})
                    self.e._decide(row["tenant"], row["exec_id"])
                    out["timeouts"] += 1
        return out
