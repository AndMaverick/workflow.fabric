"""Cron and interval schedules that start workflow executions."""

from __future__ import annotations

from typing import Any

from ..core.cron import parse_cron
from ..errors import Conflict, FabricError, NotFound, ValidationFailed
from ..util import check_json, dumps, loads
from .service import ID_RE, Engine


class Schedules:
    def __init__(self, engine: Engine):
        self.e = engine
        self.db = engine.db
        engine.schedules = self

    def create(self, tenant: str, sid: str, workflow: str, input: Any = None, *, cron: str | None = None,
               every: float | None = None, version: int | None = None, overlap: str = "skip") -> dict[str, Any]:
        if not ID_RE.match(sid):
            raise ValidationFailed("schedule id must match " + ID_RE.pattern)
        if (cron is None) == (every is None):
            raise ValidationFailed("exactly one of cron or every is required")
        if overlap not in ("skip", "allow"):
            raise ValidationFailed("overlap must be skip or allow")
        check_json(input, what="schedule input")
        now = self.e.clock.now()
        if cron is not None:
            nxt = parse_cron(cron).next_after(now)
        else:
            if isinstance(every, bool) or not isinstance(every, (int, float)) or not 1 <= every <= 31_536_000:
                raise ValidationFailed("every must be between 1 second and 1 year")
            nxt = now + every
        with self.db.tx():
            self.e._tenant_row(tenant)
            self.e.registry.resolve(tenant, workflow, version)  # fail early if it cannot run
            if self.db.one("SELECT 1 FROM schedules WHERE tenant=? AND id=?", (tenant, sid)):
                raise Conflict(f"schedule {sid!r} already exists")
            self.db.execute("INSERT INTO schedules(tenant,id,workflow,version,input,cron,every,overlap,next_fire,created_at) VALUES (?,?,?,?,?,?,?,?,?,?)",
                            (tenant, sid, workflow, version, dumps(input), cron, every, overlap, nxt, now))
        return self.get(tenant, sid)

    def get(self, tenant: str, sid: str) -> dict[str, Any]:
        r = self.db.one("SELECT * FROM schedules WHERE tenant=? AND id=?", (tenant, sid))
        if r is None:
            raise NotFound(f"schedule {sid!r} not found")
        return {k: (loads(r[k]) if k == "input" else bool(r[k]) if k == "paused" else r[k]) for k in r.keys() if k != "tenant"}

    def list(self, tenant: str) -> list[dict[str, Any]]:
        return [self.get(tenant, r["id"]) for r in self.db.query("SELECT id FROM schedules WHERE tenant=? ORDER BY id", (tenant,))]

    def delete(self, tenant: str, sid: str) -> None:
        with self.db.tx():
            if self.db.execute("DELETE FROM schedules WHERE tenant=? AND id=?", (tenant, sid)).rowcount == 0:
                raise NotFound(f"schedule {sid!r} not found")

    def set_paused(self, tenant: str, sid: str, paused: bool) -> dict[str, Any]:
        with self.db.tx():
            r = self.db.one("SELECT * FROM schedules WHERE tenant=? AND id=?", (tenant, sid))
            if r is None:
                raise NotFound(f"schedule {sid!r} not found")
            nxt = r["next_fire"]
            if not paused and r["paused"]:  # resuming never replays what was missed while paused
                now = self.e.clock.now()
                nxt = parse_cron(r["cron"]).next_after(now) if r["cron"] else now + r["every"]
            self.db.execute("UPDATE schedules SET paused=?, next_fire=? WHERE tenant=? AND id=?", (int(paused), nxt, tenant, sid))
        return self.get(tenant, sid)

    def fire_due(self, now: float) -> int:
        fired = 0
        for r in self.db.query("SELECT tenant,id FROM schedules WHERE paused=0 AND next_fire<=? ORDER BY next_fire LIMIT ?",
                               (now, self.e.config.tick_batch)):
            with self.e.isolate("schedule"), self.db.tx():
                s = self.db.one("SELECT * FROM schedules WHERE tenant=? AND id=? AND paused=0 AND next_fire<=?", (r["tenant"], r["id"], now))
                if s is None:
                    continue
                fired += self._fire(s, now)
        return fired

    def _fire(self, s: Any, now: float) -> int:
        due = s["next_fire"]
        missed = 0
        if s["cron"]:
            c = parse_cron(s["cron"])
            nxt = c.next_after(due)
            while nxt <= now and missed < 10_000:
                missed += 1
                nxt = c.next_after(nxt)
        else:
            missed = int((now - due) // s["every"])
            nxt = due + (missed + 1) * s["every"]
        eid = f"sched:{s['id']}:{int(due)}"
        started = 0
        skipped = 0
        last = s["last_execution"]
        if s["overlap"] == "skip" and last:
            row = self.e._exec_row(s["tenant"], last)
            if row is not None and row["status"] == "running":
                skipped = 1
        if not skipped:
            try:
                self.e.start_execution(s["tenant"], s["workflow"], loads(s["input"]), version=s["version"], execution_id=eid)
                started = 1
            except FabricError as exc:
                self.e.metrics.inc("fabric_schedule_errors_total", reason=exc.code)
        self.db.execute(
            "UPDATE schedules SET next_fire=?, last_fire=?, last_execution=COALESCE(?,last_execution), fired=fired+?, "
            "missed=missed+?, skipped_overlap=skipped_overlap+? WHERE tenant=? AND id=?",
            (nxt, due, eid if started else None, started, missed, skipped, s["tenant"], s["id"]))
        return started

