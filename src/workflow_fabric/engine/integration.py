"""Webhook ingestion, event triggers and idempotent delivery."""

from __future__ import annotations

import hashlib
import json
import secrets as _secrets
from typing import Any

from ..core import signing
from ..core.expr import compile_expr, compile_template
from ..errors import Conflict, ExpressionError, FabricError, NotFound, Unauthorized, ValidationFailed
from ..util import check_json, dumps, loads
from .service import ID_RE, RESERVED_SIGNAL_PREFIX, Engine

MAX_WEBHOOK_BYTES = 262_144


class Integration:
    def __init__(self, engine: Engine):
        self.e = engine
        self.db = engine.db

    # ---- webhooks --------------------------------------------------------------------
    def create_hook(self, tenant: str, hook_id: str, action: dict[str, Any], secret: str | None = None) -> dict[str, Any]:
        if not ID_RE.match(hook_id):
            raise ValidationFailed("hook id must match " + ID_RE.pattern)
        self._check_action(action)
        secret = secret or _secrets.token_urlsafe(32)
        if len(secret) < 16:
            raise ValidationFailed("webhook secret must be at least 16 characters")
        with self.db.tx():
            self.e._tenant_row(tenant)
            if self.db.one("SELECT 1 FROM hooks WHERE tenant=? AND id=?", (tenant, hook_id)):
                raise Conflict(f"hook {hook_id!r} already exists")
            self.db.execute("INSERT INTO hooks(tenant,id,secrets,action,created_at) VALUES (?,?,?,?,?)",
                            (tenant, hook_id, dumps([secret]), dumps(action), self.e.clock.now()))
        return {"id": hook_id, "secret": secret, "url_path": f"/v1/hooks/{tenant}/{hook_id}"}

    def rotate_secret(self, tenant: str, hook_id: str) -> dict[str, Any]:
        """New secret becomes primary; the previous one stays valid until the next rotation."""
        with self.db.tx():
            row = self._hook(tenant, hook_id)
            new = _secrets.token_urlsafe(32)
            self.db.execute("UPDATE hooks SET secrets=? WHERE tenant=? AND id=?", (dumps([new, loads(row["secrets"])[0]]), tenant, hook_id))
        return {"id": hook_id, "secret": new}

    def list_hooks(self, tenant: str) -> list[dict[str, Any]]:
        return [{"id": r["id"], "action": loads(r["action"]), "created_at": r["created_at"]}
                for r in self.db.query("SELECT * FROM hooks WHERE tenant=? ORDER BY id", (tenant,))]

    def delete_hook(self, tenant: str, hook_id: str) -> None:
        with self.db.tx():
            if self.db.execute("DELETE FROM hooks WHERE tenant=? AND id=?", (tenant, hook_id)).rowcount == 0:
                raise NotFound(f"hook {hook_id!r} not found")

    def _hook(self, tenant: str, hook_id: str) -> Any:
        row = self.db.one("SELECT * FROM hooks WHERE tenant=? AND id=?", (tenant, hook_id))
        if row is None:
            raise NotFound(f"hook {hook_id!r} not found")
        return row

    @staticmethod
    def _check_action(action: Any) -> None:
        if not isinstance(action, dict) or action.get("type") not in ("start", "signal"):
            raise ValidationFailed("action.type must be 'start' or 'signal'")
        names = {"payload", "headers"}
        try:
            if action["type"] == "start":
                if not isinstance(action.get("workflow"), str):
                    raise ValidationFailed("start action needs a workflow name")
                compile_template(action.get("input"), names)
            else:
                if not isinstance(action.get("signal"), str):
                    raise ValidationFailed("signal action needs a signal name")
                if action["signal"].startswith(RESERVED_SIGNAL_PREFIX):
                    raise ValidationFailed(f"signal names starting with {RESERVED_SIGNAL_PREFIX!r} are reserved for the approvals API")
                compile_template(action.get("execution_id"), names)
                compile_template(action.get("payload"), names)
        except ExpressionError as e:
            raise ValidationFailed(f"invalid action expression: {e.message}") from None

    def ingest_webhook(self, tenant: str, hook_id: str, body: bytes, headers: dict[str, str]) -> dict[str, Any]:
        """Verify, deduplicate and act on one webhook delivery.

        Unknown hook, bad signature and stale timestamp are indistinguishable to the caller.
        """
        if len(body) > MAX_WEBHOOK_BYTES:
            raise ValidationFailed("webhook body too large")
        h = {k.lower(): v for k, v in headers.items()}
        row = self.db.one("SELECT * FROM hooks WHERE tenant=? AND id=?", (tenant, hook_id))
        secrets_ = loads(row["secrets"]) if row else ["x" * 32]  # dummy work for unknown hooks
        ok = signing.verify(secrets_, h.get("x-fabric-signature"), body, self.e.clock.now())
        if row is None or not ok:
            self.e.metrics.inc("fabric_webhook_rejected_total")
            raise Unauthorized("invalid webhook signature")
        try:
            payload = json.loads(body.decode("utf-8")) if body else None
            check_json(payload, what="webhook payload")
        except (ValueError, UnicodeDecodeError):
            raise ValidationFailed("webhook body must be JSON") from None
        event_id = h.get("x-fabric-event-id") or hashlib.sha256(body).hexdigest()
        if len(event_id) > 200:
            raise ValidationFailed("event id too long")
        action = loads(row["action"])
        scope = {"payload": payload, "headers": h}
        with self.db.tx():
            cur = self.db.execute("INSERT OR IGNORE INTO event_deliveries(tenant,source,event_id,received_at) VALUES (?,?,?,?)",
                                  (tenant, f"hook:{hook_id}", event_id, self.e.clock.now()))
            if cur.rowcount == 0:
                self.e.metrics.inc("fabric_webhook_duplicates_total")
                return {"accepted": True, "duplicate": True}
            try:
                if action["type"] == "start":
                    inp = compile_template(action.get("input"), {"payload", "headers"}).render(scope)
                    eid = f"hook:{hook_id}:{event_id}"[:200]
                    ex = self.e.start_execution(tenant, action["workflow"], inp, version=action.get("version"), execution_id=eid)
                    out = {"accepted": True, "duplicate": False, "execution_id": ex["id"]}
                else:
                    target = compile_template(action["execution_id"], {"payload", "headers"}).render(scope)
                    sp = compile_template(action.get("payload"), {"payload", "headers"}).render(scope)
                    self.e.signal(tenant, str(target), action["signal"], sp, dedupe_id=f"hook:{hook_id}:{event_id}")
                    out = {"accepted": True, "duplicate": False, "execution_id": str(target)}
            except ExpressionError as exc:
                raise ValidationFailed(f"webhook mapping failed: {exc.message}") from None
        self.e.metrics.inc("fabric_webhook_accepted_total")
        return out

    # ---- event triggers -------------------------------------------------------------------
    def create_trigger(self, tenant: str, trigger_id: str, event_type: str, workflow: str, input: Any = None,
                       *, filter: str | None = None, version: int | None = None) -> dict[str, Any]:
        if not ID_RE.match(trigger_id):
            raise ValidationFailed("trigger id must match " + ID_RE.pattern)
        if not (isinstance(event_type, str) and 1 <= len(event_type) <= 200):
            raise ValidationFailed("event_type required")
        try:
            compile_template(input, {"event"})
            if filter is not None:
                compile_expr(filter, {"event"})
        except ExpressionError as e:
            raise ValidationFailed(f"invalid trigger expression: {e.message}") from None
        with self.db.tx():
            self.e._tenant_row(tenant)
            self.e.registry.resolve(tenant, workflow, version)
            if self.db.one("SELECT 1 FROM triggers WHERE tenant=? AND id=?", (tenant, trigger_id)):
                raise Conflict(f"trigger {trigger_id!r} already exists")
            self.db.execute("INSERT INTO triggers(tenant,id,event_type,filter,workflow,version,input,created_at) VALUES (?,?,?,?,?,?,?,?)",
                            (tenant, trigger_id, event_type, filter, workflow, version, dumps(input), self.e.clock.now()))
        return {"id": trigger_id, "event_type": event_type, "workflow": workflow}

    def list_triggers(self, tenant: str) -> list[dict[str, Any]]:
        return [{"id": r["id"], "event_type": r["event_type"], "workflow": r["workflow"], "filter": r["filter"],
                 "version": r["version"], "input": loads(r["input"])}
                for r in self.db.query("SELECT * FROM triggers WHERE tenant=? ORDER BY id", (tenant,))]

    def delete_trigger(self, tenant: str, trigger_id: str) -> None:
        with self.db.tx():
            if self.db.execute("DELETE FROM triggers WHERE tenant=? AND id=?", (tenant, trigger_id)).rowcount == 0:
                raise NotFound(f"trigger {trigger_id!r} not found")

    def publish_event(self, tenant: str, event_id: str, type_: str, data: Any = None) -> dict[str, Any]:
        """Deliver an event to matching triggers exactly once per event id."""
        if not (isinstance(event_id, str) and ID_RE.match(event_id)):
            raise ValidationFailed("event id must match " + ID_RE.pattern)
        if not (isinstance(type_, str) and 1 <= len(type_) <= 200):
            raise ValidationFailed("event type required")
        check_json(data, what="event data")
        event = {"id": event_id, "type": type_, "data": data}
        started: list[str] = []
        with self.db.tx():
            self.e._tenant_row(tenant)
            cur = self.db.execute("INSERT OR IGNORE INTO event_deliveries(tenant,source,event_id,received_at) VALUES (?,?,?,?)",
                                  (tenant, "events", event_id, self.e.clock.now()))
            if cur.rowcount == 0:
                return {"duplicate": True, "started": []}
            for t in self.db.query("SELECT * FROM triggers WHERE tenant=? ORDER BY id", (tenant,)):
                pat = t["event_type"]
                if not (pat == type_ or (pat.endswith("*") and type_.startswith(pat[:-1]))):
                    continue
                try:
                    if t["filter"] and not compile_expr(t["filter"], {"event"}).evaluate({"event": event}):
                        continue
                    inp = compile_template(loads(t["input"]), {"event"}).render({"event": event})
                    ex = self.e.start_execution(tenant, t["workflow"], inp, version=t["version"],
                                                execution_id=f"trg:{t['id']}:{event_id}"[:200])
                    started.append(ex["id"])
                except (ExpressionError, FabricError) as exc:
                    self.e.metrics.inc("fabric_trigger_errors_total", reason=getattr(exc, "code", "error"))
        return {"duplicate": False, "started": started}

