"""The `/v1` HTTP API: one function per endpoint, registered on a router.

Handlers take `(req, app)` and return a JSON-able value, a `(status, value)`
pair or a `Response`. They do no authentication or tenant resolution: the
dispatcher in `app.py` has already checked the token, the permission the route
declares and the tenant. Input types are checked here; semantic validation
belongs to the engine.
"""

from __future__ import annotations

import os
import re
import time
from typing import TYPE_CHECKING, Any

from ..core.definition import Definition
from ..errors import Conflict, DefinitionError, FabricError, ValidationFailed
from . import auth
from .http import Request, Response, Router, TooManyRequests, field_of, int_param

if TYPE_CHECKING:
    from .app import App

MAX_LONG_POLL = 25.0
BACKUP_NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,99}$")


def _int(v: Any, name: str) -> int:
    if isinstance(v, bool) or not isinstance(v, int):
        raise ValidationFailed(f"{name} must be an integer")
    return v


def _task_id(req: Request) -> int:
    try:
        return int(req.params["task_id"])
    except ValueError:
        raise ValidationFailed("task id must be an integer") from None


def register(router: Router, app: "App") -> None:
    e, integ, sched, tokens = app.engine, app.integration, app.schedules, app.tokens
    R = router.add
    P = auth

    # ---- probes and identity ----------------------------------------------------------------
    R("GET", "/healthz", lambda r, a: {"status": "ok"}, scope="public")
    R("GET", "/readyz", lambda r, a: a.readiness(), scope="public")
    R("GET", "/metrics", lambda r, a: Response(raw=a.render_metrics().encode(), content_type="text/plain; version=0.0.4"),
      perm=P.METRICS, scope="any")
    R("GET", "/v1/whoami", lambda r, a: {"token_id": r.principal.token_id, "name": r.principal.name, "tenant": r.principal.tenant,
                                          "roles": sorted(r.principal.roles), "permissions": sorted(r.principal.perms)},
      scope="any")

    # ---- platform administration ---------------------------------------------------------------
    def tenant_create(r: Request, a: "App") -> Any:
        b = r.obj()
        t = e.create_tenant(field_of(b, "id", str), field_of(b, "name", str, None, nullable=True),
                            field_of(b, "weight", (int, float), 1.0), field_of(b, "quotas", dict, None, nullable=True))
        return 201, t

    def tenant_update(r: Request, a: "App") -> Any:
        b = r.obj()
        return e.update_tenant(r.params["id"], weight=field_of(b, "weight", (int, float), None, nullable=True),
                               quotas=field_of(b, "quotas", dict, None, nullable=True),
                               disabled=field_of(b, "disabled", bool, None, nullable=True))

    R("POST", "/v1/admin/tenants", tenant_create, perm=P.PLATFORM, scope="platform", audit="tenant.create")
    R("GET", "/v1/admin/tenants", lambda r, a: {"tenants": e.list_tenants()}, perm=P.PLATFORM, scope="platform")
    R("GET", "/v1/admin/tenants/{id}", lambda r, a: e.get_tenant(r.params["id"]), perm=P.PLATFORM, scope="platform")
    R("PATCH", "/v1/admin/tenants/{id}", tenant_update, perm=P.PLATFORM, scope="platform", audit="tenant.update")

    def token_create_platform(r: Request, a: "App") -> Any:
        b = r.obj()
        t = tokens.create(tenant=field_of(b, "tenant", str, None, nullable=True), roles=field_of(b, "roles", list),
                          name=field_of(b, "name", str), ttl=field_of(b, "ttl", (int, float), None, nullable=True))
        r.extra["audit_target"] = t["id"]
        return 201, t

    R("POST", "/v1/admin/tokens", token_create_platform, perm=P.PLATFORM, scope="platform", audit="token.create")
    R("GET", "/v1/admin/tokens", lambda r, a: {"tokens": tokens.list(all_tenants=True)}, perm=P.PLATFORM, scope="platform")

    def token_revoke_platform(r: Request, a: "App") -> Any:
        tokens.revoke(r.params["id"], None, any_tenant=True)
        return {"revoked": True}

    R("DELETE", "/v1/admin/tokens/{id}", token_revoke_platform, perm=P.PLATFORM, scope="platform", audit="token.revoke")
    R("GET", "/v1/admin/audit", lambda r, a: {"entries": tokens.audit_log(
        None, limit=int_param(r.query, "limit", 100, 1, 1000), after=int_param(r.query, "after", 0, 0, 2**62), all_tenants=True)},
      perm=P.PLATFORM, scope="platform")
    R("GET", "/v1/admin/integrity", lambda r, a: {"problems": e.check_integrity(), "database": e.db.integrity_check()},
      perm=P.PLATFORM, scope="platform")
    R("GET", "/v1/admin/stats", lambda r, a: e.stats(), perm=P.PLATFORM, scope="platform")

    def backup(r: Request, a: "App") -> Any:
        if not a.cfg.backup_dir:
            raise Conflict("backups are not configured (start the server with --backup-dir)")
        name = field_of(r.obj(), "name", str)
        if not BACKUP_NAME_RE.match(name) or name.endswith(".lock"):
            raise ValidationFailed("backup name must match " + BACKUP_NAME_RE.pattern)
        dest = os.path.join(a.cfg.backup_dir, name if name.endswith(".db") else name + ".db")
        if os.path.exists(dest):
            raise Conflict("a backup with this name already exists")
        e.db.backup(dest)  # not inside the audit transaction: a backup cannot run in one
        tokens.audit(tenant=None, actor=r.principal.token_id, action="backup.create", target=name, request_id=r.request_id)
        return 201, {"path": dest, "bytes": os.path.getsize(dest)}

    R("POST", "/v1/admin/backup", backup, perm=P.PLATFORM, scope="platform")

    # ---- tenant tokens and audit ------------------------------------------------------------------
    def token_create_tenant(r: Request, a: "App") -> Any:
        b = r.obj()
        t = tokens.create(tenant=r.tenant, roles=field_of(b, "roles", list), name=field_of(b, "name", str),
                          ttl=field_of(b, "ttl", (int, float), None, nullable=True))
        r.extra["audit_target"] = t["id"]
        return 201, t

    R("POST", "/v1/tokens", token_create_tenant, perm=P.MANAGE, audit="token.create")
    R("GET", "/v1/tokens", lambda r, a: {"tokens": tokens.list(r.tenant)}, perm=P.MANAGE)
    R("DELETE", "/v1/tokens/{id}", lambda r, a: (tokens.revoke(r.params["id"], r.tenant), {"revoked": True})[1],
      perm=P.MANAGE, audit="token.revoke")
    R("GET", "/v1/audit", lambda r, a: {"entries": tokens.audit_log(
        r.tenant, limit=int_param(r.query, "limit", 100, 1, 1000), after=int_param(r.query, "after", 0, 0, 2**62))}, perm=P.MANAGE)

    # ---- definitions -----------------------------------------------------------------------------------
    R("POST", "/v1/definitions", lambda r, a: (201, e.put_definition(r.tenant, r.obj())), perm=P.DEFINE, audit="definition.put")
    R("GET", "/v1/definitions", lambda r, a: {"definitions": e.list_definitions(r.tenant)}, perm=P.READ)

    def definition_validate(r: Request, a: "App") -> Any:
        try:
            d = Definition.from_dict(r.obj())
        except DefinitionError as exc:
            return {"valid": False, "problems": exc.problems}
        return {"valid": True, "name": d.name, "version": d.version, "levels": d.levels()}

    R("POST", "/v1/definitions/validate", definition_validate, perm=P.READ)
    def definition_compare(r: Request, a: "App") -> Any:
        b = r.obj()
        return e.compare_definitions(field_of(b, "old", dict), field_of(b, "new", dict))

    R("POST", "/v1/definitions/compare", definition_compare, perm=P.READ)
    R("GET", "/v1/definitions/{name}", lambda r, a: e.get_definition(
        r.tenant, r.params["name"], int_param(r.query, "version", 0, 0, 2**31) or None), perm=P.READ)

    def definition_status(r: Request, a: "App") -> Any:
        try:
            version = int(r.params["version"])
        except ValueError:
            raise ValidationFailed("version must be an integer") from None
        e.set_definition_status(r.tenant, r.params["name"], version, field_of(r.obj(), "status", str))
        return {"updated": True}

    R("POST", "/v1/definitions/{name}/versions/{version}/status", definition_status, perm=P.DEFINE, audit="definition.status")

    # ---- executions ---------------------------------------------------------------------------------------
    def start(r: Request, a: "App") -> Any:
        b = r.obj()
        out = e.start_execution(
            r.tenant, field_of(b, "workflow", str), b.get("input"),
            version=field_of(b, "version", int, None, nullable=True),
            execution_id=field_of(b, "execution_id", str, None, nullable=True),
            task_queue=field_of(b, "task_queue", str, "default"), priority=field_of(b, "priority", int, 0),
            timeout=field_of(b, "timeout", (int, float), None, nullable=True),
            trace_id=field_of(b, "trace_id", str, r.request_id))
        return (200 if out["already_started"] else 201), out

    def list_exec(r: Request, a: "App") -> Any:
        q = r.query
        return e.list_executions(r.tenant, status=q.get("status"), workflow=q.get("workflow"),
                                 limit=int_param(q, "limit", 50, 1, 500), cursor=q.get("cursor"))

    R("POST", "/v1/executions", start, perm=P.EXECUTE)
    R("GET", "/v1/executions", list_exec, perm=P.READ)
    R("GET", "/v1/executions/{id}", lambda r, a: e.describe(r.tenant, r.params["id"]), perm=P.READ)
    R("GET", "/v1/executions/{id}/history", lambda r, a: e.history(
        r.tenant, r.params["id"], int_param(r.query, "after", 0, 0, 2**62), int_param(r.query, "limit", 1000, 1, 5000)), perm=P.READ)

    def signal(r: Request, a: "App") -> Any:
        b = r.obj()
        return e.signal(r.tenant, r.params["id"], field_of(b, "name", str), b.get("payload"),
                        field_of(b, "dedupe_id", str, None, nullable=True))

    R("POST", "/v1/executions/{id}/signal", signal, perm=P.EXECUTE)
    R("POST", "/v1/executions/{id}/cancel", lambda r, a: e.cancel(
        r.tenant, r.params["id"], field_of(r.obj(False), "reason", str, "")), perm=P.EXECUTE, audit="execution.cancel")
    R("POST", "/v1/executions/{id}/pause", lambda r, a: e.pause(r.tenant, r.params["id"]), perm=P.EXECUTE, audit="execution.pause")
    R("POST", "/v1/executions/{id}/resume", lambda r, a: e.resume(r.tenant, r.params["id"]), perm=P.EXECUTE, audit="execution.resume")
    R("POST", "/v1/executions/{id}/terminate", lambda r, a: e.terminate(
        r.tenant, r.params["id"], field_of(r.obj(False), "reason", str, "")), perm=P.MANAGE, audit="execution.terminate")
    R("POST", "/v1/executions/{id}/redecide", lambda r, a: e.redecide(r.tenant, r.params["id"]), perm=P.MANAGE, audit="execution.redecide")

    def migrate(r: Request, a: "App") -> Any:
        b = r.obj()
        return e.migrate(r.tenant, r.params["id"], field_of(b, "to_version", int), dry_run=field_of(b, "dry_run", bool, False))

    R("POST", "/v1/executions/{id}/migrate", migrate, perm=P.MANAGE, audit="execution.migrate")

    # ---- approvals -------------------------------------------------------------------------------------------
    R("GET", "/v1/approvals", lambda r, a: {"approvals": e.list_approvals(r.tenant)}, perm=P.READ)

    def decide(r: Request, a: "App") -> Any:
        b = r.obj()
        roles = set(r.principal.roles) | ({"tenant_admin"} if r.principal.is_platform else set())
        out = e.decide_approval(r.tenant, r.params["id"], r.params["step"], field_of(b, "decision", str),
                                f"{r.principal.name}", field_of(b, "comment", str, None, nullable=True), roles)
        r.extra["audit_target"] = f"{r.params['id']}/{r.params['step']}"
        return out

    R("POST", "/v1/executions/{id}/approvals/{step}", decide, perm=P.APPROVE, audit="approval.decide")

    # ---- schedules -----------------------------------------------------------------------------------------------
    def sched_create(r: Request, a: "App") -> Any:
        b = r.obj()
        return 201, sched.create(r.tenant, field_of(b, "id", str), field_of(b, "workflow", str), b.get("input"),
                                 cron=field_of(b, "cron", str, None, nullable=True),
                                 every=field_of(b, "every", (int, float), None, nullable=True),
                                 version=field_of(b, "version", int, None, nullable=True),
                                 overlap=field_of(b, "overlap", str, "skip"))

    R("POST", "/v1/schedules", sched_create, perm=P.MANAGE, audit="schedule.create")
    R("GET", "/v1/schedules", lambda r, a: {"schedules": sched.list(r.tenant)}, perm=P.READ)
    R("GET", "/v1/schedules/{id}", lambda r, a: sched.get(r.tenant, r.params["id"]), perm=P.READ)
    R("DELETE", "/v1/schedules/{id}", lambda r, a: (sched.delete(r.tenant, r.params["id"]), {"deleted": True})[1],
      perm=P.MANAGE, audit="schedule.delete")
    R("POST", "/v1/schedules/{id}/pause", lambda r, a: sched.set_paused(r.tenant, r.params["id"], True), perm=P.MANAGE, audit="schedule.pause")
    R("POST", "/v1/schedules/{id}/resume", lambda r, a: sched.set_paused(r.tenant, r.params["id"], False), perm=P.MANAGE, audit="schedule.resume")

    # ---- webhooks and event triggers ------------------------------------------------------------------------------------
    def hook_create(r: Request, a: "App") -> Any:
        b = r.obj()
        return 201, integ.create_hook(r.tenant, field_of(b, "id", str), field_of(b, "action", dict),
                                      field_of(b, "secret", str, None, nullable=True))

    R("POST", "/v1/webhooks", hook_create, perm=P.MANAGE, audit="webhook.create")
    R("GET", "/v1/webhooks", lambda r, a: {"webhooks": integ.list_hooks(r.tenant)}, perm=P.MANAGE)
    R("DELETE", "/v1/webhooks/{id}", lambda r, a: (integ.delete_hook(r.tenant, r.params["id"]), {"deleted": True})[1],
      perm=P.MANAGE, audit="webhook.delete")
    R("POST", "/v1/webhooks/{id}/rotate", lambda r, a: integ.rotate_secret(r.tenant, r.params["id"]), perm=P.MANAGE, audit="webhook.rotate")

    def ingest(r: Request, a: "App") -> Any:
        wait = a.limiter.blocked(r.remote)
        if wait:
            raise TooManyRequests("too many rejected requests", wait)
        try:
            return integ.ingest_webhook(r.params["tenant"], r.params["hook_id"], r.body, r.headers)
        except FabricError as exc:
            if exc.status == 401:
                a.limiter.fail(r.remote)
            raise

    R("POST", "/v1/hooks/{tenant}/{hook_id}", ingest, scope="public", raw_body=True, max_body=262_144)

    def trig_create(r: Request, a: "App") -> Any:
        b = r.obj()
        return 201, integ.create_trigger(r.tenant, field_of(b, "id", str), field_of(b, "event_type", str), field_of(b, "workflow", str),
                                         b.get("input"), filter=field_of(b, "filter", str, None, nullable=True),
                                         version=field_of(b, "version", int, None, nullable=True))

    R("POST", "/v1/triggers", trig_create, perm=P.MANAGE, audit="trigger.create")
    R("GET", "/v1/triggers", lambda r, a: {"triggers": integ.list_triggers(r.tenant)}, perm=P.READ)
    R("DELETE", "/v1/triggers/{id}", lambda r, a: (integ.delete_trigger(r.tenant, r.params["id"]), {"deleted": True})[1],
      perm=P.MANAGE, audit="trigger.delete")
    def publish(r: Request, a: "App") -> Any:
        b = r.obj()
        return integ.publish_event(r.tenant, field_of(b, "id", str), field_of(b, "type", str), b.get("data"))

    R("POST", "/v1/events", publish, perm=P.EXECUTE)

    # ---- queues and limits --------------------------------------------------------------------------------------------------
    R("GET", "/v1/queues", lambda r, a: {"queues": e.tasks.queue_stats(r.tenant)}, perm=P.READ)
    R("POST", "/v1/queues/{queue}/pause", lambda r, a: (e.tasks.set_queue_paused(r.tenant, r.params["queue"], True), {"paused": True})[1],
      perm=P.MANAGE, audit="queue.pause")
    R("POST", "/v1/queues/{queue}/resume", lambda r, a: (e.tasks.set_queue_paused(r.tenant, r.params["queue"], False), {"paused": False})[1],
      perm=P.MANAGE, audit="queue.resume")
    R("PUT", "/v1/concurrency/{key}", lambda r, a: (e.tasks.set_concurrency_limit(
        r.tenant, r.params["key"], field_of(r.obj(), "max_concurrent", int)), {"updated": True})[1], perm=P.MANAGE, audit="concurrency.set")
    R("DELETE", "/v1/concurrency/{key}", lambda r, a: (e.tasks.set_concurrency_limit(r.tenant, r.params["key"], None), {"deleted": True})[1],
      perm=P.MANAGE, audit="concurrency.clear")
    R("GET", "/v1/workers", lambda r, a: {"workers": e.tasks.list_workers(r.tenant)}, perm=P.READ)

    # ---- worker protocol ---------------------------------------------------------------------------------------------------------
    def w_register(r: Request, a: "App") -> Any:
        b = r.obj()
        return e.tasks.register_worker(r.tenant, r.params["wid"], field_of(b, "queues", list), field_of(b, "capabilities", list, []),
                                       field_of(b, "slots", int, 1))

    def w_poll(r: Request, a: "App") -> Any:
        b = r.obj(False)
        n = field_of(b, "max_tasks", int, 1)
        wait = min(float(field_of(b, "wait", (int, float), 0.0)), MAX_LONG_POLL)
        end = time.monotonic() + max(0.0, wait)
        while True:
            gen = a.generation()
            tasks = e.tasks.poll(r.tenant, r.params["wid"], n)
            left = end - time.monotonic()
            if tasks or left <= 0 or a.draining:
                return {"tasks": tasks}
            a.wait_for_work(gen, min(left, 0.5))

    def w_deregister(r: Request, a: "App") -> Any:
        return {"released": e.tasks.deregister_worker(r.tenant, r.params["wid"])}

    R("POST", "/v1/workers/{wid}/register", w_register, perm=P.WORKER, scope="worker", wakes=False)
    R("POST", "/v1/workers/{wid}/poll", w_poll, perm=P.WORKER, scope="worker", wakes=False)
    R("DELETE", "/v1/workers/{wid}", w_deregister, perm=P.WORKER, scope="worker")

    def t_heartbeat(r: Request, a: "App") -> Any:
        b = r.obj()
        return e.tasks.heartbeat(r.tenant, field_of(b, "worker_id", str), _task_id(r), field_of(b, "attempt", int), b.get("details"))

    def t_complete(r: Request, a: "App") -> Any:
        b = r.obj()
        return e.tasks.complete(r.tenant, field_of(b, "worker_id", str), _task_id(r), field_of(b, "attempt", int), b.get("result"))

    def t_fail(r: Request, a: "App") -> Any:
        b = r.obj()
        return e.tasks.fail(r.tenant, field_of(b, "worker_id", str), _task_id(r), field_of(b, "attempt", int),
                            field_of(b, "error", dict), cancelled=field_of(b, "cancelled", bool, False))

    def t_release(r: Request, a: "App") -> Any:
        b = r.obj()
        e.tasks.release(r.tenant, field_of(b, "worker_id", str), _task_id(r), field_of(b, "attempt", int))
        return {"released": True}

    R("POST", "/v1/tasks/{task_id}/heartbeat", t_heartbeat, perm=P.WORKER, scope="worker", wakes=False)
    R("POST", "/v1/tasks/{task_id}/complete", t_complete, perm=P.WORKER, scope="worker")
    R("POST", "/v1/tasks/{task_id}/fail", t_fail, perm=P.WORKER, scope="worker")
    R("POST", "/v1/tasks/{task_id}/release", t_release, perm=P.WORKER, scope="worker")
