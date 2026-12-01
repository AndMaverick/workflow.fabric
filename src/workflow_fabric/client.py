"""Typed HTTP client for the `/v1` API (standard library only).

`FabricClient` also implements the worker SDK's `Transport` protocol with the
same method names, so `Worker(FabricClient(...), "w1")` runs activities against
a remote server. Server errors come back as the same exception classes the
engine raises in process, so code works unchanged against either.

Retries: calls that are safe to repeat (reads, deletes, puts, and writes that
carry their own idempotency key such as `execution_id` or `dedupe_id`) are
retried on connection failures and 502, 503 and 504 with exponential backoff.
Other writes are retried only when the connection was refused, which proves
the request never left this machine.
"""

from __future__ import annotations

import http.client
import json
import ssl
import threading
import time
from typing import Any
from urllib.parse import quote, urlencode, urlsplit

from .errors import (Conflict, FabricError, Forbidden, InvalidState, NondeterminismError, NotFound, PayloadTooLarge,
                     QuotaExceeded, StaleLease, Unauthorized, ValidationFailed, WorkflowNotRegistered)

_BY_CODE: dict[str, type[FabricError]] = {c.code: c for c in (
    ValidationFailed, Unauthorized, Forbidden, NotFound, Conflict, InvalidState, StaleLease, QuotaExceeded, PayloadTooLarge,
    NondeterminismError, WorkflowNotRegistered)}
_BY_CODE["invalid_definition"] = ValidationFailed
_BY_CODE["invalid_expression"] = ValidationFailed


class Unreachable(FabricError):
    code = "unreachable"
    status = 503


class RemoteError(FabricError):
    """An error code this client version does not know; `code` and `status` come from the server."""


def _q(v: Any) -> str:
    return quote(str(v), safe="")


class FabricClient:
    def __init__(self, url: str, token: str | None = None, tenant: str | None = None, *, timeout: float = 30.0,
                 retries: int = 3, backoff: float = 0.1, poll_wait: float = 0.0, ca_file: str | None = None):
        parts = urlsplit(url)
        if parts.scheme not in ("http", "https") or not parts.hostname:
            raise ValueError("url must look like http://host:port or https://host:port")
        self.scheme, self.host = parts.scheme, parts.hostname
        self.port = parts.port or (443 if parts.scheme == "https" else 80)
        self.token, self.tenant = token, tenant
        self.timeout, self.retries, self.backoff, self.poll_wait = timeout, retries, backoff, poll_wait
        self._ssl = ssl.create_default_context(cafile=ca_file) if parts.scheme == "https" else None
        self._local = threading.local()
        self.last_request_id: str | None = None

    # ---- transport ------------------------------------------------------------------------------
    def _conn(self, timeout: float) -> tuple[http.client.HTTPConnection, bool]:
        c = getattr(self._local, "conn", None)
        if c is not None:
            c.timeout = timeout
            if c.sock is not None:
                c.sock.settimeout(timeout)
            return c, True
        if self._ssl is not None:
            c = http.client.HTTPSConnection(self.host, self.port, timeout=timeout, context=self._ssl)
        else:
            c = http.client.HTTPConnection(self.host, self.port, timeout=timeout)
        self._local.conn = c
        return c, False

    def _drop(self) -> None:
        c = getattr(self._local, "conn", None)
        self._local.conn = None
        if c is not None:
            try:
                c.close()
            except OSError:
                pass

    def close(self) -> None:
        self._drop()

    def _call(self, method: str, path: str, body: Any = None, *, query: dict[str, Any] | None = None, safe: bool | None = None,
              timeout: float | None = None, raw: bool = False, headers: dict[str, str] | None = None) -> Any:
        if query:
            qs = urlencode({k: v for k, v in query.items() if v is not None})
            path = f"{path}?{qs}" if qs else path
        data = None if body is None else json.dumps(body, separators=(",", ":"), allow_nan=False).encode()
        hdrs = {"Accept": "application/json"}
        if data is not None:
            hdrs["Content-Type"] = "application/json"
        if self.token:
            hdrs["Authorization"] = f"Bearer {self.token}"
        if self.tenant:
            hdrs["X-Fabric-Tenant"] = self.tenant
        hdrs.update(headers or {})
        repeatable = safe if safe is not None else method in ("GET", "DELETE", "PUT")
        delay = self.backoff
        last: Exception | None = None
        attempt, reconnect_used = 0, False
        while attempt <= self.retries:
            if attempt:
                time.sleep(delay)
                delay = min(delay * 2, 3.0)
            attempt += 1
            conn, reused = self._conn(timeout or self.timeout)
            sent = False
            try:
                conn.request(method, path, data, hdrs)
                sent = True
                resp = conn.getresponse()
                payload = resp.read()
                if resp.will_close:
                    self._drop()
            except ConnectionRefusedError as exc:
                self._drop()
                last = Unreachable(f"cannot connect to {self.host}:{self.port}: {exc}")
                continue
            except (OSError, http.client.HTTPException) as exc:
                self._drop()
                last = Unreachable(f"request failed: {type(exc).__name__}: {exc}")
                # A kept-alive connection may have been closed by the server since we last used it (restart, idle
                # timeout). That is not a failed attempt: try once more on a fresh connection, without backoff, when
                # repeating is safe or the failure came while sending (before the server could have acted).
                stale = reused and not reconnect_used and (repeatable or (not sent and isinstance(exc, (BrokenPipeError, ConnectionResetError))))
                if stale:
                    reconnect_used = True
                    attempt -= 1
                    delay = self.backoff
                    continue
                if repeatable:
                    continue
                raise last from None
            self.last_request_id = resp.getheader("X-Request-Id")
            if resp.status in (502, 503, 504) and repeatable and attempt <= self.retries:
                last = self._decode_error(resp.status, payload)
                continue
            if resp.status >= 400:
                raise self._decode_error(resp.status, payload)
            if raw:
                return payload
            return json.loads(payload) if payload else None
        assert last is not None
        raise last

    @staticmethod
    def _decode_error(status: int, payload: bytes) -> FabricError:
        try:
            err = json.loads(payload)["error"]
            code, message, details = str(err["code"]), str(err.get("message", "")), err.get("details")
        except (ValueError, KeyError, TypeError):
            code, message, details = "remote_error", f"HTTP {status}", None
        exc: FabricError = _BY_CODE.get(code, RemoteError)(message, details=details)
        exc.code, exc.status = code, status
        return exc

    # ---- probes -----------------------------------------------------------------------------------
    def health(self) -> dict[str, Any]:
        return self._call("GET", "/healthz")

    def ready(self) -> dict[str, Any]:
        return self._call("GET", "/readyz")

    def metrics(self) -> str:
        return self._call("GET", "/metrics", raw=True).decode()

    def whoami(self) -> dict[str, Any]:
        return self._call("GET", "/v1/whoami")

    # ---- platform administration -------------------------------------------------------------------------
    def create_tenant(self, tenant_id: str, name: str | None = None, weight: float = 1.0, quotas: dict[str, int] | None = None) -> dict[str, Any]:
        return self._call("POST", "/v1/admin/tenants", {"id": tenant_id, "name": name, "weight": weight, "quotas": quotas})

    def update_tenant(self, tenant_id: str, **fields: Any) -> dict[str, Any]:
        return self._call("PATCH", f"/v1/admin/tenants/{_q(tenant_id)}", fields)

    def get_tenant(self, tenant_id: str) -> dict[str, Any]:
        return self._call("GET", f"/v1/admin/tenants/{_q(tenant_id)}")

    def list_tenants(self) -> list[dict[str, Any]]:
        return self._call("GET", "/v1/admin/tenants")["tenants"]

    def create_token(self, roles: list[str], name: str, *, tenant: str | None = None, ttl: float | None = None,
                     platform: bool = False) -> dict[str, Any]:
        if platform:
            return self._call("POST", "/v1/admin/tokens", {"tenant": tenant, "roles": roles, "name": name, "ttl": ttl})
        return self._call("POST", "/v1/tokens", {"roles": roles, "name": name, "ttl": ttl})

    def list_tokens(self, platform: bool = False) -> list[dict[str, Any]]:
        return self._call("GET", "/v1/admin/tokens" if platform else "/v1/tokens")["tokens"]

    def revoke_token(self, token_id: str, platform: bool = False) -> None:
        self._call("DELETE", f"/v1/{'admin/' if platform else ''}tokens/{_q(token_id)}")

    def audit_log(self, limit: int = 100, after: int = 0, platform: bool = False) -> list[dict[str, Any]]:
        return self._call("GET", "/v1/admin/audit" if platform else "/v1/audit", query={"limit": limit, "after": after})["entries"]

    def integrity(self) -> dict[str, Any]:
        return self._call("GET", "/v1/admin/integrity")

    def stats(self) -> dict[str, Any]:
        return self._call("GET", "/v1/admin/stats")

    def backup(self, name: str) -> dict[str, Any]:
        return self._call("POST", "/v1/admin/backup", {"name": name})

    # ---- definitions -------------------------------------------------------------------------------------------
    def put_definition(self, definition: dict[str, Any]) -> dict[str, Any]:
        return self._call("POST", "/v1/definitions", definition, safe=True)

    def get_definition(self, name: str, version: int | None = None) -> dict[str, Any]:
        return self._call("GET", f"/v1/definitions/{_q(name)}", query={"version": version})

    def list_definitions(self) -> list[dict[str, Any]]:
        return self._call("GET", "/v1/definitions")["definitions"]

    def validate_definition(self, definition: dict[str, Any]) -> dict[str, Any]:
        return self._call("POST", "/v1/definitions/validate", definition, safe=True)

    def compare_definitions(self, old: dict[str, Any], new: dict[str, Any]) -> dict[str, Any]:
        return self._call("POST", "/v1/definitions/compare", {"old": old, "new": new}, safe=True)

    def set_definition_status(self, name: str, version: int, status: str) -> None:
        self._call("POST", f"/v1/definitions/{_q(name)}/versions/{int(version)}/status", {"status": status}, safe=True)

    # ---- executions ----------------------------------------------------------------------------------------------
    def start_execution(self, workflow: str, input: Any = None, *, version: int | None = None, execution_id: str | None = None,
                        task_queue: str = "default", priority: int = 0, timeout: float | None = None,
                        trace_id: str | None = None) -> dict[str, Any]:
        body: dict[str, Any] = {"workflow": workflow, "input": input, "task_queue": task_queue, "priority": priority}
        for k, v in (("version", version), ("execution_id", execution_id), ("timeout", timeout), ("trace_id", trace_id)):
            if v is not None:
                body[k] = v
        return self._call("POST", "/v1/executions", body, safe=execution_id is not None)

    def describe(self, execution_id: str) -> dict[str, Any]:
        return self._call("GET", f"/v1/executions/{_q(execution_id)}")

    def list_executions(self, *, status: str | None = None, workflow: str | None = None, limit: int = 50,
                        cursor: str | None = None) -> dict[str, Any]:
        return self._call("GET", "/v1/executions", query={"status": status, "workflow": workflow, "limit": limit, "cursor": cursor})

    def history(self, execution_id: str, after: int = 0, limit: int = 1000) -> list[dict[str, Any]]:
        return self._call("GET", f"/v1/executions/{_q(execution_id)}/history", query={"after": after, "limit": limit})["events"]

    def signal(self, execution_id: str, name: str, payload: Any = None, dedupe_id: str | None = None) -> dict[str, Any]:
        return self._call("POST", f"/v1/executions/{_q(execution_id)}/signal",
                          {"name": name, "payload": payload, "dedupe_id": dedupe_id}, safe=dedupe_id is not None)

    def cancel(self, execution_id: str, reason: str = "") -> dict[str, Any]:
        return self._call("POST", f"/v1/executions/{_q(execution_id)}/cancel", {"reason": reason}, safe=True)

    def terminate(self, execution_id: str, reason: str = "") -> dict[str, Any]:
        return self._call("POST", f"/v1/executions/{_q(execution_id)}/terminate", {"reason": reason}, safe=True)

    def pause(self, execution_id: str) -> dict[str, Any]:
        return self._call("POST", f"/v1/executions/{_q(execution_id)}/pause", safe=True)

    def resume(self, execution_id: str) -> dict[str, Any]:
        return self._call("POST", f"/v1/executions/{_q(execution_id)}/resume", safe=True)

    def redecide(self, execution_id: str) -> dict[str, Any]:
        return self._call("POST", f"/v1/executions/{_q(execution_id)}/redecide", safe=True)

    def migrate(self, execution_id: str, to_version: int, dry_run: bool = False) -> dict[str, Any]:
        return self._call("POST", f"/v1/executions/{_q(execution_id)}/migrate", {"to_version": to_version, "dry_run": dry_run})

    def wait(self, execution_id: str, timeout: float = 30.0, interval: float = 0.05) -> dict[str, Any]:
        """Poll until the execution is closed; raises TimeoutError otherwise."""
        end = time.monotonic() + timeout
        while True:
            d = self.describe(execution_id)
            if d["status"] != "running":
                return d
            if time.monotonic() >= end:
                raise TimeoutError(f"execution {execution_id} still running after {timeout}s")
            time.sleep(interval)

    # ---- approvals ----------------------------------------------------------------------------------------------------
    def list_approvals(self) -> list[dict[str, Any]]:
        return self._call("GET", "/v1/approvals")["approvals"]

    def decide_approval(self, execution_id: str, step: str, decision: str, comment: str | None = None) -> dict[str, Any]:
        return self._call("POST", f"/v1/executions/{_q(execution_id)}/approvals/{_q(step)}",
                          {"decision": decision, "comment": comment})

    # ---- schedules, webhooks, triggers ------------------------------------------------------------------------------------
    def create_schedule(self, schedule_id: str, workflow: str, input: Any = None, **kw: Any) -> dict[str, Any]:
        return self._call("POST", "/v1/schedules", {"id": schedule_id, "workflow": workflow, "input": input, **kw})

    def list_schedules(self) -> list[dict[str, Any]]:
        return self._call("GET", "/v1/schedules")["schedules"]

    def get_schedule(self, schedule_id: str) -> dict[str, Any]:
        return self._call("GET", f"/v1/schedules/{_q(schedule_id)}")

    def delete_schedule(self, schedule_id: str) -> None:
        self._call("DELETE", f"/v1/schedules/{_q(schedule_id)}")

    def pause_schedule(self, schedule_id: str) -> dict[str, Any]:
        return self._call("POST", f"/v1/schedules/{_q(schedule_id)}/pause", safe=True)

    def resume_schedule(self, schedule_id: str) -> dict[str, Any]:
        return self._call("POST", f"/v1/schedules/{_q(schedule_id)}/resume", safe=True)

    def create_webhook(self, hook_id: str, action: dict[str, Any], secret: str | None = None) -> dict[str, Any]:
        return self._call("POST", "/v1/webhooks", {"id": hook_id, "action": action, "secret": secret})

    def list_webhooks(self) -> list[dict[str, Any]]:
        return self._call("GET", "/v1/webhooks")["webhooks"]

    def delete_webhook(self, hook_id: str) -> None:
        self._call("DELETE", f"/v1/webhooks/{_q(hook_id)}")

    def rotate_webhook_secret(self, hook_id: str) -> dict[str, Any]:
        return self._call("POST", f"/v1/webhooks/{_q(hook_id)}/rotate")

    def create_trigger(self, trigger_id: str, event_type: str, workflow: str, input: Any = None, **kw: Any) -> dict[str, Any]:
        return self._call("POST", "/v1/triggers", {"id": trigger_id, "event_type": event_type, "workflow": workflow, "input": input, **kw})

    def list_triggers(self) -> list[dict[str, Any]]:
        return self._call("GET", "/v1/triggers")["triggers"]

    def delete_trigger(self, trigger_id: str) -> None:
        self._call("DELETE", f"/v1/triggers/{_q(trigger_id)}")

    def publish_event(self, event_id: str, event_type: str, data: Any = None) -> dict[str, Any]:
        return self._call("POST", "/v1/events", {"id": event_id, "type": event_type, "data": data}, safe=True)

    # ---- queues and limits ------------------------------------------------------------------------------------------------------
    def queue_stats(self) -> list[dict[str, Any]]:
        return self._call("GET", "/v1/queues")["queues"]

    def pause_queue(self, queue: str) -> None:
        self._call("POST", f"/v1/queues/{_q(queue)}/pause", safe=True)

    def resume_queue(self, queue: str) -> None:
        self._call("POST", f"/v1/queues/{_q(queue)}/resume", safe=True)

    def set_concurrency_limit(self, key: str, max_concurrent: int | None) -> None:
        if max_concurrent is None:
            self._call("DELETE", f"/v1/concurrency/{_q(key)}")
        else:
            self._call("PUT", f"/v1/concurrency/{_q(key)}", {"max_concurrent": max_concurrent})

    def list_workers(self) -> list[dict[str, Any]]:
        return self._call("GET", "/v1/workers")["workers"]

    # ---- worker protocol (the worker SDK's Transport) ----------------------------------------------------------------------------
    def register_worker(self, worker_id: str, queues: list[str], capabilities: list[str], slots: int) -> Any:
        return self._call("POST", f"/v1/workers/{_q(worker_id)}/register",
                          {"queues": queues, "capabilities": capabilities, "slots": slots}, safe=True)

    def poll(self, worker_id: str, max_tasks: int = 1, wait: float | None = None) -> list[dict[str, Any]]:
        w = self.poll_wait if wait is None else wait
        return self._call("POST", f"/v1/workers/{_q(worker_id)}/poll", {"max_tasks": max_tasks, "wait": w},
                          timeout=self.timeout + w)["tasks"]

    def heartbeat(self, worker_id: str, task_id: int, attempt: int, details: Any = None) -> dict[str, Any]:
        return self._call("POST", f"/v1/tasks/{int(task_id)}/heartbeat", {"worker_id": worker_id, "attempt": attempt, "details": details}, safe=True)

    def complete(self, worker_id: str, task_id: int, attempt: int, result: Any) -> Any:
        return self._call("POST", f"/v1/tasks/{int(task_id)}/complete", {"worker_id": worker_id, "attempt": attempt, "result": result}, safe=True)

    def fail(self, worker_id: str, task_id: int, attempt: int, error: dict[str, Any], cancelled: bool = False) -> Any:
        return self._call("POST", f"/v1/tasks/{int(task_id)}/fail",
                          {"worker_id": worker_id, "attempt": attempt, "error": error, "cancelled": cancelled}, safe=True)

    def release(self, worker_id: str, task_id: int, attempt: int) -> Any:
        return self._call("POST", f"/v1/tasks/{int(task_id)}/release", {"worker_id": worker_id, "attempt": attempt}, safe=True)

    def deregister_worker(self, worker_id: str) -> Any:
        return self._call("DELETE", f"/v1/workers/{_q(worker_id)}")

