# HTTP API (version 1)

All endpoints are under `/v1`, JSON in and out (`Content-Type: application/json`, UTF-8, strict: no `NaN`, no duplicate keys, nesting limited). Probes are `/healthz`, `/readyz` and `/metrics` at the root. The typed Python client (`workflow_fabric.client.FabricClient`) and the `fabric` CLI cover every endpoint.

## Conventions

- Authentication: `Authorization: Bearer fab_<id>_<secret>`. Missing or bad credentials give 401 with an identical message for unknown, wrong, revoked, expired and disabled-tenant tokens. Repeated bad credentials from one address are throttled with 429 and `Retry-After`.
- Tenant: a tenant token acts in its own tenant only. A platform admin names the tenant with `X-Fabric-Tenant`. Sending a header that names a different tenant than a tenant token's own is a 403.
- Authorisation: each route declares one permission (table below). Roles: `viewer` (read), `operator` (read, execute), `tenant_admin` (read, execute, manage, define, approve), `approver:<name>` (read, approve), `worker` (worker protocol), `metrics`, `platform_admin` (everything except the worker protocol).
- Errors: `{"error": {"code", "message", "details"?, "request_id"}}`. Codes: `validation_failed`, `invalid_definition`, `invalid_expression`, `unauthorized`, `forbidden`, `not_found`, `conflict`, `invalid_state`, `stale_lease`, `quota_exceeded`, `payload_too_large`, `unsupported_media_type`, `rate_limited`, `method_not_allowed`, `nondeterminism`, `workflow_not_registered`, `unavailable`, `internal`. The `status` follows the code (400, 401, 403, 404, 409, 413, 415, 429, 405, 503, 500).
- `X-Request-Id`: accepted if it matches `[A-Za-z0-9._-]{1,64}`, otherwise generated; always echoed, logged, and included in error bodies. It becomes the execution `trace_id` by default.
- Identifiers that contain `/` or other reserved characters must be percent-encoded in paths (the client does this). One spelling per route: no trailing slash, no doubled slashes.
- Limits: request body 2 MiB (webhook deliveries 256 KiB), JSON payloads 1 MiB and 64 levels, 32 query parameters, request target 4096 bytes. Chunked request bodies are refused; send `Content-Length`.
- Retries: `start` with an `execution_id`, `signal` with a `dedupe_id`, and every worker report are safe to repeat and are retried by the client. Webhook deliveries are deduplicated by `X-Fabric-Event-Id` (or the body hash).

## Worker protocol

`POST /v1/workers/{id}/register` then `POST /v1/workers/{id}/poll` with `{"max_tasks": n, "wait": seconds}` (long poll, at most 25 s, ends early when work arrives or the server drains). A task carries `task_id`, `attempt`, `idempotency_key`, `input`, `heartbeat_timeout`, `cancel_requested`, `heartbeat_details`. Report with `POST /v1/tasks/{task_id}/heartbeat | complete | fail | release`, each with `worker_id` and `attempt`. A report for an attempt the worker no longer holds is `409 stale_lease`. Completing twice returns `{"accepted": true, "duplicate": true}`.

## Webhooks

`POST /v1/hooks/{tenant}/{hook}` is unauthenticated by token and authenticated by signature: header `X-Fabric-Signature: t=<unix>,v1=<hex hmac-sha256(secret, "<t>.<body>")>`, 5 minute tolerance, several `v1=` values allowed during rotation (the previous secret stays valid until the next rotation). Unknown hook, wrong signature and stale timestamp produce the same 401.

## Routes

The table is generated from the router by `tools/gen_api_doc.py --write`, and a test fails if it is stale.

<!-- routes:begin -->
| Method | Path | Permission | Scope | Audited as |
|---|---|---|---|---|
| GET | `/healthz` | none | public |  |
| GET | `/readyz` | none | public |  |
| GET | `/metrics` | metrics | any |  |
| GET | `/v1/whoami` | any token | any |  |
| POST | `/v1/admin/tenants` | platform | platform | tenant.create |
| GET | `/v1/admin/tenants` | platform | platform |  |
| GET | `/v1/admin/tenants/{id}` | platform | platform |  |
| PATCH | `/v1/admin/tenants/{id}` | platform | platform | tenant.update |
| POST | `/v1/admin/tokens` | platform | platform | token.create |
| GET | `/v1/admin/tokens` | platform | platform |  |
| DELETE | `/v1/admin/tokens/{id}` | platform | platform | token.revoke |
| GET | `/v1/admin/audit` | platform | platform |  |
| GET | `/v1/admin/integrity` | platform | platform |  |
| GET | `/v1/admin/stats` | platform | platform |  |
| POST | `/v1/admin/backup` | platform | platform |  |
| POST | `/v1/tokens` | manage | tenant | token.create |
| GET | `/v1/tokens` | manage | tenant |  |
| DELETE | `/v1/tokens/{id}` | manage | tenant | token.revoke |
| GET | `/v1/audit` | manage | tenant |  |
| POST | `/v1/definitions` | define | tenant | definition.put |
| GET | `/v1/definitions` | read | tenant |  |
| POST | `/v1/definitions/validate` | read | tenant |  |
| POST | `/v1/definitions/compare` | read | tenant |  |
| GET | `/v1/definitions/{name}` | read | tenant |  |
| POST | `/v1/definitions/{name}/versions/{version}/status` | define | tenant | definition.status |
| POST | `/v1/executions` | execute | tenant |  |
| GET | `/v1/executions` | read | tenant |  |
| GET | `/v1/executions/{id}` | read | tenant |  |
| GET | `/v1/executions/{id}/history` | read | tenant |  |
| POST | `/v1/executions/{id}/signal` | execute | tenant |  |
| POST | `/v1/executions/{id}/cancel` | execute | tenant | execution.cancel |
| POST | `/v1/executions/{id}/pause` | execute | tenant | execution.pause |
| POST | `/v1/executions/{id}/resume` | execute | tenant | execution.resume |
| POST | `/v1/executions/{id}/terminate` | manage | tenant | execution.terminate |
| POST | `/v1/executions/{id}/redecide` | manage | tenant | execution.redecide |
| POST | `/v1/executions/{id}/migrate` | manage | tenant | execution.migrate |
| GET | `/v1/approvals` | read | tenant |  |
| POST | `/v1/executions/{id}/approvals/{step}` | approve | tenant | approval.decide |
| POST | `/v1/schedules` | manage | tenant | schedule.create |
| GET | `/v1/schedules` | read | tenant |  |
| GET | `/v1/schedules/{id}` | read | tenant |  |
| DELETE | `/v1/schedules/{id}` | manage | tenant | schedule.delete |
| POST | `/v1/schedules/{id}/pause` | manage | tenant | schedule.pause |
| POST | `/v1/schedules/{id}/resume` | manage | tenant | schedule.resume |
| POST | `/v1/webhooks` | manage | tenant | webhook.create |
| GET | `/v1/webhooks` | manage | tenant |  |
| DELETE | `/v1/webhooks/{id}` | manage | tenant | webhook.delete |
| POST | `/v1/webhooks/{id}/rotate` | manage | tenant | webhook.rotate |
| POST | `/v1/hooks/{tenant}/{hook_id}` | none | public |  |
| POST | `/v1/triggers` | manage | tenant | trigger.create |
| GET | `/v1/triggers` | read | tenant |  |
| DELETE | `/v1/triggers/{id}` | manage | tenant | trigger.delete |
| POST | `/v1/events` | execute | tenant |  |
| GET | `/v1/queues` | read | tenant |  |
| POST | `/v1/queues/{queue}/pause` | manage | tenant | queue.pause |
| POST | `/v1/queues/{queue}/resume` | manage | tenant | queue.resume |
| PUT | `/v1/concurrency/{key}` | manage | tenant | concurrency.set |
| DELETE | `/v1/concurrency/{key}` | manage | tenant | concurrency.clear |
| GET | `/v1/workers` | read | tenant |  |
| POST | `/v1/workers/{wid}/register` | worker | worker |  |
| POST | `/v1/workers/{wid}/poll` | worker | worker |  |
| DELETE | `/v1/workers/{wid}` | worker | worker |  |
| POST | `/v1/tasks/{task_id}/heartbeat` | worker | worker |  |
| POST | `/v1/tasks/{task_id}/complete` | worker | worker |  |
| POST | `/v1/tasks/{task_id}/fail` | worker | worker |  |
| POST | `/v1/tasks/{task_id}/release` | worker | worker |  |
<!-- routes:end -->
