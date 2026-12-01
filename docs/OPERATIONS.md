# Operations

## Running

```
python -m venv .venv && . .venv/bin/activate && pip install .      # installs the `fabric` command
fabric init --db /var/lib/fabric/fabric.db        # creates the database, prints a platform admin token ONCE
fabric serve --db /var/lib/fabric/fabric.db --host 0.0.0.0 --port 8080 --backup-dir /var/backups/fabric
```

Alternatively set `FABRIC_ADMIN_TOKEN` (generate one with `fabric token-generate`) and the server installs it as a platform admin token at start; this is how containers are bootstrapped. The token is stored hashed.

`fabric serve` options: `--db`, `--host`, `--port` (0 picks one; the chosen address is printed as a JSON line on stdout), `--backup-dir`, `--tls-cert/--tls-key`, `--install-demo TENANT` (creates the tenant and installs the bundled workflows), `--code-module module:function` (trusted code that registers code workflows), `--tick-interval`, `--max-connections`, `--synchronous FULL|EXTRA|NORMAL|OFF` (default FULL; lower settings trade durability for speed and are not recommended), `--shutdown-grace`, `--log-level`.

First steps with the CLI (environment: `FABRIC_URL`, `FABRIC_TOKEN`; prefer a token file with `--token-file`):

```
fabric tenant create acme --weight 2 --quotas '{"max_running_executions": 500}'
fabric token create --platform --for-tenant acme --role tenant_admin --name acme-admin     # prints the token once
fabric token create --platform --for-tenant acme --role worker --name acme-workers
FABRIC_TENANT=acme fabric definition put order.json
FABRIC_TENANT=acme fabric start order-fulfilment --input @order-input.json --id order-1001 --wait 30
fabric worker --id w1 --register mypkg.activities:register --slots 8        # with FABRIC_TOKEN set to the worker token
```

## Probes, metrics, logs

- `GET /healthz`: process is up. `GET /readyz`: database reachable, not draining, ticker alive (503 with reasons otherwise). Use readiness for load balancers and orchestrators.
- `GET /metrics` (token with `metrics` or platform admin): Prometheus text. Series: `fabric_http_requests_total{method,route,status}`, `fabric_http_request_seconds`, `fabric_http_connections`, `fabric_http_connection_rejections_total`, `fabric_auth_failures_total`, `fabric_executions{status}`, `fabric_tasks{state}`, `fabric_executions_started_total`, `fabric_executions_closed_total`, `fabric_decisions_total`, `fabric_decision_seconds`, `fabric_decision_failures_total`, `fabric_activities_completed_total`, `fabric_tasks_dispatched_total{tenant}`, `fabric_dispatch_wait_seconds`, `fabric_task_attempt_failures_total{reason}`, `fabric_lease_expirations_total`, `fabric_quota_rejections_total`, `fabric_webhook_accepted_total`, `fabric_webhook_duplicates_total`, `fabric_webhook_rejected_total`, `fabric_trigger_errors_total`, `fabric_schedule_errors_total`, `fabric_tick_seconds`, `fabric_tick_failures_total`, `fabric_database_bytes`.
- Logs: one JSON object per line on stderr: request lines (method, route template, status, milliseconds, request id, tenant, token id, remote address) and events (`recovered`, `listening`, `tick failed`, `unhandled error` with trace). Credentials and request bodies are never logged.
- Suggested alerts: `fabric_decision_failures_total` increasing (stuck executions, `GET /v1/executions?status=running` and look at `stuck`), `fabric_tick_failures_total` increasing, `fabric_lease_expirations_total` rate (workers dying), `fabric_http_connection_rejections_total`, readiness failing, `fabric_database_bytes` growth.

## Shutdown and restart

SIGTERM or SIGINT: readiness goes 503, long polls return empty, idle connections close, in-flight requests finish (up to `--shutdown-grace`), the WAL is checkpointed, the lock is released, exit 0. SIGKILL or a crash is safe: on restart SQLite recovers the WAL, `recover()` runs, and workers (which retry with backoff) reconnect. Workers stopped with SIGTERM finish running activities and deregister, handing back anything leased without spending an attempt.

## Backup and restore

`POST /v1/admin/backup {"name": "nightly-2026-12-02"}` (`fabric ops backup NAME`) writes a consistent copy with the SQLite backup API into `--backup-dir`; it does not pause the server. To restore: stop the server, replace the database file (and delete `<db>-wal`, `<db>-shm`), start. Verify with `fabric ops integrity`. Copy backups off the host; the server does not. Restore resets task leases only through normal expiry: workers will see stale leases and re-register.

## Upgrades

Schema migrations run at start inside transactions. Take a backup first; there is no downgrade. A newer database than the binary is refused. In-flight executions stay on their pinned workflow version; to move one, `migrate` with `dry_run` first. New binaries must still replay old histories: run the test suite's replay verification against a copy of production data before rollout.

## Capacity and tuning

Single writer: size by the benchmark figures in `BENCHMARKS.md`, measured on a shared 2 CPU machine and therefore conservative for lightly loaded hardware but not a promise. Keep histories short (fan-out in children, not one huge execution). `--synchronous NORMAL` roughly removes the fsync per commit at the cost of losing the last commits on power loss (not on process crash). Quotas per tenant: `max_running_executions`, `max_concurrent_activities`, `max_history_events`. Concurrency keys cap parallel use of a downstream dependency; paused queues stop dispatch for maintenance; paused executions hold decisions and dispatch.

## Container

`Dockerfile` builds a non-root image with a read-only root filesystem friendly layout (data in `/data`). `deploy/docker-compose.yml` runs a server and a demo worker. The image build, the compose file and the CI workflow are described in `docs/TESTING.md` together with whether each was executed in the verified environment.

## Hardening checklist

Run behind a TLS-terminating proxy or pass `--tls-cert/--tls-key`; bind to an internal interface; restrict the data directory to the service user; encrypt the volume (webhook secrets are stored recoverably); keep platform admin tokens out of automation and use tenant tokens with the least role; set token TTLs; rotate webhook secrets with `webhook rotate`; ship logs and metrics off-host; never run with `--chaos`.
