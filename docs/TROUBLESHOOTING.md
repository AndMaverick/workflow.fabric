# Troubleshooting

Each entry names a symptom you can observe, then what to check. Statements here were exercised by the named tests or by the commands shown.

## The server will not start

| You see | Meaning and action |
|---|---|
| `database_locked`: "... is in use by another process" | Another server (or an offline tool such as a test or a script) holds `<db>.lock`. One process per database is enforced by an exclusive lock (ADR 0001). Stop the other one. A crashed process releases the lock by dying; there is no stale lock file problem. Verified by `test_a_second_server_on_the_same_database_is_refused_and_the_first_is_unaffected`. |
| "database schema vN is newer than this build" | The file was written by a newer build. Run the newer build, or restore a backup taken before the upgrade. There is no downgrade. |
| `address already in use` | Port taken. `--port 0` picks a free port and prints it as a JSON line on stdout. |
| TLS errors at start | Both `--tls-cert` and `--tls-key` are required together and must be readable by the service user. |

## Requests fail

| You see | Check |
|---|---|
| 401 on every call | The token is wrong, expired, revoked or its tenant is disabled; these are deliberately indistinguishable. Check what the server thinks of the token with `fabric ops whoami`. After repeated bad credentials the address is throttled (429 with Retry-After) for a short time. |
| 403 "bound to a different tenant" | The token belongs to another tenant, or `X-Fabric-Tenant` (`--tenant`) disagrees with it. Platform tokens must name a tenant (`--tenant`). |
| 403 "may not perform this operation" | The role lacks the permission; `docs/API.md` lists the permission per route. |
| 404 `not_found` for something that exists | It exists in another tenant. Tenants cannot see each other. |
| 409 `conflict` on start | The execution id exists with different input or workflow. Starting again with identical parameters is safe and returns `already_started: true`. |
| 413, 400 on bodies | Bodies are capped (default 1 MiB for most routes), JSON must be strict (no NaN, duplicate keys, chunked bodies). |
| 429 `quota_exceeded` | A tenant quota (`max_running_executions`, `max_concurrent_activities`, `max_history_events`) was hit; raise it with `fabric tenant update` or wait. |
| 503 on `/readyz` | Draining, database unreachable, or the ticker thread died; the response lists reasons. |
| Connection refused or reset | The client library retries idempotent calls and any call carrying an execution id; if you see this persistently the server is down. |

## Executions are not progressing

First: `fabric describe ID` (open activities, timers, approvals, `stuck`) and `fabric history ID`.

| State | Meaning and action |
|---|---|
| Open activity, state `queued`, no worker leases it | No registered worker serves that queue, or capabilities do not match, or the queue is paused (`fabric queues`), the execution is paused, a concurrency key is at its limit, or the tenant is at `max_concurrent_activities`. `fabric workers` shows registered workers and their queues. |
| Open activity, state `leased` for a long time | The worker is running it. It is requeued automatically when its heartbeat stops for longer than the activity's `heartbeat` timeout (default 30 s), or on `start_to_close`. Lease loss is also the recovery path after a worker or server crash. |
| `stuck` set | The decision failed: workflow code missing for the pinned version, or a replay divergence (`NondeterminismError`) because the code changed incompatibly. The history is intact. Fix or redeploy the code, then `fabric redecide ID`, or restart the server (startup `recover()` retries). To move an execution to a new version use `fabric migrate --dry-run ID N` first. Metric `fabric_decision_failures_total` counts these. |
| `history_error` in describe | The stored history is damaged. The execution is quarantined and still describable; run `fabric ops integrity`; restore from backup if needed. |
| Waiting on approval | `fabric approvals list`; decide with `fabric approvals approve EXECUTION STEP` or `reject`. Approval timeouts follow the step's `timeout` and `on_timeout`. |
| Timer not firing | Timers fire on the server's `tick` (default every 250 ms) by the server clock. Check `fabric_tick_failures_total` and that the clock has not jumped backwards (LIMITATIONS). |
| Activity ran twice | Delivery is at least once. Pass the task's idempotency key to the external service (ADR 0004). The key is stable across retries. |
| Many leases expiring | `fabric_lease_expirations_total` rising means workers die or stall; check worker logs and whether activities heartbeat for long work (`ctx.heartbeat()`). |

## Performance

| You see | Check |
|---|---|
| Slow decisions on one execution | History is long; every decision replays all of it (docs/BENCHMARKS.md). Split work into child workflows. |
| Slow everything | One writer. Check `fabric_http_request_seconds` and `fabric_database_bytes`; check disk latency (fsync per commit); consider `--synchronous NORMAL` only if losing the last commits on power loss is acceptable. |
| Workers idle while tasks are queued | Queue names differ between `start --queue` and the worker `--queue`; capabilities mismatch; or the tenant of the worker token differs from the execution's tenant. |
| Connection rejections | `fabric_http_connection_rejections_total`: the connection cap (default 256) was hit; each long poll holds a connection. Raise `--max-connections` or lower worker counts per host. |

## Data and recovery

- Verify state at any time: `fabric ops integrity` (derived tables against histories, SQLite integrity check).
- After an unclean stop nothing needs to be done: restart the server; look for the `recovered` log line.
- Restore: stop the server, replace the database file, delete `<db>-wal` and `<db>-shm`, start, run `fabric ops integrity`. Workers re-register on their own. Exercised by `test_restoring_a_backup_and_starting_an_engine_on_it_finishes_the_work`.
- Offline inspection: open the database with `Database(path)` from Python only while the server is stopped (the lock prevents both at once).

## Logs

JSON lines on stderr. Useful fields: `request_id` (also returned in the `X-Request-Id` header and in error bodies), `route`, `status`, `ms`, `tenant`, `token` (id only). Increase detail with `--log-level debug`. Credentials and bodies are never logged.
