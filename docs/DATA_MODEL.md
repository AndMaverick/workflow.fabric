# Data model

One SQLite database, WAL mode, `synchronous=FULL`, foreign keys on. Schema changes are append-only migrations (`store/migrations.py`, currently versions 1 to 4) applied in a transaction at startup; a database newer than the binary is refused. All times are Unix seconds (REAL) from the engine clock. All JSON columns are compact JSON text.

The **events table is the source of truth**. Every other table that describes an execution is derived from events by the engine in the same transaction, and `Engine.check_integrity()` (exposed as `GET /v1/admin/integrity` and `fabric ops integrity`) re-derives and compares them.

| Table | Purpose |
|---|---|
| `schema_migrations` | applied migration versions |
| `tenants` | id, display name, scheduling `weight`, `quotas` (JSON), `disabled` |
| `definitions` | `(tenant, name, version)` immutable bodies, `status` active or deprecated |
| `executions` | one row per execution: status, input/result/error, deadline, parent link, task queue, priority, `paused`, `cancel_requested`, `pending` (an input event awaits a decision), `stuck` (decision failed with the reason), `event_count`, `trace_id` |
| `events` | `(tenant, exec_id, seq)` append-only history: `type`, `ts`, `data` (JSON). `seq` is contiguous from 1 |
| `tasks` | durable activity queue: key, activity, queue, priority, cost, required capabilities, concurrency key, input, `state` (queued, leased, done, failed, cancelled), attempt counters, retry policy, `available_at` (backoff), lease owner and expiry, timeouts, heartbeat details, last error |
| `timers` | pending durable timers `(tenant, exec_id, key, fire_at)` |
| `workers` | registered workers: queues, capabilities, slots, `last_seen`, status (active, lost). Tenant is empty for shared platform workers |
| `sched_state`, `sched_global` | fair-scheduling pass per tenant and global virtual time |
| `concurrency_limits` | per-tenant limits keyed by a task's `concurrency_key` |
| `queue_controls` | per-tenant paused queues |
| `signal_dedupe` | signal dedupe ids per execution (survive execution close, so redelivery stays a no-op) |
| `schedules` | cron and interval schedules: next/last fire, overlap policy, counters for fired, missed and skipped runs |
| `hooks` | webhook endpoints: secrets (current and previous), action mapping |
| `triggers` | event triggers: event type pattern, filter expression, workflow, input template |
| `event_deliveries` | deduplication of webhook deliveries and published events |
| `tokens` | API tokens: id, SHA-256 of the secret, tenant (null for platform tokens), roles, expiry, revoked |
| `audit` | who did what: time, tenant, actor token id, action, target, request id |

## Event types

Inputs (wake the workflow): `ExecutionStarted`, `SignalReceived`, `CancelRequested`, `ActivityCompleted`, `ActivityFailed`, `ActivityTimedOut`, `ActivityCancelled`, `TimerFired`, `TimerCancelled`, `ChildWorkflowCompleted`, `ChildWorkflowFailed`, `ChildWorkflowCancelled`.

Commands (produced by decisions): `ActivityScheduled`, `TimerStarted`, `ChildWorkflowStarted`, `MarkerRecorded`, `ActivityCancelRequested`, `TimerCancelRequested`, `ChildCancelRequested`, `ExecutionCompleted`, `ExecutionFailed`, `ExecutionCancelled`.

Bookkeeping and operator events (never wake workflow code): `DecisionCompleted`, `DecisionFailed`, `ActivityAttemptFailed`, `ExecutionPaused`, `ExecutionResumed`, `ExecutionMigrated`, `ExecutionTerminated`, `ExecutionTimedOut`.

A decision persists its commands and then `DecisionCompleted`. Engine-made inputs that follow from a decision (for example the cancellation of an activity that was still queued) are appended after the marker so they start the next batch; this keeps replay batches identical to the live ones.

## Compatibility

Migrations never edit released versions. Downgrade is not supported: restore the pre-upgrade backup (`POST /v1/admin/backup`) instead.
