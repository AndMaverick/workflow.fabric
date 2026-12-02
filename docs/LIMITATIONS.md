# Known limitations

Stated plainly so nobody has to discover them.

## Scale and architecture
- One server process per database (enforced by a file lock). One SQLite connection serialises all access, so there is one writer and reads queue behind it. There is no clustering, replication or automatic failover; recovery is restart on the same storage, restore from a backup, or both.
- Each decision replays the whole history, so decision cost grows with history length. There is no continue-as-new. The default cap is 50,000 events per execution (configurable, per-tenant quota). Measured replay costs are in `BENCHMARKS.md`.
- The server is thread-per-connection with a connection cap (default 256). Long polls hold a connection each.
- Approval listing scans the marker events of the tenant (indexed by type only); a tenant with a very large number of open approvals will list slowly.
- Fair scheduling reads candidates 200 at a time and keeps paging until it finds an eligible task or the tenant's queue is exhausted (since Round IV; before that, eligible tasks behind 200 ineligible ones were never seen). Paused queues and tasks costing more than the worker's free slots are filtered in SQL; tasks that no worker can run because of capabilities or a full concurrency key are still read on every poll, so a very large backlog of such tasks makes each poll proportionally slower.
- Dispatch cost still grows with the number of queued tasks of a tenant (the candidate query sorts them by priority): measured poll p50 of 0.26 ms at 100 queued, 0.89 ms at 1,000 and 2.5 ms at 5,000 (`BENCHMARKS.md`). Larger depths were not measured.
- Crash recovery of in-flight activities is bounded by the lease (heartbeat) timeout. A lease whose reply was lost in a crash is recovered only when it expires (default 30 s); one of three recovery runs measured this tail.
- Measured end-to-end throughput on a shared 2 CPU machine was about 90 to 130 three-step workflows per second with no-op activities; real activities, other hardware, TLS and larger payloads were not measured.
- A paused execution holds a cancellation request until it is resumed (decisions are held while paused); `terminate` ends it at once.
- A worker that restarts under the same id does not recover leases its previous process held until they expire; they also occupy its slots meanwhile.
- Read endpoints (`describe`, `history`) issue several queries without one shared snapshot, so a read racing a write can show a mixed view.
- Strict priority inside a tenant: a steady stream of high-priority tasks can starve low-priority ones of the same tenant.

## Semantics
- Delivery of activities is at least once. Effects that must not repeat need the idempotency key passed to the external service (see ADR 0004). A worker partitioned from the server keeps running its attempt after the lease is reassigned.
- A failed step is not compensated; its effect is treated as not applied. Design activities so that failure means nothing happened, or add an explicit cleanup step.
- Cron is UTC only, five fields, no seconds. Schedules never replay runs missed while paused or while the server was down: they fire once and count the misses.
- Timers and timeouts use the server clock. A clock that jumps backwards delays them; the engine does not compensate.
- Code workflows are Python and must be deterministic. The lint is a guard rail, not a proof (it does not follow aliases such as `from datetime import datetime as D`; it also cannot see a slow or non-terminating workflow function, which blocks the single writer); replay verification during migration is the authority.
- Declarative definitions: at most 500 steps, fan-out of at most 10,000 items, payloads up to 1 MiB each.

## Operations
- No built-in log shipping, tracing export, or alerting. Metrics are Prometheus text; logs are JSON lines on stderr.
- Backups are online and consistent (SQLite backup API) but written to a directory on the server's own disk; moving them off-host is the operator's job. Restore is a file copy with the server stopped.
- No power-loss testing. Durability across power loss relies on SQLite `synchronous=FULL` and a storage stack that honours fsync.
- No schema downgrade.
- Windows is unsupported (the single-owner lock uses `fcntl`). Tested only on Linux with CPython 3.13.

## Security
See `SECURITY.md`: no independent review, webhook secrets stored recoverably, no encryption at rest, no per-tenant request-rate quota.

## Not implemented
Multi-region operation, a web console, protobuf or gRPC interfaces, pluggable storage backends, connector marketplace. The "connector interface" is the worker protocol plus the simulated-service contract; there are no production connectors to real third-party systems.
