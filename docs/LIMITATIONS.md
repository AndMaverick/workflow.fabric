# Known limitations

Stated plainly so nobody has to discover them.

## Scale and architecture
- One server process per database (enforced by a file lock). One SQLite connection serialises all access, so there is one writer and reads queue behind it. There is no clustering, replication or automatic failover; recovery is restart on the same storage, restore from a backup, or both.
- Each decision replays the whole history, so decision cost grows with history length. There is no continue-as-new. The default cap is 50,000 events per execution (configurable, per-tenant quota). Measured replay costs are in `BENCHMARKS.md`.
- The server is thread-per-connection with a connection cap (default 256). Long polls hold a connection each.
- Approval listing scans the marker events of the tenant (indexed by type only); a tenant with a very large number of open approvals will list slowly.
- Fair scheduling examines at most 200 candidate tasks per tenant per lease. Eligible tasks behind 200 ineligible ones are not seen until those clear.
- Strict priority inside a tenant: a steady stream of high-priority tasks can starve low-priority ones of the same tenant.

## Semantics
- Delivery of activities is at least once. Effects that must not repeat need the idempotency key passed to the external service (see ADR 0004). A worker partitioned from the server keeps running its attempt after the lease is reassigned.
- A failed step is not compensated; its effect is treated as not applied. Design activities so that failure means nothing happened, or add an explicit cleanup step.
- Cron is UTC only, five fields, no seconds. Schedules never replay runs missed while paused or while the server was down: they fire once and count the misses.
- Timers and timeouts use the server clock. A clock that jumps backwards delays them; the engine does not compensate.
- Code workflows are Python and must be deterministic. The lint is a guard rail, not a proof; replay verification during migration is the authority.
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
