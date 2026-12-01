# ADR 0001: SQLite as the only store, one process owns one database

Status: accepted

## Context
The platform needs transactional storage for histories, task queues, timers, schedules and tokens. The decision step of a workflow must commit atomically with the event that caused it, and with the task rows it creates. Operating a separate database server would add a deployment dependency and make the atomicity guarantee depend on a network round trip.

## Decision
Use SQLite (standard library `sqlite3`) in WAL mode with `synchronous=FULL`. One server process owns one database file, enforced with an exclusive `flock` on `<db>.lock`. All access goes through one connection guarded by a re-entrant lock; every public engine method is one `BEGIN IMMEDIATE` transaction.

## Consequences
- An acknowledged commit survives process death (verified by the SIGKILL tests) and, on a filesystem that honours fsync, power loss. Power loss itself was not tested.
- Atomicity of "history append + decision + new tasks" is a property of one transaction, not of a protocol.
- Throughput is bounded by one writer and by fsync latency. Measured figures are in `BENCHMARKS.md`.
- No horizontal scale of the control plane and no automatic failover. Recovery is restart on the same volume. This is listed in `LIMITATIONS.md`.
- A second server process on the same file is refused (tested).
