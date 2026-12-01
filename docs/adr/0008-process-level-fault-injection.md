# ADR 0008: Crash testing with real SIGKILL and an opt-in chaos hook

Status: accepted

## Context
In-process fault injection cannot show that locks are released by the kernel, that SQLite recovers its WAL, or that sockets reset the way they do when a process dies.

## Decision
Fault tests spawn the real `fabric serve` and `fabric worker` processes and kill them with SIGKILL, from outside at chosen moments and from inside at named points through a chaos hook enabled only by `--chaos` (or `FABRIC_CHAOS` together with the flag path). Points sit inside uncommitted transactions (`after_start_event`, `after_lease`, `after_activity_completed`) and after commit but before the response (`http_response:<METHOD> <route>`). After each test the server is stopped, the database is opened in the test process, derived tables are cross-checked against histories, and every history is replayed under its workflow code.

## Consequences
- The hook is inert unless configured; a test asserts that. It must not be enabled in production.
- Power-loss and disk-full behaviour are not covered by this approach.
