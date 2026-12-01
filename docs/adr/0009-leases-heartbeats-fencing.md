# ADR 0009: Lease-based task ownership with heartbeats and attempt fencing

Status: accepted

## Decision
Polling leases a task to a worker for `heartbeat` seconds and increments the attempt. Workers renew by heartbeat (the SDK does this automatically). A lease that lapses is failed immediately with `LeaseExpired` and retried according to the retry policy without waiting for backoff. Every report names worker and attempt; reports for an attempt the worker no longer holds raise `StaleLease`. A completion for an already-done attempt is accepted as a duplicate, so retrying a lost acknowledgement is safe. Graceful release and deregistration return tasks without consuming an attempt.

## Consequences
- A worker that is slow but alive keeps its lease; a dead one is detected within one heartbeat interval plus one server tick.
- A partitioned worker may finish an attempt that was already reassigned; the effect happens twice unless the idempotency contract is followed (ADR 0004).
