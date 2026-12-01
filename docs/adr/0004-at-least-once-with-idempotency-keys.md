# ADR 0004: At-least-once activity delivery with idempotency keys; no exactly-once claim

Status: accepted

## Context
A worker can die after applying an external effect and before reporting it. No protocol can distinguish that from dying before applying it.

## Decision
Activities are delivered at least once. Every task carries a stable idempotency key `tenant/execution/step-key` that is identical across attempts. The documented contract is: an effect that must not be duplicated passes the key to the external service, which applies the first call with a key once and returns the stored result for later calls. Completion reports are idempotent per attempt and fenced by attempt number and lease owner.

## Consequences
- "Exactly once" is claimed only for effects that follow the contract. The simulated services in `sim/services.py` implement the contract; process tests SIGKILL a worker after its effect and assert exactly one effect, with a negative control that omits the key and produces two.
- A failed step's own effect is treated as not applied (not compensated); see `LIMITATIONS.md`.
