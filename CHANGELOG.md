# Changelog

New software; there are no releases and no deployments. Version 0.1.0 is the in-development version in `pyproject.toml`. Entries follow the real commit history of this repository (`git log`); dates are commit dates.

## Round IV, independent review (2026-12-02)

Full evidence in `docs/REVIEW.md`. Each fix has a regression test in `tests/integration/test_round4_regressions.py`.

Fixed
- **Store (critical, data loss): nested transactions are now savepoints.** A handled failure in an inner `tx()` no longer turns the outer commit into a silent rollback (it had made `publish_event` report executions that were never stored and kept failed schedule fires from advancing). A failed COMMIT no longer leaves the connection in an open transaction, a failed ROLLBACK no longer masks the real error or leaves state behind, and `savepoint()` outside a transaction is a real transaction. The old test that asserted the silent rollback "by design" now asserts the corrected behaviour.
- **Dispatch (high):** candidates are read in pages until an eligible task is found, so eligible work is no longer hidden behind 200 ineligible tasks (capability mismatch, paused queue, concurrency limit, cost above free slots); paused queues and oversized tasks are filtered in SQL.
- **Approvals (high):** signal names starting with `approval.` are reserved for the approvals API (HTTP signal route, webhook signal actions).
- **Tick (high):** a due item that fails no longer stops the others (`Engine.isolate`, counter `fabric_tick_item_failures_total`); stored event data that is not JSON quarantines the execution as stuck instead of raising on every tick.
- **Children (high):** an existing execution with the id a child needs now fails that child with `conflict` instead of raising an `IntegrityError` that wedged the parent and the tick.
- **Retry (medium):** `RetryPolicy.delay` no longer overflows at hundreds of attempts with a large backoff.

Added
- `tests/integration/test_round4_sequences.py` (9 characterisation tests of unusual event sequences), `tests/property/test_engine_state_machine.py` (stateful interleavings with integrity and exact-replay invariants), `docs/REVIEW.md`; limitations updated.

## Round III, completion (2026-12-01 to 2026-12-02)

Fixed
- **Store: a failed nested transaction silently doomed the next successful commit.** `Database.tx` marks the outer transaction poisoned when an inner one fails, but the flag was cleared only on a successful outer exit. After an outer transaction rolled back, the flag stayed set and the next unrelated transaction was rolled back at commit while its caller was told it had succeeded. The background ticker, which opens a transaction every few hundred milliseconds, most likely absorbed the damage in the old timing, which hid it; it surfaced when replies became fast enough that a request could follow a failed one directly. Regression tests: `test_a_failed_nested_transaction_does_not_doom_the_next_unrelated_commit` and the definitions API test that exposed it.
- **Server: 40 ms added to every reply on a kept-alive connection** (Nagle plus delayed ACK between header and body writes). `TCP_NODELAY` now set on accepted connections. Regression test: `test_replies_are_not_held_back_by_nagle_and_delayed_ack`.
- **Worker SDK: freed slots were refilled only once per poll interval.** The poll loop now wakes when an activity finishes or the worker stops. Regression test: `test_a_freed_slot_is_refilled_at_once_not_after_the_poll_interval`.
- **Dispatch:** finding the tenants that have work no longer scans every queued task (one probe per tenant that stops at the first eligible task).
- Test: the kill-after-effect fault test used a 1 s heartbeat that lost its lease on an overloaded host; widened to 3 s (the assertion that exactly the second attempt completes is unchanged).

Added
- Tests: integrity checker against ten kinds of damaged derived state; a workflow stopped twice mid-flight and reopened produces the same history as an uninterrupted run; replay stability and divergence detection; backup restore drill; newer-schema refusal; real-process lifecycle tests (failure, server and worker SIGKILL, human approval, completion; declined card with compensation).
- Benchmarks (`bench/`), `tools/measure.py`, Dockerfile, compose file, CI workflow, pinned development requirements and lockfile, CycloneDX SBOM, README, DEVELOPMENT, TESTING, BENCHMARKS, TROUBLESHOOTING, DEPENDENCIES, DOSSIER.

## Round II (2026-12-01)

- `414c246` Fuzz, concurrency, worker SDK and CLI tests; damaged-history quarantine; documentation set and ADRs.
- `7a56c5c` Real-process fault tests (SIGKILL of server and workers, crash points, exactly-once effects, offline replay verification); client reconnect on stale connections.
- `601c97c` HTTP server with token authentication and tenant isolation, typed client, `fabric` CLI, chaos hook, server and security tests.

## Round I (2026-12-01)

- `1489530` Worker SDK, simulated services, business workflows, end-to-end tests.
- `61124fc` Schedules, webhook ingestion with signature verification, event triggers.
- `961bd3c` Engine lifecycle: signals, cancel, pause, children, versions, atomicity.
- `42686fe` Store, migrations, engine service, task queue with leases, retries and fair dispatch.
- `c674f33` Projection fold and property tests.
- `034662f` Core: expression language, schema, retry, definitions with DAG validation, replay runner, DAG interpreter, simulator.

All commits are authored by AndMaverick. Earlier defects fixed in rounds I and II are listed in `STATUS.md` and `docs/SECURITY.md`.
