# ADR 0002: Event-sourced histories with full deterministic replay per decision

Status: accepted

## Context
Workflow state must survive worker and server death, and a new version of the server must be able to resume an execution it did not start. Snapshotting process memory is not portable.

## Decision
The only source of truth for an execution is its append-only event history. Workflow code is a generator re-executed from the start on every decision, fed the recorded history in batches (a batch ends at `DecisionCompleted`). For every historical batch the commands the code issues must equal the commands recorded in it, otherwise `NondeterminismError` is raised and the execution is marked stuck, not failed. Only commands issued in the final pending batch are new.

## Consequences
- Resumption after a crash is just "run the next decision"; there is no separate recovery path.
- Cost of a decision is O(history length). There is no continue-as-new. A configurable history limit terminates runaway executions. Measured replay cost is in `BENCHMARKS.md`.
- Workflow code must be deterministic. A static lint rejects the common violations (clock, randomness, I/O, threads); replay verification is the authority and is used for version migration.
- Damaged histories are quarantined: replay and projection report them as `NondeterminismError` / `HistoryCorrupt` instead of crashing request handling (found by fuzzing, regression test in `tests/integration/test_engine_lifecycle.py`).
