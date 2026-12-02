# Independent engineering review (Round IV)

Reviewer: not the builder of this repository. Evidence only; nothing here is a claim beyond what was run.

## Scope and method

Focus: deterministic execution and durable recovery. Read the engine, store, runner, dispatch, worker SDK and server loops as unfamiliar code; reproduced each suspected defect with a script before changing anything; wrote a failing regression test first; made the smallest fix; ran the suite. Added a stateful property test (random interleavings of worker reports, duplicates, stale attempts, clock jumps, ticks, signals, approvals, cancel, pause, terminate against a workflow with an activity saga, fan-out, timer, signal, approval and child steps, checking integrity and exact replay after every step).

## Baseline

Commit `2bc80a9`. Existing suite before any change: 566 passed in 136.5 s (load average about 4 on the shared machine).

## Independent check of the earlier rollback fix (`48ba15c`)

- Pre-fix code (`898704e`, extracted with `git archive`): handled inner failure, then an outer failure, then a normal commit: 0 rows stored after the acknowledged commit. Defect reproduced.
- The fix is correct for that sequence at `2bc80a9` (1 row). Attacking it with nested transactions, savepoints, failing ROLLBACK/COMMIT and exceptions raised by the fault hook found the same defect class still present on other paths: R4-01.

## Confirmed defects

| id | severity | defect | evidence at `2bc80a9` |
|---|---|---|---|
| R4-01 | critical | `Database.tx`: an inner transaction that failed and whose error the caller handled marked the outer transaction poisoned, so the outer `COMMIT` became a silent `ROLLBACK` that returned success. Reached in production code: `publish_event` (reported `started: ['trg:t1:ev-1']` while nothing, including the delivery row, was stored) and schedule firing (a failed start rolled back the `next_fire` update, so the schedule was retried on every tick and never counted a miss). Also: a `ROLLBACK` that itself failed left the poison flag set (the next acknowledged commit lost: 0 rows); a failed `COMMIT` (deferred constraint) left the transaction open so every later `tx()` failed with "cannot start a transaction within a transaction"; `savepoint()` outside a transaction was a non-immediate transaction. | scripts reproduced each; 13 regression tests |
| R4-02 | high | Dispatch read only the first 200 candidates and skipped ineligible ones in Python. With 205 ineligible tasks first (capability the worker lacks, paused queue, concurrency limit 0, cost above free slots) an eligible task behind them was never leased. A paused queue with 200+ tasks starved every other queue of the tenant indefinitely. | 4 variants, each `leased = []` |
| R4-03 | medium | `RetryPolicy.delay` raised `OverflowError` once `backoff ** (attempt-1)` left float range (backoff 3 at attempt about 647, backoff 10 at 310; `max_attempts` allows 1000). The failure report could not be recorded, and the expiry of that lease raised inside `tick`, stopping all later lease expiries. | `delay(3.0, 700)` raised |
| R4-04 | high | Any caller with the execute permission could send the signal `approval.<step>` through `POST /executions/{id}/signal`, deciding an approval without the approve permission, the approver-role check or the audit record, or buffering an approval before it was requested. | operator-equivalent raw signal completed the approval with `by: mallory` |
| R4-05 | high | One due item that raised stopped the whole `tick` (timers, deadlines, lease expiry, schedules for all tenants) on every tick, because the failing row stayed first. Reproduced with an execution whose stored event data is not valid JSON: `JSONDecodeError` every tick, a healthy timer behind it never fired. | tick raised 3 of 3 times; B stayed `running` |
| R4-06 | high | A child execution id is `<parent>/<step key>`; an execution started with that id first made the child insert raise `sqlite3.IntegrityError` (not a `FabricError`), wedging the parent and, through R4-05, the tick for every tenant. Needs only the execute permission. | `tick raised IntegrityError` |

## Corrected defects

All in the commit that adds `tests/integration/test_round4_regressions.py` (30 tests, each seen failing first; 26 of the 30 failed at `2bc80a9`, the other 4 are guards that already held).

- R4-01: `store/db.py`. Nested `tx()` is a SAVEPOINT: a failed inner scope is undone alone, the exception propagates, and a caller that handles it commits its own work. No poison flag. `COMMIT` failure rolls back before re-raising; `ROLLBACK` errors never mask the caller's error; a stray open transaction is rolled back before `BEGIN IMMEDIATE`; `savepoint()` is `tx()`. The existing test that pinned the old behaviour ("a handled inner failure with a successful outer still rolls the whole nest back, by design") was changed to assert the corrected behaviour (outer rows kept, inner rows discarded); the first half of that test is unchanged.
- R4-02: `engine/tasks.py`. Keyset paging past the window until an eligible task is found or the queue is exhausted; paused queues and `cost > free` filtered in SQL. Test also checks priority and arrival order across pages.
- R4-03: `core/retry.py`. Overflow means the cap. End-to-end test: 700 failed attempts at backoff 3.
- R4-04: `engine/service.py`, `engine/integration.py`. `approval.` signal names are reserved: refused by `signal()` (HTTP 400) and by webhook signal actions at creation; `decide_approval` uses the internal path. Behaviour change: a webhook that targeted an `approval.*` signal now fails; approvals go through the approvals API.
- R4-05: `engine/service.py`, `tasks.py`, `schedules.py`. Unparseable stored event data raises `HistoryCorrupt`, which quarantines the execution as stuck (as other history damage already did). `Engine.isolate()` wraps each due item's transaction in `tick`; an unexpected failure rolls that item back, is counted in `fabric_tick_item_failures_total` and logged at most once a minute per kind, and the other items proceed.
- R4-06: `engine/service.py`. A taken child id raises `Conflict` inside the existing handler, so the child is recorded as failed and the parent decides on it.

## Challenged and found sound (tests kept as guards)

`tests/integration/test_round4_sequences.py` (9 tests) and `tests/property/test_engine_state_machine.py`: timers fire in deadline order within one tick; buffered signals consumed in arrival order, dedupe; late report from an expired attempt fenced, repeat of the winning report is a no-op, one completion recorded; cancellation racing a running activity compensates in reverse order; a failing compensation is reported and the rest still run; retry delays and no early dispatch; approval cannot be decided twice or after timeout; cancel on a paused execution is held until resume. The stateful test ran 400 examples of 60 steps (thorough profile) and 60 (default) with no violation of integrity, exact replay, single resolution or refused-report-leaves-history-untouched after the fixes. Its one failure under the thorough profile was a flaw in the test (one worker id owns attempt 1 and later attempt 2 of a task, so "attempt 1 + 1" was a genuine report); the test now uses attempts far above `max_attempts`.

Lease expiry and the 30 s tail: reproduced as a test. A lease committed whose reply never reaches the worker (server killed between commit and response) holds the worker's slot until the heartbeat timeout (default 30 s), then returns immediately as the next attempt and consumes one attempt. Nothing in the protocol lets the worker report what it never received, so this is accepted (ADR 0009); it is the likely cause of the single 30 s drain recorded in `DOSSIER.md` (that run was not traced, so this is stated as consistent with the evidence, not proven).

## Quality gates

| gate | result |
|---|---|
| full suite, thorough Hypothesis profile (400 examples), under coverage | 605 passed, 1 failed (test flaw above, fixed; that test then passed alone at the thorough profile with the failing seed), 613 s at load average 3 to 5 |
| coverage (branch, subprocess-aware) | combined 95% (5,794 statements, 229 missed; 1,926 branches, 145 partial) |
| `bandit -r src -ll -s B608` (the CI command) | exit 0; unfiltered: 0 high, 5 medium (B608, reviewed in `TESTING.md`; the new dispatch SQL interpolates only `?` placeholders), 12 low |
| `pip-audit -r requirements-dev.lock` | no known vulnerabilities (network available). The runtime has no third-party dependencies |
| `ruff` (not configured in the repo; run from a scratch environment, rules E4 E7 E9 F) | 17 findings, 13 auto-fixable (unused imports and variables, one lambda assignment), 4 in `src`; none change behaviour; not fixed |
| `mypy` (not configured in the repo; defaults, `--ignore-missing-imports`) | 76 errors in 9 files: 42 `str | None` arguments where the route scope guarantees a tenant, 18 `func-returns-value`, 7 `Row | None` indexing; no defect found among them; not fixed |
| secret scan | no keys, tokens or committed database files in the tracked tree (`.gitignore` excludes `*.db`); the two B105/B107 hits are the simulated card tokens |
| Dockerfile, compose, CI | inspected only. The Dockerfile's `pip install` step was reproduced outside Docker with exactly the files it copies and produced a working wheel with the bundled definitions. Compose and CI have no defect found by reading. CI has no dependency audit step; actions are pinned by tag, not commit |

## Unexecuted checks

Docker build and compose, the GitHub Actions workflow, power-loss and real disk-full behaviour (a failed `COMMIT` is exercised by a deferred constraint, not by a full disk), soak runs, TLS scanning, and benchmarks after the dispatch and transaction changes (not rerun; `docs/BENCHMARKS.md` figures predate them). The review did not exercise `tests/fault` separately: those 15 tests ran inside the full run.

## Accepted limitations and low findings not fixed

- Orphaned lease after a lost reply, and a restarted worker with the same id waiting out its previous process's leases (above; `LIMITATIONS.md`).
- Determinism lint does not follow aliases (`from datetime import datetime as D`); replay detects divergence in commands only, so a workflow that reads the clock but acts the same way is not caught.
- Workflow code that never returns blocks the single writer; there is no per-decision time limit.
- Read endpoints are not one snapshot. A paused execution holds cancellation until resume.
- `Database.__init__` keeps the connection and lock file open if migration refuses a newer schema, until the exception is released (process exit in practice).
- `any()` over futures resolved in the same batch picks the lowest index, not the earliest event; deterministic on replay.
