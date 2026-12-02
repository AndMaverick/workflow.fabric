# Evolution record

What changed in this codebase, why, and what is still open. Everything here was checked against `git log`, `git show --stat`, the source or a command run for this document; items that could not be verified are marked as such. Commit hashes are from this repository's unrewritten history (19 commits, 2026-12-01 to 2026-12-02, one author identity). Defect numbers 1 to 24 are those used in `STATUS.md` and `DOSSIER.md` section 7; R4-01 to R4-06 are the Round IV review ids in `docs/REVIEW.md` (R4-01 is defect 19, R4-02 is 20, R4-03 is 21, R4-04 is 22, R4-05 is 23, R4-06 is 24).

## 1. Defect and correction index

### 1.1 The twelve hardest, strongest first

| # | id | symptom | root cause | fixing commit | source | regression tests | why it is hard |
|---|---|---|---|---|---|---|---|
| 1 | R4-01 (19) | A handled failure in a nested transaction turned the outer commit into a silent ROLLBACK that returned success: `publish_event` reported executions that were never stored; failed schedule fires never advanced; a failed COMMIT wedged the connection | Nested `tx()` shared one transaction and a "poisoned" flag; error paths (failed ROLLBACK, failed COMMIT, exception from a fault hook) left the flag or an open transaction behind | `0e9c1b1` | `src/workflow_fabric/store/db.py` (`Database.tx`, `savepoint`); reached through `publish_event` and schedule firing, which needed no change | `tests/integration/test_round4_regressions.py`: `test_a_handled_inner_failure_discards_only_the_inner_scope`, `test_an_inner_failure_that_propagates_still_rolls_back_everything`, `test_three_levels_of_nesting_unwind_one_scope_at_a_time`, `test_a_base_exception_in_an_inner_scope_is_contained_the_same_way`, `test_a_rollback_that_itself_fails_leaves_no_poison_behind`, `test_a_failed_commit_does_not_wedge_the_database`, `test_threads_that_handle_nested_failures_never_lose_or_leak_rows`, `test_publish_event_reports_only_executions_that_were_really_started`, `test_a_schedule_whose_start_fails_advances_and_counts_the_miss_instead_of_retrying_every_tick` and four more in the same file | Integrity under error paths. The acknowledged-but-lost write is invisible unless the test checks storage after the acknowledgement. A previous fix (defect 14) had already passed review; the same class survived on other paths |
| 2 | 14 | After an outer transaction rolled back, the next unrelated commit was rolled back while its caller was told it succeeded | The poison flag was cleared only on a successful outer exit | `48ba15c` | `store/db.py` | `tests/integration/test_recovery_integrity.py::test_a_failed_nested_transaction_does_not_doom_the_next_unrelated_commit` | Concurrency and timing: a background ticker opening a transaction every few hundred milliseconds hid it until replies got fast enough for a request to follow a failed one directly |
| 3 | R4-05 (23) | One due item that raised stopped the whole `tick` (timers, deadlines, lease expiry, schedules, all tenants) on every tick | Each due item ran in the tick's own loop; the failing row stayed first, so it failed again next tick. Reproduced with stored event data that is not valid JSON | `0e9c1b1` | `engine/service.py` (`Engine.isolate`), `engine/tasks.py` (`expire`), `engine/schedules.py` | `test_an_execution_with_a_damaged_history_is_quarantined_and_does_not_block_the_tick`, `test_an_unexpected_failure_in_one_item_does_not_stop_the_others` (both in `test_round4_regressions.py`) | Crash recovery and availability: one poisoned row in a shared loop is a tenant-wide outage |
| 4 | R4-02 (20) | Eligible tasks behind 200 ineligible ones were never leased; a paused queue with 200 or more tasks starved every other queue of the tenant | Dispatch read the first 200 candidates and filtered in Python | `0e9c1b1` | `engine/tasks.py` (`TaskQueue._select`) | `test_eligible_work_behind_a_full_window_of_ineligible_tasks_still_runs` (4 parametrized variants), `test_the_scan_still_respects_priority_and_arrival_order_across_pages` | Scheduling fairness plus ordering: keyset paging must keep priority then arrival order across pages |
| 5 | R4-04 (22) | Any holder of the execute permission could decide an approval by sending the signal `approval.<step>`, skipping the approve permission, the role check and the audit record | Approvals and user signals shared one signal namespace | `0e9c1b1` | `engine/service.py`, `engine/integration.py` | `test_an_approval_cannot_be_given_by_sending_the_reserved_signal_directly`, `test_an_approval_sent_before_the_request_exists_cannot_be_buffered`, `test_a_webhook_cannot_be_configured_to_deliver_an_approval_signal`, `test_approvals_api_over_http_is_the_only_route_for_an_operator_to_see_an_approval_move` | Security: the bypass is a design interaction between the signal buffer and the approval step, not a missing check on one route. It also changed behaviour for webhooks (documented in `CHANGELOG.md`) |
| 6 | R4-06 (24) | An execution started with the id `<parent>/<step>` made the child insert raise `sqlite3.IntegrityError`, wedging the parent and, through R4-05, the tick for every tenant | Child ids are derived from the parent id and the step key and could be claimed by a caller first; `IntegrityError` was not a `FabricError` so no handler caught it | `0e9c1b1` | `engine/service.py` | `test_a_child_whose_execution_id_is_taken_fails_cleanly_and_the_engine_keeps_ticking` | Replay determinism: the failure must be recorded as history so the parent decides on it the same way on every replay |
| 7 | 16 | A worker with full slots slept a whole poll interval, throttling one worker to one batch per interval (13 to about 100 workflows per second after the fix, `DOSSIER.md` section 7) | The poll loop waited on the stop event only | `6b5661e` (test `076dd32`) | `worker/sdk.py` (`Worker`) | `tests/integration/test_worker_sdk.py::test_a_freed_slot_is_refilled_at_once_not_after_the_poll_interval` | Concurrency: a lost wake-up; the symptom is throughput, not an error |
| 8 | 15 | Every reply on a kept-alive connection took about 40 ms | Headers and body were separate writes; Nagle's algorithm with delayed ACK | `48ba15c` | `server/app.py` (`TCP_NODELAY` on accepted connections) | `tests/server/test_api_core.py::test_replies_are_not_held_back_by_nagle_and_delayed_ack` | Protocol framing: invisible to functional tests, found by benchmarking (idle start-to-close about 190 ms down to about 14 ms) |
| 9 | 13 | A damaged stored history crashed describe and the integrity checker, failing every request that touched the execution | Replay and projection raised raw `KeyError` | `414c246` | `errors.py` (`HistoryCorrupt`), `engine/service.py`, `core/projection.py`, `core/runner.py` | `tests/integration/test_engine_lifecycle.py::test_a_damaged_history_quarantines_the_execution_instead_of_failing_every_request`; `tests/integration/test_recovery_integrity.py::test_the_integrity_checker_reports_each_kind_of_damaged_derived_state` | Replay determinism and integrity: a bad history must be isolated and still describable |
| 10 | 11 and 12 (SECURITY.md items 4 and 5) | Conflicting duplicate `Content-Length` headers accepted; an oversized body was answered with a connection reset instead of 413 | HTTP framing left to the standard library defaults; the server closed without reading the body | `601c97c` (code and tests were first committed together; see 1.3) | `server/app.py` (header check, bounded drain of an unread body) | `tests/server/test_api_core.py::test_content_type_and_size_and_framing_rules`; `tests/security/test_server_security.py::test_raw_protocol_abuse_leaves_the_server_healthy`, `::test_oversized_webhook_bodies_are_refused_before_any_signature_work` | Protocol framing and request smuggling surface |
| 11 | R4-03 (21) | `RetryPolicy.delay` raised `OverflowError` at hundreds of attempts with a large backoff; the failure report could not be recorded and lease expiry stopped inside `tick` | `backoff ** (attempt - 1)` left the float range before `max_attempts` (up to 1000) | `0e9c1b1` | `core/retry.py` | `test_retry_delay_never_overflows` (parametrized), `test_an_activity_can_fail_hundreds_of_times_with_a_large_backoff_without_wedging_the_engine` | Numeric edge that propagates into the crash-recovery path |
| 12 | 18 | A heartbeat-timeout margin in a process fault test was too small for an overloaded host (the lease was lost before the second attempt) | Test margin, not product code; reproduced under CPU load before and after | `898704e` | `tests/fault/test_process_faults.py` | The test itself: `test_worker_sigkilled_after_its_effect_but_before_reporting` (heartbeat 3.0 s; its assertion that exactly the second attempt completes is unchanged) | Timing under load; recorded as a defect because it made a correct system look broken |

### 1.2 The rest

| id | symptom | fixing commit | source | regression test | status of verification |
|---|---|---|---|---|---|
| 17 | Dispatch scanned all queued tasks to find tenants with work | `48ba15c` (per-tenant `EXISTS` probe); the remaining queue-depth cost is documented in `LIMITATIONS.md` | `engine/tasks.py` | no dedicated test; measured by `bench/bench_engine.py` (results `bench/results/engine_dispatch.json`) | commit and diff verified |
| 9 (earlier numbering) | `//v1/...` reached a handler (the standard library collapses leading slashes) | `601c97c` | `server/app.py` (route on the original request target) | `tests/security/test_server_security.py::test_routing_edge_cases_never_match_unintended_handlers` | verified |
| 10 (earlier numbering) | malformed query string returned 500 | `601c97c` | `server/app.py` | `tests/security/test_server_security.py::test_too_many_or_malformed_query_parameters_are_400` | verified |
| 8 (earlier numbering) | requests with no credentials counted toward the failed-login lockout | `601c97c` | `server/auth.py`, `server/app.py` | `test_every_protected_route_rejects_a_missing_token_with_401` and `test_repeated_bad_credentials_trigger_a_lockout_that_expires` (`tests/security/test_server_security.py`) | commit verified; test pairing is by subject, not by a documented link |
| 7 | backup inside an open transaction hung | `601c97c` (guard `a backup cannot run inside a transaction` in `store/db.py`; the backup method itself first appeared in `42686fe`) | `store/db.py` | `tests/server/test_api_core.py::test_online_backup_is_a_consistent_openable_database` covers backup; no test was found that asserts the refusal by name | partly verified |
| 1 to 6 | simulator batch events diverged on replay; KeyError on a failed `when` compile; fan-out compensation round trip; late completion after the final timeout; signal redelivery after close; determinism lint on a parameter named `input` | these were found and fixed while the Round I commits (`034662f` to `1489530`) were being built, and no separate fixing commit exists | `testing/`, `core/` | not verified in this pass: candidate tests exist (for example `tests/unit/test_dag.py::test_fanout_items_are_compensated_in_reverse_order`, `::test_late_signal_after_timeout_is_not_swallowed_by_abandoned_waiter`) but the documents do not name the test for each defect, so no pairing is claimed | commit not separable; tests not paired |

### 1.3 A note on what the history can and cannot show

Defects 1 to 13 were found while the software was first being written and tested. Their corrections are part of the commits that first contain the surrounding code (for the server defects, `601c97c`), so `git log` shows no separate "before" state for them. Only defects 14 to 24 have a genuine before and after in history (`48ba15c`, `6b5661e`, `0e9c1b1`). The index does not pretend otherwise.

## 2. Architectural evolution (real changes, from `git log`)

| area | earlier approach | later approach | commits | why |
|---|---|---|---|---|
| Transaction nesting | `Database.tx` nested inside one SQLite transaction and marked the whole nest "poisoned" when an inner scope failed, so the outer commit became a rollback by design (an existing test asserted this "by design") | First the flag was reset when the outer scope rolled back (`self._poisoned = False`, one line); then nested `tx()` became SAVEPOINTs with no flag, and the test that pinned the old behaviour was changed to assert the new one | introduced `42686fe`; reset `48ba15c`; savepoints `0e9c1b1` (`tests/integration/test_recovery_integrity.py` changed, 8 lines) | The first fix cured one sequence; an independent review showed the design itself lost acknowledged writes |
| Dispatch candidate selection | `SELECT DISTINCT tenant` over every queued task, then a window of the first 200 candidates filtered in Python | per-tenant `EXISTS` probe that stops at the first eligible task; then keyset paging on `(priority, id)` with paused queues and `cost > free` filtered in SQL | probe `48ba15c`; paging `0e9c1b1` | The first change removed a queue-depth scan; the second removed a starvation window. A queue-depth cost remains (section 4) |
| Worker poll loop | `self._stop.wait(backoff)`: sleep a full interval even when a slot frees | a `threading.Event` set when an activity finishes or the worker stops | `6b5661e` | Throughput of a single worker; benchmark records changed in the same commit |
| Tick failure handling | each due item ran in `with self.db.tx():` inside the tick loop | `with self.e.isolate("lease_expiry"), self.db.tx():` (and the same for start-to-close, schedule-to-close and the other due kinds): an unexpected failure rolls that item back, is counted in `fabric_tick_item_failures_total` and logged at most once a minute per kind | `0e9c1b1` | One failing row had stopped every tenant's timers |
| Retry delay | `min(max_interval, initial_interval * backoff ** (attempt - 1))` | the power is computed inside `try`; `OverflowError` means the cap | `0e9c1b1` | Float range ends before `max_attempts` |
| Server reply path | two writes per reply with default socket options | `TCP_NODELAY` on accepted connections | `48ba15c` | About 40 ms per reply |
| Signal namespace | `approval.*` signals accepted from any caller with the execute permission | the namespace is reserved; `decide_approval` uses an internal path | `0e9c1b1` | Authorization bypass (R4-04) |

## 3. Distinctive material

Problems here are specific enough to be used as evaluation or training tasks. No claim is made about other products.

| subject | where | what is hard | exercised by |
|---|---|---|---|
| Deterministic replay of workflow code against a recorded history, with batch boundaries and command matching | `core/runner.py` (`replay`, `_run_batch`, `_split_batches`, `_recorded_commands`), `core/compat.py` (`replay_check`, `can_replay`) | A decision is a pure function of the history; replay must report divergence (an edited workflow, a clock-derived input) without accepting a history it cannot reproduce | `tests/unit/test_runner.py` (for example `test_changed_input_is_detected`, `test_extra_command_in_historical_batch_is_detected`), `tests/integration/test_recovery_integrity.py::test_replaying_a_finished_history_is_stable_and_detects_an_edited_workflow` |
| Interrupted run equals uninterrupted run | `engine/service.py` (`Engine._decide`, `recover`), `store/db.py` | A workflow stopped twice mid-flight and reopened must produce the same history as a run that was never interrupted, apart from the one attempt failure the lease expiry causes | `tests/integration/test_recovery_integrity.py` (interrupted-run tests) |
| Leases, heartbeats and fencing of late reports | `engine/tasks.py` (`TaskQueue.poll`, `_owned`, `complete`, `fail`, `expire`), ADR 0009 | A late report from an expired attempt must be fenced, a repeat of the winning report must be a no-op, exactly one completion is recorded | `tests/integration/test_round4_sequences.py::test_a_late_report_from_an_expired_attempt_is_fenced_and_a_repeat_of_the_winning_report_is_a_noop`, `tests/integration/test_concurrency.py::test_lease_expiry_racing_the_late_completion_never_double_counts` |
| Weighted fair dispatch with priorities, capabilities, concurrency keys and paging | `engine/tasks.py` (`TaskQueue._select`), ADR 0005 | Fair shares across tenants while skipping ineligible work without starving anything | `tests/integration/test_scheduling.py`, `test_round4_regressions.py` (dispatch tests) |
| Random interleavings of everything that can happen to running workflows, with integrity and exact replay checked after every step | `tests/property/test_engine_state_machine.py` | Worker reports, duplicates, stale attempts, clock jumps, ticks, signals, approvals, cancel, pause and terminate against a workflow with a saga, fan-out, timer, signal, approval and child | that file (400 examples of 60 steps at the thorough profile in Round IV; the default profile runs in the full suite) |
| Real-process crash tests with an offline verification | `tests/fault/test_process_faults.py`, `tests/fault/test_lifecycle.py`, ADR 0008 | SIGKILL of server and workers at named points; afterwards every external effect happened exactly once, SQLite is intact, derived tables agree, and every history replays with exactly the recorded commands | those two files |
| Savepoint-based nested transactions with failing COMMIT and ROLLBACK | `store/db.py` (`Database.tx`, `savepoint`) | Error paths of the error paths | `test_round4_regressions.py` (13 tests) |

## 4. Unresolved engineering challenges (kept on purpose)

Each is stated in `docs/LIMITATIONS.md` unless another source is named.

- Decision cost is O(history): each decision replays the whole history and there is no continue-as-new (`LIMITATIONS.md`; measured about 37 ms p50 at about 1,000 events and about 147 ms at about 3,000, `docs/BENCHMARKS.md`). Refactoring candidate: snapshotting or continue-as-new.
- One writer, one SQLite connection, one server process per database (ADR 0001). No clustering or failover.
- Dispatch still scales with queued tasks of a tenant (measured poll p50 2.5 ms at 5,000 queued); tasks no worker can run because of capabilities are re-read on every poll. Refactoring candidate: an eligibility index (`engine/tasks.py`).
- At-least-once activity delivery; a lease whose reply was lost in a crash is recovered only after the heartbeat timeout (ADR 0009, `docs/REVIEW.md`).
- Strict priority inside a tenant can starve low priority tasks.
- Determinism lint does not follow aliases, and replay detects divergence in commands only (`docs/REVIEW.md`).
- Workflow code that never returns blocks the single writer; there is no per-decision time limit.
- Read endpoints are not one snapshot.
- `Database.__init__` keeps the connection and lock file open if migration refuses a newer schema, until the exception is released.
- Static analysis findings not fixed: 17 `ruff` findings (4 in `src`) and 76 `mypy` errors in 9 files (`docs/REVIEW.md`).
- Not tested: power loss, real disk full, soak runs, TLS scanning, penetration test, Docker build and compose, the CI workflow (`STATUS.md`).
- Benchmarks were not rerun after the Round IV dispatch and transaction changes (`STATUS.md`).
- Backward compatibility of stored histories is checked for three earlier commits and one workflow shape only (section 5.3); no schema migration is exercised by that check, because all four migrations already existed at those commits.

## 5. Reproducibility

### 5.1 Commands

```
python3.13 -m venv .venv && . .venv/bin/activate && pip install -r requirements-dev.txt
python -m pytest -q -p no:cacheprovider                 # full suite, default Hypothesis profile
HYPOTHESIS_PROFILE=thorough python -m pytest -q         # thorough profile (Round IV run: docs/REVIEW.md)
python -m pytest tests/fault -q                         # real-process kill tests
coverage run -m pytest -q && coverage combine && coverage report
python -m bench.bench_engine --which throughput         # benchmarks, see docs/BENCHMARKS.md
python tools/measure.py --coverage cov.json             # regenerate docs/MEASUREMENTS.md
python tools/verify_history_compat.py 2bc80a9           # histories written by an earlier commit, replayed now
```

No build step: the package is pure Python with no third-party runtime dependencies (`pip install .` was run in a clean virtual environment in Round III).

### 5.2 Full suite, this run

Run once, `python -m pytest -q -p no:cacheprovider` from the repository's own virtual environment, at commit `1e675d7` plus the uncommitted verification tool described below, default Hypothesis profile, no coverage, no `-x`.

- Result: 606 passed, 0 failed, 0 skipped, 0 errors. The configuration in `pyproject.toml` (`addopts = "-ra -q --strict-markers"`) plus `-q` suppresses pytest's summary line, so the count is from the 606 progress dots (606 collected, 606 dots, exit status 0).
- Duration: 129 s wall clock (start and end timestamps taken around the command).
- Load: 1-minute load average 2.58 at start and 3.00 at the end, on a 2 CPU machine shared with other jobs.
- This is the first full run after the Round IV test-only fix to the stateful test, which `STATUS.md` previously recorded as not rerun.
- The system `python` of the machine lacks the development dependencies (`hypothesis`); a first attempt with it failed at collection (`ModuleNotFoundError`, exit 4, no tests ran) and is not counted as a run.

### 5.3 History written by an earlier commit, replayed by the current engine

`tools/verify_history_compat.py <commit>` extracts that commit's `src` with `git archive`, runs a child process on that code to create a database, then opens the file with the current code. The database holds four executions of one workflow that uses an activity with compensation, a timer, a signal, an approval, a fan-out and a child workflow: one completed, one ended failed (a fan-out activity failed without retry), one mid-flight (first activity done, later activities leased and never reported, timer fired, approval and signal pending, child started) and one just started. The current code then checks SQLite integrity and derived-table integrity, replays every history (including the child executions) under the current interpreter requiring exactly the recorded commands, runs `recover()`, finishes the in-flight executions, and checks again.

| earlier commit | migrations in the file | integrity as opened | replay as opened | finished by current code | integrity and replay after | closed histories unchanged |
|---|---|---|---|---|---|---|
| `7a56c5c` | 1 to 4 | clean | all ok | completed, failed, completed, completed | clean, all ok | yes |
| `898704e` | 1 to 4 | clean | all ok | same | clean, all ok | yes |
| `2bc80a9` | 1 to 4 | clean | all ok | same | clean, all ok | yes |

The check ran in under one second per commit. It passed for all three. What it does not show: compatibility with commits before `7a56c5c`, other workflow shapes, code workflows (as opposed to the declarative definition used here), or a schema change (none exists in this history). It is a tool and not part of the test suite, so the collected test count is unchanged (606); `docs/MEASUREMENTS.md` was generated before the tool was added and does not count it.
