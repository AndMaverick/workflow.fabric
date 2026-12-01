# workflow.fabric status

Checkpoint, 2026-12-01. New software, not yet released. No production use. Evidence only.

## Verified (362 tests collected, all passing: unit 235, integration 101, e2e 20, property 6)

Run on Python 3.13 in a local venv. Coverage has NOT been measured yet. Benchmarks have NOT been run.
Source is about 5.8k lines under `src/`, about 2.9k lines under `tests/` (raw `wc -l`, includes blanks).

- Expression language (safe, AST whitelist, step budget), typed input schema, retry policy with deterministic jitter.
- Workflow definitions (JSON and Python DSL): validation, dependency inference, cycle detection with path, topological order and levels, round trip.
- Replay runner: batch-by-`DecisionCompleted` replay, nondeterminism detection (changed, missing, extra commands, changed results), `side_effect`, `patched`, signals, cancellation, futures (`all`, `any`), determinism lint.
- DAG interpreter: conditions, fan-out with bounded concurrency, fan-in, child workflows, timers, signals, approvals, saga compensation in exact reverse completion order, cancellation.
- In-memory simulator plus Hypothesis properties: DAG validity and scheduling order, saga order, replay of every prefix, projection equals live state.
- SQLite store (WAL, migrations 1 to 3), engine: atomic decisions, idempotent start, quotas, tenant isolation, pause/resume, terminate, redecide, migrate with replay-based compatibility, history limit, integrity checker.
- Task queue: worker registration, capability and queue dispatch, slots, priority, weighted fair scheduling across tenants (measured shares within 2 to 3 points in tests), concurrency keys, queue pause, leases, heartbeats, retries with backoff, start-to-close and schedule-to-close timeouts, stale-lease fencing, graceful release.
- Cron and interval schedules, webhook ingestion with HMAC signature, replay window, secret rotation and dedupe, event triggers.
- Worker SDK (auto heartbeat, cancel flag), simulated services with idempotency-key contract and fault scripting (including "effect applied, response lost"), three business workflows (order fulfilment saga, loan approval, data pipeline) plus a code workflow (dunning), all with e2e tests.

## Defects found and fixed so far (each has a regression test)
1. Simulator wrote engine-made resolution events inside the decision batch; replay diverged.
2. Definition analysis raised KeyError when a `when` expression failed to compile.
3. Fan-out compensation did not round trip through `to_dict`.
4. A worker's late completion after a final timeout was acknowledged as a duplicate; tasks now have a distinct `failed` state.
5. Signal redelivery after execution close raised an error; dedupe now precedes the status check.
6. Determinism lint flagged a parameter named `input`; builtins are now flagged only when called.

## Partial
- Engine has `tick()` but no background ticker thread outside tests.
- Unused leftovers to tidy: none known after last cleanup, but a full code review pass has not happened.

## Not started
HTTP server (token auth, tenant isolation, health, readiness, metrics, structured logs, graceful shutdown), typed client, CLI, real-process fault tests (SIGKILL worker, server restart), concurrency tests with real threads against one engine, security and fuzz test suites, benchmarks under `bench/`, coverage measurement, Dockerfile, docker-compose, CI workflow, lockfile, SBOM and licence inventory, tools/ measurement script, all docs (README, ARCHITECTURE, DEVELOPMENT, OPERATIONS, SECURITY, TESTING, BENCHMARKS, LIMITATIONS, CHANGELOG, ADRs, API and data model docs, troubleshooting), DOSSIER.md.

## Known gaps to document in LIMITATIONS
- A failed step is not compensated (its effect is treated as not applied).
- Each decision replays the full history, so cost is O(history) per decision; no continue-as-new.
- Single server process per database (file lock); one SQLite connection serialises all access.
- Strict priority only within a tenant; low priority can starve inside a tenant.
- Approval listing scans marker events for the tenant (indexed by type only).

## Next steps, in order
1. `workflow_fabric/server/app.py`: ThreadingHTTPServer, `/v1` routes, bearer tokens (hashed, roles, tenant bound), `/healthz`, `/readyz`, `/metrics`, JSON logs, SIGTERM graceful shutdown, background ticker thread.
2. `client.py` (same method names as `worker.sdk.Transport`) and `cli.py` (`fabric` entry point).
3. HTTP integration tests, security tests (cross-tenant, auth, webhook forgery), restart tests.
4. Process fault tests: SIGKILL a worker subprocess mid-activity and assert exactly one external effect; kill and restart the server mid-execution.
5. Real-thread concurrency tests and fuzz tests for definitions, expressions and JSON bodies.
6. Coverage with `coverage run` (branch on), then fix the weakest critical paths.
7. `bench/` scripts with fixed seeds and results JSON including environment and commit.
8. Docs, ADRs, Dockerfile, compose, CI, lockfile (`pip freeze`), SBOM (`cyclonedx-py`), `tools/measure.py`, DOSSIER.md.

## How to run
```
python3 -m venv .venv && . .venv/bin/activate
pip install -r requirements-dev.txt   # not yet created; for now: pip install pytest==9.1.1 hypothesis==6.170.27 coverage==7.18.0 pytest-timeout
python -m pytest -q                    # about 1 to 2 minutes; HYPOTHESIS_PROFILE=thorough for more examples
```
Tests import from `src/` through `tests/conftest.py`, so no install step is needed.
