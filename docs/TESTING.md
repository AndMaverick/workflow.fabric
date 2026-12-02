# Testing

## Methodology

The strategy is layered, deterministic wherever possible, and ends every process-level test with an offline verification of the database. Time is injected (`ManualClock`), so timers, leases, retries and timeouts are tested without sleeping; only the process tests use real time and real operating-system processes. Every defect found gets a regression test that was checked to fail without the fix.

| Layer | Items | What it covers |
|---|---|---|
| `tests/unit` | 235 | expression language, schema validation, retry policy, definition validation and DAG, replay runner, determinism lint |
| `tests/property` | 6 | Hypothesis properties: DAG validity, scheduling order, saga order, replay of every prefix of a history |
| `tests/integration` | 136 | engine lifecycle, task queue (leases, fencing, retries, timeouts, fairness), schedules, real-thread concurrency, worker SDK, recovery and integrity checker, backup restore |
| `tests/e2e` | 20 | bundled business workflows (order fulfilment with compensation and approval, loan approval, data pipeline, dunning) against the simulated services |
| `tests/server` | 62 | HTTP API through a real socket, client, CLI, graceful shutdown, docs consistency |
| `tests/security` | 52 | authentication, every route against every role, tenant isolation, webhook forgery, protocol abuse |
| `tests/fuzz` | 40 | Hypothesis fuzzing of definitions, expressions, histories and HTTP bodies |
| `tests/fault` | 15 | real server and worker processes killed with SIGKILL and SIGTERM; lifecycle tests |

Round IV added `tests/integration/test_round4_regressions.py` (30), `tests/integration/test_round4_sequences.py` (9) and `tests/property/test_engine_state_machine.py` (1 stateful test, 60 steps per example); the totals in the table above are Round III (566); at Round IV the collected total is 606 and the full thorough-profile run is described in `REVIEW.md`.

Total collected at the Round III measured commit: 566 test items (`tools/measure.py`). Test source is 6,049 lines against 7,930 lines of application source (blank lines and comments included; `docs/MEASUREMENTS.md` has the breakdown).

### Process tests

`tests/fault/procs.py` starts the real `fabric serve` and `fabric worker` commands as separate processes on a free port, with the real client and a shared effect ledger (a SQLite file standing in for the outside world). Each test then kills things and requires:

1. all executions still finish (or fail by their definition) with the expected result;
2. every external effect with an idempotency key happened exactly once; without the key (negative control) the duplicate is real and the test says so;
3. after a graceful stop, the database passes SQLite's integrity check, the engine's cross-check of derived tables against histories passes, and every history **replays under its workflow code with exactly the commands that were recorded** (deterministic replay).

Covered: server SIGKILL at five named crash points inside and around transactions, repeated kills during a workload, worker SIGKILL after its effect but before reporting, server and workers killed together, SIGTERM clean stops, a second server on the same database refused, timers and schedules across downtime, and the two lifecycle tests (`test_lifecycle.py`): an order that survives injected service failures, a worker crash and a server crash while waiting on a human approval and then completes, and a declined card after a crash that compensates in reverse order.

### Recovery and replay at engine level (`tests/integration/test_recovery_integrity.py`)

- the integrity checker reports each of ten kinds of damaged derived state (missing or phantom task and timer rows, wrong counts, wrong status, lost pending flag, closed executions holding tasks or timers, excess attempts, a gap in a history);
- a workflow stopped twice mid-flight (database closed with a timer open, then with a lease held) and reopened by new engines finishes with the same event sequence as an uninterrupted run, plus exactly the one failed attempt that the lease expiry causes;
- replay of a finished history is stable and a changed workflow of the same name is refused as nondeterministic;
- a backup is restored into a new engine, recovered and finished;
- a database from a newer build is refused;
- a failed nested transaction no longer dooms the next commit (regression for the defect in `CHANGELOG.md`).

## Results at the measured commit

- Suite: 566 collected, full run under coverage finished with exit status 0 and no failures or errors. (The configuration passes `-q` twice, which suppresses pytest's summary line, so the pass count is not printed; the collected count is from `pytest --collect-only`.) Duration was not recorded for that run, which shared an oversubscribed machine; an earlier full run took about 3 minutes under a lighter load.
- One flaky test was found by an earlier run and fixed (`test_worker_sigkilled_after_its_effect_but_before_reporting` lost a 1 s lease on an overloaded host and completed on attempt 3 instead of 2; reproduced with CPU hogs, heartbeat widened to 3 s, reran under the same hogs without failure). Other tests that depend on real time have wide margins but are not immune to extreme load.
- Line coverage 95.8% (5,495 of 5,738 statements), branch coverage 90.9% (1,743 of 1,918), coverage.py combined total 94.5%. Per-module table in `docs/coverage-report.txt`; lowest modules: `core/dsl.py` 84%, `clock.py` 85%, `worker/sdk.py` 90%, `engine/schedules.py` 90%, `store/db.py` 91%, `core/runner.py` 91%. Coverage includes the server and worker subprocesses started by the process tests (`parallel`, `sigterm` and `patch = ["subprocess"]` in `pyproject.toml`). The remaining uncovered lines are mainly defensive error paths (for example the corrupt-history branches of `check_integrity`, the replay-patch markers in `runner.py`, TLS setup and a few CLI error paths).
- Static analysis: `bandit -r src` over 6,711 lines: 0 high, 5 medium, 12 low. All five medium findings are B608 (string-built SQL) and were reviewed by hand: each interpolates only a constant fragment or a generated list of `?` placeholders, never a value; every value goes through bound parameters. The low findings are `assert` statements, two uses of `random.Random` seeded from the execution id for deterministic replay (not a security use), and two "hardcoded password" notes on the simulated payment service's sample card token. The CI workflow therefore runs `bandit -ll -s B608` (medium and above, B608 skipped); that exact command was run locally and exits 0.

## Not run, or not run here

- **Docker image build and compose**: not executed. The build host has the Docker client but no running daemon (`failed to connect to the docker API`). The `Dockerfile`, `.dockerignore` and `deploy/docker-compose.yml` are unverified.
- **GitHub Actions workflow** (`.github/workflows/ci.yml`): never executed (it cannot be from here). Its commands, except `docker build`, were run by hand in the local environment (the `coverage report --fail-under=85` step passes at 94.5%).
- **Clean install**: executed. A fresh Python 3.13 virtual environment installed the package with `pip install .` (no dependencies were pulled in) and the README quick start ran verbatim in it: server, worker process, an order workflow completed with all four activities in its history.
- Power-loss and disk-full behaviour, TLS against external scanners, dependency vulnerability scanning, long soak runs and Windows or macOS: not tested.
- `HYPOTHESIS_PROFILE=thorough` (400 examples per property) was not run for this checkpoint; the default profile (60 examples) was.

## How to run

See `DEVELOPMENT.md`. Short form:

```
. .venv/bin/activate
python -m pytest -q --timeout=120                                   # everything
coverage run -m pytest -q && coverage combine && coverage report    # with coverage
```
