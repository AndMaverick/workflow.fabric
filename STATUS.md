# workflow.fabric status

Checkpoint, Round IV (independent review; report in `docs/REVIEW.md`, six defects found and fixed, one critical). Earlier text below is the Round III record, updated where Round IV changed it. New software, not yet released, no production use. Evidence only; see `DOSSIER.md` for the consolidated record and `docs/TESTING.md`, `docs/BENCHMARKS.md` for detail.

## Verified at this checkpoint

- 606 tests collected (unit 235, property 7, integration 175, e2e 20, server 62, security 52, fuzz 40, process fault 15). Round IV full run under coverage with the thorough Hypothesis profile: 605 passed, 1 failed (a flaw in the new stateful test, fixed; it then passed alone at the thorough profile). Rerun after that fix (Round V, default profile, no coverage, `python -m pytest -q -p no:cacheprovider`): 606 passed, 0 failed, 0 skipped in 129 s at load average 2.6 to 3.0.
- Coverage, branch on, subprocess-aware (Round IV run): line 96.0% (5,565 of 5,794), branch 91.4% (1,761 of 1,926), combined 94.9%. Per-module table `docs/coverage-report.txt` is from Round III. Lowest: `core/dsl.py` 84%, `clock.py` 85%, `worker/sdk.py` 90%, `engine/schedules.py` 90%.
- Size: application source 8,005 lines in 44 files (6,773 code and docstring lines); test source 6,944 lines in 44 files (5,656). Exact counts: `docs/MEASUREMENTS.md`.
- Lifecycle through real server, client and worker processes with failure, crash, recovery, human approval and completion: `tests/fault/test_lifecycle.py` and the README quick start (run in a clean venv).
- Benchmarks run and recorded (`bench/results/`, `docs/BENCHMARKS.md`), on a shared 2 CPU machine at load average 2.6 to 4.9: 92 to 131 three-step workflows per second end to end with 1 to 4 worker processes; idle start-to-closed latency 13.6 ms p50; recovery after server SIGKILL ready in 0.10 to 0.27 s.
- Clean-venv `pip install .` and the quick start executed. `bandit -ll -s B608` exits 0 (5 medium B608 findings reviewed as false positives).
- Em dash scan, API doc consistency and the rest of the docs checks are part of the suite.

## Defects found and fixed (each has a regression test)

Earlier: 1 simulator batch events diverged on replay; 2 KeyError on a failed `when` compile; 3 fan-out compensation round trip; 4 late completion after final timeout; 5 signal redelivery after close; 6 determinism lint on a parameter named `input`; 7 backup inside an open transaction hung; 8 no-credential requests locked out the limiter; 9 `//v1/...` reached a handler; 10 malformed query string returned 500; 11 conflicting Content-Length accepted; 12 413 reset the connection; 13 corrupted history crashed describe and integrity.

This round: 14 nested-transaction poison flag leaked past a rollback and silently rolled back the next commit (data loss, store); 15 every reply delayed about 40 ms by Nagle and delayed ACK (fixed with TCP_NODELAY); 16 worker poll loop slept a full interval with slots full (about 8x throughput for a single worker after the fix); 17 dispatch scanned all queued tasks to find tenants (improved; residual cost documented); 18 a lease margin in one fault test too tight on an overloaded host.

Round IV: 19 nested-transaction handled failure silently rolled back the outer commit, plus failed COMMIT/ROLLBACK handling (critical); 20 dispatch window starvation behind 200 ineligible tasks; 21 retry backoff overflow; 22 approval bypass by raw `approval.*` signal; 23 one failing or damaged due item stopped the whole tick; 24 child execution id squatting wedged parent and tick.

## Round V verification

- Full suite once: 606 passed, 0 failed, 0 skipped, 129 s, load average 2.58 at start and 3.00 at end (2 shared CPUs). Details in `docs/EVOLUTION.md` section 5.2.
- Final acceptance benchmark (2026-12-02): `python -m bench.bench_engine --which throughput`, load 4.11 to 3.86, result `bench/results/engine_throughput_final_acceptance.json`, compared with the recorded figures in `docs/BENCHMARKS.md`. The test suite was not rerun in this pass.
- Replay compatibility: `tools/verify_history_compat.py` builds a database with an earlier commit's code (`7a56c5c`, `898704e`, `2bc80a9`; completed, failed, mid-flight and just-started executions of a workflow using every step type) and opens it with the current code: integrity clean, every history replays exactly, in-flight work finishes, closed histories unchanged. Passed for all three. Scope and limits: `docs/EVOLUTION.md` section 5.3.
- Defect and correction index, architectural evolution, evaluation material and open challenges: `docs/EVOLUTION.md`.

## Deliverables

Done: README, DEVELOPMENT, CHANGELOG, DOSSIER, docs (ARCHITECTURE with diagrams, API, DATA_MODEL, DEFINITIONS, OPERATIONS, TROUBLESHOOTING, SECURITY, TESTING, BENCHMARKS, MEASUREMENTS, LIMITATIONS, DEPENDENCIES, ADRs 0001 to 0010), bench scripts and results, tools (`gen_api_doc.py`, `measure.py`, `make_sbom.py`), Dockerfile, `.dockerignore`, `deploy/docker-compose.yml`, `.github/workflows/ci.yml`, `requirements-dev.txt`, `requirements-dev.lock`, CycloneDX SBOMs, NOTICE, LICENSE (proprietary).

## Not executed or not done

- Docker build and compose: not run (no container daemon). Inspected only; the Dockerfile's pip install step was reproduced outside Docker.
- GitHub Actions workflow: never run; its commands (except `docker build`) were run by hand.
- Power-loss and disk-full tests (a failed COMMIT is simulated with a deferred constraint only), soak runs, TLS scanning, penetration test: not done. Run in Round IV: thorough Hypothesis profile, `pip-audit` (no known vulnerabilities in the pinned development tools), ruff and mypy from a scratch environment (findings in `docs/REVIEW.md`, not fixed).
- Benchmarks were not rerun after the Round IV dispatch and transaction changes. Benchmarks not taken: memory use, TLS overhead, many tenants, large payloads, histories near the 50,000-event cap, `synchronous=NORMAL` through HTTP.

## Known gaps (also in `docs/LIMITATIONS.md`)

One server process and one writer per database; decision cost O(history) with no continue-as-new; at-least-once activity delivery; dispatch cost still rises with queue depth (2.5 ms p50 at 5,000 queued; tasks no worker can run because of capabilities are re-read on every poll); in-flight recovery after a crash can wait for a lease timeout (about 30 s by default); failed steps are not compensated; strict priority starvation inside a tenant; Linux and CPython 3.13 only.

## How to run

```
python3.13 -m venv .venv && . .venv/bin/activate && pip install -r requirements-dev.txt
python -m pytest -q --timeout=120                       # full suite
python -m pytest tests/fault -q                         # real-process kill tests
coverage run -m pytest -q && coverage combine && coverage report
python -m bench.bench_engine --which throughput         # benchmarks, see docs/BENCHMARKS.md
python tools/measure.py --coverage cov.json             # regenerate docs/MEASUREMENTS.md
python tools/make_sbom.py                               # regenerate the SBOMs
```
