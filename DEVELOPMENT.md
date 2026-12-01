# Development

## Setup

```
python3.13 -m venv .venv && . .venv/bin/activate
pip install -r requirements-dev.txt       # pinned test and analysis tools; the runtime needs nothing
```

Tests import from `src/` through `tests/conftest.py`; `pip install .` is only needed to get the `fabric` command and for the container build.

## Everyday commands

| | |
|---|---|
| `python -m pytest -q --timeout=120` | whole suite, about 3 minutes on a 2 CPU machine |
| `python -m pytest tests/unit tests/property tests/integration -q` | fast layers (no spawned processes) |
| `python -m pytest tests/fault -q` | real-process kill tests (slower, uses ports and temporary directories) |
| `HYPOTHESIS_PROFILE=thorough python -m pytest tests/fuzz tests/property -q` | 400 examples per property instead of 60 |
| `coverage run -m pytest -q && coverage combine && coverage report` | branch coverage including subprocesses (settings in `pyproject.toml`) |
| `python tools/gen_api_doc.py --write` | regenerate the route table in `docs/API.md` (a test fails if it is stale) |
| `python tools/measure.py --coverage cov.json` | regenerate `docs/MEASUREMENTS.md` |
| `bandit -q -r src -ll` | static analysis |
| `python -m bench.bench_engine --which throughput` | benchmarks, see `docs/BENCHMARKS.md` |

## Rules the code base keeps

- Standard library only in `src/` (ADR 0006). Development tools never become runtime imports.
- Workflow code and definitions are deterministic: no clock, randomness or I/O inside a workflow; use commands. `core/determinism.py` lints code workflows; the replay check is the authority.
- Every engine method that writes is one transaction; effects and their rows are written together (ADR 0001, 0002). Never write derived tables outside `engine/`.
- Every defect fixed gets a regression test that fails without the fix. `STATUS.md` and `docs/TESTING.md` list them.
- No em dashes anywhere in the repository; `tests/server/test_docs.py` scans every file.
- Documentation describes implemented and verified behaviour only. Unmeasured is written as unmeasured.
- Time goes through a `Clock`; tests use `ManualClock` so no test sleeps to make time pass, except process tests that need real processes.

## Adding things

- A route: declare it in `server/api.py` with its permission (and `audit=` when it mutates), then run `tools/gen_api_doc.py --write`. The security suite checks every route against every role automatically.
- A migration: append to `store/migrations.py`; never edit an applied one. Add the version to the expectations in `tests/server/test_api_core.py`.
- An activity for tests or demos: register it on a `Worker` (see `workflows/activities.py`); pass the task's idempotency key to the external service (ADR 0004).
- A workflow definition: `docs/DEFINITIONS.md`; put bundled ones under `src/workflow_fabric/workflows/definitions/` and list them in `workflows/__init__.py`.

## Container and CI

`Dockerfile` and `deploy/docker-compose.yml` build a non-root image. `.github/workflows/ci.yml` runs the suite, coverage with a floor, bandit, a clean install and an image build. Their execution status is recorded in `STATUS.md` and `docs/TESTING.md`; a file that was not executed is labelled so.
