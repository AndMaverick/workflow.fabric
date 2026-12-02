# workflow.fabric

Durable workflow orchestration in Python. Workflows are event-sourced and re-decided by deterministic replay, activities run on distributed worker processes that lease tasks from a durable queue, and the whole platform (server, client, CLI, worker SDK) runs on the Python standard library with one SQLite file as its store.

Proprietary software of AndMaverick LLC. See `LICENSE` and `NOTICE.md`. This is new software with no production use; read `docs/LIMITATIONS.md` before relying on it.

## What it does

- Declarative workflow definitions (JSON or a Python DSL) with a typed input schema, a safe expression language, dependencies inferred from references, conditions, bounded fan-out, child workflows, timers, signals, human approvals, retries with backoff and saga compensation in reverse order. Workflows can also be written as deterministic Python generators.
- Event-sourced histories. Every decision replays the history; a divergence is a detected `NondeterminismError`, not silent corruption. Executions are pinned to a workflow version and can be migrated after a dry run.
- A task queue with leases, heartbeats, fencing of stale workers, retries, timeouts, weighted fair scheduling across tenants, priorities, concurrency keys and queue pause.
- Schedules (cron, interval), signed webhooks and event triggers.
- An HTTP API (about 67 routes under `/v1`), bearer tokens with roles and tenant binding, an audit log written in the same transaction as the action, Prometheus metrics, JSON logs, health and readiness probes, online backup, graceful drain.
- A typed Python client, the `fabric` command line tool and a worker SDK.

Typical uses: order fulfilment and payment flows with compensation, approval-gated processes (loan decisions), data pipelines with fan-out and quality gates, subscription dunning. Bundled demonstration workflows for each run against simulated services (`workflow_fabric.sim`) on synthetic data; there are no connectors to real third-party systems.

## Quick start

Requires Python 3.13 on Linux. No third-party packages are needed to run it.

```
python3.13 -m venv .venv && . .venv/bin/activate
pip install .
export FABRIC_ADMIN_TOKEN=$(fabric token-generate)
fabric serve --db ./fabric.db --port 8080 --install-demo demo &        # server, with the bundled workflows for tenant "demo"

export FABRIC_URL=http://127.0.0.1:8080
fabric --token "$FABRIC_ADMIN_TOKEN" token create --platform --for-tenant demo --role worker --name w     # prints a worker token once
FABRIC_TOKEN=<worker token> fabric worker --id w1 --demo-effects ./effects.db &                            # worker process, bundled activities

cat > order.json <<'JSON'
{"order_id": "o-1", "customer_email": "pat@example.test", "address": "1 Synthetic Way", "card_token": "tok_ok",
 "items": [{"sku": "SKU-A", "qty": 2, "unit_cents": 1500}]}
JSON
python - <<'PY'
from workflow_fabric.sim.services import Effects
Effects("./effects.db").set_stock("SKU-A", 10)          # the simulated inventory
PY
fabric --token "$FABRIC_ADMIN_TOKEN" --tenant demo start order-fulfilment --input @order.json --id o-1 --wait 30
fabric --token "$FABRIC_ADMIN_TOKEN" --tenant demo history o-1
```

The run prints the completed execution with its result; `history` shows the events that produced it. `docs/OPERATIONS.md` covers tenants, tokens, TLS, probes, backup and restore. The same flow is exercised, with crashes injected, by `tests/fault/test_lifecycle.py`.

## Failure, recovery and completion, demonstrated

`tests/fault/test_lifecycle.py` runs a server process and worker processes, then: makes a payment succeed but lose its reply (retried, applied once), fails a shipment transiently, parks the order on a human fraud review, SIGKILLs the worker and the server, restarts them on the same database, approves as a separate token holder, and checks the order completes with every effect applied exactly once and every history replaying without divergence. A second test declines the card after a server crash and checks that the reservations are compensated in reverse order. See `docs/TESTING.md` for everything else that is killed and checked.

## Documentation

| | |
|---|---|
| `docs/ARCHITECTURE.md` | components, decision cycle, concurrency and failure model, diagrams |
| `docs/DEFINITIONS.md` | workflow definition language and expression reference |
| `docs/API.md` | route table (generated and checked by a test), errors, authentication |
| `docs/DATA_MODEL.md` | tables, events and invariants |
| `docs/OPERATIONS.md` | running, configuration, probes, metrics, backup, upgrades, container |
| `docs/TROUBLESHOOTING.md` | symptoms and what to do |
| `docs/SECURITY.md` | trust boundaries, controls with the tests that verify them, weaknesses |
| `docs/TESTING.md` | test layers, how to run them, coverage |
| `docs/BENCHMARKS.md` | reproducible benchmarks, hardware and load, results |
| `docs/MEASUREMENTS.md` | generated counts (`tools/measure.py`) |
| `docs/LIMITATIONS.md` | what it does not do |
| `docs/EVOLUTION.md` | defect and correction index with fixing commits, architectural changes, evaluation material, open challenges, reproduction results |
| `docs/DEPENDENCIES.md`, `sbom.cdx.json` | dependency and licence inventory |
| `docs/adr/` | architecture decision records 0001 to 0010 |
| `DEVELOPMENT.md`, `CHANGELOG.md`, `STATUS.md`, `DOSSIER.md` | contributing, history, current state, technical dossier |

## Layout

```
src/workflow_fabric/  core/ (replay, DAG, expressions)  engine/ (service, tasks, schedules)  store/ (SQLite)
                      server/ (HTTP)  worker/ (SDK)  sim/ (simulated services)  workflows/ (bundled definitions)
                      client.py  cli.py  testing.py
tests/                unit property integration e2e server security fuzz fault
bench/  tools/  deploy/  docs/  Dockerfile  .github/workflows/ci.yml
```
