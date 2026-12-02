# Technical dossier: workflow.fabric

Status of this document: written at the Round III checkpoint for independent engineering review. It states what was built, measured and verified, and what was not. Every figure is reproducible with the commands named; unmeasured items are marked as such. No prices, valuations, customers or deployments are claimed, because none exist.

## 1. Product purpose and operational use cases

workflow.fabric is a durable workflow orchestration platform: a server that stores workflows as event-sourced histories, decides their next steps by deterministic replay, and hands activities to distributed worker processes through a durable task queue with leases, retries and timeouts. It is intended for business processes that span services and failures: order fulfilment with payment and inventory compensation (saga), approval-gated decisions such as loan approval, data pipelines with fan-out and quality gates, scheduled and webhook-driven jobs, and subscription dunning. The repository contains a worked, simulated example of each (`workflow_fabric.workflows`, `workflow_fabric.sim`) running on synthetic data. There are no connectors to real third-party systems and no production use.

Delivery semantics: activities run at least once; an idempotency key stable across retries is passed to the activity so an external service can make effects exactly-once (ADR 0004). Workflow state transitions are exactly-once by construction: each decision commits atomically in one SQLite transaction.

## 2. Languages and architecture

Python 3.13 only, standard library only at runtime (ADR 0006). One SQLite database in WAL mode with `synchronous=FULL`, guarded by an exclusive file lock (one server process per database, ADR 0001). Components, from the bottom: `store` (connection, transactions, migrations), `core` (expression language, schema validation, definitions and DAG validation, replay runner, DAG interpreter, projection, cron, signing, determinism lint), `engine` (decisions, controls, task queue, schedules, webhooks and triggers, registry), `server` (HTTP routing, token authentication, tenant binding, audit, metrics, graceful shutdown), plus `client`, `cli`, `worker` (SDK), `sim` (simulated services), `workflows` (bundled workflows) and `testing` (deterministic simulator). Diagrams are in `docs/ARCHITECTURE.md`; decisions in `docs/adr/0001` to `0010`.

## 3. Size (measured by `tools/measure.py`, full table in `docs/MEASUREMENTS.md`)

| | files | total lines | code and docstring lines (no blanks or comment-only lines) |
|---|---|---|---|
| Application source `src/` | 44 | 8,005 | 6,773 |
| Test source `tests/` | 44 | 6,944 | 5,656 |
| Tools and benchmarks `tools/`, `bench/` | 8 | see MEASUREMENTS | see MEASUREMENTS |

The application has 36 non-empty modules, 104 classes and 623 functions and methods (nested functions included). The tests define 11 classes and 373 test functions, which expand to 606 collected test items through parametrization. Documentation is Markdown under `docs/` plus the root files.

## 4. Test results and methodology

Methodology and layer descriptions are in `docs/TESTING.md`. In summary: unit (235), property (7), integration (175), end-to-end (20), server (62), security (52), fuzz (40) and process-fault (15) items, 606 in total. The process-fault layer runs the real server and worker programs as separate operating-system processes, kills them with SIGKILL at named points and during workloads, restarts them, and verifies afterwards that every external effect happened exactly once (with idempotency keys), every workflow finished as it should, SQLite is intact, the derived tables agree with the histories, and **every history replays under its workflow code with exactly the recorded commands**. Result of the last full run (Round IV, thorough Hypothesis profile, under coverage): 605 of 606 passed; the one failure was a flaw in the new stateful test (corrected, then passed alone at the thorough profile with the failing seed). Round III baseline before the review: 566 of 566. Details: `docs/REVIEW.md`. Round V rerun of the full suite after the test fix (default profile, no coverage): 606 of 606 passed in 129 s at load average 2.6 to 3.0. A check that a database written by earlier commits (`7a56c5c`, `898704e`, `2bc80a9`) opens, replays exactly and finishes under the current engine passed (`tools/verify_history_compat.py`). The defect index with fixing commits, the architectural history, and the open challenges are in `docs/EVOLUTION.md`.

The required lifecycle, failure, recovery and completion, is demonstrated through server, client and distributed workers by `tests/fault/test_lifecycle.py` and by the README quick start (run in a clean virtual environment).

## 5. Coverage (measured)

Line coverage 96.0% (5,565 of 5,794 statements); branch coverage 91.4% (1,761 of 1,926); coverage.py combined total 94.9% (Round IV run; the per-module table in `docs/coverage-report.txt` is from Round III). Server and worker subprocesses are included. Per-module table: `docs/coverage-report.txt`. Lowest: `core/dsl.py` 84%, `clock.py` 85%, `worker/sdk.py` 90%, `engine/schedules.py` 90%.

## 6. Benchmarks and hardware conditions

Full tables, parameters and caveats are in `docs/BENCHMARKS.md`; raw results with the environment recorded are in `bench/results/`. Hardware: 2 virtual CPUs (Xeon 2.30 GHz), 8 GB, shared with other jobs; the 1-minute load average was between 2.6 and 4.9 during the runs, so the machine was oversubscribed and all numbers are pessimistic and noisy. Headline results, no-op activities, `synchronous=FULL`:

- End to end through HTTP with real worker processes (300 three-step workflows submitted at once): 92, 111 and 131 workflows per second with 1, 2 and 4 worker processes (276 to 394 activities per second).
- Idle latency, one execution at a time: start request 1.4 ms p50; start to closed execution 13.6 ms p50 (26 ms p95); scheduling latency (task available to leased) mean 1.3 ms.
- In-process engine without HTTP: about 1,860 executions started per second and 600 activities per second in a single-caller loop.
- Decision cost grows with history length because each decision replays it: completion latency about 37 ms p50 at about 1,000 events and about 147 ms at about 3,000 events (O(history) per decision).
- Weighted fair dispatch: shares matched the weights exactly in a three-tenant test.
- Crash recovery: with about 145 executions in flight, SIGKILL of the server then restart: ready again in 0.10 to 0.27 s; all work finished and every history replayed in all three runs; two runs drained in 0.4 to 0.7 s and one took about 30 s, matching the default lease timeout (consistent with a lease whose reply was lost in the crash; not separately traced).

## 7. Defects discovered and corrected

Each has a regression test. Earlier rounds: (1) simulator batch events diverged on replay; (2) KeyError on a failed `when` compile; (3) fan-out compensation round trip; (4) late completion after the final timeout; (5) signal redelivery after close; (6) determinism lint tripped on a parameter named `input`; (7) backup inside an open transaction hung (now refused); (8) requests with no credentials locked out the failed-login limiter; (9) `//v1/...` reached a handler; (10) a malformed query string returned 500; (11) conflicting Content-Length headers were accepted; (12) a 413 reset the connection; (13) a corrupted history crashed describe and integrity checks (now quarantined).

Round III: (14) **data loss in the store**: the nested-transaction poison flag outlived a rolled-back outer transaction, so the next unrelated commit was silently rolled back after being acknowledged. Found while measuring, when faster replies exposed it in a definitions test; fixed in `store/db.py`. (15) every HTTP reply on a keep-alive connection took about 40 ms (Nagle with delayed ACK); fixed with `TCP_NODELAY` (idle start-to-close latency about 190 ms to about 14 ms). (16) the worker poll loop slept a full interval when its slots were full, throttling a worker to one batch per interval; fixed by waking on slot release (one worker 13 to about 100 workflows per second). (17) dispatch scanned every queued task to find tenants with work; replaced by a per-tenant probe (partial improvement, a remaining queue-depth cost is documented). (18) a fault test used a lease margin too small for an overloaded host; margin widened, and the cause reproduced under CPU load before and after.

Round IV (independent review, `docs/REVIEW.md`): (19) **critical, data loss**: a handled failure in a nested transaction still turned the outer commit into a silent rollback (so `publish_event` reported executions that were never stored and failed schedule fires never advanced); a failed COMMIT wedged the connection and a failed ROLLBACK re-poisoned the next commit; nested transactions are now savepoints. (20) dispatch never saw eligible tasks behind 200 ineligible ones; now pages through the queue. (21) retry backoff overflowed after hundreds of attempts and stopped lease expiry. (22) any holder of the execute permission could decide an approval with the reserved `approval.<step>` signal; the namespace is now reserved. (23) one damaged or failing due item stopped every timer, lease expiry and schedule for all tenants; histories with unparseable event data are quarantined and each tick item is isolated. (24) a pre-existing execution with the id `<parent>/<step>` wedged the parent and the tick; now a recorded child failure.

## 8. Security verification performed

Documented control by control, with the test that verifies each, in `docs/SECURITY.md`: 52 security tests (every route against every role, tenant isolation across all object types, token handling, webhook forgery and replay, protocol abuse, hostile identifiers), 40 Hypothesis fuzz tests (definitions, expressions, damaged histories, HTTP bodies), and `bandit` over the application source (0 high, 5 medium all reviewed false positives of string-built SQL with bound values, 12 low). Round IV added an independent review of the approval and tenant-wide availability paths (defects 22 to 24), `pip-audit` of the pinned development tools (no known vulnerabilities; the runtime has no third-party dependencies), ruff and mypy runs (findings recorded in `docs/REVIEW.md`, no behavioural defect). Not done: penetration test, TLS scanner, encryption at rest. Stated weaknesses are in `docs/SECURITY.md`.

## 9. External dependencies and licences

Runtime: none beyond CPython 3.13 (PSF licence). Development tools only (pytest, pytest-timeout, hypothesis, coverage, bandit, cyclonedx-bom, pip-licenses and their dependencies, 45 packages): MIT, BSD, Apache-2.0, ISC, 0BSD, PSF and two MPL-2.0 packages, as reported by package metadata and not independently audited. Table in `docs/DEPENDENCIES.md`; CycloneDX 1.6 bills of materials in `sbom-runtime.cdx.json` (empty component list) and `sbom.cdx.json` (tools); pins in `requirements-dev.txt` and `requirements-dev.lock`. The product is proprietary (`LICENSE`, `NOTICE.md`).

## 10. Development provenance and actual history

The software was developed for and is owned by AndMaverick LLC. The repository history is intact and unrewritten; `git log` is the authority and `CHANGELOG.md` lists the commits with their dates. All commits carry the single author identity AndMaverick and no other contributor is recorded. Development took place in three rounds on 2026-12-01 to 2026-12-02. No external users and no deployments exist. Test and benchmark outputs recorded here come from runs on the single shared machine described above. No third-party code or licence scan has been performed; an independent review should include one.

## 11. Known limitations and remaining work

`docs/LIMITATIONS.md` is the authority. Principally: one writer and one server process per database, no clustering or failover; decision cost proportional to history length with no continue-as-new; at-least-once activity delivery; dispatch cost still rising with queue depth; crash recovery of in-flight activities bounded by lease timeouts; no power-loss testing; no penetration test; Linux and CPython 3.13 only. Round IV review: `docs/REVIEW.md`.

Not executed in the verified environment: the Docker image build and compose file (no container daemon was available; the Dockerfile's install step was reproduced by hand), the GitHub Actions workflow (its commands were run by hand), and any benchmark beyond those listed in section 6 (the section 6 figures predate the Round IV dispatch and transaction changes and were not rerun). `HYPOTHESIS_PROFILE=thorough` was run in Round IV. Remaining work before any production consideration: penetration test, container build verification, larger-scale and long-duration benchmarks on dedicated hardware, power-loss testing, a decision on continue-as-new.
