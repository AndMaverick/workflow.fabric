# Measurements

Produced by `tools/measure.py`. Counts are exact; nothing is estimated. Regenerate after any change.

- Commit measured: `b674978` plus uncommitted changes
- Generated: 2026-12-01 23:37 UTC
- Python: 3.13.18

## Size

| | files | total lines | blank | comment-only | code and docstrings |
|---|---|---|---|---|---|
| Application source (`src/`) | 44 | 7,930 | 1,124 | 95 | 6,711 |
| Test source (`tests/`) | 41 | 6,049 | 1,075 | 62 | 4,912 |
| Tools and benchmarks (`tools/`, `bench/`) | 8 | 728 | 116 | 0 | 612 |

Application source has 36 non-empty modules (excluding package `__init__` files), 104 classes and 618 functions and methods (including nested). Test source has 9 classes and 339 test functions.

## Tests collected

566 test items (parametrized cases counted individually):

- e2e: 20
- fault: 15
- fuzz: 40
- integration: 136
- property: 6
- security: 52
- server: 62
- unit: 235

## Last recorded full run

`566 collected; full suite run under coverage with --timeout=150, exit status 0, no failures or errors (the double -q suppresses pytest's summary line)`

## Coverage

Measured with `coverage` (branch coverage on, subprocesses and threads measured, so servers and workers started by the process tests are included).

- Line coverage: **95.8%** (5,495 of 5,738 statements)
- Branch coverage: **90.9%** (1,743 of 1,918 branches)
- Combined (coverage.py's TOTAL, lines and branches together): **94.5%**

Lowest ten modules:

- `core/dsl.py`: 84%
- `clock.py`: 85%
- `worker/sdk.py`: 90%
- `engine/schedules.py`: 90%
- `store/db.py`: 91%
- `core/runner.py`: 91%
- `testing.py`: 91%
- `engine/integration.py`: 92%
- `core/expr.py`: 92%
- `core/retry.py`: 92%

## Benchmark result files

- `cluster_latency.json`: commit 076dd32 (dirty tree), finished 2026-12-01T23:30:55Z, 2 CPUs (Intel(R) Xeon(R) Processor @ 2.30GHz), load average at start 4.88, at end 4.81
- `cluster_recovery.json`: commit 076dd32 (dirty tree), finished 2026-12-01T23:31:32Z, 2 CPUs (Intel(R) Xeon(R) Processor @ 2.30GHz), load average at start 4.81, at end 3.53
- `cluster_throughput.json`: commit 076dd32 (dirty tree), finished 2026-12-01T23:30:51Z, 2 CPUs (Intel(R) Xeon(R) Processor @ 2.30GHz), load average at start 4.67, at end 4.88
- `engine_dispatch.json`: commit 076dd32 (dirty tree), finished 2026-12-01T23:30:27Z, 2 CPUs (Intel(R) Xeon(R) Processor @ 2.30GHz), load average at start 4.37, at end 4.50
- `engine_fairness.json`: commit 076dd32 (dirty tree), finished 2026-12-01T23:30:29Z, 2 CPUs (Intel(R) Xeon(R) Processor @ 2.30GHz), load average at start 4.50, at end 4.70
- `engine_replay.json`: commit 076dd32 (dirty tree), finished 2026-12-01T23:30:22Z, 2 CPUs (Intel(R) Xeon(R) Processor @ 2.30GHz), load average at start 2.83, at end 4.37
- `engine_throughput.json`: commit 076dd32, finished 2026-12-01T23:28:39Z, 2 CPUs (Intel(R) Xeon(R) Processor @ 2.30GHz), load average at start 2.64, at end 2.83

Figures and their interpretation are in `docs/BENCHMARKS.md`.
