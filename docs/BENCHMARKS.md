# Benchmarks

Every figure below comes from a result file in `bench/results/` produced by the scripts in `bench/`. Each file records the commit, CPU model, core count, memory, Python and SQLite versions, the exact parameters, and the load average when the script started and ended. Nothing here is extrapolated.

## Conditions (read before quoting any number)

- Machine: 2 virtual CPUs (Intel Xeon @ 2.30 GHz, as reported by the guest), 8 GB RAM, Linux 6.18 guest, CPython 3.13.18, SQLite 3.53.1, local virtual disk.
- **The machine was shared.** Other build jobs ran at the same time. The load average (1 minute) at the start of each script is recorded in its result file and was between 2.6 and 4.9 on 2 CPUs, that is, the machine was oversubscribed during every run. Server, worker processes and load-generating client threads also shared those 2 CPUs. Treat all figures as pessimistic and noisy, and as a statement about this environment only. Disk sync cost varied a lot between runs: an earlier run of the in-process throughput script at an earlier commit gave 301 starts per second with `synchronous=FULL`, the run recorded here gave 1,858. That variation is the host, not the code.
- Activities are no-ops. These benchmarks measure the platform's own overhead, not the work an activity does.
- `synchronous=FULL` (an fsync per commit, the default) unless stated.
- Single runs, not statistical studies: no confidence intervals. Latency percentiles come from the stated sample counts.

## Reproduce

```
. .venv/bin/activate
python -m bench.bench_engine --which throughput     # in-process engine, FULL vs NORMAL sync
python -m bench.bench_engine --which replay         # decision cost vs history length
python -m bench.bench_engine --which dispatch       # poll latency vs queue depth
python -m bench.bench_engine --which fairness       # weighted fair shares
python -m bench.bench_cluster --which throughput --executions 300 --workers 1,2,4
python -m bench.bench_cluster --which latency --executions 200
python -m bench.bench_cluster --which recovery --executions 200
python tools/measure.py                             # lists the result files in docs/MEASUREMENTS.md
```

Run one at a time. The cluster scripts start a real server process and real worker processes (the same code the CLI runs), a client with 8 threads, and delete their temporary directories afterwards. Each script prints its result and writes `bench/results/<name>.json` (overwritten on each run).

## In-process engine (no HTTP), 300 executions of three sequential no-op activities

Result file `engine_throughput.json` (commit 076dd32, load average 2.6 at start).

| | synchronous=FULL | synchronous=NORMAL |
|---|---|---|
| Executions started per second | 1,858 | 2,587 |
| Activities leased and completed per second (single caller, sequential) | 600 | 678 |
| Whole workflows completed per second while draining | 200 | 226 |
| start_execution latency p50 / p99 | 0.41 ms / 3.1 ms | 0.20 ms / 7.6 ms |
| poll (lease) latency p50 / p99 | 0.84 ms / 3.7 ms | 0.68 ms / 5.2 ms |
| complete (includes the next decision) p50 / p99 | 0.60 ms / 3.1 ms | 0.38 ms / 8.3 ms |

The integrity check passed after each run. The call path is one SQLite transaction per operation behind one lock, so a single caller's rate is the reciprocal of per-operation latency.

## Decision cost versus history length

Result file `engine_replay.json`. A fan-out of 1,000 no-op activities in one execution; each completion triggers a decision that replays the entire history so far (ADR 0002). Completion latency in groups of 200 completions:

| history length (events) | completion p50 | completion max |
|---|---|---|
| 1,002 to 1,400 | 36.5 ms | 174 ms |
| 1,402 to 1,800 | 63.8 ms | 232 ms |
| 1,802 to 2,200 | 78.9 ms | 146 ms |
| 2,202 to 2,600 | 147.5 ms | 387 ms |
| 2,602 to 3,000 | 147.3 ms | 328 ms |

Replaying the final 3,003-event history offline once took 106 ms. Cost grows roughly linearly with history length (O(history) per decision, so a very large execution costs O(history squared) in total). This is the documented limit in `LIMITATIONS.md`: keep histories short and fan out into child workflows. The server's default cap is 50,000 events per execution; the cost at that size was not measured and would be about an order of magnitude beyond the largest figure above if linear.

## Dispatch (poll) latency versus queue depth

Result file `engine_dispatch.json`. One tenant, poll one task, with the stated number of queued tasks:

| queued tasks | poll p50 | poll p95 | polls |
|---|---|---|---|
| 100 | 0.26 ms | 5.1 ms | 100 |
| 1,000 | 0.89 ms | 7.9 ms | 200 |
| 5,000 | 2.5 ms | 7.5 ms | 200 |

Poll latency still rises with queue depth because the candidate query orders the tenant's queued rows by priority before taking its 200-candidate window. A per-tenant eligibility probe added this round removed the part of the cost that scanned every queued row (p50 at 5,000 queued fell from 4.2 ms to 2.3 to 2.5 ms in two runs). The sort remains and is listed in `LIMITATIONS.md`. Depths beyond 5,000 were not measured.

## Fairness

Result file `engine_fairness.json`. Three tenants with weights 1, 2 and 4 and 700 queued tasks each; 700 leases taken by one platform worker. Observed shares 0.1429, 0.2857 and 0.5714, equal to the expected weights to four decimal places (100, 200 and 400 leases).

## End to end through HTTP with worker processes

Result file `cluster_throughput.json` (commit 076dd32, load average 4.7 at start). One server process, N worker processes with 8 slots each, 8 client threads submitting 300 executions of the three-step workflow at once, then waiting for all to close. `synchronous=FULL`.

| worker processes | workflows completed per second | activities per second | submit rate (requests/s) | submit latency p50 / p99 | mean dispatch wait |
|---|---|---|---|---|---|
| 1 | 92 | 276 | 382 | 18.5 / 57.8 ms | 760 ms |
| 2 | 111 | 332 | 297 | 23.0 / 78.1 ms | 512 ms |
| 4 | 131 | 394 | 208 | 31.2 / 136 ms | 232 ms |

Reading it: throughput is bounded by the single writer and the 2 shared CPUs, so adding workers beyond the first gives modest gains here (92 to 131 workflows per second). The dispatch wait and start-to-close times in this table are queueing delay of a 300-execution burst, not the platform's idle latency (next table). Total time from first submit to last close was 3.3 s, 2.7 s and 2.3 s.

## Idle latency (one execution at a time, one worker process)

Result file `cluster_latency.json` (commit 076dd32, load average 4.9 at start). 200 sequential executions of three sequential no-op activities:

| | |
|---|---|
| start request latency p50 / p95 / p99 | 1.4 / 8.4 / 10.9 ms |
| start request to closed execution, client wall clock p50 / p95 / p99 | 13.6 / 26.4 / 33.7 ms (client polls every 2 ms) |
| scheduling latency (task available to leased), mean over 600 leases | 1.3 ms (p95 at most 5 ms, p99 at most 10 ms: histogram bucket upper edges) |

## Recovery

Result file `cluster_recovery.json` (commit 076dd32, load average 4.8 at start). 200 three-step executions submitted to a server with 2 worker processes; when about a quarter had completed (145 to 148 still running, database plus WAL about 5.0 MB) the server was SIGKILLed and restarted on the same port and database, three times:

| run | kill to ready | restart to all 200 closed | all 200 completed | offline integrity and replay check |
|---|---|---|---|---|
| 1 | 0.10 s | 0.70 s | yes | 200 histories replayed, 0.24 s |
| 2 | 0.27 s | 29.8 s | yes | 200 histories replayed, 0.13 s |
| 3 | 0.13 s | 0.41 s | yes | 200 histories replayed, 0.08 s |

Ready time is the time for the new process to recover the WAL, run `recover()` and answer `/readyz`. Run 2 took about 30 s to drain, which matches the default 30 s activity heartbeat timeout: it is consistent with one task being leased in a reply the killed server never delivered, so that task only became available again when its lease expired. This explanation was not separately traced. Either way the invariant held: all 200 completed and every history replayed. Crash recovery of the work in flight is bounded by the lease timeout, not by the database size; very short `heartbeat` timeouts on activities shorten it at the price of more heartbeat traffic.

## Defects these benchmarks found (fixed, with regression tests)

- Every HTTP reply on a keep-alive connection waited about 40 ms (Nagle plus delayed ACK between the header write and the body write). Start request latency was 44 ms p50 and fell to 1.4 ms with `TCP_NODELAY`; idle start-to-closed latency fell from about 190 ms to about 14 ms.
- The worker's poll loop slept a whole poll interval whenever its slots were full, so a worker could start new activities only once per interval. A single worker's throughput rose from about 13 to about 100 workflows per second when freed slots wake the loop (150 executions each, load average about 4.4 at the time).
- The measurement of the above exposed a latent data-loss bug in the store (poisoned-transaction flag leak); see `CHANGELOG.md`.

## Not measured

Memory use, CPU use per request, disk growth over time, TLS overhead, many tenants, large payloads, long activities with heartbeats, hours-long soak runs, behaviour at 50,000-event histories, `NORMAL` synchronous through HTTP, power-loss durability, hardware other than the one above.

## Final acceptance rerun (2026-12-02)

Command: `python -m bench.bench_engine --which throughput` (defaults, commit `46875d0`, same 2 vCPU shared machine). Result file: `bench/results/engine_throughput_final_acceptance.json` (the script writes `engine_throughput.json`; that file was kept as recorded above and the new output was saved under this name). Load average (1 minute): 4.11 at start, 3.86 at end (an identity.core benchmark had just finished on the same machine). Only this script was rerun; the cluster scripts and the replay, dispatch and fairness scripts were not rerun. The integrity check passed after each run.

| | FULL, rerun | FULL, recorded above | NORMAL, rerun | NORMAL, recorded above |
|---|---|---|---|---|
| Executions started per second | 942 | 1,858 | 1,918 | 2,587 |
| Activities leased and completed per second | 405 | 600 | 654 | 678 |
| Whole workflows completed per second while draining | 135 | 200 | 218 | 226 |
| start_execution latency p50 / p99 | 1.04 ms / 2.39 ms | 0.41 ms / 3.1 ms | 0.40 ms / 8.04 ms | 0.20 ms / 7.6 ms |
| poll latency p50 | 1.33 ms | 0.84 ms | 0.88 ms | 0.68 ms |
| complete latency p50 | 0.92 ms | 0.60 ms | 0.41 ms | 0.38 ms |

Agreement: the same order of magnitude, with the rerun lower on every throughput row, most with `synchronous=FULL`. The load was higher than for the recorded run (4 against 2.6) and the conditions section above documents a six-fold swing in FULL start rate between runs from disk sync cost alone, so this single run does not establish a regression and none is claimed. It was not repeated.
