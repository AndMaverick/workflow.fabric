# Architecture

workflow.fabric is a durable workflow orchestrator: workflows are event-sourced, decisions are deterministic replays, activities run on distributed workers that lease tasks from a durable queue. The runtime uses only the Python standard library.

```
 clients (CLI, FabricClient, webhooks)             workers (SDK, any number of processes)
          |  HTTP /v1, bearer tokens                         |  register, long-poll, heartbeat, report
          v                                                  v
 +-------------------------------- server (server/) ------------------------------------+
 |  http.py routing, strict JSON   auth.py tokens, roles, throttle   api.py handlers     |
 |  app.py: dispatch, ticker thread, long-poll wakeups, graceful drain, metrics, logs    |
 +------------------------------------------ engine (engine/) --------------------------+
 |  service.py  executions, decisions, controls, timers, approvals, integrity            |
 |  tasks.py    queue, leases, fair dispatch, retries, timeouts                          |
 |  schedules.py  integration.py (webhooks, triggers)  registry.py (workflow code)       |
 +------------------------------------------- core (core/) -------------------------------+
 |  runner.py replay/commands  dag.py definition interpreter  definition.py validation   |
 |  expr.py safe expressions  schema.py  retry.py  cron.py  signing.py  projection.py    |
 +------------------------------------------ store (store/) -------------------------------+
 |  db.py one SQLite connection, transactions, WAL, flock    migrations.py              |
 +--------------------------------------------------------------------------------------+
```

## Diagrams

### One activity, end to end

```
 client            server (HTTP)            engine + SQLite                  worker process
   | POST /executions  |                         |                                 |
   |------------------>|  begin tx               |                                 |
   |                   |------------------------>| ExecutionStarted                |
   |                   |                         | decide: replay -> ActivityScheduled, tasks row
   |                   |  commit (fsync)         | DecisionCompleted               |
   |<------------------|  201 + execution        |                                 |
   |                   |                         |      long poll /v1/tasks/poll   |
   |                   |<-------------------------------------------------------- |
   |                   |  lease: attempt+1, expiry = now + heartbeat timeout        |
   |                   |-------------------------------------------------------->  |  run activity
   |                   |                         |      heartbeat (every timeout/3)|
   |                   |<--------------------------------------------------------  |
   |                   |  complete(task, attempt) fenced by worker and attempt      |
   |                   |<--------------------------------------------------------  |
   |                   |  tx: ActivityCompleted -> decide: replay -> next commands, or ExecutionCompleted
   | GET /executions/x |                         |                                 |
   |------------------>|  status completed, result                                 |
```

If the worker dies after its effect and before `complete`, its lease expires, the attempt is failed, the retry policy requeues the task, another worker runs it with the same idempotency key (ADR 0004, 0009).

### Execution and task states

```
 execution:   running --(close event)--> completed | failed | cancelled | terminated | timed_out
              running with `paused`  : decisions and dispatch held
              running with `stuck`   : decision failed (missing code or nondeterminism); redecide or restart retries

 task:        queued --lease--> leased --complete--> done
                 ^                 |  \--fail, retries left--> queued (after backoff)
                 |                 |   \-fail, none left--> failed (workflow gets the failure)
                 +--lease expiry---+     cancel --> cancelled
```

### Processes in a deployment

```
   operators, CI, applications                   customer infrastructure
          |  HTTPS (proxy) or built-in TLS            |
          v                                           v
   +----------------+   one file, one owner     +-------------+      +-----------------+
   | fabric serve   |-------------------------->| SQLite WAL  |      | fabric worker xN|
   | (1 process)    |   flock on <db>.lock      | + backups   |      | activity code   |
   +----------------+<--------------------------+-------------+      +--------+--------+
          ^  /metrics /healthz /readyz                                       |
          +------------------- long poll, heartbeat, report over HTTP --------+
```

## The decision cycle

1. Something happens: a start request, a worker report, a timer firing, a signal, a cancel. The engine appends an **input event** to the execution's history inside a transaction and marks the execution `pending`.
2. In the same transaction the engine runs a **decision**: it loads the history, resolves the workflow code for the execution's pinned version, and calls `replay`. The runner executes the workflow generator from the start, feeding it recorded results batch by batch. For each historical batch, the commands the code issues must equal the commands recorded in that batch, else `NondeterminismError`. Commands issued in the final batch are new.
3. New commands are persisted as events (`ActivityScheduled`, `TimerStarted`, `ChildWorkflowStarted`, `MarkerRecorded`, close events) together with their side tables (task rows, timer rows, child executions), then `DecisionCompleted`.
4. The transaction commits. A crash anywhere before the commit leaves no trace; a crash after it leaves a complete decision. There is no state in which an event is recorded but its tasks are not.

Nondeterminism or missing workflow code does not fail the execution: it is marked `stuck` with the reason, a `DecisionFailed` event is recorded, and `redecide` (after fixing code) or startup `recover()` retries.

## Definitions as code

A declarative definition is validated into a typed `Definition` (dependencies inferred from expression references, cycles rejected with their path, topological levels computed) and run by an interpreter (`dag.py`) that is itself a replayable generator. It schedules every step whose dependencies are satisfied, handles conditions, fan-out with bounded concurrency, child workflows, timers, signals, approvals, retries and compensation, and derives command keys from step ids so unrelated edits do not renumber commands. Compensation runs in exact reverse completion order and is itself durable.

## Task queue and workers

An `ActivityScheduled` command inserts a `tasks` row. A worker registers (queues, capabilities, slots) and polls. Dispatch picks a tenant by weighted fair queueing (ADR 0005), then the highest-priority eligible task of that tenant: queue not paused, capabilities satisfied, enough free slots for its cost, concurrency key under its limit, tenant under its activity quota, owning execution not paused. Leasing increments the attempt and sets an expiry from the task's heartbeat timeout. Workers renew by heartbeat; reports carry worker and attempt and are fenced (ADR 0009). On failure the retry policy computes the next availability with exponential backoff and deterministic jitter; when attempts or the schedule deadline run out the failure becomes a workflow input event. `tick()` expires leases (failing the attempt immediately), start-to-close and schedule-to-close timeouts, fires due timers, closes executions past their deadline, fires due schedules and marks silent workers lost.

## Time

The engine takes a `Clock`. The server runs `tick()` on a background thread (default every 250 ms). Tests use a manual clock, so every time-dependent rule is tested without sleeping. After a restart `recover()` retries stuck decisions and pending inputs and runs a tick, so timers and leases that came due while the server was down are handled immediately.

## Integration

Webhooks are verified HMAC-SHA256 over `timestamp.body`, with a replay window, dual-secret rotation and delivery deduplication, then mapped by templates into a start or a signal. Event triggers match published events by type pattern and filter expression and start workflows with deterministic execution ids, so a redelivered event cannot start twice. Schedules (cron, interval) fire with deterministic ids and overlap policy.

## Server

`http.server` with a bounded thread per connection. Each request: route match (one canonical spelling), authentication and permission check from the route's declaration, tenant resolution, bounded body read with strict framing, handler, response with request id. Audited routes run handler and audit insert in one transaction. Mutations wake long-polling workers through a condition variable and generation counter (no lost wake-ups). Shutdown: stop accepting, wake long polls, close idle connections, wait for in-flight requests (bounded), stop the ticker, checkpoint and close the database, release the lock.

## Concurrency model

One SQLite connection behind a re-entrant lock; every engine method is one `BEGIN IMMEDIATE` transaction; nested calls join the outer one and a failure anywhere in a nest rolls the whole thing back. HTTP threads, the ticker and embedded workers all serialise on that lock. Throughput is therefore bounded by one writer (see `BENCHMARKS.md`); correctness does not depend on timing, and this is exercised by real-thread race tests (`tests/integration/test_concurrency.py`).

## Failure model

| What dies | What happens | Verified by |
|---|---|---|
| Server killed inside a transaction | Transaction rolled back by SQLite; client retry with the same execution id starts it exactly once | `test_a_crash_at_each_point_leaves_atomic_state...` |
| Server killed after commit, before the reply | Work happened; retry returns `already_started` | same, `http_response:POST /v1/executions` |
| Server killed repeatedly during a workload | All executions finish, one effect per idempotency key | `test_repeated_server_sigkill_during_a_workload...` |
| Worker killed after its effect, before reporting | Lease expires, retry on another worker, external service dedupes by key; without the key the duplicate is real | `test_worker_sigkilled_after_its_effect_but_before_reporting` |
| Everything killed together | Restart server and a worker; all finish | `test_server_and_every_worker_killed_at_the_same_moment` |
| Timers come due while the server is down | Fire on restart | `test_timers_and_schedules_keep_their_promises_across_downtime` |
| Second server on the same file | Refused | `test_a_second_server_on_the_same_database_is_refused...` |
| Damaged history | Execution quarantined (`stuck`), still describable, integrity check reports it | `test_a_damaged_history_quarantines...` |
| Power loss, disk full, storage corruption | Not tested | |
