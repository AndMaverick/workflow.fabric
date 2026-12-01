# Workflow definition reference

A definition is one JSON object. `POST /v1/definitions` (or `fabric definition put`) validates it completely and rejects it with every problem listed, so a definition that is stored can be executed. `POST /v1/definitions/validate` reports problems without storing. A stored `(name, version)` is immutable: re-submitting an identical body is accepted, a different body is a conflict.

## Top level

| Key | Meaning |
|---|---|
| `name` | `[A-Za-z][A-Za-z0-9_.-]{0,95}` |
| `version` | integer >= 1 |
| `description` | text |
| `input_schema` | typed input contract (see below); default accepts anything |
| `defaults` | activity option defaults for every step (see Options) |
| `failure_policy` | `compensate` (default) or `fail`: whether a failure runs compensations |
| `cancel_policy` | `compensate` (default) or `none`: whether cancellation runs compensations |
| `execution_timeout` | seconds; the execution is closed as `timed_out` when it passes |
| `steps` | 1 to 500 step objects |
| `output` | value or `$expr` template for the execution result |

Unknown keys are errors.

## Steps

Common keys: `id` (`[A-Za-z][A-Za-z0-9_.-]{0,63}`), `type`, `after` (explicit dependencies), `when` (expression; false skips the step), `on_failure` (`fail` or `continue`).

Dependencies are the union of `after` and every `steps.<id>` referenced from the step's expressions, so most graphs need no `after` at all. Cycles are rejected and the cycle path is reported. Independent steps run in parallel.

| Type | Keys | Behaviour |
|---|---|---|
| `activity` | `activity`, `input`, `compensate`, options | Runs an activity on a worker. |
| `compute` | `value` | Evaluates a template; no worker involved. |
| `timer` | `duration` (seconds or template) | Durable timer. |
| `signal` | `signal`, `timeout`, `on_timeout` (`fail`/`continue`) | Waits for a named signal; output is its payload. |
| `approval` | `approvers`, `timeout`, `on_timeout` (`reject`/`approve`/`fail`), `reject_policy` (`continue`/`fail`) | Waits for a human decision. Output `{decision, by, comment}`. Listed approvers are checked against the deciding token's `approver:<name>` roles. |
| `child` | `workflow`, `version`, `input`, `compensate`, options | Starts a child execution and waits for it. Cancelling the parent cancels the child. |
| `fanout` | `items` (template giving a list), `body`, `max_concurrency` (1 to 1000), `on_item_failure` | Runs `body` (an activity or child) once per item with bounded concurrency; output is the list of results in item order. Up to 10000 items. Inside `body`, `item` and `index` are available. |

`compensate` on an activity, child or fanout body names an undo activity and an input template (`result` is the step's result). When the execution fails or is cancelled, completed steps are compensated in exact reverse completion order. A step that itself failed is treated as not applied and is not compensated.

## Options (on a step, or under `defaults`)

`task_queue`, `priority` (-100..100), `retry`, `timeouts` (`start_to_close`, `schedule_to_close`, `heartbeat`), `capabilities` (worker must have all), `concurrency_key`, `cost` (1..100, slots used and fairness weight consumed).

`retry`: `max_attempts` (1..1000), `initial_interval`, `backoff` (1..10), `max_interval`, `jitter` (0..1, deterministic per task and attempt), `non_retryable` (error types).

## Expressions and templates

Anywhere a value is expected, `{"$expr": "<expression>"}` is replaced by its value and `{"$literal": <json>}` is passed through. Expressions are a safe subset of Python expressions: literals, arithmetic (`+ - * / // %`), comparisons, `and or not`, `in`, conditional expressions, list and object literals, list comprehensions, indexing and attribute access on data. Names available: `input`, `steps` (each with `.output`, `.status`), and `item`/`index`/`result` where documented. There are no imports, no calls other than the built-in functions below, no names starting with an underscore, and evaluation has a step budget.

Functions: `len min max sum abs round int float str bool sorted any all keys values get lower upper startswith endswith join range flatten concat`.

Errors raise `invalid_expression`; at definition time they are reported against the step.

## Input schema

A small JSON-schema subset: `type` (`object array string integer number boolean null any`), `required`, `properties`, `items`, `enum`, `additionalProperties` (boolean), `minimum`, `maximum`, `minLength`, `maxLength`, `minItems`, `maxItems`. Inputs that do not match are rejected at start with the list of problems.

## Versioning

Running executions stay pinned to the version they started on. `POST /v1/executions/{id}/migrate` moves an execution to another version only if the new code replays its recorded history without divergence (`dry_run` to test); the static diff (`added`, `removed`, `changed`) is returned for information. `POST /v1/definitions/compare` returns the diff for two bodies.

## Code workflows

For control flow a definition cannot express, an operator registers a Python generator function `fn(ctx, input)` with `engine.registry.register_code(name, version, fn)` from a module loaded by `fabric serve --code-module module:function`. Registration runs the determinism lint (no clock, randomness, I/O, threads, hash-order iteration). See `src/workflow_fabric/workflows/code.py` for a worked example (subscription dunning with signals, timers and cancellation). Code workflows cannot be uploaded over HTTP.

## Bundled examples

`src/workflow_fabric/workflows/definitions/`: `order-fulfilment` (parallel reservations, conditional fraud approval, charge, ship, notify, saga compensation), `loan-approval` (parallel checks, routing, approval with deadline, cooling-off timer, reversible disbursement), `data-pipeline` (fan-out over partitions, child workflow quality gate, load with unload compensation), `data-quality` (the child). All run on clearly synthetic data against the simulated services in `sim/services.py`.
