# ADR 0003: Declarative DAG definitions are interpreted as ordinary workflow code

Status: accepted

## Context
Customers need both typed, reviewable, versioned definitions (dependency graphs, conditions, fan-out, approvals, compensation) and the freedom to write code for unusual control flow.

## Decision
A JSON definition is validated (types, expression compilation, dependency inference from `$expr` references to `steps.<id>`, cycle detection with the cycle path, topological levels) and executed by an interpreter that is itself a replayable generator. Code workflows (Python generators registered by the operator) use the same runner. Command keys derive from step ids (`s:<id>`, `s:<id>#<n>`, `c:<id>`), so adding an unrelated step does not renumber existing commands.

## Consequences
- Declarative and code workflows share durability, determinism checking, cancellation and migration.
- Version compatibility has a static diff (informative) and a replay check (authoritative).
- Code workflows cannot be uploaded through the API: they are trusted operator code loaded with `--code-module`.
