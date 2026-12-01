# ADR 0010: A restricted expression language instead of eval or a third-party engine

Status: accepted

## Decision
Expressions (conditions, input mapping) are a subset of Python expression syntax parsed with `ast` and interpreted by a whitelist walker: no attribute calls, no names starting with an underscore, no exponentiation, and bounded source length, node count, sequence size and evaluation steps. Free names are checked against what the context provides at definition time, which is also how dependencies between steps are inferred.

## Consequences
- Definitions can be accepted from tenants without running arbitrary code.
- Known escape and exhaustion attempts are in a regression list, and the fuzz suite checks that the compiler and evaluator raise only `ExpressionError` within a time bound.
