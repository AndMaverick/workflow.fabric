# ADR 0005: Weighted fair dispatch across tenants by virtual time

Status: accepted

## Context
One tenant with a deep backlog must not starve others, and tenants may be bought at different service weights.

## Decision
Start-time fair queueing. Each tenant has a pass value; dispatching a task of cost c for a tenant of weight w advances its pass by c/w. A global virtual time follows the smallest pass served, and a tenant that was idle re-enters at the global virtual time so it cannot bank credit. Within a tenant, tasks are ordered by priority then arrival, with capability, queue, pause and concurrency-key filters applied. Per-tenant concurrent-activity quotas are enforced at lease time.

## Consequences
- Measured shares track weights within a few percentage points in tests (`tests/integration/test_scheduling.py`).
- Priority is strict inside a tenant, so low priority can starve there. Documented.
- Candidate scan per lease is bounded (200 rows per tenant), which bounds latency but can hide eligible tasks behind many ineligible ones.
