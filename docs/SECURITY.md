# Security

New software. It has been tested by its own authors with the suites listed here. It has had no independent security review and no penetration test. Treat the statements below as claims backed by the named tests, not as certification.

## Assets and trust boundaries

- Tenant data (inputs, results, histories) must not cross tenants.
- Tokens and webhook secrets must not leak.
- The server must stay available under malformed or hostile requests.
- Trusted: the operator (runs the process, owns the database file, loads code workflows with `--code-module`), and workers holding a `worker` token for the activities they run.
- Untrusted: every HTTP client until authenticated; tenant-supplied definitions and expressions; webhook senders until the signature verifies.

## Controls and where they are verified

| Control | Verified by |
|---|---|
| Every non-public route rejects missing credentials with 401 | `tests/security/test_server_security.py::test_every_protected_route_rejects_a_missing_token_with_401` |
| Each route enforces the permission it declares, for every role | `test_tenant_token_roles_match_the_declared_route_permissions` (all routes x all tenant roles) |
| Unknown, wrong, revoked, expired and disabled-tenant credentials are indistinguishable | `test_unknown_wrong_revoked_expired_and_disabled_all_look_identical` |
| Failed-authentication throttling per address, expiring | `test_repeated_bad_credentials_trigger_a_lockout_that_expires` |
| Token secrets stored only as SHA-256; never in logs or audit rows | `test_token_secrets_are_stored_only_as_hashes_and_never_in_the_audit_trail`, `test_request_log_is_one_json_line_without_credentials_or_bodies` |
| Tenant isolation on reads, writes, lists, ids, schedules, hooks, triggers, tokens, worker task ids | `test_tenant_b_cannot_see_or_touch_anything_of_tenant_a`, `test_workers_of_one_tenant_cannot_receive_or_complete_another_tenants_tasks`, `test_a_token_cannot_be_pointed_at_another_tenant_with_the_tenant_header` |
| Privilege escalation through token creation blocked | `test_role_validation_blocks_privilege_escalation_through_token_creation`, `test_platform_admin_cannot_be_minted_through_a_tenant_endpoint_or_via_roles_smuggled_in_other_fields` |
| Approver identity is the authenticated token, not the request body | `test_approver_identity_comes_from_the_token_not_from_the_request_body` |
| Webhook forgery, tampering, replay (stale and future timestamps), unsigned, unknown hook all give the same 401; oversize refused first; forgeries throttled | `test_forged_tampered_replayed_and_unsigned_webhooks_are_all_the_same_401`, `test_oversized_webhook_bodies_are_refused_before_any_signature_work`, `test_repeated_webhook_forgeries_are_throttled_per_client` |
| Hostile identifiers (SQL metacharacters, NUL, traversal, very long, unicode) cause no 5xx and no damage; all SQL is parameterised | `test_hostile_identifiers_never_cause_a_server_error_or_damage` |
| Protocol abuse (garbage, oversized lines and headers, conflicting or duplicate lengths, chunked bodies, absolute URIs, header injection, request smuggling attempt) survived | `test_raw_protocol_abuse_leaves_the_server_healthy`, `test_smuggled_second_request_in_a_rejected_body_is_never_executed`, `tests/fuzz/test_fuzz_http.py` |
| One canonical spelling per route (no `//`, no trailing slash, no dot segments) so path-based proxy rules cannot be bypassed | `test_routing_edge_cases_never_match_unintended_handlers` |
| Internal errors return a generic 500 with a request id; detail only in the server log | `test_internal_errors_return_a_generic_500_and_log_the_detail_server_side` |
| Expressions cannot escape or exhaust resources | `tests/fuzz/test_fuzz_core.py` (escape list, fuzzing with time bound) |
| Slow clients dropped, connection count capped, body sizes capped, idle keep-alive connections closed on shutdown | `tests/server/test_server_lifecycle.py` |
| Static analysis | `bandit` over `src/`, result recorded in `docs/MEASUREMENTS.md` |

## Defects found while building and testing the server (each fixed, each with a regression test)

1. Unauthenticated requests with no `Authorization` header counted toward the lockout, so a misconfigured client could lock out an address. Only presented-but-invalid credentials count now.
2. `//v1/...` reached handlers because the standard library collapses leading slashes before the router sees the path. The router now uses the original request target.
3. Malformed or oversized query strings raised an unhandled `ValueError` (500). Now 400.
4. Conflicting duplicate `Content-Length` headers were accepted. Now 400 and the connection is closed.
5. Oversized bodies were answered with a reset instead of a 413 because the server closed without reading. It now drains a bounded amount so the client can read the 413.
6. Replay and projection raised raw `KeyError` on a damaged history, failing every request that touched the execution. Now the execution is quarantined and remains describable.

## Known weaknesses and non-goals

- Webhook secrets are stored in the database in recoverable form (HMAC verification needs the secret). Anyone who can read the database file can forge webhooks. Protect the file (permissions, volume encryption). There is no encryption at rest.
- Tokens have no scopes finer than roles and no per-token rate limits. Throttling is per client address and only for failed authentication. Behind a proxy all clients share the proxy address unless the proxy is the only thing that can reach the server; there is no `X-Forwarded-For` handling.
- TLS is built in (TLS 1.2 or newer, certificate and key from files, no client certificates, no reload without restart). Terminating TLS at a proxy is the recommended setup.
- Code workflows and `--code-module` import arbitrary Python: they are operator-trusted code, never tenant input.
- The `--chaos` flag kills the process on purpose. Never enable it outside tests.
- Activities run in worker processes the customer controls; the platform does not sandbox them.
- No denial-of-service guarantee: a tenant with a valid token can consume the single writer's time. Quotas limit executions, activities and history size; there is no request-rate quota per tenant.
- Not tested: timing side channels beyond the equal-work design of token and webhook verification, TLS configuration against external scanners, dependency vulnerabilities of development tools.

## Reporting

Private repository. Report defects to the AndMaverick engineering owner directly.
