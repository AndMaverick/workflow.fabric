# ADR 0007: Hashed bearer tokens bound to a tenant, with role-derived permissions

Status: accepted

## Decision
Tokens are `fab_<12 hex id>_<43 url-safe chars>` (256 bits of secret). Only the SHA-256 of the secret is stored; verification is constant-time against the single row selected by id, with equivalent work for unknown ids. A token is bound to one tenant, or is a platform token (`platform_admin`, shared `worker`, `metrics`). Roles map to permissions (`read`, `execute`, `manage`, `define`, `approve`, `worker`, `metrics`, `platform`); each route declares the permission it needs and the dispatcher enforces it before any handler runs. Tenant is never taken from the request except for platform admins (header `X-Fabric-Tenant`). Approver identity is the authenticated token name. Failed authentication is throttled per client address.

## Consequences
- A test iterates every registered route and every role and checks the 401/403/allowed outcome against the declared permission, so a new route cannot silently ship unprotected.
- Webhook secrets must be stored recoverably (HMAC verification needs them); they are not hashed. Recorded in `SECURITY.md`.
- No per-token rate limits and no token scopes finer than roles.
