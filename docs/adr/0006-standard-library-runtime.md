# ADR 0006: Standard-library-only runtime, including HTTP server and client

Status: accepted

## Context
The runtime handles credentials and runs inside customers' infrastructure. Every third-party package is supply-chain surface and a licence to track.

## Decision
The `workflow_fabric` package imports only the Python standard library. The server is `http.server` on a bounded thread-per-connection model with hardening added on top (size limits, strict framing, timeouts, connection cap, graceful drain). The client uses `http.client`. Development tools (pytest, hypothesis, coverage, bandit, cyclonedx) are installed separately and are not redistributed.

## Consequences
- Dependency and licence inventory for the runtime is empty apart from CPython itself.
- No async server, no HTTP/2, no TLS session tuning. TLS termination at a proxy is the recommended production setup; built-in TLS exists and is tested.
- Thread-per-connection bounds concurrency by the configured connection cap; benchmark figures state the limits.
