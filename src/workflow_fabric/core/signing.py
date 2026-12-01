"""Webhook signatures: `t=<unix>,v1=<hex hmac-sha256(secret, "<t>.<body>")>`.

The timestamp is signed, so a captured request cannot be replayed outside the
tolerance window, and its body cannot be altered. Several `v1=` values may be
present so a sender can sign with old and new secrets during rotation.
"""

from __future__ import annotations

import hashlib
import hmac

TOLERANCE_SECONDS = 300


def sign(secret: str, timestamp: int, body: bytes) -> str:
    mac = hmac.new(secret.encode(), f"{timestamp}.".encode() + body, hashlib.sha256).hexdigest()
    return f"t={timestamp},v1={mac}"


def verify(secrets: list[str], header: str | None, body: bytes, now: float, tolerance: int = TOLERANCE_SECONDS) -> bool:
    if not header or len(header) > 2048 or not secrets:
        return False
    ts: int | None = None
    sigs: list[str] = []
    for part in header.split(","):
        k, _, v = part.strip().partition("=")
        if k == "t" and v.isdigit() and len(v) <= 12:
            ts = int(v)
        elif k == "v1" and len(v) == 64:
            sigs.append(v.lower())
    if ts is None or not sigs or abs(now - ts) > tolerance:
        return False
    ok = False
    for secret in secrets:  # no early exit: constant work regardless of which secret matched
        expected = hmac.new(secret.encode(), f"{ts}.".encode() + body, hashlib.sha256).hexdigest()
        for s in sigs:
            ok |= hmac.compare_digest(expected, s)
    return ok
