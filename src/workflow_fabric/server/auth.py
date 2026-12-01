"""API tokens, roles and permissions.

A token looks like `fab_<12 hex id>_<43 url-safe chars>`. Only the SHA-256 of
the secret part is stored; the token itself is shown once, at creation. The id
part selects the row, so the secret is compared (in constant time) against one
stored hash and no secret-dependent lookup happens.

Tokens are bound to one tenant, except platform tokens (`tenant` is None):
`platform_admin`, shared `worker` (serves every tenant) and `metrics`.
"""

from __future__ import annotations

import hashlib
import hmac
import re
import secrets
from dataclasses import dataclass
from typing import Any

from ..clock import Clock
from ..errors import Conflict, NotFound, Unauthorized, ValidationFailed
from ..store.db import Database
from ..util import dumps, loads

TOKEN_RE = re.compile(r"^fab_([0-9a-f]{12})_([A-Za-z0-9_-]{43})$")
APPROVER_RE = re.compile(r"^approver:[A-Za-z0-9._-]{1,64}$")

READ, EXECUTE, MANAGE, DEFINE, APPROVE, WORKER, METRICS, PLATFORM = (
    "read", "execute", "manage", "define", "approve", "worker", "metrics", "platform")

TENANT_PERMS = frozenset({READ, EXECUTE, MANAGE, DEFINE, APPROVE})
ROLE_PERMS: dict[str, frozenset[str]] = {
    "viewer": frozenset({READ}),
    "operator": frozenset({READ, EXECUTE}),
    "tenant_admin": TENANT_PERMS,
    "worker": frozenset({WORKER}),
    "metrics": frozenset({METRICS}),
    "platform_admin": TENANT_PERMS | {METRICS, PLATFORM},
}
TENANT_ROLES = frozenset({"viewer", "operator", "tenant_admin", "worker"})
PLATFORM_ROLES = frozenset({"platform_admin", "worker", "metrics"})
DUMMY_HASH = hashlib.sha256(b"dummy").hexdigest()


def new_token() -> tuple[str, str, str]:
    """Return `(token_id, token, secret_hash)`."""
    tid, secret = secrets.token_hex(6), secrets.token_urlsafe(32)
    return tid, f"fab_{tid}_{secret}", hashlib.sha256(secret.encode()).hexdigest()


def perms_for(roles: frozenset[str] | set[str]) -> frozenset[str]:
    out: set[str] = set()
    for r in roles:
        if APPROVER_RE.match(r):
            out |= {READ, APPROVE}
        else:
            out |= ROLE_PERMS.get(r, frozenset())
    return frozenset(out)


@dataclass(frozen=True)
class Principal:
    token_id: str
    name: str
    tenant: str | None
    roles: frozenset[str]
    perms: frozenset[str]

    @property
    def is_platform(self) -> bool:
        return "platform_admin" in self.roles

    def can(self, perm: str) -> bool:
        return perm in self.perms


class TokenStore:
    def __init__(self, db: Database, clock: Clock):
        self.db, self.clock = db, clock

    @staticmethod
    def check_roles(roles: Any, tenant: str | None) -> frozenset[str]:
        if not isinstance(roles, list) or not roles or len(roles) > 16 or not all(isinstance(r, str) for r in roles):
            raise ValidationFailed("roles must be a non-empty list of role names")
        allowed = TENANT_ROLES if tenant is not None else PLATFORM_ROLES
        out = set()
        for r in roles:
            if r in allowed or (tenant is not None and APPROVER_RE.match(r)):
                out.add(r)
            else:
                where = "tenant" if tenant is not None else "platform"
                raise ValidationFailed(f"role {r!r} is not valid for a {where} token")
        return frozenset(out)

    def create(self, *, tenant: str | None, roles: Any, name: str, ttl: float | None = None) -> dict[str, Any]:
        if not isinstance(name, str) or not 1 <= len(name) <= 100:
            raise ValidationFailed("name must be 1 to 100 characters")
        if ttl is not None and (isinstance(ttl, bool) or not isinstance(ttl, (int, float)) or not 1 <= ttl <= 10 * 31_536_000):
            raise ValidationFailed("ttl must be between 1 second and 10 years")
        rset = self.check_roles(roles, tenant)
        tid, token, h = new_token()
        now = self.clock.now()
        with self.db.tx():
            if tenant is not None:
                row = self.db.one("SELECT disabled FROM tenants WHERE id=?", (tenant,))
                if row is None:
                    raise NotFound(f"tenant {tenant!r} not found")
            self.db.execute("INSERT INTO tokens(id,token_hash,tenant,roles,name,created_at,expires_at) VALUES (?,?,?,?,?,?,?)",
                            (tid, h, tenant, dumps(sorted(rset)), name, now, None if ttl is None else now + ttl))
        return {"id": tid, "token": token, "tenant": tenant, "roles": sorted(rset), "name": name,
                "expires_at": None if ttl is None else now + ttl}

    def ensure_bootstrap(self, token: str) -> bool:
        """Install a caller-supplied platform admin token (for example from the environment).

        Idempotent. The token must have the standard shape, so a weak value is rejected.
        """
        m = TOKEN_RE.match(token or "")
        if not m:
            raise ValidationFailed("bootstrap token must look like fab_<12 hex>_<43 url-safe characters>")
        tid, h = m.group(1), hashlib.sha256(m.group(2).encode()).hexdigest()
        with self.db.tx():
            row = self.db.one("SELECT token_hash, tenant, roles FROM tokens WHERE id=?", (tid,))
            if row is not None:
                if not hmac.compare_digest(row["token_hash"], h):
                    raise Conflict("a different token with this id already exists")
                return False
            self.db.execute("INSERT INTO tokens(id,token_hash,tenant,roles,name,created_at) VALUES (?,?,NULL,?,?,?)",
                            (tid, h, dumps(["platform_admin"]), "bootstrap", self.clock.now()))
            return True

    def authenticate(self, token: str | None) -> Principal:
        m = TOKEN_RE.match(token or "")
        row = self.db.one("SELECT * FROM tokens WHERE id=?", (m.group(1),)) if m else None
        stored = row["token_hash"] if row else DUMMY_HASH
        given = hashlib.sha256(m.group(2).encode()).hexdigest() if m else DUMMY_HASH
        ok = hmac.compare_digest(stored, given) and row is not None and m is not None
        if not ok:
            raise Unauthorized("invalid or missing credentials")
        assert row is not None
        if row["revoked"] or (row["expires_at"] is not None and row["expires_at"] <= self.clock.now()):
            raise Unauthorized("invalid or missing credentials")
        if row["tenant"] is not None:
            t = self.db.one("SELECT disabled FROM tenants WHERE id=?", (row["tenant"],))
            if t is None or t["disabled"]:
                raise Unauthorized("invalid or missing credentials")
        roles = frozenset(loads(row["roles"]))
        return Principal(row["id"], row["name"], row["tenant"], roles, perms_for(roles))

    def list(self, tenant: str | None = None, *, all_tenants: bool = False) -> list[dict[str, Any]]:
        if all_tenants:
            rows = self.db.query("SELECT * FROM tokens ORDER BY created_at, id")
        elif tenant is None:
            rows = self.db.query("SELECT * FROM tokens WHERE tenant IS NULL ORDER BY created_at, id")
        else:
            rows = self.db.query("SELECT * FROM tokens WHERE tenant=? ORDER BY created_at, id", (tenant,))
        return [{"id": r["id"], "tenant": r["tenant"], "roles": loads(r["roles"]), "name": r["name"],
                 "created_at": r["created_at"], "expires_at": r["expires_at"], "revoked": bool(r["revoked"])} for r in rows]

    def revoke(self, token_id: str, tenant: str | None, *, any_tenant: bool = False) -> None:
        with self.db.tx():
            sql, params = "UPDATE tokens SET revoked=1 WHERE id=?", [token_id]
            if not any_tenant:
                sql += " AND tenant IS ?"
                params.append(tenant)
            if self.db.execute(sql, tuple(params)).rowcount == 0:
                raise NotFound(f"token {token_id!r} not found")

    # ---- audit trail ---------------------------------------------------------------
    def audit(self, *, tenant: str | None, actor: str, action: str, target: str | None, request_id: str | None,
              detail: Any = None) -> None:
        self.db.execute("INSERT INTO audit(ts,tenant,actor,action,target,request_id,detail) VALUES (?,?,?,?,?,?,?)",
                        (self.clock.now(), tenant, actor, action, target, request_id, None if detail is None else dumps(detail)))

    def audit_log(self, tenant: str | None, *, limit: int = 100, after: int = 0, all_tenants: bool = False) -> list[dict[str, Any]]:
        limit = max(1, min(int(limit), 1000))
        if all_tenants:
            rows = self.db.query("SELECT * FROM audit WHERE id>? ORDER BY id LIMIT ?", (after, limit))
        else:
            rows = self.db.query("SELECT * FROM audit WHERE tenant IS ? AND id>? ORDER BY id LIMIT ?", (tenant, after, limit))
        return [{"id": r["id"], "ts": r["ts"], "tenant": r["tenant"], "actor": r["actor"], "action": r["action"],
                 "target": r["target"], "request_id": r["request_id"], "detail": loads(r["detail"])} for r in rows]


class FailureLimiter:
    """Throttle clients that keep sending bad credentials (per remote address, sliding window)."""

    def __init__(self, limit: int, window: float, clock: Clock, max_entries: int = 10_000):
        import threading
        from collections import deque
        self._deque = deque
        self.limit, self.window, self.clock, self.max_entries = limit, window, clock, max_entries
        self._hits: dict[str, Any] = {}
        self._lock = threading.Lock()

    def blocked(self, key: str) -> float:
        """Seconds until the client may try again, 0 if it is not blocked."""
        if self.limit <= 0:
            return 0.0
        now = self.clock.now()
        with self._lock:
            q = self._hits.get(key)
            if not q:
                return 0.0
            while q and q[0] <= now - self.window:
                q.popleft()
            if not q:
                del self._hits[key]
                return 0.0
            return max(0.0, q[0] + self.window - now) if len(q) >= self.limit else 0.0

    def fail(self, key: str) -> None:
        if self.limit <= 0:
            return
        now = self.clock.now()
        with self._lock:
            if key not in self._hits and len(self._hits) >= self.max_entries:
                stale = [k for k, q in self._hits.items() if not q or q[-1] <= now - self.window]
                for k in stale or [next(iter(self._hits))]:
                    self._hits.pop(k, None)
            self._hits.setdefault(key, self._deque(maxlen=self.limit)).append(now)
