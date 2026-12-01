"""Resolves workflow names to executable code.

Two sources: tenant-scoped declarative definitions stored in the database, and
operator-registered code workflows (Python generator functions). Declarative
definitions are immutable per (tenant, name, version), so compiled workflows
are cached by that key.
"""

from __future__ import annotations

import threading
from collections import OrderedDict
from dataclasses import dataclass
from typing import Any, Callable

from ..core.dag import make_workflow
from ..core.definition import NAME_RE, Definition
from ..core.determinism import lint
from ..errors import ValidationFailed, WorkflowNotRegistered
from ..store.db import Database
from ..util import loads


@dataclass
class Resolved:
    name: str
    version: int
    fn: Callable[..., Any]
    definition: Definition | None
    kind: str  # "dag" | "code"


class Registry:
    def __init__(self, db: Database, cache_size: int = 512):
        self.db = db
        self.code: dict[str, dict[int, Callable[..., Any]]] = {}
        self._cache: OrderedDict[tuple[str, str, int], Resolved] = OrderedDict()
        self._cache_size = cache_size
        self._lock = threading.Lock()

    def register_code(self, name: str, version: int, fn: Callable[..., Any], *, enforce_determinism: bool = True) -> None:
        if not NAME_RE.match(name):
            raise ValidationFailed(f"invalid workflow name {name!r}")
        if enforce_determinism:
            problems = lint(fn)
            if problems:
                raise ValidationFailed(f"workflow {name} v{version} violates the determinism contract: " + "; ".join(problems),
                                       details={"problems": problems})
        self.code.setdefault(name, {})[version] = fn

    def resolve(self, tenant: str, name: str, version: int | None) -> Resolved:
        if version is None:
            row = self.db.one("SELECT MAX(version) AS v FROM definitions WHERE tenant=? AND name=? AND status='active'",
                              (tenant, name))
            dv = row["v"] if row else None
            cv = max(self.code.get(name, {}), default=None)
            version = max(x for x in (dv, cv) if x is not None) if (dv or cv) else None
            if version is None:
                raise WorkflowNotRegistered(f"no active version of workflow {name!r}")
        return self._resolve_exact(tenant, name, version)

    def _resolve_exact(self, tenant: str, name: str, version: int) -> Resolved:
        key = (tenant, name, version)
        with self._lock:
            hit = self._cache.get(key)
            if hit:
                self._cache.move_to_end(key)
                return hit
        row = self.db.one("SELECT body FROM definitions WHERE tenant=? AND name=? AND version=?", (tenant, name, version))
        if row:
            d = Definition.from_dict(loads(row["body"]))
            res = Resolved(name, version, make_workflow(d), d, "dag")
        elif version in self.code.get(name, {}):
            res = Resolved(name, version, self.code[name][version], None, "code")
        else:
            raise WorkflowNotRegistered(f"workflow {name!r} version {version} is not registered")
        with self._lock:
            self._cache[key] = res
            while len(self._cache) > self._cache_size:
                self._cache.popitem(last=False)
        return res

    def invalidate(self, tenant: str | None = None) -> None:
        with self._lock:
            for k in [k for k in self._cache if tenant is None or k[0] == tenant]:
                del self._cache[k]
