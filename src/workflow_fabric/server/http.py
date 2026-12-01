"""HTTP plumbing: request and response objects, routing, strict JSON parsing."""

from __future__ import annotations

import json
import re
from dataclasses import dataclass, field
from typing import Any, Callable
from urllib.parse import parse_qsl, unquote

from ..errors import FabricError, ValidationFailed

REQUEST_ID_RE = re.compile(r"^[A-Za-z0-9._-]{1,64}$")
MAX_QUERY_PARAMS = 32


class MethodNotAllowed(FabricError):
    code = "method_not_allowed"
    status = 405

    def __init__(self, allowed: list[str]):
        super().__init__("method not allowed", details={"allowed": allowed})
        self.allowed = allowed


class RouteNotFound(FabricError):
    code = "not_found"
    status = 404


class UnsupportedMediaType(FabricError):
    code = "unsupported_media_type"
    status = 415


class TooManyRequests(FabricError):
    code = "rate_limited"
    status = 429

    def __init__(self, message: str, retry_after: float):
        super().__init__(message)
        self.retry_after = retry_after


class Unavailable(FabricError):
    code = "unavailable"
    status = 503


@dataclass
class Request:
    method: str
    path: str
    params: dict[str, str]
    query: dict[str, str]
    headers: dict[str, str]
    body: bytes
    remote: str
    request_id: str
    principal: Any = None
    tenant: str | None = None
    extra: dict[str, Any] = field(default_factory=dict)

    def json(self) -> Any:
        """The body parsed as strict JSON; an empty body is `None`."""
        if not self.body:
            return None
        return parse_json(self.body)

    def obj(self, required: bool = True) -> dict[str, Any]:
        v = self.json()
        if v is None:
            if required:
                raise ValidationFailed("a JSON object body is required")
            return {}
        if not isinstance(v, dict):
            raise ValidationFailed("the body must be a JSON object")
        return v


@dataclass
class Response:
    status: int = 200
    payload: Any = None
    headers: dict[str, str] = field(default_factory=dict)
    raw: bytes | None = None
    content_type: str = "application/json"


def _no_constant(name: str) -> Any:
    raise ValueError(f"{name} is not valid JSON")


def _no_dupes(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for k, v in pairs:
        if k in out:
            raise ValueError(f"duplicate key {k!r}")
        out[k] = v
    return out


def parse_json(body: bytes) -> Any:
    """Strict JSON: UTF-8, no NaN or Infinity, no duplicate keys, bounded depth."""
    try:
        text = body.decode("utf-8")
        return json.loads(text, parse_constant=_no_constant, object_pairs_hook=_no_dupes)
    except RecursionError:
        raise ValidationFailed("JSON is nested too deeply") from None
    except (ValueError, UnicodeDecodeError) as exc:
        raise ValidationFailed(f"malformed JSON: {str(exc)[:120]}") from None


Handler = Callable[[Request, Any], Any]


@dataclass
class Route:
    method: str
    pattern: str
    fn: Handler
    perm: str | None = None  # None means public
    scope: str = "tenant"  # tenant | platform | worker | public | any
    audit: str | None = None
    max_body: int | None = None
    raw_body: bool = False  # webhooks: any content type, body not parsed by the framework
    wakes: bool = True  # does a success change what long-polling workers wait for?
    segs: tuple[str, ...] = ()


class Router:
    def __init__(self) -> None:
        self.routes: list[Route] = []
        self._by_len: dict[int, list[Route]] = {}

    def add(self, method: str, pattern: str, fn: Handler, **kw: Any) -> Route:
        r = Route(method, pattern, fn, segs=tuple(pattern.strip("/").split("/")), **kw)
        self.routes.append(r)
        self._by_len.setdefault(len(r.segs), []).append(r)
        return r

    def match(self, method: str, raw_path: str) -> tuple[Route, dict[str, str]]:
        if not raw_path.startswith("/") or raw_path.startswith("//"):
            raise RouteNotFound("no such endpoint")  # exactly one leading slash: no alternative spellings of a route
        parts = raw_path[1:].split("/")
        allowed: list[str] = []
        for r in self._by_len.get(len(parts), ()):
            params: dict[str, str] = {}
            for want, got in zip(r.segs, parts):
                if want.startswith("{"):
                    v = unquote(got)
                    if not v or "\x00" in v:
                        break
                    params[want[1:-1]] = v
                elif want != got:
                    break
            else:
                if r.method == method:
                    return r, params
                allowed.append(r.method)
        if allowed:
            raise MethodNotAllowed(sorted(set(allowed)))
        raise RouteNotFound("no such endpoint")


def parse_query(qs: str) -> dict[str, str]:
    try:
        pairs = parse_qsl(qs, keep_blank_values=True, max_num_fields=MAX_QUERY_PARAMS, strict_parsing=False, errors="strict")
    except ValueError:
        raise ValidationFailed("malformed or oversized query string") from None
    out: dict[str, str] = {}
    for k, v in pairs:
        if k in out:
            raise ValidationFailed(f"query parameter {k!r} given twice")
        out[k] = v
    return out


# ---- typed field access for handlers ----------------------------------------------------

MISSING: Any = object()


def field_of(body: dict[str, Any], name: str, types: type | tuple[type, ...], default: Any = MISSING, *, nullable: bool = False) -> Any:
    if name not in body:
        if default is MISSING:
            raise ValidationFailed(f"{name} is required")
        return default
    v = body[name]
    if v is None and nullable:
        return None
    ts = types if isinstance(types, tuple) else (types,)
    ok = isinstance(v, ts) and not (isinstance(v, bool) and bool not in ts)
    if not ok:
        raise ValidationFailed(f"{name} must be of type {'/'.join(t.__name__ for t in ts)}")
    return v


def int_param(q: dict[str, str], name: str, default: int, lo: int, hi: int) -> int:
    if name not in q:
        return default
    try:
        v = int(q[name])
    except ValueError:
        raise ValidationFailed(f"{name} must be an integer") from None
    if not lo <= v <= hi:
        raise ValidationFailed(f"{name} must be between {lo} and {hi}")
    return v
