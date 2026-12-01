"""Small shared helpers: canonical JSON, hashing, ids, payload checks."""

from __future__ import annotations

import hashlib
import json
import math
import uuid
from typing import Any

from .errors import PayloadTooLarge, ValidationFailed

MAX_PAYLOAD_BYTES = 1_048_576


def canonical_json(obj: Any) -> str:
    """Deterministic JSON text: sorted keys, no whitespace, no NaN/Infinity."""
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=True, allow_nan=False)


def fingerprint(obj: Any) -> str:
    return hashlib.sha256(canonical_json(obj).encode()).hexdigest()[:16]


def dumps(obj: Any) -> str:
    return json.dumps(obj, separators=(",", ":"), ensure_ascii=True, allow_nan=False)


def loads(text: str | None) -> Any:
    return None if text is None else json.loads(text)


def new_id(prefix: str = "") -> str:
    return f"{prefix}{uuid.uuid4().hex}"


def check_json(value: Any, *, what: str = "value", max_bytes: int = MAX_PAYLOAD_BYTES, depth: int = 64) -> Any:
    """Reject anything that is not plain JSON, or is oversized or too deep."""

    def walk(v: Any, d: int) -> None:
        if d > depth:
            raise ValidationFailed(f"{what} is nested deeper than {depth} levels")
        if v is None or isinstance(v, (bool, str, int)):
            return
        if isinstance(v, float):
            if not math.isfinite(v):
                raise ValidationFailed(f"{what} contains a non-finite number")
            return
        if isinstance(v, list):
            for x in v:
                walk(x, d + 1)
            return
        if isinstance(v, dict):
            for k, x in v.items():
                if not isinstance(k, str):
                    raise ValidationFailed(f"{what} has a non-string key")
                walk(x, d + 1)
            return
        raise ValidationFailed(f"{what} contains a non-JSON value of type {type(v).__name__}")

    walk(value, 0)
    size = len(canonical_json(value))
    if size > max_bytes:
        raise PayloadTooLarge(f"{what} is {size} bytes; limit is {max_bytes}")
    return value
