"""Retry policy with exponential backoff and deterministic jitter."""

from __future__ import annotations

import hashlib
from dataclasses import dataclass, field
from typing import Any

from ..errors import ValidationFailed


@dataclass(frozen=True)
class RetryPolicy:
    max_attempts: int = 3
    initial_interval: float = 1.0
    backoff: float = 2.0
    max_interval: float = 60.0
    jitter: float = 0.0  # fraction of the interval, 0..1
    non_retryable: tuple[str, ...] = field(default_factory=tuple)

    def __post_init__(self) -> None:
        if not (isinstance(self.max_attempts, int) and 1 <= self.max_attempts <= 1000):
            raise ValidationFailed("retry.max_attempts must be an integer in 1..1000")
        if not (0 <= self.initial_interval <= 86_400):
            raise ValidationFailed("retry.initial_interval must be in 0..86400 seconds")
        if not (1.0 <= self.backoff <= 10.0):
            raise ValidationFailed("retry.backoff must be in 1..10")
        if not (0 <= self.max_interval <= 86_400):
            raise ValidationFailed("retry.max_interval must be in 0..86400 seconds")
        if not (0.0 <= self.jitter <= 1.0):
            raise ValidationFailed("retry.jitter must be in 0..1")

    @classmethod
    def from_dict(cls, d: dict[str, Any] | None) -> "RetryPolicy":
        if d is None:
            return cls()
        if not isinstance(d, dict):
            raise ValidationFailed("retry must be an object")
        unknown = set(d) - {"max_attempts", "initial_interval", "backoff", "max_interval", "jitter", "non_retryable"}
        if unknown:
            raise ValidationFailed(f"unknown retry keys: {sorted(unknown)}")
        nr = d.get("non_retryable", [])
        if not isinstance(nr, (list, tuple)) or not all(isinstance(x, str) for x in nr):
            raise ValidationFailed("retry.non_retryable must be a list of strings")
        kw = {k: v for k, v in d.items() if k != "non_retryable"}
        for k, v in kw.items():
            if isinstance(v, bool) or not isinstance(v, (int, float)):
                raise ValidationFailed(f"retry.{k} must be a number")
        return cls(non_retryable=tuple(nr), **kw)

    def to_dict(self) -> dict[str, Any]:
        return {
            "max_attempts": self.max_attempts, "initial_interval": self.initial_interval,
            "backoff": self.backoff, "max_interval": self.max_interval,
            "jitter": self.jitter, "non_retryable": list(self.non_retryable),
        }

    def delay(self, attempt: int, seed: str = "") -> float:
        """Delay before attempt `attempt + 1`, where `attempt` failed (1-based).

        Jitter is a pure function of (seed, attempt) so schedules are reproducible.
        """
        try:
            grown = self.initial_interval * (self.backoff ** (attempt - 1)) if self.initial_interval > 0 else 0.0
        except OverflowError:  # backoff ** n leaves the float range long before max_attempts (1000) is reached
            grown = float("inf")
        base = min(self.max_interval, grown)
        if self.jitter <= 0 or base <= 0:
            return base
        h = hashlib.sha256(f"{seed}:{attempt}".encode()).digest()
        frac = int.from_bytes(h[:8], "big") / float(1 << 64)
        return base * (1.0 - self.jitter + self.jitter * frac)

    def retryable(self, error_type: str | None) -> bool:
        return error_type not in self.non_retryable
