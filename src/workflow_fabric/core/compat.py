"""Compatibility of a new workflow version with executions already in flight.

Two layers:

* `diff` is a static, human-readable classification of what changed between
  two definitions (added / removed / changed steps).
* `replay_check` is authoritative: it replays an execution's real history
  under the candidate code and fails if any recorded command would be issued
  differently. An execution may be migrated to a new version if and only if
  that replay succeeds.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Callable

from ..errors import NondeterminismError
from . import events as ev
from .definition import Definition, _step_to_dict
from .runner import replay


@dataclass
class DiffReport:
    added: list[str] = field(default_factory=list)
    removed: list[str] = field(default_factory=list)
    changed: dict[str, list[str]] = field(default_factory=dict)  # step id -> changed fields
    top_level: list[str] = field(default_factory=list)

    @property
    def backward_compatible(self) -> bool:
        """Pure additions: no step was removed or altered."""
        return not self.removed and not self.changed

    def to_dict(self) -> dict[str, Any]:
        return {"added": self.added, "removed": self.removed, "changed": self.changed,
                "top_level": self.top_level, "backward_compatible": self.backward_compatible}


def diff(old: Definition, new: Definition) -> DiffReport:
    r = DiffReport()
    o = {s.id: _step_to_dict(s) for s in old.steps}
    n = {s.id: _step_to_dict(s) for s in new.steps}
    r.added = [s for s in n if s not in o]
    r.removed = [s for s in o if s not in n]
    for sid in n:
        if sid in o and o[sid] != n[sid]:
            r.changed[sid] = sorted(k for k in set(o[sid]) | set(n[sid]) if o[sid].get(k) != n[sid].get(k))
    for k in ("failure_policy", "cancel_policy", "input_schema", "output", "defaults", "execution_timeout"):
        if old.to_dict().get(k) != new.to_dict().get(k):
            r.top_level.append(k)
    return r


def replay_check(fn: Callable[..., Any], execution_id: str, events: list[ev.Event]) -> None:
    """Raise NondeterminismError if `fn` cannot reproduce the recorded history."""
    replay(fn, execution_id, events)


def can_replay(fn: Callable[..., Any], execution_id: str, events: list[ev.Event]) -> tuple[bool, str]:
    try:
        replay_check(fn, execution_id, events)
        return True, ""
    except NondeterminismError as e:
        return False, e.message
