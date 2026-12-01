"""Error taxonomy. Every error that crosses the API carries a stable code."""

from __future__ import annotations

from typing import Any


class FabricError(Exception):
    code = "internal"
    status = 500

    def __init__(self, message: str, *, details: Any = None):
        super().__init__(message)
        self.message = message
        self.details = details

    def to_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {"code": self.code, "message": self.message}
        if self.details is not None:
            out["details"] = self.details
        return out


class ValidationFailed(FabricError):
    code = "validation_failed"
    status = 400


class DefinitionError(ValidationFailed):
    """A workflow definition is structurally or semantically invalid."""

    code = "invalid_definition"

    def __init__(self, problems: list[str]):
        super().__init__("; ".join(problems[:5]) + (" ..." if len(problems) > 5 else ""),
                         details={"problems": problems})
        self.problems = problems


class ExpressionError(ValidationFailed):
    code = "invalid_expression"


class Unauthorized(FabricError):
    code = "unauthorized"
    status = 401


class Forbidden(FabricError):
    code = "forbidden"
    status = 403


class NotFound(FabricError):
    code = "not_found"
    status = 404


class Conflict(FabricError):
    code = "conflict"
    status = 409


class InvalidState(Conflict):
    code = "invalid_state"


class StaleLease(Conflict):
    """A worker reported on a task attempt it no longer holds."""

    code = "stale_lease"


class QuotaExceeded(FabricError):
    code = "quota_exceeded"
    status = 429


class PayloadTooLarge(FabricError):
    code = "payload_too_large"
    status = 413


class NondeterminismError(FabricError):
    """Workflow code issued commands that disagree with the recorded history."""

    code = "nondeterminism"
    status = 409


class WorkflowNotRegistered(FabricError):
    code = "workflow_not_registered"
    status = 404


class HistoryCorrupt(FabricError):
    """Stored events do not have the shape the engine writes: the database was damaged or edited."""

    code = "history_corrupt"
    status = 500
