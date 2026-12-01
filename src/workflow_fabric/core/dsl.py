"""Python builder for declarative workflow definitions.

    wf = (Workflow("order", 1)
          .activity("reserve", "inventory.reserve", input={"sku": expr("input.sku")}, compensate="inventory.release")
          .activity("charge", "payments.charge", after=["reserve"])
          .build())

`build()` validates exactly like loading JSON, so the DSL cannot produce a
definition the engine would reject.
"""

from __future__ import annotations

from typing import Any

from .definition import Definition


def expr(source: str) -> dict[str, str]:
    return {"$expr": source}


class Workflow:
    def __init__(self, name: str, version: int = 1, **top: Any):
        self._d: dict[str, Any] = {"name": name, "version": version, "steps": [], **top}

    def _add(self, step_id: str, type_: str, **kw: Any) -> "Workflow":
        step = {"id": step_id, "type": type_}
        step.update({k: v for k, v in kw.items() if v is not None})
        self._d["steps"].append(step)
        return self

    def activity(self, step_id: str, activity: str, **kw: Any) -> "Workflow":
        return self._add(step_id, "activity", activity=activity, **kw)

    def child(self, step_id: str, workflow: str, **kw: Any) -> "Workflow":
        return self._add(step_id, "child", workflow=workflow, **kw)

    def timer(self, step_id: str, duration: Any, **kw: Any) -> "Workflow":
        return self._add(step_id, "timer", duration=duration, **kw)

    def signal(self, step_id: str, signal: str, **kw: Any) -> "Workflow":
        return self._add(step_id, "signal", signal=signal, **kw)

    def approval(self, step_id: str, approvers: list[str] | None = None, **kw: Any) -> "Workflow":
        return self._add(step_id, "approval", approvers=approvers or [], **kw)

    def fanout(self, step_id: str, items: Any, body: dict[str, Any], **kw: Any) -> "Workflow":
        return self._add(step_id, "fanout", items=items, body=body, **kw)

    def compute(self, step_id: str, value: Any, **kw: Any) -> "Workflow":
        return self._add(step_id, "compute", value=value, **kw)

    def to_dict(self) -> dict[str, Any]:
        return self._d

    def build(self) -> Definition:
        return Definition.from_dict(self._d)
