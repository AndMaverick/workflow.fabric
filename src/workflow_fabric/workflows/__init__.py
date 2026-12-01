"""Bundled business workflows on clearly synthetic data."""

from __future__ import annotations

import json
from importlib import resources
from typing import Any

from ..engine.service import Engine
from .code import subscription_dunning

DEFINITION_FILES = ("data_quality.json", "order_fulfilment.json", "loan_approval.json", "data_pipeline.json")


def load_definitions() -> list[dict[str, Any]]:
    base = resources.files(__package__).joinpath("definitions")
    return [json.loads(base.joinpath(f).read_text()) for f in DEFINITION_FILES]


def install(engine: Engine, tenant: str) -> list[str]:
    """Register the bundled declarative definitions for `tenant` and the code workflows globally."""
    names = []
    for d in load_definitions():
        engine.put_definition(tenant, d)
        names.append(f"{d['name']}@{d['version']}")
    engine.registry.register_code("subscription-dunning", 1, subscription_dunning)
    names.append("subscription-dunning@1")
    return names
