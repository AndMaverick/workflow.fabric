"""A small typed-schema language for workflow inputs (a JSON Schema subset).

Supported keywords: type, properties, required, additionalProperties, items,
enum, minimum, maximum, minLength, maxLength, minItems, maxItems.
"""

from __future__ import annotations

from typing import Any

TYPES = {"string", "integer", "number", "boolean", "object", "array", "null", "any"}
KEYWORDS = {
    "type", "properties", "required", "additionalProperties", "items", "enum",
    "minimum", "maximum", "minLength", "maxLength", "minItems", "maxItems", "description",
}
MAX_SCHEMA_DEPTH = 16


def check_schema(schema: Any, path: str = "$", depth: int = 0) -> list[str]:
    """Return a list of problems with the schema itself (empty when valid)."""
    if depth > MAX_SCHEMA_DEPTH:
        return [f"{path}: schema nested too deeply"]
    if not isinstance(schema, dict):
        return [f"{path}: schema must be an object"]
    problems: list[str] = []
    for k in schema:
        if k not in KEYWORDS:
            problems.append(f"{path}: unknown schema keyword {k!r}")
    t = schema.get("type", "any")
    ts = t if isinstance(t, list) else [t]
    if not ts or not all(isinstance(x, str) and x in TYPES for x in ts):
        problems.append(f"{path}: invalid type {t!r}")
    props = schema.get("properties")
    if props is not None:
        if not isinstance(props, dict):
            problems.append(f"{path}.properties: must be an object")
        else:
            for name, sub in props.items():
                problems += check_schema(sub, f"{path}.{name}", depth + 1)
    req = schema.get("required")
    if req is not None and not (isinstance(req, list) and all(isinstance(r, str) for r in req)):
        problems.append(f"{path}.required: must be a list of strings")
    ap = schema.get("additionalProperties")
    if ap is not None and not isinstance(ap, bool):
        problems.append(f"{path}.additionalProperties: must be a boolean")
    if "items" in schema:
        problems += check_schema(schema["items"], f"{path}[]", depth + 1)
    if "enum" in schema and not (isinstance(schema["enum"], list) and schema["enum"]):
        problems.append(f"{path}.enum: must be a non-empty list")
    for k in ("minimum", "maximum"):
        if k in schema and (isinstance(schema[k], bool) or not isinstance(schema[k], (int, float))):
            problems.append(f"{path}.{k}: must be a number")
    for k in ("minLength", "maxLength", "minItems", "maxItems"):
        if k in schema and (isinstance(schema[k], bool) or not isinstance(schema[k], int) or schema[k] < 0):
            problems.append(f"{path}.{k}: must be a non-negative integer")
    return problems


def _type_ok(t: str, v: Any) -> bool:
    if t == "any":
        return True
    if t == "null":
        return v is None
    if t == "boolean":
        return isinstance(v, bool)
    if t == "integer":
        return isinstance(v, int) and not isinstance(v, bool)
    if t == "number":
        return isinstance(v, (int, float)) and not isinstance(v, bool)
    if t == "string":
        return isinstance(v, str)
    if t == "array":
        return isinstance(v, list)
    if t == "object":
        return isinstance(v, dict)
    return False


def validate(schema: dict[str, Any], value: Any, path: str = "$") -> list[str]:
    """Return a list of violations of `schema` by `value` (empty when valid)."""
    t = schema.get("type", "any")
    ts = t if isinstance(t, list) else [t]
    if not any(_type_ok(x, value) for x in ts):
        return [f"{path}: expected {'|'.join(ts)}, got {type(value).__name__}"]
    problems: list[str] = []
    if "enum" in schema and value not in schema["enum"]:
        problems.append(f"{path}: not one of {schema['enum']!r}")
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        if "minimum" in schema and value < schema["minimum"]:
            problems.append(f"{path}: below minimum {schema['minimum']}")
        if "maximum" in schema and value > schema["maximum"]:
            problems.append(f"{path}: above maximum {schema['maximum']}")
    if isinstance(value, str):
        if "minLength" in schema and len(value) < schema["minLength"]:
            problems.append(f"{path}: shorter than {schema['minLength']}")
        if "maxLength" in schema and len(value) > schema["maxLength"]:
            problems.append(f"{path}: longer than {schema['maxLength']}")
    if isinstance(value, list):
        if "minItems" in schema and len(value) < schema["minItems"]:
            problems.append(f"{path}: fewer than {schema['minItems']} items")
        if "maxItems" in schema and len(value) > schema["maxItems"]:
            problems.append(f"{path}: more than {schema['maxItems']} items")
        if "items" in schema:
            for i, item in enumerate(value):
                problems += validate(schema["items"], item, f"{path}[{i}]")
    if isinstance(value, dict):
        props = schema.get("properties", {})
        for name in schema.get("required", []):
            if name not in value:
                problems.append(f"{path}.{name}: required")
        for name, item in value.items():
            if name in props:
                problems += validate(props[name], item, f"{path}.{name}")
            elif schema.get("additionalProperties") is False:
                problems.append(f"{path}.{name}: unexpected property")
    return problems
