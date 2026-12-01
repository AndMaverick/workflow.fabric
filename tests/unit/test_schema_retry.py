import pytest

from workflow_fabric.core import schema
from workflow_fabric.core.retry import RetryPolicy
from workflow_fabric.errors import ValidationFailed

S = {"type": "object", "required": ["id", "qty"], "additionalProperties": False, "properties": {
    "id": {"type": "string", "minLength": 2, "maxLength": 5},
    "qty": {"type": "integer", "minimum": 1, "maximum": 9},
    "tags": {"type": "array", "items": {"type": "string"}, "minItems": 1, "maxItems": 2},
    "kind": {"enum": ["a", "b"]},
    "note": {"type": ["string", "null"]},
}}


def test_valid_document():
    assert schema.validate(S, {"id": "ab", "qty": 3, "tags": ["x"], "kind": "a", "note": None}) == []


@pytest.mark.parametrize("doc,fragment", [
    ({"qty": 3}, "id: required"),
    ({"id": "a", "qty": 3}, "shorter"),
    ({"id": "abcdef", "qty": 3}, "longer"),
    ({"id": "ab", "qty": 0}, "below minimum"),
    ({"id": "ab", "qty": 10}, "above maximum"),
    ({"id": "ab", "qty": 1.5}, "expected integer"),
    ({"id": "ab", "qty": True}, "expected integer"),
    ({"id": "ab", "qty": 1, "tags": []}, "fewer"),
    ({"id": "ab", "qty": 1, "tags": ["a", "b", "c"]}, "more than"),
    ({"id": "ab", "qty": 1, "tags": [1]}, "expected string"),
    ({"id": "ab", "qty": 1, "kind": "z"}, "not one of"),
    ({"id": "ab", "qty": 1, "extra": 1}, "unexpected property"),
    ([], "expected object"),
])
def test_violations(doc, fragment):
    assert any(fragment in p for p in schema.validate(S, doc))


@pytest.mark.parametrize("bad", [
    {"type": "nope"}, {"type": []}, {"properties": []}, {"required": "x"}, {"enum": []}, {"minimum": "a"},
    {"minLength": -1}, {"weird": 1}, {"additionalProperties": 3}, [], {"items": {"type": "x"}},
])
def test_invalid_schemas(bad):
    assert schema.check_schema(bad)


def test_schema_depth_limit():
    s: dict = {"type": "any"}
    for _ in range(40):
        s = {"items": s}
    assert schema.check_schema(s)


def test_retry_backoff_is_exponential_and_capped():
    p = RetryPolicy(max_attempts=10, initial_interval=1, backoff=2, max_interval=10)
    assert [p.delay(i) for i in range(1, 7)] == [1, 2, 4, 8, 10, 10]


def test_retry_jitter_is_deterministic_and_bounded():
    p = RetryPolicy(initial_interval=10, backoff=1, jitter=0.5)
    ds = {p.delay(1, seed=f"s{i}") for i in range(50)}
    assert all(5 <= d <= 10 for d in ds) and len(ds) > 10
    assert p.delay(1, "x") == p.delay(1, "x")


def test_retry_from_dict_roundtrip_and_validation():
    p = RetryPolicy.from_dict({"max_attempts": 5, "non_retryable": ["Fatal"]})
    assert RetryPolicy.from_dict(p.to_dict()) == p
    assert not p.retryable("Fatal") and p.retryable("Other")
    for bad in ({"max_attempts": 0}, {"backoff": 0.5}, {"jitter": 2}, {"zzz": 1}, {"initial_interval": "x"},
                {"non_retryable": "x"}, [], {"max_attempts": True}):
        with pytest.raises(ValidationFailed):
            RetryPolicy.from_dict(bad)
