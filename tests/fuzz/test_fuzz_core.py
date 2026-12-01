"""Property-based fuzzing of every parser and validator that touches untrusted input."""
import copy
import time

import pytest
from hypothesis import HealthCheck, given, settings, strategies as st

from workflow_fabric.core import events as ev
from workflow_fabric.core import signing
from workflow_fabric.core.cron import parse_cron
from workflow_fabric.core.dag import make_workflow
from workflow_fabric.core.definition import Definition
from workflow_fabric.core.expr import compile_expr, compile_template
from workflow_fabric.core.runner import replay
from workflow_fabric.core.schema import check_schema, validate
from workflow_fabric.errors import DefinitionError, ExpressionError, FabricError, NondeterminismError, ValidationFailed
from workflow_fabric.server.http import parse_json
from workflow_fabric.testing import Simulator
from workflow_fabric.util import canonical_json, check_json
from workflow_fabric.workflows import load_definitions

json_scalars = st.none() | st.booleans() | st.integers(-10**20, 10**20) | st.floats(allow_nan=False, allow_infinity=False) | st.text(max_size=30)
json_values = st.recursive(json_scalars, lambda c: st.lists(c, max_size=5) | st.dictionaries(st.text(max_size=12), c, max_size=5), max_leaves=30)

FAST = settings(max_examples=300, deadline=None, suppress_health_check=[HealthCheck.too_slow, HealthCheck.data_too_large])


# ---- expressions -------------------------------------------------------------------------------------------------

TOKENS = ["input", "steps", "item", "result", "event", "payload", ".", "x", "output", "status", "0", "1", "-1", "2.5", "'s'", '"t"', "None", "True",
          "False", "+", "-", "*", "/", "//", "%", "**", "==", "!=", "<", ">=", "and", "or", "not", "in", "is", "if", "else", "(", ")", "[", "]", "{", "}",
          ",", ":", "len", "sum", "range", "sorted", "min", "max", "int", "str", "abs", "round", "get", "keys", "for", "lambda", "__class__", "_x",
          "import", "exec", "eval", "open", "[i for i in input.items]", "range(10**9)", "'a'*10**9", "[0]*10**9", "input.a.b.c", "steps.s.output"]
expr_sources = st.lists(st.sampled_from(TOKENS), min_size=0, max_size=14).map(" ".join) | st.text(max_size=80)


@FAST
@given(expr_sources, json_values)
def test_expressions_compile_and_run_or_raise_only_expression_errors(src, value):
    t0 = time.monotonic()
    try:
        e = compile_expr(src)
        e.evaluate({n: value for n in e.free_names} | {"input": value})
    except ExpressionError:
        pass
    assert time.monotonic() - t0 < 5, f"expression took too long: {src!r}"


@FAST
@given(json_values)
def test_templates_with_arbitrary_structure_never_misbehave(v):
    try:
        t = compile_template(v, {"input", "payload", "event", "headers", "item", "result"})
        t.render({"input": 1, "payload": 2, "event": 3, "headers": 4, "item": 5, "result": 6})
    except ExpressionError:
        pass


@pytest.mark.parametrize("evil", [
    "().__class__.__bases__[0].__subclasses__()", "__import__('os').system('true')", "(lambda: 1)()", "[x for x in ().__class__.__mro__]",
    "input.__class__", "input.__dict__", "getattr(input, 'x')", "eval('1')", "exec('1')", "open('/etc/passwd')", "'a' * 10**9",
    "2 ** 10000", "[0] * 10**9", "range(10**12)", "sum(range(10**9))", "input._private", "f'{input}'", "(yield)", "await x", "x := 1",
    "{**input}", "[*input]", "input[1:2:3]", "'%s' % input", "'{0.__class__}'.format(input)",
])
def test_known_escape_and_exhaustion_attempts_are_rejected_quickly(evil):
    t0 = time.monotonic()
    try:
        compile_expr(evil, {"input"}).evaluate({"input": {"a": 1}})
    except ExpressionError:
        pass
    else:
        pytest.fail(f"{evil!r} was accepted and evaluated")
    assert time.monotonic() - t0 < 2


# ---- definitions ------------------------------------------------------------------------------------------------------

@FAST
@given(json_values)
def test_arbitrary_json_is_never_a_crash_when_parsed_as_a_definition(v):
    try:
        Definition.from_dict(v)
    except DefinitionError:
        pass


def mutate(doc, data):
    """Apply a few random structural edits to a deep copy of a valid definition."""
    doc = copy.deepcopy(doc)
    for _ in range(data.draw(st.integers(1, 4))):
        paths = []

        def walk(node, path):
            paths.append(path)
            if isinstance(node, dict):
                for k, x in node.items():
                    walk(x, path + [k])
            elif isinstance(node, list):
                for i, x in enumerate(node):
                    walk(x, path + [i])

        walk(doc, [])
        path = data.draw(st.sampled_from(paths))
        if not path:
            continue
        parent = doc
        for p in path[:-1]:
            parent = parent[p]
        action = data.draw(st.sampled_from(["replace", "delete", "dup"]))
        key = path[-1]
        if action == "replace":
            parent[key] = data.draw(json_values)
        elif action == "delete":
            del parent[key]
        elif isinstance(parent, list):
            parent.insert(key, copy.deepcopy(parent[key]))
    return doc


@settings(max_examples=400, deadline=None, suppress_health_check=[HealthCheck.too_slow, HealthCheck.data_too_large])
@given(st.data())
def test_mutated_real_definitions_validate_or_raise_definition_error(data):
    base = data.draw(st.sampled_from(load_definitions()))
    doc = mutate(base, data)
    try:
        d = Definition.from_dict(doc)
    except DefinitionError:
        return
    # whatever survives validation must be safe to compile into runnable workflow code and to serialise
    make_workflow(d)
    assert Definition.from_dict(d.to_dict()).canonical() == d.canonical()
    d.levels()


# ---- other parsers --------------------------------------------------------------------------------------------------------

@FAST
@given(st.text(max_size=60) | st.lists(st.sampled_from(["*", "*/5", "1-3", "1,2", "mon", "jan", "@daily", "60", "0", "7", "/", "-", ","]), max_size=6).map(" ".join))
def test_cron_parser_accepts_or_raises_validation_failed_and_next_is_consistent(text):
    try:
        c = parse_cron(text)
        nxt = c.next_after(1_700_000_000.0)
    except ValidationFailed:
        return
    assert nxt > 1_700_000_000.0 and c.matches(nxt)


@FAST
@given(json_values, json_values)
def test_schema_checker_and_validator_never_raise(schema, value):
    problems = check_schema(schema)
    assert isinstance(problems, list)
    if not problems and isinstance(schema, dict):
        out = validate(schema, value)
        assert all(isinstance(p, str) for p in out)


@FAST
@given(st.one_of(st.none(), st.text(max_size=300)), st.binary(max_size=200), st.lists(st.text(max_size=40), max_size=3))
def test_webhook_signature_verification_never_raises_and_rejects_noise(header, body, secrets):
    assert signing.verify(secrets, header, body, 1_700_000_000.0) in (True, False)
    if header is not None and not header.startswith("t="):
        assert signing.verify(secrets, header, body, 1_700_000_000.0) is False


@FAST
@given(st.text(max_size=40), st.integers(0, 2 * 10**9), st.binary(max_size=100))
def test_a_signature_made_with_a_secret_verifies_and_any_other_secret_fails(secret, ts, body):
    sig = signing.sign(secret or "s", ts, body)
    assert signing.verify([secret or "s"], sig, body, float(ts))
    assert not signing.verify([(secret or "s") + "x"], sig, body, float(ts))
    assert not signing.verify([secret or "s"], sig, body + b"x", float(ts))


@FAST
@given(st.binary(max_size=300))
def test_strict_json_parser_only_raises_validation_failed(b):
    try:
        parse_json(b)
    except ValidationFailed:
        pass


@FAST
@given(st.recursive(st.none() | st.booleans() | st.integers() | st.floats() | st.text() | st.binary() | st.just(object()) | st.just((1, 2)),
                    lambda c: st.lists(c, max_size=4) | st.dictionaries(st.text() | st.integers(), c, max_size=4), max_leaves=20))
def test_payload_checker_accepts_plain_json_only(v):
    try:
        check_json(v)
    except FabricError:
        return
    canonical_json(v)  # anything accepted must serialise canonically


def test_deeply_nested_payloads_are_refused_not_recursed_into():
    deep = x = []
    for _ in range(5000):
        nxt = []
        x.append(nxt)
        x = nxt
    with pytest.raises(ValidationFailed):
        check_json(deep)
    with pytest.raises(ValidationFailed):
        parse_json(b"[" * 100_000 + b"]" * 100_000)


# ---- corrupted histories -----------------------------------------------------------------------------------------------------

def rich_history():
    d = next(x for x in load_definitions() if x["name"] == "order-fulfilment")
    sim = Simulator(make_workflow(Definition.from_dict(d)), {
        "order_id": "o", "customer_email": "a@b.test", "address": "x", "card_token": "t",
        "items": [{"sku": "A", "qty": 1, "unit_cents": 5}, {"sku": "B", "qty": 2, "unit_cents": 7}]})
    sim.run_all(lambda name, inp: {"charge_id": "c", "amount_cents": 1, "shipment_id": "s", "reservation_id": "r", "message_id": "m"})
    assert sim.status == "completed"
    return sim.history


HISTORY = rich_history()


@settings(max_examples=500, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(st.data())
def test_replaying_a_corrupted_history_fails_cleanly_or_succeeds_never_crashes(data):
    events = [ev.Event(e.seq, e.type, e.ts, copy.deepcopy(e.data)) for e in HISTORY]
    d = next(x for x in load_definitions() if x["name"] == "order-fulfilment")
    fn = make_workflow(Definition.from_dict(d))
    for _ in range(data.draw(st.integers(1, 3))):
        op = data.draw(st.sampled_from(["drop", "swap", "dup", "truncate", "retype", "retarget", "scramble"]))
        i = data.draw(st.integers(0, len(events) - 1))
        if op == "drop" and len(events) > 1:
            del events[i]
        elif op == "swap":
            j = data.draw(st.integers(0, len(events) - 1))
            events[i], events[j] = events[j], events[i]
        elif op == "dup":
            events.insert(i, ev.Event(events[i].seq, events[i].type, events[i].ts, copy.deepcopy(events[i].data)))
        elif op == "truncate":
            events = events[: i + 1]
        elif op == "retype":
            events[i] = ev.Event(events[i].seq, data.draw(st.sampled_from(sorted(ev.COMMAND_EVENTS | ev.INPUT_EVENTS) + ["Bogus"])), events[i].ts, events[i].data)
        elif op == "retarget" and isinstance(events[i].data.get("key"), str):
            events[i].data["key"] = data.draw(st.text(max_size=8))
        elif op == "scramble":
            events[i] = ev.Event(events[i].seq, events[i].type, events[i].ts, data.draw(st.dictionaries(st.text(max_size=6), json_values, max_size=3)))
    try:
        replay(fn, "fuzz", events)
    except NondeterminismError:
        pass
    except FabricError:
        pass
