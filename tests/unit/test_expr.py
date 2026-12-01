import pytest

from workflow_fabric.core.expr import compile_expr, compile_template
from workflow_fabric.errors import ExpressionError

SCOPE = {"input": {"n": 4, "name": "Ada", "xs": [3, 1, 2], "m": {"a": 1}}, "steps": {"a": {"output": {"v": 10}}}}


@pytest.mark.parametrize("src,expected", [
    ("1 + 2 * 3", 7),
    ("input.n * 2 == 8", True),
    ("input.n > 3 and input.name == 'Ada'", True),
    ("input.n > 9 or input.name", "Ada"),
    ("not input.n", False),
    ("-input.n", -4),
    ("input.xs[0] + input.xs[-1]", 5),
    ("input.xs[1:]", [1, 2]),
    ("sorted(input.xs)", [1, 2, 3]),
    ("sum(input.xs)", 6),
    ("max(input.xs) - min(input.xs)", 2),
    ("len(input.xs) if input.n else 0", 3),
    ("[x * 2 for x in input.xs if x > 1]", [6, 4]),
    ("steps.a.output.v / 4", 2.5),
    ("steps['a'].output.v // 4", 2),
    ("10 % 4", 2),
    ("2 in input.xs", True),
    ("'d' in input.name", True),
    ("'x' not in input.m", True),
    ("get(input.m, 'zz', 7)", 7),
    ("keys(input.m)", ["a"]),
    ("upper(input.name)", "ADA"),
    ("join('-', ['a', 'b'])", "a-b"),
    ("flatten([[1], [2, 3]])", [1, 2, 3]),
    ("round(2.567, 1)", 2.6),
    ("int('42') + 1", 43),
    ("{'k': input.n}", {"k": 4}),
    ("null is None", True),
    ("true and not false", True),
    ("1 < input.n < 5", True),
    ("'ab' * 3", "ababab"),
    ("[1] + [2]", [1, 2]),
    ("startswith(input.name, 'A')", True),
    ("any([False, True]) and all([True])", True),
    ("len(range(5))", 5),
    ("str(true) + str(null)", "truenull"),
])
def test_evaluates(src, expected):
    assert compile_expr(src, {"input", "steps"}).evaluate(SCOPE) == expected


@pytest.mark.parametrize("src", [
    "__import__('os').system('x')", "().__class__", "input.__dict__", "2 ** 3", "lambda: 1", "input.xs.append(1)",
    "[x for x in input.xs for y in input.xs]", "(yield)", "f'{1}'", "a := 1", "open('x')", "eval('1')",
    "{**input}", "input.xs[::]  if", "x.y", "len(a=1)", "1 if", "b'x'", "...", "_private", "input._x",
    "[i for _i in []]", "steps[input.n]", "1 @ 2", "~1", "1 << 2", "{1: 2}", "'a' 'b' 'c' if", "await x",
])
def test_rejects_unsafe_or_invalid(src):
    with pytest.raises(ExpressionError):
        compile_expr(src, {"input", "steps"})


@pytest.mark.parametrize("src", [
    "1 / 0", "input.missing", "input.xs[9]", "input.n + 'a'", "len(5)", "input.name < 3", "sum(['a'])",
    "[1] * 10000000", "int('x')", "input.n[0]", "'a' in 5", "range(10**7)" if False else "range(99999999)",
    "sorted([1, 'a'])", "steps.zz", "'a' + 1", "True + 1", "keys([1])", "round('a')",
])
def test_runtime_errors_are_expression_errors(src):
    e = compile_expr(src, {"input", "steps"})
    with pytest.raises(ExpressionError):
        e.evaluate(SCOPE)


def test_unknown_names_rejected_at_compile_time():
    with pytest.raises(ExpressionError, match="unknown name"):
        compile_expr("foo + 1", {"input"})


def test_step_refs_extracted():
    e = compile_expr("steps.a.output + steps['b'].output + len(input.x)", {"input", "steps"})
    assert e.step_refs == {"a", "b"}


def test_evaluation_budget_stops_runaway():
    e = compile_expr("len([x for x in range(100000) if len([y for y in range(100)])])", {"input"})
    with pytest.raises(ExpressionError, match="budget|oversized|out of bounds"):
        e.evaluate({})


def test_length_limit():
    with pytest.raises(ExpressionError):
        compile_expr("1+" * 2000 + "1")


def test_template_render_and_literal_escape():
    t = compile_template({"a": {"$expr": "input.n * 2"}, "b": [1, {"$expr": "input.name"}],
                          "c": {"$literal": {"$expr": "raw"}}, "d": "plain"}, {"input"})
    assert t.render(SCOPE) == {"a": 8, "b": [1, "Ada"], "c": {"$expr": "raw"}, "d": "plain"}


def test_template_rejects_mixed_expr_keys():
    with pytest.raises(ExpressionError):
        compile_template({"$expr": "1", "x": 2})
    with pytest.raises(ExpressionError):
        compile_template({"$literal": 1, "x": 2})


def test_template_collects_step_refs():
    t = compile_template({"a": {"$expr": "steps.x.output"}, "b": [{"$expr": "steps.y.output"}]}, {"steps"})
    assert t.step_refs == {"x", "y"}
