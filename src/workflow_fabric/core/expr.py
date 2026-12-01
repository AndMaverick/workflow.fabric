"""A safe, deterministic expression language for conditions and data mapping.

Expressions are a restricted subset of Python expression syntax, parsed with
`ast` and interpreted by a whitelist walker. There is no attribute call, no
imports, no names beginning with an underscore, no exponentiation, and an
evaluation step budget bounds the cost of any expression.

Structured values (step inputs, outputs) are JSON where an object of the form
{"$expr": "<source>"} is replaced by the expression's value and
{"$literal": <json>} is passed through unevaluated.
"""

from __future__ import annotations

import ast
import operator
from dataclasses import dataclass, field
from typing import Any, Callable

from ..errors import ExpressionError

MAX_SOURCE_LEN = 2000
MAX_NODES = 300
STEP_BUDGET = 100_000
MAX_SEQ = 1_000_000

_BIN = {
    ast.Add: operator.add, ast.Sub: operator.sub, ast.Mult: operator.mul,
    ast.Div: operator.truediv, ast.FloorDiv: operator.floordiv, ast.Mod: operator.mod,
}
_CMP = {
    ast.Eq: operator.eq, ast.NotEq: operator.ne, ast.Lt: operator.lt, ast.LtE: operator.le,
    ast.Gt: operator.gt, ast.GtE: operator.ge,
}


def _num(x: Any, fn: str) -> Any:
    if isinstance(x, bool) or not isinstance(x, (int, float)):
        raise ExpressionError(f"{fn}() needs a number, got {type(x).__name__}")
    return x


def _seq(x: Any, fn: str) -> list[Any]:
    if isinstance(x, (list, tuple)):
        return list(x)
    raise ExpressionError(f"{fn}() needs a list, got {type(x).__name__}")


def _str(x: Any, fn: str) -> str:
    if not isinstance(x, str):
        raise ExpressionError(f"{fn}() needs a string, got {type(x).__name__}")
    return x


def _len(x: Any) -> int:
    if isinstance(x, (str, list, dict)):
        return len(x)
    raise ExpressionError("len() needs a string, list or object")


def _obj(x: Any, fn: str) -> dict[str, Any]:
    if isinstance(x, dict):
        return x
    raise ExpressionError(f"{fn}() needs an object")


def _int(x: Any) -> int:
    if isinstance(x, str):
        t = x.strip()
        if t.lstrip("-").isdigit() and len(t) < 40:
            return int(t)
        raise ExpressionError("int(): not an integer string")
    return int(_num(x, "int"))


def _get(obj: Any, key: Any, default: Any = None) -> Any:
    if isinstance(obj, dict):
        return obj.get(key, default)
    if isinstance(obj, list) and isinstance(key, int) and not isinstance(key, bool):
        return obj[key] if -len(obj) <= key < len(obj) else default
    return default


def _range(n: Any) -> list[int]:
    n = _num(n, "range")
    if int(n) > MAX_SEQ or int(n) < 0:
        raise ExpressionError("range() out of bounds")
    return list(range(int(n)))


def _flatten(x: Any) -> list[Any]:
    out: list[Any] = []
    for item in _seq(x, "flatten"):
        out.extend(item if isinstance(item, list) else [item])
    return out


def _sorted(x: Any) -> list[Any]:
    try:
        return sorted(_seq(x, "sorted"))
    except TypeError as e:
        raise ExpressionError(f"sorted(): {e}") from None


FUNCTIONS: dict[str, Callable[..., Any]] = {
    "len": lambda x: _len(x),
    "min": lambda x: min(_seq(x, "min")) if _seq(x, "min") else None,
    "max": lambda x: max(_seq(x, "max")) if _seq(x, "max") else None,
    "sum": lambda x: sum(_num(i, "sum") for i in _seq(x, "sum")),
    "abs": lambda x: abs(_num(x, "abs")),
    "round": lambda x, n=0: round(_num(x, "round"), int(_num(n, "round"))),
    "int": lambda x: _int(x),
    "float": lambda x: float(_num(x, "float")) if not isinstance(x, str) else _float_str(x),
    "str": lambda x: x if isinstance(x, str) else ("true" if x is True else "false" if x is False else "null" if x is None else str(x)),
    "bool": lambda x: bool(x),
    "sorted": _sorted,
    "any": lambda x: any(_seq(x, "any")),
    "all": lambda x: all(_seq(x, "all")),
    "keys": lambda x: sorted(_obj(x, "keys")),
    "values": lambda x: [x[k] for k in sorted(_obj(x, "values"))],
    "get": _get,
    "lower": lambda s: _str(s, "lower").lower(),
    "upper": lambda s: _str(s, "upper").upper(),
    "startswith": lambda s, p: _str(s, "startswith").startswith(_str(p, "startswith")),
    "endswith": lambda s, p: _str(s, "endswith").endswith(_str(p, "endswith")),
    "join": lambda sep, xs: _str(sep, "join").join(_str(i, "join") for i in _seq(xs, "join")),
    "range": _range,
    "flatten": _flatten,
    "concat": lambda a, b: _seq(a, "concat") + _seq(b, "concat"),
}


def _float_str(s: str) -> float:
    try:
        v = float(s)
    except ValueError:
        raise ExpressionError("float(): not a number string") from None
    if v != v or v in (float("inf"), float("-inf")):
        raise ExpressionError("float(): non-finite")
    return v


@dataclass
class Expr:
    source: str
    tree: ast.expression
    free_names: frozenset[str]
    step_refs: frozenset[str] = field(default_factory=frozenset)

    def evaluate(self, scope: dict[str, Any]) -> Any:
        return _Evaluator(scope).run(self.tree.body)


def compile_expr(source: str, allowed_names: set[str] | frozenset[str] | None = None) -> Expr:
    if not isinstance(source, str):
        raise ExpressionError("expression must be a string")
    if len(source) > MAX_SOURCE_LEN:
        raise ExpressionError(f"expression longer than {MAX_SOURCE_LEN} characters")
    try:
        tree = ast.parse(source.strip(), mode="eval")
    except (SyntaxError, ValueError, RecursionError) as e:
        raise ExpressionError(f"syntax error in {source!r}: {e}") from None
    v = _Validator()
    v.visit(tree.body, frozenset())
    if v.count > MAX_NODES:
        raise ExpressionError(f"expression has more than {MAX_NODES} nodes")
    if allowed_names is not None:
        bad = v.free - set(allowed_names)
        if bad:
            raise ExpressionError(f"unknown name(s) {sorted(bad)} in {source!r}")
    return Expr(source, tree, frozenset(v.free), frozenset(v.step_refs))


class _Validator:
    def __init__(self) -> None:
        self.count = 0
        self.free: set[str] = set()
        self.step_refs: set[str] = set()

    def visit(self, n: ast.AST, bound: frozenset[str]) -> None:
        self.count += 1
        if self.count > MAX_NODES * 4:
            raise ExpressionError("expression too large")
        t = type(n)
        if t is ast.Constant:
            if not isinstance(n.value, (str, int, float, bool, type(None))):  # type: ignore[attr-defined]
                raise ExpressionError("unsupported literal")
            return
        if t is ast.Name:
            name = n.id  # type: ignore[attr-defined]
            if name.startswith("_"):
                raise ExpressionError("names may not start with an underscore")
            if name not in bound and name not in FUNCTIONS and name not in ("true", "false", "null"):
                self.free.add(name)
            return
        if t is ast.Attribute:
            if n.attr.startswith("_"):  # type: ignore[attr-defined]
                raise ExpressionError("attributes may not start with an underscore")
            base = n.value  # type: ignore[attr-defined]
            if isinstance(base, ast.Name) and base.id == "steps":
                self.step_refs.add(n.attr)  # type: ignore[attr-defined]
            self.visit(base, bound)
            return
        if t is ast.Subscript:
            base = n.value  # type: ignore[attr-defined]
            sl = n.slice  # type: ignore[attr-defined]
            if isinstance(base, ast.Name) and base.id == "steps":
                if isinstance(sl, ast.Constant) and isinstance(sl.value, str):
                    self.step_refs.add(sl.value)
                else:
                    raise ExpressionError("steps[...] needs a constant step id")
            self.visit(base, bound)
            self.visit(sl, bound)
            return
        if t is ast.Slice:
            for part in (n.lower, n.upper, n.step):  # type: ignore[attr-defined]
                if part is not None:
                    self.visit(part, bound)
            return
        if t is ast.BoolOp:
            for v in n.values:  # type: ignore[attr-defined]
                self.visit(v, bound)
            return
        if t is ast.BinOp:
            if type(n.op) not in _BIN:  # type: ignore[attr-defined]
                raise ExpressionError(f"operator {type(n.op).__name__} is not allowed")  # type: ignore[attr-defined]
            self.visit(n.left, bound)  # type: ignore[attr-defined]
            self.visit(n.right, bound)  # type: ignore[attr-defined]
            return
        if t is ast.UnaryOp:
            if type(n.op) not in (ast.Not, ast.USub, ast.UAdd):  # type: ignore[attr-defined]
                raise ExpressionError("unary operator not allowed")
            self.visit(n.operand, bound)  # type: ignore[attr-defined]
            return
        if t is ast.Compare:
            for op in n.ops:  # type: ignore[attr-defined]
                if type(op) not in _CMP and type(op) not in (ast.In, ast.NotIn, ast.Is, ast.IsNot):
                    raise ExpressionError("comparison operator not allowed")
            self.visit(n.left, bound)  # type: ignore[attr-defined]
            for c in n.comparators:  # type: ignore[attr-defined]
                self.visit(c, bound)
            return
        if t is ast.IfExp:
            for part in (n.test, n.body, n.orelse):  # type: ignore[attr-defined]
                self.visit(part, bound)
            return
        if t in (ast.List, ast.Tuple):
            for e in n.elts:  # type: ignore[attr-defined]
                self.visit(e, bound)
            return
        if t is ast.Dict:
            for k, v in zip(n.keys, n.values):  # type: ignore[attr-defined]
                if k is None or not (isinstance(k, ast.Constant) and isinstance(k.value, str)):
                    raise ExpressionError("object literals need constant string keys")
                self.visit(v, bound)
            return
        if t is ast.Call:
            f = n.func  # type: ignore[attr-defined]
            if not (isinstance(f, ast.Name) and f.id in FUNCTIONS) or n.keywords:  # type: ignore[attr-defined]
                raise ExpressionError("only whitelisted functions may be called, positionally")
            for a in n.args:  # type: ignore[attr-defined]
                self.visit(a, bound)
            return
        if t is ast.ListComp:
            gens = n.generators  # type: ignore[attr-defined]
            if len(gens) != 1 or gens[0].is_async or not isinstance(gens[0].target, ast.Name):
                raise ExpressionError("comprehensions support exactly one simple 'for'")
            var = gens[0].target.id
            if var.startswith("_"):
                raise ExpressionError("names may not start with an underscore")
            self.visit(gens[0].iter, bound)
            inner = bound | {var}
            for cond in gens[0].ifs:
                self.visit(cond, inner)
            self.visit(n.elt, inner)  # type: ignore[attr-defined]
            return
        raise ExpressionError(f"syntax not allowed in expressions: {t.__name__}")


class _Evaluator:
    def __init__(self, scope: dict[str, Any]):
        self.scopes: list[dict[str, Any]] = [scope]
        self.steps = 0

    def tick(self) -> None:
        self.steps += 1
        if self.steps > STEP_BUDGET:
            raise ExpressionError("expression exceeded its evaluation budget")

    def run(self, n: ast.AST) -> Any:
        self.tick()
        m = getattr(self, "_" + type(n).__name__)
        return m(n)

    def _Constant(self, n: Any) -> Any:
        return n.value

    def _Name(self, n: Any) -> Any:
        name = n.id
        for s in reversed(self.scopes):
            if name in s:
                return s[name]
        if name == "true":
            return True
        if name == "false":
            return False
        if name == "null":
            return None
        raise ExpressionError(f"name {name!r} is not defined")

    def _Attribute(self, n: Any) -> Any:
        base = self.run(n.value)
        if isinstance(base, dict):
            if n.attr in base:
                return base[n.attr]
            raise ExpressionError(f"no field {n.attr!r}")
        raise ExpressionError(f"cannot read field {n.attr!r} of {type(base).__name__}")

    def _Subscript(self, n: Any) -> Any:
        base = self.run(n.value)
        if isinstance(n.slice, ast.Slice):
            sl = n.slice
            parts = [self.run(p) if p is not None else None for p in (sl.lower, sl.upper, sl.step)]
            if not all(p is None or (isinstance(p, int) and not isinstance(p, bool)) for p in parts):
                raise ExpressionError("slice bounds must be integers")
            if not isinstance(base, (list, str)):
                raise ExpressionError("only lists and strings can be sliced")
            try:
                return base[slice(*parts)]
            except ValueError as e:
                raise ExpressionError(f"bad slice: {e}") from None
        key = self.run(n.slice)
        if isinstance(base, dict):
            if isinstance(key, str) and key in base:
                return base[key]
            raise ExpressionError(f"no key {key!r}")
        if isinstance(base, (list, str)):
            if isinstance(key, int) and not isinstance(key, bool) and -len(base) <= key < len(base):
                return base[key]
            raise ExpressionError(f"index {key!r} out of range")
        raise ExpressionError(f"cannot index {type(base).__name__}")

    def _BoolOp(self, n: Any) -> Any:
        if isinstance(n.op, ast.And):
            v: Any = True
            for x in n.values:
                v = self.run(x)
                if not v:
                    return v
            return v
        v = False
        for x in n.values:
            v = self.run(x)
            if v:
                return v
        return v

    def _BinOp(self, n: Any) -> Any:
        a, b = self.run(n.left), self.run(n.right)
        op = type(n.op)
        if op is ast.Add and isinstance(a, (str, list)) and type(a) is type(b):
            return a + b
        if op is ast.Mult and isinstance(a, (str, list)) != isinstance(b, (str, list)):
            seq, k = (a, b) if isinstance(a, (str, list)) else (b, a)
            if isinstance(k, bool) or not isinstance(k, int) or k < 0 or len(seq) * k > MAX_SEQ:
                raise ExpressionError("invalid or oversized repetition")
            return seq * k
        for x in (a, b):
            if isinstance(x, bool) or not isinstance(x, (int, float)):
                raise ExpressionError(f"arithmetic needs numbers, got {type(x).__name__}")
        try:
            r = _BIN[op](a, b)
        except ZeroDivisionError:
            raise ExpressionError("division by zero") from None
        if isinstance(r, float) and (r != r or r in (float("inf"), float("-inf"))):
            raise ExpressionError("arithmetic produced a non-finite number")
        return r

    def _UnaryOp(self, n: Any) -> Any:
        v = self.run(n.operand)
        if isinstance(n.op, ast.Not):
            return not v
        if isinstance(v, bool) or not isinstance(v, (int, float)):
            raise ExpressionError("unary +/- needs a number")
        return -v if isinstance(n.op, ast.USub) else v

    def _Compare(self, n: Any) -> Any:
        left = self.run(n.left)
        for op, c in zip(n.ops, n.comparators):
            right = self.run(c)
            t = type(op)
            if t in _CMP:
                if t in (ast.Eq, ast.NotEq):
                    ok = _CMP[t](left, right)
                else:
                    num = lambda x: isinstance(x, (int, float)) and not isinstance(x, bool)
                    if not ((num(left) and num(right)) or (isinstance(left, str) and isinstance(right, str))):
                        raise ExpressionError("ordering needs two numbers or two strings")
                    ok = _CMP[t](left, right)
            elif t in (ast.In, ast.NotIn):
                if not isinstance(right, (list, str, dict)):
                    raise ExpressionError("'in' needs a list, string or object on the right")
                if isinstance(right, str) and not isinstance(left, str):
                    raise ExpressionError("substring test needs a string")
                ok = (left in right) == (t is ast.In)
            else:
                ok = (left is right) == (t is ast.Is)
            if not ok:
                return False
            left = right
        return True

    def _IfExp(self, n: Any) -> Any:
        return self.run(n.body) if self.run(n.test) else self.run(n.orelse)

    def _List(self, n: Any) -> Any:
        return [self.run(e) for e in n.elts]

    _Tuple = _List

    def _Dict(self, n: Any) -> Any:
        return {k.value: self.run(v) for k, v in zip(n.keys, n.values)}

    def _Call(self, n: Any) -> Any:
        fn = FUNCTIONS[n.func.id]
        args = [self.run(a) for a in n.args]
        try:
            return fn(*args)
        except ExpressionError:
            raise
        except (TypeError, ValueError, OverflowError) as e:
            raise ExpressionError(f"{n.func.id}(): {e}") from None

    def _ListComp(self, n: Any) -> Any:
        g = n.generators[0]
        it = self.run(g.iter)
        if not isinstance(it, list):
            raise ExpressionError("comprehension needs a list")
        out = []
        var = g.target.id
        for item in it:
            self.scopes.append({var: item})
            try:
                if all(self.run(c) for c in g.ifs):
                    out.append(self.run(n.elt))
            finally:
                self.scopes.pop()
            if len(out) > MAX_SEQ:
                raise ExpressionError("comprehension too large")
        return out


# ---- structured templates -------------------------------------------------

@dataclass
class Template:
    """A JSON value possibly containing {"$expr": ...} nodes, compiled once."""

    raw: Any
    exprs: list[Expr]

    @property
    def step_refs(self) -> set[str]:
        out: set[str] = set()
        for e in self.exprs:
            out |= e.step_refs
        return out

    def render(self, scope: dict[str, Any]) -> Any:
        return _render(self.raw, scope)


def _walk_compile(v: Any, names: Any, out: list[Expr], depth: int = 0) -> Any:
    if depth > 32:
        raise ExpressionError("template nested too deeply")
    if isinstance(v, dict):
        if "$expr" in v:
            if set(v) != {"$expr"}:
                raise ExpressionError("an object with $expr may have no other keys")
            e = compile_expr(v["$expr"], names)
            out.append(e)
            return _Node(e)
        if "$literal" in v:
            if set(v) != {"$literal"}:
                raise ExpressionError("an object with $literal may have no other keys")
            return _Lit(v["$literal"])
        return {k: _walk_compile(x, names, out, depth + 1) for k, x in v.items()}
    if isinstance(v, list):
        return [_walk_compile(x, names, out, depth + 1) for x in v]
    return v


class _Node:
    __slots__ = ("expr",)

    def __init__(self, expr: Expr):
        self.expr = expr


class _Lit:
    __slots__ = ("value",)

    def __init__(self, value: Any):
        self.value = value


def _render(v: Any, scope: dict[str, Any]) -> Any:
    if isinstance(v, _Node):
        return v.expr.evaluate(scope)
    if isinstance(v, _Lit):
        return v.value
    if isinstance(v, dict):
        return {k: _render(x, scope) for k, x in v.items()}
    if isinstance(v, list):
        return [_render(x, scope) for x in v]
    return v


def compile_template(value: Any, allowed_names: set[str] | frozenset[str] | None = None) -> Template:
    exprs: list[Expr] = []
    compiled = _walk_compile(value, allowed_names, exprs)
    return Template(compiled, exprs)
