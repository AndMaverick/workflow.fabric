"""Static check of the workflow-code determinism contract.

Workflow code is re-executed from the start on every decision, so it must be a
pure function of its input and the recorded history. The linter rejects the
common ways to break that: wall-clock time, randomness, environment access,
I/O, threads, hash-order-dependent iteration and global mutable state hooks.
It is a guard rail, not a proof; replay verification is the authoritative check.
"""

from __future__ import annotations

import ast
import inspect
import textwrap
from typing import Any, Callable

FORBIDDEN_MODULES = {
    "time", "random", "uuid", "os", "subprocess", "socket", "threading", "multiprocessing", "requests",
    "urllib", "http", "asyncio", "secrets", "sqlite3", "shutil", "pathlib", "tempfile", "signal", "sys",
}
FORBIDDEN_DATETIME_ATTRS = {"now", "utcnow", "today", "fromtimestamp"}
FORBIDDEN_BUILTINS = {"open", "input", "exec", "eval", "compile", "__import__", "globals", "locals", "hash", "id",
                      "breakpoint", "vars"}


def lint_source(source: str) -> list[str]:
    try:
        tree = ast.parse(textwrap.dedent(source))
    except SyntaxError as e:
        return [f"cannot parse source: {e}"]
    problems: list[str] = []

    def bad(node: ast.AST, msg: str) -> None:
        problems.append(f"line {getattr(node, 'lineno', '?')}: {msg}")

    for node in ast.walk(tree):
        if isinstance(node, (ast.Import, ast.ImportFrom)):
            mods = [a.name for a in node.names] if isinstance(node, ast.Import) else [node.module or ""]
            for m in mods:
                root = m.split(".")[0]
                if root in FORBIDDEN_MODULES:
                    bad(node, f"import of non-deterministic module {root!r}")
        elif isinstance(node, ast.Name):
            if node.id in FORBIDDEN_MODULES and isinstance(node.ctx, ast.Load):
                bad(node, f"use of non-deterministic module {node.id!r}")
        elif isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id in FORBIDDEN_BUILTINS:
            bad(node, f"call to non-deterministic builtin {node.func.id}()")
        elif isinstance(node, ast.Attribute):
            if node.attr in FORBIDDEN_DATETIME_ATTRS and isinstance(node.value, (ast.Name, ast.Attribute)):
                base = node.value.id if isinstance(node.value, ast.Name) else node.value.attr
                if base in ("datetime", "date"):
                    bad(node, f"{base}.{node.attr}() reads the wall clock; use ctx.now()")
        elif isinstance(node, (ast.For, ast.comprehension)):
            it = node.iter
            if isinstance(it, ast.Set) or (isinstance(it, ast.Call) and isinstance(it.func, ast.Name)
                                           and it.func.id in ("set", "frozenset")):
                bad(node, "iteration over a set has hash-dependent order; use sorted(...)")
        elif isinstance(node, (ast.Global, ast.Nonlocal)):
            bad(node, "global/nonlocal state is not replay-safe")
        elif isinstance(node, (ast.Await, ast.AsyncFor, ast.AsyncWith)):
            bad(node, "async constructs are not supported in workflow code")
    return problems


def lint(fn: Callable[..., Any]) -> list[str]:
    try:
        src = inspect.getsource(fn)
    except (OSError, TypeError):
        return ["source unavailable: cannot verify determinism contract"]
    return lint_source(src)
