"""Measure the repository and write docs/MEASUREMENTS.md.

    python tools/measure.py                      # lines, counts, tests collected, benchmark summaries
    python tools/measure.py --coverage cov.json  # also include coverage from `coverage json -o cov.json`
    python tools/measure.py --results "319 passed ..." --duration 180   # record a test run's outcome line

Nothing here is estimated: every figure is counted from the files or read from the result files named.
"""
from __future__ import annotations

import ast
import json
import os
import re
import subprocess
import sys
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def py_files(base: str) -> list[str]:
    out = []
    for d, dirs, files in os.walk(os.path.join(ROOT, base)):
        dirs[:] = [x for x in dirs if x not in ("__pycache__",)]
        out += [os.path.join(d, f) for f in files if f.endswith(".py")]
    return sorted(out)


def line_counts(paths: list[str]) -> dict[str, int]:
    total = blank = comment = 0
    for p in paths:
        for ln in open(p, encoding="utf-8"):
            total += 1
            s = ln.strip()
            if not s:
                blank += 1
            elif s.startswith("#"):
                comment += 1
    return {"files": len(paths), "total_lines": total, "blank": blank, "comment_only": comment, "code_and_docstring": total - blank - comment}


def ast_counts(paths: list[str]) -> dict[str, int]:
    classes = functions = tests = 0
    for p in paths:
        tree = ast.parse(open(p, encoding="utf-8").read())
        for n in ast.walk(tree):
            if isinstance(n, ast.ClassDef):
                classes += 1
            elif isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef)):
                functions += 1
                tests += n.name.startswith("test_")
    return {"classes": classes, "functions_and_methods": functions, "test_functions": tests}


def collected() -> dict[str, int]:
    r = subprocess.run([sys.executable, "-m", "pytest", "--collect-only", "-q", "-p", "no:cacheprovider"], cwd=ROOT, capture_output=True, text=True)
    per: dict[str, int] = {}
    for ln in r.stdout.splitlines():  # with -q, pytest prints "tests/<layer>/<file>.py: <count>" per file
        m = re.match(r"tests/([a-z0-9_]+)/[^:]+: (\d+)$", ln)
        if m:
            per[m.group(1)] = per.get(m.group(1), 0) + int(m.group(2))
    return per


def git(*a: str) -> str:
    return subprocess.run(["git", *a], cwd=ROOT, capture_output=True, text=True).stdout.strip()


def fmt(n: float) -> str:
    return f"{n:,.1f}" if isinstance(n, float) else f"{n:,}"


def bench_section() -> list[str]:
    d = os.path.join(ROOT, "bench", "results")
    out: list[str] = []
    if not os.path.isdir(d):
        return ["No benchmark result files present."]
    for f in sorted(os.listdir(d)):
        if f.endswith(".json"):
            j = json.load(open(os.path.join(d, f)))
            e = j["environment"]
            out.append(f"- `{f}`: commit {e['commit']}{' (dirty tree)' if e.get('dirty') else ''}, finished {j['finished_at_utc']}, "
                       f"{e['cpu_count']} CPUs ({e['cpu_model']}), load average at start {e['load_avg_at_start_of_script'][0]:.2f}, at end {e['load_avg_at_end_of_script'][0]:.2f}")
    return out


def main() -> None:
    args = sys.argv[1:]
    cov_path = args[args.index("--coverage") + 1] if "--coverage" in args else None
    results = args[args.index("--results") + 1] if "--results" in args else None
    src, tests = py_files("src"), py_files("tests")
    tools = py_files("tools") + py_files("bench")
    sc, tc, xc = line_counts(src), line_counts(tests), line_counts(tools)
    sa, ta = ast_counts(src), ast_counts(tests)
    modules = [p for p in src if not p.endswith("__init__.py")]
    per = collected()
    md: list[str] = ["# Measurements", "",
                     "Produced by `tools/measure.py`. Counts are exact; nothing is estimated. Regenerate after any change.", "",
                     f"- Commit measured: `{git('rev-parse', '--short', 'HEAD')}`{' plus uncommitted changes' if git('status', '--porcelain', '--untracked-files=no') else ''}",
                     f"- Generated: {time.strftime('%Y-%m-%d %H:%M UTC', time.gmtime())}",
                     f"- Python: {sys.version.split()[0]}", "",
                     "## Size", "", "| | files | total lines | blank | comment-only | code and docstrings |", "|---|---|---|---|---|---|"]
    for name, c in (("Application source (`src/`)", sc), ("Test source (`tests/`)", tc), ("Tools and benchmarks (`tools/`, `bench/`)", xc)):
        md.append(f"| {name} | {c['files']} | {c['total_lines']:,} | {c['blank']:,} | {c['comment_only']:,} | {c['code_and_docstring']:,} |")
    md += ["", f"Application source has {len(modules)} non-empty modules (excluding package `__init__` files), {sa['classes']} classes and {sa['functions_and_methods']} functions and methods (including nested). "
           f"Test source has {ta['classes']} classes and {ta['test_functions']} test functions.", "",
           "## Tests collected", "", f"{sum(per.values())} test items (parametrized cases counted individually):", ""]
    md += [f"- {k}: {v}" for k, v in sorted(per.items())]
    if results:
        md += ["", "## Last recorded full run", "", f"`{results}`"]
    md += ["", "## Coverage", ""]
    if cov_path and os.path.exists(cov_path):
        cj = json.load(open(cov_path))
        t = cj["totals"]
        md += ["Measured with `coverage` (branch coverage on, subprocesses and threads measured, so servers and workers started by the process tests are included).", "",
               f"- Line coverage: **{t['percent_statements_covered']:.1f}%** ({t['covered_lines']:,} of {t['num_statements']:,} statements)",
               f"- Branch coverage: **{t.get('percent_branches_covered', 0):.1f}%** ({t.get('covered_branches', 0):,} of {t.get('num_branches', 0):,} branches)",
               f"- Combined (coverage.py's TOTAL, lines and branches together): **{t['percent_covered']:.1f}%**", ""]
        rows = sorted(((v["summary"]["percent_covered"], k) for k, v in cj["files"].items()))
        md += ["Lowest ten modules:", ""] + [f"- `{k.replace('src/workflow_fabric/', '')}`: {p:.0f}%" for p, k in rows[:10]]
    else:
        md += ["Not measured by this run (no coverage JSON supplied)."]
    md += ["", "## Benchmark result files", ""] + bench_section() + ["", "Figures and their interpretation are in `docs/BENCHMARKS.md`.", ""]
    path = os.path.join(ROOT, "docs", "MEASUREMENTS.md")
    open(path, "w").write("\n".join(md))
    print("\n".join(md))


if __name__ == "__main__":
    main()
