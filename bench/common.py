"""Shared helpers for the benchmark scripts: environment capture, percentiles, result files.

Every result file records the commit, the hardware, the load average before and after the run and the
exact parameters, so a number is never separated from the conditions that produced it.
"""
from __future__ import annotations

import json
import os
import platform
import subprocess
import sys
import time
from typing import Any

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "src"))
sys.path.insert(0, ROOT)


START_LOAD = os.getloadavg()


def _read(path: str) -> str:
    try:
        with open(path) as f:
            return f.read()
    except OSError:
        return ""


def _git(*args: str) -> str:
    try:
        return subprocess.run(["git", *args], cwd=ROOT, capture_output=True, text=True, timeout=10).stdout.strip()
    except Exception:  # noqa: BLE001
        return ""


def environment() -> dict[str, Any]:
    cpuinfo = _read("/proc/cpuinfo")
    model = next((ln.split(":", 1)[1].strip() for ln in cpuinfo.splitlines() if ln.startswith("model name")), "unknown")
    mem_kb = next((int(ln.split()[1]) for ln in _read("/proc/meminfo").splitlines() if ln.startswith("MemTotal")), 0)
    return {
        "commit": _git("rev-parse", "--short", "HEAD"),
        "dirty": bool(_git("status", "--porcelain", "--untracked-files=no")),
        "python": platform.python_version(),
        "platform": platform.platform(),
        "cpu_model": model,
        "cpu_count": os.cpu_count(),
        "memory_total_mb": round(mem_kb / 1024),
        "load_avg_at_start_of_script": START_LOAD,
        "sqlite": __import__("sqlite3").sqlite_version,
        "note": "shared machine: other builders may be running; treat figures as noisy",
    }


def pct(values: list[float], q: float) -> float:
    if not values:
        return float("nan")
    s = sorted(values)
    k = min(len(s) - 1, max(0, int(round(q / 100.0 * (len(s) - 1)))))
    return s[k]


def summarize_ms(samples: list[float]) -> dict[str, float]:
    """Latency summary in milliseconds from samples in seconds."""
    return {"n": len(samples), "p50_ms": round(pct(samples, 50) * 1000, 3), "p95_ms": round(pct(samples, 95) * 1000, 3),
            "p99_ms": round(pct(samples, 99) * 1000, 3), "max_ms": round(max(samples) * 1000, 3) if samples else float("nan"),
            "mean_ms": round(sum(samples) / len(samples) * 1000, 3) if samples else float("nan")}


def write_result(name: str, params: dict[str, Any], results: Any, out_dir: str | None = None) -> str:
    out_dir = out_dir or os.path.join(ROOT, "bench", "results")
    os.makedirs(out_dir, exist_ok=True)
    env = environment()
    env["load_avg_at_end_of_script"] = os.getloadavg()
    doc = {"benchmark": name, "finished_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
           "environment": env, "parameters": params, "results": results}
    path = os.path.join(out_dir, f"{name}.json")
    with open(path, "w") as f:
        json.dump(doc, f, indent=2, sort_keys=True)
        f.write("\n")
    print(json.dumps({"benchmark": name, "written": os.path.relpath(path, ROOT), "results": results}, indent=2, sort_keys=True))
    return path


def parse_args(defaults: dict[str, Any], argv: list[str] | None = None) -> dict[str, Any]:
    """Tiny --key value parser so benchmarks need no dependencies."""
    out = dict(defaults)
    args = list(sys.argv[1:] if argv is None else argv)
    while args:
        k = args.pop(0)
        if not k.startswith("--") or not args:
            raise SystemExit(f"usage: --name value ...; parameters: {sorted(defaults)}")
        key = k[2:].replace("-", "_")
        if key not in defaults:
            raise SystemExit(f"unknown parameter {key}; parameters: {sorted(defaults)}")
        raw = args.pop(0)
        d = defaults[key]
        out[key] = type(d)(raw) if not isinstance(d, (list, tuple)) else [type(d[0])(x) for x in raw.split(",")]
    return out
