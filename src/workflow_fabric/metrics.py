"""Minimal thread-safe metrics registry with Prometheus text exposition."""

from __future__ import annotations

import threading
from collections import defaultdict
from typing import Callable

BUCKETS = (0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0)


def _lbl(labels: tuple[tuple[str, str], ...]) -> str:
    if not labels:
        return ""
    return "{" + ",".join(f'{k}="{_esc(v)}"' for k, v in labels) + "}"


def _esc(v: str) -> str:
    return v.replace("\\", "\\\\").replace('"', '\\"').replace("\n", "\\n")


class Metrics:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.counters: dict[str, dict[tuple, float]] = defaultdict(lambda: defaultdict(float))
        self.gauges: dict[str, dict[tuple, float]] = defaultdict(dict)
        self.hist: dict[str, dict[tuple, list[float]]] = defaultdict(dict)  # name -> labels -> [buckets..., sum, count]
        self.help: dict[str, str] = {}
        self.collectors: list[Callable[["Metrics"], None]] = []

    def describe(self, name: str, text: str) -> None:
        self.help[name] = text

    def inc(self, name: str, value: float = 1.0, **labels: str) -> None:
        with self._lock:
            self.counters[name][tuple(sorted(labels.items()))] += value

    def gauge(self, name: str, value: float, **labels: str) -> None:
        with self._lock:
            self.gauges[name][tuple(sorted(labels.items()))] = value

    def observe(self, name: str, value: float, **labels: str) -> None:
        with self._lock:
            key = tuple(sorted(labels.items()))
            h = self.hist[name].setdefault(key, [0.0] * (len(BUCKETS) + 2))
            for i, b in enumerate(BUCKETS):
                if value <= b:
                    h[i] += 1
            h[-2] += value
            h[-1] += 1

    def value(self, name: str, **labels: str) -> float:
        with self._lock:
            return self.counters[name].get(tuple(sorted(labels.items())), 0.0)

    def render(self) -> str:
        for c in self.collectors:
            c(self)
        lines: list[str] = []
        with self._lock:
            for name in sorted(self.counters):
                lines.append(f"# HELP {name} {self.help.get(name, name)}")
                lines.append(f"# TYPE {name} counter")
                for lbl, v in sorted(self.counters[name].items()):
                    lines.append(f"{name}{_lbl(lbl)} {v:g}")
            for name in sorted(self.gauges):
                lines.append(f"# HELP {name} {self.help.get(name, name)}")
                lines.append(f"# TYPE {name} gauge")
                for lbl, v in sorted(self.gauges[name].items()):
                    lines.append(f"{name}{_lbl(lbl)} {v:g}")
            for name in sorted(self.hist):
                lines.append(f"# HELP {name} {self.help.get(name, name)}")
                lines.append(f"# TYPE {name} histogram")
                for lbl, h in sorted(self.hist[name].items()):
                    for i, b in enumerate(BUCKETS):
                        lines.append(f"{name}_bucket{_lbl(lbl + (('le', repr(b)),))} {h[i]:g}")
                    lines.append(f"{name}_bucket{_lbl(lbl + (('le', '+Inf'),))} {h[-1]:g}")
                    lines.append(f"{name}_sum{_lbl(lbl)} {h[-2]:g}")
                    lines.append(f"{name}_count{_lbl(lbl)} {h[-1]:g}")
        return "\n".join(lines) + "\n"
