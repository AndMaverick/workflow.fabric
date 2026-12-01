"""Fault injection for process-level crash tests. Off unless the server is started with `--chaos`.

A spec is a comma-separated list of `point:n` items (`n` defaults to 1). When
the named fault point is reached for the n-th time, the process kills itself
with SIGKILL: no handlers, no flush, no cleanup, which is what a power cut
looks like to the database. Points are the engine's (`after_start_event`,
`after_lease`, `after_activity_completed`, all inside a transaction that has
not committed yet) and the HTTP layer's: `http_after_request_read`, and
`http_response:<METHOD> <route>` such as `http_response:POST /v1/executions`,
which fires after the request's transaction committed and before the response
is written: the effect happened and the caller never learns it.
"""

from __future__ import annotations

import os
import signal
import threading
from typing import Callable


def parse(spec: str) -> dict[str, int]:
    out: dict[str, int] = {}
    for item in filter(None, (s.strip() for s in spec.split(","))):
        point, sep, n = item.rpartition(":")
        if not sep or not n.isdigit():
            point, n = item, "1"
        if not point or int(n) < 1:
            raise ValueError(f"bad chaos item {item!r}; expected point:n")
        out[point] = int(n)
    return out


def from_spec(spec: str) -> Callable[[str], None]:
    targets = parse(spec)
    counts: dict[str, int] = {}
    lock = threading.Lock()

    def hook(point: str) -> None:
        if point not in targets:
            return
        with lock:
            counts[point] = counts.get(point, 0) + 1
            hit = counts[point] == targets[point]
        if hit:
            os.kill(os.getpid(), signal.SIGKILL)

    return hook
