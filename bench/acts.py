"""Activities for the cluster benchmarks (loaded into worker processes with `--register bench.acts:register`)."""
from __future__ import annotations

import os
import time
from typing import Any


def register(worker: Any) -> None:
    delay = float(os.environ.get("BENCH_ACTIVITY_SECONDS", "0"))

    def noop(ctx: Any, i: Any) -> Any:
        if delay:
            time.sleep(delay)
        return {"ok": True}

    worker.register("noop", noop)
