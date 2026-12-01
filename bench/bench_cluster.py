"""End-to-end benchmarks against real processes: one server process, N worker processes, HTTP clients.

    python -m bench.bench_cluster --which throughput     # workflows/s and scheduling latency vs number of worker processes
    python -m bench.bench_cluster --which latency        # one execution at a time into an idle cluster: scheduling and end-to-end latency
    python -m bench.bench_cluster --which recovery       # SIGKILL the server mid-workload; time to ready and to drain

Activities are no-ops (optionally with a fixed sleep), so these measure the platform, not the activity code.
"""
from __future__ import annotations

import os
import re
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor

from bench.common import ROOT, parse_args, summarize_ms, write_result  # noqa: F401
from tests.fault.procs import Cluster
from workflow_fabric.client import FabricClient

THREE_STEP = {"name": "bench-three", "version": 1, "defaults": {"retry": {"max_attempts": 3, "initial_interval": 0.2}}, "steps": [
    {"id": "a", "type": "activity", "activity": "noop"},
    {"id": "b", "type": "activity", "activity": "noop", "after": ["a"]},
    {"id": "c", "type": "activity", "activity": "noop", "after": ["b"]}]}


def histogram(metrics_text: str, name: str) -> dict:
    """Mean and bucket-interpolated quantiles of a Prometheus histogram series (single label set summed)."""
    buckets: dict[float, float] = {}
    total = count = 0.0
    for ln in metrics_text.splitlines():
        m = re.match(rf'{name}_bucket\{{.*le="([^"]+)".*\}} (\S+)', ln) or re.match(rf'{name}_bucket\{{le="([^"]+)"\}} (\S+)', ln)
        if m:
            le = float("inf") if m.group(1) == "+Inf" else float(m.group(1))
            buckets[le] = buckets.get(le, 0.0) + float(m.group(2))
        elif ln.startswith(f"{name}_sum"):
            total += float(ln.rsplit(" ", 1)[1])
        elif ln.startswith(f"{name}_count"):
            count += float(ln.rsplit(" ", 1)[1])

    def q(p: float) -> float | None:
        if not count:
            return None
        target, prev_le = p * count, 0.0
        for le in sorted(buckets):
            if buckets[le] >= target:
                return round(le if le != float("inf") else prev_le, 6)  # upper bound of the bucket holding the quantile
            prev_le = le
        return None

    return {"count": int(count), "mean_ms": round(total / count * 1000, 3) if count else None,
            "p50_le_ms": None if q(0.5) is None else q(0.5) * 1000, "p95_le_ms": None if q(0.95) is None else q(0.95) * 1000,
            "p99_le_ms": None if q(0.99) is None else q(0.99) * 1000,
            "note": "quantiles are the upper edge of the histogram bucket that holds them"}


def wait_drained(cl: Cluster, total: int, timeout: float = 300.0) -> None:
    c = cl.admin()

    def done() -> bool:
        ex = c.stats()["executions"]
        return ex.get("running", 0) == 0 and sum(ex.values()) >= total
    cl.wait_for(done, timeout, "all executions to close")


def submit(cl: Cluster, n: int, threads: int, prefix: str, workflow: str = "bench-three") -> tuple[float, list[float]]:
    local = threading.local()
    lat: list[float] = []
    lock = threading.Lock()

    def one(i: int) -> None:
        if not hasattr(local, "c"):
            local.c = cl.client(timeout=30)
        s = time.perf_counter()
        local.c.start_execution(workflow, {"i": i}, execution_id=f"{prefix}{i}")
        d = time.perf_counter() - s
        with lock:
            lat.append(d)

    t0 = time.perf_counter()
    with ThreadPoolExecutor(threads) as ex:
        list(ex.map(one, range(n)))
    return time.perf_counter() - t0, lat


def new_cluster(sync: str, activity_seconds: float = 0.0) -> Cluster:
    tmp = tempfile.mkdtemp(prefix="fabric-bench-")
    cl = Cluster(tmp)
    cl.start_server(extra=["--tick-interval", "0.25", "--synchronous", sync])
    cl.client().put_definition(THREE_STEP)
    os.environ["BENCH_ACTIVITY_SECONDS"] = str(activity_seconds)
    return cl


def start_workers(cl: Cluster, n: int, slots: int) -> None:
    for i in range(n):
        cl.start_worker(f"bw{i}", register="bench.acts:register", slots=slots, env={"BENCH_ACTIVITY_SECONDS": os.environ["BENCH_ACTIVITY_SECONDS"]})
    cl.wait_for(lambda: len(cl.client().list_workers()) >= n, 30, "workers to register")


def throughput(p: dict) -> dict:
    out = {}
    for sync in p["sync_modes"]:
        for w in p["workers"]:
            cl = new_cluster(sync, p["activity_seconds"])
            try:
                start_workers(cl, w, p["slots"])
                n = p["executions"]
                t0 = time.perf_counter()
                t_sub, lat = submit(cl, n, p["client_threads"], "x")
                wait_drained(cl, n)
                t_total = time.perf_counter() - t0
                c = cl.client()
                done = c.list_executions(status="completed", limit=500)["executions"]
                spans = [d["closed_at"] - d["created_at"] for d in done]
                completed = cl.admin().stats()["executions"].get("completed", 0)
                assert completed == n, f"{completed} of {n} completed"
                metrics = cl.admin().metrics()
                assert cl.admin().integrity() is not None
                out[f"sync_{sync}_workers_{w}"] = {
                    "worker_processes": w, "slots_per_worker": p["slots"], "executions": n, "activities": 3 * n,
                    "submit_seconds": round(t_sub, 3), "submit_per_s": round(n / t_sub, 1),
                    "submit_latency": summarize_ms(lat),
                    "total_seconds_submit_to_last_close": round(t_total, 3),
                    "workflows_completed_per_s": round(n / t_total, 1), "activities_per_s": round(3 * n / t_total, 1),
                    "execution_latency_start_to_close_server_clock": summarize_ms(spans) if spans else None,
                    "scheduling_latency_dispatch_wait": histogram(metrics, "fabric_dispatch_wait_seconds"),
                    "decision_time": histogram(metrics, "fabric_decision_seconds"),
                }
            finally:
                cl.stop_all()
    return out


def latency(p: dict) -> dict:
    """Sequential executions into an idle cluster with one worker polling: no queueing, so the dispatch wait is the
    platform's own scheduling latency (long poll wake-up, lease) and the span is start request to closed execution."""
    cl = new_cluster("FULL", 0.0)
    try:
        start_workers(cl, 1, p["slots"])
        c = cl.client(timeout=30)
        n = p["executions"]
        walls, starts = [], []
        for i in range(n):
            s = time.perf_counter()
            c.start_execution("bench-three", {"i": i}, execution_id=f"l{i}")
            starts.append(time.perf_counter() - s)
            c.wait(f"l{i}", timeout=30, interval=0.002)
            walls.append(time.perf_counter() - s)
        metrics = cl.admin().metrics()
        return {"executions": n, "activities_per_execution": 3, "worker_processes": 1,
                "start_request_latency": summarize_ms(starts),
                "start_to_closed_client_wall_clock": summarize_ms(walls),
                "scheduling_latency_dispatch_wait": histogram(metrics, "fabric_dispatch_wait_seconds"),
                "note": "client polls for closure every 2 ms, so wall-clock figures include up to 2 ms of polling"}
    finally:
        cl.stop_all()


def recovery(p: dict) -> dict:
    runs = []
    for rep in range(p["repeats"]):
        cl = new_cluster("FULL", p["activity_seconds"])
        try:
            start_workers(cl, 2, p["slots"])
            n = p["executions"]
            submit(cl, n, p["client_threads"], "r")
            cl.wait_for(lambda: cl.admin().stats()["executions"].get("completed", 0) >= n // 4, 120, "a quarter of the work to finish")
            before = cl.admin().stats()["executions"]
            db_bytes = os.path.getsize(cl.db) + (os.path.getsize(cl.db + "-wal") if os.path.exists(cl.db + "-wal") else 0)
            t_kill = time.perf_counter()
            cl.server.kill()
            t_dead = time.perf_counter()
            cl.start_server(extra=["--tick-interval", "0.25"])  # blocks until /readyz answers ready
            t_ready = time.perf_counter()
            wait_drained(cl, n)
            t_done = time.perf_counter()
            after = cl.admin().stats()["executions"]
            assert after.get("completed", 0) == n, after
            s = time.perf_counter()
            verified = cl.verify_offline()
            t_verify = time.perf_counter() - s
            runs.append({"in_flight_at_kill": before.get("running", 0), "completed_at_kill": before.get("completed", 0),
                         "database_bytes_at_kill": db_bytes,
                         "kill_to_ready_seconds": round(t_ready - t_dead, 3),
                         "ready_to_all_closed_seconds": round(t_done - t_ready, 3),
                         "kill_to_all_closed_seconds": round(t_done - t_kill, 3),
                         "all_completed": True, "offline_integrity_and_replay": verified,
                         "offline_verification_seconds": round(t_verify, 3)})
        finally:
            cl.stop_all()
    return {"runs": runs, "executions": p["executions"]}


def main() -> None:
    p = parse_args({"which": "throughput", "executions": 150, "workers": [1, 2, 4], "slots": 8, "client_threads": 8,
                    "sync_modes": ["FULL"], "activity_seconds": 0.0, "repeats": 3})
    fn = {"throughput": throughput, "latency": latency, "recovery": recovery}[p["which"]]
    write_result(f"cluster_{p['which']}", {k: v for k, v in p.items() if k != "which"}, fn(p))


if __name__ == "__main__":
    main()
