"""In-process engine benchmarks (no HTTP): throughput, replay cost vs history length, dispatch latency vs queue depth, fairness.

Uses a real database file in a temporary directory and the system clock. Run one benchmark at a time:

    python -m bench.bench_engine --which throughput
    python -m bench.bench_engine --which replay
    python -m bench.bench_engine --which dispatch
    python -m bench.bench_engine --which fairness
"""
from __future__ import annotations

import tempfile
import time

from bench.common import ROOT, parse_args, pct, summarize_ms, write_result  # noqa: F401  (ROOT adds src to sys.path)
from workflow_fabric.engine.service import Engine
from workflow_fabric.store.db import Database

THREE_STEP = {"name": "bench-three", "version": 1, "defaults": {"retry": {"max_attempts": 1}}, "steps": [
    {"id": "a", "type": "activity", "activity": "noop"},
    {"id": "b", "type": "activity", "activity": "noop", "after": ["a"]},
    {"id": "c", "type": "activity", "activity": "noop", "after": ["b"]}]}
ONE_STEP = {"name": "bench-one", "version": 1, "steps": [{"id": "a", "type": "activity", "activity": "noop"}]}


def new_engine(sync: str, tenants: tuple[str, ...] = ("t",)) -> tuple[Engine, tempfile.TemporaryDirectory]:
    tmp = tempfile.TemporaryDirectory(prefix="fabric-bench-")
    e = Engine(Database(f"{tmp.name}/b.db", synchronous=sync))
    for t in tenants:
        e.create_tenant(t)
    return e, tmp


def drain_all(e: Engine, tenant: str, latencies: dict[str, list[float]] | None = None) -> int:
    n = 0
    e.tasks.register_worker(tenant, "w", ["default"], [], 1000)
    while True:
        t0 = time.perf_counter()
        got = e.tasks.poll(tenant, "w", 1)
        t1 = time.perf_counter()
        if not got:
            return n
        t = got[0]
        e.tasks.complete(tenant, "w", t["task_id"], t["attempt"], {"ok": True})
        t2 = time.perf_counter()
        n += 1
        if latencies is not None:
            latencies["poll"].append(t1 - t0)
            latencies["complete"].append(t2 - t1)


def throughput(p: dict) -> dict:
    out = {}
    for sync in p["sync_modes"]:
        e, tmp = new_engine(sync)
        e.put_definition("t", THREE_STEP)
        lat: dict[str, list[float]] = {"start": [], "poll": [], "complete": []}
        t0 = time.perf_counter()
        for i in range(p["executions"]):
            s = time.perf_counter()
            e.start_execution("t", "bench-three", {"i": i}, execution_id=f"x{i}")
            lat["start"].append(time.perf_counter() - s)
        t_start = time.perf_counter() - t0
        n = 0
        t1 = time.perf_counter()
        while True:  # tasks of one execution appear one at a time, so keep draining until the queue stays empty
            got = drain_all(e, "t", lat)
            n += got
            if got == 0:
                break
        t_run = time.perf_counter() - t1
        closed = e.db.one("SELECT COUNT(*) AS n FROM executions WHERE status='completed'")["n"]
        assert closed == p["executions"], closed
        assert e.check_integrity() == []
        out[f"synchronous_{sync}"] = {
            "executions": p["executions"], "activities": n,
            "start_executions_per_s": round(p["executions"] / t_start, 1),
            "complete_workflows_per_s_while_draining": round(p["executions"] / t_run, 1),
            "activities_per_s": round(n / t_run, 1),
            "start_latency": summarize_ms(lat["start"]), "poll_latency": summarize_ms(lat["poll"]),
            "complete_latency": summarize_ms(lat["complete"]), "integrity_check": "passed",
        }
        e.db.close()
        tmp.cleanup()
    return out


def replay(p: dict) -> dict:
    """Each completion in a fan-out triggers one decision that replays the whole history so far; the latency of the
    completions, bucketed by how long the history was, is the replay cost."""
    e, tmp = new_engine("NORMAL")
    n = p["fanout"]
    e.put_definition("t", {"name": "bench-fan", "version": 1, "steps": [
        {"id": "f", "type": "fanout", "items": {"$expr": "input.items"}, "max_concurrency": n,
         "body": {"activity": "noop", "input": {"i": {"$expr": "item"}}}}]})
    e.start_execution("t", "bench-fan", {"items": list(range(n))}, execution_id="fan")
    e.tasks.register_worker("t", "w", ["default"], [], n + 10)
    tasks = []
    while True:
        got = e.tasks.poll("t", "w", 100)
        if not got:
            break
        tasks += got
    assert len(tasks) == n, len(tasks)
    samples: list[tuple[int, float]] = []
    for t in tasks:
        size = e.db.one("SELECT event_count FROM executions WHERE tenant='t' AND id='fan'")["event_count"]
        s = time.perf_counter()
        e.tasks.complete("t", "w", t["task_id"], t["attempt"], {"ok": True})
        samples.append((size, time.perf_counter() - s))
    assert e.describe("t", "fan")["status"] == "completed"
    final_events = e.describe("t", "fan")["event_count"]
    buckets = []
    step = max(1, n // 5)
    for lo in range(0, n, step):
        chunk = samples[lo:lo + step]
        buckets.append({"history_events_from": chunk[0][0], "history_events_to": chunk[-1][0],
                        "completion_ms_p50": round(pct([c[1] for c in chunk], 50) * 1000, 3),
                        "completion_ms_max": round(max(c[1] for c in chunk) * 1000, 3)})
    from workflow_fabric.core.compat import can_replay
    ex = e.db.one("SELECT workflow, version FROM executions WHERE id='fan'")
    res = e.registry.resolve("t", ex["workflow"], ex["version"])
    events = e._load_events("t", "fan")
    s = time.perf_counter()
    ok, why = can_replay(res.fn, "fan", events)
    one_replay = time.perf_counter() - s
    assert ok, why
    e.db.close()
    tmp.cleanup()
    return {"fanout": n, "final_history_events": final_events, "completion_latency_by_history_length": buckets,
            "single_offline_replay_of_final_history_ms": round(one_replay * 1000, 3)}


def dispatch(p: dict) -> dict:
    """Poll latency when the queue already holds `depth` queued tasks."""
    out = {}
    for depth in p["depths"]:
        e, tmp = new_engine("NORMAL")
        e.put_definition("t", ONE_STEP)
        with e.db.tx():  # one transaction per batch keeps loading quick; each start is still its own engine call
            for i in range(depth):
                e.start_execution("t", "bench-one", {"i": i}, execution_id=f"x{i}")
        e.tasks.register_worker("t", "w", ["default"], [], 1000)
        lat, wait = [], []
        for _ in range(min(p["polls"], depth)):
            s = time.perf_counter()
            got = e.tasks.poll("t", "w", 1)
            lat.append(time.perf_counter() - s)
            e.tasks.complete("t", "w", got[0]["task_id"], got[0]["attempt"], None)
        out[f"queue_depth_{depth}"] = {"polls": len(lat), "poll_latency": summarize_ms(lat)}
        e.db.close()
        tmp.cleanup()
    return out


def fairness(p: dict) -> dict:
    weights = {"a": 1.0, "b": 2.0, "c": 4.0}
    e, tmp = new_engine("NORMAL", tuple(weights))
    for t, w in weights.items():
        e.update_tenant(t, weight=w)
        e.put_definition(t, ONE_STEP)
        for i in range(p["per_tenant"]):
            e.start_execution(t, "bench-one", {"i": i}, execution_id=f"x{i}")
    e.tasks.register_worker(None, "w", ["default"], [], 1000)
    served = {t: 0 for t in weights}
    for _ in range(p["leases"]):
        got = e.tasks.poll(None, "w", 1)
        if not got:
            break
        served[got[0]["tenant"]] += 1
        e.tasks.complete(None, "w", got[0]["task_id"], got[0]["attempt"], None)
    total = sum(served.values())
    out = {"weights": weights, "leases": served,
           "observed_share": {t: round(v / total, 4) for t, v in served.items()},
           "expected_share": {t: round(w / sum(weights.values()), 4) for t, w in weights.items()}}
    e.db.close()
    tmp.cleanup()
    return out


def main() -> None:
    p = parse_args({"which": "throughput", "executions": 300, "sync_modes": ["FULL", "NORMAL"], "fanout": 1000,
                    "depths": [100, 1000, 5000], "polls": 200, "per_tenant": 700, "leases": 700})
    fn = {"throughput": throughput, "replay": replay, "dispatch": dispatch, "fairness": fairness}[p["which"]]
    write_result(f"engine_{p['which']}", {k: v for k, v in p.items() if k != "which"}, fn(p))


if __name__ == "__main__":
    main()
