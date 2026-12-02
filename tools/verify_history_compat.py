"""Replay compatibility check: a database written by an earlier commit, opened by the current engine.

    python tools/verify_history_compat.py <commit> [--keep DIR]

Steps:
1. `git archive <commit> src` into a scratch directory (the real earlier code, not a copy of this tree).
2. A child process importing that earlier code builds a database: one execution of a workflow that uses an activity
   with compensation, a timer, a signal, an approval, a fan-out and a child workflow is driven to completion, one
   is driven to a failed end state (a fan-out activity fails without retry), one is left mid-flight (activities leased, timer and approval pending), and
   one is only started.
3. This process (the current code) opens that file: schema migration, SQLite and derived-table integrity checks,
   exact replay of every stored history under the current interpreter, `recover()`, then it finishes the
   in-flight executions and checks everything again.

Exit status 0 only if every check holds. The result is printed as JSON. Run it with the repository's interpreter.
"""
from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
from pathlib import Path

T0 = 1_000_000.0

KID = {"name": "kid", "version": 1, "steps": [{"id": "k", "type": "activity", "activity": "act.k"}],
       "output": {"v": {"$expr": "steps.k.output"}}}
MIX = {
    "name": "mix", "version": 1, "failure_policy": "compensate", "cancel_policy": "compensate", "execution_timeout": 4000,
    "defaults": {"retry": {"max_attempts": 3, "initial_interval": 1, "backoff": 2.0, "max_interval": 10},
                 "timeouts": {"heartbeat": 150}},
    "steps": [
        {"id": "a", "type": "activity", "activity": "act.a", "compensate": {"activity": "undo.a"}},
        {"id": "t", "type": "timer", "duration": 20},
        {"id": "s", "type": "signal", "signal": "go", "timeout": 600, "on_timeout": "continue"},
        {"id": "ap", "type": "approval", "approvers": ["risk"], "after": ["a"], "timeout": 900, "on_timeout": "reject"},
        {"id": "f", "type": "fanout", "items": [1, 2, 3], "max_concurrency": 2, "after": ["a"],
         "body": {"activity": "act.f", "input": {"n": {"$expr": "item"}}, "compensate": {"activity": "undo.f"}}},
        {"id": "k", "type": "child", "workflow": "kid", "after": ["t"]},
        {"id": "z", "type": "activity", "activity": "act.z", "after": ["s", "ap", "f", "k"], "compensate": {"activity": "undo.z"}},
    ],
}


def work(e, clock, ids, *, fail_activity=None, only=None, rounds=60):
    """Drive the given executions: poll, report, signal, approve, advance time, tick. `only` limits the activities
    that are completed (others stay leased, which models work in flight)."""
    e.tasks.register_worker("acme", "w", ["default"], [], 1000)
    for _ in range(rounds):
        e.tick()
        for t in e.tasks.poll("acme", "w", 10):
            name = t["activity"]
            if only is not None and name not in only:
                continue
            if name == fail_activity:
                e.tasks.fail("acme", "w", t["task_id"], t["attempt"],
                             {"type": "Boom", "message": "x", "non_retryable": True})
            else:
                e.tasks.complete("acme", "w", t["task_id"], t["attempt"], {"did": name})
        for eid in ids:
            d = e.describe("acme", eid)
            if d["status"] != "running":
                continue
            try:
                e.signal("acme", eid, "go", {"x": 1}, dedupe_id="go1")
            except Exception:  # noqa: BLE001
                pass
            try:
                e.decide_approval("acme", eid, "ap", "approve", "kim", None, {"approver:risk"})
            except Exception:  # noqa: BLE001
                pass
        clock.advance(25)


def role_write(path):
    from workflow_fabric.clock import ManualClock
    from workflow_fabric.engine.service import Engine
    from workflow_fabric.store.db import Database
    clock = ManualClock(T0)
    e = Engine(Database(path), clock)
    e.create_tenant("acme")
    e.put_definition("acme", KID)
    e.put_definition("acme", MIX)
    e.start_execution("acme", "mix", {}, execution_id="done")
    work(e, clock, ["done"])
    e.start_execution("acme", "mix", {}, execution_id="failed")
    work(e, clock, ["failed"], fail_activity="act.f", rounds=12)  # fan-out fails for good: the execution ends failed
    e.start_execution("acme", "mix", {}, execution_id="midflight")
    work(e, clock, [], only={"act.a"}, rounds=2)  # act.a done; later activities are leased and never reported
    e.start_execution("acme", "mix", {}, execution_id="fresh")
    status = {eid: e.describe("acme", eid)["status"] for eid in ("done", "failed", "midflight", "fresh")}
    e.db.close()
    print(json.dumps({"clock": clock.now(), "status": status}))


def run_current(path, clock_now):
    from workflow_fabric.clock import ManualClock
    from workflow_fabric.core.compat import can_replay
    from workflow_fabric.engine.service import Engine
    from workflow_fabric.store.db import Database

    out: dict = {}
    db = Database(path)
    out["migrations_applied_by_open"] = [r["version"] for r in db.query("SELECT version FROM schema_migrations ORDER BY version")]
    clock = ManualClock(clock_now)
    e = Engine(db, clock)
    ids = ["done", "failed", "midflight", "fresh"]

    def checks(label):
        res = {"sqlite_integrity": db.integrity_check(), "derived_integrity": e.check_integrity(), "replay": {}}
        for eid in ids:
            wf = e.describe("acme", eid)["workflow"]
            r = e.registry.resolve("acme", wf, 1)
            ok, why = can_replay(r.fn, eid, e._load_events("acme", eid))
            res["replay"][eid] = "ok" if ok else why
        for eid in ["midflight/k", "done/k", "failed/k", "fresh/k"]:
            row = db.one("SELECT 1 AS x FROM executions WHERE tenant='acme' AND id=?", (eid,))
            if row:
                ok, why = can_replay(e.registry.resolve("acme", "kid", 1).fn, eid, e._load_events("acme", eid))
                res["replay"][eid] = "ok" if ok else why
        out[label] = res
        return res

    out["status_before"] = {i: e.describe("acme", i)["status"] for i in ids}
    before = {i: len(e._load_events("acme", i)) for i in ("done", "failed")}
    out["events_as_opened"] = {i: dict(sorted(__import__("collections").Counter(
        x["type"] for x in e.history("acme", i, limit=5000)["events"]).items())) for i in ("failed", "midflight")}
    checks("as_opened")
    out["recover"] = e.recover()
    # finish the in-flight executions with the current engine
    work(e, clock, ["midflight", "fresh"], rounds=80)
    out["status_after"] = {i: e.describe("acme", i)["status"] for i in ids}
    out["closed_histories_unchanged"] = before == {i: len(e._load_events("acme", i)) for i in ("done", "failed")}
    checks("after_finishing")
    db.close()
    good = all(not out[k]["sqlite_integrity"] and not out[k]["derived_integrity"] and all(v == "ok" for v in out[k]["replay"].values())
               for k in ("as_opened", "after_finishing"))
    good = good and out["status_after"] == {"done": "completed", "failed": "failed", "midflight": "completed", "fresh": "completed"}
    good = good and out["closed_histories_unchanged"]
    out["pass"] = bool(good)
    return out


def main(argv):
    if len(argv) >= 3 and argv[1] == "--write":
        role_write(argv[2])
        return 0
    if len(argv) < 2:
        print(__doc__)
        return 2
    commit = argv[1]
    keep = argv[argv.index("--keep") + 1] if "--keep" in argv else None
    repo = Path(__file__).resolve().parent.parent
    base = Path(keep) if keep else Path(tempfile.mkdtemp(prefix="fabric-compat-"))
    base.mkdir(parents=True, exist_ok=True)
    src_dir = base / "old"
    src_dir.mkdir(exist_ok=True)
    tar = subprocess.run(["git", "-C", str(repo), "archive", commit, "src"], check=True, capture_output=True).stdout
    subprocess.run(["tar", "-x", "-C", str(src_dir)], input=tar, check=True)
    db_path = str(base / f"written-by-{commit[:7]}.db")
    if os.path.exists(db_path):
        os.remove(db_path)
    env = dict(os.environ, PYTHONPATH=str(src_dir / "src"))
    w = subprocess.run([sys.executable, str(Path(__file__).resolve()), "--write", db_path], env=env, capture_output=True, text=True)
    if w.returncode != 0:
        print(json.dumps({"commit": commit, "stage": "write with the earlier code", "stderr": w.stderr[-2000:]}))
        return 1
    written = json.loads(w.stdout.strip().splitlines()[-1])
    sys.path.insert(0, str(repo / "src"))
    result = run_current(db_path, written["clock"])
    result = {"commit": commit, "written_status": written["status"], **result}
    print(json.dumps(result, indent=1, sort_keys=True))
    return 0 if result["pass"] else 1


if __name__ == "__main__":
    sys.exit(main(sys.argv))
