"""Real operating-system processes for fault tests: a server, workers, and signals sent to them."""
from __future__ import annotations

import os
import signal
import socket
import subprocess
import sys
import time
from typing import Any

from workflow_fabric.client import FabricClient, FabricError
from workflow_fabric.core.compat import can_replay
from workflow_fabric.engine.service import Engine
from workflow_fabric.server import auth
from workflow_fabric.sim.services import Effects
from workflow_fabric.store.db import Database

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class Proc:
    def __init__(self, args: list[str], env: dict[str, str], log_path: str):
        self.log_path = log_path
        self.log = open(log_path, "ab")
        self.p = subprocess.Popen([sys.executable, "-m", "workflow_fabric.cli", *args], cwd=ROOT, stdout=self.log, stderr=self.log,
                                  env={**os.environ, "PYTHONPATH": f"{ROOT}/src:{ROOT}", **env})

    def alive(self) -> bool:
        return self.p.poll() is None

    def kill(self) -> None:
        """SIGKILL: no handlers run, nothing is flushed, locks are released only by the kernel."""
        if self.alive():
            self.p.send_signal(signal.SIGKILL)
        self.p.wait(10)

    def terminate(self, timeout: float = 15.0) -> int:
        if self.alive():
            self.p.send_signal(signal.SIGTERM)
        return self.p.wait(timeout)

    def wait(self, timeout: float) -> int:
        return self.p.wait(timeout)

    def output(self) -> str:
        self.log.flush()
        with open(self.log_path, errors="replace") as f:
            return f.read()

    def cleanup(self) -> None:
        if self.alive():
            self.p.send_signal(signal.SIGKILL)
            self.p.wait(10)
        self.log.close()


class Cluster:
    """One server process (restartable, same port and database) plus any number of worker processes."""

    def __init__(self, tmp: str, tenant: str = "acme"):
        self.dir, self.tenant = tmp, tenant
        self.db = os.path.join(tmp, "fabric.db")
        self.ledger = os.path.join(tmp, "effects.db")
        self.port = free_port()
        self.url = f"http://127.0.0.1:{self.port}"
        self.admin_token = auth.new_token()[1]
        self.server: Proc | None = None
        self.workers: dict[str, Proc] = {}
        self.generation = 0
        self._worker_token: str | None = None
        self._tenant_token: str | None = None
        self.fx = Effects(self.ledger)

    # ---- processes -------------------------------------------------------------------------
    def start_server(self, chaos: str | None = None, wait: bool = True, extra: list[str] | None = None) -> Proc:
        self.generation += 1
        args = ["serve", "--db", self.db, "--port", str(self.port), "--install-demo", self.tenant, "--tick-interval", "0.1",
                "--log-level", "warning", *(extra or [])]
        if chaos:
            args += ["--chaos", chaos]
        self.server = Proc(args, {"FABRIC_ADMIN_TOKEN": self.admin_token}, os.path.join(self.dir, f"server-{self.generation}.log"))
        if wait:
            self.wait_ready()
        return self.server

    def wait_ready(self, timeout: float = 20.0) -> None:
        end = time.time() + timeout
        anon = FabricClient(self.url, retries=0, timeout=2)
        while time.time() < end:
            if self.server is not None and not self.server.alive():
                raise AssertionError(f"server exited with {self.server.p.returncode}:\n{self.server.output()}")
            try:
                if anon.ready()["status"] == "ready":
                    return
            except FabricError:
                time.sleep(0.05)
        raise AssertionError("server did not become ready\n" + (self.server.output() if self.server else ""))

    def start_worker(self, worker_id: str = "w1", register: str = "tests.fault.acts:register", slots: int = 4,
                     env: dict[str, str] | None = None) -> Proc:
        if self._worker_token is None:
            self._worker_token = self.admin().create_token(["worker"], "fault-workers", tenant=self.tenant, platform=True)["token"]
        w = Proc(["worker", "--id", worker_id, "--register", register, "--slots", str(slots), "--poll-wait", "1"],
                 {"FABRIC_URL": self.url, "FABRIC_TOKEN": self._worker_token, "FAULT_LEDGER": self.ledger, **(env or {})},
                 os.path.join(self.dir, f"worker-{worker_id}-{len(self.workers)}.log"))
        self.workers[worker_id] = w
        return w

    def restart_server(self, chaos: str | None = None) -> Proc:
        if self.server is not None and self.server.alive():
            self.server.kill()
        return self.start_server(chaos)

    def stop_all(self) -> None:
        for w in self.workers.values():
            w.cleanup()
        if self.server is not None:
            self.server.cleanup()
        self.fx.close()

    # ---- clients ------------------------------------------------------------------------------
    def admin(self, **kw: Any) -> FabricClient:
        return FabricClient(self.url, self.admin_token, **{"retries": 0, **kw})

    def client(self, **kw: Any) -> FabricClient:
        if self._tenant_token is None:
            self._tenant_token = self.admin().create_token(["tenant_admin"], "fault-tenant", tenant=self.tenant, platform=True)["token"]
        return FabricClient(self.url, self._tenant_token, **{"retries": 0, **kw})

    # ---- waiting and verification ---------------------------------------------------------------------
    def wait_for(self, cond: Any, timeout: float = 60.0, what: str = "condition") -> None:
        end = time.time() + timeout
        last: Exception | None = None
        while time.time() < end:
            try:
                if cond():
                    return
            except FabricError as exc:  # the server may be mid-restart
                last = exc
            time.sleep(0.05)
        raise AssertionError(f"timed out after {timeout}s waiting for {what} (last error: {last})")

    def wait_closed(self, ids: list[str], timeout: float = 90.0) -> dict[str, dict[str, Any]]:
        c = self.client(timeout=5)
        out: dict[str, dict[str, Any]] = {}

        def done() -> bool:
            for i in ids:
                if i not in out:
                    d = c.describe(i)
                    if d["status"] != "running":
                        out[i] = d
            return len(out) == len(ids)

        self.wait_for(done, timeout, f"executions {ids} to close")
        return out

    def verify_offline(self) -> dict[str, int]:
        """Stop the server gracefully, open the database in this process, and check every invariant we can:
        the derived tables agree with the histories, SQLite is sound, and every history replays under its
        workflow code without divergence (deterministic replay)."""
        if self.server is not None and self.server.alive():
            assert self.server.terminate() == 0, self.server.output()
        db = Database(self.db)
        try:
            engine = Engine(db)
            from workflow_fabric.workflows import install
            install(engine, self.tenant)
            assert db.integrity_check() == []
            assert engine.check_integrity() == []
            replayed = 0
            for ex in db.query("SELECT tenant,id,workflow,version FROM executions"):
                res = engine.registry.resolve(ex["tenant"], ex["workflow"], ex["version"])
                ok, why = can_replay(res.fn, ex["id"], engine._load_events(ex["tenant"], ex["id"]))
                assert ok, f"{ex['id']} does not replay: {why}"
                replayed += 1
            return {"executions_replayed": replayed}
        finally:
            db.close()
