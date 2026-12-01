"""Helpers for tests that talk to a real server over a real socket."""
from __future__ import annotations

import http.client
import io
import json
import os
import tempfile
from typing import Any

from workflow_fabric.client import FabricClient
from workflow_fabric.clock import Clock
from workflow_fabric.server import auth
from workflow_fabric.server.app import App, JsonLog, ServerConfig


class ServerEnv:
    """An in-process server on an ephemeral port with an admin token and helpers."""

    def __init__(self, tmpdir: str | None = None, clock: Clock | None = None, **cfg: Any):
        self.dir = tmpdir or tempfile.mkdtemp(prefix="fabric-test-")
        _, self.admin_token, _ = auth.new_token()
        self.log_stream = io.StringIO()
        defaults: dict[str, Any] = dict(db_path=os.path.join(self.dir, "f.db"), port=0, admin_token=self.admin_token,
                                        tick_interval=0.05, backup_dir=os.path.join(self.dir, "backups"), shutdown_grace=5.0,
                                        synchronous="NORMAL")
        defaults.update(cfg)
        if defaults["backup_dir"]:
            os.makedirs(defaults["backup_dir"], exist_ok=True)
        self.cfg = ServerConfig(**defaults)
        self.app = App(self.cfg, clock=clock, log=JsonLog(self.log_stream)).start()
        self.url = self.app.url
        self.admin = FabricClient(self.url, self.admin_token, retries=0)
        self.engine = self.app.engine

    def tenant(self, name: str, roles: tuple[str, ...] = ("tenant_admin",), **kw: Any) -> FabricClient:
        """Create the tenant if needed and return a client with a fresh token of `roles`."""
        if not self.engine.db.one("SELECT 1 FROM tenants WHERE id=?", (name,)):
            self.admin.create_tenant(name, **kw)
        tok = self.admin.create_token(list(roles), f"{name}-{'-'.join(roles)}", tenant=name, platform=True)["token"]
        return FabricClient(self.url, tok, retries=0)

    def raw(self, method: str, path: str, body: Any = None, token: str | None = None, headers: dict[str, str] | None = None,
            raw_body: bytes | None = None) -> tuple[int, dict[str, str], Any]:
        c = http.client.HTTPConnection(self.app.host, self.app.port, timeout=10)
        h = {"Content-Type": "application/json"}
        if token:
            h["Authorization"] = f"Bearer {token}"
        h.update(headers or {})
        data = raw_body if raw_body is not None else (None if body is None else json.dumps(body).encode())
        try:
            c.request(method, path, data, h)
            r = c.getresponse()
            payload = r.read()
            hdrs = {k.lower(): v for k, v in r.getheaders()}
            parsed: Any = payload
            if hdrs.get("content-type", "").startswith("application/json") and payload:
                parsed = json.loads(payload)
            return r.status, hdrs, parsed
        finally:
            c.close()

    def logs(self) -> str:
        return self.log_stream.getvalue()

    def close(self) -> None:
        self.app.stop()
