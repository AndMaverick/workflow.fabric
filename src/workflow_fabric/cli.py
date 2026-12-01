"""`fabric`: run the server and a worker, and operate a running server from the shell.

Connection settings come from `--url`, `--token-file` and `--tenant`, or from
the environment: `FABRIC_URL`, `FABRIC_TOKEN`, `FABRIC_TENANT`. Prefer the
environment or a token file over `--token`: command lines are visible to other
local users. Every command prints JSON on stdout. Failures print a JSON error on
stderr and exit 1; usage mistakes exit 2.
"""

from __future__ import annotations

import argparse
import importlib
import json
import os
import signal
import sys
import threading
from typing import Any, Callable

from .client import FabricClient
from .errors import FabricError

DEFAULT_URL = "http://127.0.0.1:8080"


def _json_arg(text: str | None) -> Any:
    """A JSON value given inline, or `@path` to read it from a file, or `-` for stdin."""
    if text is None:
        return None
    if text == "-":
        text = sys.stdin.read()
    elif text.startswith("@"):
        with open(text[1:], encoding="utf-8") as f:
            text = f.read()
    try:
        return json.loads(text)
    except ValueError as exc:
        raise SystemExit(f"fabric: invalid JSON: {exc}") from None


def _out(value: Any) -> None:
    print(json.dumps(value, indent=2, sort_keys=False))


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="fabric", description="workflow.fabric server, worker and operator CLI")
    p.add_argument("--url", default=os.environ.get("FABRIC_URL", DEFAULT_URL))
    p.add_argument("--token", default=None, help="API token (prefer FABRIC_TOKEN or --token-file)")
    p.add_argument("--token-file", default=None)
    p.add_argument("--tenant", default=os.environ.get("FABRIC_TENANT"), help="tenant to act in (platform tokens)")
    p.add_argument("--ca-file", default=None, help="CA bundle for https servers")
    sub = p.add_subparsers(dest="cmd", required=True)

    def add(name: str, *args: str, help: str = "", parent: Any = sub) -> argparse.ArgumentParser:
        sp = parent.add_parser(name, help=help)
        for a in args:
            sp.add_argument(a)
        return sp

    s = add("serve", help="run the server")
    s.add_argument("--db", required=True)
    s.add_argument("--host", default="127.0.0.1")
    s.add_argument("--port", type=int, default=8080)
    s.add_argument("--backup-dir")
    s.add_argument("--tls-cert")
    s.add_argument("--tls-key")
    s.add_argument("--install-demo", metavar="TENANT", help="create TENANT if needed and install the bundled workflows")
    s.add_argument("--code-module", metavar="MODULE:FUNC", help="trusted module whose FUNC(engine) registers code workflows")
    s.add_argument("--tick-interval", type=float, default=0.25)
    s.add_argument("--max-connections", type=int, default=256)
    s.add_argument("--synchronous", default="FULL", choices=["FULL", "EXTRA", "NORMAL", "OFF"])
    s.add_argument("--shutdown-grace", type=float, default=30.0)
    s.add_argument("--log-level", default="info", choices=["debug", "info", "warning", "error"])
    s.add_argument("--chaos", default=os.environ.get("FABRIC_CHAOS"), metavar="SPEC",
                   help="TESTING ONLY: kill this process at fault points, e.g. after_activity_completed:3")

    i = add("init", help="create a database and print a platform admin token (shown once)")
    i.add_argument("--db", required=True)
    add("token-generate", help="print a new random token for FABRIC_ADMIN_TOKEN (nothing is stored)")

    w = add("worker", help="run a worker process")
    w.add_argument("--id", required=True)
    w.add_argument("--queue", action="append", dest="queues")
    w.add_argument("--capability", action="append", dest="capabilities")
    w.add_argument("--slots", type=int, default=4)
    w.add_argument("--poll-wait", type=float, default=5.0)
    w.add_argument("--register", metavar="MODULE:FUNC", help="FUNC(worker) registers activity handlers")
    w.add_argument("--demo-effects", metavar="PATH", help="register the bundled business activities over a simulated-services ledger at PATH")

    t = add("tenant", help="tenant administration (platform token)")
    ts = t.add_subparsers(dest="sub", required=True)
    tc = add("create", "id", parent=ts)
    tc.add_argument("--name")
    tc.add_argument("--weight", type=float, default=1.0)
    tc.add_argument("--quotas", help="JSON object")
    add("list", parent=ts)
    tu = add("update", "id", parent=ts)
    tu.add_argument("--weight", type=float)
    tu.add_argument("--quotas")
    tu.add_argument("--disable", action="store_true")
    tu.add_argument("--enable", action="store_true")

    k = add("token", help="API tokens")
    ks = k.add_subparsers(dest="sub", required=True)
    kc = add("create", parent=ks)
    kc.add_argument("--name", required=True)
    kc.add_argument("--role", action="append", required=True, dest="roles")
    kc.add_argument("--for-tenant", dest="for_tenant", help="bind to this tenant (platform tokens only)")
    kc.add_argument("--ttl", type=float)
    kc.add_argument("--platform", action="store_true", help="use the platform endpoint")
    kl = add("list", parent=ks)
    kl.add_argument("--platform", action="store_true")
    kr = add("revoke", "id", parent=ks)
    kr.add_argument("--platform", action="store_true")

    d = add("definition", help="workflow definitions")
    ds = d.add_subparsers(dest="sub", required=True)
    add("put", "file", parent=ds)
    add("validate", "file", parent=ds)
    add("list", parent=ds)
    dg = add("get", "name", parent=ds)
    dg.add_argument("--version", type=int)
    add("status", "name", "version", "status", parent=ds)
    add("compare", "old", "new", parent=ds)

    st = add("start", "workflow", help="start an execution")
    st.add_argument("--input")
    st.add_argument("--id", dest="execution_id")
    st.add_argument("--version", type=int)
    st.add_argument("--queue", default="default")
    st.add_argument("--priority", type=int, default=0)
    st.add_argument("--timeout", type=float)
    st.add_argument("--wait", type=float, metavar="SECONDS", help="wait for the execution to close")
    ls = add("ls", help="list executions")
    ls.add_argument("--status")
    ls.add_argument("--workflow")
    ls.add_argument("--limit", type=int, default=50)
    ls.add_argument("--cursor")
    add("describe", "id")
    h = add("history", "id")
    h.add_argument("--after", type=int, default=0)
    sg = add("signal", "id", "name")
    sg.add_argument("--payload")
    sg.add_argument("--dedupe-id")
    for name in ("cancel", "terminate"):
        sp = add(name, "id")
        sp.add_argument("--reason", default="")
    for name in ("pause", "resume", "redecide"):
        add(name, "id")
    mg = add("migrate", "id", "version")
    mg.add_argument("--dry-run", action="store_true")

    ap = add("approvals", help="manual approvals")
    aps = ap.add_subparsers(dest="sub", required=True)
    add("list", parent=aps)
    for name in ("approve", "reject"):
        a = add(name, "execution", "step", parent=aps)
        a.add_argument("--comment")

    sc = add("schedule", help="cron and interval schedules")
    scs = sc.add_subparsers(dest="sub", required=True)
    scc = add("create", "id", "workflow", parent=scs)
    scc.add_argument("--cron")
    scc.add_argument("--every", type=float)
    scc.add_argument("--input")
    scc.add_argument("--overlap", default="skip", choices=["skip", "allow"])
    add("list", parent=scs)
    for name in ("pause", "resume", "rm"):
        add(name, "id", parent=scs)

    wh = add("webhook", help="webhook endpoints")
    whs = wh.add_subparsers(dest="sub", required=True)
    whc = add("create", "id", parent=whs)
    whc.add_argument("--action", required=True, help="JSON action, or @file")
    whc.add_argument("--secret")
    add("list", parent=whs)
    for name in ("rm", "rotate"):
        add(name, "id", parent=whs)

    tr = add("trigger", help="event triggers")
    trs = tr.add_subparsers(dest="sub", required=True)
    trc = add("create", "id", "event_type", "workflow", parent=trs)
    trc.add_argument("--input")
    trc.add_argument("--filter")
    add("list", parent=trs)
    add("rm", "id", parent=trs)
    ev = add("event", help="publish an event to triggers")
    ev.add_argument("id")
    ev.add_argument("type")
    ev.add_argument("--data")

    add("queues", help="queue depth")
    q = add("queue", help="pause or resume a task queue")
    qs = q.add_subparsers(dest="sub", required=True)
    for name in ("pause", "resume"):
        add(name, "queue", parent=qs)
    lm = add("limit", help="concurrency limits")
    lms = lm.add_subparsers(dest="sub", required=True)
    add("set", "key", "max", parent=lms)
    add("clear", "key", parent=lms)
    add("workers", help="registered workers")

    o = add("ops", help="operations")
    os_ = o.add_subparsers(dest="sub", required=True)
    for name in ("health", "ready", "metrics", "integrity", "stats", "whoami"):
        add(name, parent=os_)
    ob = add("backup", "name", parent=os_)
    oa = add("audit", parent=os_)
    oa.add_argument("--limit", type=int, default=100)
    oa.add_argument("--platform", action="store_true")
    return p


# ---- commands that need no server --------------------------------------------------------------

def cmd_serve(a: argparse.Namespace) -> int:
    from .server.app import App, JsonLog, ServerConfig
    cfg = ServerConfig(
        db_path=a.db, host=a.host, port=a.port, synchronous=a.synchronous, tick_interval=a.tick_interval,
        max_connections=a.max_connections, backup_dir=a.backup_dir, tls_cert=a.tls_cert, tls_key=a.tls_key,
        admin_token=os.environ.get("FABRIC_ADMIN_TOKEN") or None, shutdown_grace=a.shutdown_grace, chaos_spec=a.chaos,
        install_demo=a.install_demo, code_module=a.code_module)
    if bool(cfg.tls_cert) != bool(cfg.tls_key):
        raise SystemExit("fabric: --tls-cert and --tls-key go together")
    App(cfg, log=JsonLog(level=a.log_level)).serve_forever()
    return 0


def cmd_init(a: argparse.Namespace) -> int:
    from .clock import SystemClock
    from .server.auth import TokenStore
    from .store.db import Database
    db = Database(a.db)
    try:
        store = TokenStore(db, SystemClock())
        if any("platform_admin" in t["roles"] for t in store.list(None)):
            print("fabric: this database already has a platform admin token; create more through the API", file=sys.stderr)
            return 1
        _out(store.create(tenant=None, roles=["platform_admin"], name="initial admin"))
    finally:
        db.close()
    return 0


def cmd_token_generate(a: argparse.Namespace) -> int:
    from .server.auth import new_token
    print(new_token()[1])
    return 0


def cmd_worker(a: argparse.Namespace, client: FabricClient) -> int:
    from .worker.sdk import Worker
    client.poll_wait = a.poll_wait
    w = Worker(client, a.id, a.queues or ["default"], a.capabilities or [], a.slots, poll_interval=0.2)
    if a.demo_effects:
        from .sim.services import Effects
        from .workflows.activities import register_business_activities
        register_business_activities(w, Effects(a.demo_effects))
    if a.register:
        mod, _, fn = a.register.partition(":")
        getattr(importlib.import_module(mod), fn or "register")(w)
    if not w.handlers:
        raise SystemExit("fabric: no activity handlers registered (use --register or --demo-effects)")
    done = threading.Event()
    for sig in (signal.SIGTERM, signal.SIGINT):
        signal.signal(sig, lambda *_: done.set())
    w.start()
    print(json.dumps({"event": "worker started", "id": a.id, "activities": sorted(w.handlers)}), flush=True)
    done.wait()
    w.stop(graceful=True)
    return 0


# ---- commands against a server -------------------------------------------------------------------

def _wait(c: FabricClient, out: dict[str, Any], seconds: float | None) -> Any:
    return c.wait(out["id"], timeout=seconds) if seconds else out


def run(a: argparse.Namespace, c: FabricClient) -> Any:
    cmd, sub = a.cmd, getattr(a, "sub", None)
    table: dict[tuple[str, str | None], Callable[[], Any]] = {
        ("tenant", "create"): lambda: c.create_tenant(a.id, a.name, a.weight, _json_arg(a.quotas)),
        ("tenant", "list"): c.list_tenants,
        ("tenant", "update"): lambda: c.update_tenant(a.id, **{k: v for k, v in (
            ("weight", a.weight), ("quotas", _json_arg(a.quotas)),
            ("disabled", True if a.disable else False if a.enable else None)) if v is not None}),
        ("token", "create"): lambda: c.create_token(a.roles, a.name, tenant=a.for_tenant, ttl=a.ttl, platform=a.platform),
        ("token", "list"): lambda: c.list_tokens(a.platform),
        ("token", "revoke"): lambda: c.revoke_token(a.id, a.platform) or {"revoked": True},
        ("definition", "put"): lambda: c.put_definition(_json_arg("@" + a.file)),
        ("definition", "validate"): lambda: c.validate_definition(_json_arg("@" + a.file)),
        ("definition", "list"): c.list_definitions,
        ("definition", "get"): lambda: c.get_definition(a.name, a.version),
        ("definition", "status"): lambda: c.set_definition_status(a.name, int(a.version), a.status) or {"updated": True},
        ("definition", "compare"): lambda: c.compare_definitions(_json_arg("@" + a.old), _json_arg("@" + a.new)),
        ("start", None): lambda: _wait(c, c.start_execution(a.workflow, _json_arg(a.input), version=a.version, execution_id=a.execution_id,
                                                            task_queue=a.queue, priority=a.priority, timeout=a.timeout), a.wait),
        ("ls", None): lambda: c.list_executions(status=a.status, workflow=a.workflow, limit=a.limit, cursor=a.cursor),
        ("describe", None): lambda: c.describe(a.id),
        ("history", None): lambda: c.history(a.id, a.after),
        ("signal", None): lambda: c.signal(a.id, a.name, _json_arg(a.payload), a.dedupe_id),
        ("cancel", None): lambda: c.cancel(a.id, a.reason),
        ("terminate", None): lambda: c.terminate(a.id, a.reason),
        ("pause", None): lambda: c.pause(a.id),
        ("resume", None): lambda: c.resume(a.id),
        ("redecide", None): lambda: c.redecide(a.id),
        ("migrate", None): lambda: c.migrate(a.id, int(a.version), a.dry_run),
        ("approvals", "list"): c.list_approvals,
        ("approvals", "approve"): lambda: c.decide_approval(a.execution, a.step, "approved", a.comment),
        ("approvals", "reject"): lambda: c.decide_approval(a.execution, a.step, "rejected", a.comment),
        ("schedule", "create"): lambda: c.create_schedule(a.id, a.workflow, _json_arg(a.input), cron=a.cron, every=a.every, overlap=a.overlap),
        ("schedule", "list"): c.list_schedules,
        ("schedule", "pause"): lambda: c.pause_schedule(a.id),
        ("schedule", "resume"): lambda: c.resume_schedule(a.id),
        ("schedule", "rm"): lambda: c.delete_schedule(a.id) or {"deleted": True},
        ("webhook", "create"): lambda: c.create_webhook(a.id, _json_arg(a.action), a.secret),
        ("webhook", "list"): c.list_webhooks,
        ("webhook", "rm"): lambda: c.delete_webhook(a.id) or {"deleted": True},
        ("webhook", "rotate"): lambda: c.rotate_webhook_secret(a.id),
        ("trigger", "create"): lambda: c.create_trigger(a.id, a.event_type, a.workflow, _json_arg(a.input), filter=a.filter),
        ("trigger", "list"): c.list_triggers,
        ("trigger", "rm"): lambda: c.delete_trigger(a.id) or {"deleted": True},
        ("event", None): lambda: c.publish_event(a.id, a.type, _json_arg(a.data)),
        ("queues", None): c.queue_stats,
        ("queue", "pause"): lambda: c.pause_queue(a.queue) or {"paused": True},
        ("queue", "resume"): lambda: c.resume_queue(a.queue) or {"paused": False},
        ("limit", "set"): lambda: c.set_concurrency_limit(a.key, int(a.max)) or {"updated": True},
        ("limit", "clear"): lambda: c.set_concurrency_limit(a.key, None) or {"deleted": True},
        ("workers", None): c.list_workers,
        ("ops", "health"): c.health,
        ("ops", "ready"): c.ready,
        ("ops", "integrity"): c.integrity,
        ("ops", "stats"): c.stats,
        ("ops", "whoami"): c.whoami,
        ("ops", "backup"): lambda: c.backup(a.name),
        ("ops", "audit"): lambda: c.audit_log(a.limit, platform=a.platform),
    }
    if (cmd, sub) == ("ops", "metrics"):
        sys.stdout.write(c.metrics())
        return None
    return table[(cmd, sub)]()


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    a = parser.parse_args(argv)
    try:
        if a.cmd == "serve":
            return cmd_serve(a)
        if a.cmd == "init":
            return cmd_init(a)
        if a.cmd == "token-generate":
            return cmd_token_generate(a)
        token = a.token or os.environ.get("FABRIC_TOKEN")
        if a.token_file:
            with open(a.token_file, encoding="utf-8") as f:
                token = f.read().strip()
        client = FabricClient(a.url, token, a.tenant, ca_file=a.ca_file)
        if a.cmd == "worker":
            return cmd_worker(a, client)
        out = run(a, client)
        if out is not None:
            _out(out)
        return 0
    except FabricError as exc:
        print(json.dumps({"error": exc.to_dict()}), file=sys.stderr)
        return 1
    except (OSError, ValueError) as exc:
        print(json.dumps({"error": {"code": "cli_error", "message": str(exc)}}), file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
