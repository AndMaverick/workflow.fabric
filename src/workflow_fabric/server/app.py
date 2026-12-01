"""The HTTP server: wiring, request dispatch, background ticker, graceful shutdown.

One process owns one database. `App` builds the engine and its services,
serves `/v1` on a bounded thread-per-connection server (standard library
only), advances time-driven state on a ticker thread, and on SIGTERM stops
accepting work, lets in-flight requests finish, then checkpoints and closes
the database.
"""

from __future__ import annotations

import importlib
import json
import os
import re
import signal
import socket
import ssl
import sys
import threading
import time
import traceback
import uuid
from dataclasses import dataclass
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import IO, Any, Callable

from ..clock import Clock, SystemClock
from ..engine.integration import Integration
from ..engine.schedules import Schedules
from ..engine.service import Engine, EngineConfig
from ..errors import FabricError, Forbidden, PayloadTooLarge, Unauthorized, ValidationFailed
from ..metrics import Metrics
from ..store.db import Database
from . import api, auth, chaos
from .http import (REQUEST_ID_RE, MethodNotAllowed, Request, Response, RouteNotFound, Router, TooManyRequests,
                   UnsupportedMediaType, parse_query)

BEARER_RE = re.compile(r"^[Bb]earer ([^\s]{1,512})$")
MAX_TARGET = 4096
MAX_DRAIN = 8 * 1024 * 1024


@dataclass
class ServerConfig:
    db_path: str
    host: str = "127.0.0.1"
    port: int = 8080
    synchronous: str = "FULL"
    max_body_bytes: int = 2_097_152
    tick_interval: float = 0.25
    max_connections: int = 256
    socket_timeout: float = 30.0
    auth_fail_limit: int = 30
    auth_fail_window: float = 60.0
    backup_dir: str | None = None
    admin_token: str | None = None
    tls_cert: str | None = None
    tls_key: str | None = None
    shutdown_grace: float = 30.0
    chaos_spec: str | None = None
    install_demo: str | None = None
    code_module: str | None = None
    engine: EngineConfig | None = None


class JsonLog:
    """One JSON object per line. Never receives credentials or request bodies."""

    def __init__(self, stream: IO[str] | None = None, level: str = "info"):
        self.stream = stream if stream is not None else sys.stderr
        self.rank = {"debug": 10, "info": 20, "warning": 30, "error": 40}.get(level, 20)
        self._lock = threading.Lock()

    def emit(self, level: str, msg: str, **fields: Any) -> None:
        if {"debug": 10, "info": 20, "warning": 30, "error": 40}[level] < self.rank:
            return
        line = json.dumps({"ts": round(time.time(), 3), "level": level, "msg": msg, **fields}, default=str, separators=(",", ":"))
        with self._lock:
            try:
                self.stream.write(line + "\n")
                self.stream.flush()
            except (OSError, ValueError):
                pass


class App:
    def __init__(self, cfg: ServerConfig, *, clock: Clock | None = None, log: JsonLog | None = None):
        self.cfg = cfg
        self.clock = clock or SystemClock()
        self.log = log or JsonLog()
        self.metrics = Metrics()
        self.faults: Callable[[str], None] | None = chaos.from_spec(cfg.chaos_spec) if cfg.chaos_spec else None
        self.db = Database(cfg.db_path, synchronous=cfg.synchronous)
        try:
            self.engine = Engine(self.db, self.clock, config=cfg.engine, metrics=self.metrics, faults=self.faults)
            self.schedules = Schedules(self.engine)
            self.integration = Integration(self.engine)
            self.tokens = auth.TokenStore(self.db, self.clock)
            self.limiter = auth.FailureLimiter(cfg.auth_fail_limit, cfg.auth_fail_window, self.clock)
            if cfg.admin_token:
                self.tokens.ensure_bootstrap(cfg.admin_token)
            self._load_extensions()
        except BaseException:
            self.db.close()
            raise
        self.router = Router()
        api.register(self.router, self)
        self.draining = False
        self.started_at = time.time()
        self.last_tick = time.monotonic()
        self._cv = threading.Condition()
        self._gen = 0
        self._stop_ticker = threading.Event()
        self._ticker: threading.Thread | None = None
        self._serve_thread: threading.Thread | None = None
        self._handlers: set[Any] = set()
        self._hlock = threading.Lock()
        self.httpd: _Server | None = None
        self._stopped = False
        m = self.metrics
        m.describe("fabric_http_requests_total", "HTTP requests by route and status")
        m.describe("fabric_http_request_seconds", "HTTP request duration")
        m.describe("fabric_tick_seconds", "Duration of one engine tick")
        m.describe("fabric_tick_failures_total", "Engine ticks that raised")
        m.describe("fabric_http_connections", "Open HTTP connections")
        m.collectors.append(self._collect)

    # ---- startup -----------------------------------------------------------------------
    def _load_extensions(self) -> None:
        if self.cfg.install_demo:
            from ..workflows import install
            t = self.cfg.install_demo
            if not self.db.one("SELECT 1 FROM tenants WHERE id=?", (t,)):
                self.engine.create_tenant(t)
            install(self.engine, t)
        if self.cfg.code_module:
            mod_name, _, fn_name = self.cfg.code_module.partition(":")
            getattr(importlib.import_module(mod_name), fn_name or "register")(self.engine)

    def start(self) -> "App":
        """Recover, bind, and serve in the background. Use `serve_forever` for a process."""
        rec = self.engine.recover()
        self.log.emit("info", "recovered", **rec)
        self.httpd = _Server((self.cfg.host, self.cfg.port), self)
        if self.cfg.tls_cert:
            ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            ctx.minimum_version = ssl.TLSVersion.TLSv1_2
            ctx.load_cert_chain(self.cfg.tls_cert, self.cfg.tls_key)
            self.httpd.socket = ctx.wrap_socket(self.httpd.socket, server_side=True, do_handshake_on_connect=False)
        self._ticker = threading.Thread(target=self._tick_loop, name="ticker", daemon=True)
        self._ticker.start()
        self._serve_thread = threading.Thread(target=self.httpd.serve_forever, kwargs={"poll_interval": 0.1}, name="http", daemon=True)
        self._serve_thread.start()
        self.log.emit("info", "listening", host=self.host, port=self.port, tls=bool(self.cfg.tls_cert))
        return self

    @property
    def host(self) -> str:
        assert self.httpd is not None
        return self.httpd.server_address[0]

    @property
    def port(self) -> int:
        assert self.httpd is not None
        return self.httpd.server_address[1]

    @property
    def url(self) -> str:
        return f"{'https' if self.cfg.tls_cert else 'http'}://{self.host}:{self.port}"

    def serve_forever(self) -> None:
        """Run until SIGTERM or SIGINT, then shut down gracefully. Call from the main thread."""
        done = threading.Event()
        for sig in (signal.SIGTERM, signal.SIGINT):
            signal.signal(sig, lambda *_: done.set())
        self.start()
        print(json.dumps({"event": "listening", "host": self.host, "port": self.port, "url": self.url}), flush=True)
        done.wait()
        self.log.emit("info", "shutdown requested")
        self.stop()

    # ---- background ticker --------------------------------------------------------------
    def _tick_loop(self) -> None:
        while not self._stop_ticker.wait(self.cfg.tick_interval):
            t0 = time.perf_counter()
            try:
                out = self.engine.tick()
                self.last_tick = time.monotonic()
                self.metrics.observe("fabric_tick_seconds", time.perf_counter() - t0)
                if any(out.values()):
                    self.notify()
            except Exception:  # noqa: BLE001 - a bad tick must not stop time from advancing
                self.metrics.inc("fabric_tick_failures_total")
                self.log.emit("error", "tick failed", trace=traceback.format_exc())

    # ---- long-poll wakeups -----------------------------------------------------------------
    def generation(self) -> int:
        with self._cv:
            return self._gen

    def notify(self) -> None:
        with self._cv:
            self._gen += 1
            self._cv.notify_all()

    def wait_for_work(self, gen: int, timeout: float) -> None:
        with self._cv:
            if self._gen == gen and not self.draining:
                self._cv.wait(timeout)

    # ---- probes and metrics --------------------------------------------------------------------
    def readiness(self) -> Response:
        reasons = []
        if self.draining:
            reasons.append("shutting down")
        try:
            version = self.db.schema_version()
        except Exception:  # noqa: BLE001
            version, _ = None, reasons.append("database unavailable")
        if time.monotonic() - self.last_tick > max(5.0, self.cfg.tick_interval * 20):
            reasons.append("ticker stalled")
        if reasons:
            return Response(503, {"status": "not_ready", "reasons": reasons})
        return Response(200, {"status": "ready", "schema_version": version, "uptime_seconds": round(time.time() - self.started_at, 1)})

    def _collect(self, m: Metrics) -> None:
        try:
            st = self.engine.stats()
        except Exception:  # noqa: BLE001
            return
        for k in ("running", "completed", "failed", "cancelled", "terminated", "timed_out"):
            m.gauge("fabric_executions", st["executions"].get(k, 0), status=k)
        for k in ("queued", "leased", "done", "failed", "cancelled"):
            m.gauge("fabric_tasks", st["tasks"].get(k, 0), state=k)
        m.gauge("fabric_database_bytes", os.path.getsize(self.cfg.db_path) if os.path.exists(self.cfg.db_path) else 0)
        with self._hlock:
            m.gauge("fabric_http_connections", len(self._handlers))
        m.describe("fabric_executions", "Executions by status")
        m.describe("fabric_tasks", "Activity tasks by state")
        m.describe("fabric_database_bytes", "Size of the database file")

    def render_metrics(self) -> str:
        return self.metrics.render()

    # ---- connection registry (for graceful shutdown) -------------------------------------------------
    def track(self, h: Any) -> None:
        with self._hlock:
            self._handlers.add(h)

    def untrack(self, h: Any) -> None:
        with self._hlock:
            self._handlers.discard(h)

    def _close_connections(self, idle_only: bool) -> int:
        with self._hlock:
            hs = [h for h in self._handlers if not (idle_only and h.busy)]
        for h in hs:
            try:
                h.connection.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
        return len(hs)

    # ---- shutdown -------------------------------------------------------------------------------------
    def stop(self) -> None:
        """Stop accepting, finish in-flight requests, stop the ticker, checkpoint and close the database."""
        if self._stopped:
            return
        self._stopped = True
        self.draining = True
        self.notify()
        if self.httpd is not None:
            self.httpd.shutdown()  # stops the accept loop
            self.httpd.socket.close()
            deadline = time.monotonic() + self.cfg.shutdown_grace
            while time.monotonic() < deadline:
                self._close_connections(idle_only=True)
                with self._hlock:
                    if not self._handlers:
                        break
                time.sleep(0.02)
            self._close_connections(idle_only=False)
            self.httpd.server_close()
        self._stop_ticker.set()
        if self._ticker is not None:
            self._ticker.join(10)
        self.db.close()
        self.log.emit("info", "stopped")

    # ---- request dispatch ----------------------------------------------------------------------------------
    def authenticate(self, req: Request) -> None:
        """Check the bearer token, the route's permission and resolve the tenant."""
        route = req.extra["route"]
        wait = self.limiter.blocked(req.remote)
        if wait:
            raise TooManyRequests("too many failed authentication attempts", wait)
        header = req.headers.get("authorization")
        m = BEARER_RE.match(header or "")
        try:
            req.principal = self.tokens.authenticate(m.group(1) if m else None)
        except Unauthorized:
            self.metrics.inc("fabric_auth_failures_total")
            if header is not None:  # guessing needs a credential to guess with; a client that sends none is only misconfigured
                self.limiter.fail(req.remote)
            raise
        p = req.principal
        if route.perm is not None and not p.can(route.perm):
            raise Forbidden("this token may not perform this operation")
        if route.scope == "tenant":
            asked = req.headers.get("x-fabric-tenant")
            if p.tenant is not None:
                if asked is not None and asked != p.tenant:
                    raise Forbidden("this token is bound to a different tenant")
                req.tenant = p.tenant
            elif p.is_platform:
                if not asked:
                    raise ValidationFailed("platform tokens must name a tenant in the X-Fabric-Tenant header")
                req.tenant = asked
            else:
                raise Forbidden("this token is not bound to a tenant")
        elif route.scope == "worker":
            req.tenant = p.tenant  # None: a shared worker serving every tenant

    def execute(self, req: Request) -> Response:
        route = req.extra["route"]
        if route.audit:
            with self.db.tx():
                result = route.fn(req, self)
                self.tokens.audit(tenant=req.tenant, actor=req.principal.token_id, action=route.audit,
                                  target=req.extra.get("audit_target") or req.params.get("id") or req.params.get("name"),
                                  request_id=req.request_id)
        else:
            result = route.fn(req, self)
        if isinstance(result, Response):
            resp = result
        elif isinstance(result, tuple):
            resp = Response(result[0], result[1])
        else:
            resp = Response(200, result)
        if route.wakes and req.method != "GET":
            self.notify()
        return resp


class _Server(ThreadingHTTPServer):
    daemon_threads = False
    allow_reuse_address = True
    request_queue_size = 256

    def __init__(self, addr: tuple[str, int], app: App):
        self.app = app
        self._slots = threading.BoundedSemaphore(app.cfg.max_connections)
        super().__init__(addr, _make_handler(app))

    def process_request(self, request: Any, client_address: Any) -> None:
        if not self._slots.acquire(blocking=False):
            try:
                request.settimeout(1)
                body = b'{"error":{"code":"unavailable","message":"server is at its connection limit"}}'
                request.sendall(b"HTTP/1.1 503 Service Unavailable\r\nContent-Type: application/json\r\nConnection: close\r\n"
                                b"Retry-After: 1\r\nContent-Length: " + str(len(body)).encode() + b"\r\n\r\n" + body)
            except OSError:
                pass
            self.app.metrics.inc("fabric_http_connection_rejections_total")
            self.shutdown_request(request)
            return
        try:
            super().process_request(request, client_address)
        except BaseException:
            self._slots.release()
            raise

    def process_request_thread(self, request: Any, client_address: Any) -> None:
        try:
            super().process_request_thread(request, client_address)
        finally:
            self._slots.release()

    def handle_error(self, request: Any, client_address: Any) -> None:
        exc = sys.exc_info()[1]
        if isinstance(exc, (ConnectionError, TimeoutError, ssl.SSLError, BrokenPipeError)):
            return  # peers disconnect; that is not a server fault
        self.app.log.emit("error", "unhandled connection error", trace=traceback.format_exc())


def _make_handler(app: App) -> type[BaseHTTPRequestHandler]:
    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"
        timeout = app.cfg.socket_timeout
        busy = False
        drain = 0  # unread body bytes of a rejected oversized request

        def version_string(self) -> str:
            return "workflow-fabric"

        def setup(self) -> None:
            super().setup()
            try:  # headers and body are separate writes; without this Nagle plus delayed ACK adds about 40 ms to every reply
                self.connection.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            except OSError:
                pass
            app.track(self)

        def finish(self) -> None:
            app.untrack(self)
            try:
                super().finish()
            except (OSError, ssl.SSLError):
                pass

        def log_message(self, format: str, *args: Any) -> None:  # noqa: A002 - the base class logs to stderr as text
            return

        def log_error(self, format: str, *args: Any) -> None:  # noqa: A002
            return

        def send_error(self, code: int, message: str | None = None, explain: str | None = None) -> None:
            body = json.dumps({"error": {"code": "bad_request" if code < 500 else "unsupported", "message": message or "bad request"}}).encode()
            self.close_connection = True
            self._write(code, body, "application/json", {}, rid=None)

        # every verb goes through one path; unknown verbs get the base class's 501 via send_error
        def do_GET(self) -> None: self._serve()
        def do_POST(self) -> None: self._serve()
        def do_PUT(self) -> None: self._serve()
        def do_PATCH(self) -> None: self._serve()
        def do_DELETE(self) -> None: self._serve()

        # ---- one request -----------------------------------------------------------------
        def _serve(self) -> None:
            self.busy = True
            t0 = time.perf_counter()
            rid = self.headers.get("x-request-id", "")
            rid = rid if REQUEST_ID_RE.match(rid) else uuid.uuid4().hex
            req: Request | None = None
            label, status, who = "unmatched", 500, None
            try:
                target = self.requestline.split()[1]  # the stdlib collapses leading slashes in `self.path`; routes get the original
                if len(target) > MAX_TARGET or not target.startswith("/"):
                    raise RouteNotFound("no such endpoint")
                raw_path, _, qs = target.partition("?")
                route, params = app.router.match(self.command, raw_path)
                label = route.pattern
                req = Request(self.command, raw_path, params, {}, {k.lower(): v for k, v in self.headers.items()}, b"",
                              self.client_address[0], rid, extra={"route": route})
                if route.scope != "public":
                    app.authenticate(req)
                    who = req.principal.token_id
                req.query = parse_query(qs)
                req.body = self._read_body(route)
                if app.faults:
                    app.faults("http_after_request_read")
                resp = app.execute(req)
            except FabricError as exc:
                resp = self._error(exc, rid)
            except Exception:  # noqa: BLE001
                app.log.emit("error", "unhandled error", request_id=rid, route=label, trace=traceback.format_exc())
                resp = Response(500, {"error": {"code": "internal", "message": "internal error", "request_id": rid}})
                self.close_connection = True
            status = resp.status
            if app.draining:
                self.close_connection = True
            if app.faults and label != "unmatched":
                app.faults(f"http_response:{self.command} {label}")
            try:
                self._respond(resp, rid)
                if self.drain:
                    self._drain_body()
            finally:
                dur = time.perf_counter() - t0
                app.metrics.inc("fabric_http_requests_total", method=self.command, route=label, status=str(status))
                app.metrics.observe("fabric_http_request_seconds", dur, route=label)
                app.log.emit("info", "request", method=self.command, route=label, status=status, ms=round(dur * 1000, 2),
                             request_id=rid, tenant=req.tenant if req else None, token=who, remote=self.client_address[0])
                self.busy = False

        def _read_body(self, route: Any) -> bytes:
            if "transfer-encoding" in self.headers:
                self.close_connection = True
                raise ValidationFailed("chunked request bodies are not supported; send Content-Length")
            lengths = set(self.headers.get_all("content-length") or [])
            if len(lengths) > 1:  # conflicting lengths are a request-smuggling signal: refuse and drop the connection
                self.close_connection = True
                raise ValidationFailed("conflicting Content-Length headers")
            raw = next(iter(lengths), None)
            if raw is None:
                return b""
            if not raw.isdigit() or len(raw) > 10:
                self.close_connection = True
                raise ValidationFailed("invalid Content-Length")
            n = int(raw)
            limit = route.max_body or app.cfg.max_body_bytes
            if n > limit:
                self.close_connection = True
                self.drain = n
                raise PayloadTooLarge(f"request body of {n} bytes exceeds the limit of {limit}")
            body = self.rfile.read(n) if n else b""
            if len(body) != n:
                self.close_connection = True
                raise ValidationFailed("request body shorter than Content-Length")
            if body and not route.raw_body:
                ctype = self.headers.get("content-type", "").split(";")[0].strip().lower()
                if ctype != "application/json":
                    raise UnsupportedMediaType("Content-Type must be application/json")
            return body

        def _drain_body(self) -> None:
            """Read (and discard) what an oversized request is still sending, so the client can read our 413
            instead of seeing a reset. Bounded: a client sending more than the cap just gets disconnected."""
            left = min(self.drain, MAX_DRAIN)
            self.drain = 0
            try:
                while left > 0:
                    chunk = self.rfile.read(min(65536, left))
                    if not chunk:
                        break
                    left -= len(chunk)
            except (OSError, ssl.SSLError):
                pass

        def _error(self, exc: FabricError, rid: str) -> Response:
            body = {"error": {**exc.to_dict(), "request_id": rid}}
            headers: dict[str, str] = {}
            if isinstance(exc, MethodNotAllowed):
                headers["Allow"] = ", ".join(exc.allowed)
            if isinstance(exc, TooManyRequests):
                headers["Retry-After"] = str(max(1, int(exc.retry_after + 0.999)))
            if isinstance(exc, Unauthorized):
                headers["WWW-Authenticate"] = 'Bearer realm="workflow-fabric"'
            if exc.status == 401 or exc.status == 429:
                self.close_connection = True  # an unauthenticated peer's unread body must not desync the stream
            return Response(exc.status, body, headers)

        def _respond(self, resp: Response, rid: str) -> None:
            if resp.raw is not None:
                body = resp.raw
            else:
                body = json.dumps(resp.payload, separators=(",", ":"), ensure_ascii=True, allow_nan=False).encode()
            self._write(resp.status, body, resp.content_type, resp.headers, rid)

        def _write(self, status: int, body: bytes, ctype: str, headers: dict[str, str], rid: str | None) -> None:
            try:
                self.send_response(status)
                self.send_header("Content-Type", ctype)
                self.send_header("Content-Length", str(len(body)))
                self.send_header("Cache-Control", "no-store")
                self.send_header("X-Content-Type-Options", "nosniff")
                if rid:
                    self.send_header("X-Request-Id", rid)
                for k, v in headers.items():
                    self.send_header(k, v)
                if self.close_connection:
                    self.send_header("Connection", "close")
                self.end_headers()
                if self.command != "HEAD":
                    self.wfile.write(body)
                self.wfile.flush()
            except (OSError, ssl.SSLError):
                self.close_connection = True

    return Handler
