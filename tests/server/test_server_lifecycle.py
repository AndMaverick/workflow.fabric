import http.client
import json
import os
import shutil
import socket
import subprocess
import threading
import time

import pytest

from tests.http_helpers import ServerEnv
from tests.server.test_api_flows import TWO_STEP, double, http_worker, wait_until
from workflow_fabric.client import FabricClient, Unreachable
from workflow_fabric.server import chaos
from workflow_fabric.server.app import App, JsonLog, ServerConfig
from workflow_fabric.store.db import Database


def test_ticker_advances_timers_without_anyone_calling_tick(tmp_path):
    env = ServerEnv(str(tmp_path))
    try:
        c = env.tenant("acme")
        c.put_definition({"name": "sleepy", "version": 1, "steps": [{"id": "t", "type": "timer", "duration": 0.3}], "output": "done"})
        t0 = time.monotonic()
        eid = c.start_execution("sleepy")["id"]
        d = c.wait(eid, timeout=5)
        assert d["status"] == "completed" and 0.25 <= time.monotonic() - t0 < 3
    finally:
        env.close()


def test_a_failing_tick_is_counted_and_the_ticker_keeps_going(server, monkeypatch):
    real, calls = server.engine.tick, []

    def flaky():
        calls.append(1)
        if len(calls) == 1:
            raise RuntimeError("boom")
        return real()

    monkeypatch.setattr(server.engine, "tick", flaky)
    wait_until(lambda: len(calls) >= 3, what="ticks to continue after a failure")
    assert server.engine.metrics.value("fabric_tick_failures_total") == 1
    assert '"msg":"tick failed"' in server.logs()


def test_readiness_flips_while_draining_and_when_the_ticker_stalls(server):
    assert server.app.readiness().status == 200
    server.app.last_tick -= 3600
    r = server.app.readiness()
    assert r.status == 503 and "ticker stalled" in r.payload["reasons"]
    server.app.last_tick += 3600
    server.app.draining = True
    assert server.app.readiness().payload["reasons"] == ["shutting down"]
    server.app.draining = False


def test_graceful_stop_wakes_long_polls_closes_idle_connections_and_releases_the_database(tmp_path):
    env = ServerEnv(str(tmp_path))
    try:
        c = env.tenant("acme")
        wk = FabricClient(env.url, env.admin.create_token(["worker"], "w", tenant="acme", platform=True)["token"], retries=0)
        wk.register_worker("w1", ["default"], [], 1)
        result = {}
        th = threading.Thread(target=lambda: result.update(tasks=wk.poll("w1", 1, wait=20)))
        th.start()
        idle = http.client.HTTPConnection(env.app.host, env.app.port)  # a keep-alive connection that just sits there
        idle.request("GET", "/healthz")
        idle.getresponse().read()
        time.sleep(0.2)
        t0 = time.monotonic()
        env.app.stop()
        th.join(5)
        assert not th.is_alive() and result["tasks"] == []
        assert time.monotonic() - t0 < 3.0  # neither the 20s poll nor the idle connection held shutdown
        Database(env.cfg.db_path).close()  # the exclusive lock is gone: another process could now open it
        with pytest.raises(Unreachable):
            c.list_executions()
    finally:
        env.app.stop()


def test_in_flight_request_completes_during_shutdown(tmp_path):
    env = ServerEnv(str(tmp_path))
    c = env.tenant("acme")
    wk = FabricClient(env.url, env.admin.create_token(["worker"], "w", tenant="acme", platform=True)["token"], retries=0)
    wk.register_worker("w1", ["default"], [], 1)
    started = threading.Event()
    box = {}

    def slow_poll():
        started.set()
        box["tasks"] = wk.poll("w1", 1, wait=1.0)

    th = threading.Thread(target=slow_poll)
    th.start()
    started.wait()
    time.sleep(0.1)
    env.app.stop()
    th.join(5)
    assert box["tasks"] == [] and c  # the request got a normal answer, not a reset


def test_connection_limit_rejects_with_503_and_recovers(tmp_path):
    env = ServerEnv(str(tmp_path), max_connections=2)
    try:
        held = [socket.create_connection((env.app.host, env.app.port)) for _ in range(2)]
        time.sleep(0.2)
        st, hdrs, body = env.raw("GET", "/healthz")
        assert st == 503 and body["error"]["code"] == "unavailable" and hdrs["retry-after"] == "1"
        held.pop().close()
        wait_until(lambda: env.raw("GET", "/healthz")[0] == 200, what="a slot to free up")
        held.pop().close()
    finally:
        env.close()


def test_slow_or_silent_clients_are_dropped_after_the_socket_timeout(tmp_path):
    env = ServerEnv(str(tmp_path), socket_timeout=0.5)
    try:
        s = socket.create_connection((env.app.host, env.app.port))
        s.sendall(b"POST /v1/executions HTTP/1.1\r\nHost: x\r\nContent-Le")  # never finishes the request
        s.settimeout(5)
        t0 = time.monotonic()
        assert s.recv(100) == b""  # server closed the connection
        assert time.monotonic() - t0 < 3
        s.close()
        assert env.raw("GET", "/healthz")[0] == 200
    finally:
        env.close()


def test_request_log_is_one_json_line_without_credentials_or_bodies(server):
    c = server.tenant("acme")
    secret_input = "SUPER-SECRET-INPUT-VALUE"
    c.put_definition({"name": "wf", "version": 1, "steps": [{"id": "a", "type": "activity", "activity": "x"}]})
    c.start_execution("wf", {"v": secret_input}, execution_id="log1")
    with pytest.raises(Exception):
        FabricClient(server.url, "fab_000000000000_" + "x" * 43).whoami()
    text = server.logs()
    lines = [json.loads(line) for line in text.splitlines()]
    reqs = [x for x in lines if x["msg"] == "request"]
    assert any(r["route"] == "/v1/executions" and r["method"] == "POST" and r["status"] == 201 and r["tenant"] == "acme" for r in reqs)
    assert all({"ts", "ms", "request_id", "status", "route"} <= set(r) for r in reqs)
    assert c.token not in text and server.admin_token not in text and secret_input not in text
    assert "x" * 43 not in text


def test_server_restart_on_the_same_database_keeps_executions_and_resumes_them(tmp_path):
    env = ServerEnv(str(tmp_path))
    c = env.tenant("acme")
    c.put_definition(TWO_STEP)
    c.start_execution("two", {"n": 3}, execution_id="persist")
    with http_worker(env, "acme", {"double": double}):
        wait_until(lambda: c.describe("persist")["status"] == "completed", what="completion")
    c.start_execution("two", {"n": 1}, execution_id="inflight")  # started but no worker yet
    admin_token, cfg = env.admin_token, env.cfg
    env.app.stop()
    app2 = App(cfg, log=JsonLog(open(os.devnull, "w"))).start()
    try:
        c2 = FabricClient(app2.url, c.token)
        assert c2.describe("persist")["result"] == 12
        assert c2.describe("inflight")["status"] == "running"
        env2 = type("E", (), {"url": app2.url, "admin": FabricClient(app2.url, admin_token)})
        with http_worker(env2, "acme", {"double": double}):
            assert c2.wait("inflight", timeout=10)["result"] == 4
        assert FabricClient(app2.url, admin_token).integrity()["problems"] == []
    finally:
        app2.stop()


@pytest.mark.skipif(shutil.which("openssl") is None, reason="openssl binary needed to mint a throwaway test certificate")
def test_tls_serves_https_and_rejects_plaintext_and_unverified_clients(tmp_path):
    cert, key = str(tmp_path / "c.pem"), str(tmp_path / "k.pem")
    subprocess.run(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-keyout", key, "-out", cert, "-days", "1",
                    "-subj", "/CN=localhost", "-addext", "subjectAltName=DNS:localhost,IP:127.0.0.1"], check=True, capture_output=True)
    env = ServerEnv(str(tmp_path), host="127.0.0.1", tls_cert=cert, tls_key=key)
    try:
        assert env.url.startswith("https://")
        good = FabricClient(env.url, env.admin_token, ca_file=cert)
        assert good.whoami()["roles"] == ["platform_admin"]
        with pytest.raises(Unreachable):
            FabricClient(env.url, env.admin_token, retries=0).whoami()  # system trust store does not know our CA
        s = socket.create_connection((env.app.host, env.app.port))
        s.sendall(b"GET /healthz HTTP/1.1\r\nHost: x\r\n\r\n")
        s.settimeout(3)
        try:
            data = s.recv(100)
        except OSError:
            data = b""
        assert b"200 OK" not in data  # plaintext on a TLS port gets nothing useful
        s.close()
    finally:
        env.close()


# ---- chaos hook (used by the process-kill tests) -------------------------------------------------------------

def test_chaos_spec_parsing_and_counting(monkeypatch):
    assert chaos.parse("after_lease:3, http_response:POST /v1/executions:2, after_start_event") == {
        "after_lease": 3, "http_response:POST /v1/executions": 2, "after_start_event": 1}
    for bad in ("x:0", ":2"):
        with pytest.raises(ValueError):
            chaos.parse(bad)
    kills = []
    monkeypatch.setattr(chaos.os, "kill", lambda pid, sig: kills.append((pid, sig)))
    hook = chaos.from_spec("p:3")
    for _ in range(5):
        hook("p")
        hook("other")
    assert len(kills) == 1 and kills[0][0] == os.getpid()


def test_chaos_is_inert_unless_configured(server):
    assert server.app.faults is None and server.engine.faults is None
