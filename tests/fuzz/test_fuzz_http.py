"""Fuzz the live server: arbitrary bodies on every route, and arbitrary bytes on the socket."""
import socket

import pytest
from hypothesis import HealthCheck, given, settings, strategies as st

from tests.fuzz.test_fuzz_core import json_values
from tests.http_helpers import ServerEnv

SETTINGS = settings(max_examples=250, deadline=None, suppress_health_check=[HealthCheck.too_slow, HealthCheck.data_too_large,
                                                                             HealthCheck.function_scoped_fixture])


@pytest.fixture(scope="module")
def fuzz_server(tmp_path_factory):
    env = ServerEnv(str(tmp_path_factory.mktemp("fuzz")))
    c = env.tenant("acme")
    c.put_definition({"name": "wf", "version": 1, "steps": [{"id": "a", "type": "activity", "activity": "x"}]})
    c.start_execution("wf", execution_id="x")
    tokens = {
        "tenant_admin": c.token,
        "worker": env.admin.create_token(["worker"], "fw", tenant="acme", platform=True)["token"],
        "platform": env.admin_token,
    }
    yield env, tokens
    env.close()


def body_strategy():
    base = json_values
    keyed = st.dictionaries(st.sampled_from(["id", "name", "workflow", "input", "version", "execution_id", "task_queue", "priority", "timeout", "roles",
                                             "ttl", "quotas", "weight", "action", "secret", "cron", "every", "overlap", "decision", "comment", "status",
                                             "queues", "capabilities", "slots", "max_tasks", "wait", "worker_id", "attempt", "result", "error",
                                             "cancelled", "to_version", "dry_run", "old", "new", "event_type", "filter", "type", "data", "max_concurrent",
                                             "reason", "payload", "dedupe_id", "disabled", "steps", "tenant"]), json_values, max_size=6)
    return keyed | base


PATH_VALUES = st.sampled_from(["x", "wf", "1", "default", "acme", "w", "0", "a/b", "%00", "' OR 1=1", "x" * 300, "../x", "💥"])


@SETTINGS
@given(st.data())
def test_no_route_returns_a_server_error_for_any_body(fuzz_server, data):
    env, tokens = fuzz_server
    routes = [r for r in env.app.router.routes if r.scope != "public" and r.pattern != "/v1/admin/backup"]
    r = data.draw(st.sampled_from(routes))
    who = data.draw(st.sampled_from(sorted(tokens)))
    path = r.pattern
    from urllib.parse import quote
    for part in r.segs:
        if part.startswith("{"):
            path = path.replace(part, quote(data.draw(PATH_VALUES), safe=""))
    body = data.draw(body_strategy()) if r.method in ("POST", "PUT", "PATCH") else None
    headers = {"X-Fabric-Tenant": "acme"} if who == "platform" else {}
    st_code, hdrs, resp = env.raw(r.method, path, body, token=tokens[who], headers=headers)
    assert st_code < 500, (r.method, path, who, body, st_code, resp)
    assert "x-request-id" in hdrs
    if st_code >= 400:
        assert resp["error"]["code"] and resp["error"]["request_id"]


@SETTINGS
@given(st.binary(max_size=2000))
def test_arbitrary_bytes_on_the_socket_never_kill_or_wedge_the_server(fuzz_server, blob):
    env, _ = fuzz_server
    s = socket.create_connection((env.app.host, env.app.port), timeout=2)
    try:
        s.sendall(blob)
        s.shutdown(socket.SHUT_WR)
        try:
            while s.recv(65536):
                pass
        except OSError:
            pass
    finally:
        s.close()
    assert env.raw("GET", "/healthz")[0] == 200


@SETTINGS
@given(st.data())
def test_byte_level_mutations_of_a_valid_request_are_survived(fuzz_server, data):
    env, tokens = fuzz_server
    valid = (f"POST /v1/executions HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer {tokens['tenant_admin']}\r\nContent-Type: application/json\r\n"
             f"Content-Length: 41\r\n\r\n" + '{"workflow":"wf","execution_id":"fuzz-%d"}' % 1).encode()
    b = bytearray(valid)
    for _ in range(data.draw(st.integers(1, 6))):
        i = data.draw(st.integers(0, len(b) - 1))
        op = data.draw(st.sampled_from(["flip", "del", "ins", "dupline"]))
        if op == "flip":
            b[i] = data.draw(st.integers(0, 255))
        elif op == "del":
            del b[i]
        elif op == "ins":
            b[i:i] = bytes([data.draw(st.integers(0, 255))])
        else:
            b[i:i] = bytes(b[max(0, i - 20):i])
    s = socket.create_connection((env.app.host, env.app.port), timeout=2)
    try:
        s.sendall(bytes(b))
        s.shutdown(socket.SHUT_WR)
        out = b""
        try:
            while chunk := s.recv(65536):
                out += chunk
        except OSError:
            pass
    finally:
        s.close()
    assert not out.startswith(b"HTTP/1.1 500")
    assert env.raw("GET", "/healthz")[0] == 200
