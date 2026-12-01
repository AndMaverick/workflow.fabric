"""The `fabric` command line, run in process against a live server."""
import json
import os

import pytest

from tests.helpers import activity_def
from workflow_fabric import cli


@pytest.fixture
def run(server, capsys, monkeypatch):
    for k in ("FABRIC_URL", "FABRIC_TOKEN", "FABRIC_TENANT"):
        monkeypatch.delenv(k, raising=False)

    def call(*argv, token=None, tenant=None, expect=0):
        args = ["--url", server.url]
        if token != "none":
            args += ["--token", token or server.admin_token]
        if tenant:
            args += ["--tenant", tenant]
        code = cli.main([*args, *map(str, argv)])
        out = capsys.readouterr()
        assert code == expect, (argv, out.out, out.err)
        text = out.out if expect == 0 else out.err
        try:
            return json.loads(text)
        except ValueError:
            return text
    call.server = server
    return call


def test_tenant_token_definition_start_and_inspect_flow(run, tmp_path):
    assert run("tenant", "create", "acme", "--weight", "2", "--quotas", '{"max_running_executions": 50}')["quotas"]["max_running_executions"] == 50
    assert run("tenant", "update", "acme", "--weight", "3")["weight"] == 3
    assert run("tenant", "update", "acme", "--disable")["disabled"] is True
    assert run("tenant", "update", "acme", "--enable")["disabled"] is False
    assert [t["id"] for t in run("tenant", "list")] == ["acme"]
    tok = run("token", "create", "--platform", "--for-tenant", "acme", "--role", "tenant_admin", "--name", "cli", "--ttl", "3600")
    assert tok["token"].startswith("fab_")
    f = tmp_path / "wf.json"
    f.write_text(json.dumps(activity_def("wf", steps=[{"id": "a", "type": "activity", "activity": "x"}])))
    assert run("definition", "validate", str(f), token=tok["token"])["valid"] is True
    assert run("definition", "put", str(f), token=tok["token"])["created"] is True
    assert run("definition", "list", token=tok["token"])[0]["name"] == "wf"
    assert run("definition", "get", "wf", "--version", 1, token=tok["token"])["version"] == 1
    g = tmp_path / "wf2.json"
    g.write_text(json.dumps(activity_def("wf", 2, steps=[{"id": "a", "type": "activity", "activity": "x"}, {"id": "b", "type": "activity", "activity": "y", "after": ["a"]}])))
    assert run("definition", "compare", str(f), str(g), token=tok["token"])["added"] == ["b"]
    t = tok["token"]
    started = run("start", "wf", "--id", "e1", "--input", '{"k": 1}', "--priority", 5, token=t)
    assert started["id"] == "e1" and started["status"] == "running"
    inp = tmp_path / "in.json"
    inp.write_text('{"from": "file"}')
    assert run("start", "wf", "--id", "e2", "--input", f"@{inp}", token=t)["input"] == {"from": "file"}
    assert {x["id"] for x in run("ls", "--limit", 10, token=t)["executions"]} == {"e1", "e2"}
    assert run("describe", "e1", token=t)["workflow"] == "wf"
    assert run("history", "e1", token=t)[0]["type"] == "ExecutionStarted"
    assert run("signal", "e1", "ping", "--payload", '{"a": 1}', "--dedupe-id", "d", token=t)["delivered"] is True
    assert run("pause", "e1", token=t)["paused"] is True
    assert run("resume", "e1", token=t)["paused"] is False
    assert run("redecide", "e1", token=t)["id"] == "e1"
    assert run("cancel", "e1", "--reason", "x", token=t)["id"] == "e1"
    assert run("terminate", "e2", "--reason", "x", token=t)["status"] == "terminated"
    assert run("migrate", "e1", 2, "--dry-run", token=t, expect=1)["error"]["code"] == "invalid_state"  # closed executions cannot migrate
    assert run("definition", "status", "wf", 1, "deprecated", token=t) == {"updated": True}
    assert run("token", "list", token=t)[0]["tenant"] == "acme"
    assert run("token", "revoke", tok["id"], "--platform") == {"revoked": True}
    run("ls", token=t, expect=1)


def test_schedules_webhooks_triggers_events_queues_limits_workers_and_ops(run, tmp_path):
    run("tenant", "create", "acme")
    t = "--tenant", "acme"
    wf = tmp_path / "wf.json"
    wf.write_text(json.dumps(activity_def("wf", steps=[{"id": "a", "type": "activity", "activity": "x"}])))
    run(*t, "definition", "put", wf)
    assert run(*t, "schedule", "create", "s1", "wf", "--every", 3600, "--input", "{}")["id"] == "s1"
    assert run(*t, "schedule", "list")[0]["id"] == "s1"
    assert run(*t, "schedule", "pause", "s1")["paused"] is True
    assert run(*t, "schedule", "resume", "s1")["paused"] is False
    assert run(*t, "schedule", "rm", "s1") == {"deleted": True}
    action = tmp_path / "a.json"
    action.write_text(json.dumps({"type": "start", "workflow": "wf", "input": {}}))
    hook = run(*t, "webhook", "create", "h", "--action", f"@{action}")
    assert hook["secret"] and run(*t, "webhook", "rotate", "h")["secret"] != hook["secret"]
    assert run(*t, "webhook", "list")[0]["id"] == "h" and run(*t, "webhook", "rm", "h") == {"deleted": True}
    assert run(*t, "trigger", "create", "tr", "order.*", "wf", "--input", "{}", "--filter", "event.data.n > 1")["id"] == "tr"
    assert run(*t, "event", "ev1", "order.created", "--data", '{"n": 5}')["started"] == ["trg:tr:ev1"]
    assert run(*t, "trigger", "list")[0]["id"] == "tr" and run(*t, "trigger", "rm", "tr") == {"deleted": True}
    assert run(*t, "queue", "pause", "default") == {"paused": True}
    assert any(q["state"] == "queued" for q in run(*t, "queues"))
    assert run(*t, "queue", "resume", "default") == {"paused": False}
    assert run(*t, "limit", "set", "db", 3) == {"updated": True} and run(*t, "limit", "clear", "db") == {"deleted": True}
    assert run(*t, "workers") == []
    run("approvals", "list", tenant="acme") == []
    assert run("ops", "health") == {"status": "ok"} and run("ops", "ready")["status"] == "ready"
    assert run("ops", "integrity") == {"problems": [], "database": []}
    assert "executions" in run("ops", "stats") and run("ops", "whoami")["roles"] == ["platform_admin"]
    assert run("ops", "backup", "cli-snap")["bytes"] > 0
    assert any(e["action"] == "tenant.create" for e in run("ops", "audit", "--platform", "--limit", 50))
    cli_out = run("ops", "metrics")
    assert "fabric_http_requests_total" in cli_out


def test_errors_exit_nonzero_with_a_json_error_and_usage_errors_exit_two(run, capsys, server):
    err = run("describe", "ghost", tenant="acme", expect=1)
    assert err["error"]["code"] in ("not_found", "validation_failed")
    assert run("ops", "whoami", token="fab_" + "0" * 12 + "_" + "A" * 43, expect=1)["error"]["code"] == "unauthorized"
    with pytest.raises(SystemExit) as e:
        cli.main(["--url", server.url, "start"])
    assert e.value.code == 2
    code = cli.main(["--url", "http://127.0.0.1:1", "--token", server.admin_token, "ops", "health"])
    assert code == 1 and "unreachable" in capsys.readouterr().err


def test_token_file_and_environment_are_used_for_credentials(server, capsys, tmp_path, monkeypatch):
    f = tmp_path / "tok"
    f.write_text(server.admin_token + "\n")
    assert cli.main(["--url", server.url, "--token-file", str(f), "ops", "whoami"]) == 0
    assert json.loads(capsys.readouterr().out)["roles"] == ["platform_admin"]
    monkeypatch.setenv("FABRIC_TOKEN", server.admin_token)
    assert cli.main(["--url", server.url, "ops", "whoami"]) == 0
    capsys.readouterr()


def test_init_creates_one_admin_token_and_token_generate_has_the_right_shape(tmp_path, capsys):
    db = str(tmp_path / "i.db")
    assert cli.main(["init", "--db", db]) == 0
    tok = json.loads(capsys.readouterr().out)
    assert tok["roles"] == ["platform_admin"] and tok["token"].startswith("fab_")
    assert cli.main(["init", "--db", db]) == 1  # one is enough; more come from the API
    capsys.readouterr()
    assert cli.main(["token-generate"]) == 0
    from workflow_fabric.server.auth import TOKEN_RE
    assert TOKEN_RE.match(capsys.readouterr().out.strip())


def test_bad_json_arguments_are_reported_not_traced(server, capsys):
    with pytest.raises(SystemExit) as e:
        cli.main(["--url", server.url, "--token", server.admin_token, "tenant", "create", "x", "--quotas", "{not json"])
    assert "invalid JSON" in str(e.value)
    assert cli.main(["--url", server.url, "--token", server.admin_token, "definition", "put", "/no/such/file.json"]) == 1
    assert "cli_error" in capsys.readouterr().err
