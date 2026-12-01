"""Documentation that can be checked mechanically is checked."""
import os
import re
import subprocess
import sys

from tests.fault.procs import ROOT

DOCS = os.path.join(ROOT, "docs")


def test_api_doc_route_table_matches_the_router():
    out = subprocess.run([sys.executable, os.path.join(ROOT, "tools", "gen_api_doc.py")], capture_output=True, text=True, check=True).stdout.strip()
    text = open(os.path.join(DOCS, "API.md"), encoding="utf-8").read()
    block = re.search(r"<!-- routes:begin -->\n(.*?)\n<!-- routes:end -->", text, re.S).group(1)
    assert block == out, "docs/API.md is stale: run python tools/gen_api_doc.py --write"


def test_every_table_in_the_schema_is_documented(server):
    text = open(os.path.join(DOCS, "DATA_MODEL.md"), encoding="utf-8").read()
    tables = [r["name"] for r in server.engine.db.query("SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'")]
    missing = [t for t in tables if f"`{t}`" not in text]
    assert not missing, missing


def test_every_event_type_is_documented():
    from workflow_fabric.core import events as ev
    text = open(os.path.join(DOCS, "DATA_MODEL.md"), encoding="utf-8").read()
    names = {v for k, v in vars(ev).items() if k.isupper() and isinstance(v, str) and v[:1].isupper() and not k.startswith("RUNNING") and k not in
             ("RUNNING", "COMPLETED", "FAILED", "CANCELLED", "TERMINATED", "TIMED_OUT")}
    assert not [n for n in names if f"`{n}`" not in text]


def test_no_em_dashes_anywhere_in_the_repository():
    bad = []
    for base, dirs, files in os.walk(ROOT):
        dirs[:] = [d for d in dirs if d not in (".git", ".venv", ".hypothesis", "__pycache__", ".pytest_cache", "htmlcov")]
        for f in files:
            if f.endswith((".pyc", ".db", ".lock")) or f.startswith(".coverage"):
                continue
            path = os.path.join(base, f)
            try:
                if chr(0x2014) in open(path, encoding="utf-8").read():
                    bad.append(os.path.relpath(path, ROOT))
            except (UnicodeDecodeError, OSError):
                pass
    assert not bad, bad


def test_every_adr_has_the_required_sections():
    adr = os.path.join(DOCS, "adr")
    files = sorted(f for f in os.listdir(adr) if f.endswith(".md"))
    assert len(files) >= 10
    for f in files:
        t = open(os.path.join(adr, f), encoding="utf-8").read()
        assert t.startswith("# ADR ") and "Status:" in t and "## Consequences" in t, f
