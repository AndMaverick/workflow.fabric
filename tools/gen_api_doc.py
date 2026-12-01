"""Render the route table of docs/API.md from the live router, so the document cannot drift from the code.

    python tools/gen_api_doc.py            # print the table
    python tools/gen_api_doc.py --write    # rewrite the marked block in docs/API.md
"""
from __future__ import annotations

import os
import re
import sys
import tempfile

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "src"))

BEGIN, END = "<!-- routes:begin -->", "<!-- routes:end -->"


def table() -> str:
    from workflow_fabric.server.app import App, JsonLog, ServerConfig
    with tempfile.TemporaryDirectory() as d:
        app = App(ServerConfig(os.path.join(d, "x.db"), port=0), log=JsonLog(open(os.devnull, "w")))
        try:
            routes = list(app.router.routes)
        finally:
            app.db.close()
    rows = ["| Method | Path | Permission | Scope | Audited as |", "|---|---|---|---|---|"]
    for r in routes:
        rows.append(f"| {r.method} | `{r.pattern}` | {r.perm or ('none' if r.scope == 'public' else 'any token')} | {r.scope} | {r.audit or ''} |")
    return "\n".join(rows)


def main() -> int:
    t = table()
    if "--write" not in sys.argv:
        print(t)
        return 0
    path = os.path.join(ROOT, "docs", "API.md")
    text = open(path, encoding="utf-8").read()
    new = re.sub(re.escape(BEGIN) + r".*?" + re.escape(END), BEGIN + "\n" + t + "\n" + END, text, flags=re.S)
    open(path, "w", encoding="utf-8").write(new)
    return 0


if __name__ == "__main__":
    sys.exit(main())
