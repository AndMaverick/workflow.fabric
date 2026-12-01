"""Regenerate the CycloneDX SBOMs and requirements lock from the active virtual environment.

    python tools/make_sbom.py

sbom-runtime.cdx.json  the product itself: no third-party runtime components (the package imports only the standard library).
sbom.cdx.json          the development and verification environment (test, coverage and analysis tools), with licences.
The root component is stamped with the proprietary licence and the supplier; the tools write no licence for it.
"""
import json
import os
import subprocess
import sys
import tempfile

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
BIN = os.path.dirname(sys.executable)


def stamp(path: str) -> None:
    d = json.load(open(path))
    root = d["metadata"]["component"]
    root["licenses"] = [{"license": {"name": "Proprietary, all rights reserved (see LICENSE)"}}]
    root["supplier"] = {"name": "AndMaverick LLC"}
    json.dump(d, open(path, "w"), indent=2, sort_keys=True)
    open(path, "a").write("\n")


def main() -> None:
    cx = os.path.join(BIN, "cyclonedx-py")
    common = ["--pyproject", os.path.join(ROOT, "pyproject.toml"), "--of", "JSON", "--sv", "1.6"]
    with tempfile.NamedTemporaryFile("w", suffix=".txt") as empty:
        subprocess.run([cx, "requirements", empty.name, *common, "-o", os.path.join(ROOT, "sbom-runtime.cdx.json")], check=True, stderr=subprocess.DEVNULL)
    subprocess.run([cx, "environment", *common, "-o", os.path.join(ROOT, "sbom.cdx.json"), os.path.dirname(BIN)], check=True, stderr=subprocess.DEVNULL)
    for f in ("sbom-runtime.cdx.json", "sbom.cdx.json"):
        stamp(os.path.join(ROOT, f))
    print("wrote sbom-runtime.cdx.json and sbom.cdx.json")


if __name__ == "__main__":
    main()
