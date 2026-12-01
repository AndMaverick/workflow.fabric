# Dependencies and licences

## Runtime

None. The `workflow_fabric` package imports only the Python standard library (ADR 0006), so a deployed server, worker or client needs CPython 3.13 and nothing else. The container image is `python:3.13-slim` plus this package; its operating system packages and CPython carry their own licences (CPython: PSF License) and are not inventoried here. `sbom-runtime.cdx.json` is the CycloneDX bill of materials for the product: its component list is empty by design.

## Development and verification tools (not redistributed, not installed in the image)

Installed from PyPI into the virtual environment that produced the results in this repository. Exact versions are pinned in `requirements-dev.txt` (direct) and `requirements-dev.lock` (everything, from `pip freeze`; no hashes). `sbom.cdx.json` is the CycloneDX 1.6 bill of materials of this environment with licences, produced by `tools/make_sbom.py`. Licence strings below are the package metadata as reported by `pip-licenses` and were not independently audited; two (MPL-2.0: `hypothesis`, `fqdn`) are file-level copyleft licences that apply to those tools only, which are used as unmodified test tooling and never shipped.

| Package | Version | Licence | Relationship |
|---|---|---|---|
| arrow | 1.4.0 | Apache Software License | transitive |
| attrs | 26.1.0 | MIT | transitive |
| bandit | 1.9.4 | Apache-2.0 | direct |
| boolean.py | 5.0 | BSD-2-Clause | transitive |
| chardet | 7.7.0 | 0BSD | transitive |
| coverage | 7.18.0 | Apache-2.0 | direct |
| cyclonedx-bom | 9.0.2 | Apache Software License | direct |
| cyclonedx-python-lib | 11.14.0 | Apache Software License | transitive |
| defusedxml | 0.7.1 | Python Software Foundation License | transitive |
| fqdn | 1.6.0 | MPL-2.0 | transitive |
| hypothesis | 6.170.27 | MPL-2.0 | direct |
| idna | 3.20 | BSD-3-Clause | transitive |
| iniconfig | 2.3.1 | MIT | transitive |
| isoduration | 20.11.0 | ISC License (ISCL) | transitive |
| jsonpointer | 3.12 | BSD-3-Clause | transitive |
| jsonschema | 4.26.0 | MIT | transitive |
| jsonschema-specifications | 2025.9.1 | MIT | transitive |
| lark | 1.3.1 | MIT License | transitive |
| license-expression | 30.4.4 | Apache-2.0 | transitive |
| lxml | 6.2.1 | BSD-3-Clause | transitive |
| markdown-it-py | 4.3.0 | MIT License | transitive |
| mdurl | 0.1.2 | MIT License | transitive |
| packageurl-python | 0.17.6 | MIT License | transitive |
| packaging | 26.4 | Apache-2.0 OR BSD-2-Clause | transitive |
| pip-requirements-parser | 32.0.1 | MIT | transitive |
| pluggy | 1.7.0 | MIT License | transitive |
| py-serializable | 2.2.0 | Apache Software License | transitive |
| Pygments | 2.21.0 | BSD-2-Clause | transitive |
| pyparsing | 3.3.3 | MIT | transitive |
| pytest | 9.1.1 | MIT | direct |
| pytest-timeout | 2.4.0 | DFSG approved; MIT License | direct |
| python-dateutil | 4.0.0 | BSD-3-Clause | transitive |
| PyYAML | 6.0.4 | MIT License | transitive |
| referencing | 0.37.0 | MIT | transitive |
| rfc3339-validator | 0.1.4 | MIT License | transitive |
| rfc3986-validator | 0.1.1 | MIT License | transitive |
| rfc3987-syntax | 1.1.0 | MIT | transitive |
| rich | 15.0.0 | MIT License | transitive |
| rpds-py | 2026.9.1 | MIT | transitive |
| six | 1.17.0 | MIT License | transitive |
| sortedcontainers | 2.4.0 | Apache Software License | transitive |
| stevedore | 5.10.0 | Apache-2.0 | transitive |
| tzdata | 2026.6 | Apache-2.0 | transitive |
| uri-template | 1.3.0 | MIT License | transitive |
| webcolors | 25.10.0 | BSD License | transitive |

`setuptools>=68` is the build backend named in `pyproject.toml`; pip fetches it into an isolated build environment when the package is installed, so it is not part of the runtime or of the lock.

## Not done

No vulnerability scan of these tools was run (no network vulnerability database is reachable from the build environment). `bandit` static analysis of `src/` is recorded in `docs/TESTING.md`.
