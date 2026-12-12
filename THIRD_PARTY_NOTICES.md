# Third-party notices

This repository's own code and docs are under the MIT license in `LICENSE`
(copyright 2026 ddarkr and contributors).

That license covers only this repository's original work. It does not cover
separately obtained definitions, data, price tables, or the upstream projects
below — each keeps its own license and terms. Nothing here vendors
third-party datasets or code; external material is fetched at runtime or
supplied by the operator.

## License scope

- Covered by `LICENSE` (MIT): scripts, tools, tests, Compose fragments,
  dashboards, plugin adapters, and docs authored in this repository.
- Not covered by `LICENSE`: operator-supplied DBC files and companion
  definitions, LiteLLM price-table responses, and upstream
  container images / packages listed below.

## Runtime-fetched or operator-supplied inputs (not redistributed)

| Input | How it enters | Terms / source |
| --- | --- | --- |
| Operator DBC files and companion definitions | Mounted in a private volume for the Pi CAN worker | License unknown and operator-dependent. This project claims no license over external DBC definitions; redistribution rights must be confirmed with the DBC supplier before sharing those files. |
| LiteLLM `model_prices_and_context_window.json` | `aggregate` fetches from `BerriAI/litellm`, memory-only, refreshed at most daily | MIT License, © 2023 Berri AI: https://github.com/BerriAI/litellm — cached list-rate estimates only, not invoices. |

## Container images (used unmodified, not redistributed as source)

| Image | License |
| --- | --- |
| `grafana/grafana:12.4.0` | GNU AGPLv3 (applies to Grafana itself; this repo modifies no Grafana code): https://github.com/grafana/grafana/blob/main/LICENSE |
| `grafana/alloy:v1.19.2` | Apache License 2.0: https://github.com/grafana/alloy/blob/main/LICENSE |
| `greptime/greptimedb:v1.2.1` | Apache License 2.0: https://github.com/GreptimeTeam/greptimedb/blob/main/LICENSE |
| `python:3.12.8-slim-bookworm` | Python Software Foundation license + Debian base; see image docs at https://hub.docker.com/_/python |

## Python / Node packages (installed at deploy time, not vendored)

| Package @ pinned version | License |
| --- | --- |
| [`python-can==4.6.1`](https://pypi.org/project/python-can/4.6.1/) | LGPL-3.0-only — used unmodified via pip; no LGPL source is vendored or modified here |
| [`cantools==40.7.1`](https://pypi.org/project/cantools/40.7.1/) | MIT |
| [`boto3==1.43.98`](https://pypi.org/project/boto3/1.43.98/) | Apache-2.0 (Amazon Web Services) |
| [`PyYAML==6.0.2`](https://pypi.org/project/PyYAML/6.0.2/) (renderer/CI only) | MIT |
| [`jsonc-parser@3.3.1`](https://www.npmjs.com/package/jsonc-parser/v/3.3.1) (plugins) | MIT, © Microsoft Corporation |

License labels above were verified against the upstream registry or
repository pages named in each row (PyPI JSON API, npm registry API, and
the linked LICENSE files). They are a good-faith attribution record, not
a legal audit.

## What is deliberately not claimed

- No permission is claimed over operator DBC definitions, Tesla signal
  semantics, or any vehicle firmware/mapping content.
