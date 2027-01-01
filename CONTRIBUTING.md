# Contributing to siesta-mcp

siesta-mcp is the MCP server for [Siesta](https://github.com/siesta-tool/siesta). This file covers
working on it, keeping it in step with Siesta's API, and making a siesta-mcp release. How to use
the server is in the [README](README.md).

## Set up and test

```bash
pip install -e ".[test]"
python -m pytest tests                           # against a fake Siesta; no Spark needed
npx @modelcontextprotocol/inspector siesta-mcp   # try the tools by hand
```

## Add a tool

Write it in `src/siesta_mcp/tools/`:

- register it with `reg.tool(...)`, naming its toolset, its annotations and the REST fields it
  `uses`;
- describe it for an agent: what it answers, when to use it, and what to call next;
- return `respond(...)`, so that its size stays bounded;
- raise `ToolError` with a message that says how to fix the call.

## Keeping up with Siesta's API

siesta-mcp depends on Siesta only through its REST API contract: the `openapi.json` of the
[Siesta repository](https://github.com/siesta-tool/siesta), versioned by `API_VERSION`. The
version of a Siesta release (its image tag) does not matter to siesta-mcp.

This repository tests against a copy of Siesta's contract, pinned in `tests/openapi.json` (now
from the Siesta v4.2.0 release). Three checks catch drift:

- In this repository, `tests/test_contract.py` checks every operation and field a tool uses
  against the pinned copy, and the fake Siesta checks every request the tests send.
- In this repository, CI also runs the tests against `openapi.json` on Siesta's `main` branch,
  on every pull request and every week, so a Siesta change that breaks a tool shows up before
  the Siesta release that would ship it.
- In the Siesta repository, CI runs the latest siesta-mcp release from PyPI against every Siesta
  pull request, so a Siesta change that breaks the released siesta-mcp fails there.

**What a Siesta release requires of siesta-mcp** depends on how it changes `API_VERSION`:

| Siesta release changes `API_VERSION` | What a siesta-mcp release must do |
|---|---|
| not at all, or patch | Nothing: the current siesta-mcp release keeps working. |
| minor (an addition) | Nothing is required: the current siesta-mcp release keeps working. Make a siesta-mcp minor release, after the Siesta release, if agents should use the new features. |
| major (a breaking change) | A siesta-mcp release must come first: the current one refuses the new major version, and Siesta's CI blocks the Siesta pull request until a siesta-mcp release supports it. |

For a major change, the order of releases is:

1. On a branch of this repository, test against the Siesta branch's contract
   (`scripts/sync-openapi.sh <siesta commit>`, or `SIESTA_OPENAPI=<path>`) and update the tools.
2. Make a siesta-mcp release that accepts both the old and the new major version (in
   `client.py`, `SUPPORTED_API_MAJOR` becomes a set of both). Users who pull the `latest` images
   of both projects, in either order, then keep a working pair.
3. Merge the Siesta pull request, which now passes, and make the Siesta release.
4. Later, a siesta-mcp release may drop the old major version.

After any Siesta release, refresh the pinned copy in this repository:

```bash
scripts/sync-openapi.sh v4.3.0     # the Siesta release tag; without one, Siesta's main branch
python -m pytest tests
SIESTA_OPENAPI=/path/to/openapi.json python -m pytest tests   # any other copy of the contract
```

## Releasing siesta-mcp

A siesta-mcp release is independent of Siesta releases and has its own version:

1. Raise the version in `pyproject.toml`, `src/siesta_mcp/__init__.py`, `manifest.json` and
   `server.json` (both `version` fields and the image tag). `tests/test_packaging.py` checks
   that they agree.
2. Merge to `main`, and wait for CI to pass.
3. Tag and push: `git tag v0.2.0 && git push origin v0.2.0`.

The [release workflow](.github/workflows/release.yml) then publishes the siesta-mcp release to
PyPI, to Docker Hub (`balaktsis/siesta-mcp:<version>` and `latest`), as a GitHub release with the
Claude Desktop bundle, and to the MCP Registry. A siesta-mcp release never rebuilds or changes a
Siesta image. A fix to the siesta-mcp image's base image or dependencies reaches users only
through a new siesta-mcp release.
