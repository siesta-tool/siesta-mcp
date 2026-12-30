# siesta-mcp

<!-- mcp-name: io.github.siesta-tool/siesta -->

An [MCP](https://modelcontextprotocol.io) server for [Siesta](https://github.com/siesta-tool/siesta).
It lets LLM agents (Claude, Cursor, VS Code Copilot, or your own) index event logs, query them
for patterns, mine their rules, find bottlenecks and deviations, discover process models and
set up monitoring pipelines.

It is a thin client of Siesta's REST API. It needs only Python and a running Siesta: no Spark and
no Java.

```text
agent ──MCP (stdio or Streamable HTTP)──> siesta-mcp ──REST──> Siesta API ──> Spark, S3 storage
```

## Quick start

Start Siesta (see its [quick start](https://github.com/siesta-tool/siesta#quick-start)). Then
check that `curl http://localhost:8000/health` answers.

**Claude Code**

```bash
claude mcp add siesta -e SIESTA_URL=http://localhost:8000 -- uvx siesta-mcp
```

In a clone of the Siesta repository, nothing is needed: its `.mcp.json` declares the server,
and Claude Code asks you to approve it.

**Claude Desktop, in one click.** Download `siesta-mcp-<version>.mcpb` from the
[latest release](https://github.com/siesta-tool/siesta-mcp/releases/latest) and open it (or drag it
onto *Settings → Extensions*). Claude Desktop asks for Siesta's URL and the other settings, and
installs Python and the dependencies itself. To build the bundle from a clone:
`npx @anthropic-ai/mcpb pack`.

**Cursor, VS Code, Claude Desktop by hand, and other clients.** Add to the client's MCP configuration
(`claude_desktop_config.json`, `.cursor/mcp.json`, `.vscode/mcp.json`, …):

```json
{
  "mcpServers": {
    "siesta": {
      "command": "uvx",
      "args": ["siesta-mcp"],
      "env": { "SIESTA_URL": "http://localhost:8000" }
    }
  }
}
```

Without [uv](https://docs.astral.sh/uv/): `pip install siesta-mcp` and use `"command": "siesta-mcp"`.
To run the latest commit instead of a release:
`uvx --from git+https://github.com/siesta-tool/siesta-mcp siesta-mcp`.

**Over HTTP**, for clients that connect to a URL, or to share one server:

```bash
docker compose up -d siesta-api siesta-mcp       # from the Siesta repository
claude mcp add --transport http siesta http://localhost:8001/mcp
```

Or, without Compose: `siesta-mcp --transport http --port 8001`. The endpoint is
`http://127.0.0.1:8001/mcp`.

Then ask, for example: *"Index orders.csv (order_id, event, time) as orders, and tell me where
orders lose time."*

## What it offers

### Tools

The tools are grouped in **toolsets**. `core`, `ingest` and `pipelines` are on by default;
`admin` must be enabled explicitly.

| Toolset | Tool | Does |
|---|---|---|
| core | `siesta_status` | Reachability, API version, Spark, storage, task counts |
| | `siesta_list_logs` | The stored logs, by namespace |
| | `siesta_describe_log` | Counts, time span, exact activity names, attributes with example values |
| | `siesta_run_sql` | Read-only Spark SQL over a log's tables |
| | `siesta_detect_pattern` | Traces matching a SeQL pattern (`paid !packed shipped`) |
| | `siesta_pattern_statistics` | Completions and durations of a pattern's activity pairs (instant) |
| | `siesta_explore_next` | What most often follows a pattern |
| | `siesta_mine_constraints` | Declare rules with support and confidence (incremental) |
| | `siesta_find_bottlenecks` | Slowest transitions, ranked by impact |
| | `siesta_activity_durations` | Durations per activity, trace or group |
| | `siesta_detect_loops` | Self-loops, cycles and repeated blocks (rework) |
| | `siesta_directly_follows` | Directly-follows relations with support and durations |
| | `siesta_attribute_deviations` | Anomalous attribute values |
| | `siesta_temporal_deviations` | Time thresholds that separate two groups of traces |
| | `siesta_compare_groups` | N-grams or rules that distinguish two groups |
| | `siesta_discover_process_model` | DFG, BPMN or Petri net, as an image or a model file |
| | `siesta_list_tasks`, `siesta_check_task`, `siesta_cancel_task` | Follow and stop long-running work |
| ingest | `siesta_index_log` | Index a CSV, XES or JSON file (a path or inline content) |
| | `siesta_generate_log` | Generate a synthetic log, imitating a log or from a specification |
| pipelines | `siesta_pipeline_operators`, `siesta_validate_pipeline`, `siesta_save_pipeline`, `siesta_list_pipelines`, `siesta_run_pipeline`, `siesta_pipeline_output` | Build, store, run and inspect pipelines |
| | `siesta_list_alerts`, `siesta_acknowledge_alert`, `siesta_set_pipeline_enabled` | Alerts and triggers |
| admin | `siesta_delete_log`, `siesta_delete_pipeline` | Destructive. Also allows `clear_existing` and `overwrite` |

Every tool has [annotations](https://modelcontextprotocol.io/specification/2026-07-28/server/tools)
(read-only, destructive, idempotent), so clients can ask for confirmation where it matters.
`--read-only` keeps only the read-only tools.

### Resources and prompts

| Resource | Content |
|---|---|
| `siesta://guide` | Which tool answers which question; units and conventions |
| `siesta://guide/patterns` | The SeQL pattern language, with recipes |
| `siesta://guide/pipelines` | How to build pipelines, with a worked example |
| `siesta://logs`, `siesta://logs/{namespace}/{log_name}` | Live: the stored logs, one log's metadata |
| `siesta://pipelines/operators` | Live: the full operator catalog |

The prompts are `analyse_process` (a broad first analysis), `check_rule` (verify a business rule
and explain its violations) and `monitor_log` (design an alerting pipeline). Log names
auto-complete.

### Long-running work

Siesta runs heavy requests as tasks. A tool waits for its task (up to `--wait-seconds`, default
300) and reports the task's log lines as MCP progress. If the task takes longer, the tool returns
`status: "pending"` with the task's `pid`; `siesta_check_task` picks it up. When the client
cancels a tool call, the Siesta task is cancelled too.

### Bounded results

Tables are cut to `max_rows`, and report `total_rows`. Every result is kept under
`--max-result-chars` (60,000 by default); a shortened result says which lists were cut.
Analyser values come as numbers and booleans, not strings.

## Configuration

Every option has an environment variable. `siesta-mcp --help` lists them all.

| Option | Variable | Default | |
|---|---|---|---|
| `--url` | `SIESTA_URL` | `http://localhost:8000` | Siesta REST API |
| `--namespace` | `SIESTA_NAMESPACE` | `siesta` | Default storage namespace |
| `--toolsets` | `SIESTA_MCP_TOOLSETS` | `core,ingest,pipelines` | Or `all`; add `admin` for destructive tools |
| `--read-only` | `SIESTA_MCP_READ_ONLY` | off | Only tools that change nothing |
| `--wait-seconds` | `SIESTA_MCP_WAIT_SECONDS` | `300` | Wait before returning a pid |
| `--max-result-chars` | `SIESTA_MCP_MAX_RESULT_CHARS` | `60000` | Size bound of a result |
| `--file-root` | `SIESTA_MCP_FILE_ROOTS` | any (stdio), none (HTTP) | Directories `siesta_index_log` may read |
| `--transport` | `SIESTA_MCP_TRANSPORT` | `stdio` | Or `http` (Streamable HTTP) |
| `--host`, `--port`, `--path` | `SIESTA_MCP_HOST`, `_PORT`, `_PATH` | `127.0.0.1`, `8001`, `/mcp` | HTTP endpoint |
| `--allowed-host`, `--allowed-origin` | `SIESTA_MCP_ALLOWED_HOSTS`, `_ORIGINS` | localhost | Further Host / Origin values accepted |
| | `SIESTA_ADMIN_TOKEN` | | Sent as `X-Siesta-Admin-Token` |

## Security

- **No authentication, like the Siesta API.** The HTTP transport listens on `127.0.0.1`. It
  rejects requests whose `Host` or `Origin` is not localhost or explicitly allowed (DNS-rebinding
  protection), even when it listens on `0.0.0.0`. Expose it beyond your machine only behind a
  gateway that authenticates.
- **Destructive operations are opt-in.** Deleting logs or pipelines, clearing a log before
  indexing, and overwriting a log all need the `admin` toolset.
- **File access.** `siesta_index_log` reads files on the machine of the MCP server, never of the
  client. With HTTP, no files can be read unless `--file-root` allows a directory.
- **Webhooks.** Pipeline webhooks only go to hosts allowed by Siesta's `webhook_allowed_hosts`.

## Compatibility

The server speaks MCP through the official Python SDK (v2). It supports the 2026-07-28 protocol
and earlier revisions. It talks to Siesta API **1.x**: at the first call, it reads
`api_version` from `/health` and refuses another major version.

## Development

```bash
pip install -e ".[test]"
python -m pytest tests                           # against a fake Siesta; no Spark needed
npx @modelcontextprotocol/inspector siesta-mcp   # try the tools by hand
```

### Keeping up with Siesta's API

The server is built against Siesta's API contract, the `openapi.json` of the
[Siesta repository](https://github.com/siesta-tool/siesta). A pinned copy lives in
`tests/openapi.json`:

- `tests/test_contract.py` checks every operation and field a tool uses against it, and the
  fake Siesta checks every request the tests send;
- CI also runs the tests against `openapi.json` on Siesta's `main` branch, on every pull request
  and every week, so that a change of the API that breaks a tool shows up before Siesta releases
  it;
- Siesta's own CI runs the published `siesta-mcp` against its real router and task manager.

When the API changes, update the tools, then refresh the pinned copy:

```bash
scripts/sync-openapi.sh            # from main, or: scripts/sync-openapi.sh <tag or commit>
python -m pytest tests
SIESTA_OPENAPI=/path/to/openapi.json python -m pytest tests   # any other copy
```

To add a tool, write it in `src/siesta_mcp/tools/`:

- register it with `reg.tool(...)`, naming its toolset, its annotations and the REST fields it
  `uses`;
- describe it for an agent: what it answers, when to use it, and what to call next;
- return `respond(...)`, so that its size stays bounded;
- raise `ToolError` with a message that says how to fix the call.
