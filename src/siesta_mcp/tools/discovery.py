"""Finding and understanding logs: what is stored, what a log contains, and SQL over its tables."""
from typing import Annotated, Any

from mcp.server.mcpserver import Context
from mcp.server.mcpserver.exceptions import ToolError
from mcp.types import CallToolResult
from pydantic import Field

from siesta_mcp.client import SiestaError, TaskPending
from siesta_mcp.core import Registrar, Siesta, epoch_to_iso, page, pending, respond
from siesta_mcp.tools import LogName, MaxRows, Namespace

# Attributes of the events of a log: how often each key occurs, its number of distinct values and
# a few examples. Run through /manager/query against the sequence table.
ATTRIBUTES_SQL = """
SELECT key AS attribute, COUNT(*) AS events, COUNT(DISTINCT value) AS distinct_values,
       slice(collect_set(value), 1, 5) AS examples
FROM (SELECT explode(attributes) AS (key, value) FROM sequence_table)
GROUP BY key ORDER BY events DESC LIMIT 100
"""

SQL_DESCRIPTION = """Run a read-only Spark SQL query over the stored tables of one log.

Use it for questions the other tools don't answer, e.g. counts per attribute value, the events of
one trace, or paging through a large result. Only SELECT, WITH, SHOW, DESCRIBE and EXPLAIN are
allowed. Each table is registered as a view named after it:

- sequence_table: one row per event: trace_id, activity, position (0-based within the trace),
  start_timestamp (Unix seconds), attributes (map<string,string>; read with attributes['key'])
- activity_index: the events by activity (activity, trace_id, position, start_timestamp)
- pairs_index: pairs of events of a trace: source, target, trace_id, source_/target_timestamp,
  source_/target_position, source_/target_attributes
- count_table: per activity pair: source, target, total_completions, total_duration,
  min_duration, max_duration, sum_squared_duration (durations in seconds)
- trace_metadata_table (trace_id, max_pos), metadata_table, all_activity_pairs
- positional_/existential_/ordered_/unordered_/negation_constraints: constraints stored by
  siesta_mine_constraints

Example: SELECT activity, COUNT(*) AS n FROM sequence_table GROUP BY activity ORDER BY n DESC"""


def register(reg: Registrar, siesta: Siesta) -> None:
    settings = siesta.settings

    @reg.tool("siesta_status", title="Siesta status", toolset="core", read_only=True,
              uses=[("health", ()), ("system_status", ())])
    async def siesta_status() -> CallToolResult:
        """Check that Siesta is reachable and healthy: its API version, Spark, storage and task counts.

        Call it first when another tool reports that Siesta cannot be reached or seems stuck."""
        try:
            version = await siesta.client.api_version()
        except SiestaError as e:
            raise ToolError(str(e)) from e
        status = await siesta.call("GET", "/system/status")
        spark, tasks = status.get("spark") or {}, status.get("tasks") or {}
        return respond({
            "url": settings.url,
            "api_version": version,
            "spark": {k: spark.get(k) for k in ("running", "master", "version", "ui_url")},
            "storage": status.get("storage"),
            "tasks": {"counts": tasks.get("counts"), "running": tasks.get("running"),
                      "max_concurrent": tasks.get("max_concurrent"), "paused": tasks.get("paused")},
            "pending_restart": status.get("pending_restart"),
        }, settings=settings)

    @reg.tool("siesta_list_logs", title="List logs", toolset="core", read_only=True,
              uses=[("manager_namespaces", ())])
    async def siesta_list_logs(
        namespace: Annotated[str | None, Field(description="Only this storage namespace; omit for all")] = None,
    ) -> CallToolResult:
        """List the event logs stored in Siesta, grouped by storage namespace.

        Start here: every other tool works on a log named in this list. To add a log, use
        siesta_index_log (your own file) or siesta_generate_log (a synthetic one)."""
        body = await siesta.call("GET", "/manager/namespaces")
        namespaces = [ns for ns in body.get("namespaces", []) if namespace is None or ns["name"] == namespace]
        return respond({
            "default_namespace": settings.namespace,
            "namespaces": [{"namespace": ns["name"], "logs": sorted(ns["logs"])} for ns in namespaces],
        }, settings=settings)

    @reg.tool("siesta_describe_log", title="Describe a log", toolset="core", read_only=True,
              uses=[("manager_log_metadata", ("log_name", "storage_namespace", "include_alphabet", "include_indexed_pairs")),
                    ("manager_query", ("log_name", "storage_namespace", "sql", "row_limit"))])
    async def siesta_describe_log(
        log_name: LogName,
        ctx: Context,
        include_attributes: Annotated[bool, Field(
            description="List the event attributes with example values (one extra scan of the events)")] = True,
        include_pairs: Annotated[bool, Field(
            description="List the activity pairs that occur in the log (can be long)")] = False,
        namespace: Namespace = None,
    ) -> CallToolResult:
        """Describe a log before querying it: trace and event counts, time span, its activities and
        its event attributes with example values.

        Patterns, filters and group definitions must use these exact activity names and attribute
        keys, so call this before the first query on a log."""
        params = {"log_name": log_name, "storage_namespace": siesta.ns(namespace),
                  "include_alphabet": True, "include_indexed_pairs": include_pairs}
        meta = await siesta.task_json(ctx, "GET", "/manager/log_metadata", params=params)
        if isinstance(meta, TaskPending):
            return pending(meta, settings=settings)
        result: dict[str, Any] = {
            "log_name": meta.get("log_name", log_name),
            "namespace": meta.get("storage_namespace", siesta.ns(namespace)),
            "traces": meta.get("trace_count"),
            "events": meta.get("event_count"),
            "first_event": epoch_to_iso(meta.get("first_timestamp")),
            "last_event": epoch_to_iso(meta.get("last_timestamp")),
            "last_mined": epoch_to_iso(meta.get("last_mined_timestamp")),
            "activities": meta.get("activity_alphabet"),
        }
        if include_pairs:
            result["activity_pairs"] = [[p["source"], p["target"]] for p in meta.get("indexed_pairs") or []]
        if include_attributes:
            body = {"log_name": log_name, "storage_namespace": siesta.ns(namespace), "sql": ATTRIBUTES_SQL,
                    "row_limit": 100}
            rows = await siesta.task_json(ctx, "POST", "/manager/query", json_body=body)
            result["attributes"] = None if isinstance(rows, TaskPending) else rows.get("rows")
        return respond(result, settings=settings)

    @reg.tool("siesta_run_sql", title="Run SQL on a log", toolset="core", read_only=True,
              uses=[("manager_query", ("log_name", "storage_namespace", "sql", "row_limit"))],
              description=SQL_DESCRIPTION)
    async def siesta_run_sql(
        log_name: LogName,
        sql: Annotated[str, Field(description="A read-only Spark SQL statement over the log's tables")],
        ctx: Context,
        max_rows: MaxRows = 100,
        namespace: Namespace = None,
    ) -> CallToolResult:
        body = {"log_name": log_name, "storage_namespace": siesta.ns(namespace), "sql": sql, "row_limit": max_rows + 1}
        result = await siesta.task_json(ctx, "POST", "/manager/query", json_body=body)
        if isinstance(result, TaskPending):
            return pending(result, settings=settings)
        rows = result.get("rows", [])
        out = {"columns": result.get("columns"), **page(rows, max_rows)}
        if len(rows) > max_rows:
            out["total_rows"] = None  # Unknown: the query was cut at max_rows + 1.
            out["more_rows"] = True
            out["hint"] = "Add ORDER BY with LIMIT/OFFSET, or aggregate, to see the rest."
        return respond(out, settings=settings)
