"""Pattern queries over an indexed log: which traces match, pair statistics, what comes next."""
from typing import Annotated, Any, Literal

from mcp.server.mcpserver import Context
from mcp.types import CallToolResult
from pydantic import Field

from siesta_mcp.client import TaskPending
from siesta_mcp.core import Registrar, Siesta, page, pending, respond
from siesta_mcp.tools import LogName, MaxRows, Namespace

# Short reference of the pattern language (SeQL), repeated in the descriptions of the tools that
# take a pattern: agents often don't read resources. The full guide is siesta://guide/patterns.
PATTERN_SYNTAX = """Pattern syntax (SeQL), over the exact activity names of the log:
- `A B`: B occurs after A, with any events in between
- `A B* C`, `A B+ C`, `A B? C`: B any number of times, at least once, at most once
- `A (B||C)`: B or C after A
- `A !B C`: no B between A and C
- `A[channel="web"] B`: attribute condition (=, !=, <, <=, >, >=; values in double quotes)
- `A[position=$1] B[position=$1+2]`: $1 binds a value; later conditions compare with it
Quote activity names that contain spaces or symbols: `"Create order" "Send invoice"`."""

QUERY_FIELDS = ("log_name", "storage_namespace", "query.pattern", "support_threshold")


def register(reg: Registrar, siesta: Siesta) -> None:
    settings = siesta.settings

    def body(log_name: str, namespace: str | None, query: dict[str, Any], support_threshold: float) -> dict[str, Any]:
        return {"log_name": log_name, "storage_namespace": siesta.ns(namespace), "query": query,
                "support_threshold": support_threshold}

    @reg.tool("siesta_detect_pattern", title="Find traces matching a pattern", toolset="core", read_only=True,
              uses=[("querying_detection", QUERY_FIELDS)],
              description=f"""Find the traces of a log that match a behavioural pattern, e.g. orders
that were paid and shipped without being packed in between (`paid !packed shipped`).

Returns how many traces match, their share of the log (support) and, for each matching trace,
the positions (0-based) of the matched events. Use it to check a rule or a hypothesis, or to get
example trace ids to inspect with siesta_run_sql.

{PATTERN_SYNTAX}""")
    async def siesta_detect_pattern(
        log_name: LogName,
        pattern: Annotated[str, Field(description="SeQL pattern, e.g. 'paid !packed shipped'")],
        ctx: Context,
        support_threshold: Annotated[float, Field(ge=0, le=1, description=(
            "If fewer than this share of traces match, return no traces"))] = 0.0,
        max_traces: MaxRows = 50,
        namespace: Namespace = None,
    ) -> CallToolResult:
        result = await siesta.task_json(ctx, "POST", "/querying/detection",
                                        json_body=body(log_name, namespace, {"pattern": pattern}, support_threshold))
        if isinstance(result, TaskPending):
            return pending(result, settings=settings)
        detected = result.get("detected", [])
        out = {"pattern": pattern, "matching_traces": result.get("total", len(detected)),
               "support": result.get("support"), **page(detected, max_traces, key="traces")}
        out.pop("total_rows", None)
        return respond(out, settings=settings)

    @reg.tool("siesta_pattern_statistics", title="Statistics of a pattern's activity pairs", toolset="core",
              read_only=True, uses=[("querying_statistics", QUERY_FIELDS[:3])],
              description=f"""Return, for each consecutive pair of activities in a pattern, how often
the pair completes in the log and how long it takes (min, average, max seconds).

It reads precomputed counts, so it answers at once even on large logs: use it for quick
questions such as "how long from placed to shipped?" before running heavier analyses.

{PATTERN_SYNTAX}""")
    async def siesta_pattern_statistics(
        log_name: LogName,
        pattern: Annotated[str, Field(description="SeQL pattern; e.g. 'placed paid shipped' gives two pairs")],
        ctx: Context,
        namespace: Namespace = None,
    ) -> CallToolResult:
        result = await siesta.task_json(ctx, "POST", "/querying/statistics",
                                        json_body=body(log_name, namespace, {"pattern": pattern}, 0.0))
        if isinstance(result, TaskPending):
            return pending(result, settings=settings)
        pairs = []
        for pair in result.get("pairs", []):
            completions = pair.get("total_completions") or 0
            pairs.append({
                "source": pair["source"], "target": pair["target"], "completions": completions,
                "avg_duration_seconds": round(pair["total_duration"] / completions, 3) if completions else None,
                "min_duration_seconds": pair.get("min_duration"), "max_duration_seconds": pair.get("max_duration"),
            })
        out: dict[str, Any] = {"pattern": pattern, "pairs": pairs}
        if not pairs:
            out["note"] = "None of the pattern's activity pairs occurs in the log. Check the activity names with siesta_describe_log."
        return respond(out, settings=settings)

    @reg.tool("siesta_explore_next", title="What follows a pattern", toolset="core", read_only=True,
              uses=[("querying_exploration", (*QUERY_FIELDS, "query.explore_mode", "query.explore_k"))],
              description=f"""Rank the activities that most often come right after a pattern, with
their support. Use it to explore how a process continues, e.g. what happens after `placed
cancelled`, or to build a pattern step by step.

{PATTERN_SYNTAX}""")
    async def siesta_explore_next(
        log_name: LogName,
        pattern: Annotated[str, Field(description="The prefix to continue, as a SeQL pattern")],
        ctx: Context,
        mode: Annotated[Literal["accurate", "fast", "hybrid"], Field(description=(
            "accurate: exact support (slowest); fast: precomputed counts, support is an upper bound; "
            "hybrid: fast ranking, then exact support for the top candidates"))] = "accurate",
        candidates: Annotated[int, Field(ge=0, description="Candidates checked exactly in hybrid mode")] = 10,
        support_threshold: Annotated[float, Field(ge=0, le=1, description="Leave out rarer continuations")] = 0.0,
        max_results: MaxRows = 20,
        namespace: Namespace = None,
    ) -> CallToolResult:
        query = {"pattern": pattern, "explore_mode": mode, "explore_k": candidates}
        result = await siesta.task_json(ctx, "POST", "/querying/exploration",
                                        json_body=body(log_name, namespace, query, support_threshold))
        if isinstance(result, TaskPending):
            return pending(result, settings=settings)
        out = {"pattern": pattern, "mode": mode,
               **page(result.get("explored", []), max_results, key="next_activities", sort_by="support")}
        return respond(out, settings=settings)
