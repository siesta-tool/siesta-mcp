"""Declare constraint mining."""
from typing import Annotated, Any, Literal

from mcp.server.mcpserver import Context
from mcp.types import CallToolResult
from pydantic import Field

from siesta_mcp.client import TaskPending
from siesta_mcp.core import Registrar, Siesta, page, pending, respond
from siesta_mcp.tools import LogName, MaxRows, Namespace, Options

Category = Literal["positional", "existential", "ordered", "unordered", "negation", "*"]


def register(reg: Registrar, siesta: Siesta) -> None:
    settings = siesta.settings

    @reg.tool("siesta_mine_constraints", title="Mine process rules (Declare constraints)", toolset="core",
              read_only=False, destructive=False, idempotent=True,
              uses=[("mining_run", ("log_name", "storage_namespace", "categories", "support_threshold",
                                    "confidence_threshold", "force_recompute"))])
    async def siesta_mine_constraints(
        log_name: LogName,
        ctx: Context,
        categories: Annotated[list[Category], Field(description=(
            "Kinds of rule: positional (init/end: what starts or ends traces), existential (how often an activity "
            "occurs: existence, absence, exactly), ordered (response, precedence, succession and their chain/"
            "alternate variants), unordered (co-existence, choice, exclusive choice), negation (not-succession "
            "etc.), or '*' for all"))] = ["*"],
        support_threshold: Annotated[float, Field(ge=0, le=1, description=(
            "Keep rules that hold in at least this share of traces"))] = 0.1,
        confidence_threshold: Annotated[float, Field(ge=0, le=1, description=(
            "Keep rules whose condition, when met, leads to the rule holding at least this often"))] = 0.0,
        activity: Annotated[str | None, Field(description="Only return rules that involve this activity")] = None,
        sort_by: Annotated[Literal["support", "confidence", "interest", "occurrences"], Field(
            description="Order of the returned rules (descending)")] = "support",
        max_rows: MaxRows = 50,
        force_recompute: Annotated[bool, Field(description=(
            "Mine every trace again instead of only those changed since the last mining"))] = False,
        options: Options = None,
        namespace: Namespace = None,
    ) -> CallToolResult:
        """Discover the rules that the traces of a log follow, as Declare constraints, e.g.
        response(paid, shipped): "every paid is eventually followed by shipped", with the share of
        traces where each rule holds (support) and how reliable it is (confidence).

        Mining is incremental: after the first run, only traces changed since the last mining are
        mined again, so repeated calls are cheap. Use the rules to describe how the process
        normally runs, then siesta_compare_groups (rare_rules) to find traces that break them.
        """
        request = {**(options or {}), "log_name": log_name, "storage_namespace": siesta.ns(namespace),
                   "categories": categories, "support_threshold": support_threshold,
                   "confidence_threshold": confidence_threshold, "force_recompute": force_recompute}
        result = await siesta.task_json(ctx, "POST", "/mining/run", json_body=request)
        if isinstance(result, TaskPending):
            return pending(result, settings=settings)
        rules = [_rule(row) for row in result.get("mined", [])]
        if activity:
            rules = [r for r in rules if activity in (r.get("source"), r.get("target"))]
        out = {"seconds": result.get("time"), **page(rules, max_rows, key="rules", sort_by=sort_by)}
        return respond(out, settings=settings)


def _rule(row: dict[str, Any]) -> dict[str, Any]:
    """Make a mined row readable: numbers as numbers, and the rule as text."""
    rule: dict[str, Any] = {}
    for key, value in row.items():
        if value in ("", None, "null"):
            value = None
        elif key in ("support", "confidence", "interest"):
            value = round(float(value), 4)
        elif key == "occurrences":
            value = int(float(value))
        rule[key] = value
    args = ", ".join(str(a) for a in (rule.get("source"), rule.get("target")) if a is not None)
    return {"rule": f"{rule.get('template')}({args})", **rule}
