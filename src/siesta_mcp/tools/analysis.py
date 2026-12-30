"""Analyses of a log: bottlenecks, durations, loops, flows, deviations, group comparisons and
process models. Each tool runs one ``/analyser/<method>`` endpoint."""
from typing import Annotated, Any, Literal

from mcp.server.mcpserver import Context
from mcp.server.mcpserver.exceptions import ToolError
from mcp.types import CallToolResult
from pydantic import Field

from siesta_mcp.client import TaskPending
from siesta_mcp.core import Registrar, Siesta, file_content, page, pending, respond, typed
from siesta_mcp.tools import GroupingKey, LogName, MaxRows, MinTimestamp, Namespace, Options

COMMON = ("log_name", "storage_namespace", "min_timestamp")

SplitBy = Annotated[str, Field(description=(
    "What splits the traces into two groups: 'activity' (traces containing an activity) or an attribute key"))]
TargetValues = Annotated[list[str], Field(min_length=1, description=(
    "Values of split_by that put a trace in the target group, e.g. ['rejected']; every other trace is in the "
    "rest group"))]
def legend(split_by: str, target_values: list[str]) -> dict[str, str]:
    """How the columns of a group comparison name the two groups."""
    return {"label_1 / _1": f"target group: traces whose {split_by} is one of {target_values}",
            "label_0 / _0": "the rest of the traces"}


EndTime = Annotated[str | None, Field(description=(
    "Attribute holding each event's end time, to measure activity durations; omit to measure the time "
    "between consecutive events"))]


def register(reg: Registrar, siesta: Siesta) -> None:
    settings = siesta.settings

    async def analyse(ctx: Context, method: str, body: dict[str, Any], options: dict | None) -> dict | TaskPending:
        request = {**(options or {}), **{k: v for k, v in body.items() if v is not None}}
        request["storage_namespace"] = siesta.ns(request.get("storage_namespace"))
        for key in ("return_csv", "output_format", "output_path"):  # This server needs JSON.
            request.pop(key, None)
        return await siesta.task_json(ctx, "POST", f"/analyser/{method}", json_body=request)

    def rows_result(result: dict | TaskPending, max_rows: int, *, key: str = "data", sort_by: str | None = None,
                    hoist: tuple[str, ...] = (), drop: tuple[str, ...] = (),
                    groups: dict[str, str] | None = None) -> CallToolResult:
        """Page the rows of an analysis. Columns in ``hoist``, which repeat one value on every row,
        are reported once; columns in ``drop`` are redundant and left out."""
        if isinstance(result, TaskPending):
            return pending(result, settings=settings)
        extra = {k: v for k, v in result.items() if k not in (key, "code")}
        rows = typed(result.get(key, []))
        for column in hoist:
            if rows and isinstance(rows[0], dict) and column in rows[0]:
                extra[column] = rows[0][column]
        rows = [{k: v for k, v in row.items() if k not in hoist and k not in drop} if isinstance(row, dict) else row
                for row in rows]
        if groups:
            extra["groups"] = groups
        return respond({**extra, **page(rows, max_rows, sort_by=sort_by)}, settings=settings)

    @reg.tool("siesta_find_bottlenecks", title="Find bottlenecks", toolset="core", read_only=True,
              uses=[("analyser_bottlenecks", (*COMMON, "end_time", "grouping_key", "top_k", "support_threshold",
                                              "sigma_multiplier", "order_by"))])
    async def siesta_find_bottlenecks(
        log_name: LogName,
        ctx: Context,
        top_k: Annotated[int, Field(ge=1, le=500, description="Number of activity pairs to return")] = 10,
        order_by: Annotated[Literal["impact_score", "avg_duration_sec", "median_duration_sec"], Field(
            description="impact_score weighs duration by how many traces are affected")] = "impact_score",
        support_threshold: Annotated[float, Field(ge=0, le=1, description=(
            "Only pairs occurring in at least this share of traces count as common"))] = 0.0,
        sigma_multiplier: Annotated[float, Field(gt=0, description=(
            "A common pair is flagged is_bottleneck when its average duration exceeds mean + this many "
            "standard deviations"))] = 3.0,
        end_time: EndTime = None,
        grouping_key: GroupingKey = None,
        min_timestamp: MinTimestamp = None,
        options: Options = None,
        namespace: Namespace = None,
    ) -> CallToolResult:
        """Find the slowest transitions of a process: the pairs of consecutive activities that take
        longest, ranked by their impact (duration x number of traces affected), with average and
        median durations in seconds and an is_bottleneck flag for statistically unusual ones.

        A good first step when asked why a process is slow. Follow up with
        siesta_temporal_deviations on the slowest pairs to see whether their duration explains an
        outcome."""
        body = {"log_name": log_name, "storage_namespace": namespace, "top_k": top_k, "order_by": order_by,
                "support_threshold": support_threshold, "sigma_multiplier": sigma_multiplier,
                "end_time": end_time, "grouping_key": grouping_key, "min_timestamp": min_timestamp}
        return rows_result(await analyse(ctx, "bottlenecks", body, options), top_k,
                           hoist=("bottleneck_cutoff_sec", "bottleneck_cutoff_human"),
                           drop=("min_duration_human", "max_duration_human", "median_duration_human"))

    @reg.tool("siesta_activity_durations", title="Durations of activities or traces", toolset="core",
              read_only=True, uses=[("analyser_durations", (*COMMON, "duration_mode", "end_time", "grouping_key",
                                                            "per_group"))])
    async def siesta_activity_durations(
        log_name: LogName,
        ctx: Context,
        mode: Annotated[Literal["activity", "group"], Field(description=(
            "activity: average/min/max duration per activity; group: total duration of each trace (or group)"))
        ] = "activity",
        per_group: Annotated[bool, Field(description="activity mode: one row per (trace or group, activity)")] = False,
        end_time: EndTime = None,
        grouping_key: GroupingKey = None,
        min_timestamp: MinTimestamp = None,
        max_rows: MaxRows = 50,
        options: Options = None,
        namespace: Namespace = None,
    ) -> CallToolResult:
        """Compute how long activities take (per activity type) or how long traces take from first
        to last event (per trace, or per group of an attribute such as a resource). Durations are
        in seconds."""
        body = {"log_name": log_name, "storage_namespace": namespace, "duration_mode": mode, "per_group": per_group,
                "end_time": end_time, "grouping_key": grouping_key, "min_timestamp": min_timestamp}
        return rows_result(await analyse(ctx, "durations", body, options), max_rows)

    @reg.tool("siesta_detect_loops", title="Detect loops and rework", toolset="core", read_only=True,
              uses=[("analyser_loop_detection", (*COMMON, "grouping_key", "support_threshold", "top_k",
                                                 "include_repeats"))])
    async def siesta_detect_loops(
        log_name: LogName,
        ctx: Context,
        top_k: Annotated[int, Field(ge=1, le=500, description="Most loops to return, by support")] = 10,
        support_threshold: Annotated[float | None, Field(ge=0, le=1, description=(
            "Only loops occurring in at least this share of traces"))] = None,
        include_repeats: Annotated[bool, Field(description=(
            "Also search for repeated blocks of several activities (slower)"))] = True,
        grouping_key: GroupingKey = None,
        min_timestamp: MinTimestamp = None,
        options: Options = None,
        namespace: Namespace = None,
    ) -> CallToolResult:
        """Find rework in a process: self-loops (an activity repeated immediately), cycles
        (A -> ... -> A) and repeated blocks of activities, with the share of traces affected and how
        much time and how many events they cost per trace."""
        body = {"log_name": log_name, "storage_namespace": namespace, "top_k": top_k,
                "support_threshold": support_threshold, "include_repeats": include_repeats,
                "grouping_key": grouping_key, "min_timestamp": min_timestamp}
        result = await analyse(ctx, "loop_detection", body, options)
        if isinstance(result, TaskPending):
            return pending(result, settings=settings)
        out = {key: page(typed(result.get(key, [])), top_k)
               for key in ("self_loops", "non_self_loops", "repeated_patterns")}
        return respond(out, settings=settings)

    @reg.tool("siesta_directly_follows", title="Directly-follows relations", toolset="core", read_only=True,
              uses=[("analyser_directly_follows", (*COMMON, "end_time", "support_threshold", "filter_out"))])
    async def siesta_directly_follows(
        log_name: LogName,
        ctx: Context,
        support_threshold: Annotated[float | None, Field(ge=0, le=1, description=(
            "Keep pairs whose support is at least this (or at most, with rare_only)"))] = None,
        rare_only: Annotated[bool, Field(description="Keep the pairs at or below support_threshold instead")] = False,
        end_time: EndTime = None,
        min_timestamp: MinTimestamp = None,
        max_rows: MaxRows = 50,
        options: Options = None,
        namespace: Namespace = None,
    ) -> CallToolResult:
        """List which activity is directly followed by which, with the share of traces where it
        happens and the time in between (seconds). The edges of the process map, as a table; use
        rare_only to spot unusual transitions."""
        body = {"log_name": log_name, "storage_namespace": namespace, "support_threshold": support_threshold,
                "filter_out": rare_only, "end_time": end_time, "min_timestamp": min_timestamp}
        return rows_result(await analyse(ctx, "directly_follows", body, options), max_rows, sort_by="support")

    @reg.tool("siesta_attribute_deviations", title="Find anomalous attribute values", toolset="core",
              read_only=True, uses=[("analyser_attribute_deviations", (*COMMON, "steps", "excluded_attributes",
                                                                       "on_rare"))])
    async def siesta_attribute_deviations(
        log_name: LogName,
        ctx: Context,
        steps: Annotated[list[Literal[0, 1, 2, 3, 4]], Field(description=(
            "Checks to run: 0 globally rare values, 1 unusual for the activity, 2 unusual for the position in the "
            "trace, 3 unusual after the preceding activities, 4 rare value changes within a trace"))] = [0, 1, 2, 3, 4],
        excluded_attributes: Annotated[list[str] | None, Field(description="Attributes to ignore")] = None,
        only_rule_violations: Annotated[float | None, Field(ge=0, le=1, description=(
            "Only analyse traces that break an ordered rule holding in at least this share of traces"))] = None,
        min_timestamp: MinTimestamp = None,
        max_rows: MaxRows = 50,
        options: Options = None,
        namespace: Namespace = None,
    ) -> CallToolResult:
        """Find events whose attribute values are anomalous: values that are rare, unusual for their
        activity or position, or unusual numbers (robust z-score), e.g. an unusually high cost or a
        resource that never handles this activity."""
        body = {"log_name": log_name, "storage_namespace": namespace, "steps": steps,
                "excluded_attributes": excluded_attributes, "on_rare": only_rule_violations,
                "min_timestamp": min_timestamp}
        result = await analyse(ctx, "attribute_deviations", body, options)
        return rows_result(result, max_rows, key="deviations")

    @reg.tool("siesta_temporal_deviations", title="Timing that separates two groups", toolset="core",
              read_only=True, uses=[("analyser_temporal_deviations", (*COMMON, "separating_key",
                                                                      "separating_groups", "activity_pairs"))])
    async def siesta_temporal_deviations(
        log_name: LogName,
        split_by: SplitBy,
        target_values: TargetValues,
        ctx: Context,
        activity_pairs: Annotated[list[list[str]] | None, Field(description=(
            "[source, target] pairs to test, e.g. from siesta_find_bottlenecks; omit to test the most frequent"))
        ] = None,
        min_timestamp: MinTimestamp = None,
        max_rows: MaxRows = 50,
        options: Options = None,
        namespace: Namespace = None,
    ) -> CallToolResult:
        """Find time thresholds between two activities that separate the target group of traces
        from the rest, e.g. "when review -> approve takes over 2 days, the application is rejected
        far more often". Each row is a pair, a threshold and how unbalanced the groups are on each
        side of it."""
        body = {"log_name": log_name, "storage_namespace": namespace, "separating_key": split_by,
                "separating_groups": [target_values], "activity_pairs": activity_pairs,
                "min_timestamp": min_timestamp}
        return rows_result(await analyse(ctx, "temporal_deviations", body, options), max_rows,
                           groups=legend(split_by, target_values))

    @reg.tool("siesta_compare_groups", title="Compare two groups of traces", toolset="core", read_only=True,
              uses=[("analyser_ngrams", ("log_name", "storage_namespace", "separating_key", "separating_groups",
                                         "support_threshold", "method_params")),
                    ("analyser_rare_rules", ("log_name", "storage_namespace", "separating_key", "separating_groups",
                                             "support_threshold")),
                    ("analyser_targeted_rules", ("log_name", "storage_namespace", "separating_key",
                                                 "separating_groups", "support_threshold", "method_params"))])
    async def siesta_compare_groups(
        log_name: LogName,
        method: Annotated[Literal["ngrams", "rare_rules", "targeted_rules"], Field(description=(
            "ngrams: activity sequences more frequent in one group; rare_rules: rules that are rare overall but "
            "occur in the target group; targeted_rules: rules characteristic of the target group"))],
        split_by: SplitBy,
        target_values: TargetValues,
        ctx: Context,
        support_threshold: Annotated[float | None, Field(ge=0, le=1, description=(
            "ngrams: minimum support; rare_rules: ceiling of global support that counts as rare (Siesta default "
            "0.1); targeted_rules: minimum share of target traces a rule must cover (default 0.8)"))] = None,
        n: Annotated[int, Field(ge=1, le=10, description="ngrams: length of the sequences")] = 2,
        max_rows: MaxRows = 50,
        namespace: Namespace = None,
    ) -> CallToolResult:
        """Explain what distinguishes one group of traces from the others, e.g. failed vs.
        successful cases, or one channel vs. the rest: the activity sequences or the rules that
        are characteristic of the target group."""
        body: dict[str, Any] = {"log_name": log_name, "storage_namespace": namespace, "separating_key": split_by,
                                "separating_groups": [target_values], "support_threshold": support_threshold}
        if method == "ngrams":
            body["method_params"] = {"n": n}
        return rows_result(await analyse(ctx, method, body, None), max_rows, groups=legend(split_by, target_values))

    @reg.tool("siesta_discover_process_model", title="Discover a process model", toolset="core", read_only=True,
              uses=[(f"analyser_{m}", (*COMMON, "noise_threshold", "output_format", "end_time"))
                    for m in ("dfg_model", "bpmn", "petri_net")])
    async def siesta_discover_process_model(
        log_name: LogName,
        ctx: Context,
        notation: Annotated[Literal["dfg", "bpmn", "petri_net"], Field(description=(
            "dfg: process map of observed transitions; bpmn: BPMN model (Inductive Miner); petri_net: sound Petri "
            "net (Inductive Miner)"))] = "bpmn",
        output: Annotated[Literal["image", "model"], Field(description=(
            "image: a PNG to look at; model: the model file as text (DFG XML, BPMN 2.0 XML or PNML)"))] = "image",
        noise_threshold: Annotated[float, Field(ge=0, le=1, description=(
            "Share of infrequent paths to leave out; raise it (e.g. 0.2) for a readable model of a messy log"))] = 0.0,
        end_time: EndTime = None,
        min_timestamp: MinTimestamp = None,
        namespace: Namespace = None,
    ) -> CallToolResult:
        """Discover the model of the process from its log: what happens in which order, with
        choices, parallelism and loops. Returns the model as an image, or as a BPMN, PNML or XML
        file to save or process further."""
        method = {"dfg": "dfg_model", "bpmn": "bpmn", "petri_net": "petri_net"}[notation]
        request = {"log_name": log_name, "storage_namespace": siesta.ns(namespace), "noise_threshold": noise_threshold,
                   "output_format": "png" if output == "image" else "model"}
        request.update({k: v for k, v in {"end_time": end_time, "min_timestamp": min_timestamp}.items() if v})
        outcome = await siesta.task(ctx, "POST", f"/analyser/{method}", json_body=request)
        if isinstance(outcome, TaskPending):
            return pending(outcome, settings=settings)
        if outcome.is_json:
            raise ToolError(f"Siesta returned no model file for {log_name} (task {outcome.pid}).")
        content, info = file_content(outcome, max_text_chars=settings.max_result_chars)
        info.update({"log_name": log_name, "notation": notation, "output": output})
        return respond(info, settings=settings, extra=content)
