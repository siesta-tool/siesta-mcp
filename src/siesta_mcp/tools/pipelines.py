"""Pipelines: graphs of Siesta methods that run on demand or on triggers (a schedule, new events,
another pipeline), with conditions that raise alerts and sinks that deliver results."""
from typing import Annotated, Any, Literal

from mcp.server.mcpserver import Context
from mcp.server.mcpserver.exceptions import ToolError
from mcp.types import CallToolResult
from pydantic import Field

from siesta_mcp.client import SiestaError, TaskPending
from siesta_mcp.core import Registrar, Siesta, file_content, page, pending, respond

PipelineId = Annotated[str, Field(description="Id of a stored pipeline, as listed by siesta_list_pipelines")]

DEFINITION = Annotated[dict[str, Any], Field(description=(
    "Pipeline definition: {name, description?, enabled?, triggers: [...], nodes: [{id, operator, params}], "
    "edges: [{from: 'node.port', to: 'node.port' | 'node.param:<name>', bind?: {...}} | "
    "{from: 'node', to: 'node', kind: 'after'}]}. Operators and their ports: siesta_pipeline_operators; "
    "a worked example: resource siesta://guide/pipelines"))]


def register(reg: Registrar, siesta: Siesta) -> None:
    settings = siesta.settings

    @reg.tool("siesta_pipeline_operators", title="Pipeline building blocks", toolset="pipelines", read_only=True,
              uses=[("pipelines_operators", ())])
    async def siesta_pipeline_operators(
        operator_ids: Annotated[list[str] | None, Field(description=(
            "Operators to describe in full (parameter schema, bindable parameters); omit for the catalog"))] = None,
        include_definition_schema: Annotated[bool, Field(description=(
            "Also return the JSON schema of a whole pipeline definition (triggers, nodes, edges)"))] = False,
    ) -> CallToolResult:
        """List the operators a pipeline is built from: a log source, the query, mining and analysis
        methods, conditions that raise alerts, and sinks (stored result, webhook, Kafka), with
        their input and output ports. Call it with operator_ids for the parameters of the ones
        you use."""
        catalog = await siesta.call("GET", "/pipelines/operators")
        wanted = set(operator_ids or [])
        unknown = wanted - {op["id"] for op in catalog.get("operators", [])}
        if unknown:
            raise ToolError(f"Unknown operator(s): {', '.join(sorted(unknown))}. Call without operator_ids for the list.")
        operators = []
        for op in catalog.get("operators", []):
            if wanted and op["id"] not in wanted:
                continue
            entry: dict[str, Any] = {
                "id": op["id"], "category": op["category"], "description": op["description"],
                "inputs": {p["name"]: {"types": p["types"], "required": p["required"]} for p in op.get("inputs", [])},
                "outputs": {p["name"]: p["types"][0] if p["types"] else None for p in op.get("outputs", [])},
            }
            if wanted:
                entry["params_schema"] = op.get("params_schema")
                entry["bindable_params"] = op.get("bindable")
            else:
                entry["params"] = sorted((op.get("params_schema") or {}).get("properties", {}))
            operators.append(entry)
        out: dict[str, Any] = {"operators": operators, "binding_shapes": catalog.get("binding_shapes")}
        if include_definition_schema:
            out["pipeline_schema"] = catalog.get("pipeline_schema")
        return respond(out, settings=settings)

    @reg.tool("siesta_validate_pipeline", title="Validate a pipeline", toolset="pipelines", read_only=True,
              uses=[("pipelines_validate", ())])
    async def siesta_validate_pipeline(definition: DEFINITION) -> CallToolResult:
        """Check a pipeline definition without storing or running it: every problem is reported
        with the node, edge or trigger it concerns, and the plan shows which steps run in
        parallel. Validate before siesta_save_pipeline."""
        result = await siesta.call("POST", "/pipelines/validate", json_body=definition)
        return respond({k: result.get(k) for k in ("valid", "errors", "warnings", "plan")}, settings=settings)

    @reg.tool("siesta_save_pipeline", title="Create or update a pipeline", toolset="pipelines", read_only=False,
              destructive=False, idempotent=False,
              uses=[("pipelines_create", ()), ("pipelines_update", ("pipeline_id", "version"))])
    async def siesta_save_pipeline(
        definition: DEFINITION,
        pipeline_id: Annotated[str | None, Field(description="Update this pipeline; omit to create a new one")] = None,
        version: Annotated[int | None, Field(description=(
            "With pipeline_id: the version you read (siesta_list_pipelines); refused if it changed since"))] = None,
    ) -> CallToolResult:
        """Store a pipeline so that it can be run by id and, when enabled, started by its triggers
        (schedules, new events in a log, another pipeline finishing). Invalid definitions are
        refused with the list of problems."""
        if pipeline_id is None:
            result = await siesta.call("POST", "/pipelines/create", json_body=definition)
        else:
            if version is None:
                raise ToolError("Updating a pipeline needs the version you read; get it with siesta_list_pipelines.")
            result = await siesta.call("PUT", "/pipelines/update", params={"pipeline_id": pipeline_id,
                                                                            "version": version}, json_body=definition)
        pipeline = result.get("pipeline", {})
        return respond({"pipeline_id": pipeline.get("id"), "version": pipeline.get("version"),
                        "enabled": pipeline.get("enabled"), "warnings": result.get("warnings"),
                        "next_fire_at": result.get("next_fire_at")}, settings=settings)

    @reg.tool("siesta_list_pipelines", title="List pipelines", toolset="pipelines", read_only=True,
              uses=[("pipelines_list", ()), ("pipelines_inspect", ("pipeline_id",))])
    async def siesta_list_pipelines(
        pipeline_id: Annotated[str | None, Field(description="Return this pipeline with its full definition")] = None,
    ) -> CallToolResult:
        """List the stored pipelines with their triggers, last run, next scheduled run and open
        alerts; or, with pipeline_id, one pipeline with its full definition and version."""
        if pipeline_id:
            result = await siesta.call("GET", "/pipelines/inspect", params={"pipeline_id": pipeline_id})
            return respond({k: v for k, v in result.items() if k != "code"}, settings=settings)
        result = await siesta.call("GET", "/pipelines/list")
        return respond({"pipelines": result.get("pipelines", [])}, settings=settings)

    @reg.tool("siesta_run_pipeline", title="Run a pipeline", toolset="pipelines", read_only=False,
              destructive=False, idempotent=False, open_world=True, uses=[("pipelines_run", ("pipeline_id", "spec"))])
    async def siesta_run_pipeline(
        ctx: Context,
        pipeline_id: Annotated[str | None, Field(description="A stored pipeline")] = None,
        definition: Annotated[dict[str, Any] | None, Field(description=(
            "Or a definition to run once without storing it"))] = None,
        max_rows: Annotated[int, Field(ge=1, le=200, description="Rows of each output preview")] = 10,
    ) -> CallToolResult:
        """Run a pipeline now, as one Siesta task, and return the state of each step, the alerts it
        raised and a preview of each output. Read a whole output with siesta_pipeline_output.
        Sinks act for real: a webhook or Kafka sink sends its data."""
        if (pipeline_id is None) == (definition is None):
            raise ToolError("Give either pipeline_id or definition.")
        body = {"pipeline_id": pipeline_id} if pipeline_id else {"spec": definition}
        result = await siesta.task_json(ctx, "POST", "/pipelines/run", json_body=body)
        if isinstance(result, TaskPending):
            return pending(result, settings=settings)
        nodes = {}
        for node_id, node in (result.get("nodes") or {}).items():
            entry = {k: node.get(k) for k in ("operator", "state", "duration", "error", "reason") if node.get(k)}
            if node.get("outputs"):
                entry["outputs"] = _previews(node["outputs"], max_rows)
            nodes[node_id] = entry
        return respond({"pid": result.get("pid"), "state": result.get("state"), "error": result.get("error"),
                        "seconds": result.get("time"), "alerts": result.get("alerts"), "nodes": nodes,
                        "warnings": result.get("warnings")}, settings=settings)

    @reg.tool("siesta_pipeline_output", title="Read a pipeline output", toolset="pipelines", read_only=True,
              uses=[("pipelines_output", ("pid", "node", "port", "as_json"))])
    async def siesta_pipeline_output(
        pid: Annotated[str, Field(description="Pid of the pipeline run")],
        node: Annotated[str, Field(description="Node id")],
        port: Annotated[str, Field(description="Output port of the node, e.g. 'table'")] = "table",
        max_rows: Annotated[int, Field(ge=1, le=1000, description="Most rows of a table to return")] = 100,
    ) -> CallToolResult:
        """Read one output of a step of a pipeline run: a table as rows, a JSON result, or a file
        (a model image)."""
        try:
            outcome = await siesta.client.fetch("/pipelines/output", pid=pid, params={
                "pid": pid, "node": node, "port": port, "as_json": True})
        except SiestaError as e:
            raise ToolError(str(e)) from e
        if outcome.is_json:
            body = outcome.json()
            data = body.get("data")
            out: dict[str, Any] = {"pid": pid, "node": node, "port": port, "type": body.get("type")}
            out.update(page(data, max_rows) if isinstance(data, list) else {"data": data})
            return respond(out, settings=settings)
        content, info = file_content(outcome, max_text_chars=settings.max_result_chars)
        return respond({"node": node, "port": port, **info}, settings=settings, extra=content)

    @reg.tool("siesta_list_alerts", title="List pipeline alerts", toolset="pipelines", read_only=True,
              uses=[("pipelines_alerts", ("pipeline_id", "state"))])
    async def siesta_list_alerts(
        state: Annotated[Literal["open", "acknowledged"] | None, Field(description="Only alerts in this state")] = "open",
        pipeline_id: Annotated[str | None, Field(description="Only alerts of this pipeline")] = None,
        max_rows: Annotated[int, Field(ge=1, le=200, description="Most alerts to return, latest first")] = 20,
    ) -> CallToolResult:
        """List the alerts raised by pipeline conditions (e.g. "3 bottlenecks in orders"), with their
        severity, value, threshold and how many runs raised them."""
        params = {k: v for k, v in {"state": state, "pipeline_id": pipeline_id}.items() if v}
        result = await siesta.call("GET", "/pipelines/alerts", params=params)
        return respond(page(result.get("alerts", []), max_rows, key="alerts"), settings=settings)

    @reg.tool("siesta_acknowledge_alert", title="Acknowledge an alert", toolset="pipelines", read_only=False,
              destructive=False, idempotent=True, uses=[("pipelines_acknowledge_alert", ("alert_id",))])
    async def siesta_acknowledge_alert(
        alert_id: Annotated[str, Field(description="Id of the alert, from siesta_list_alerts")],
    ) -> CallToolResult:
        """Mark an alert as handled. If its condition fires again, a new alert is opened."""
        result = await siesta.call("POST", "/pipelines/acknowledge_alert", params={"alert_id": alert_id})
        return respond({k: result.get(k) for k in ("alert_id", "state", "acknowledged_at", "message")},
                       settings=settings)

    @reg.tool("siesta_set_pipeline_enabled", title="Enable or disable a pipeline", toolset="pipelines",
              read_only=False, destructive=False, idempotent=True,
              uses=[("pipelines_set_enabled", ("pipeline_id", "enabled"))])
    async def siesta_set_pipeline_enabled(
        pipeline_id: PipelineId,
        enabled: Annotated[bool, Field(description="Whether its triggers start it")],
    ) -> CallToolResult:
        """Turn the triggers of a pipeline on or off. A disabled pipeline can still be run by hand."""
        result = await siesta.call("POST", "/pipelines/set_enabled", params={"pipeline_id": pipeline_id,
                                                                             "enabled": enabled})
        pipeline = result.get("pipeline", {})
        return respond({"pipeline_id": pipeline.get("id"), "enabled": pipeline.get("enabled"),
                        "version": pipeline.get("version"), "next_fire_at": result.get("next_fire_at")},
                       settings=settings)


def _previews(outputs: dict[str, Any], max_rows: int) -> dict[str, Any]:
    """Shorten the previews in the output summaries of a node."""
    shortened = {}
    for port, summary in outputs.items():
        if isinstance(summary, dict):
            summary = {k: (v[:max_rows] if isinstance(v, list) else v) for k, v in summary.items()}
        shortened[port] = summary
    return shortened
