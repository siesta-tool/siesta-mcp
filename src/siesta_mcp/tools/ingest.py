"""Getting data into Siesta: indexing a log file, generating a synthetic log."""
import mimetypes
from pathlib import Path
from typing import Annotated, Any, Literal

from mcp.server.mcpserver import Context
from mcp.server.mcpserver.exceptions import ToolError
from mcp.types import CallToolResult
from pydantic import Field

from siesta_mcp.client import TaskPending
from siesta_mcp.core import Registrar, Siesta, pending, respond
from siesta_mcp.settings import Settings
from siesta_mcp.tools import Namespace, Options

MAX_INLINE_CHARS = 5_000_000

Column = Annotated[str | list[str] | None, Field(description=(
    "Column (CSV) or key (JSON) of the file; a list of columns is joined into one value"))]


def register(reg: Registrar, siesta: Siesta) -> None:
    settings = siesta.settings

    @reg.tool("siesta_index_log", title="Index an event log file", toolset="ingest", read_only=False,
              destructive=False, idempotent=False,
              uses=[("indexing_upload", ("log_file", "log_name", "storage_namespace", "clear_existing")),
                    ("indexing_run", ("log_name", "storage_namespace", "field_mappings", "lookback")),
                    ("indexing_delete_batch", ("batch", "log_name", "storage_namespace"))])
    async def siesta_index_log(
        log_name: Annotated[str, Field(description="Name of the log in Siesta: a new name, or an existing log to "
                                                   "add events to")],
        ctx: Context,
        file_path: Annotated[str | None, Field(description=(
            "Path of a CSV, XES or JSON file on the machine where this MCP server runs"))] = None,
        content: Annotated[str | None, Field(description=(
            "The file's content, for small logs (at most 5 MB); give file_format with it"))] = None,
        file_format: Annotated[Literal["csv", "xes", "json"] | None, Field(description=(
            "Format of the file; taken from the file extension if omitted"))] = None,
        trace_id_column: Column = None,
        activity_column: Column = None,
        timestamp_column: Column = None,
        attribute_columns: Annotated[list[str] | None, Field(description=(
            "Columns to keep as event attributes (for filters and group comparisons); omit to keep all others"))
        ] = None,
        clear_existing: Annotated[bool, Field(description=(
            "Delete everything stored for the log first (needs the admin toolset)"))] = False,
        options: Options = None,
        namespace: Namespace = None,
    ) -> CallToolResult:
        """Load an event log into Siesta so that every other tool can use it.

        Every event needs a trace (case) id, an activity name and a timestamp: map them with
        trace_id_column, activity_column and timestamp_column. For CSV and JSON they default to
        columns named trace_id, activity and timestamp; XES files need no mapping. Timestamps may
        be ISO 8601 or Unix seconds.

        Indexing an existing log adds the file's events to it (incremental indexing): give it a
        file with only the new events, since the same events indexed twice are stored twice. The
        file is indexed completely or not at all."""
        if clear_existing and not settings.destructive_allowed:
            raise ToolError("clear_existing deletes the stored log and is only allowed when the MCP server runs "
                            "with the admin toolset (--toolsets ...,admin). Index into a new log_name instead.")
        name, data, fmt = _read_input(settings, log_name, file_path, content, file_format)
        ns = siesta.ns(namespace)

        mime = mimetypes.guess_type(name)[0] or "application/octet-stream"
        upload = await siesta.task_json(
            ctx, "POST", "/indexing/upload", files={"log_file": (name, data, mime)},
            data={"log_name": log_name, "storage_namespace": ns, "clear_existing": str(clear_existing).lower()})
        if isinstance(upload, TaskPending):
            return pending(upload, settings=settings)
        batch = upload.get("batch")

        request: dict[str, Any] = {**(options or {}), "log_name": log_name, "storage_namespace": ns}
        mapping = _mapping(fmt, trace_id_column, activity_column, timestamp_column, attribute_columns)
        if mapping is not None:
            request["field_mappings"] = {fmt: mapping}
        try:
            run = await siesta.task_json(ctx, "POST", "/indexing/run", json_body=request)
        except ToolError as e:
            # Leave nothing pending: the next attempt would otherwise index this file as well.
            await _discard(siesta, ctx, batch, log_name, ns)
            raise ToolError(f"Indexing {name} failed and the file was discarded: {e}. Check the column mapping "
                            f"(trace_id_column, activity_column, timestamp_column) against the file's header.") from e
        if isinstance(run, TaskPending):
            return pending(run, settings=settings)
        return respond({"log_name": log_name, "namespace": ns, "file": name, "indexed_batches": run.get("batches"),
                        "seconds": run.get("time"), "message": run.get("message"),
                        "next_step": "Call siesta_describe_log to see its activities and attributes."},
                       settings=settings)

    @reg.tool("siesta_generate_log", title="Generate a synthetic event log", toolset="ingest", read_only=False,
              destructive=False, idempotent=True,
              uses=[("generation_run", ("log_name", "storage_namespace", "reference", "specification", "engine",
                                        "num_traces", "seed", "index", "output_format"))])
    async def siesta_generate_log(
        log_name: Annotated[str, Field(description="Name of the new log (must not exist)")],
        ctx: Context,
        reference_log: Annotated[str | None, Field(description=(
            "Indexed log to imitate: its activities, control flow, durations and attributes are learnt"))] = None,
        activities: Annotated[list[str] | None, Field(description=(
            "Without reference_log: the activities of a random process to generate"))] = None,
        process_tree: Annotated[str | None, Field(description=(
            "Without reference_log: the process as a pm4py process tree, e.g. \"->('a', X('b', 'c'), 'd')\""))
        ] = None,
        engine: Annotated[Literal["auto", "markov", "process_tree", "variants"], Field(description=(
            "markov: learnt sequences of activities; process_tree: a discovered or given model; variants: resample "
            "the reference variants"))] = "auto",
        num_traces: Annotated[int, Field(ge=1, le=5_000_000, description="Number of traces to generate")] = 1000,
        seed: Annotated[int | None, Field(description="Seed, for a reproducible log")] = 42,
        index: Annotated[bool, Field(description="Index the new log at once, so the other tools can use it")] = True,
        options: Options = None,
        namespace: Namespace = None,
    ) -> CallToolResult:
        """Generate a synthetic event log: either a log that imitates an indexed one (for testing,
        sharing without the real data, or what-if volumes), or one from a specification of
        activities or a process tree.

        options takes the further settings of the generator, e.g. {"anonymize": true},
        {"timestamps": {"mode": "range", "min_duration": 60, "max_duration": 600}},
        {"constraints": [{"template": "response", "source": "a", "target": "b"}]} or
        {"attributes": [{"name": "region", "values": ["north", "south"]}]}."""
        if bool(reference_log) == bool(activities or process_tree):
            raise ToolError("Give either reference_log (imitate a log) or activities / process_tree (a specification).")
        ns = siesta.ns(namespace)
        request: dict[str, Any] = {**(options or {}), "log_name": log_name, "storage_namespace": ns,
                                   "engine": engine, "num_traces": num_traces, "seed": seed, "index": index}
        if request.get("overwrite") and not settings.destructive_allowed:
            raise ToolError("overwrite deletes an existing log and needs the admin toolset. Choose a new log_name.")
        if reference_log:
            request["reference"] = {**request.get("reference", {}), "log_name": reference_log, "storage_namespace": ns}
        else:
            spec = {"activities": activities, "process_tree": process_tree}
            request["specification"] = {**request.get("specification", {}), **{k: v for k, v in spec.items() if v}}
        result = await siesta.task_json(ctx, "POST", "/generation/run", json_body=request)
        if isinstance(result, TaskPending):
            return pending(result, settings=settings)
        keep = ("log_name", "storage_namespace", "engine", "seed", "traces", "new_traces", "events", "variants",
                "activities", "attributes", "first_timestamp", "last_timestamp", "process_tree", "evaluation",
                "warnings", "indexed", "time")
        return respond({k: result.get(k) for k in keep if k in result}, settings=settings)


def _read_input(settings: Settings, log_name: str, file_path: str | None, content: str | None,
                file_format: str | None) -> tuple[str, bytes, str]:
    """Return the file name, bytes and format of the log to upload."""
    if (file_path is None) == (content is None):
        raise ToolError("Give exactly one of file_path and content.")
    if content is not None:
        if not file_format:
            raise ToolError("With content, give file_format ('csv', 'xes' or 'json').")
        if len(content) > MAX_INLINE_CHARS:
            raise ToolError("content is limited to 5 MB; save the log to a file and give file_path.")
        return f"{log_name}.{file_format}", content.encode("utf-8"), file_format

    path = Path(file_path).expanduser()
    if settings.file_roots is not None:
        resolved = path.resolve()
        if not any(resolved.is_relative_to(root) for root in settings.file_roots):
            roots = ", ".join(str(r) for r in settings.file_roots) or "none: file access is disabled"
            raise ToolError(f"{file_path} is outside the directories this MCP server may read ({roots}). "
                            f"Pass the log as content, or restart the server with --file-root.")
    if not path.is_file():
        raise ToolError(f"There is no file {file_path} on the machine where the Siesta MCP server runs.")
    fmt = file_format or {".csv": "csv", ".xes": "xes", ".json": "json", ".jsonl": "json"}.get(path.suffix.lower())
    if fmt is None:
        raise ToolError(f"Cannot tell the format of {path.name} from its extension; give file_format.")
    return path.name, path.read_bytes(), fmt


def _mapping(fmt: str, trace_id: Any, activity: Any, timestamp: Any, attributes: list[str] | None
             ) -> dict[str, Any] | None:
    """Return the field mapping for the file's format, or ``None`` to use Siesta's default (XES)."""
    if fmt == "xes" and not any((trace_id, activity, timestamp, attributes)):
        return None
    defaults = {"xes": ("concept:name", "concept:name", "time:timestamp")}.get(fmt, ("trace_id", "activity", "timestamp"))
    return {"trace_id": trace_id or defaults[0], "activity": activity or defaults[1],
            "start_timestamp": timestamp or defaults[2], "position": None,
            "attributes": attributes if attributes is not None else ["*"]}


async def _discard(siesta: Siesta, ctx: Context, batch: str | None, log_name: str, namespace: str) -> None:
    if not batch:
        return
    try:
        await siesta.task(ctx, "DELETE", "/indexing/delete_batch",
                          params={"batch": batch, "log_name": log_name, "storage_namespace": namespace})
    except ToolError:
        pass  # The batch stays pending; it is listed by /indexing/batches.
