"""What every tool shares: the Siesta client, the registration of tools by toolset, and the
shaping of results for an agent (actionable errors, bounded size, pids of unfinished tasks)."""
import base64
import json
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Callable

from mcp.server import MCPServer
from mcp.server.mcpserver import Context
from mcp.server.mcpserver.exceptions import ToolError
from mcp.types import CallToolResult, ContentBlock, ImageContent, TextContent, ToolAnnotations

from siesta_mcp.client import SiestaClient, SiestaError, TaskOutcome, TaskPending, failure_of
from siesta_mcp.settings import Settings

# The REST operations each tool calls, and the request fields it sets, keyed by tool name. The
# tests check them against openapi.json, so that a change of the API contract that breaks a tool
# fails CI instead of failing an agent.
CONTRACT: dict[str, list[tuple[str, tuple[str, ...]]]] = {}


@dataclass
class Siesta:
    """The state shared by the tools of one MCP server."""
    settings: Settings
    transport: Any = None  # An httpx transport, for tests.
    _client: SiestaClient | None = field(default=None, init=False)

    @property
    def client(self) -> SiestaClient:
        if self._client is None:
            self._client = SiestaClient(self.settings.url, timeout=self.settings.request_timeout,
                                        poll_seconds=self.settings.poll_seconds, transport=self.transport,
                                        admin_token=self.settings.admin_token)
        return self._client

    def ns(self, namespace: str | None) -> str:
        return namespace or self.settings.namespace

    async def aclose(self) -> None:
        if self._client is not None:
            await self._client.aclose()
            self._client = None

    # ------------------------------------------------------------------
    # Calling Siesta from a tool
    # ------------------------------------------------------------------

    async def call(self, method: str, path: str, **request: Any) -> Any:
        """Call an endpoint that is not run as a task; failures become tool errors."""
        try:
            return await self.client.call(method, path, **request)
        except SiestaError as e:
            raise ToolError(str(e)) from e

    async def task(self, ctx: Context | None, method: str, path: str, **request: Any) -> TaskOutcome | TaskPending:
        """Run an endpoint as a Siesta task, reporting its log lines as MCP progress.

        Returns:
            The successful outcome, or ``TaskPending`` if the task runs longer than the server waits.

        Raises:
            ToolError: If the request is rejected or the task fails.
        """
        async def progress(elapsed: float, message: str | None) -> None:
            if ctx is not None:
                await ctx.report_progress(round(elapsed, 1), None, message)

        try:
            outcome = await self.client.run(method, path, wait_seconds=self.settings.wait_seconds,
                                            on_progress=progress, **request)
        except SiestaError as e:
            raise ToolError(str(e)) from e
        if isinstance(outcome, TaskOutcome):
            check(outcome)
        return outcome

    async def task_json(self, ctx: Context | None, method: str, path: str, **request: Any) -> Any | TaskPending:
        """Like ``task``, returning the JSON body of a successful outcome."""
        outcome = await self.task(ctx, method, path, **request)
        if isinstance(outcome, TaskPending):
            return outcome
        if not outcome.is_json:
            raise ToolError(f"Expected JSON from {path}, got {outcome.media_type} (task {outcome.pid}).")
        return outcome.json()


def check(outcome: TaskOutcome) -> None:
    """Raise a tool error if the task failed."""
    message = failure_of(outcome)
    if message is not None:
        raise ToolError(f"{message} (Siesta task {outcome.pid}; siesta_check_task shows its log.)")


# ----------------------------------------------------------------------
# Registration
# ----------------------------------------------------------------------

@dataclass
class Registrar:
    """Registers the tools of the enabled toolsets, with their annotations.

    In read-only mode, only tools marked ``read_only`` are registered.
    """
    mcp: MCPServer
    settings: Settings
    registered: list[str] = field(default_factory=list)

    def tool(self, name: str, *, title: str, toolset: str, read_only: bool, destructive: bool = False,
             idempotent: bool = False, open_world: bool = False,
             uses: list[tuple[str, tuple[str, ...]]] | None = None, description: str | None = None) -> Callable:
        """Decorator registering a tool if its toolset is enabled.

        Args:
            uses: The REST operations the tool calls, as (operation id, request fields).
            description: The description, if not the function's docstring.
            open_world: Whether the tool may reach beyond Siesta (e.g. a pipeline's webhook sink).
        """
        CONTRACT[name] = list(uses or [])

        def decorator(fn: Callable) -> Callable:
            if toolset not in self.settings.toolsets or (self.settings.read_only and not read_only):
                return fn
            annotations = ToolAnnotations(
                title=title, read_only_hint=read_only, destructive_hint=None if read_only else destructive,
                idempotent_hint=True if read_only else idempotent, open_world_hint=open_world)
            self.mcp.add_tool(fn, name=name, title=title, description=description, annotations=annotations,
                              structured_output=False)
            self.registered.append(name)
            return fn

        return decorator


# ----------------------------------------------------------------------
# Results
# ----------------------------------------------------------------------

def respond(data: Any, *, settings: Settings, extra: list[ContentBlock] | None = None) -> CallToolResult:
    """Build a tool result: the data as JSON text and as structured content, within the size budget."""
    data = fit(data, settings.max_result_chars)
    text = json.dumps(data, ensure_ascii=False, default=str)
    structured = data if isinstance(data, dict) else {"result": data}
    return CallToolResult(content=[TextContent(type="text", text=text), *(extra or [])], structured_content=structured)


def pending_data(task: TaskPending) -> dict[str, Any]:
    """What an agent needs about a task that outlived the wait: its pid, and how to follow it."""
    return {
        "status": "pending",
        "pid": task.pid,
        "state": task.state,
        "waited_seconds": round(task.waited),
        "last_log_message": task.last_message,
        "next_step": f"The Siesta task is still {task.state}. Call siesta_check_task with pid '{task.pid}' "
                     f"(wait_seconds up to 600) to get its result, or siesta_cancel_task to stop it.",
    }


def pending(task: TaskPending, *, settings: Settings) -> CallToolResult:
    """The result of a tool whose task outlived the wait."""
    return respond(pending_data(task), settings=settings)


def page(rows: list[Any], limit: int, *, key: str = "rows", sort_by: str | None = None,
         descending: bool = True) -> dict[str, Any]:
    """Return at most ``limit`` rows, optionally sorted, with the total and whether rows were left out."""
    rows = list(rows)
    if sort_by:
        rows.sort(key=lambda row: _sort_key(row.get(sort_by) if isinstance(row, dict) else None), reverse=descending)
    limit = max(int(limit), 0)
    result: dict[str, Any] = {"total_rows": len(rows), "returned_rows": min(len(rows), limit), key: rows[:limit]}
    if len(rows) > limit:
        result["truncated"] = True
    return result


def typed(rows: list[Any]) -> list[Any]:
    """Turn the values of rows read from CSV ("12.5", "True", "") into numbers, booleans and nulls."""
    return [{key: _typed(value) for key, value in row.items()} if isinstance(row, dict) else row for row in rows]


def _typed(value: Any) -> Any:
    if not isinstance(value, str):
        return value
    if value in ("", "null", "None", "nan", "NaN"):
        return None
    if value in ("True", "true", "False", "false"):
        return value in ("True", "true")
    try:
        number = float(value)
    except ValueError:
        return value
    return int(number) if number.is_integer() and "." not in value and "e" not in value.lower() else number


def fit(data: Any, max_chars: int) -> Any:
    """Shorten the longest lists of ``data`` until its JSON fits in ``max_chars`` characters.

    Every shortened list is reported in ``truncated_lists`` (when ``data`` is a dictionary), so
    that the agent knows to narrow the request rather than to trust the rows as complete.
    """
    if len(json.dumps(data, default=str)) <= max_chars:
        return data
    data = json.loads(json.dumps(data, default=str))
    original: dict[str, int] = {}
    shortened: dict[str, list] = {}
    for _ in range(60):
        if len(json.dumps(data)) <= max_chars:
            break
        path, items = _longest_list(data, "$")
        if items is None:
            break
        original.setdefault(path, len(items))
        shortened[path] = items
        del items[len(items) // 2:]
    if isinstance(data, dict):
        data["truncated_lists"] = [f"{path}: kept {len(shortened[path])} of {n}" for path, n in original.items()]
        data["truncation_hint"] = ("The result was shortened to fit the agent's context. Narrow the request "
                                   "(thresholds, top_k, max_rows) or use siesta_run_sql to page through the data.")
    return data


def _longest_list(value: Any, path: str) -> tuple[str, list | None]:
    best: tuple[str, list | None, int] = (path, None, -1)
    stack = [(path, value)]
    while stack:
        here, item = stack.pop()
        if isinstance(item, list):
            size = len(json.dumps(item))
            if size > best[2] and len(item) > 1:
                best = (here, item, size)
            stack.extend((f"{here}[{i}]", child) for i, child in enumerate(item[:50]))
        elif isinstance(item, dict):
            stack.extend((f"{here}.{key}", child) for key, child in item.items())
    return best[0], best[1]


def _sort_key(value: Any) -> tuple[int, Any]:
    """Sort numbers (also numeric strings) before anything else; missing values last."""
    if value is None:
        return (0, 0)
    try:
        return (2, float(value))
    except (TypeError, ValueError):
        return (1, str(value))


def epoch_to_iso(value: Any) -> str | None:
    if value is None:
        return None
    return datetime.fromtimestamp(int(value), tz=timezone.utc).isoformat().replace("+00:00", "Z")


def file_content(outcome: TaskOutcome, *, max_text_chars: int) -> tuple[list[ContentBlock], dict[str, Any]]:
    """Turn a file result into MCP content: images as image blocks, text formats as (bounded) text."""
    media_type = outcome.media_type.split(";")[0].strip()
    info: dict[str, Any] = {"pid": outcome.pid, "media_type": media_type, "bytes": len(outcome.content)}
    if media_type.startswith("image/"):
        return [ImageContent(type="image", data=base64.b64encode(outcome.content).decode(), mime_type=media_type)], info
    text = outcome.content.decode("utf-8", "replace")
    if len(text) > max_text_chars:
        info["truncated"] = True
        info["note"] = f"Only the first {max_text_chars} of {len(text)} characters are shown."
        text = text[:max_text_chars]
    return [TextContent(type="text", text=text)], info
