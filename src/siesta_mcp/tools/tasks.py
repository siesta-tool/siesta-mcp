"""Following Siesta tasks: every heavy request runs as a task with a pid. A tool waits for its
task for a while; if the task takes longer, the tool returns the pid, and these tools take over."""
from typing import Annotated, Any, Literal

from mcp.server.mcpserver.exceptions import ToolError
from mcp.types import CallToolResult
from pydantic import Field

from siesta_mcp.client import SiestaError, TaskOutcome, TaskPending, failure_of
from siesta_mcp.core import Registrar, Siesta, file_content, page, pending_data, respond

Pid = Annotated[str, Field(description="Pid of the Siesta task, as returned by a tool or siesta_list_tasks")]
TaskState = Literal["queued", "running", "completed", "failed", "cancelled", "interrupted"]


def register(reg: Registrar, siesta: Siesta) -> None:
    settings = siesta.settings

    @reg.tool("siesta_list_tasks", title="List Siesta tasks", toolset="core", read_only=True,
              uses=[("tasks_list", ("state",))])
    async def siesta_list_tasks(
        state: Annotated[TaskState | None, Field(description="Only tasks in this state")] = None,
        max_rows: Annotated[int, Field(ge=1, le=200, description="Most tasks to return, newest first")] = 20,
    ) -> CallToolResult:
        """List the recent tasks of Siesta, newest first: what was requested (endpoint and
        parameters), by whom (this server, the web UI, pipelines, the command line) and its state.
        Use it to find a pid, or to see what keeps Siesta busy."""
        body = await siesta.call("GET", "/tasks/list", params={"state": state} if state else None)
        tasks = [{k: t.get(k) for k in ("pid", "endpoint", "state", "submitted_at", "finished_at", "error", "params")}
                 for t in body.get("tasks", [])]
        return respond(page(tasks, max_rows, key="tasks"), settings=settings)

    @reg.tool("siesta_check_task", title="Check a Siesta task", toolset="core", read_only=True,
              uses=[("tasks_logs", ("pid", "since", "limit")), ("tasks_retrieve", ("pid",))])
    async def siesta_check_task(
        pid: Pid,
        wait_seconds: Annotated[float, Field(ge=0, le=600, description=(
            "Wait up to this long for the task to finish"))] = 0,
        log_lines: Annotated[int, Field(ge=0, le=200, description="Last log lines of the task to include")] = 10,
    ) -> CallToolResult:
        """Get the state of a Siesta task and, once it has finished, its result, with the last lines
        of its log. Use it for a pid returned with status 'pending', and to see why a task failed.
        Results are kept until Siesta's task history is full (task_history)."""
        try:
            outcome: TaskOutcome | TaskPending = await siesta.client.wait(pid, wait_seconds=wait_seconds)
            log = await siesta.client.task_logs(pid, limit=2000)
        except SiestaError as e:
            raise ToolError(str(e)) from e
        tail = [_line(line) for line in log.get("lines", [])[-log_lines:]] if log_lines else []
        if isinstance(outcome, TaskPending):
            return respond({**pending_data(outcome), "log": tail}, settings=settings)

        out: dict[str, Any] = {"pid": pid, "state": log.get("state"), "log": tail}
        failure = failure_of(outcome)
        if failure is not None:
            return respond({**out, "status": "failed", "error": failure}, settings=settings)
        out["status"] = "completed"
        if outcome.is_json:
            out["result"] = outcome.json()
            out["note"] = ("This is the raw result of the Siesta endpoint; large lists may be shortened. For a "
                           "compact view, call the original tool again: most results are fast to recompute.")
            return respond(out, settings=settings)
        content, info = file_content(outcome, max_text_chars=settings.max_result_chars)
        return respond({**out, "file": info}, settings=settings, extra=content)

    @reg.tool("siesta_cancel_task", title="Cancel a Siesta task", toolset="core", read_only=False,
              destructive=False, idempotent=True, uses=[("tasks_cancel", ("pid",))])
    async def siesta_cancel_task(pid: Pid) -> CallToolResult:
        """Stop a queued or running Siesta task, e.g. a query or analysis that takes too long.
        Cancelled indexing is undone. A task that has already finished is left as it is."""
        try:
            body = await siesta.client.cancel(pid)
        except SiestaError as e:
            if e.status == 409:
                return respond({"pid": pid, "cancelled": False, "message": str(e)}, settings=settings)
            raise ToolError(str(e)) from e
        return respond({"pid": pid, "cancelled": True, "message": body.get("message")}, settings=settings)


def _line(line: dict[str, Any]) -> dict[str, Any]:
    out = {"time": line.get("time"), "level": line.get("level"), "message": line.get("message")}
    if line.get("exception"):
        out["exception"] = line["exception"][-1500:]
    return out

