"""Destructive tools, only registered with the ``admin`` toolset. Their annotations mark them as
destructive, so that MCP clients ask the user before running them."""
from typing import Annotated

from mcp.server.mcpserver import Context
from mcp.types import CallToolResult
from pydantic import Field

from siesta_mcp.client import TaskPending
from siesta_mcp.core import Registrar, Siesta, pending, respond
from siesta_mcp.tools.pipelines import PipelineId


def register(reg: Registrar, siesta: Siesta) -> None:
    settings = siesta.settings

    @reg.tool("siesta_delete_pipeline", title="Delete a pipeline", toolset="admin", read_only=False,
              destructive=True, idempotent=True, uses=[("pipelines_delete", ("pipeline_id",))])
    async def siesta_delete_pipeline(pipeline_id: PipelineId) -> CallToolResult:
        """Permanently delete a stored pipeline. Its past runs and alerts are kept."""
        result = await siesta.call("DELETE", "/pipelines/delete", params={"pipeline_id": pipeline_id})
        return respond({"pipeline_id": pipeline_id, "deleted": True, "message": result.get("message")},
                       settings=settings)

    @reg.tool("siesta_delete_log", title="Delete a log", toolset="admin", read_only=False, destructive=True,
              idempotent=True, uses=[("manager_delete_log", ("log_name", "storage_namespace"))])
    async def siesta_delete_log(
        log_name: Annotated[str, Field(description="The log to delete permanently")],
        ctx: Context,
        namespace: Annotated[str | None, Field(description="Storage namespace; omit for the default")] = None,
    ) -> CallToolResult:
        """Permanently delete a log: its events, indexes, mined constraints and uploaded files.
        This cannot be undone; confirm with the user first."""
        result = await siesta.task_json(ctx, "DELETE", "/manager/delete_log",
                                        params={"log_name": log_name, "storage_namespace": siesta.ns(namespace)})
        if isinstance(result, TaskPending):
            return pending(result, settings=settings)
        return respond(result, settings=settings)

