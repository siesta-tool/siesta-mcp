"""The tools, by toolset. Each module has a ``register(reg, siesta)`` function."""
from typing import Annotated

from pydantic import Field

from siesta_mcp.core import Registrar, Siesta


def register_all(reg: Registrar, siesta: Siesta) -> None:
    """Register the tools of every module, in a fixed order (stable tool lists help prompt caching)."""
    from siesta_mcp.tools import admin, analysis, discovery, ingest, mining, pipelines, querying, tasks
    for module in (discovery, querying, mining, analysis, ingest, tasks, pipelines, admin):
        module.register(reg, siesta)


# Parameter types shared by the tools.
LogName = Annotated[str, Field(description="Name of an indexed log, as listed by siesta_list_logs")]
Namespace = Annotated[str | None, Field(
    description="Storage namespace of the log; omit to use the server's default namespace")]
MaxRows = Annotated[int, Field(ge=1, le=1000, description="Most rows to return; the total is always reported")]
MinTimestamp = Annotated[str | None, Field(
    description="Only use events from this time on, ISO 8601 (e.g. '2024-01-15T00:00:00Z')")]
GroupingKey = Annotated[str | list[str] | None, Field(
    description="Attribute(s) that define a group instead of the trace, e.g. 'resource'; omit for per-trace")]
Options = Annotated[dict | None, Field(
    description="Further fields of the underlying Siesta REST request, for settings this tool does not list; "
                "see the Siesta API docs (/docs). Unknown fields are ignored by Siesta")]
