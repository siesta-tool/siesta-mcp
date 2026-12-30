"""The MCP server: tools (by toolset), guides and live data as resources, and workflow prompts."""
import json
from contextlib import asynccontextmanager
from importlib import resources as package_files
from typing import Any, AsyncIterator

from mcp.server import MCPServer
from mcp.types import Completion, PromptReference, ResourceTemplateReference

from siesta_mcp import __version__
from siesta_mcp.client import SiestaError, TaskPending, failure_of
from siesta_mcp.core import Registrar, Siesta
from siesta_mcp.settings import Settings
from siesta_mcp.tools import register_all

INSTRUCTIONS = """Siesta indexes event logs (events with a trace id, an activity and a timestamp: \
orders, tickets, patient pathways, machine or application logs) and answers questions about the \
processes behind them, at scale.

Workflow: siesta_list_logs to find a log (or siesta_index_log / siesta_generate_log to add one), \
then siesta_describe_log to learn its exact activity names and attributes, then the query, mining \
and analysis tools. Patterns use SeQL, e.g. 'paid !packed shipped' (see siesta_detect_pattern).

Durations are in seconds; supports are shares of traces (0 to 1). Long requests run as Siesta \
tasks: a tool that returns status 'pending' gives a pid to follow with siesta_check_task. Tables \
are truncated to max_rows; total_rows tells how many there are. The resource siesta://guide \
explains which tool answers which question."""

GUIDES = {
    "siesta://guide": ("overview.md", "Siesta for agents", "What Siesta does, which tool answers which question, "
                                                            "and the conventions of the results"),
    "siesta://guide/patterns": ("patterns.md", "SeQL pattern language", "Syntax and recipes of the patterns of "
                                                                         "siesta_detect_pattern"),
    "siesta://guide/pipelines": ("pipelines.md", "Pipelines", "How to build, validate and run pipelines, with a "
                                                              "worked example"),
}


def guide(file_name: str) -> str:
    return package_files.files("siesta_mcp").joinpath("guides", file_name).read_text(encoding="utf-8")


def build_server(settings: Settings, *, transport: Any = None) -> MCPServer:
    """Build the MCP server.

    Args:
        settings: What to expose and where Siesta is.
        transport: An httpx transport for the Siesta client, for tests.
    """
    siesta = Siesta(settings, transport=transport)

    @asynccontextmanager
    async def lifespan(_server: MCPServer) -> AsyncIterator[None]:
        try:
            yield
        finally:
            await siesta.aclose()

    mcp = MCPServer(
        name="siesta",
        title="Siesta",
        description="Index, query, mine and analyse event logs at scale (process mining on Apache Spark)",
        instructions=INSTRUCTIONS,
        website_url="https://siesta-tool.github.io",
        version=__version__,
        lifespan=lifespan,
        log_level=None,
    )
    reg = Registrar(mcp, settings)
    register_all(reg, siesta)
    _register_resources(mcp, siesta)
    _register_prompts(mcp)
    _register_completions(mcp, siesta)
    mcp.siesta = siesta  # type: ignore[attr-defined]  # For tests and introspection.
    mcp.siesta_tools = reg.registered  # type: ignore[attr-defined]
    return mcp


def _register_resources(mcp: MCPServer, siesta: Siesta) -> None:
    def reader(file_name: str):
        def read() -> str:
            return guide(file_name)
        return read

    for uri, (file_name, title, description) in GUIDES.items():
        mcp.resource(uri, name=uri.removeprefix("siesta://").replace("/", "-"), title=title,
                     description=description, mime_type="text/markdown")(reader(file_name))

    @mcp.resource("siesta://logs", name="logs", title="Stored logs", mime_type="application/json",
                  description="The logs stored in Siesta, by namespace")
    async def logs() -> str:
        body = await siesta.client.call("GET", "/manager/namespaces")
        return json.dumps({ns["name"]: sorted(ns["logs"]) for ns in body.get("namespaces", [])})

    @mcp.resource("siesta://logs/{namespace}/{log_name}", name="log", title="Log metadata",
                  mime_type="application/json",
                  description="Counts, time span and activities of one log (siesta_describe_log also lists attributes)")
    async def log(namespace: str, log_name: str) -> str:
        pid = await siesta.client.submit("GET", "/manager/log_metadata", params={
            "log_name": log_name, "storage_namespace": namespace, "include_alphabet": True})
        outcome = await siesta.client.wait(pid, wait_seconds=siesta.settings.wait_seconds)
        if isinstance(outcome, TaskPending):
            raise SiestaError(f"Reading the metadata of {log_name} takes long; follow Siesta task {pid}.")
        failure = failure_of(outcome)
        if failure is not None:
            raise SiestaError(failure)
        return outcome.content.decode("utf-8")

    if "pipelines" in siesta.settings.toolsets:
        @mcp.resource("siesta://pipelines/operators", name="pipeline-operators", title="Pipeline operators",
                      mime_type="application/json",
                      description="The full catalog of pipeline operators, with their ports and parameter schemas")
        async def operators() -> str:
            return json.dumps(await siesta.client.call("GET", "/pipelines/operators"))


def _register_prompts(mcp: MCPServer) -> None:
    @mcp.prompt(name="analyse_process", title="Analyse a process",
                description="A first, broad analysis of a log: its model, bottlenecks, rework and rules")
    def analyse_process(log_name: str, question: str = "") -> str:
        focus = f"\nFocus on this question: {question}\n" if question else ""
        return f"""Analyse the process recorded in the Siesta log "{log_name}".{focus}
1. Call siesta_describe_log to learn its size, time span, activities and attributes.
2. Call siesta_discover_process_model (image; raise noise_threshold to 0.2 if the model is unreadable)
   and describe the main flow, the choices and the loops.
3. Call siesta_find_bottlenecks and siesta_detect_loops: where is time lost, where is work repeated?
4. Call siesta_mine_constraints with support_threshold 0.5 for the rules that most traces follow.
5. Test one or two hypotheses suggested by these results with siesta_detect_pattern or
   siesta_compare_groups.
Report the findings with numbers (shares of traces, durations in readable units), and say which
results were truncated."""

    @mcp.prompt(name="check_rule", title="Check a business rule",
                description="Express a rule as a pattern, measure how often it is broken, and find out why")
    def check_rule(log_name: str, rule: str) -> str:
        return f"""Check how well the Siesta log "{log_name}" follows this rule: {rule}
1. Call siesta_describe_log to get the exact activity names and attributes.
2. Translate the rule into SeQL patterns (read siesta://guide/patterns if needed): one pattern for
   the violations (e.g. with negation, "A !B C") and, if useful, one for the compliant cases.
3. Count them with siesta_detect_pattern, and confirm with siesta_mine_constraints (the matching
   Declare template and its confidence) where the rule is a response/precedence kind of rule.
4. For the violating traces, look for a cause: siesta_compare_groups (split_by the attribute or activity
   that marks them) or siesta_run_sql on a few example trace ids.
Report the violation rate, examples and the likely causes."""

    @mcp.prompt(name="monitor_log", title="Set up monitoring",
                description="Design a pipeline that watches a log and raises alerts")
    def monitor_log(log_name: str, goal: str) -> str:
        return f"""Set up a Siesta pipeline that watches the log "{log_name}" for this goal: {goal}
1. Read siesta://guide/pipelines, then call siesta_pipeline_operators, and again with the operator_ids
   you plan to use.
2. Write the definition: a source.log node, the analysis nodes, a condition that raises an alert, and
   a sink.result node. Use a data trigger (new events) or a schedule.
3. Call siesta_validate_pipeline and fix every error, then siesta_run_pipeline with the definition to
   try it once.
4. Show the definition and the trial results to the user, and save it with siesta_save_pipeline only
   after they agree."""


def _register_completions(mcp: MCPServer, siesta: Siesta) -> None:
    @mcp.completion()
    async def complete(ref: PromptReference | ResourceTemplateReference, argument: Any, context: Any
                       ) -> Completion | None:
        if argument.name not in ("log_name", "namespace"):
            return None
        try:
            body = await siesta.client.call("GET", "/manager/namespaces")
        except SiestaError:
            return None
        namespaces = body.get("namespaces", [])
        if argument.name == "namespace":
            values = [ns["name"] for ns in namespaces]
        else:
            wanted = (getattr(context, "arguments", None) or {}).get("namespace") or siesta.settings.namespace
            values = sorted({log for ns in namespaces if ns["name"] == wanted for log in ns["logs"]})
        prefix = argument.value or ""
        return Completion(values=[v for v in values if v.startswith(prefix)][:100])
