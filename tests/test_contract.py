"""The tools against Siesta's published API contract (openapi.json, see conftest.SPEC_PATH).

Each tool declares the REST operations it calls and the request fields it sets (``uses``). This
test fails when the contract drops or renames one of them. CI runs it against the pinned copy and
against Siesta's main branch, so that a change of the API that breaks a tool is caught early.
"""
import json

import pytest
from conftest import SPEC_PATH

from siesta_mcp.client import SUPPORTED_API_MAJOR
from siesta_mcp.core import CONTRACT
from siesta_mcp.server import build_server
from siesta_mcp.settings import TOOLSETS, Settings

pytestmark = pytest.mark.skipif(not SPEC_PATH.is_file(), reason=f"no API contract at {SPEC_PATH}")


@pytest.fixture(scope="module")
def spec() -> dict:
    return json.loads(SPEC_PATH.read_text())


@pytest.fixture(scope="module")
def operations(spec) -> dict:
    return {op["operationId"]: op for methods in spec["paths"].values() for op in methods.values()}


def resolve(spec: dict, schema: dict) -> dict:
    while "$ref" in schema:
        schema = spec["components"]["schemas"][schema["$ref"].rsplit("/", 1)[1]]
    for option in schema.get("anyOf", []):  # e.g. a nested model that may be null
        if "$ref" in option or option.get("type") == "object":
            return resolve(spec, option)
    return schema


def fields_of(spec: dict, op: dict) -> set[str]:
    """The request fields of an operation: query parameters, and body fields as dotted paths."""
    fields = {param["name"] for param in op.get("parameters", [])}

    def walk(schema: dict, prefix: str) -> None:
        schema = resolve(spec, schema)
        for name, prop in schema.get("properties", {}).items():
            fields.add(prefix + name)
            walk(prop, f"{prefix}{name}.")

    for content in op.get("requestBody", {}).get("content", {}).values():
        walk(content["schema"], "")
    return fields


def test_the_contract_has_the_supported_major_version(spec):
    assert int(spec["info"]["version"].split(".")[0]) == SUPPORTED_API_MAJOR


def test_every_tool_declares_what_it_calls():
    server = build_server(Settings(toolsets=TOOLSETS))
    for name in server.siesta_tools:
        assert CONTRACT.get(name), f"{name} declares no REST operation (uses=...)"


def test_the_operations_and_fields_of_every_tool_exist(spec, operations):
    build_server(Settings(toolsets=TOOLSETS))
    problems = []
    for tool, uses in CONTRACT.items():
        for operation_id, fields in uses:
            if operation_id not in operations:
                problems.append(f"{tool}: no operation {operation_id}")
                continue
            missing = set(fields) - fields_of(spec, operations[operation_id])
            if missing:
                problems.append(f"{tool}: {operation_id} has no field(s) {', '.join(sorted(missing))}")
    assert not problems, "\n".join(problems)


def test_task_endpoints_are_the_ones_called_asynchronously(operations):
    """The tools submit task endpoints with Prefer: respond-async; the others are called directly."""
    task_ops = {op_id for op_id, op in operations.items()
                if any(param["name"] == "Prefer" for param in op.get("parameters", []))}
    for expected in ("querying_detection", "mining_run", "analyser_bottlenecks", "indexing_run", "pipelines_run",
                     "manager_log_metadata", "manager_query"):
        assert expected in task_ops
    for expected in ("manager_namespaces", "pipelines_operators", "tasks_logs", "pipelines_alerts"):
        assert expected not in task_ops
