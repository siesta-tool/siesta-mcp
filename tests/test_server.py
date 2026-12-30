"""Tests of the MCP server against a fake Siesta that follows the real task protocol."""
import json

import anyio
import httpx
import pytest
from mcp import Client
from starlette.responses import JSONResponse, Response

from siesta_mcp.server import build_server
from siesta_mcp.settings import TOOLSETS, Settings

pytestmark = pytest.mark.anyio

PNG = b"\x89PNG\r\n\x1a\nfake"


def data(result) -> dict:
    """The structured content of a tool result, checked against its JSON text."""
    assert json.loads(result.content[0].text) == result.structured_content
    return result.structured_content


def error(result) -> str:
    assert result.is_error, result.content
    return result.content[0].text


# ----------------------------------------------------------------------
# What the server exposes
# ----------------------------------------------------------------------

async def tool_names(connect, **settings) -> list[str]:
    async with connect(**settings) as client:
        return [tool.name for tool in (await client.list_tools()).tools]


async def test_tools_are_namespaced_and_listed_in_a_stable_order(connect):
    first, second = await tool_names(connect), await tool_names(connect)
    assert first == second
    assert all(name.startswith("siesta_") for name in first)
    assert "siesta_detect_pattern" in first and "siesta_run_pipeline" in first


async def test_destructive_tools_need_the_admin_toolset(connect):
    assert "siesta_delete_log" not in await tool_names(connect)
    async with connect(toolsets=TOOLSETS) as client:
        tools = {tool.name: tool for tool in (await client.list_tools()).tools}
    assert tools["siesta_delete_log"].annotations.destructive_hint is True
    assert tools["siesta_detect_pattern"].annotations.read_only_hint is True
    # Only a pipeline run reaches beyond Siesta (webhook and Kafka sinks).
    assert {name for name, tool in tools.items() if tool.annotations.open_world_hint} == {"siesta_run_pipeline"}


async def test_read_only_mode_lists_only_read_only_tools(connect):
    async with connect(read_only=True, toolsets=TOOLSETS) as client:
        tools = (await client.list_tools()).tools
    assert tools and all(tool.annotations.read_only_hint for tool in tools)
    names = {tool.name for tool in tools}
    assert "siesta_index_log" not in names and "siesta_mine_constraints" not in names


async def test_toolsets_select_tools(connect):
    names = await tool_names(connect, toolsets=("core",))
    assert "siesta_detect_pattern" in names
    assert "siesta_index_log" not in names and "siesta_run_pipeline" not in names


async def test_guides_prompts_and_instructions(connect):
    async with connect() as client:
        guide = await client.read_resource("siesta://guide/patterns")
        assert "Variables" in guide.contents[0].text
        prompt = await client.get_prompt("check_rule", {"log_name": "orders", "rule": "paid before shipped"})
        assert "orders" in prompt.messages[0].content.text


# ----------------------------------------------------------------------
# Calling Siesta
# ----------------------------------------------------------------------

async def test_detection_sends_the_contract_request_and_truncates(connect, fake):
    detected = [{"trace_id": f"t{i}", "support": 1.0, "positions": [0, 1]} for i in range(120)]
    fake.task("POST", "/querying/detection", {"code": 200, "total": 120, "support": 0.4, "detected": detected,
                                              "time": 0.1})
    async with connect() as client:
        result = data(await client.call_tool("siesta_detect_pattern", {"log_name": "orders", "pattern": "a !b c"}))
    assert result["matching_traces"] == 120 and result["support"] == 0.4
    assert len(result["traces"]) == 50 and result["truncated"] is True
    request = fake.calls_to("/querying/detection")[0].json
    assert request == {"log_name": "orders", "storage_namespace": "siesta", "query": {"pattern": "a !b c"},
                       "support_threshold": 0.0}


async def test_progress_is_reported_from_the_task_log(connect, fake):
    fake.task("POST", "/querying/statistics", {"code": 200, "time": 0.0, "pairs": []})
    messages = []

    async def on_progress(progress, total, message):
        messages.append(message)

    async with connect() as client:
        result = await client.call_tool("siesta_pattern_statistics", {"log_name": "o", "pattern": "a b"},
                                        progress_callback=on_progress)
    assert "started /querying/statistics" in messages
    assert "Check the activity names" in data(result)["note"]


async def test_a_failed_task_is_an_actionable_tool_error(connect, fake):
    fake.task("POST", "/querying/detection",
              {"code": 400, "message": "Log 'nope' does not exist in storage. Run indexing first."})
    async with connect() as client:
        message = error(await client.call_tool("siesta_detect_pattern", {"log_name": "nope", "pattern": "a"}))
    assert "Log 'nope' does not exist" in message and "siesta_check_task" in message


async def test_a_rejected_request_lists_the_invalid_fields(connect, fake):
    # Siesta validates the request before a task starts, and answers 422.
    fake.plain("POST", "/analyser/bottlenecks", lambda call: JSONResponse(
        {"detail": [{"loc": ["body", "top_k"], "msg": "Input should be a valid integer"}]}, status_code=422))
    async with connect() as client:
        message = error(await client.call_tool("siesta_find_bottlenecks", {"log_name": "o"}))
    assert message.endswith("Invalid request: top_k: Input should be a valid integer")


async def test_another_api_major_version_is_refused(connect, fake):
    fake.api_version = "2.0.0"
    async with connect() as client:
        message = error(await client.call_tool("siesta_list_logs", {}))
    assert "API version 2.0.0" in message and "supports 1.x" in message


async def test_an_unreachable_siesta_says_how_to_fix_it():
    def refuse(request):
        raise httpx.ConnectError("refused", request=request)

    server = build_server(Settings(url="http://siesta.test"), transport=httpx.MockTransport(refuse))
    async with Client(server) as client:
        message = error(await client.call_tool("siesta_list_logs", {}))
    assert "Cannot reach Siesta at http://siesta.test" in message and "SIESTA_URL" in message


async def test_a_long_task_returns_its_pid_and_check_task_gets_the_result(connect, fake):
    fake.task("POST", "/mining/run", {"code": 200, "time": 1.0, "mined": [
        {"category": "ordered", "template": "response", "source": "a", "target": "b", "occurrences": "3",
         "support": "0.5", "confidence": "1.0", "interest": ""}]})
    fake.held.add("/mining/run")
    async with connect(wait_seconds=0.05) as client:
        result = data(await client.call_tool("siesta_mine_constraints", {"log_name": "o"}))
        assert result["status"] == "pending" and "siesta_check_task" in result["next_step"]
        pid = result["pid"]
        fake.release(pid)
        checked = data(await client.call_tool("siesta_check_task", {"pid": pid, "wait_seconds": 1}))
    assert checked["status"] == "completed"
    assert checked["result"]["mined"][0]["template"] == "response"
    assert checked["log"][0]["message"] == "started /mining/run"


async def test_cancelling_the_tool_call_cancels_the_siesta_task(connect, fake):
    fake.task("POST", "/analyser/durations", {"code": 200, "data": []})
    fake.held.add("/analyser/durations")
    async with connect() as client:
        with anyio.move_on_after(0.3):
            await client.call_tool("siesta_activity_durations", {"log_name": "o"})
        with anyio.fail_after(5):
            while not fake.cancelled:
                await anyio.sleep(0.02)
    assert fake.cancelled == ["pid-1"]


async def test_mined_rules_are_parsed_filtered_and_sorted(connect, fake):
    rows = [{"category": "ordered", "template": "response", "source": s, "target": t, "occurrences": "4",
             "support": sup, "confidence": "0.9", "interest": "0.2"}
            for s, t, sup in [("a", "b", "0.2"), ("paid", "shipped", "0.9"), ("paid", "packed", "0.5")]]
    fake.task("POST", "/mining/run", {"code": 200, "time": 1.0, "mined": rows})
    async with connect() as client:
        result = data(await client.call_tool("siesta_mine_constraints", {"log_name": "o", "activity": "paid"}))
    assert [r["rule"] for r in result["rules"]] == ["response(paid, shipped)", "response(paid, packed)"]
    assert result["rules"][0]["support"] == 0.9 and result["rules"][0]["occurrences"] == 4


async def test_a_process_model_image_is_returned_as_an_image(connect, fake):
    fake.task("POST", "/analyser/bpmn", lambda call: Response(PNG, media_type="image/png"))
    async with connect() as client:
        result = await client.call_tool("siesta_discover_process_model", {"log_name": "o"})
    assert result.content[1].type == "image" and result.content[1].mime_type == "image/png"
    assert data(result)["bytes"] == len(PNG)
    assert fake.calls_to("/analyser/bpmn")[0].json["output_format"] == "png"


async def test_large_results_are_shortened_to_the_budget(connect, fake):
    rows = [{"source": f"a{i}", "target": f"b{i}", "note": "x" * 200} for i in range(300)]
    fake.task("POST", "/analyser/directly_follows", {"code": 200, "data": rows})
    async with connect(max_result_chars=5000) as client:
        result = await client.call_tool("siesta_directly_follows", {"log_name": "o", "max_rows": 300})
    assert len(result.content[0].text) <= 5000 + 600  # The truncation notes themselves.
    assert data(result)["truncated_lists"][0].startswith("$.rows: kept ")


# ----------------------------------------------------------------------
# Indexing
# ----------------------------------------------------------------------

async def test_index_log_uploads_then_indexes(connect, fake, tmp_path):
    log = tmp_path / "orders.csv"
    log.write_text("order_id,event,time\no1,placed,2025-01-01T09:00:00\n")
    fake.task("POST", "/indexing/upload", {"code": 200, "message": "stored", "batch": "orders.csv"})
    fake.task("POST", "/indexing/run", {"code": 200, "message": "indexed", "batches": ["orders.csv"], "time": 2.0})
    async with connect(file_roots=(tmp_path,)) as client:
        result = data(await client.call_tool("siesta_index_log", {
            "log_name": "orders", "file_path": str(log), "trace_id_column": "order_id",
            "activity_column": "event", "timestamp_column": "time"}))
    assert result["indexed_batches"] == ["orders.csv"]
    upload = fake.calls_to("/indexing/upload")[0].form
    assert upload["log_name"] == "orders" and upload["log_file"][0] == "orders.csv"
    mapping = fake.calls_to("/indexing/run")[0].json["field_mappings"]
    assert mapping == {"csv": {"trace_id": "order_id", "activity": "event", "start_timestamp": "time",
                               "position": None, "attributes": ["*"]}}


async def test_index_log_discards_the_file_when_indexing_fails(connect, fake):
    fake.task("POST", "/indexing/upload", {"code": 200, "message": "stored", "batch": "b1.csv"})
    fake.task("POST", "/indexing/run", {"code": 400, "message": "Column 'trace_id' not found"})
    fake.task("DELETE", "/indexing/delete_batch", {"code": 200, "message": "deleted"})
    async with connect() as client:
        message = error(await client.call_tool("siesta_index_log", {
            "log_name": "o", "content": "a,b\n1,2\n", "file_format": "csv"}))
    assert "Column 'trace_id' not found" in message and "discarded" in message
    assert fake.calls_to("/indexing/delete_batch")[0].params["batch"] == "b1.csv"


async def test_index_log_reads_files_only_under_the_roots(connect, tmp_path):
    outside = tmp_path / "secret.csv"
    outside.write_text("x")
    async with connect(file_roots=(tmp_path / "logs",)) as client:
        message = error(await client.call_tool("siesta_index_log", {"log_name": "o", "file_path": str(outside)}))
    assert "outside the directories" in message


async def test_clearing_a_log_needs_the_admin_toolset(connect):
    async with connect() as client:
        message = error(await client.call_tool("siesta_index_log", {
            "log_name": "o", "content": "a", "file_format": "csv", "clear_existing": True}))
    assert "admin toolset" in message
