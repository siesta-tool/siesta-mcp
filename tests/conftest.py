import json
import os
import sys
from pathlib import Path
from typing import Any, AsyncIterator, Callable, Iterator

import httpx
import pytest
from mcp import Client

sys.path.insert(0, str(Path(__file__).parent))

from fake_siesta import FakeSiesta  # noqa: E402
from siesta_mcp.server import build_server  # noqa: E402
from siesta_mcp.settings import DEFAULT_TOOLSETS, Settings  # noqa: E402


@pytest.fixture
def anyio_backend():
    return "asyncio"


# Siesta's API contract: a copy of openapi.json from github.com/siesta-tool/siesta, pinned in
# tests/openapi.json (now Siesta v4.2.0, API 1.2.0; scripts/sync-openapi.sh refreshes it).
# SIESTA_OPENAPI points the tests at another copy, as the CI job against Siesta's main branch does.
SPEC_PATH = Path(os.environ.get("SIESTA_OPENAPI") or Path(__file__).parent / "openapi.json")


@pytest.fixture
def fake() -> Iterator[FakeSiesta]:
    """The fake Siesta. At teardown, every request the tools sent is checked against the API
    contract: its endpoint must exist, and the fields of its JSON body and query must be fields
    of the operation (one level deep into nested models)."""
    fake = FakeSiesta()
    yield fake
    if not SPEC_PATH.is_file():
        return
    spec = json.loads(SPEC_PATH.read_text())
    for call in fake.calls:
        if call.path == "/health":
            continue
        op = spec["paths"].get(call.path, {}).get(call.method.lower())
        assert op is not None, f"{call.method} {call.path} is not in the API contract"
        params = {p["name"] for p in op.get("parameters", [])}
        assert set(call.params) <= params, f"{call.path}: unknown query {set(call.params) - params}"
        if isinstance(call.json, dict) and "requestBody" in op:
            schema = _schema(spec, op["requestBody"]["content"]["application/json"]["schema"])
            if schema.get("additionalProperties") is True and not schema.get("properties"):
                continue  # A free-form body, e.g. /system/update.
            props = schema.get("properties", {})
            assert set(call.json) <= set(props), f"{call.path}: unknown body fields {set(call.json) - set(props)}"
            for key, value in call.json.items():
                nested = _schema(spec, props[key])
                if isinstance(value, dict) and nested.get("properties"):
                    unknown = set(value) - set(nested["properties"])
                    assert not unknown, f"{call.path}: unknown fields {unknown} in {key}"


def _schema(spec: dict, schema: dict) -> dict:
    while "$ref" in schema:
        schema = spec["components"]["schemas"][schema["$ref"].rsplit("/", 1)[1]]
    for option in schema.get("anyOf", []):
        if "$ref" in option:
            return _schema(spec, option)
    return schema


@pytest.fixture
def connect(fake: FakeSiesta) -> Callable[..., Any]:
    """Return an async context manager factory: an MCP client connected in memory to a server
    whose Siesta is the fake. Keyword arguments override the settings."""
    from contextlib import asynccontextmanager

    @asynccontextmanager
    async def open_client(**overrides: Any) -> AsyncIterator[Client]:
        settings = Settings(**{"url": "http://siesta.test", "poll_seconds": 0.01, "wait_seconds": 5,
                               "toolsets": DEFAULT_TOOLSETS, **overrides})
        server = build_server(settings, transport=httpx.ASGITransport(app=fake.app))
        async with Client(server, raise_exceptions=False) as client:
            yield client

    return open_client
