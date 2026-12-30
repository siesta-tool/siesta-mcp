"""The metadata that registries and clients read must agree: the version in pyproject.toml,
server.json, manifest.json (the Claude Desktop bundle) and the package; the server name in
server.json, the README (PyPI ownership marker of the MCP Registry) and the Docker image label;
and the tools that manifest.json lists with the tools the server offers by default."""
import json
import re
import tomllib
from pathlib import Path

import pytest
from mcp import Client

import siesta_mcp
from siesta_mcp.server import build_server
from siesta_mcp.settings import DEFAULT_TOOLSETS, Settings

ROOT = Path(__file__).resolve().parents[1]


def test_versions_agree():
    project = tomllib.loads((ROOT / "pyproject.toml").read_text())["project"]
    server = json.loads((ROOT / "server.json").read_text())
    manifest = json.loads((ROOT / "manifest.json").read_text())
    assert project["version"] == siesta_mcp.__version__ == server["version"] == manifest["version"]
    for package in server["packages"]:
        version = package.get("version") or package["identifier"].rsplit(":", 1)[1]
        assert version == siesta_mcp.__version__, package["identifier"]


def test_the_server_name_is_claimed_everywhere():
    name = json.loads((ROOT / "server.json").read_text())["name"]
    assert f"mcp-name: {name} " in (ROOT / "README.md").read_text() + " "
    assert f'LABEL io.modelcontextprotocol.server.name="{name}"' in (ROOT / "Dockerfile").read_text()
    assert re.fullmatch(r"io\.github\.[A-Za-z0-9-]+/[A-Za-z0-9._-]+", name)


def test_the_registry_description_fits():
    assert len(json.loads((ROOT / "server.json").read_text())["description"]) <= 100


@pytest.mark.anyio
async def test_the_bundle_lists_the_default_tools():
    manifest = json.loads((ROOT / "manifest.json").read_text())
    settings = Settings(url="http://siesta.test", namespace="siesta", toolsets=DEFAULT_TOOLSETS, read_only=False)
    async with Client(build_server(settings)) as client:
        tools = {tool.name: tool.title for tool in (await client.list_tools()).tools}
    assert {tool["name"]: tool["description"] for tool in manifest["tools"]} == tools
