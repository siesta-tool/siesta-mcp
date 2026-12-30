"""MCP server for Siesta.

The server is a client of Siesta's REST API (the contract published as ``openapi.json``): it
turns the API into a curated set of MCP tools, resources and prompts for LLM agents, and never
imports Siesta itself.
"""

__version__ = "0.1.0"
