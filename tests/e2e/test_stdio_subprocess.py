"""Spawn the real CLI over stdio and talk MCP to it (checks stdout stays clean)."""

import sys

from mcp.client import Client
from mcp.client.stdio import StdioServerParameters


async def test_stdio_serve_core_profile():
    params = StdioServerParameters(
        command=sys.executable, args=["-m", "rabbitmq_mcp", "serve", "--profile", "core"]
    )
    async with Client(params) as client:
        res = await client.call_tool("get_server_status", {})
        assert res.structured_content["security"]["read_only"] is True
