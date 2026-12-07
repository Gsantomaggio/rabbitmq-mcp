from mcp.client import Client

from rabbitmq_mcp.config import AppConfig
from rabbitmq_mcp.server import build_server


async def test_initialize_list_and_call_status():
    server, _, _ = build_server(AppConfig())
    async with Client(server) as client:
        tools = await client.list_tools()
        names = {t.name for t in tools.tools}
        assert "get_server_status" in names
        res = await client.call_tool("get_server_status", {})
        sc = res.structured_content
        assert sc["security"]["read_only"] is True
        assert sc["extensions"] == {}  # Core-only: no extension loaded
