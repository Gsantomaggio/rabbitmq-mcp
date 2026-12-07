"""Talks to a running container (docker compose --profile core up). Skipped if not reachable."""

import os

import httpx2
import pytest
from mcp.client import Client
from mcp.client.streamable_http import streamable_http_client

URL = os.environ.get("MCP_E2E_URL", "http://127.0.0.1:8000/mcp")
TOKEN = os.environ.get("MCP_TOKEN", "docker-test-token")

pytestmark = pytest.mark.integration


def _up() -> bool:
    try:
        r = httpx2.post(URL, json={}, timeout=2)
        return r.status_code in (401, 400, 200, 406)
    except Exception:
        return False


@pytest.mark.skipif(not _up(), reason="MCP HTTP server not running")
async def test_unauthenticated_request_rejected():
    r = httpx2.post(URL, json={"jsonrpc": "2.0", "id": 1, "method": "initialize"}, timeout=5)
    assert r.status_code == 401


@pytest.mark.skipif(not _up(), reason="MCP HTTP server not running")
async def test_authenticated_tool_call_reaches_broker():
    http = httpx2.AsyncClient(headers={"Authorization": f"Bearer {TOKEN}"})
    async with http, Client(streamable_http_client(URL, http_client=http)) as c:
        tools = {t.name for t in (await c.list_tools()).tools}
        assert {
            "get_rabbitmq_version",
            "diagnose_queue_backlog",
            "get_cluster_capabilities",
        } <= tools
        r = await c.call_tool("get_rabbitmq_version", {})
        assert not r.is_error and r.structured_content["rabbitmq_version"]
