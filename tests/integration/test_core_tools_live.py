"""Every Core read-only tool against a real broker (pytest -m integration)."""

import pytest
from mcp.client import Client

from rabbitmq_mcp.server import build_server

pytestmark = pytest.mark.integration

NO_ARG = [
    "get_cluster_overview",
    "get_cluster_health",
    "get_rabbitmq_version",
    "list_nodes",
    "list_vhosts",
    "list_connections",
    "list_channels",
    "list_consumers",
    "list_policies",
    "list_operator_policies",
    "list_users",
    "list_permissions",
    "list_enabled_plugins",
    "list_feature_flags",
    "get_supported_protocols",
    "get_enabled_protocols",
    "get_cluster_capabilities",
    "diagnose_cluster_health",
    "analyze_cluster_topology",
    "detect_resource_pressure",
    "list_queues",
    "list_exchanges",
    "list_bindings",
]


async def test_all_no_arg_tools(app_config, topology):
    server, _, _ = build_server(app_config)
    async with Client(server) as c:
        for name in NO_ARG:
            r = await c.call_tool(name, {})
            assert not r.is_error, (name, r)
            assert r.structured_content, name


async def test_version_and_capabilities(app_config):
    server, _, _ = build_server(app_config)
    async with Client(server) as c:
        v = (await c.call_tool("get_rabbitmq_version", {})).structured_content
        assert v["rabbitmq_version"] and v["erlang_version"]
        cap = (await c.call_tool("get_cluster_capabilities", {})).structured_content
        assert set(cap) >= {
            "supported_protocols_general",
            "supported_by_installed_version",
            "enabled_on_cluster",
            "mcp_client_adapters",
        }
        assert cap["enabled_on_cluster"]["enabled"]["amqp091"] is True
        assert cap["mcp_client_adapters"]["amqp091"]["installed_version"]  # pika present


async def test_queue_tools_and_diagnostics(app_config, topology):
    server, _, _ = build_server(app_config)
    async with Client(server) as c:
        lst = (
            await c.call_tool(
                "list_queues",
                {
                    "vhost": "/",
                    "name_filter": r"^mcpt\.(classic|quorum|stream)$",
                    "use_regex": True,
                },
            )
        ).structured_content
        assert {q["name"] for q in lst["items"]} == set(topology)
        d = (
            await c.call_tool("get_queue_details", {"vhost": "/", "name": "mcpt.quorum"})
        ).structured_content
        assert d["type"] == "quorum"
        s = (
            await c.call_tool("get_queue_stats", {"vhost": "/", "name": "mcpt.classic"})
        ).structured_content
        # brand-new queues have no stats until the next collection cycle: must be flagged
        assert s["messages"] == 0 or s["stats_available"] is False
        cfg = (await c.call_tool("analyze_queue_configuration", {"vhost": "/"})).structured_content
        ids = {f["id"] for f in cfg["findings"]}
        assert "quorum-single-member" in ids  # single-node broker
        bl = (
            await c.call_tool("diagnose_queue_backlog", {"vhost": "/", "queue": "mcpt.classic"})
        ).structured_content
        assert bl["findings"] == [] and bl["limitations"]
        un = (
            await c.call_tool("detect_unroutable_message_risks", {"vhost": "/"})
        ).structured_content
        assert any("mcpt.orphan" in f["title"] for f in un["findings"])
        ex = (
            await c.call_tool("get_exchange_details", {"vhost": "/", "name": "mcpt.orphan"})
        ).structured_content
        assert ex["type"] == "direct"
        ch = (await c.call_tool("diagnose_consumer_health", {"vhost": "/"})).structured_content
        assert "limitations" in ch


async def test_users_never_expose_password_hash(app_config):
    server, _, _ = build_server(app_config)
    async with Client(server) as c:
        r = await c.call_tool("list_users", {})
        for u in r.structured_content["items"]:
            assert not {"password_hash", "password"} & set(u)


async def test_wrong_credentials_yield_clean_error(app_config):
    from pydantic import SecretStr

    app_config.rabbitmq.management.password = SecretStr("definitely-wrong")
    server, _, _ = build_server(app_config)
    async with Client(server) as c:
        r = await c.call_tool("get_rabbitmq_version", {})
        assert r.is_error
        assert "authentication failed" in str(r.content)
        assert "definitely-wrong" not in str(r.content)


async def test_unreachable_management_reports_unavailable(app_config):
    app_config.rabbitmq.management.url = "http://127.0.0.1:1"
    app_config.rabbitmq.management.max_retries = 1
    server, _, _ = build_server(app_config)
    async with Client(server) as c:
        r = await c.call_tool("get_rabbitmq_version", {})
        assert r.is_error and "unreachable" in str(r.content)


async def test_vhost_allowlist_blocks_unscoped_listing(app_config):
    app_config.security.allowed_vhosts = ["/"]
    server, _, _ = build_server(app_config)
    async with Client(server) as c:
        assert (await c.call_tool("list_queues", {})).is_error
        assert not (await c.call_tool("list_queues", {"vhost": "/"})).is_error
        assert (await c.call_tool("get_queue_details", {"vhost": "other", "name": "x"})).is_error
