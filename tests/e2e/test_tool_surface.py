from mcp.client import Client

from rabbitmq_mcp.config import AppConfig
from rabbitmq_mcp.server import build_server

SPEC_READ_TOOLS = [
    "get_cluster_overview",
    "get_cluster_health",
    "get_rabbitmq_version",
    "list_nodes",
    "get_node_details",
    "list_vhosts",
    "list_queues",
    "get_queue_details",
    "get_queue_stats",
    "list_exchanges",
    "get_exchange_details",
    "list_bindings",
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
]
SPEC_DIAG_TOOLS = [
    "diagnose_queue_backlog",
    "diagnose_consumer_health",
    "diagnose_cluster_health",
    "detect_unroutable_message_risks",
    "analyze_queue_configuration",
    "analyze_cluster_topology",
    "detect_resource_pressure",
]


async def test_spec_tools_registered_with_descriptions_and_readonly_hints():
    server, _, _ = build_server(AppConfig())
    async with Client(server) as c:
        tools = {t.name: t for t in (await c.list_tools()).tools}
    for name in SPEC_READ_TOOLS + SPEC_DIAG_TOOLS:
        t = tools[name]
        assert t.description and len(t.description) > 30, name
        assert t.annotations and t.annotations.read_only_hint is True, name
        assert t.input_schema["type"] == "object", name


async def test_rabbitmq_disabled_gives_clean_error_and_no_client():
    cfg = AppConfig()
    cfg.rabbitmq.enabled = False
    server, ctx, _ = build_server(cfg)
    assert "management" not in ctx.services
    async with Client(server) as c:
        r = await c.call_tool("get_rabbitmq_version", {})
        assert r.is_error and "not available" in str(r.content)
