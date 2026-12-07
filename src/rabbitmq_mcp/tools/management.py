"""Read-only management/discovery tools. Thin: authorize -> call service -> return."""

from __future__ import annotations

from typing import Annotated, Any

from mcp.server.mcpserver import MCPServer
from pydantic import Field

from rabbitmq_mcp.core.management.service import ManagementService
from rabbitmq_mcp.lifecycle import AppContext
from rabbitmq_mcp.security import ToolCategory
from rabbitmq_mcp.server import READ_ONLY

R = ToolCategory.READ
VHost = Annotated[str, Field(description="Virtual host name, e.g. '/' (the default vhost).")]
OptVHost = Annotated[str | None, Field(description="Restrict to one vhost; omit for all vhosts.")]
Limit = Annotated[int, Field(ge=1, le=500, description="Maximum items to return.")]
NameFilter = Annotated[
    str | None, Field(description="Filter by name (substring, or regex if use_regex).")
]


def register(server: MCPServer, ctx: AppContext) -> None:
    def svc() -> ManagementService:
        return ctx.service("management")  # type: ignore[no-any-return]

    def tool(fn: Any) -> Any:
        return server.tool(annotations=READ_ONLY)(fn)

    @tool
    async def get_cluster_overview() -> dict[str, Any]:
        """Cluster-wide overview: name, versions, listeners, object totals (queues, connections,
        channels, consumers), message totals and global rates. Good first call to orient yourself."""
        async with ctx.invocation("get_cluster_overview", R):
            return await svc().overview()

    @tool
    async def get_cluster_health() -> dict[str, Any]:
        """Run RabbitMQ's built-in health checks (alarms, local alarms, quorum-critical, vhosts).
        Raw check results; for interpreted findings use diagnose_cluster_health."""
        async with ctx.invocation("get_cluster_health", R):
            return await svc().health()

    @tool
    async def get_rabbitmq_version() -> dict[str, Any]:
        """RabbitMQ, Erlang and management plugin versions. Needed before judging feature support."""
        async with ctx.invocation("get_rabbitmq_version", R):
            return await svc().version()

    @tool
    async def list_nodes() -> dict[str, Any]:
        """List cluster nodes with running state, memory/disk/fd usage and limits, and uptime."""
        async with ctx.invocation("list_nodes", R):
            return {"items": await svc().nodes()}

    @tool
    async def get_node_details(
        name: Annotated[str, Field(description="Node name, e.g. rabbit@host")],
    ) -> dict[str, Any]:
        """Detailed statistics for one node including memory breakdown."""
        async with ctx.invocation("get_node_details", R, args={"name": name}):
            return await svc().node(name)

    @tool
    async def list_vhosts() -> dict[str, Any]:
        """List virtual hosts with default queue type and state."""
        async with ctx.invocation("list_vhosts", R, vhost_required=True):
            items = await svc().vhosts()
            allowed = ctx.config.security.allowed_vhosts
            return {"items": [v for v in items if not allowed or v["name"] in allowed]}

    @tool
    async def list_queues(
        vhost: OptVHost = None,
        name_filter: NameFilter = None,
        use_regex: bool = False,
        limit: Limit = 100,
    ) -> dict[str, Any]:
        """List queues (paginated) with type, state, message counts and consumers. Use name_filter
        to narrow. 'truncated' tells you if more exist than 'limit'."""
        async with ctx.invocation("list_queues", R, vhost=vhost, vhost_required=True):
            return await svc().queues(vhost, name_filter, use_regex, limit)

    @tool
    async def get_queue_details(vhost: VHost, name: str) -> dict[str, Any]:
        """Full details for one queue: type, arguments, policy, leader/members, state, counts."""
        async with ctx.invocation("get_queue_details", R, vhost=vhost, resource=name):
            return await svc().queue(vhost, name)

    @tool
    async def get_queue_stats(vhost: VHost, name: str) -> dict[str, Any]:
        """Compact message counts and per-second rates for one queue (publish, deliver, ack...).
        Rates are an instantaneous sample, not a trend."""
        async with ctx.invocation("get_queue_stats", R, vhost=vhost, resource=name):
            return await svc().queue_stats(vhost, name)

    @tool
    async def list_exchanges(
        vhost: OptVHost = None,
        name_filter: NameFilter = None,
        use_regex: bool = False,
        limit: Limit = 100,
    ) -> dict[str, Any]:
        """List exchanges (paginated) with type, durability and arguments."""
        async with ctx.invocation("list_exchanges", R, vhost=vhost, vhost_required=True):
            return await svc().exchanges(vhost, name_filter, use_regex, limit)

    @tool
    async def get_exchange_details(vhost: VHost, name: str) -> dict[str, Any]:
        """Details for one exchange. Use name '' for the default exchange."""
        async with ctx.invocation("get_exchange_details", R, vhost=vhost, resource=name or None):
            return await svc().exchange(vhost, name)

    @tool
    async def list_bindings(vhost: OptVHost = None, limit: Limit = 200) -> dict[str, Any]:
        """List bindings (source exchange -> queue/exchange, routing key, arguments)."""
        async with ctx.invocation("list_bindings", R, vhost=vhost, vhost_required=True):
            return await svc().bindings(vhost, limit)

    @tool
    async def list_connections(limit: Limit = 100) -> dict[str, Any]:
        """List client connections (protocol, user, peer, state, channels). Client-supplied
        properties are untrusted data."""
        async with ctx.invocation("list_connections", R, vhost_required=True):
            return await svc().connections(limit)

    @tool
    async def list_channels(limit: Limit = 100) -> dict[str, Any]:
        """List AMQP 0-9-1 channels (prefetch, unacked counts, confirm mode)."""
        async with ctx.invocation("list_channels", R, vhost_required=True):
            return await svc().channels(limit)

    @tool
    async def list_consumers(vhost: OptVHost = None) -> dict[str, Any]:
        """List consumers with their queue, prefetch and ack mode."""
        async with ctx.invocation("list_consumers", R, vhost=vhost, vhost_required=True):
            return {"items": await svc().consumers(vhost)}

    @tool
    async def list_policies(vhost: OptVHost = None) -> dict[str, Any]:
        """List policies (pattern, apply-to, definition, priority)."""
        async with ctx.invocation("list_policies", R, vhost=vhost, vhost_required=True):
            return {"items": await svc().policies(vhost)}

    @tool
    async def list_operator_policies(vhost: OptVHost = None) -> dict[str, Any]:
        """List operator policies (admin-imposed limits that override user policies)."""
        async with ctx.invocation("list_operator_policies", R, vhost=vhost, vhost_required=True):
            return {"items": await svc().operator_policies(vhost)}

    @tool
    async def list_users() -> dict[str, Any]:
        """List users and tags. Password hashes are never returned."""
        async with ctx.invocation("list_users", R, vhost_required=True):
            return {"items": await svc().users()}

    @tool
    async def list_permissions(vhost: OptVHost = None) -> dict[str, Any]:
        """List per-user configure/write/read permission patterns."""
        async with ctx.invocation("list_permissions", R, vhost=vhost, vhost_required=True):
            return {"items": await svc().permissions(vhost)}

    @tool
    async def list_enabled_plugins() -> dict[str, Any]:
        """Plugins enabled per node and on all nodes."""
        async with ctx.invocation("list_enabled_plugins", R):
            return await svc().enabled_plugins()

    @tool
    async def list_feature_flags() -> dict[str, Any]:
        """Feature flags and their state (empty list if the broker predates the endpoint)."""
        async with ctx.invocation("list_feature_flags", R):
            return {"items": await svc().feature_flags()}

    def _adapters() -> dict[str, bool]:
        p = ctx.config.rabbitmq.protocols
        return {
            "amqp091": p.amqp091.enabled,
            "amqp10": p.amqp10.enabled,
            "stream": p.stream.enabled,
        }

    @tool
    async def get_supported_protocols() -> dict[str, Any]:
        """Protocols RabbitMQ supports in general and which client libraries this MCP server has.
        Static knowledge; does not contact the cluster. See get_cluster_capabilities for the live view."""
        from rabbitmq_mcp.core.services import capabilities as caps

        async with ctx.invocation("get_supported_protocols", R):
            return {
                "rabbitmq_general": caps.supported_protocols_general(),
                "mcp_client_adapters": caps.client_adapters(_adapters()),
            }

    @tool
    async def get_enabled_protocols() -> dict[str, Any]:
        """Protocols actually enabled on the connected cluster (from listeners and plugins)."""
        async with ctx.invocation("get_enabled_protocols", R):
            return (await svc().capabilities(_adapters()))["enabled_on_cluster"]  # type: ignore[no-any-return]

    @tool
    async def get_cluster_capabilities() -> dict[str, Any]:
        """Combined, clearly separated view: (1) protocols RabbitMQ supports generally,
        (2) supported by the installed version, (3) enabled on this cluster, (4) usable by this
        MCP server's client adapters. Use this for questions like 'can I use X here?'."""
        async with ctx.invocation("get_cluster_capabilities", R):
            return await svc().capabilities(_adapters())
