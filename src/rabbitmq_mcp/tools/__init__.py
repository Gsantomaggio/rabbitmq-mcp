"""MCP tool registration (thin wrappers over core services)."""

from __future__ import annotations

from typing import TYPE_CHECKING

from mcp.server.mcpserver import MCPServer

from rabbitmq_mcp.lifecycle import AppContext
from rabbitmq_mcp.security import ToolCategory

if TYPE_CHECKING:
    from rabbitmq_mcp.extensions.registry import ExtensionRegistry


def register_all(server: MCPServer, ctx: AppContext, registry: ExtensionRegistry) -> None:
    from rabbitmq_mcp.server import READ_ONLY
    from rabbitmq_mcp.tools import admin, diagnostics, management, messaging

    management.register(server, ctx)
    diagnostics.register(server, ctx)
    messaging.register(server, ctx)
    admin.register(server, ctx)

    @server.tool(annotations=READ_ONLY)
    async def get_server_status() -> dict[str, object]:
        """Report this MCP server's own status: version, security posture (read-only,
        inspection/publishing/destructive switches), configured protocols and loaded
        extensions. Call this first to learn which tools will be permitted."""
        async with ctx.invocation("get_server_status", ToolCategory.READ):
            c = ctx.config
            p = c.rabbitmq.protocols
            from rabbitmq_mcp import __version__

            health = await registry.health()
            return {
                "version": __version__,
                "security": {
                    "read_only": c.security.read_only,
                    "allow_message_inspection": c.security.allow_message_inspection,
                    "allow_message_publishing": c.security.allow_message_publishing,
                    "allow_destructive_operations": c.security.allow_destructive_operations,
                    "max_batch_size": c.security.max_batch_size,
                },
                "rabbitmq_enabled": c.rabbitmq.enabled,
                "protocol_adapters_configured": {
                    "amqp091": p.amqp091.enabled,
                    "amqp10": p.amqp10.enabled,
                    "stream": p.stream.enabled,
                },
                "extensions": {
                    n: {"state": h.state.value, "detail": h.detail} for n, h in health.items()
                },
            }
