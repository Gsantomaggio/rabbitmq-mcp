"""Deterministic diagnostic tools (no LLM inside the server)."""

from __future__ import annotations

import asyncio
from typing import Annotated, Any

from mcp.server.mcpserver import MCPServer
from pydantic import Field

from rabbitmq_mcp.core.diagnostics import engine
from rabbitmq_mcp.core.diagnostics.models import DiagnosticReport
from rabbitmq_mcp.core.management.service import ManagementService
from rabbitmq_mcp.lifecycle import AppContext
from rabbitmq_mcp.security import ToolCategory
from rabbitmq_mcp.server import READ_ONLY

R = ToolCategory.READ


def register(server: MCPServer, ctx: AppContext) -> None:
    def svc() -> ManagementService:
        return ctx.service("management")  # type: ignore[no-any-return]

    def out(rep: DiagnosticReport) -> dict[str, Any]:
        d = rep.model_dump(mode="json")
        d["worst_severity"] = rep.worst.value
        return d

    @server.tool(annotations=READ_ONLY)
    async def diagnose_queue_backlog(vhost: str, queue: str) -> dict[str, Any]:
        """Deterministic analysis of why a queue may be accumulating messages. Returns observations
        (facts), possible causes (hypotheses), severity, confidence and next investigation steps.
        Read-only; uses a single snapshot, so no trend claims."""
        async with ctx.invocation("diagnose_queue_backlog", R, vhost=vhost, resource=queue):
            return out(engine.diagnose_queue_backlog(await svc().queue(vhost, queue)))

    @server.tool(annotations=READ_ONLY)
    async def diagnose_consumer_health(
        vhost: Annotated[str, Field(description="Vhost to examine.")],
        queue: Annotated[str | None, Field(description="Limit to one queue.")] = None,
    ) -> dict[str, Any]:
        """Check consumers for risky settings (unlimited prefetch, auto-ack) and queues with
        messages but no consumers."""
        async with ctx.invocation("diagnose_consumer_health", R, vhost=vhost, resource=queue):
            consumers, qs = await asyncio.gather(
                svc().consumers(vhost), svc().queues(vhost, None, False, 500)
            )
            qitems = qs["items"]
            if queue:
                consumers = [c for c in consumers if c.get("queue", {}).get("name") == queue]
                qitems = [q for q in qitems if q.get("name") == queue]
            return out(engine.diagnose_consumer_health(consumers, qitems))

    @server.tool(annotations=READ_ONLY)
    async def diagnose_cluster_health() -> dict[str, Any]:
        """Interpret health checks, node state, partitions and resource usage into findings."""
        async with ctx.invocation("diagnose_cluster_health", R):
            health, nodes, ov = await asyncio.gather(
                svc().health(), svc().nodes(), svc().overview()
            )
            return out(engine.diagnose_cluster_health(health, nodes, ov))

    @server.tool(annotations=READ_ONLY)
    async def detect_unroutable_message_risks(vhost: str) -> dict[str, Any]:
        """Find exchanges that drop unroutable messages or have no bindings/alternate-exchange."""
        async with ctx.invocation("detect_unroutable_message_risks", R, vhost=vhost):
            ex, b = await asyncio.gather(
                svc().exchanges(vhost, None, False, 500), svc().bindings(vhost, 5000)
            )
            return out(engine.detect_unroutable_message_risks(ex["items"], b["items"]))

    @server.tool(annotations=READ_ONLY)
    async def analyze_queue_configuration(
        vhost: str,
        queue: Annotated[
            str | None, Field(description="One queue; omit to scan the vhost.")
        ] = None,
        limit: Annotated[int, Field(ge=1, le=500)] = 200,
    ) -> dict[str, Any]:
        """Review queue settings (type, durability, limits, quorum replica count) for risky
        configurations. Does not change anything."""
        async with ctx.invocation("analyze_queue_configuration", R, vhost=vhost, resource=queue):
            if queue:
                qs = [await svc().queue(vhost, queue)]
            else:
                qs = (await svc().queues(vhost, None, False, limit))["items"]
            ov = await svc().overview()
            return out(engine.analyze_queue_configuration(qs, ov.get("default_queue_type")))

    @server.tool(annotations=READ_ONLY)
    async def analyze_cluster_topology() -> dict[str, Any]:
        """Assess node count parity, leader distribution and vhost state."""
        async with ctx.invocation("analyze_cluster_topology", R, vhost_required=True):
            nodes, qs, vh = await asyncio.gather(
                svc().nodes(), svc().queues(None, None, False, 500), svc().vhosts()
            )
            return out(engine.analyze_cluster_topology(nodes, qs["items"], vh))

    @server.tool(annotations=READ_ONLY)
    async def detect_resource_pressure() -> dict[str, Any]:
        """Flag nodes near memory, disk, file-descriptor, socket or process limits."""
        async with ctx.invocation("detect_resource_pressure", R):
            return out(engine.detect_resource_pressure(await svc().nodes()))
