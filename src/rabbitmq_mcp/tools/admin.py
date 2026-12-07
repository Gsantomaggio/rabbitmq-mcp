"""Administrative tools. Every call is authorized and audited by AppContext.invocation; nothing runs
implicitly and destructive tools require server-enforced confirmation (see SecurityPolicy)."""

from __future__ import annotations

from typing import Annotated, Any, Literal

from mcp.server.mcpserver import MCPServer
from pydantic import Field

from rabbitmq_mcp.core.management.admin import AdminService
from rabbitmq_mcp.core.messaging.service import MessagingService
from rabbitmq_mcp.lifecycle import AppContext
from rabbitmq_mcp.security import ToolCategory
from rabbitmq_mcp.server import DESTRUCTIVE, WRITE

A, D = ToolCategory.ADMIN, ToolCategory.DESTRUCTIVE
Confirm = Annotated[
    str,
    Field(
        description="Server-enforced confirmation: must equal the resource "
        "name exactly (shown in the denial message)."
    ),
]
Args = Annotated[
    dict[str, Any], Field(description="Extra arguments (validated against an allowlist).")
]


def register(server: MCPServer, ctx: AppContext) -> None:
    def adm() -> AdminService:
        return ctx.service("admin")  # type: ignore[no-any-return]

    @server.tool(annotations=WRITE)
    async def create_queue(
        vhost: str,
        name: str,
        queue_type: Literal["classic", "quorum", "stream"] = "quorum",
        durable: bool = True,
        auto_delete: bool = False,
        arguments: Args | None = None,
    ) -> dict[str, Any]:
        """Declare a queue (idempotent; fails if it exists with different settings). Types: classic,
        quorum (replicated, durable), stream (append-only log). Validated against the cluster's RabbitMQ
        version; `arguments` are limited to known x-* arguments for that type."""
        async with ctx.invocation(
            "create_queue",
            A,
            vhost=vhost,
            resource=name,
            args={"vhost": vhost, "name": name, "type": queue_type},
        ):
            return await adm().create_queue(
                vhost, name, queue_type, durable, auto_delete, arguments or {}
            )

    @server.tool(annotations=DESTRUCTIVE)
    async def delete_queue(
        vhost: str, name: str, confirm: Confirm, if_empty: bool = False, if_unused: bool = False
    ) -> dict[str, Any]:
        """DELETE a queue and all its messages permanently. Disabled by default; needs operator opt-in
        and confirm=<queue name>. if_empty/if_unused make the broker refuse unless the condition holds."""
        async with ctx.invocation(
            "delete_queue",
            D,
            vhost=vhost,
            resource=name,
            confirm=confirm,
            args={"vhost": vhost, "name": name},
        ):
            return await adm().delete_queue(vhost, name, if_empty, if_unused)

    @server.tool(annotations=DESTRUCTIVE)
    async def purge_queue(vhost: str, name: str, confirm: Confirm) -> dict[str, Any]:
        """Remove ALL ready messages from a queue permanently (unacknowledged ones are not affected).
        Not supported for streams. Disabled by default; needs confirm=<queue name>."""
        async with ctx.invocation(
            "purge_queue",
            D,
            vhost=vhost,
            resource=name,
            confirm=confirm,
            args={"vhost": vhost, "name": name},
        ):
            return await adm().purge_queue(vhost, name)

    @server.tool(annotations=WRITE)
    async def create_exchange(
        vhost: str,
        name: str,
        exchange_type: str = "direct",
        durable: bool = True,
        auto_delete: bool = False,
        internal: bool = False,
        arguments: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Declare an exchange. `exchange_type` is checked against the types ENABLED on the cluster
        (direct, fanout, topic, headers, plus plugin types such as x-consistent-hash)."""
        async with ctx.invocation(
            "create_exchange",
            A,
            vhost=vhost,
            resource=name,
            args={"vhost": vhost, "name": name, "type": exchange_type},
        ):
            return await adm().create_exchange(
                vhost, name, exchange_type, durable, auto_delete, internal, arguments or {}
            )

    @server.tool(annotations=DESTRUCTIVE)
    async def delete_exchange(
        vhost: str, name: str, confirm: Confirm, if_unused: bool = False
    ) -> dict[str, Any]:
        """DELETE an exchange (its bindings go with it; messages published to it afterwards are
        unroutable). Built-in exchanges are refused. Needs confirm=<exchange name>."""
        async with ctx.invocation(
            "delete_exchange",
            D,
            vhost=vhost,
            resource=name,
            confirm=confirm,
            args={"vhost": vhost, "name": name},
        ):
            return await adm().delete_exchange(vhost, name, if_unused)

    @server.tool(annotations=WRITE)
    async def create_binding(
        vhost: str,
        source: str,
        destination: str,
        destination_type: Literal["queue", "exchange"] = "queue",
        routing_key: str = "",
        arguments: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Bind an exchange (`source`) to a queue or another exchange with a routing key."""
        async with ctx.invocation(
            "create_binding",
            A,
            vhost=vhost,
            resource=destination,
            args={"vhost": vhost, "source": source, "destination": destination},
        ):
            return await adm().create_binding(
                vhost, source, destination, destination_type, routing_key, arguments or {}
            )

    @server.tool(annotations=DESTRUCTIVE)
    async def delete_binding(
        vhost: str,
        source: str,
        destination: str,
        routing_key: str,
        confirm: Confirm,
        destination_type: Literal["queue", "exchange"] = "queue",
    ) -> dict[str, Any]:
        """Remove ONE binding matching source, destination and routing_key (refuses if ambiguous).
        Messages may become unroutable. Needs confirm=<destination name>."""
        async with ctx.invocation(
            "delete_binding",
            D,
            vhost=vhost,
            resource=destination,
            confirm=confirm,
            args={"vhost": vhost, "source": source, "destination": destination},
        ):
            return await adm().delete_binding(
                vhost, source, destination, destination_type, routing_key
            )

    @server.tool(annotations=WRITE)
    async def create_vhost(
        name: str,
        description: str = "",
        default_queue_type: Literal["classic", "quorum"] | None = None,
        tags: list[str] | None = None,
    ) -> dict[str, Any]:
        """Create a virtual host (idempotent). Does not grant any user access to it."""
        async with ctx.invocation("create_vhost", A, vhost=name, args={"name": name}):
            return await adm().create_vhost(name, description, default_queue_type, tags or [])

    @server.tool(annotations=DESTRUCTIVE)
    async def delete_vhost(name: str, confirm: Confirm) -> dict[str, Any]:
        """DELETE a virtual host with EVERYTHING in it (queues, exchanges, messages, permissions).
        The default vhost '/' is always refused. Needs confirm=<vhost name>."""
        async with ctx.invocation(
            "delete_vhost", D, vhost=name, resource=name, confirm=confirm, args={"name": name}
        ):
            return await adm().delete_vhost(name)

    @server.tool(annotations=WRITE)
    async def set_policy(
        vhost: str,
        name: str,
        pattern: str,
        definition: Annotated[
            dict[str, Any],
            Field(description="Policy keys, e.g. {'max-length': 10000, 'message-ttl': 60000}."),
        ],
        apply_to: Literal[
            "queues", "classic_queues", "quorum_queues", "streams", "exchanges", "all"
        ] = "queues",
        priority: int = 0,
    ) -> dict[str, Any]:
        """Create or update a policy (applies to existing AND future matching objects). Changes can
        affect many queues at once; review with list_queues first. The broker validates the keys."""
        async with ctx.invocation(
            "set_policy",
            A,
            vhost=vhost,
            resource=name,
            args={"vhost": vhost, "name": name, "pattern": pattern},
        ):
            return await adm().set_policy(vhost, name, pattern, apply_to, definition, priority)

    @server.tool(annotations=DESTRUCTIVE)
    async def delete_policy(vhost: str, name: str, confirm: Confirm) -> dict[str, Any]:
        """Delete a policy; objects it governed revert to their own arguments. Needs confirm=<name>."""
        async with ctx.invocation(
            "delete_policy",
            D,
            vhost=vhost,
            resource=name,
            confirm=confirm,
            args={"vhost": vhost, "name": name},
        ):
            return await adm().delete_policy(vhost, name)

    @server.tool(annotations=WRITE)
    async def create_super_stream(
        name: str,
        partitions: Annotated[int, Field(ge=1, le=64)] = 3,
        arguments: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Create a super stream (partitioned stream) via the Stream Protocol. Partitions are named
        <name>-0..N-1 with binding keys '0'..'N-1'. Needs the stream protocol enabled."""
        async with ctx.invocation(
            "create_super_stream", A, resource=name, args={"name": name, "partitions": partitions}
        ):
            msg: MessagingService = ctx.service("messaging")
            return dict(
                await msg.adapter("stream").create_super_stream(name, partitions, arguments)
            )

    @server.tool(annotations=DESTRUCTIVE)
    async def delete_super_stream(name: str, confirm: Confirm) -> dict[str, Any]:
        """DELETE a super stream and all its partitions permanently. Needs confirm=<name>."""
        async with ctx.invocation(
            "delete_super_stream", D, resource=name, confirm=confirm, args={"name": name}
        ):
            msg: MessagingService = ctx.service("messaging")
            await msg.adapter("stream").delete_super_stream(name)
            return {"name": name, "deleted": True}
