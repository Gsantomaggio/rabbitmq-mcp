"""Messaging orchestration: protocol selection/validation, message construction, limits.

No MCP imports. Adapters are injected, so tests can supply fakes.
"""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any, Literal, Protocol
from urllib.parse import unquote, urlparse

from pydantic import BaseModel, Field

from rabbitmq_mcp.config import AppConfig
from rabbitmq_mcp.core.messaging.models import (
    UNTRUSTED_NOTICE,
    MessagingError,
    OutMessage,
    build_body,
)
from rabbitmq_mcp.security import SecurityPolicy

Protocol091_10 = Literal["amqp091", "amqp10"]

INSPECT_WARNING = (
    "Inspection is NOT guaranteed non-destructive. Messages were received and then returned to the "
    "queue, which can change redelivery state (AMQP 0-9-1: redelivered=true; AMQP 1.0: "
    "first_acquirer=false), can change delivery order relative to other consumers, can count towards "
    "delivery limits on quorum queues (verify your version's delivery-limit default), and affects "
    "queue statistics. If the connection drops mid-inspection messages are requeued by the broker."
)


class MessageInput(BaseModel):
    payload: str = Field(description="Message body. Interpreted per payload_encoding.")
    payload_encoding: Literal["text", "json", "base64"] = Field(
        "text", description="'json' validates the payload; 'base64' is decoded to raw bytes."
    )
    content_type: str | None = Field(None, description="Overrides the default for the encoding.")
    headers: dict[str, str | int | float | bool | None] = Field(
        default_factory=dict, description="Application headers (AMQP 1.0: application-properties)."
    )
    message_id: str | None = None
    correlation_id: str | None = None
    reply_to: str | None = None
    expiration_ms: int | None = Field(None, ge=1, description="Per-message TTL in milliseconds.")
    priority: int | None = Field(None, ge=0, le=255)
    persistent: bool = Field(True, description="Mark message durable/persistent.")


def to_out(m: MessageInput, policy: SecurityPolicy) -> OutMessage:
    body, default_ct = build_body(m.payload, m.payload_encoding)
    policy.check_payload(len(body))
    return OutMessage(
        body=body,
        content_type=m.content_type or default_ct,
        headers=dict(m.headers),
        message_id=m.message_id,
        correlation_id=m.correlation_id,
        reply_to=m.reply_to,
        expiration_ms=m.expiration_ms,
        priority=m.priority,
        persistent=m.persistent,
    )


def parse_offset(value: str | int) -> str | int | datetime:
    """'first'|'last'|'next' | non-negative int | ISO-8601 timestamp."""
    if isinstance(value, int):
        if value < 0:
            raise MessagingError("offset must be >= 0")
        return value
    v = value.strip().lower()
    if v in ("first", "last", "next"):
        return v
    if v.isdigit():
        return int(v)
    try:
        dt = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
    except ValueError as e:
        raise MessagingError(
            "offset must be 'first', 'last', 'next', an integer, or an ISO-8601 timestamp"
        ) from e
    return dt if dt.tzinfo else dt.replace(tzinfo=UTC)


class _Adapter(Protocol):
    async def health(self) -> dict[str, Any]: ...
    async def close(self) -> None: ...


class MessagingService:
    def __init__(self, config: AppConfig, policy: SecurityPolicy, adapters: dict[str, Any]) -> None:
        self.cfg, self.policy, self._adapters = config, policy, adapters

    def adapter(self, protocol: str) -> Any:
        a = self._adapters.get(protocol)
        if a is None:
            raise MessagingError(
                f"protocol {protocol!r} is not enabled; set rabbitmq.protocols.{protocol}.enabled: true"
            )
        return a

    def vhost_of(self, protocol: str) -> str:
        p = self.cfg.rabbitmq.protocols
        if protocol == "amqp091":
            path = urlparse(p.amqp091.url.get_secret_value()).path
            return unquote(path[1:]) if len(path) > 1 else "/"
        return p.amqp10.virtual_host if protocol == "amqp10" else p.stream.virtual_host

    # ---- capabilities / health --------------------------------------------
    async def protocol_status(self) -> dict[str, Any]:
        out: dict[str, Any] = {}
        for name in ("amqp091", "amqp10", "stream"):
            a = self._adapters.get(name)
            out[name] = await a.health() if a else {"enabled": False}
        return out

    # ---- publish -----------------------------------------------------------
    @staticmethod
    def _target(queue: str | None, exchange: str | None, routing_key: str | None) -> None:
        if queue and exchange is not None:
            raise MessagingError("specify either queue OR exchange (+ routing_key), not both")
        if not queue and exchange is None:
            raise MessagingError("specify queue, or exchange with routing_key")

    async def publish(
        self,
        protocol: Protocol091_10,
        messages: list[MessageInput],
        queue: str | None,
        exchange: str | None,
        routing_key: str | None,
    ) -> dict[str, Any]:
        self._target(queue, exchange, routing_key)
        self.policy.check_batch(len(messages))
        self.policy.check_vhost(self.vhost_of(protocol))
        self.policy.check_resource(queue or exchange or None)
        out = [to_out(m, self.policy) for m in messages]
        a = self.adapter(protocol)
        if protocol == "amqp091":
            results = await a.publish(exchange or "", queue if queue else (routing_key or ""), out)
        else:
            results = await a.publish(
                out, queue=queue, exchange=exchange or None, routing_key=routing_key
            )
        return {
            "protocol": protocol,
            "results": results,
            "published": len(out),
            "all_routed": all(r.get("routed") for r in results),
            "semantics": (
                "publisher confirms + mandatory return"
                if protocol == "amqp091"
                else "AMQP 1.0 outcomes: accepted | rejected | released(=unroutable)"
            ),
        }

    # ---- inspect / consume -------------------------------------------------------
    def _bound(self, n: int) -> int:
        return min(n, self.cfg.security.max_inspect_messages)

    async def fetch_queue(
        self,
        protocol: Protocol091_10,
        queue: str,
        max_messages: int,
        mode: str,
        wait_seconds: float,
    ) -> dict[str, Any]:
        self.policy.check_vhost(self.vhost_of(protocol))
        self.policy.check_resource(queue)
        n = self._bound(max_messages)
        wait = min(wait_seconds, self.cfg.security.max_inspect_seconds)
        limit = self.cfg.security.max_payload_bytes
        a = self.adapter(protocol)
        res: dict[str, Any]
        if protocol == "amqp091":
            res = await a.fetch(queue, n, mode, limit)
        else:
            res = await a.fetch(queue, n, mode, wait, limit)
        res.update(
            protocol=protocol,
            queue=queue,
            requested=max_messages,
            bound_applied=n,
            untrusted_content_notice=UNTRUSTED_NOTICE,
        )
        if mode == "inspect":
            res["warning"] = INSPECT_WARNING
        return res

    # ---- streams ------------------------------------------------------------------
    async def stream_publish(
        self,
        messages: list[MessageInput],
        stream: str | None,
        super_stream: str | None,
        routing_keys: list[str] | None,
        routing: Literal["hash", "key"],
    ) -> dict[str, Any]:
        if bool(stream) == bool(super_stream):
            raise MessagingError("specify exactly one of stream or super_stream")
        self.policy.check_batch(len(messages))
        self.policy.check_vhost(self.vhost_of("stream"))
        self.policy.check_resource(stream or super_stream)
        out = [to_out(m, self.policy) for m in messages]
        a = self.adapter("stream")
        if stream:
            res = await a.publish(stream, out)
            note = "confirms received; publishing_id is client-side, NOT the stream offset"
        else:
            if not routing_keys or len(routing_keys) != len(out):
                raise MessagingError("super_stream publishing needs one routing_key per message")
            res = await a.publish_super(super_stream, out, routing_keys, routing)
            note = f"super stream routed by {routing}"
        return {"protocol": "stream", "results": res, "published": len(out), "semantics": note}

    async def stream_fetch(
        self, stream: str, offset: str | int, max_messages: int, wait_seconds: float
    ) -> dict[str, Any]:
        self.policy.check_vhost(self.vhost_of("stream"))
        self.policy.check_resource(stream)
        spec = parse_offset(offset)
        res: dict[str, Any] = await self.adapter("stream").fetch(
            stream,
            spec,
            self._bound(max_messages),
            min(wait_seconds, self.cfg.security.max_inspect_seconds),
            self.cfg.security.max_payload_bytes,
        )
        res.update(
            protocol="stream",
            stream=stream,
            bound_applied=self._bound(max_messages),
            untrusted_content_notice=UNTRUSTED_NOTICE,
            note="Stream reads are replayable: no offset is stored and nothing is removed. Pass "
            "next_offset to continue where this call stopped.",
        )
        return res
