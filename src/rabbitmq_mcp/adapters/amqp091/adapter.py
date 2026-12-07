"""AMQP 0-9-1 adapter (Pika BlockingConnection).

Threading: Pika connections/channels are not thread-safe, so ALL Pika calls run on one dedicated
worker thread (``ThreadWorker(max_workers=1)``). The connection is opened lazily and re-opened if
found closed (e.g. missed heartbeats while idle, since BlockingConnection only services
heartbeats during calls).

Semantics kept native: publisher confirms + ``mandatory`` return, ``basic_get`` + ack/nack.
"""

from __future__ import annotations

import logging
import ssl
import warnings
from typing import Any

import pika
import pika.exceptions
from pika.adapters.blocking_connection import BlockingChannel

from rabbitmq_mcp.config import AMQP091Config
from rabbitmq_mcp.core.messaging.models import (
    MessagingError,
    OutMessage,
    clean_headers,
    render_body,
)
from rabbitmq_mcp.core.messaging.worker import ThreadWorker

log = logging.getLogger("rabbitmq_mcp.amqp091")


class AMQP091Adapter:
    protocol = "amqp091"

    def __init__(self, cfg: AMQP091Config, metrics: Any = None) -> None:
        self._cfg = cfg
        self._metrics = metrics
        self._w = ThreadWorker("pika")
        self._conn: pika.BlockingConnection | None = None
        self._pub_ch: BlockingChannel | None = None

    # ---- lifecycle (worker thread) ---------------------------------------
    def _params(self) -> pika.URLParameters:
        p = pika.URLParameters(self._cfg.url.get_secret_value())
        p.socket_timeout = self._cfg.socket_timeout
        p.blocked_connection_timeout = self._cfg.socket_timeout
        p.connection_attempts = 1
        p.client_properties = {"connection_name": "rabbitmq-mcp"}
        if p.ssl_options is not None or self._cfg.url.get_secret_value().startswith("amqps"):
            ctx = ssl.create_default_context(cafile=self._cfg.ca_file)
            if not self._cfg.verify_tls:
                ctx.check_hostname = False
                ctx.verify_mode = ssl.CERT_NONE
            p.ssl_options = pika.SSLOptions(ctx, p.host)
        return p

    def _ensure(self) -> pika.BlockingConnection:
        if self._conn is None or self._conn.is_closed:
            self._pub_ch = None
            try:
                with warnings.catch_warnings():  # deprecated in 1.5.x; see ADR 0004
                    warnings.simplefilter("ignore", DeprecationWarning)
                    self._conn = pika.BlockingConnection(self._params())
            except pika.exceptions.ProbableAuthenticationError as e:
                self._count("connect_failures")
                raise MessagingError("AMQP 0-9-1 authentication failed") from e
            except (pika.exceptions.AMQPError, OSError) as e:
                self._count("connect_failures")
                raise MessagingError(f"AMQP 0-9-1 connection failed ({type(e).__name__})") from e
        return self._conn

    def _count(self, name: str) -> None:
        if self._metrics:
            self._metrics.inc(f"amqp091_{name}_total")

    def _publish_channel(self) -> BlockingChannel:
        conn = self._ensure()
        if self._pub_ch is None or self._pub_ch.is_closed:
            self._pub_ch = conn.channel()
            self._pub_ch.confirm_delivery()
        return self._pub_ch

    # ---- public async API --------------------------------------------------
    async def health(self) -> dict[str, Any]:
        def go() -> dict[str, Any]:
            c = self._ensure()
            return {"connected": c.is_open}

        try:
            return await self._w.run(go)
        except MessagingError as e:
            return {"connected": False, "error": str(e)}

    async def close(self) -> None:
        def go() -> None:
            try:
                if self._conn and self._conn.is_open:
                    self._conn.close()
            except Exception:
                log.debug("error closing pika connection", exc_info=True)

        await self._w.run(go)
        self._w.shutdown()

    async def publish(
        self, exchange: str, routing_key: str, messages: list[OutMessage], mandatory: bool = True
    ) -> list[dict[str, Any]]:
        """Publish with publisher confirms. One result per message:
        ``confirmed`` (broker took responsibility), ``routed`` (mandatory return seen)."""
        return await self._w.run(self._publish, exchange, routing_key, messages, mandatory)

    def _publish(
        self, exchange: str, routing_key: str, messages: list[OutMessage], mandatory: bool
    ) -> list[dict[str, Any]]:
        ch = self._publish_channel()
        results: list[dict[str, Any]] = []
        for m in messages:
            props = pika.BasicProperties(
                content_type=m.content_type,
                headers=m.headers or None,
                delivery_mode=2 if m.persistent else 1,
                message_id=m.message_id,
                correlation_id=m.correlation_id,
                reply_to=m.reply_to,
                expiration=str(m.expiration_ms) if m.expiration_ms is not None else None,
                priority=m.priority,
            )
            try:
                ch.basic_publish(exchange, routing_key, m.body, props, mandatory=mandatory)
                results.append({"confirmed": True, "routed": True})
            except pika.exceptions.UnroutableError:
                results.append(
                    {
                        "confirmed": True,
                        "routed": False,
                        "note": "broker confirmed but returned the message as unroutable",
                    }
                )
            except pika.exceptions.NackError:
                self._count("publish_failures")
                results.append(
                    {
                        "confirmed": False,
                        "routed": None,
                        "note": "broker negatively acknowledged (nack) the publish",
                    }
                )
            except (pika.exceptions.AMQPError, OSError) as e:
                self._count("publish_failures")
                self._pub_ch = None
                raise MessagingError(f"publish failed: {type(e).__name__}") from e
        return results

    async def fetch(
        self, queue: str, count: int, mode: str, body_limit: int = 1_048_576
    ) -> dict[str, Any]:
        """Bounded ``basic_get``. ``mode='inspect'`` NACKs-with-requeue afterwards (state-affecting:
        marks messages redelivered, may reorder, can count towards delivery limits).
        ``mode='consume'`` ACKs (removes the messages permanently)."""
        return await self._w.run(self._fetch, queue, count, mode, body_limit)

    def _fetch(self, queue: str, count: int, mode: str, body_limit: int) -> dict[str, Any]:
        conn = self._ensure()
        ch = conn.channel()
        msgs: list[dict[str, Any]] = []
        last_tag: int | None = None
        try:
            try:
                for _ in range(count):
                    method, props, body = ch.basic_get(queue, auto_ack=False)
                    if method is None:
                        break
                    last_tag = method.delivery_tag
                    props = props or pika.BasicProperties()
                    body = body or b""
                    msgs.append(
                        {
                            **render_body(body, body_limit),
                            "content_type": props.content_type,
                            "headers": clean_headers(props.headers),
                            "properties": {
                                k: v
                                for k, v in {
                                    "message_id": props.message_id,
                                    "correlation_id": props.correlation_id,
                                    "reply_to": props.reply_to,
                                    "expiration": props.expiration,
                                    "priority": props.priority,
                                    "delivery_mode": props.delivery_mode,
                                    "timestamp": props.timestamp,
                                    "type": props.type,
                                    "app_id": props.app_id,
                                }.items()
                                if v is not None
                            },
                            "delivery": {
                                "redelivered": method.redelivered,
                                "exchange": method.exchange,
                                "routing_key": method.routing_key,
                            },
                        }
                    )
            except pika.exceptions.ChannelClosedByBroker as e:
                raise MessagingError(f"broker refused basic_get: {e.reply_text}") from e
            if last_tag is not None:
                if mode == "consume":
                    ch.basic_ack(last_tag, multiple=True)
                else:
                    ch.basic_nack(last_tag, multiple=True, requeue=True)
        finally:
            try:
                if ch.is_open:
                    ch.close()
            except Exception:
                log.debug("channel close failed", exc_info=True)
        return {
            "messages": msgs,
            "count": len(msgs),
            "action": "acked (removed from queue)" if mode == "consume" else "nacked with requeue",
        }
