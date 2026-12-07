"""AMQP 1.0 adapter on ``rabbitmq-amqp-python-client`` 2.0.0rc1 (release candidate).

All RC-specific API usage is confined to this file. The client is synchronous with its own delivery
threads; a ``Connection`` is thread-safe, publishers/consumers are created per operation. Blocking
calls run in a small thread pool so the event loop is never blocked.

Native semantics kept: publish *outcomes* (accepted / rejected / released - released means
unroutable), and consumer *settlement* (accept / discard / requeue via ``Context``).
"""

from __future__ import annotations

import logging
import ssl
import threading
import time
from typing import Any

from rabbitmq_amqp_python_client import (
    AMQPError,
    ApplicationProperties,
    AuthenticationError,
    Connection,
    ConnectionParameters,
    Context,
    Header,
    Message,
    OutcomeState,
    Properties,
)

from rabbitmq_mcp.config import AMQP10Config
from rabbitmq_mcp.core.messaging.models import (
    MessagingError,
    OutMessage,
    clean_headers,
    render_body,
)
from rabbitmq_mcp.core.messaging.worker import ThreadWorker

log = logging.getLogger("rabbitmq_mcp.amqp10")


def settle_split(received: list[Any], count: int, mode: str) -> tuple[list[Any], list[Any]]:
    """Settle ONLY the first ``count`` deliveries (accept for consume, requeue for inspect) and always
    requeue the rest.

    Link credit is not a reliable bound: RabbitMQ 4.1.8 delivered 5 messages to a consumer that
    granted ``credit=2``. Accepting everything received would silently remove messages the caller
    never saw, so surplus deliveries are released back to the queue regardless of mode.
    """
    items, surplus = received[:count], received[count:]
    for ctx, _ in items:
        ctx.accept() if mode == "consume" else ctx.requeue()
    for ctx, _ in surplus:
        ctx.requeue()
    return items, surplus


class AMQP10Adapter:
    protocol = "amqp10"

    def __init__(self, cfg: AMQP10Config, metrics: Any = None) -> None:
        self._cfg = cfg
        self._metrics = metrics
        self._w = ThreadWorker("amqp10", max_workers=4)
        self._conn: Connection | None = None
        self._lock = threading.Lock()

    # ---- connection --------------------------------------------------------
    def _tls(self) -> ssl.SSLContext | None:
        if not self._cfg.tls:
            return None
        ctx = ssl.create_default_context(cafile=self._cfg.ca_file)
        if not self._cfg.verify_tls:
            ctx.check_hostname = False
            ctx.verify_mode = ssl.CERT_NONE
        return ctx

    def _ensure(self) -> Connection:
        with self._lock:
            if self._conn is not None and self._conn.is_open:
                return self._conn
            c = self._cfg
            try:
                self._conn = Connection(
                    ConnectionParameters(
                        host=c.host,
                        port=c.port,
                        virtual_host=c.virtual_host,
                        user=c.username,
                        password=c.password.get_secret_value(),
                        tls=self._tls(),
                    )
                )
            except AuthenticationError as e:
                self._count("connect_failures")
                raise MessagingError("AMQP 1.0 authentication failed") from e
            except (AMQPError, OSError) as e:
                self._count("connect_failures")
                raise MessagingError(f"AMQP 1.0 connection failed ({type(e).__name__})") from e
            return self._conn

    def _count(self, name: str) -> None:
        if self._metrics:
            self._metrics.inc(f"amqp10_{name}_total")

    async def health(self) -> dict[str, Any]:
        def go() -> dict[str, Any]:
            c = self._ensure()
            return {"connected": c.is_open, "broker_version": str(c.broker_version)}

        try:
            return await self._w.run(go)
        except MessagingError as e:
            return {"connected": False, "error": str(e)}

    async def close(self) -> None:
        def go() -> None:
            try:
                if self._conn is not None and self._conn.is_open:
                    self._conn.close()
            except Exception:
                log.debug("close failed", exc_info=True)

        await self._w.run(go)
        self._w.shutdown()

    # ---- publish -----------------------------------------------------------
    @staticmethod
    def _to_message(m: OutMessage) -> Message:
        # RC quirk: Header(priority=None) fails to encode, so pass only fields that are set.
        hdr: dict[str, Any] = {"durable": m.persistent}
        if m.priority is not None:
            hdr["priority"] = m.priority
        if m.expiration_ms is not None:
            hdr["ttl"] = m.expiration_ms
        return Message(
            body=m.body,
            header=Header(**hdr),
            properties=Properties(
                message_id=m.message_id,
                correlation_id=m.correlation_id,
                reply_to=m.reply_to,
                content_type=m.content_type,
            ),
            application_properties=ApplicationProperties(dict(m.headers)) if m.headers else None,
        )

    async def publish(
        self,
        messages: list[OutMessage],
        *,
        queue: str | None = None,
        exchange: str | None = None,
        routing_key: str | None = None,
    ) -> list[dict[str, Any]]:
        """Publish to a queue address or an exchange (+routing key). Returns one broker outcome
        per message: ``accepted`` | ``rejected`` | ``released`` (= not routed to any queue)."""
        if bool(queue) == bool(exchange):
            raise MessagingError("specify exactly one of queue or exchange")
        return await self._w.run(self._publish, messages, queue, exchange, routing_key)

    def _publish(
        self,
        messages: list[OutMessage],
        queue: str | None,
        exchange: str | None,
        routing_key: str | None,
    ) -> list[dict[str, Any]]:
        conn = self._ensure()
        try:
            b = conn.publisher_builder()
            b = b.queue(queue) if queue else b.exchange(exchange or "")
            if exchange and routing_key:
                b = b.key(routing_key)
            pub = b.build()
        except AMQPError as e:
            raise MessagingError(f"cannot open AMQP 1.0 publisher: {type(e).__name__}: {e}") from e
        out: list[dict[str, Any]] = []
        try:
            for m in messages:
                try:
                    r = pub.publish(self._to_message(m))
                except AMQPError as e:
                    self._count("publish_failures")
                    raise MessagingError(f"publish failed: {type(e).__name__}") from e
                st = r.outcome.state
                item: dict[str, Any] = {"outcome": st.value, "routed": st is OutcomeState.ACCEPTED}
                if st is OutcomeState.RELEASED:
                    item["note"] = "released: broker could not route the message to any queue"
                if st is OutcomeState.REJECTED:
                    self._count("publish_failures")
                    d = r.outcome.rejection_details
                    if d:
                        item["rejection"] = {"reason": d.reason, "queue": d.rejected_by_queue}
                out.append(item)
        finally:
            try:
                pub.close()
            except Exception:
                log.debug("publisher close failed", exc_info=True)
        return out

    # ---- receive -----------------------------------------------------------
    async def fetch(
        self, queue: str, count: int, mode: str, wait_seconds: float, body_limit: int = 1_048_576
    ) -> dict[str, Any]:
        """Receive up to ``count`` messages, then settle them all at once.

        ``mode='inspect'`` settles every delivery with *requeue* (released); ``mode='consume'``
        *accepts* them (removed). Stops early when ``count`` is reached or the queue is idle for
        ~1s. Not guaranteed non-destructive: requeue can change redelivery state and ordering."""
        return await self._w.run(self._fetch, queue, count, mode, wait_seconds, body_limit)

    def _fetch(
        self, queue: str, count: int, mode: str, wait_seconds: float, body_limit: int
    ) -> dict[str, Any]:
        conn = self._ensure()
        got: list[tuple[Context, Message]] = []
        lock = threading.Lock()
        last = [time.monotonic()]

        def handler(ctx: Context, msg: Message) -> None:
            with lock:
                got.append((ctx, msg))
                last[0] = time.monotonic()

        try:
            consumer = (
                conn.consumer_builder()
                .queue(queue)
                .initial_credits(count)
                .message_handler(handler)
                .build()
            )
        except AMQPError as e:
            raise MessagingError(f"cannot open AMQP 1.0 consumer: {type(e).__name__}: {e}") from e
        start = time.monotonic()
        try:
            while True:
                with lock:
                    n, idle = len(got), time.monotonic() - last[0]
                if n >= count:
                    break
                if time.monotonic() - start >= wait_seconds:
                    break
                if idle >= 1.0 and time.monotonic() - start >= 1.0:
                    break
                time.sleep(0.05)
            with lock:
                received = list(got)
            items, surplus = settle_split(received, count, mode)
        finally:
            try:
                consumer.close()
            except Exception:
                log.debug("consumer close failed", exc_info=True)
        return {
            "messages": [self._render(m, body_limit) for _, m in items],
            "count": len(items),
            "action": "accepted (removed from queue)" if mode == "consume" else "released/requeued",
            "surplus_released": len(surplus),
        }

    @staticmethod
    def _render(m: Message, body_limit: int) -> dict[str, Any]:
        try:
            data = m.body_as_bytes()
        except TypeError:
            data = repr(m.body).encode()
        p, h = m.properties, m.header
        props: dict[str, Any] = {}
        if p:
            for k in ("message_id", "correlation_id", "reply_to", "subject", "to", "content_type"):
                v = getattr(p, k, None)
                if v is not None:
                    props[k] = v if isinstance(v, (str, int, float)) else repr(v)
        return {
            **render_body(data, body_limit),
            "content_type": props.get("content_type"),
            "headers": clean_headers(
                m.application_properties.value if m.application_properties else {}
            ),
            "properties": props,
            "delivery": {
                "delivery_count": getattr(h, "delivery_count", None) if h else None,
                "first_acquirer": getattr(h, "first_acquirer", None) if h else None,
                "durable": getattr(h, "durable", None) if h else None,
            },
        }
