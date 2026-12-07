"""RabbitMQ Stream Protocol adapter on ``rstream`` (asyncio-native, no worker thread needed).

Native semantics kept: offsets (not acks), replayable bounded reads, publisher confirms by
publishing id, super-stream partitions and routing. Reads are NON-destructive: no consumer offset is
stored unless the caller asks for it.
"""

from __future__ import annotations

import asyncio
import logging
import ssl
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, Literal

from rstream import (
    AMQPMessage,
    Consumer,
    ConsumerOffsetSpecification,
    OffsetNotFound,
    OffsetType,
    Producer,
    Properties,
    RouteType,
    StreamDoesNotExist,
    SuperStreamProducer,
    amqp_decoder,
)
from rstream.exceptions import ServerError

from rabbitmq_mcp.config import StreamConfig
from rabbitmq_mcp.core.messaging.models import (
    MessagingError,
    OutMessage,
    clean_headers,
    render_body,
)

log = logging.getLogger("rabbitmq_mcp.stream")

OffsetSpec = Literal["first", "last", "next"] | int


@dataclass
class _Read:
    offset: int
    timestamp_ms: int
    message: Any


def _decoder(data: bytes) -> Any:
    """AMQP 1.0 decode; fall back to raw bytes for foreign encodings."""
    try:
        return amqp_decoder(data)
    except Exception:
        return bytes(data)


class StreamProtocolAdapter:
    protocol = "stream"

    def __init__(self, cfg: StreamConfig, metrics: Any = None) -> None:
        self._cfg = cfg
        self._metrics = metrics
        self._producer: Producer | None = None
        self._lock = asyncio.Lock()

    # ---- connection helpers -------------------------------------------------
    def _kw(self) -> dict[str, Any]:
        c = self._cfg
        ctx: ssl.SSLContext | None = None
        if c.tls:
            ctx = ssl.create_default_context(cafile=c.ca_file)
            if not c.verify_tls:
                ctx.check_hostname = False
                ctx.verify_mode = ssl.CERT_NONE
        return {
            "host": c.host,
            "port": c.port,
            "vhost": c.virtual_host,
            "username": c.username,
            "password": c.password.get_secret_value(),
            "ssl_context": ctx,
            "max_retries": 1,
        }

    def _count(self, name: str) -> None:
        if self._metrics:
            self._metrics.inc(f"stream_{name}_total")

    def _wrap(self, e: Exception, what: str) -> MessagingError:
        self._count("failures")
        if isinstance(e, StreamDoesNotExist):
            return MessagingError(f"{what}: stream does not exist")
        if isinstance(e, ServerError):
            return MessagingError(f"{what}: broker error {type(e).__name__}")
        if isinstance(e, (ConnectionError, OSError, asyncio.TimeoutError)):
            return MessagingError(f"{what}: connection failed ({type(e).__name__})")
        return MessagingError(f"{what}: {type(e).__name__}")

    async def _get_producer(self) -> Producer:
        async with self._lock:
            if self._producer is None:
                p = Producer(**self._kw())
                try:
                    await asyncio.wait_for(p.start(), 15)
                except Exception as e:
                    raise self._wrap(e, "stream connect") from e
                self._producer = p
            return self._producer

    async def _client(self) -> Any:
        return await (await self._get_producer()).default_client

    async def health(self) -> dict[str, Any]:
        try:
            await self._get_producer()
            return {"connected": True}
        except MessagingError as e:
            return {"connected": False, "error": str(e)}

    async def close(self) -> None:
        if self._producer is not None:
            try:
                await self._producer.close()
            except Exception:
                log.debug("producer close failed", exc_info=True)
            self._producer = None

    # ---- publish ---------------------------------------------------------------
    @staticmethod
    def _to_message(m: OutMessage) -> AMQPMessage:
        props = Properties(
            message_id=m.message_id,
            correlation_id=m.correlation_id,
            reply_to=m.reply_to,
            content_type=m.content_type,
        )
        return AMQPMessage(
            body=m.body, properties=props, application_properties=dict(m.headers) or None
        )

    async def publish(self, stream: str, messages: list[OutMessage]) -> list[dict[str, Any]]:
        """Publish and wait for each broker confirm. Result carries the *publishing id* assigned by
        the client - NOT the stream offset (offsets are only known when reading)."""
        prod = await self._get_producer()
        out: list[dict[str, Any]] = []
        try:
            for m in messages:
                pid = await prod.send_wait(stream, self._to_message(m), timeout=10)
                out.append({"confirmed": True, "publishing_id": pid})
        except Exception as e:
            self._count("publish_failures")
            raise self._wrap(e, "stream publish") from e
        return out

    async def publish_super(
        self,
        super_stream: str,
        messages: list[OutMessage],
        routing_keys: list[str],
        routing: Literal["hash", "key"] = "hash",
    ) -> list[dict[str, Any]]:
        """Publish to a super stream. ``hash`` spreads by murmur hash of each routing key (rstream's
        SuperStreamProducer); ``key`` routes via the super stream's binding keys.

        KNOWN rstream 1.1.1 BUG: ``SuperStreamProducer`` with ``RouteType.Key`` caches the first
        route and reuses it for every later key (DefaultSuperstreamMetadata.routes). We therefore
        resolve key routes ourselves with ``client.route`` and publish to the partition stream."""
        if len(routing_keys) != len(messages):
            raise MessagingError("routing_keys must have one entry per message")
        if routing == "key":
            return await self._publish_by_key(super_stream, messages, routing_keys)
        keys: dict[int, str] = {}

        async def extractor(msg: Any) -> str:
            return keys[id(msg)]

        sp = SuperStreamProducer(
            super_stream=super_stream,
            routing_extractor=extractor,
            routing=RouteType.Hash,
            **self._kw(),
        )
        statuses: list[Any] = []
        done = asyncio.Event()
        n = len(messages)

        async def on_confirm(st: Any) -> None:
            statuses.append(st)
            if len(statuses) >= n:
                done.set()

        try:
            await asyncio.wait_for(sp.start(), 15)
            out: list[dict[str, Any]] = []
            for m, k in zip(messages, routing_keys, strict=True):
                am = self._to_message(m)
                keys[id(am)] = k
                await sp.send(am, on_publish_confirm=on_confirm)
                out.append(
                    {
                        "routing_key": k,
                        "partition": None,
                        "note": "partition chosen by hash routing; read partitions to locate",
                    }
                )
            await asyncio.wait_for(done.wait(), 10)
        except Exception as e:
            self._count("publish_failures")
            raise self._wrap(e, "super stream publish") from e
        finally:
            try:
                await sp.close()
            except Exception:
                log.debug("super producer close failed", exc_info=True)
        for item, st in zip(out, statuses, strict=False):
            item["confirmed"] = bool(st.is_confirmed)
        return out

    async def _publish_by_key(
        self, super_stream: str, messages: list[OutMessage], routing_keys: list[str]
    ) -> list[dict[str, Any]]:
        client = await self._client()
        prod = await self._get_producer()
        out: list[dict[str, Any]] = []
        try:
            for m, k in zip(messages, routing_keys, strict=True):
                parts = await client.route(k, super_stream)
                if not parts:
                    out.append(
                        {
                            "routing_key": k,
                            "partition": None,
                            "confirmed": False,
                            "note": "no binding key matches; message not published",
                        }
                    )
                    continue
                for part in parts:
                    await prod.send_wait(part, self._to_message(m), timeout=10)
                out.append(
                    {
                        "routing_key": k,
                        "partition": parts[0] if len(parts) == 1 else parts,
                        "confirmed": True,
                    }
                )
        except Exception as e:
            self._count("publish_failures")
            raise self._wrap(e, "super stream publish") from e
        return out

    # ---- read ----------------------------------------------------------------------
    async def _read(
        self, stream: str, spec: OffsetSpec | datetime, count: int, wait_seconds: float
    ) -> list[_Read]:
        if isinstance(spec, datetime):
            cos = ConsumerOffsetSpecification(OffsetType.TIMESTAMP, int(spec.timestamp() * 1000))
            min_offset = None
        elif isinstance(spec, int):
            cos, min_offset = ConsumerOffsetSpecification(OffsetType.OFFSET, spec), spec
        else:
            cos = ConsumerOffsetSpecification(
                {"first": OffsetType.FIRST, "last": OffsetType.LAST, "next": OffsetType.NEXT}[spec]
            )
            min_offset = None
        got: list[_Read] = []
        full = asyncio.Event()

        async def cb(msg: Any, ctx: Any) -> None:
            if min_offset is not None and ctx.offset < min_offset:
                return  # chunk may start before the requested offset
            if len(got) < count:
                got.append(_Read(ctx.offset, ctx.timestamp, msg))
            if len(got) >= count:
                full.set()

        c = Consumer(**self._kw())
        try:
            await asyncio.wait_for(c.start(), 15)
            if not await c.stream_exists(stream):
                raise MessagingError("stream does not exist")
            await c.subscribe(
                stream,
                cb,
                decoder=_decoder,
                offset_specification=cos,
                initial_credit=max(1, min(count, 100)),
            )
            loop = asyncio.get_running_loop()
            start = last = loop.time()
            seen = 0
            while not full.is_set() and loop.time() - start < wait_seconds:
                await asyncio.sleep(0.1)
                if len(got) != seen:
                    seen, last = len(got), loop.time()
                elif loop.time() - last >= 1.0:
                    break  # idle: nothing more arriving, return what we have
        except MessagingError:
            raise
        except Exception as e:
            raise self._wrap(e, "stream read") from e
        finally:
            try:
                await c.close()
            except Exception:
                log.debug("consumer close failed", exc_info=True)
        return got

    async def fetch(
        self,
        stream: str,
        spec: OffsetSpec | datetime,
        count: int,
        wait_seconds: float,
        body_limit: int = 1_048_576,
    ) -> dict[str, Any]:
        reads = await self._read(stream, spec, count, wait_seconds)
        msgs = [self._render(r, body_limit) for r in reads]
        return {
            "messages": msgs,
            "count": len(msgs),
            "next_offset": (reads[-1].offset + 1) if reads else None,
            "action": "read only; no offset stored, stream unchanged",
        }

    @staticmethod
    def _render(r: _Read, body_limit: int) -> dict[str, Any]:
        m = r.message
        if isinstance(m, (bytes, bytearray)):
            data, props = bytes(m), None
            hdrs: Any = {}
        else:
            body = getattr(m, "body", None)
            data = (
                bytes(body)
                if isinstance(body, (bytes, bytearray))
                else str(body).encode()
                if body is not None
                else b""
            )
            props = getattr(m, "properties", None)
            hdrs = getattr(m, "application_properties", None)
        p: dict[str, Any] = {}
        if props is not None:
            for k in ("message_id", "correlation_id", "reply_to", "subject", "content_type"):
                v = getattr(props, k, None)
                if v is not None:
                    p[k] = v.decode() if isinstance(v, bytes) else v
        return {
            "offset": r.offset,
            "timestamp": datetime.fromtimestamp(r.timestamp_ms / 1000, UTC).isoformat(),
            **render_body(data, body_limit),
            "content_type": p.get("content_type"),
            "headers": clean_headers(hdrs or {}),
            "properties": p,
        }

    # ---- metadata / offsets -----------------------------------------------------------
    async def metadata(self, stream: str) -> dict[str, Any]:
        try:
            client = await self._client()
            if not await client.stream_exists(stream):
                raise MessagingError("stream does not exist")
            leader, replicas = await client.query_leader_and_replicas(stream)
        except MessagingError:
            raise
        except Exception as e:
            raise self._wrap(e, "stream metadata") from e

        def b(x: Any) -> dict[str, Any]:
            return {"host": x.host, "port": x.port}

        return {
            "stream": stream,
            "exists": True,
            "leader": b(leader),
            "replicas": [b(x) for x in replicas],
            "note": "Hosts are as advertised by the broker to stream clients.",
        }

    async def offsets(self, stream: str, subscriber_name: str | None = None) -> dict[str, Any]:
        """First/last readable offsets, observed by short non-destructive reads (the client library
        has no stats call); stored offset for a named consumer if requested."""
        first = await self._read(stream, "first", 1, 5)
        last = await self._read(stream, "last", 10_000, 3)
        out: dict[str, Any] = {
            "stream": stream,
            "first_offset": first[0].offset if first else None,
            "last_offset": max((r.offset for r in last), default=None),
            "empty": not first,
            "method": "observed by subscribing at FIRST and LAST; last_offset is the highest offset in "
            "the most recent chunk",
        }
        if subscriber_name:
            c = Consumer(**self._kw())
            try:
                await c.start()
                try:
                    out["stored_offset"] = await c.query_offset(stream, subscriber_name)
                except OffsetNotFound:
                    out["stored_offset"] = None
            except Exception as e:
                raise self._wrap(e, "query offset") from e
            finally:
                await c.close()
        return out

    async def partitions(self, super_stream: str) -> list[str]:
        try:
            return list(await (await self._client()).partitions(super_stream))
        except Exception as e:
            raise self._wrap(e, "list partitions") from e

    # ---- admin (used by admin tools) ---------------------------------------------------
    async def create_super_stream(
        self, name: str, partitions: int, arguments: dict[str, Any] | None = None
    ) -> dict[str, Any]:
        parts = [f"{name}-{i}" for i in range(partitions)]
        try:
            await (await self._client()).create_super_stream(
                name, parts, [str(i) for i in range(partitions)], arguments
            )
        except Exception as e:
            raise self._wrap(e, "create super stream") from e
        return {"super_stream": name, "partitions": parts}

    async def delete_super_stream(self, name: str) -> None:
        try:
            await (await self._client()).delete_super_stream(name)
        except Exception as e:
            raise self._wrap(e, "delete super stream") from e
