import base64
from datetime import UTC, datetime

import pytest

from rabbitmq_mcp.config import AppConfig
from rabbitmq_mcp.core.management.admin import AdminError, validate_queue_args
from rabbitmq_mcp.core.messaging.models import (
    MessagingError,
    build_body,
    clean_headers,
    render_body,
)
from rabbitmq_mcp.core.messaging.service import MessageInput, MessagingService, parse_offset
from rabbitmq_mcp.security import PolicyDenied, SecurityPolicy


class FakeAdapter:
    def __init__(self):
        self.calls = []

    async def publish(self, *a, **kw):
        self.calls.append(("publish", a, kw))
        return [{"confirmed": True, "routed": True, "outcome": "accepted"}] * len(
            a[2] if len(a) > 2 else a[0]
        )

    async def fetch(self, *a):
        self.calls.append(("fetch", a))
        return {"messages": [], "count": 0}


def svc(adapters=None, **sec):
    cfg = AppConfig()
    for k, v in sec.items():
        setattr(cfg.security, k, v)
    return MessagingService(cfg, SecurityPolicy(cfg.security), adapters or {})


def test_build_body_variants():
    assert build_body("hi", "text") == (b"hi", "text/plain")
    assert build_body('{"a":1}', "json") == (b'{"a":1}', "application/json")
    assert build_body(base64.b64encode(b"\x00\xff").decode(), "base64")[0] == b"\x00\xff"
    with pytest.raises(MessagingError, match="JSON"):
        build_body("{nope", "json")
    with pytest.raises(MessagingError, match="base64"):
        build_body("***", "base64")


def test_render_body_utf8_base64_and_truncation():
    assert render_body(b"abc", 10) == {
        "size": 3,
        "truncated": False,
        "body": "abc",
        "body_encoding": "utf-8",
    }
    r = render_body(b"\xff\xfe", 10)
    assert r["body_encoding"] == "base64" and base64.b64decode(r["body"]) == b"\xff\xfe"
    t = render_body(b"abcdef", 3)
    assert t["body"] == "abc" and t["truncated"] is True and t["size"] == 6


def test_clean_headers_handles_bytes_keys_and_values():
    assert clean_headers({b"k": b"v", "n": 1, "x": object().__class__})["k"] == "v"
    assert clean_headers(None) == {}


@pytest.mark.parametrize(("raw", "want"), [("first", "first"), ("LAST", "last"), ("7", 7), (3, 3)])
def test_parse_offset_simple(raw, want):
    assert parse_offset(raw) == want


def test_parse_offset_timestamp_and_errors():
    assert parse_offset("2026-01-01T00:00:00Z") == datetime(2026, 1, 1, tzinfo=UTC)
    assert parse_offset("2026-01-01T00:00:00").tzinfo is UTC
    for bad in ("tomorrow", -1):
        with pytest.raises(MessagingError):
            parse_offset(bad)


async def test_disabled_protocol_gives_actionable_error():
    with pytest.raises(MessagingError, match=r"rabbitmq\.protocols\.amqp10\.enabled"):
        await svc().publish("amqp10", [MessageInput(payload="x")], "q", None, None)


async def test_target_validation():
    s = svc({"amqp091": FakeAdapter()})
    m = [MessageInput(payload="x")]
    with pytest.raises(MessagingError, match="either"):
        await s.publish("amqp091", m, "q", "ex", "rk")
    with pytest.raises(MessagingError, match="specify"):
        await s.publish("amqp091", m, None, None, None)


async def test_batch_and_payload_limits_enforced_before_any_io():
    a = FakeAdapter()
    s = svc({"amqp091": a}, max_batch_size=2, max_payload_bytes=5)
    with pytest.raises(PolicyDenied, match="batch"):
        await s.publish("amqp091", [MessageInput(payload="x")] * 3, "q", None, None)
    with pytest.raises(PolicyDenied, match="payload"):
        await s.publish("amqp091", [MessageInput(payload="123456")], "q", None, None)
    assert a.calls == []


async def test_queue_publish_maps_to_default_exchange_for_amqp091():
    a = FakeAdapter()
    await svc({"amqp091": a}).publish("amqp091", [MessageInput(payload="x")], "orders", None, None)
    _, args, _ = a.calls[0]
    assert args[0] == "" and args[1] == "orders"


async def test_inspect_bound_applied_and_warning_present():
    a = FakeAdapter()
    s = svc({"amqp091": a}, max_inspect_messages=3)
    res = await s.fetch_queue("amqp091", "q", 500, "inspect", 5)
    assert a.calls[0][1][1] == 3 and res["bound_applied"] == 3
    assert (
        "NOT guaranteed non-destructive" in res["warning"]
        and "UNTRUSTED" in res["untrusted_content_notice"]
    )
    consumed = await s.fetch_queue("amqp091", "q", 1, "consume", 5)
    assert "warning" not in consumed


async def test_vhost_allowlist_applies_to_protocol_vhost():
    s = svc({"amqp091": FakeAdapter()}, allowed_vhosts=["other"])
    with pytest.raises(PolicyDenied, match="vhost"):
        await s.fetch_queue("amqp091", "q", 1, "inspect", 1)


def test_amqp091_vhost_parsed_from_url():
    from pydantic import SecretStr

    s = svc()
    s.cfg.rabbitmq.protocols.amqp091.url = SecretStr("amqp://u:p@h:5672/%2Fprod")
    assert s.vhost_of("amqp091") == "/prod"
    s.cfg.rabbitmq.protocols.amqp091.url = SecretStr("amqp://u:p@h:5672/")
    assert s.vhost_of("amqp091") == "/"


async def test_stream_publish_validation():
    s = svc({"stream": FakeAdapter()})
    m = [MessageInput(payload="x")]
    with pytest.raises(MessagingError, match="exactly one"):
        await s.stream_publish(m, "a", "b", None, "hash")
    with pytest.raises(MessagingError, match="routing_key"):
        await s.stream_publish(m, None, "sup", None, "hash")


# ---- admin validation ---------------------------------------------------------------------
def test_queue_args_validation():
    assert validate_queue_args("quorum", {"x-delivery-limit": 5}) == {"x-delivery-limit": 5}
    for qtype, bad in [
        ("classic", {"x-delivery-limit": 5}),
        ("quorum", {"x-max-priority": 3}),
        ("stream", {"x-max-length": 5}),
        ("classic", {"x-unknown": 1}),
        ("classic", {"x-max-length": "ten"}),
        ("classic", {"x-max-length": True}),
        ("classic", {"x-max-length": -1}),
        ("classic", {"x-overflow": "weird"}),
        ("classic", {"x-single-active-consumer": 1}),
    ]:
        with pytest.raises(AdminError):
            validate_queue_args(qtype, bad)
    assert validate_queue_args("stream", {"x-max-age": "7D"}) == {"x-max-age": "7D"}


# ---- AMQP 1.0 over-delivery safety (regression: RabbitMQ 4.1.8 delivers more than the credit) ------
class _Ctx:
    def __init__(self):
        self.log = []

    def accept(self):
        self.log.append("accept")

    def requeue(self):
        self.log.append("requeue")


def test_settle_split_consume_accepts_only_requested_and_releases_surplus():
    from rabbitmq_mcp.adapters.amqp10.adapter import settle_split

    recv = [(_Ctx(), f"m{i}") for i in range(5)]
    items, surplus = settle_split(recv, 2, "consume")
    assert [m for _, m in items] == ["m0", "m1"] and len(surplus) == 3
    assert [c.log for c, _ in recv] == [
        ["accept"],
        ["accept"],
        ["requeue"],
        ["requeue"],
        ["requeue"],
    ]


def test_settle_split_inspect_requeues_everything_and_fewer_than_count_is_fine():
    from rabbitmq_mcp.adapters.amqp10.adapter import settle_split

    recv = [(_Ctx(), "a"), (_Ctx(), "b")]
    items, surplus = settle_split(recv, 5, "inspect")
    assert len(items) == 2 and surplus == [] and all(c.log == ["requeue"] for c, _ in recv)
