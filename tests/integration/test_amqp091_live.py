import uuid

import pytest
from pydantic import SecretStr

from rabbitmq_mcp.adapters.amqp091.adapter import AMQP091Adapter
from rabbitmq_mcp.config import AMQP091Config
from rabbitmq_mcp.core.messaging.models import MessagingError, OutMessage
from tests.conftest import queue_depth

pytestmark = pytest.mark.integration


@pytest.fixture
async def adapter():
    a = AMQP091Adapter(AMQP091Config(enabled=True))
    yield a
    await a.close()


def uq() -> str:
    return f"mcpt.{uuid.uuid4().hex[:8]}"


async def test_publish_confirm_and_inspect_requeues(adapter, make_queue):
    q = make_queue(uq())
    res = await adapter.publish(
        "", q, [OutMessage(b"hello", "text/plain", {"k": "v"}, message_id="m1")]
    )
    assert res == [{"confirmed": True, "routed": True}]
    got = await adapter.fetch(q, 5, "inspect")
    assert got["count"] == 1 and got["messages"][0]["body"] == "hello"
    assert got["messages"][0]["headers"] == {"k": "v"}
    assert got["messages"][0]["properties"]["message_id"] == "m1"
    assert got["messages"][0]["delivery"]["redelivered"] is False
    assert queue_depth(q) == 1  # still there...
    again = await adapter.fetch(q, 5, "inspect")
    # ...but the inspection changed state: the second look sees it flagged as redelivered
    assert again["messages"][0]["delivery"]["redelivered"] is True


async def test_consume_removes_messages(adapter, make_queue):
    q = make_queue(uq())
    await adapter.publish("", q, [OutMessage(str(i).encode()) for i in range(3)])
    got = await adapter.fetch(q, 2, "consume")
    assert [m["body"] for m in got["messages"]] == ["0", "1"]
    assert queue_depth(q) == 1


async def test_inspect_preserves_order_on_classic_queue(adapter, make_queue):
    q = make_queue(uq())
    await adapter.publish("", q, [OutMessage(str(i).encode()) for i in range(3)])
    await adapter.fetch(q, 3, "inspect")
    got = await adapter.fetch(q, 3, "consume")
    assert [m["body"] for m in got["messages"]] == ["0", "1", "2"]  # observed on 4.4.1 classic


async def test_unroutable_is_reported_not_raised(adapter):
    res = await adapter.publish("", f"no-such-queue-{uuid.uuid4().hex}", [OutMessage(b"x")])
    assert res[0]["routed"] is False and res[0]["confirmed"] is True


async def test_binary_payload_returned_as_base64(adapter, make_queue):
    q = make_queue(uq())
    await adapter.publish("", q, [OutMessage(b"\xff\xfe\x00")])
    m = (await adapter.fetch(q, 1, "consume"))["messages"][0]
    assert m["body_encoding"] == "base64" and m["body"] == "//4A"


async def test_quorum_queue_roundtrip(adapter, make_queue):
    q = make_queue(uq(), "quorum")
    await adapter.publish("", q, [OutMessage(b"qq")])
    assert (await adapter.fetch(q, 1, "consume"))["messages"][0]["body"] == "qq"


async def test_fetch_missing_queue_is_clean_error(adapter):
    with pytest.raises(MessagingError, match="refused"):
        await adapter.fetch(f"missing-{uuid.uuid4().hex}", 1, "inspect")


async def test_adapter_recovers_after_error_channel_closed(adapter, make_queue):
    with pytest.raises(MessagingError):
        await adapter.fetch(f"missing-{uuid.uuid4().hex}", 1, "inspect")
    q = make_queue(uq())
    assert (await adapter.publish("", q, [OutMessage(b"x")]))[0]["routed"]


async def test_bad_credentials_and_unreachable():
    bad = AMQP091Adapter(
        AMQP091Config(enabled=True, url=SecretStr("amqp://guest:wrong@localhost:5672/%2F"))
    )
    with pytest.raises(MessagingError, match="authentication"):
        await bad.publish("", "q", [OutMessage(b"x")])
    await bad.close()
    down = AMQP091Adapter(
        AMQP091Config(enabled=True, url=SecretStr("amqp://guest:guest@127.0.0.1:1/%2F"))
    )
    h = await down.health()
    assert h["connected"] is False and "failed" in h["error"]
    await down.close()
