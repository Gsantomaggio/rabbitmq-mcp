import uuid

import pytest
from pydantic import SecretStr

from rabbitmq_mcp.adapters.amqp10.adapter import AMQP10Adapter
from rabbitmq_mcp.config import AMQP10Config
from rabbitmq_mcp.core.messaging.models import MessagingError, OutMessage
from tests.conftest import assert_depth

pytestmark = pytest.mark.integration


@pytest.fixture
async def adapter():
    a = AMQP10Adapter(AMQP10Config(enabled=True))
    yield a
    await a.close()


def uq() -> str:
    return f"mcpt.{uuid.uuid4().hex[:8]}"


async def test_publish_to_queue_accepted_and_fetch_roundtrip(adapter, make_queue):
    q = make_queue(uq(), "quorum")
    res = await adapter.publish(
        [OutMessage(b"hello", "text/plain", {"k": "v"}, message_id="m1")], queue=q
    )
    assert res == [{"outcome": "accepted", "routed": True}]
    got = await adapter.fetch(q, 5, "consume", wait_seconds=5)
    assert got["count"] == 1
    m = got["messages"][0]
    assert m["body"] == "hello" and m["headers"] == {"k": "v"}
    assert m["properties"]["message_id"] == "m1" and m["content_type"] == "text/plain"
    assert_depth(q, 0)


async def test_inspect_requeues_and_is_visible_as_not_first_acquirer(adapter, make_queue):
    q = make_queue(uq(), "quorum")
    await adapter.publish([OutMessage(b"a")], queue=q)
    first = await adapter.fetch(q, 5, "inspect", wait_seconds=5)
    assert first["count"] == 1 and first["messages"][0]["delivery"]["first_acquirer"] is True
    assert_depth(q, 1)
    second = await adapter.fetch(q, 5, "inspect", wait_seconds=5)
    # Observed on RabbitMQ 4.4.1: requeue does NOT bump delivery_count (it is a release, not a failure)
    # but the message is no longer marked first_acquirer -> inspection DID change delivery state.
    assert second["count"] == 1 and second["messages"][0]["delivery"]["first_acquirer"] is False
    assert second["messages"][0]["delivery"]["delivery_count"] == 0


async def test_empty_queue_returns_promptly(adapter, make_queue):
    q = make_queue(uq())
    got = await adapter.fetch(q, 5, "inspect", wait_seconds=10)
    assert got["count"] == 0


async def test_respects_count_bound(adapter, make_queue):
    q = make_queue(uq(), "quorum")
    await adapter.publish([OutMessage(str(i).encode()) for i in range(5)], queue=q)
    got = await adapter.fetch(q, 2, "consume", wait_seconds=5)
    assert got["count"] == 2  # bound enforced by us even if the broker over-delivers (4.1.8 does)
    assert_depth(q, 3)  # the 3 not returned to the caller must still be on the queue


async def test_exchange_unroutable_is_released(adapter):
    res = await adapter.publish(
        [OutMessage(b"x")], exchange="amq.direct", routing_key=f"nobody-{uuid.uuid4().hex}"
    )
    assert res[0]["outcome"] == "released" and res[0]["routed"] is False


async def test_publish_to_missing_queue_is_clean_error(adapter):
    with pytest.raises(MessagingError):
        await adapter.publish([OutMessage(b"x")], queue=f"missing-{uuid.uuid4().hex}")


async def test_requires_exactly_one_target(adapter):
    with pytest.raises(MessagingError):
        await adapter.publish([OutMessage(b"x")])


async def test_bad_credentials_and_unreachable():
    bad = AMQP10Adapter(AMQP10Config(enabled=True, password=SecretStr("wrong")))
    h = await bad.health()
    assert h["connected"] is False and "authentication" in h["error"]
    await bad.close()
    down = AMQP10Adapter(AMQP10Config(enabled=True, port=1))
    assert (await down.health())["connected"] is False
    await down.close()
