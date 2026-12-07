import uuid
from datetime import UTC, datetime, timedelta

import pytest
from pydantic import SecretStr

from rabbitmq_mcp.adapters.stream.adapter import StreamProtocolAdapter
from rabbitmq_mcp.config import StreamConfig
from rabbitmq_mcp.core.messaging.models import MessagingError, OutMessage

pytestmark = pytest.mark.integration


@pytest.fixture
async def adapter():
    a = StreamProtocolAdapter(StreamConfig(enabled=True))
    yield a
    await a.close()


@pytest.fixture
def stream(make_queue):
    return make_queue(f"mcpt.s.{uuid.uuid4().hex[:8]}", "stream")


async def test_publish_confirm_and_read_from_first_with_properties(stream, adapter):
    r = await adapter.publish(
        stream, [OutMessage(b"hello", "text/plain", {"k": "v"}, message_id="id1")]
    )
    assert r[0]["confirmed"] is True
    got = await adapter.fetch(stream, "first", 10, 3)
    m = got["messages"][0]
    assert got["count"] == 1 and m["offset"] == 0 and m["body"] == "hello"
    assert m["headers"] == {"k": "v"} and m["properties"]["message_id"] == "id1"
    assert m["content_type"] == "text/plain"


async def test_reads_are_replayable_and_non_destructive(stream, adapter):
    await adapter.publish(stream, [OutMessage(str(i).encode()) for i in range(5)])
    a = await adapter.fetch(stream, "first", 10, 3)
    b = await adapter.fetch(stream, "first", 10, 3)
    assert [m["body"] for m in a["messages"]] == [m["body"] for m in b["messages"]] == list("01234")


async def test_offset_based_read_and_next_offset(stream, adapter):
    await adapter.publish(stream, [OutMessage(str(i).encode()) for i in range(6)])
    got = await adapter.fetch(stream, 3, 2, 3)
    assert [m["offset"] for m in got["messages"]] == [3, 4] and got["next_offset"] == 5
    rest = await adapter.fetch(stream, got["next_offset"], 10, 3)
    assert [m["offset"] for m in rest["messages"]] == [5]


async def test_count_bound_respected(stream, adapter):
    await adapter.publish(stream, [OutMessage(b"x") for _ in range(20)])
    assert (await adapter.fetch(stream, "first", 7, 3))["count"] == 7


async def test_timestamp_offset(stream, adapter):
    await adapter.publish(stream, [OutMessage(b"t")])
    got = await adapter.fetch(stream, datetime.now(UTC) - timedelta(minutes=5), 5, 3)
    assert got["count"] == 1


async def test_empty_stream_and_next_returns_nothing(stream, adapter):
    assert (await adapter.fetch(stream, "first", 5, 1))["count"] == 0
    await adapter.publish(stream, [OutMessage(b"x")])
    assert (await adapter.fetch(stream, "next", 5, 1))["count"] == 0


async def test_offsets_and_metadata(stream, adapter):
    empty = await adapter.offsets(stream)
    assert empty["empty"] is True and empty["first_offset"] is None
    await adapter.publish(stream, [OutMessage(b"x") for _ in range(4)])
    o = await adapter.offsets(stream, subscriber_name="nobody")
    assert (o["first_offset"], o["last_offset"], o["stored_offset"]) == (0, 3, None)
    md = await adapter.metadata(stream)
    assert md["exists"] and md["leader"]["port"]


async def test_missing_stream_is_clean_error(adapter):
    for call in (
        adapter.fetch(f"nope-{uuid.uuid4().hex}", "first", 1, 1),
        adapter.metadata(f"nope-{uuid.uuid4().hex}"),
    ):
        with pytest.raises(MessagingError, match="does not exist"):
            await call


async def test_super_stream_lifecycle_and_key_routing(adapter):
    name = f"mcpt.super.{uuid.uuid4().hex[:6]}"
    created = await adapter.create_super_stream(name, 3)
    try:
        assert await adapter.partitions(name) == created["partitions"]
        res = await adapter.publish_super(
            name, [OutMessage(b"a"), OutMessage(b"b")], ["1", "2"], "key"
        )
        assert [r["partition"] for r in res] == [f"{name}-1", f"{name}-2"]
        assert all(r["confirmed"] for r in res)
        got = await adapter.fetch(f"{name}-1", "first", 5, 3)
        assert [m["body"] for m in got["messages"]] == ["a"]  # key "2"'s message is NOT here
        # regression for rstream 1.1.1 key-route caching: many keys must reach their own partitions
        keys = ["0", "1", "2", "2", "1", "0"]
        res = await adapter.publish_super(name, [OutMessage(k.encode()) for k in keys], keys, "key")
        assert [r["partition"] for r in res] == [f"{name}-{k}" for k in keys]
        unmatched = await adapter.publish_super(name, [OutMessage(b"z")], ["nope"], "key")
        assert unmatched[0]["confirmed"] is False and unmatched[0]["partition"] is None
        # hash routing: same key -> same partition; distinct keys spread over > 1 partition
        hkeys = [f"order-{i}" for i in range(12)] * 2
        hashed = await adapter.publish_super(
            name, [OutMessage(k.encode()) for k in hkeys], hkeys, "hash"
        )
        assert all(r["confirmed"] for r in hashed)
        placed: dict[str, set[str]] = {}
        for part in created["partitions"]:
            for m in (await adapter.fetch(part, "first", 100, 3))["messages"]:
                if m["body"].startswith("order-"):
                    placed.setdefault(m["body"], set()).add(part)
        assert len(placed) == 12 and all(len(v) == 1 for v in placed.values())
        assert len({next(iter(v)) for v in placed.values()}) > 1
    finally:
        await adapter.delete_super_stream(name)


async def test_bad_credentials_and_unreachable():
    bad = StreamProtocolAdapter(StreamConfig(enabled=True, password=SecretStr("wrong")))
    assert (await bad.health())["connected"] is False
    down = StreamProtocolAdapter(StreamConfig(enabled=True, port=1))
    assert (await down.health())["connected"] is False
