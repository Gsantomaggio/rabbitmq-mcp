import os

import httpx
import pytest
from pydantic import SecretStr

from rabbitmq_mcp.config import AppConfig

MGMT = os.environ.get("RABBITMQ_MGMT_URL", "http://localhost:15672")
AUTH = (os.environ.get("RABBITMQ_USERNAME", "guest"), os.environ.get("RABBITMQ_PASSWORD", "guest"))


def broker_up() -> bool:
    try:
        return httpx.get(f"{MGMT}/api/overview", auth=AUTH, timeout=3).status_code == 200
    except httpx.HTTPError:
        return False


def pytest_collection_modifyitems(config, items):
    if not broker_up():
        skip = pytest.mark.skip(reason=f"no RabbitMQ management API at {MGMT}")
        for it in items:
            if "integration" in it.keywords:
                it.add_marker(skip)


@pytest.fixture
def app_config() -> AppConfig:
    c = AppConfig()
    c.rabbitmq.management.url = MGMT
    c.rabbitmq.management.username, pw = AUTH
    c.rabbitmq.management.password = SecretStr(pw)
    c.rabbitmq.management.timeout = 5
    return c


@pytest.fixture
def topology():
    """Seed queues/exchange through the raw HTTP API; clean up afterwards."""
    h = httpx.Client(base_url=f"{MGMT}/api", auth=AUTH, timeout=10)
    qs = {
        "mcpt.classic": {"durable": True, "arguments": {}},
        "mcpt.quorum": {"durable": True, "arguments": {"x-queue-type": "quorum"}},
        "mcpt.stream": {"durable": True, "arguments": {"x-queue-type": "stream"}},
    }
    for n, body in qs.items():
        assert h.put(f"/queues/%2F/{n}", json=body).status_code in (201, 204)
    assert h.put(
        "/exchanges/%2F/mcpt.orphan", json={"type": "direct", "durable": True}
    ).status_code in (201, 204)
    yield qs
    for n in qs:
        h.delete(f"/queues/%2F/{n}")
    h.delete("/exchanges/%2F/mcpt.orphan")
    h.close()


@pytest.fixture
def make_queue():
    """Create queues via the raw HTTP API; deleted at teardown."""
    h = httpx.Client(base_url=f"{MGMT}/api", auth=AUTH, timeout=10)
    made: list[tuple[str, str]] = []

    def _make(name: str, qtype: str = "classic", vhost: str = "%2F") -> str:
        args = {} if qtype == "classic" else {"x-queue-type": qtype}
        r = h.put(f"/queues/{vhost}/{name}", json={"durable": True, "arguments": args})
        assert r.status_code in (201, 204), r.text
        made.append((vhost, name))
        return name

    yield _make
    for v, n in made:
        h.delete(f"/queues/{v}/{n}")
    h.close()


def queue_depth(name: str, vhost: str = "/") -> int:
    """Authoritative *ready* message count via AMQP passive declare (management stats are sampled)."""
    import pika

    conn = pika.BlockingConnection(pika.URLParameters("amqp://guest:guest@localhost:5672/%2F"))
    try:
        return conn.channel().queue_declare(name, passive=True).method.message_count
    finally:
        conn.close()


@pytest.fixture(autouse=True)
def _cleanup_test_objects():
    """Delete any mcpt.* queues/exchanges/vhosts/policies left behind, before and after the session."""

    def sweep() -> None:
        if not broker_up():
            return
        h = httpx.Client(base_url=f"{MGMT}/api", auth=AUTH, timeout=10)
        for v in h.get("/vhosts").json():
            if v["name"].startswith("mcpt."):
                h.delete(f"/vhosts/{v['name'].replace('/', '%2F')}")
        for q in h.get("/queues").json():
            if q["name"].startswith(("mcpt.", "probe")) and q["vhost"] == "/":
                h.delete(f"/queues/%2F/{q['name']}")
        for e in h.get("/exchanges/%2F").json():
            if e["name"].startswith("mcpt."):
                h.delete(f"/exchanges/%2F/{e['name']}")
        h.close()

    sweep()
    yield
    sweep()


def assert_depth(name: str, expected: int, timeout: float = 10.0) -> None:
    """Poll until the ready count equals ``expected``: requeues/settlements are asynchronous."""
    import time

    deadline, last = time.monotonic() + timeout, None
    while time.monotonic() < deadline:
        last = queue_depth(name)
        if last == expected:
            return
        time.sleep(0.2)
    raise AssertionError(f"queue {name}: expected {expected} ready messages, last saw {last}")
