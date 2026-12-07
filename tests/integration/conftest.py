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
