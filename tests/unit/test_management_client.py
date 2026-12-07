import httpx
import pytest

from rabbitmq_mcp.adapters.management_http.client import (
    ManagementAuthError,
    ManagementClient,
    ManagementError,
    ManagementNotFound,
    ManagementUnavailable,
    enc,
)
from rabbitmq_mcp.config import ManagementConfig
from rabbitmq_mcp.observability import Metrics


def client(handler, **kw):
    cfg = ManagementConfig(max_retries=kw.pop("retries", 2), page_size=kw.pop("page_size", 2))
    return ManagementClient(cfg, Metrics(), transport=httpx.MockTransport(handler))


def test_enc_default_vhost():
    assert enc("/") == "%2F" and enc("a b/c") == "a%20b%2Fc"


async def test_basic_auth_sent():
    seen = {}

    def h(req):
        seen["auth"] = req.headers["authorization"]
        return httpx.Response(200, json={"ok": 1})

    assert await client(h).get("/overview") == {"ok": 1}
    assert seen["auth"].startswith("Basic ")


@pytest.mark.parametrize(
    ("status", "exc"),
    [
        (401, ManagementAuthError),
        (403, ManagementAuthError),
        (404, ManagementNotFound),
        (400, ManagementError),
    ],
)
async def test_error_mapping(status, exc):
    c = client(lambda r: httpx.Response(status, json={"reason": "nope"}))
    with pytest.raises(exc):
        await c.get("/x")


async def test_get_retries_on_503_then_succeeds(monkeypatch):
    monkeypatch.setattr("asyncio.sleep", lambda s: _noop())
    calls = []

    def h(req):
        calls.append(1)
        return httpx.Response(503) if len(calls) < 3 else httpx.Response(200, json=[1])

    assert await client(h).get("/x") == [1]
    assert len(calls) == 3


async def test_retries_are_bounded(monkeypatch):
    monkeypatch.setattr("asyncio.sleep", lambda s: _noop())
    calls = []

    def h(req):
        calls.append(1)
        return httpx.Response(503)

    with pytest.raises(ManagementUnavailable):
        await client(h, retries=1).get("/x")
    assert len(calls) == 2


async def test_connect_error_is_unavailable(monkeypatch):
    monkeypatch.setattr("asyncio.sleep", lambda s: _noop())

    def h(req):
        raise httpx.ConnectError("boom")

    with pytest.raises(ManagementUnavailable):
        await client(h, retries=0).get("/x")


async def test_mutations_are_never_retried():
    calls = []

    def h(req):
        calls.append(1)
        return httpx.Response(503)

    with pytest.raises(ManagementError):
        await client(h).request("PUT", "/queues/%2F/q", json={})
    assert len(calls) == 1


async def test_get_optional_returns_none_on_404():
    assert await client(lambda r: httpx.Response(404)).get_optional("/feature-flags") is None


async def test_pagination_collects_pages_and_flags_truncation():
    data = list(range(5))

    def h(req):
        page, size = int(req.url.params["page"]), int(req.url.params["page_size"])
        items = data[(page - 1) * size : page * size]
        return httpx.Response(
            200, json={"items": items, "page_count": -(-5 // size), "filtered_count": 5}
        )

    full = await client(h, page_size=2).paginate("/queues", limit=10)
    assert full.items == data and not full.truncated
    cut = await client(h, page_size=2).paginate("/queues", limit=3)
    assert cut.items == [0, 1, 2] and cut.truncated and cut.total == 5


async def test_pagination_tolerates_endpoints_returning_plain_list():
    page = await client(lambda r: httpx.Response(200, json=[1, 2, 3])).paginate("/x", limit=2)
    assert page.items == [1, 2] and page.truncated


async def test_metrics_recorded():
    c = client(lambda r: httpx.Response(404))
    with pytest.raises(ManagementNotFound):
        await c.get("/x")
    assert c._metrics.get("management_api_errors_total", status="404") == 1


async def _noop():
    return None


async def test_503_with_json_verdict_is_a_result_not_retried():
    calls = []

    def h(req):
        calls.append(1)
        return httpx.Response(503, json={"status": "failed", "reason": "alarm"})

    with pytest.raises(ManagementError) as ei:
        await client(h).get("/health/checks/alarms")
    assert len(calls) == 1 and ei.value.status == 503 and "alarm" in str(ei.value)


async def test_no_accept_json_header_is_sent():
    """Regression: DELETE /queues/../contents returns 406 when Accept is application/json."""
    seen = {}

    def h(req):
        seen["accept"] = req.headers.get("accept")
        return httpx.Response(204)

    await client(h).request("DELETE", "/queues/%2F/q/contents")
    assert seen["accept"] in (None, "*/*")
