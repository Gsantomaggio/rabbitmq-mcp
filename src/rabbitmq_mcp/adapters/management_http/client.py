"""Async RabbitMQ Management HTTP API client (httpx).

Bounded retries apply to idempotent GETs only (connect errors, timeouts, 502/503/504).
Mutating requests are never retried automatically.
"""

from __future__ import annotations

import asyncio
import ssl
import time
from dataclasses import dataclass
from typing import Any
from urllib.parse import quote

import httpx

from rabbitmq_mcp.config import ManagementConfig
from rabbitmq_mcp.errors import SafeError
from rabbitmq_mcp.observability import Metrics

_RETRY_STATUS = {502, 503, 504}


class ManagementError(SafeError):
    def __init__(self, message: str, *, status: int | None = None, path: str = "") -> None:
        super().__init__(message)
        self.status = status
        self.path = path


class ManagementAuthError(ManagementError): ...


class ManagementNotFound(ManagementError): ...


class ManagementUnavailable(ManagementError): ...


@dataclass
class Page:
    items: list[Any]
    total: int | None  # server-reported total_count when paginated
    truncated: bool


def enc(segment: str) -> str:
    """Percent-encode one path segment (vhost '/' becomes %2F)."""
    return quote(segment, safe="")


class ManagementClient:
    def __init__(
        self,
        cfg: ManagementConfig,
        metrics: Metrics | None = None,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        verify: bool | ssl.SSLContext = cfg.verify_tls
        if cfg.verify_tls and cfg.ca_file:
            verify = ssl.create_default_context(cafile=cfg.ca_file)
        self._cfg = cfg
        self._metrics = metrics
        self._http = httpx.AsyncClient(
            base_url=cfg.url.rstrip("/") + "/api",
            auth=httpx.BasicAuth(cfg.username, cfg.password.get_secret_value()),
            timeout=cfg.timeout,
            verify=verify,
            transport=transport,
            # No Accept header: DELETE /queues/../contents answers 406 to "Accept: application/json".
        )

    async def aclose(self) -> None:
        await self._http.aclose()

    async def request(
        self, method: str, path: str, *, params: dict[str, Any] | None = None, json: Any = None
    ) -> Any:
        attempts = (self._cfg.max_retries + 1) if method == "GET" else 1
        last: Exception | None = None
        for attempt in range(attempts):
            start = time.perf_counter()
            try:
                resp = await self._http.request(method, path, params=params, json=json)
            except (httpx.ConnectError, httpx.TimeoutException) as e:
                last = ManagementUnavailable(
                    f"management API unreachable ({type(e).__name__})", path=path
                )
                self._observe(method, "error", start)
            else:
                self._observe(method, str(resp.status_code), start)
                if self._transient(resp):
                    last = ManagementUnavailable(
                        f"management API unavailable (HTTP {resp.status_code})",
                        status=resp.status_code,
                        path=path,
                    )
                else:
                    return self._handle(resp, path)
            if attempt + 1 < attempts:
                await asyncio.sleep(0.2 * 2**attempt)
        assert last is not None
        raise last

    @staticmethod
    def _transient(resp: httpx.Response) -> bool:
        """5xx without a JSON verdict (health checks answer 503 *with* a JSON reason)."""
        if resp.status_code not in _RETRY_STATUS:
            return False
        try:
            body = resp.json()
        except ValueError:
            return True
        return not (isinstance(body, dict) and ("reason" in body or "status" in body))

    def _observe(self, method: str, outcome: str, start: float) -> None:
        if self._metrics:
            self._metrics.observe(
                "management_api_latency_seconds", time.perf_counter() - start, method=method
            )
            if outcome == "error" or outcome.startswith(("4", "5")):
                self._metrics.inc("management_api_errors_total", status=outcome)

    @staticmethod
    def _handle(resp: httpx.Response, path: str) -> Any:
        s = resp.status_code
        if s == 401:
            raise ManagementAuthError("management API authentication failed", status=s, path=path)
        if s == 403:
            raise ManagementAuthError(
                "management API user lacks permission (needs a suitable tag)", status=s, path=path
            )
        if s == 404:
            raise ManagementNotFound(f"not found: {path}", status=s, path=path)
        if s >= 400:
            try:
                reason = resp.json().get("reason") or resp.text[:200]
            except Exception:
                reason = resp.text[:200]
            raise ManagementError(f"management API error {s}: {reason}", status=s, path=path)
        if not resp.content:
            return None
        return resp.json()

    async def get(self, path: str, params: dict[str, Any] | None = None) -> Any:
        return await self.request("GET", path, params=params)

    async def get_optional(self, path: str, params: dict[str, Any] | None = None) -> Any | None:
        """GET returning ``None`` when the endpoint does not exist (older versions)."""
        try:
            return await self.get(path, params)
        except ManagementNotFound:
            return None

    async def paginate(
        self, path: str, params: dict[str, Any] | None = None, *, limit: int = 100
    ) -> Page:
        """Fetch up to ``limit`` items using server-side pagination (page/page_size)."""
        page_size = min(self._cfg.page_size, limit)
        items: list[Any] = []
        total: int | None = None
        page = 1
        while len(items) < limit:
            q = {**(params or {}), "page": page, "page_size": page_size}  # constant size: page math
            data = await self.get(path, q)
            if isinstance(data, list):  # endpoint ignores pagination
                total = len(data)
                items = data[:limit]
                break
            items.extend(data.get("items", []))
            total = data.get("filtered_count", data.get("total_count"))
            if page >= data.get("page_count", 1) or not data.get("items"):
                break
            page += 1
        return Page(
            items=items[:limit], total=total, truncated=total is not None and total > len(items)
        )
