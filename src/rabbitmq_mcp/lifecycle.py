"""Application context and the per-invocation guard shared by Core and extensions.

``AppContext`` is transport-agnostic: nothing here imports MCP decorators, so
business logic can be reused or tested without a server.
"""

from __future__ import annotations

import logging
import time
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from typing import Any

from mcp.server.mcpserver.exceptions import ToolError as SdkToolError

from rabbitmq_mcp.config import AppConfig
from rabbitmq_mcp.errors import SafeError
from rabbitmq_mcp.observability import Metrics
from rabbitmq_mcp.security import PolicyDenied, SecurityPolicy, ToolCategory

log = logging.getLogger("rabbitmq_mcp.lifecycle")


class ToolError(SdkToolError):
    """Error whose message is safe and useful to return to the MCP client.

    Subclasses the SDK's ToolError, which is what makes the SDK pass the message to the model
    (any other exception is reduced to a generic "Error executing tool")."""


@dataclass
class AppContext:
    config: AppConfig
    policy: SecurityPolicy
    metrics: Metrics = field(default_factory=Metrics)
    #: Core services, keyed by name (e.g. "management"). Extensions look up
    #: only what they need; absent services (disabled components) are simply missing.
    services: dict[str, Any] = field(default_factory=dict)
    _closers: list[Callable[[], Any]] = field(default_factory=list)

    @classmethod
    def create(cls, config: AppConfig) -> AppContext:
        return cls(config=config, policy=SecurityPolicy(config.security))

    def service(self, name: str) -> Any:
        try:
            return self.services[name]
        except KeyError:
            raise ToolError(
                f"service {name!r} is not available (disabled or not configured)"
            ) from None

    def on_close(self, fn: Callable[[], Any]) -> None:
        self._closers.append(fn)

    async def aclose(self) -> None:
        import inspect

        for fn in reversed(self._closers):
            try:
                r = fn()
                if inspect.isawaitable(r):
                    await r
            except Exception:  # shutdown must continue
                log.exception("error during shutdown")
        self._closers.clear()

    @asynccontextmanager
    async def invocation(
        self,
        tool: str,
        category: ToolCategory,
        *,
        vhost: str | None = None,
        resource: str | None = None,
        confirm: str | None = None,
        vhost_required: bool = False,
        args: dict[str, Any] | None = None,
    ) -> AsyncIterator[None]:
        """Authorize, audit, time and count one tool call; map errors to ``ToolError``."""
        args = args or {}
        start = time.perf_counter()
        try:
            self.policy.authorize(
                tool,
                category,
                vhost=vhost,
                resource=resource,
                confirm=confirm,
                vhost_required=vhost_required,
            )
        except PolicyDenied as e:
            self.metrics.inc("mcp_tool_calls_total", tool=tool, outcome="denied")
            self.policy.audit(tool, category, "denied", args)
            raise ToolError(str(e)) from None
        try:
            yield
        except ToolError:
            self._done(tool, category, "error", start, args)
            raise
        except Exception as e:
            self._done(tool, category, "error", start, args)
            if isinstance(e, SafeError):
                log.info("tool %s refused: %s", tool, e)  # expected, client-visible failure
            else:
                log.exception("tool %s crashed", tool)
            detail = str(e) if isinstance(e, SafeError) else "see server logs"
            raise ToolError(f"{tool} failed: {type(e).__name__}: {detail}") from None
        else:
            self._done(tool, category, "ok", start, args)

    def _done(
        self, tool: str, cat: ToolCategory, outcome: str, start: float, args: dict[str, Any]
    ) -> None:
        self.metrics.inc("mcp_tool_calls_total", tool=tool, outcome=outcome)
        self.metrics.observe("mcp_tool_duration_seconds", time.perf_counter() - start, tool=tool)
        if outcome == "error":
            self.metrics.inc("mcp_tool_failures_total", tool=tool)
        self.policy.audit(tool, cat, outcome, args)
