"""Server-enforced authorization. Never relies on the LLM or client for consent."""

from __future__ import annotations

import fnmatch
import hmac
import logging
import time
from collections import deque
from enum import StrEnum
from typing import Any

from rabbitmq_mcp.config import SecurityConfig
from rabbitmq_mcp.errors import SafeError

from .redaction import redact

audit_log = logging.getLogger("rabbitmq_mcp.audit")


class ToolCategory(StrEnum):
    READ = "read"  # read-only infrastructure discovery
    INSPECT = "inspect"  # potentially state-affecting message inspection
    PUBLISH = "publish"  # message publishing
    ADMIN = "admin"  # administrative write operations
    DESTRUCTIVE = "destructive"  # destructive operations


class PolicyDenied(SafeError):
    """Operation refused by policy. The message is safe to return to the client."""


class SecurityPolicy:
    def __init__(self, cfg: SecurityConfig, *, clock: Any = time.monotonic) -> None:
        self.cfg = cfg
        self._clock = clock
        self._calls: deque[float] = deque()

    # -- individual checks -------------------------------------------------
    def check_rate(self) -> None:
        now = self._clock()
        while self._calls and now - self._calls[0] > 60:
            self._calls.popleft()
        if len(self._calls) >= self.cfg.rate_limit_per_minute:
            raise PolicyDenied("rate limit exceeded; retry later")
        self._calls.append(now)

    def check_vhost(self, vhost: str | None) -> None:
        if vhost is not None and self.cfg.allowed_vhosts and vhost not in self.cfg.allowed_vhosts:
            raise PolicyDenied(f"vhost {vhost!r} is not in the allowed_vhosts list")

    def check_resource(self, name: str | None) -> None:
        pats = self.cfg.allowed_resource_patterns
        if name is not None and pats and not any(fnmatch.fnmatchcase(name, p) for p in pats):
            raise PolicyDenied(f"resource {name!r} does not match allowed_resource_patterns")

    def check_batch(self, size: int) -> None:
        if size > self.cfg.max_batch_size:
            raise PolicyDenied(
                f"batch size {size} exceeds max_batch_size={self.cfg.max_batch_size}"
            )

    def check_payload(self, size: int) -> None:
        if size > self.cfg.max_payload_bytes:
            raise PolicyDenied(
                f"payload of {size} bytes exceeds max_payload_bytes={self.cfg.max_payload_bytes}"
            )

    # -- main entry point --------------------------------------------------
    def authorize(
        self,
        tool: str,
        category: ToolCategory,
        *,
        vhost: str | None = None,
        resource: str | None = None,
        confirm: str | None = None,
        vhost_required: bool = False,
    ) -> None:
        c = self.cfg
        self.check_rate()
        if vhost_required and vhost is None and c.allowed_vhosts:
            raise PolicyDenied(
                f"{tool}: allowed_vhosts is configured, so a vhost must be specified"
            )
        self.check_vhost(vhost)
        self.check_resource(resource)
        if category is ToolCategory.READ:
            return
        if category is ToolCategory.INSPECT:
            if not c.allow_message_inspection:
                raise PolicyDenied(
                    f"{tool}: message inspection is disabled (security.allow_message_inspection)"
                )
            return
        if c.read_only:
            raise PolicyDenied(f"{tool}: server is read-only (security.read_only)")
        if category is ToolCategory.PUBLISH:
            if not c.allow_message_publishing:
                raise PolicyDenied(
                    f"{tool}: publishing is disabled (security.allow_message_publishing)"
                )
            return
        if category is ToolCategory.ADMIN:
            return
        if category is ToolCategory.DESTRUCTIVE:
            if not c.allow_destructive_operations:
                raise PolicyDenied(
                    f"{tool}: destructive operations are disabled "
                    "(security.allow_destructive_operations)"
                )
            if tool not in c.destructive_operation_allowlist:
                raise PolicyDenied(
                    f"{tool}: not listed in security.destructive_operation_allowlist"
                )
            expected = resource if resource is not None else ""
            if not expected or confirm is None or not hmac.compare_digest(confirm, expected):
                raise PolicyDenied(
                    f"{tool}: confirmation required; pass confirm=<exact resource name "
                    f"{expected!r}>"
                )
            return
        raise PolicyDenied(f"{tool}: unknown tool category")  # pragma: no cover

    # -- audit -------------------------------------------------------------
    def audit(self, tool: str, category: ToolCategory, outcome: str, args: dict[str, Any]) -> None:
        if not self.cfg.audit_logging:
            return
        audit_log.info(
            "tool_call",
            extra={
                "event": "audit",
                "tool": tool,
                "category": category.value,
                "outcome": outcome,
                "tool_args": redact(args, payloads=self.cfg.redact_payloads),
            },
        )
