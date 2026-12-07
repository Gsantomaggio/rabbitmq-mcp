"""Redaction of sensitive values before logging/auditing."""

from __future__ import annotations

from typing import Any

SENSITIVE_KEYS = ("password", "passwd", "secret", "token", "authorization", "credential", "api_key")
PAYLOAD_KEYS = ("payload", "body", "message_body", "content_base64")
MASK = "***REDACTED***"


def redact(value: Any, *, payloads: bool = True, _depth: int = 0) -> Any:
    """Return a copy of ``value`` with secrets (and, optionally, payloads) masked."""
    if _depth > 8:
        return "..."
    if isinstance(value, dict):
        out: dict[Any, Any] = {}
        for k, v in value.items():
            lk = str(k).lower()
            if any(s in lk for s in SENSITIVE_KEYS) or (payloads and lk in PAYLOAD_KEYS):
                out[k] = MASK
            else:
                out[k] = redact(v, payloads=payloads, _depth=_depth + 1)
        return out
    if isinstance(value, (list, tuple)):
        return [redact(v, payloads=payloads, _depth=_depth + 1) for v in value[:50]]
    if isinstance(value, str) and "://" in value and "@" in value:
        # mask userinfo in URLs: scheme://user:pass@host -> scheme://***@host
        scheme, rest = value.split("://", 1)
        if "@" in rest.split("/", 1)[0]:
            return f"{scheme}://{MASK}@{rest.split('@', 1)[1]}"
    return value
