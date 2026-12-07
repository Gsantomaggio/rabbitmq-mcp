import pytest

from rabbitmq_mcp.config import SecurityConfig
from rabbitmq_mcp.security import PolicyDenied, SecurityPolicy, ToolCategory, redact

C = ToolCategory


def pol(**kw):
    return SecurityPolicy(SecurityConfig(**kw))


def test_default_allows_only_reads():
    p = pol()
    p.authorize("t", C.READ)
    for cat in (C.INSPECT, C.PUBLISH, C.ADMIN, C.DESTRUCTIVE):
        with pytest.raises(PolicyDenied):
            p.authorize("t", cat, resource="q", confirm="q")


def test_publish_needs_both_switches():
    with pytest.raises(PolicyDenied, match="read-only"):
        pol(allow_message_publishing=True).authorize("p", C.PUBLISH)
    with pytest.raises(PolicyDenied, match="publishing is disabled"):
        pol(read_only=False).authorize("p", C.PUBLISH)
    pol(read_only=False, allow_message_publishing=True).authorize("p", C.PUBLISH)


def test_inspection_independent_of_read_only():
    pol(allow_message_inspection=True).authorize("i", C.INSPECT)


def test_destructive_requires_flag_allowlist_and_confirmation():
    kw = {"read_only": False, "allow_destructive_operations": True}
    with pytest.raises(PolicyDenied, match="allowlist"):
        pol(**kw).authorize("delete_queue", C.DESTRUCTIVE, resource="q", confirm="q")
    p = pol(**kw, destructive_operation_allowlist=["delete_queue"])
    with pytest.raises(PolicyDenied, match="confirmation"):
        p.authorize("delete_queue", C.DESTRUCTIVE, resource="q")
    with pytest.raises(PolicyDenied, match="confirmation"):
        p.authorize("delete_queue", C.DESTRUCTIVE, resource="q", confirm="other")
    p.authorize("delete_queue", C.DESTRUCTIVE, resource="q", confirm="q")


def test_unknown_destructive_allowlist_rejected():
    with pytest.raises(ValueError):
        SecurityConfig(destructive_operation_allowlist=["format_disk"])


def test_vhost_and_resource_allowlists():
    p = pol(allowed_vhosts=["app"], allowed_resource_patterns=["orders.*"])
    p.authorize("t", C.READ, vhost="app", resource="orders.new")
    with pytest.raises(PolicyDenied):
        p.authorize("t", C.READ, vhost="other")
    with pytest.raises(PolicyDenied):
        p.authorize("t", C.READ, resource="payments")


def test_rate_limit():
    t = [0.0]
    p = SecurityPolicy(SecurityConfig(rate_limit_per_minute=2), clock=lambda: t[0])
    p.authorize("t", C.READ)
    p.authorize("t", C.READ)
    with pytest.raises(PolicyDenied, match="rate"):
        p.authorize("t", C.READ)
    t[0] = 61
    p.authorize("t", C.READ)


def test_limits():
    p = pol(max_batch_size=3, max_payload_bytes=10)
    p.check_batch(3)
    with pytest.raises(PolicyDenied):
        p.check_batch(4)
    with pytest.raises(PolicyDenied):
        p.check_payload(11)


def test_redaction():
    r = redact(
        {
            "password": "x",
            "payload": "secret msg",
            "url": "amqp://u:p@h:5672/",
            "nested": {"api_key": "k", "ok": 1},
        }
    )
    assert r["password"] == r["payload"] == r["nested"]["api_key"] == "***REDACTED***"
    assert "u:p" not in r["url"] and r["nested"]["ok"] == 1
    assert redact({"payload": "m"}, payloads=False)["payload"] == "m"


def test_audit_record_is_emitted_and_redacted(caplog):
    import logging

    caplog.set_level(logging.INFO, logger="rabbitmq_mcp.audit")
    pol().audit("publish_message", C.PUBLISH, "ok", {"payload": "secret", "queue": "q"})
    rec = caplog.records[-1]
    assert rec.tool == "publish_message" and rec.outcome == "ok"
    assert rec.tool_args == {"payload": "***REDACTED***", "queue": "q"}
