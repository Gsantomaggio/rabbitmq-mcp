"""Disabled components must not load their client libraries or open connections."""

import subprocess
import sys
import textwrap


def test_core_only_startup_does_not_import_protocol_clients_or_expert_deps():
    code = textwrap.dedent("""
        import sys
        from rabbitmq_mcp.config import AppConfig
        from rabbitmq_mcp.server import build_server
        build_server(AppConfig())
        loaded = [m for m in ("pika", "rstream", "rabbitmq_amqp_python_client", "qdrant_client",
                              "sentence_transformers") if m in sys.modules]
        print(loaded)
    """)
    out = subprocess.run(
        [sys.executable, "-I", "-c", code], capture_output=True, text=True, check=True
    )
    assert out.stdout.strip() == "[]", out.stdout


def test_only_enabled_protocol_is_imported():
    code = textwrap.dedent("""
        import sys
        from rabbitmq_mcp.config import AppConfig
        from rabbitmq_mcp.server import build_server
        c = AppConfig(); c.rabbitmq.protocols.stream.enabled = True
        build_server(c)
        print(sorted(m for m in ("pika", "rstream", "rabbitmq_amqp_python_client") if m in sys.modules))
    """)
    out = subprocess.run(
        [sys.executable, "-I", "-c", code], capture_output=True, text=True, check=True
    )
    assert out.stdout.strip() == "['rstream']", out.stdout
