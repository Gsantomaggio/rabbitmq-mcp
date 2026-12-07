import pytest

from rabbitmq_mcp.config import ConfigError, interpolate, load_config


def test_interpolation_basic_default_and_escape():
    env = {"A": "x"}
    assert interpolate("${A}", env) == "x"
    assert interpolate("${B:-dflt}", env) == "dflt"
    assert interpolate("pre-$$-${A}", env) == "pre-$-x"
    assert interpolate({"k": ["${A}"]}, env) == {"k": ["x"]}


def test_interpolation_missing_var_errors():
    with pytest.raises(ConfigError, match="NOPE"):
        interpolate("${NOPE}", {})


def test_defaults_are_secure():
    cfg = load_config(None, env={})
    s = cfg.security
    assert s.read_only and not s.allow_destructive_operations
    assert not s.allow_message_inspection and not s.allow_message_publishing
    assert not cfg.extensions.ai_expert.enabled
    assert not any(p.enabled for p in vars(cfg.rabbitmq.protocols).values())


def test_yaml_and_env_override(tmp_path):
    f = tmp_path / "c.yaml"
    f.write_text("rabbitmq:\n  management:\n    url: ${MURL}\n    password: ${PW}\n")
    cfg = load_config(
        f,
        env={
            "MURL": "https://rmq:15671",
            "PW": "s3",
            "RABBITMQ_MCP__SERVER__PORT": "9000",
            "RABBITMQ_MCP__SECURITY__READ_ONLY": "false",
        },
    )
    assert cfg.rabbitmq.management.url == "https://rmq:15671"
    assert cfg.rabbitmq.management.password.get_secret_value() == "s3"
    assert "s3" not in repr(cfg)  # SecretStr
    assert cfg.server.port == 9000 and cfg.security.read_only is False


def test_unknown_key_rejected(tmp_path):
    f = tmp_path / "c.yaml"
    f.write_text("security:\n  read_onlyy: false\n")
    with pytest.raises(ConfigError):
        load_config(f, env={})


def test_destructive_requires_not_read_only():
    with pytest.raises(ConfigError, match="read_only"):
        load_config(None, env={"RABBITMQ_MCP__SECURITY__ALLOW_DESTRUCTIVE_OPERATIONS": "true"})


def test_remote_http_requires_auth():
    env = {
        "RABBITMQ_MCP__SERVER__TRANSPORT": "streamable-http",
        "RABBITMQ_MCP__SERVER__HOST": "0.0.0.0",
    }
    with pytest.raises(ConfigError, match="auth"):
        load_config(None, env=env)
    # loopback is fine without auth
    env["RABBITMQ_MCP__SERVER__HOST"] = "127.0.0.1"
    assert load_config(None, env=env).server.transport == "streamable-http"
