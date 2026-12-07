"""Configuration models, YAML loading, and safe environment interpolation.

Interpolation rules (see ``interpolate``):

* ``${VAR}``          -> value of ``VAR``; error if unset.
* ``${VAR:-default}`` -> value of ``VAR`` or ``default`` when unset/empty.
* ``$$``              -> literal ``$``.

Only whole-string tokens inside YAML *values* are substituted; keys are never
interpolated and no shell evaluation is involved.

Environment overrides: ``RABBITMQ_MCP__<SECTION>__<KEY>=value`` (double
underscore separates nesting levels), e.g. ``RABBITMQ_MCP__SECURITY__READ_ONLY=false``.
Override values are parsed as YAML scalars so booleans and ints work.
"""

from __future__ import annotations

import os
import re
from collections.abc import Mapping
from pathlib import Path
from typing import Any, Literal

import yaml
from pydantic import BaseModel, ConfigDict, Field, SecretStr, model_validator

ENV_PREFIX = "RABBITMQ_MCP__"
_VAR = re.compile(r"\$\$|\$\{([A-Za-z_][A-Za-z0-9_]*)(?::-([^}]*))?\}")


class ConfigError(ValueError):
    """Raised for invalid or unresolvable configuration."""


class _Model(BaseModel):
    model_config = ConfigDict(extra="forbid")


# --------------------------------------------------------------------------- server
class BearerToken(_Model):
    token: SecretStr
    client_id: str
    scopes: list[str] = Field(default_factory=list)


class AuthConfig(_Model):
    mode: Literal["none", "bearer"] = "none"
    issuer_url: str = "http://127.0.0.1:8000"
    resource_server_url: str | None = None
    tokens: list[BearerToken] = Field(default_factory=list)


class ServerConfig(_Model):
    name: str = "RabbitMQ MCP Server"
    transport: Literal["stdio", "streamable-http"] = "stdio"
    host: str = "127.0.0.1"
    port: int = Field(8000, ge=1, le=65535)
    auth: AuthConfig = Field(default_factory=AuthConfig)

    @property
    def is_loopback(self) -> bool:
        return self.host in {"127.0.0.1", "localhost", "::1"}


# ----------------------------------------------------------------------- rabbitmq
class ManagementConfig(_Model):
    url: str = "http://localhost:15672"
    username: str = "guest"
    password: SecretStr = SecretStr("guest")
    verify_tls: bool = True
    ca_file: str | None = None
    timeout: float = Field(10.0, gt=0)
    max_retries: int = Field(2, ge=0, le=10)
    page_size: int = Field(100, ge=1, le=500)


class AMQP091Config(_Model):
    enabled: bool = False
    url: SecretStr = SecretStr("amqp://guest:guest@localhost:5672/%2F")
    verify_tls: bool = True
    ca_file: str | None = None
    socket_timeout: float = Field(10.0, gt=0)


class AMQP10Config(_Model):
    enabled: bool = False
    host: str = "localhost"
    port: int | None = None
    virtual_host: str = "/"
    username: str = "guest"
    password: SecretStr = SecretStr("guest")
    tls: bool = False
    verify_tls: bool = True
    ca_file: str | None = None


class StreamConfig(_Model):
    enabled: bool = False
    host: str = "localhost"
    port: int = 5552
    virtual_host: str = "/"
    username: str = "guest"
    password: SecretStr = SecretStr("guest")
    tls: bool = False
    verify_tls: bool = True
    ca_file: str | None = None


class ProtocolsConfig(_Model):
    amqp091: AMQP091Config = Field(default_factory=AMQP091Config)
    amqp10: AMQP10Config = Field(default_factory=AMQP10Config)
    stream: StreamConfig = Field(default_factory=StreamConfig)


class RabbitMQConfig(_Model):
    enabled: bool = True
    management: ManagementConfig = Field(default_factory=ManagementConfig)
    protocols: ProtocolsConfig = Field(default_factory=ProtocolsConfig)


# ---------------------------------------------------------------------- security
DESTRUCTIVE_OPERATIONS = frozenset(
    {
        "delete_queue",
        "purge_queue",
        "delete_exchange",
        "delete_binding",
        "delete_vhost",
        "delete_policy",
        "delete_super_stream",
        "consume_messages",  # acknowledges, i.e. permanently removes, messages
    }
)


class SecurityConfig(_Model):
    read_only: bool = True
    allow_message_inspection: bool = False
    allow_message_publishing: bool = False
    allow_destructive_operations: bool = False
    #: Destructive tools that may run when ``allow_destructive_operations`` is on.
    #: Empty means none: every destructive tool must be listed explicitly.
    destructive_operation_allowlist: list[str] = Field(default_factory=list)
    allowed_vhosts: list[str] = Field(default_factory=list)  # empty => all
    allowed_resource_patterns: list[str] = Field(default_factory=list)  # fnmatch; empty => all
    max_batch_size: int = Field(100, ge=1, le=10_000)
    max_payload_bytes: int = Field(1_048_576, ge=1)
    max_inspect_messages: int = Field(50, ge=1, le=1000)
    max_inspect_seconds: float = Field(10.0, gt=0, le=120)
    rate_limit_per_minute: int = Field(600, ge=1)
    audit_logging: bool = True
    redact_payloads: bool = True

    @model_validator(mode="after")
    def _check(self) -> SecurityConfig:
        unknown = set(self.destructive_operation_allowlist) - DESTRUCTIVE_OPERATIONS
        if unknown:
            raise ValueError(f"unknown destructive operations: {sorted(unknown)}")
        if self.allow_destructive_operations and self.read_only:
            raise ValueError("allow_destructive_operations requires read_only: false")
        return self


# --------------------------------------------------------------------- extensions
class AIExpertConfig(_Model):
    """Validated by the extension itself; kept permissive here so Core never
    imports Expert code. Unknown keys are validated when the extension loads."""

    model_config = ConfigDict(extra="allow")
    enabled: bool = False


class ExtensionsConfig(_Model):
    ai_expert: AIExpertConfig = Field(default_factory=AIExpertConfig)


class ObservabilityConfig(_Model):
    log_level: Literal["DEBUG", "INFO", "WARNING", "ERROR"] = "INFO"
    log_format: Literal["json", "text"] = "json"
    log_file: str | None = None  # default: stderr (never stdout; stdio transport)


class AppConfig(_Model):
    server: ServerConfig = Field(default_factory=ServerConfig)
    rabbitmq: RabbitMQConfig = Field(default_factory=RabbitMQConfig)
    security: SecurityConfig = Field(default_factory=SecurityConfig)
    extensions: ExtensionsConfig = Field(default_factory=ExtensionsConfig)
    observability: ObservabilityConfig = Field(default_factory=ObservabilityConfig)

    @model_validator(mode="after")
    def _check_remote_auth(self) -> AppConfig:
        s = self.server
        if s.transport == "streamable-http" and s.auth.mode == "none" and not s.is_loopback:
            raise ValueError(
                "streamable-http bound to a non-loopback address requires server.auth.mode: "
                "bearer (an unauthenticated privileged endpoint is never exposed)"
            )
        if s.auth.mode == "bearer" and not s.auth.tokens:
            raise ValueError("server.auth.mode=bearer requires at least one token")
        return self


# ------------------------------------------------------------------ loading helpers
def interpolate(value: Any, env: Mapping[str, str] | None = None) -> Any:
    """Recursively expand ``${VAR}`` / ``${VAR:-default}`` in string values."""
    env = os.environ if env is None else env
    if isinstance(value, dict):
        return {k: interpolate(v, env) for k, v in value.items()}
    if isinstance(value, list):
        return [interpolate(v, env) for v in value]
    if not isinstance(value, str):
        return value

    def repl(m: re.Match[str]) -> str:
        if m.group(0) == "$$":
            return "$"
        name, default = m.group(1), m.group(2)
        got = env.get(name)
        if got:
            return got
        if default is not None:
            return default
        raise ConfigError(f"environment variable {name!r} is not set")

    return _VAR.sub(repl, value)


def _apply_env_overrides(data: dict[str, Any], env: Mapping[str, str]) -> None:
    for key, raw in env.items():
        if not key.startswith(ENV_PREFIX):
            continue
        path = [p.lower() for p in key[len(ENV_PREFIX) :].split("__") if p]
        if not path:
            continue
        node = data
        for part in path[:-1]:
            nxt = node.setdefault(part, {})
            if not isinstance(nxt, dict):
                raise ConfigError(f"{key}: {part!r} is not a section")
            node = nxt
        node[path[-1]] = yaml.safe_load(raw)


def load_config(path: str | Path | None = None, env: Mapping[str, str] | None = None) -> AppConfig:
    env_map = dict(os.environ) if env is None else env
    data: dict[str, Any] = {}
    if path is not None:
        p = Path(path)
        try:
            data = yaml.safe_load(p.read_text()) or {}
        except OSError as e:
            raise ConfigError(f"cannot read config {p}: {e}") from e
        except yaml.YAMLError as e:
            raise ConfigError(f"invalid YAML in {p}: {e}") from e
        if not isinstance(data, dict):
            raise ConfigError(f"{p}: top level must be a mapping")
    data = interpolate(data, env_map)
    _apply_env_overrides(data, env_map)
    try:
        return AppConfig.model_validate(data)
    except ValueError as e:  # pydantic ValidationError subclasses ValueError
        raise ConfigError(str(e)) from e
