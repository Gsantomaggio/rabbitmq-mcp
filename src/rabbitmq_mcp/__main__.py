"""Command line entry point: ``rabbitmq-mcp serve|config validate|knowledge ...``."""

from __future__ import annotations

import argparse
import sys

from rabbitmq_mcp.config import AppConfig, ConfigError, load_config


def _load(args: argparse.Namespace) -> AppConfig:
    cfg = load_config(args.config)
    if getattr(args, "profile", None) == "core":
        cfg.extensions.ai_expert.enabled = False
    elif getattr(args, "profile", None) == "expert":
        cfg.extensions.ai_expert.enabled = True
    if getattr(args, "transport", None):
        cfg.server.transport = args.transport
        cfg = AppConfig.model_validate(cfg.model_dump())  # re-run cross-field validation
    return cfg


def _serve(args: argparse.Namespace) -> int:
    from rabbitmq_mcp.observability import configure_logging
    from rabbitmq_mcp.server import build_server

    cfg = _load(args)
    configure_logging(cfg.observability)
    server, _, _ = build_server(cfg)
    if cfg.server.transport == "stdio":
        server.run("stdio")
    else:
        server.run("streamable-http", host=cfg.server.host, port=cfg.server.port)
    return 0


def _validate(args: argparse.Namespace) -> int:
    cfg = _load(args)
    print(
        f"config OK (transport={cfg.server.transport}, "
        f"read_only={cfg.security.read_only}, "
        f"ai_expert={'on' if cfg.extensions.ai_expert.enabled else 'off'})"
    )
    return 0


def _knowledge(args: argparse.Namespace) -> int:
    print(
        "knowledge commands require the AI Expert extension (not yet implemented in this build)",
        file=sys.stderr,
    )
    return 2


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(prog="rabbitmq-mcp")
    sub = p.add_subparsers(dest="cmd", required=True)

    s = sub.add_parser("serve", help="run the MCP server")
    s.add_argument("--config")
    s.add_argument("--profile", choices=["core", "expert"])
    s.add_argument("--transport", choices=["stdio", "streamable-http"])
    s.set_defaults(fn=_serve)

    c = sub.add_parser("config").add_subparsers(dest="sub", required=True)
    v = c.add_parser("validate", help="validate a config file")
    v.add_argument("--config")
    v.add_argument("--profile", choices=["core", "expert"])
    v.set_defaults(fn=_validate)

    k = sub.add_parser("knowledge").add_subparsers(dest="sub", required=True)
    for name in ("ingest", "update", "status"):
        kp = k.add_parser(name)
        kp.add_argument("--config")
        kp.set_defaults(fn=_knowledge)

    args = p.parse_args(argv)
    try:
        return int(args.fn(args))
    except ConfigError as e:
        print(f"configuration error: {e}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
