"""Structured logging. Always writes to stderr or a file — never stdout, which
carries the JSON-RPC stream under the stdio transport."""

from __future__ import annotations

import json
import logging
import sys

from rabbitmq_mcp.config import ObservabilityConfig

_STD = set(logging.LogRecord("", 0, "", 0, "", None, None).__dict__) | {"message", "asctime"}


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        d = {
            "ts": self.formatTime(record),
            "level": record.levelname,
            "logger": record.name,
            "msg": record.getMessage(),
        }
        d.update({k: v for k, v in record.__dict__.items() if k not in _STD})
        if record.exc_info:
            d["exc"] = self.formatException(record.exc_info)
        return json.dumps(d, default=str)


def configure_logging(cfg: ObservabilityConfig) -> None:
    handler: logging.Handler = (
        logging.FileHandler(cfg.log_file) if cfg.log_file else logging.StreamHandler(sys.stderr)
    )
    handler.setFormatter(
        JsonFormatter()
        if cfg.log_format == "json"
        else logging.Formatter("%(asctime)s %(levelname)s %(name)s %(message)s")
    )
    root = logging.getLogger("rabbitmq_mcp")
    root.handlers[:] = [handler]
    root.setLevel(cfg.log_level)
    root.propagate = False
