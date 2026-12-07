"""Explicit extension registry.

Extensions are listed by ``module:Class`` path and imported lazily, only when
enabled, so disabled extensions never load their (optional) dependencies.
Entry-point discovery (``importlib.metadata.entry_points(group="rabbitmq_mcp.extensions")``)
can later be layered on by adding discovered paths to ``KNOWN``.
"""

from __future__ import annotations

import importlib
import logging
from dataclasses import dataclass, field

from mcp.server.mcpserver import MCPServer

from rabbitmq_mcp.config import AppConfig
from rabbitmq_mcp.lifecycle import AppContext

from .base import Extension, ExtensionHealth, HealthState

log = logging.getLogger("rabbitmq_mcp.extensions")

KNOWN: dict[str, str] = {
    "ai_expert": "rabbitmq_mcp.extensions.ai_expert.extension:AIExpertExtension",
}


class ExtensionLoadError(RuntimeError):
    pass


def _load_class(path: str) -> type[Extension]:
    mod, _, cls = path.partition(":")
    try:
        return getattr(importlib.import_module(mod), cls)  # type: ignore[no-any-return]
    except (ImportError, AttributeError) as e:
        raise ExtensionLoadError(f"cannot load extension {path}: {e}") from e


@dataclass
class ExtensionRegistry:
    known: dict[str, str] = field(default_factory=lambda: dict(KNOWN))
    active: dict[str, Extension] = field(default_factory=dict)

    def enabled_names(self, cfg: AppConfig) -> list[str]:
        return [
            n
            for n in self.known
            if getattr(cfg.extensions, n, None) and getattr(cfg.extensions, n).enabled
        ]

    async def load_enabled(self, cfg: AppConfig, ctx: AppContext, server: MCPServer) -> None:
        for name in self.enabled_names(cfg):
            ext = _load_class(self.known[name])()
            missing = ext.check_dependencies()
            if missing:
                raise ExtensionLoadError(
                    f"extension {name!r} is enabled but missing modules {missing}; "
                    f"install with: pip install 'rabbitmq-mcp[expert]'"
                )
            raw = getattr(cfg.extensions, name).model_dump()
            ext.validate_config(raw)
            await ext.initialize(ctx)
            ext.register_tools(server, ctx)
            ext.register_resources(server, ctx)
            ext.register_prompts(server, ctx)
            self.active[name] = ext
            log.info("extension loaded", extra={"extension": name, "version": ext.version})

    async def health(self) -> dict[str, ExtensionHealth]:
        out: dict[str, ExtensionHealth] = {}
        for n, e in self.active.items():
            try:
                out[n] = await e.health()
            except Exception as ex:
                out[n] = ExtensionHealth(HealthState.DOWN, f"{type(ex).__name__}: {ex}")
        return out

    async def shutdown(self) -> None:
        for n, e in reversed(list(self.active.items())):
            try:
                await e.shutdown()
            except Exception:
                log.exception("extension %s shutdown failed", n)
        self.active.clear()
