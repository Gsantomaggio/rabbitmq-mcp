"""Extension contract. Core depends only on this module, never on a concrete extension."""

from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from enum import StrEnum
from typing import Any

from mcp.server.mcpserver import MCPServer

from rabbitmq_mcp.lifecycle import AppContext


class HealthState(StrEnum):
    OK = "ok"
    DEGRADED = "degraded"
    DOWN = "down"


@dataclass
class ExtensionHealth:
    state: HealthState
    detail: str = ""
    data: dict[str, Any] = field(default_factory=dict)


class Extension(ABC):
    """Lifecycle: validate_config -> check_dependencies -> initialize ->
    register_tools/resources/prompts -> (serve) -> health()* -> shutdown()."""

    name: str
    version: str
    #: importable module names required at runtime (optional-dependency check)
    requires: tuple[str, ...] = ()

    def validate_config(self, raw: dict[str, Any]) -> Any:
        """Validate this extension's raw config section; return the parsed model."""
        return raw

    def check_dependencies(self) -> list[str]:
        """Return a list of missing modules (empty when satisfied)."""
        import importlib.util

        return [m for m in self.requires if importlib.util.find_spec(m) is None]

    @abstractmethod
    async def initialize(self, ctx: AppContext) -> None: ...

    def register_tools(self, server: MCPServer, ctx: AppContext) -> None:  # noqa: B027
        pass

    def register_resources(self, server: MCPServer, ctx: AppContext) -> None:  # noqa: B027
        pass

    def register_prompts(self, server: MCPServer, ctx: AppContext) -> None:  # noqa: B027
        pass

    async def health(self) -> ExtensionHealth:
        return ExtensionHealth(HealthState.OK)

    async def shutdown(self) -> None:  # noqa: B027
        pass
