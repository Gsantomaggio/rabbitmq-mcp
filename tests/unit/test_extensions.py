import pytest

from rabbitmq_mcp.config import AppConfig
from rabbitmq_mcp.extensions.base import Extension, ExtensionHealth, HealthState
from rabbitmq_mcp.extensions.registry import ExtensionLoadError, ExtensionRegistry
from rabbitmq_mcp.server import build_server

events: list[str] = []


class Dummy(Extension):
    name, version = "dummy", "1"

    async def initialize(self, ctx):
        events.append("init")

    def register_tools(self, server, ctx):
        events.append("tools")

        @server.tool()
        def dummy_tool() -> str:
            """dummy"""
            return "hi"

    async def health(self):
        return ExtensionHealth(HealthState.DEGRADED, "meh")

    async def shutdown(self):
        events.append("shutdown")


class NeedsMissing(Dummy):
    requires = ("definitely_not_installed_mod",)


def cfg(enabled: bool) -> AppConfig:
    c = AppConfig()
    c.extensions.ai_expert.enabled = enabled
    return c


def test_disabled_extension_not_imported():
    reg = ExtensionRegistry(known={"ai_expert": "does.not.exist:X"})
    assert reg.enabled_names(cfg(False)) == []


async def test_lifecycle_order_and_health():
    events.clear()
    reg = ExtensionRegistry(known={"ai_expert": f"{__name__}:Dummy"})
    server, ctx, _ = build_server(cfg(True), registry=reg)
    await reg.load_enabled(cfg(True), ctx, server)
    assert events == ["init", "tools"]
    assert (await reg.health())["ai_expert"].state is HealthState.DEGRADED
    await reg.shutdown()
    assert events[-1] == "shutdown"


async def test_missing_dependency_is_reported():
    reg = ExtensionRegistry(known={"ai_expert": f"{__name__}:NeedsMissing"})
    server, ctx, _ = build_server(cfg(True), registry=reg)
    with pytest.raises(ExtensionLoadError, match=r"rabbitmq-mcp\[expert\]"):
        await reg.load_enabled(cfg(True), ctx, server)


async def test_unloadable_extension():
    reg = ExtensionRegistry(known={"ai_expert": "nope.mod:Cls"})
    server, ctx, _ = build_server(cfg(True), registry=reg)
    with pytest.raises(ExtensionLoadError):
        await reg.load_enabled(cfg(True), ctx, server)
