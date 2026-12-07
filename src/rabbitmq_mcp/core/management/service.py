"""Read-only RabbitMQ operations built on the Management client. No MCP imports."""

from __future__ import annotations

import asyncio
from typing import Any

from rabbitmq_mcp.adapters.management_http.client import ManagementClient, enc
from rabbitmq_mcp.core.services import capabilities as caps

SENSITIVE_USER_KEYS = {"password_hash", "password"}


def _strip(d: dict[str, Any], keys: set[str]) -> dict[str, Any]:
    return {k: v for k, v in d.items() if k not in keys}


def _listing(page: Any) -> dict[str, Any]:
    return {
        "items": page.items,
        "returned": len(page.items),
        "total": page.total,
        "truncated": page.truncated,
    }


class ManagementService:
    def __init__(self, client: ManagementClient) -> None:
        self.c = client

    # -- cluster ------------------------------------------------------------
    async def overview(self) -> dict[str, Any]:
        return await self.c.get("/overview")  # type: ignore[no-any-return]

    async def version(self) -> dict[str, Any]:
        o = await self.overview()
        return {
            "rabbitmq_version": o.get("rabbitmq_version"),
            "erlang_version": o.get("erlang_version"),
            "product": o.get("product_name"),
            "cluster_name": o.get("cluster_name"),
            "management_version": o.get("management_version"),
        }

    async def health(self) -> dict[str, Any]:
        """Run the standard health checks; unsupported checks are reported, not failed."""
        names = ["alarms", "local-alarms", "node-is-quorum-critical", "virtual-hosts"]

        async def one(n: str) -> tuple[str, Any]:
            try:
                r = await self.c.get_optional(f"/health/checks/{n}")
            except Exception as e:  # 503 with reason is a *result*, not a failure
                from rabbitmq_mcp.adapters.management_http.client import ManagementError

                if isinstance(e, ManagementError) and e.status == 503:
                    return n, {"status": "failed", "detail": str(e)}
                raise
            return n, ({"status": "unsupported_by_version"} if r is None else r)

        return dict(await asyncio.gather(*(one(n) for n in names)))

    async def nodes(self) -> list[dict[str, Any]]:
        return await self.c.get("/nodes")  # type: ignore[no-any-return]

    async def node(self, name: str) -> dict[str, Any]:
        return await self.c.get(f"/nodes/{enc(name)}", {"memory": "true"})  # type: ignore[no-any-return]

    # -- topology -----------------------------------------------------------
    async def vhosts(self) -> list[dict[str, Any]]:
        return await self.c.get("/vhosts")  # type: ignore[no-any-return]

    async def queues(
        self, vhost: str | None, name_filter: str | None, use_regex: bool, limit: int
    ) -> dict[str, Any]:
        path = "/queues" if vhost is None else f"/queues/{enc(vhost)}"
        params: dict[str, Any] = {}
        if name_filter:
            params.update(name=name_filter, use_regex=str(use_regex).lower())
        return _listing(await self.c.paginate(path, params, limit=limit))

    async def queue(self, vhost: str, name: str) -> dict[str, Any]:
        return await self.c.get(f"/queues/{enc(vhost)}/{enc(name)}")  # type: ignore[no-any-return]

    async def exchanges(
        self, vhost: str | None, name_filter: str | None, use_regex: bool, limit: int
    ) -> dict[str, Any]:
        path = "/exchanges" if vhost is None else f"/exchanges/{enc(vhost)}"
        params: dict[str, Any] = {}
        if name_filter:
            params.update(name=name_filter, use_regex=str(use_regex).lower())
        return _listing(await self.c.paginate(path, params, limit=limit))

    async def exchange(self, vhost: str, name: str) -> dict[str, Any]:
        # default exchange has an empty name -> '(AMQP default)' in the API path
        seg = "amq.default" if name == "" else name
        return await self.c.get(f"/exchanges/{enc(vhost)}/{enc(seg)}")  # type: ignore[no-any-return]

    async def bindings(self, vhost: str | None, limit: int) -> dict[str, Any]:
        path = "/bindings" if vhost is None else f"/bindings/{enc(vhost)}"
        data = await self.c.get(path)
        return {
            "items": data[:limit],
            "returned": min(len(data), limit),
            "total": len(data),
            "truncated": len(data) > limit,
        }

    # -- clients ------------------------------------------------------------
    async def connections(self, limit: int) -> dict[str, Any]:
        return _listing(await self.c.paginate("/connections", limit=limit))

    async def channels(self, limit: int) -> dict[str, Any]:
        return _listing(await self.c.paginate("/channels", limit=limit))

    async def consumers(self, vhost: str | None) -> list[dict[str, Any]]:
        path = "/consumers" if vhost is None else f"/consumers/{enc(vhost)}"
        return await self.c.get(path)  # type: ignore[no-any-return]

    # -- policies / access --------------------------------------------------
    async def policies(self, vhost: str | None) -> list[dict[str, Any]]:
        return await self.c.get("/policies" if vhost is None else f"/policies/{enc(vhost)}")  # type: ignore[no-any-return]

    async def operator_policies(self, vhost: str | None) -> list[dict[str, Any]]:
        p = "/operator-policies" if vhost is None else f"/operator-policies/{enc(vhost)}"
        return await self.c.get(p)  # type: ignore[no-any-return]

    async def users(self) -> list[dict[str, Any]]:
        return [_strip(u, SENSITIVE_USER_KEYS) for u in await self.c.get("/users")]

    async def permissions(self, vhost: str | None) -> list[dict[str, Any]]:
        p = "/permissions" if vhost is None else f"/vhosts/{enc(vhost)}/permissions"
        return await self.c.get(p)  # type: ignore[no-any-return]

    # -- plugins / flags / capabilities ------------------------------------
    async def enabled_plugins(self) -> dict[str, Any]:
        nodes = await self.nodes()
        per_node = {n["name"]: sorted(n.get("enabled_plugins", [])) for n in nodes}
        common = set.intersection(*(set(v) for v in per_node.values())) if per_node else set()
        return {"per_node": per_node, "enabled_on_all_nodes": sorted(common)}

    async def feature_flags(self) -> list[dict[str, Any]]:
        r = await self.c.get_optional("/feature-flags")
        return r or []

    async def capabilities(self, adapter_enabled: dict[str, bool]) -> dict[str, Any]:
        ov, plugins, flags = await asyncio.gather(
            self.overview(), self.enabled_plugins(), self.feature_flags()
        )
        version = ov.get("rabbitmq_version", "")
        return {
            "rabbitmq_version": version,
            "supported_protocols_general": caps.supported_protocols_general(),
            "supported_by_installed_version": caps.supported_by_version(version),
            "enabled_on_cluster": caps.enabled_on_cluster(
                ov, set(plugins["enabled_on_all_nodes"]), flags
            ),
            "mcp_client_adapters": caps.client_adapters(adapter_enabled),
        }

    async def queue_stats(self, vhost: str, name: str) -> dict[str, Any]:
        q = await self.queue(vhost, name)
        ms = q.get("message_stats", {})
        return {
            "stats_available": q.get("messages") is not None,
            "name": q["name"],
            "vhost": q["vhost"],
            "type": q.get("type"),
            "state": q.get("state"),
            "messages": q.get("messages"),
            "messages_ready": q.get("messages_ready"),
            "messages_unacknowledged": q.get("messages_unacknowledged"),
            "consumers": q.get("consumers"),
            "memory": q.get("memory"),
            "rates_per_sec": {
                k.removesuffix("_details"): v.get("rate")
                for k, v in ms.items()
                if k.endswith("_details") and isinstance(v, dict)
            },
            "totals": {k: v for k, v in ms.items() if not k.endswith("_details")},
            "note": "If stats_available is false the queue is new and the management plugin has not "
            "yet collected stats (retry in a few seconds). Rates are the management plugin's sampled values (rates_mode may be 'basic' "
            "or 'none'); absent rates mean no recent activity or stats disabled.",
        }
