"""Administrative (write) operations over the Management API. Authorization happens in the tools
layer (``AppContext.invocation``); this service validates inputs against the live broker's version
and capabilities and never acts implicitly.
"""

from __future__ import annotations

from typing import Any, Literal

from rabbitmq_mcp.adapters.management_http.client import ManagementClient, ManagementError, enc
from rabbitmq_mcp.core.services.capabilities import version_supports
from rabbitmq_mcp.errors import SafeError

QueueType = Literal["classic", "quorum", "stream"]
_ALL: set[str] = {"classic", "quorum", "stream"}

# argument -> (python types, applicable queue types)
QUEUE_ARGS: dict[str, tuple[tuple[type, ...], set[str]]] = {
    "x-max-length": ((int,), {"classic", "quorum"}),
    "x-max-length-bytes": ((int,), _ALL),
    "x-message-ttl": ((int,), {"classic", "quorum"}),
    "x-expires": ((int,), {"classic", "quorum"}),
    "x-overflow": ((str,), {"classic", "quorum"}),
    "x-dead-letter-exchange": ((str,), {"classic", "quorum"}),
    "x-dead-letter-routing-key": ((str,), {"classic", "quorum"}),
    "x-single-active-consumer": ((bool,), {"classic", "quorum"}),
    "x-max-priority": ((int,), {"classic"}),
    "x-queue-leader-locator": ((str,), _ALL),
    "x-delivery-limit": ((int,), {"quorum"}),
    "x-quorum-initial-group-size": ((int,), {"quorum"}),
    "x-max-age": ((str,), {"stream"}),
    "x-stream-max-segment-size-bytes": ((int,), {"stream"}),
    "x-initial-cluster-size": ((int,), {"stream"}),
}
OVERFLOW = {"drop-head", "reject-publish", "reject-publish-dlx"}
CORE_EXCHANGE_TYPES = {"direct", "fanout", "topic", "headers"}
POLICY_APPLY = {"queues", "classic_queues", "quorum_queues", "streams", "exchanges", "all"}


class AdminError(SafeError):
    pass


def validate_queue_args(qtype: str, args: dict[str, Any]) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for k, v in args.items():
        spec = QUEUE_ARGS.get(k)
        if spec is None:
            raise AdminError(f"unsupported queue argument {k!r}; allowed: {sorted(QUEUE_ARGS)}")
        types, applies = spec
        if qtype not in applies:
            raise AdminError(
                f"argument {k!r} does not apply to {qtype} queues (applies to: {sorted(applies)})"
            )
        if not (isinstance(v, types) and isinstance(v, bool) == (bool in types)):
            raise AdminError(f"argument {k!r} must be {types[0].__name__}")
        if k == "x-overflow" and v not in OVERFLOW:
            raise AdminError(f"x-overflow must be one of {sorted(OVERFLOW)}")
        if isinstance(v, int) and not isinstance(v, bool) and v < 0:
            raise AdminError(f"argument {k!r} must be >= 0")
        out[k] = v
    return out


class AdminService:
    def __init__(self, client: ManagementClient) -> None:
        self.c = client

    async def _overview(self) -> dict[str, Any]:
        r: dict[str, Any] = await self.c.get("/overview")
        return r

    async def _put(self, path: str, body: dict[str, Any]) -> None:
        try:
            await self.c.request("PUT", path, json=body)
        except ManagementError as e:
            if e.status == 400 and "inequivalent" in str(e).lower():
                raise AdminError(
                    "already exists with different settings (PRECONDITION_FAILED); delete it first "
                    "or use the same settings"
                ) from e
            raise

    # ---- queues --------------------------------------------------------------------
    async def create_queue(
        self,
        vhost: str,
        name: str,
        qtype: QueueType,
        durable: bool,
        auto_delete: bool,
        arguments: dict[str, Any],
    ) -> dict[str, Any]:
        ov = await self._overview()
        version = ov.get("rabbitmq_version", "")
        if qtype == "quorum" and version_supports(version, "quorum_queues") is False:
            raise AdminError(f"quorum queues need RabbitMQ >= 3.8 (cluster is {version})")
        if qtype == "stream" and version_supports(version, "streams") is False:
            raise AdminError(f"streams need RabbitMQ >= 3.9 (cluster is {version})")
        if qtype != "classic" and not durable:
            raise AdminError(f"{qtype} queues must be durable")
        if qtype != "classic" and auto_delete:
            raise AdminError(f"{qtype} queues cannot be auto-delete")
        args = validate_queue_args(qtype, arguments)
        args["x-queue-type"] = qtype
        existed = await self._exists(f"/queues/{enc(vhost)}/{enc(name)}")
        await self._put(
            f"/queues/{enc(vhost)}/{enc(name)}",
            {"durable": durable, "auto_delete": auto_delete, "arguments": args},
        )
        return {
            "vhost": vhost,
            "name": name,
            "type": qtype,
            "created": not existed,
            "note": "already existed with identical settings; nothing changed" if existed else None,
        }

    async def _exists(self, path: str) -> bool:
        return await self.c.get_optional(path) is not None

    async def delete_queue(
        self, vhost: str, name: str, if_empty: bool, if_unused: bool
    ) -> dict[str, Any]:
        params = {k: "true" for k, v in (("if-empty", if_empty), ("if-unused", if_unused)) if v}
        await self.c.request("DELETE", f"/queues/{enc(vhost)}/{enc(name)}", params=params or None)
        return {"vhost": vhost, "name": name, "deleted": True}

    async def purge_queue(self, vhost: str, name: str) -> dict[str, Any]:
        q = await self.c.get(f"/queues/{enc(vhost)}/{enc(name)}")
        if q.get("type") == "stream":
            raise AdminError(
                "streams cannot be purged; use a retention policy or delete the stream"
            )
        await self.c.request("DELETE", f"/queues/{enc(vhost)}/{enc(name)}/contents")
        return {
            "vhost": vhost,
            "name": name,
            "purged": True,
            "messages_before_purge_approx": q.get("messages"),
        }

    # ---- exchanges ---------------------------------------------------------------------
    async def create_exchange(
        self,
        vhost: str,
        name: str,
        etype: str,
        durable: bool,
        auto_delete: bool,
        internal: bool,
        arguments: dict[str, Any],
    ) -> dict[str, Any]:
        if name == "" or name.startswith("amq."):
            raise AdminError("names that are empty or start with 'amq.' are reserved")
        ov = await self._overview()
        available = {e["name"] for e in ov.get("exchange_types", []) if e.get("enabled", True)}
        available = available or CORE_EXCHANGE_TYPES
        if etype not in available:
            raise AdminError(
                f"exchange type {etype!r} is not available on this cluster; "
                f"available: {sorted(available)} (plugins may be required)"
            )
        existed = await self._exists(f"/exchanges/{enc(vhost)}/{enc(name)}")
        await self._put(
            f"/exchanges/{enc(vhost)}/{enc(name)}",
            {
                "type": etype,
                "durable": durable,
                "auto_delete": auto_delete,
                "internal": internal,
                "arguments": arguments,
            },
        )
        return {"vhost": vhost, "name": name, "type": etype, "created": not existed}

    async def delete_exchange(self, vhost: str, name: str, if_unused: bool) -> dict[str, Any]:
        if name == "" or name.startswith("amq."):
            raise AdminError("built-in exchanges cannot be deleted")
        await self.c.request(
            "DELETE",
            f"/exchanges/{enc(vhost)}/{enc(name)}",
            params={"if-unused": "true"} if if_unused else None,
        )
        return {"vhost": vhost, "name": name, "deleted": True}

    # ---- bindings --------------------------------------------------------------------------
    @staticmethod
    def _bpath(vhost: str, src: str, dst: str, dtype: str) -> str:
        return f"/bindings/{enc(vhost)}/e/{enc(src)}/{'q' if dtype == 'queue' else 'e'}/{enc(dst)}"

    async def create_binding(
        self,
        vhost: str,
        source: str,
        destination: str,
        dtype: Literal["queue", "exchange"],
        routing_key: str,
        arguments: dict[str, Any],
    ) -> dict[str, Any]:
        await self.c.request(
            "POST",
            self._bpath(vhost, source, destination, dtype),
            json={"routing_key": routing_key, "arguments": arguments},
        )
        return {
            "vhost": vhost,
            "source": source,
            "destination": destination,
            "destination_type": dtype,
            "routing_key": routing_key,
            "created": True,
        }

    async def delete_binding(
        self,
        vhost: str,
        source: str,
        destination: str,
        dtype: Literal["queue", "exchange"],
        routing_key: str,
    ) -> dict[str, Any]:
        found = await self.c.get(self._bpath(vhost, source, destination, dtype))
        matches = [b for b in found if b.get("routing_key") == routing_key]
        if not matches:
            raise AdminError("no binding with that routing_key between source and destination")
        if len(matches) > 1:
            raise AdminError(
                "several bindings share that routing_key (differing arguments); "
                "refusing to guess which to delete"
            )
        props = matches[0]["properties_key"]
        await self.c.request(
            "DELETE", f"{self._bpath(vhost, source, destination, dtype)}/{enc(props)}"
        )
        return {
            "vhost": vhost,
            "source": source,
            "destination": destination,
            "routing_key": routing_key,
            "deleted": True,
        }

    # ---- vhosts -----------------------------------------------------------------------------
    async def create_vhost(
        self, name: str, description: str, default_queue_type: str | None, tags: list[str]
    ) -> dict[str, Any]:
        if default_queue_type == "stream":
            raise AdminError("streams cannot be a vhost default queue type")
        existed = await self._exists(f"/vhosts/{enc(name)}")
        body: dict[str, Any] = {"description": description, "tags": ",".join(tags)}
        if default_queue_type:
            body["default_queue_type"] = default_queue_type
        await self.c.request("PUT", f"/vhosts/{enc(name)}", json=body)
        return {"name": name, "created": not existed}

    async def delete_vhost(self, name: str) -> dict[str, Any]:
        if name == "/":
            raise AdminError("refusing to delete the default vhost '/'")
        await self.c.request("DELETE", f"/vhosts/{enc(name)}")
        return {"name": name, "deleted": True}

    # ---- policies ------------------------------------------------------------------------------
    async def set_policy(
        self,
        vhost: str,
        name: str,
        pattern: str,
        apply_to: str,
        definition: dict[str, Any],
        priority: int,
    ) -> dict[str, Any]:
        if apply_to not in POLICY_APPLY:
            raise AdminError(f"apply_to must be one of {sorted(POLICY_APPLY)}")
        if not definition:
            raise AdminError("definition must not be empty")
        existed = await self._exists(f"/policies/{enc(vhost)}/{enc(name)}")
        await self.c.request(
            "PUT",
            f"/policies/{enc(vhost)}/{enc(name)}",
            json={
                "pattern": pattern,
                "definition": definition,
                "priority": priority,
                "apply-to": apply_to,
            },
        )
        return {"vhost": vhost, "name": name, "created": not existed, "updated": existed}

    async def delete_policy(self, vhost: str, name: str) -> dict[str, Any]:
        await self.c.request("DELETE", f"/policies/{enc(vhost)}/{enc(name)}")
        return {"vhost": vhost, "name": name, "deleted": True}
