"""Protocol / capability discovery.

Four deliberately separate questions:

1. ``supported_protocols_general``  - what RabbitMQ can speak at all (static knowledge).
2. ``supported_by_version``         - what the *installed version* supports.
3. ``enabled_on_cluster``           - listeners/plugins actually active (live data).
4. ``client_adapters``              - what THIS MCP server can use as a client (installed libs).

The static tables below encode RabbitMQ release history I am confident of; each row is
"verify against docs" in the AI Expert (Phase 4) rather than treated as authoritative.
"""

from __future__ import annotations

import importlib.metadata as md
import re
from typing import Any

# name -> (display, plugin (None = core), min_version_core_or_plugin_note)
GENERAL_PROTOCOLS: dict[str, dict[str, Any]] = {
    "amqp091": {"name": "AMQP 0-9-1", "plugin": None, "listener": "amqp"},
    "amqp10": {
        "name": "AMQP 1.0",
        "plugin": "rabbitmq_amqp1_0 (plugin before 4.0; core from 4.0)",
        "listener": "amqp",
    },
    "stream": {
        "name": "RabbitMQ Stream Protocol",
        "plugin": "rabbitmq_stream",
        "listener": "stream",
    },
    "mqtt": {"name": "MQTT", "plugin": "rabbitmq_mqtt", "listener": "mqtt"},
    "stomp": {"name": "STOMP", "plugin": "rabbitmq_stomp", "listener": "stomp"},
    "http_websocket": {
        "name": "STOMP/MQTT over WebSocket",
        "plugin": "rabbitmq_web_stomp / rabbitmq_web_mqtt",
        "listener": None,
    },
}

# Minimum RabbitMQ version where a capability exists (major, minor).
MIN_VERSION: dict[str, tuple[int, int]] = {
    "amqp091": (0, 0),
    "amqp10": (3, 8),  # via plugin; core since 4.0
    "stream": (3, 9),
    "mqtt": (0, 0),
    "stomp": (0, 0),
    "http_websocket": (3, 0),
    "quorum_queues": (3, 8),
    "streams": (3, 9),
    "super_streams": (3, 11),
    "mqtt5": (3, 13),
    "amqp10_core": (4, 0),
    "khepri_metadata_store": (4, 0),  # opt-in feature flag in 4.x
}

CLIENT_LIBS = {
    "amqp091": "pika",
    "amqp10": "rabbitmq-amqp-python-client",
    "stream": "rstream",
}


def parse_version(v: str) -> tuple[int, int, int]:
    m = re.match(r"(\d+)\.(\d+)(?:\.(\d+))?", v or "")
    if not m:
        return (0, 0, 0)
    return (int(m[1]), int(m[2]), int(m[3] or 0))


def version_supports(version: str, capability: str) -> bool | None:
    need = MIN_VERSION.get(capability)
    pv = parse_version(version)
    if need is None or pv == (0, 0, 0):
        return None  # unknown
    return pv[:2] >= need


def client_adapters(enabled: dict[str, bool] | None = None) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for key, dist in CLIENT_LIBS.items():
        try:
            installed: str | None = md.version(dist)
        except md.PackageNotFoundError:
            installed = None
        out[key] = {
            "library": dist,
            "installed_version": installed,
            "configured_enabled": (enabled or {}).get(key),
        }
    out["mqtt"] = out["stomp"] = {
        "library": None,
        "note": "no messaging adapter (documentation only)",
    }
    return out


def supported_protocols_general() -> dict[str, Any]:
    return {k: dict(v) for k, v in GENERAL_PROTOCOLS.items()}


def supported_by_version(version: str) -> dict[str, Any]:
    keys = list(GENERAL_PROTOCOLS) + [
        "quorum_queues",
        "streams",
        "super_streams",
        "mqtt5",
        "amqp10_core",
        "khepri_metadata_store",
    ]
    return {k: version_supports(version, k) for k in keys}


def enabled_on_cluster(
    overview: dict[str, Any], enabled_plugins: set[str], feature_flags: list[dict[str, Any]] | None
) -> dict[str, Any]:
    listeners = overview.get("listeners") or []
    active = sorted({str(listener.get("protocol")) for listener in listeners})
    ports: dict[str, list[int]] = {}
    for listener in listeners:
        ports.setdefault(str(listener.get("protocol")), []).append(listener.get("port"))
    base = {p.split("/")[0] for p in active}
    version = overview.get("rabbitmq_version", "")
    flags = {f["name"]: f.get("state") for f in (feature_flags or [])}
    amqp = "amqp" in base
    if parse_version(version)[0] >= 4:
        amqp10: bool | None = amqp  # core in 4.x: shares the AMQP listener
        amqp10_basis = "RabbitMQ >= 4.0 serves AMQP 1.0 on the AMQP listener"
    else:
        amqp10 = amqp and "rabbitmq_amqp1_0" in enabled_plugins
        amqp10_basis = "plugin rabbitmq_amqp1_0 enabled + AMQP listener"
    return {
        "listener_protocols": active,
        "listener_ports": ports,
        "enabled": {
            "amqp091": amqp,
            "amqp10": amqp10,
            "stream": "stream" in base,
            "mqtt": "mqtt" in base,
            "stomp": "stomp" in base,
        },
        "basis": {
            "amqp10": amqp10_basis,
            "others": "presence of a listener for the protocol in /api/overview",
        },
        "feature_flags_seen": len(flags),
        "limitations": [
            "Listeners are reported as seen by the management plugin; a protocol "
            "may be reachable only on some nodes."
        ],
    }
