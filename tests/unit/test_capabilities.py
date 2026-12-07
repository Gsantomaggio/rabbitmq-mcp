from rabbitmq_mcp.core.services import capabilities as caps


def test_parse_version():
    assert caps.parse_version("4.4.1") == (4, 4, 1)
    assert caps.parse_version("3.13") == (3, 13, 0)
    assert caps.parse_version("garbage") == (0, 0, 0)


def test_version_support_table():
    assert caps.version_supports("3.8.9", "stream") is False
    assert caps.version_supports("3.9.0", "stream") is True
    assert caps.version_supports("3.10.0", "super_streams") is False
    assert caps.version_supports("4.0.1", "amqp10_core") is True
    assert caps.version_supports("", "stream") is None  # unknown version -> unknown, not False


def overview(version, protos):
    return {
        "rabbitmq_version": version,
        "listeners": [{"protocol": p, "port": 1000 + i} for i, p in enumerate(protos)],
    }


def test_enabled_4x_amqp10_follows_amqp_listener():
    r = caps.enabled_on_cluster(overview("4.1.0", ["amqp", "stream"]), set(), [])
    assert r["enabled"]["amqp091"] and r["enabled"]["amqp10"] and r["enabled"]["stream"]
    assert not r["enabled"]["mqtt"]


def test_enabled_3x_amqp10_needs_plugin():
    o = overview("3.13.0", ["amqp"])
    assert caps.enabled_on_cluster(o, set(), [])["enabled"]["amqp10"] is False
    assert caps.enabled_on_cluster(o, {"rabbitmq_amqp1_0"}, [])["enabled"]["amqp10"] is True


def test_tls_listener_counts_as_protocol():
    assert caps.enabled_on_cluster(overview("4.0.0", ["amqp/ssl"]), set(), [])["enabled"]["amqp091"]


def test_client_adapters_report_installed_libs():
    a = caps.client_adapters({"amqp091": True})
    assert a["amqp091"]["library"] == "pika" and a["amqp091"]["installed_version"]
    assert a["amqp091"]["configured_enabled"] is True
    assert a["amqp10"]["library"] == "rabbitmq-amqp-python-client"
    assert a["stream"]["library"] == "rstream"
    assert a["mqtt"]["library"] is None
