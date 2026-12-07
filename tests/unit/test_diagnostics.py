from rabbitmq_mcp.core.diagnostics import engine as e
from rabbitmq_mcp.core.diagnostics.models import Severity

GB = 10**9


def node(**kw):
    base = {
        "name": "rabbit@a",
        "running": True,
        "mem_used": 1 * GB,
        "mem_limit": 10 * GB,
        "fd_used": 10,
        "fd_total": 1000,
        "disk_free": 100 * GB,
        "disk_free_limit": 50_000_000,
    }
    return {**base, **kw}


def ids(rep):
    return {f.id for f in rep.findings}


def test_pressure_healthy_node_has_no_findings():
    assert e.detect_resource_pressure([node()]).findings == []


def test_memory_alarm_is_critical_high_confidence():
    f = e.detect_resource_pressure([node(mem_alarm=True, mem_used=9 * GB)]).findings[0]
    assert f.severity is Severity.CRITICAL and f.confidence == "high"


def test_fd_warning_band():
    f = e.detect_resource_pressure([node(fd_used=800)]).findings
    assert [x.severity for x in f] == [Severity.WARNING]


def test_disk_below_limit_critical_and_near_limit_warning():
    assert "disk-alarm" in ids(
        e.detect_resource_pressure([node(disk_free=10, disk_free_alarm=True)])
    )
    near = e.detect_resource_pressure([node(disk_free=70_000_000)])
    assert ids(near) == {"disk-low"}


def test_not_running_node():
    assert "node-not-running" in ids(e.detect_resource_pressure([node(running=False)]))


def test_cluster_health_failed_check_and_partition():
    r = e.diagnose_cluster_health(
        {"alarms": {"status": "failed", "reason": "x"}}, [node(partitions=["rabbit@b"])], {}
    )
    assert {"health-alarms", "partition"} <= ids(r) and r.worst is Severity.CRITICAL


def test_cluster_health_clean_says_so_without_overclaiming():
    r = e.diagnose_cluster_health(
        {"alarms": {"status": "ok"}}, [node()], {"rabbitmq_version": "4.4.1"}
    )
    assert ids(r) == {"healthy"} and "not proof" in r.limitations[-1]


def q(**kw):
    return {"name": "q", "vhost": "/", "type": "classic", "state": "running", **kw}


def test_backlog_no_consumers_is_a_hypothesis_laden_finding():
    r = e.diagnose_queue_backlog(q(messages_ready=50, consumers=0))
    f = next(x for x in r.findings if x.id == "no-consumers")
    assert f.observations and f.possible_causes and f.confidence == "high"
    assert any("trend" in line for line in r.limitations)


def test_backlog_high_unacked():
    r = e.diagnose_queue_backlog(q(messages_ready=10, messages_unacknowledged=500, consumers=2))
    assert "high-unacked" in ids(r)


def test_backlog_inflow_exceeds_outflow_uses_rates():
    stats = {"publish_details": {"rate": 100.0}, "deliver_get_details": {"rate": 10.0}}
    r = e.diagnose_queue_backlog(q(messages_ready=10, consumers=1, message_stats=stats))
    assert "inflow-exceeds-outflow" in ids(r)


def test_backlog_empty_queue_has_no_findings():
    assert e.diagnose_queue_backlog(q(messages_ready=0, consumers=1)).findings == []


def test_backlog_handles_missing_stats_without_crashing():
    assert e.diagnose_queue_backlog({"name": "n", "vhost": "/"}).findings == []


def test_consumer_health_unlimited_prefetch_and_autoack():
    cons = [
        {
            "queue": {"name": "a", "vhost": "/"},
            "ack_required": True,
            "prefetch_count": 0,
            "consumer_tag": "t1",
        },
        {"queue": {"name": "a", "vhost": "/"}, "ack_required": False, "consumer_tag": "t2"},
    ]
    assert {"unlimited-prefetch", "auto-ack"} <= ids(e.diagnose_consumer_health(cons, []))


def test_consumer_health_queue_with_messages_and_no_consumers():
    r = e.diagnose_consumer_health([], [q(name="orders", messages_ready=3)])
    assert "queue-without-consumers" in ids(r)


def test_unroutable_flags_dropped_and_unbound_but_skips_builtin_and_alt_exchange():
    ex = [
        {"name": "dropped", "vhost": "/", "message_stats": {"drop_unroutable": 4}},
        {"name": "orphan", "vhost": "/", "type": "direct"},
        {"name": "has_ae", "vhost": "/", "arguments": {"alternate-exchange": "ae"}},
        {"name": "amq.direct", "vhost": "/"},
        {"name": "", "vhost": "/"},
        {"name": "bound", "vhost": "/"},
    ]
    r = e.detect_unroutable_message_risks(ex, [{"vhost": "/", "source": "bound"}])
    titles = " ".join(f.title for f in r.findings)
    assert "dropped" in titles and "orphan" in titles
    assert "has_ae" not in titles and "amq." not in titles and "bound" not in titles


def test_queue_config_findings():
    qs = [
        q(name="t", durable=False),
        q(name="u", durable=True),
        q(name="qq", type="quorum", durable=True, members=["a", "b"]),
        q(name="q1", type="quorum", durable=True, members=["a"]),
    ]
    r = e.analyze_queue_configuration(qs, "classic")
    assert {
        "transient-queue",
        "classic-unbounded",
        "quorum-even-members",
        "quorum-single-member",
    } <= ids(r)


def test_queue_config_bounded_classic_is_quiet():
    r = e.analyze_queue_configuration([q(durable=True, arguments={"x-max-length": 10})])
    assert r.findings == []


def test_topology_two_nodes_and_leader_imbalance():
    qs = [q(name=str(i), leader="rabbit@a") for i in range(10)]
    r = e.analyze_cluster_topology([node(name="rabbit@a"), node(name="rabbit@b")], qs, [])
    assert {"two-node-cluster", "leader-imbalance"} <= ids(r)


def test_topology_three_nodes_balanced_is_quiet():
    qs = [q(name=str(i), leader=f"rabbit@{'abc'[i % 3]}") for i in range(12)]
    nodes = [node(name=f"rabbit@{c}") for c in "abc"]
    assert e.analyze_cluster_topology(nodes, qs, []).findings == []
