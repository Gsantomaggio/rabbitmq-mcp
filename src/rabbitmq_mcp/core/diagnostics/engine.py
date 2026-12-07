"""Pure diagnostic functions: dict data in -> DiagnosticReport out."""

from __future__ import annotations

from typing import Any

from .models import Confidence, DiagnosticReport, Finding, Severity

W, C, INF = Severity.WARNING, Severity.CRITICAL, Severity.INFO
HI, MED, LOW = Confidence.HIGH, Confidence.MEDIUM, Confidence.LOW

SNAPSHOT = "Single point-in-time snapshot from the management API; no history, so trends cannot be assessed."


def _ratio(used: float | None, total: float | None) -> float | None:
    if used is None or not total:
        return None
    return used / total


def _pct(r: float) -> str:
    return f"{r * 100:.1f}%"


# ------------------------------------------------------------------ resource pressure
def detect_resource_pressure(nodes: list[dict[str, Any]]) -> DiagnosticReport:
    findings: list[Finding] = []
    evidence: dict[str, Any] = {}
    for n in nodes:
        name = n.get("name", "?")
        if not n.get("running", True):
            findings.append(
                Finding(
                    id="node-not-running",
                    title=f"Node {name} not running",
                    severity=C,
                    confidence=HI,
                    observations=[f"{name}: running=false"],
                    investigation_steps=["Check node logs and orchestrator state."],
                )
            )
            continue
        checks = [
            ("memory", n.get("mem_used"), n.get("mem_limit"), "mem_alarm"),
            ("file descriptors", n.get("fd_used"), n.get("fd_total"), None),
            ("sockets", n.get("sockets_used"), n.get("sockets_total"), None),
            ("erlang processes", n.get("proc_used"), n.get("proc_total"), None),
        ]
        evidence[name] = {}
        for label, used, total, alarm_key in checks:
            r = _ratio(used, total)
            if r is None:
                continue
            evidence[name][label] = {"used": used, "limit": total, "ratio": round(r, 3)}
            alarm = bool(alarm_key and n.get(alarm_key))
            if alarm or r >= 0.9:
                sev, conf = C, HI if alarm else MED
            elif r >= 0.75:
                sev, conf = W, MED
            else:
                continue
            findings.append(
                Finding(
                    id=f"{label.replace(' ', '-')}-pressure",
                    title=f"{name}: {label} at {_pct(r)} of limit",
                    severity=sev,
                    confidence=conf,
                    observations=[
                        f"{label}: {used} / {total}" + (" (alarm active)" if alarm else "")
                    ],
                    possible_causes=[
                        "Large backlog held in memory"
                        if label == "memory"
                        else "Many connections/channels/queues relative to configured limits"
                    ],
                    investigation_steps=[
                        "Inspect top queues by memory and connection counts.",
                        "Compare with configured limits before changing them.",
                    ],
                )
            )
        free, limit = n.get("disk_free"), n.get("disk_free_limit")
        if free is not None and limit:
            evidence.setdefault(name, {})["disk"] = {"free": free, "limit": limit}
            if n.get("disk_free_alarm") or free < limit:
                findings.append(
                    Finding(
                        id="disk-alarm",
                        title=f"{name}: free disk below limit",
                        severity=C,
                        confidence=HI,
                        observations=[f"disk_free={free}, disk_free_limit={limit}"],
                        possible_causes=[
                            "Persistent messages accumulating",
                            "Other data on the volume",
                        ],
                        investigation_steps=[
                            "Free or extend the volume; publishers are blocked while alarmed."
                        ],
                    )
                )
            elif free < limit * 2:
                findings.append(
                    Finding(
                        id="disk-low",
                        title=f"{name}: free disk within 2x of limit",
                        severity=W,
                        confidence=MED,
                        observations=[f"disk_free={free}, limit={limit}"],
                        investigation_steps=["Plan capacity before the alarm triggers."],
                    )
                )
    return DiagnosticReport(
        subject="resource pressure",
        findings=findings,
        evidence=evidence,
        limitations=[SNAPSHOT, "Disk/memory limits come from node configuration."],
    )


# ------------------------------------------------------------------- cluster health
def diagnose_cluster_health(
    health: dict[str, Any], nodes: list[dict[str, Any]], overview: dict[str, Any]
) -> DiagnosticReport:
    findings: list[Finding] = []
    for check, res in health.items():
        st = res.get("status") if isinstance(res, dict) else None
        if st == "failed":
            findings.append(
                Finding(
                    id=f"health-{check}",
                    title=f"Health check '{check}' failed",
                    severity=C,
                    confidence=HI,
                    observations=[f"{check}: {res}"],
                    investigation_steps=[
                        "Read the failure reason, then inspect the affected node(s)."
                    ],
                )
            )
    for n in nodes:
        if n.get("partitions"):
            findings.append(
                Finding(
                    id="partition",
                    title=f"Network partition reported on {n['name']}",
                    severity=C,
                    confidence=HI,
                    observations=[f"partitions={n['partitions']}"],
                    possible_causes=["Network disruption between nodes"],
                    investigation_steps=[
                        "Verify inter-node connectivity; check partition handling strategy."
                    ],
                )
            )
    findings += detect_resource_pressure(nodes).findings
    totals = overview.get("object_totals", {})
    return DiagnosticReport(
        subject="cluster health",
        findings=findings
        or [
            Finding(
                id="healthy",
                title="No problems detected by the checks performed",
                severity=INF,
                confidence=MED,
                observations=[f"{len(nodes)} node(s) examined"],
            )
        ],
        evidence={
            "health_checks": health,
            "nodes": [n.get("name") for n in nodes],
            "object_totals": totals,
            "rabbitmq_version": overview.get("rabbitmq_version"),
        },
        limitations=[SNAPSHOT, "Absence of findings is not proof of health."],
    )


# -------------------------------------------------------------------- queue backlog
def diagnose_queue_backlog(q: dict[str, Any]) -> DiagnosticReport:
    ready, unacked = q.get("messages_ready") or 0, q.get("messages_unacknowledged") or 0
    consumers = q.get("consumers") or 0
    ms = q.get("message_stats", {})
    pub = (ms.get("publish_details") or {}).get("rate")
    deliver = (ms.get("deliver_get_details") or {}).get("rate")
    ack = (ms.get("ack_details") or {}).get("rate")
    evidence = {
        "type": q.get("type"),
        "state": q.get("state"),
        "messages_ready": ready,
        "messages_unacknowledged": unacked,
        "consumers": consumers,
        "publish_rate": pub,
        "deliver_rate": deliver,
        "ack_rate": ack,
    }
    f: list[Finding] = []
    if q.get("state") not in (None, "running"):
        f.append(
            Finding(
                id="queue-state",
                title=f"Queue state is '{q.get('state')}'",
                severity=C,
                confidence=HI,
                observations=[f"state={q.get('state')}"],
                investigation_steps=["Check the queue's node/leader and node logs."],
            )
        )
    if ready > 0 and consumers == 0:
        f.append(
            Finding(
                id="no-consumers",
                title="Messages waiting and no consumers attached",
                severity=W if ready < 10_000 else C,
                confidence=HI,
                observations=[f"messages_ready={ready}", "consumers=0"],
                possible_causes=[
                    "Consumer application down or not yet started",
                    "Consumers subscribed to a different queue/vhost",
                    "Consumers failing authentication or permission checks",
                ],
                investigation_steps=[
                    "Check consumer service health.",
                    "list_consumers for this vhost.",
                    "Check recent connection errors in broker logs.",
                ],
            )
        )
    if unacked > 0 and unacked >= max(ready, 1) * 2 and unacked >= 100:
        f.append(
            Finding(
                id="high-unacked",
                title="Many unacknowledged messages",
                severity=W,
                confidence=MED,
                observations=[f"unacked={unacked}, ready={ready}, consumers={consumers}"],
                possible_causes=[
                    "Slow or stuck consumers",
                    "Prefetch too high for processing speed",
                    "Consumers not acknowledging (bug, or auto-ack off by mistake)",
                ],
                investigation_steps=[
                    "Inspect consumer prefetch and ack mode (diagnose_consumer_health)."
                ],
            )
        )
    if (
        ready > 0
        and consumers > 0
        and pub is not None
        and deliver is not None
        and pub > deliver * 1.2
        and pub > 0
    ):
        f.append(
            Finding(
                id="inflow-exceeds-outflow",
                title="Publish rate exceeds delivery rate right now",
                severity=W,
                confidence=MED,
                observations=[f"publish_rate={pub}/s, deliver_rate={deliver}/s, ready={ready}"],
                possible_causes=["Consumers too slow or too few", "Downstream dependency latency"],
                investigation_steps=[
                    "Compare over several samples; this is one instantaneous reading."
                ],
            )
        )
    if ready > 0 and not f:
        f.append(
            Finding(
                id="backlog-present",
                title="Backlog present but no fault pattern matched",
                severity=INF,
                confidence=LOW,
                observations=[f"messages_ready={ready}, consumers={consumers}"],
                possible_causes=["Normal burst being drained"],
                investigation_steps=["Re-sample shortly."],
            )
        )
    return DiagnosticReport(
        subject=f"queue {q.get('vhost')}/{q.get('name')}",
        findings=f,
        evidence=evidence,
        limitations=[
            SNAPSHOT,
            "Rates are sampled by the management plugin and may be absent "
            "(rates_mode) or lag actual traffic.",
        ],
    )


# --------------------------------------------------------------- consumer health
def diagnose_consumer_health(
    consumers: list[dict[str, Any]], queues: list[dict[str, Any]]
) -> DiagnosticReport:
    f: list[Finding] = []
    by_q: dict[tuple[str, str], list[dict[str, Any]]] = {}
    for c in consumers:
        qd = c.get("queue", {})
        by_q.setdefault((qd.get("vhost", ""), qd.get("name", "")), []).append(c)
    for c in consumers:
        qn = c.get("queue", {}).get("name")
        if c.get("ack_required") and c.get("prefetch_count") == 0:
            f.append(
                Finding(
                    id="unlimited-prefetch",
                    title=f"Consumer on {qn} has unlimited prefetch",
                    severity=W,
                    confidence=HI,
                    observations=[
                        f"consumer_tag={c.get('consumer_tag')}, prefetch_count=0, ack_required=true"
                    ],
                    possible_causes=["Default QoS never set; one consumer can hoard the backlog"],
                    investigation_steps=["Set a bounded prefetch in the consumer application."],
                )
            )
        if not c.get("ack_required"):
            f.append(
                Finding(
                    id="auto-ack",
                    title=f"Consumer on {qn} uses automatic acknowledgement",
                    severity=INF,
                    confidence=HI,
                    observations=[f"ack_required=false on {c.get('consumer_tag')}"],
                    possible_causes=["Intentional at-most-once delivery"],
                    investigation_steps=["Confirm message loss on consumer crash is acceptable."],
                )
            )
    for q in queues:
        key = (q.get("vhost", ""), q.get("name", ""))
        n = len(by_q.get(key, []))
        if (q.get("messages_ready") or 0) > 0 and n == 0 and not q.get("exclusive"):
            f.append(
                Finding(
                    id="queue-without-consumers",
                    title=f"Queue {q['name']} has messages but no consumers",
                    severity=W,
                    confidence=HI,
                    observations=[f"ready={q['messages_ready']}, consumers=0"],
                    investigation_steps=["Check whether the consuming service is running."],
                )
            )
        util = q.get("consumer_utilisation")
        if (
            isinstance(util, (int, float))
            and q.get("type") == "classic"
            and util < 0.5
            and n > 0
            and (q.get("messages_ready") or 0) > 0
        ):
            f.append(
                Finding(
                    id="low-consumer-utilisation",
                    title=f"Queue {q['name']}: consumers idle while messages wait",
                    severity=W,
                    confidence=MED,
                    observations=[f"consumer_utilisation={util:.2f}"],
                    possible_causes=[
                        "Prefetch too low for network latency",
                        "Consumers blocked on slow downstream",
                    ],
                    investigation_steps=["Review prefetch vs. latency."],
                )
            )
    return DiagnosticReport(
        subject="consumer health",
        findings=f,
        evidence={"consumers_examined": len(consumers), "queues_examined": len(queues)},
        limitations=[
            SNAPSHOT,
            "consumer_utilisation is only reported for classic queues.",
            "Stream and AMQP 1.0 consumers may expose fewer fields.",
        ],
    )


# ---------------------------------------------------------- unroutable-message risks
def detect_unroutable_message_risks(
    exchanges: list[dict[str, Any]], bindings: list[dict[str, Any]]
) -> DiagnosticReport:
    f: list[Finding] = []
    sources = {(b.get("vhost"), b.get("source")) for b in bindings}
    for e in exchanges:
        name = e.get("name", "")
        if name == "" or name.startswith("amq.") or e.get("internal"):
            continue
        ms = e.get("message_stats", {})
        dropped = ms.get("drop_unroutable") or 0
        bound = (e.get("vhost"), name) in sources
        has_ae = bool((e.get("arguments") or {}).get("alternate-exchange"))
        if dropped:
            f.append(
                Finding(
                    id="unroutable-dropped",
                    title=f"Exchange {name} has dropped unroutable messages",
                    severity=W,
                    confidence=HI,
                    observations=[f"drop_unroutable={dropped}"],
                    possible_causes=["Routing key / binding mismatch", "Consumer queue deleted"],
                    investigation_steps=[
                        "Compare publisher routing keys with bindings (list_bindings)."
                    ],
                )
            )
        elif not bound and not has_ae:
            f.append(
                Finding(
                    id="exchange-no-bindings",
                    title=f"Exchange {name} has no bindings and no alternate-exchange",
                    severity=W,
                    confidence=MED,
                    observations=[f"vhost={e.get('vhost')}, type={e.get('type')}, bindings=0"],
                    possible_causes=[
                        "Unused exchange",
                        "Queues not yet declared by consumers",
                        "Messages published here are silently dropped unless publishers use mandatory",
                    ],
                    investigation_steps=[
                        "Confirm publishers use mandatory/confirms or add an alternate exchange."
                    ],
                )
            )
    return DiagnosticReport(
        subject="unroutable message risks",
        findings=f,
        evidence={"exchanges_examined": len(exchanges), "bindings_examined": len(bindings)},
        limitations=[
            SNAPSHOT,
            "Cannot see publishers' use of the mandatory flag.",
            "drop_unroutable counters appear only after the exchange has seen traffic.",
        ],
    )


# ------------------------------------------------------------ queue configuration
def analyze_queue_configuration(
    queues: list[dict[str, Any]], default_queue_type: str | None = None
) -> DiagnosticReport:
    f: list[Finding] = []
    for q in queues:
        name, qtype, args = q.get("name"), q.get("type") or "classic", q.get("arguments") or {}
        durable, auto_del, excl = q.get("durable"), q.get("auto_delete"), q.get("exclusive")
        if (
            qtype == "classic"
            and durable
            and not (
                args.get("x-max-length")
                or args.get("x-max-length-bytes")
                or args.get("x-message-ttl")
            )
        ):
            f.append(
                Finding(
                    id="classic-unbounded",
                    title=f"Classic queue {name} has no length/TTL limit",
                    severity=INF,
                    confidence=MED,
                    observations=[f"type=classic, args={sorted(args)}"],
                    possible_causes=["Unbounded growth if consumers stop"],
                    investigation_steps=["Consider max-length/TTL (also settable by policy)."],
                )
            )
        if not durable and not excl and not auto_del and qtype != "stream":
            f.append(
                Finding(
                    id="transient-queue",
                    title=f"Queue {name} is non-durable",
                    severity=W,
                    confidence=HI,
                    observations=["durable=false, exclusive=false, auto_delete=false"],
                    possible_causes=["Transient queue lost on broker restart"],
                    investigation_steps=["Confirm loss on restart is acceptable."],
                )
            )
        if qtype == "quorum":
            members = q.get("members") or []
            if members and len(members) % 2 == 0:
                f.append(
                    Finding(
                        id="quorum-even-members",
                        title=f"Quorum queue {name} has an even member count",
                        severity=W,
                        confidence=HI,
                        observations=[f"members={members}"],
                        possible_causes=[
                            "Even member counts tolerate no more failures than one fewer"
                        ],
                        investigation_steps=["Use an odd replica count (commonly 3 or 5)."],
                    )
                )
            if len(members) == 1:
                f.append(
                    Finding(
                        id="quorum-single-member",
                        title=f"Quorum queue {name} has a single replica",
                        severity=W,
                        confidence=HI,
                        observations=[f"members={members}"],
                        possible_causes=["Single-node cluster or replicas not grown"],
                        investigation_steps=["Add replicas if the cluster has more nodes."],
                    )
                )
        if "x-queue-mode" in args and qtype == "classic":
            f.append(
                Finding(
                    id="legacy-queue-mode",
                    title=f"Queue {name} sets x-queue-mode",
                    severity=INF,
                    confidence=MED,
                    observations=[f"x-queue-mode={args['x-queue-mode']}"],
                    investigation_steps=[
                        "Check current docs for whether this argument still has effect "
                        "on your RabbitMQ version."
                    ],
                )
            )
    return DiagnosticReport(
        subject="queue configuration",
        findings=f,
        evidence={"queues_examined": len(queues), "default_queue_type": default_queue_type},
        limitations=[
            "Version-specific recommendations require documentation (AI Expert extension).",
            "Policies/operator policies may change effective settings; effective values are "
            "reported where the API exposes them.",
        ],
    )


# ------------------------------------------------------------------- topology
def analyze_cluster_topology(
    nodes: list[dict[str, Any]], queues: list[dict[str, Any]], vhosts: list[dict[str, Any]]
) -> DiagnosticReport:
    f: list[Finding] = []
    n = len(nodes)
    if n == 2:
        f.append(
            Finding(
                id="two-node-cluster",
                title="Two-node cluster",
                severity=W,
                confidence=HI,
                observations=["2 nodes"],
                possible_causes=[
                    "Raft-based features (quorum queues/streams, Khepri) need a majority; "
                    "with 2 nodes losing either one loses the majority"
                ],
                investigation_steps=["Prefer 3 or more nodes for Raft-based features."],
            )
        )
    elif n % 2 == 0 and n > 2:
        f.append(
            Finding(
                id="even-nodes",
                title=f"{n} nodes (even)",
                severity=INF,
                confidence=MED,
                observations=[f"{n} nodes"],
                possible_causes=["Even sizes add no failure tolerance over n-1"],
            )
        )
    leaders: dict[str, int] = {}
    for q in queues:
        if q.get("leader"):
            leaders[q["leader"]] = leaders.get(q["leader"], 0) + 1
    total = sum(leaders.values())
    if n > 1 and total >= 10:
        top = max(leaders.values())
        if top / total > 0.7:
            node = max(leaders, key=lambda k: leaders[k])
            f.append(
                Finding(
                    id="leader-imbalance",
                    title=f"{top}/{total} queue leaders on {node}",
                    severity=W,
                    confidence=MED,
                    observations=[f"leaders per node: {leaders}"],
                    possible_causes=["Leader locator strategy / restart history"],
                    investigation_steps=[
                        "Consider rebalancing leaders (rabbitmq-queues rebalance)."
                    ],
                )
            )
    if any(
        not v.get("cluster_state") or "running" not in set((v.get("cluster_state") or {}).values())
        for v in vhosts
        if "cluster_state" in v
    ):
        f.append(
            Finding(
                id="vhost-not-running",
                title="A vhost is not running on any node",
                severity=C,
                confidence=HI,
                observations=["see vhost cluster_state"],
            )
        )
    by_type: dict[str, int] = {}
    for q in queues:
        by_type[q.get("type") or "classic"] = by_type.get(q.get("type") or "classic", 0) + 1
    return DiagnosticReport(
        subject="cluster topology",
        findings=f,
        evidence={
            "nodes": n,
            "vhosts": len(vhosts),
            "queues_by_type": by_type,
            "leaders_per_node": leaders,
        },
        limitations=[
            SNAPSHOT,
            "Leader info is only reported for replicated queue types.",
            "Queue sample may be truncated to the configured limit.",
        ],
    )
