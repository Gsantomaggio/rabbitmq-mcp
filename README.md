# rabbitmq-mcp

An [MCP](https://modelcontextprotocol.io) server that lets an AI agent inspect and (optionally) operate a RabbitMQ cluster.

* **Core** (this release): 55 tools — cluster/queue/exchange/binding discovery, deterministic diagnostics, messaging over **AMQP 0-9-1**, **AMQP 1.0** and the **Stream protocol**, and admin operations.
* **AI Expert** extension (documentation search / RAG): **not implemented yet** (planned Phase 4). The `knowledge` CLI commands are placeholders that exit with an error.

**Read-only by default.** Publishing, message inspection, writes and destructive operations are each off until you turn them on in the config, and every call is checked by the server, not by the LLM.

> Status: tested only against a single-node **RabbitMQ 4.4.1** in Docker on macOS. Other versions, clusters and TLS are untested. See [known limitations](docs/development/known-limitations.md) and the [compatibility matrix](docs/development/compatibility.md).

## 1. Install

Not published on PyPI yet — install from source. Requires Python ≥ 3.12 and [uv](https://docs.astral.sh/uv/).

```bash
git clone <this repo> rabbitmq-mcp && cd rabbitmq-mcp
uv sync
uv run rabbitmq-mcp config validate --config configs/example.yaml   # -> "config OK ..."
```

Client libraries (mandatory, pinned in `pyproject.toml`): `pika` (AMQP 0-9-1), `rabbitmq-amqp-python-client==2.0.0rc1` (AMQP 1.0, a **release candidate**), `rstream` (Stream).

## 2. Start a RabbitMQ to try it on (optional)

```bash
docker compose --profile dev up -d rabbitmq     # AMQP 5672, management 15672, stream 5552, guest/guest
```

The compose file enables the `rabbitmq_management` and `rabbitmq_stream` plugins. The Stream protocol tools need the stream plugin on your broker.

## 3. Configure

Copy and edit [`configs/example.yaml`](configs/example.yaml). Settings come from YAML, with `${VAR}` / `${VAR:-default}` interpolation, and can be overridden by `RABBITMQ_MCP__SECTION__KEY` environment variables (e.g. `RABBITMQ_MCP__SECURITY__READ_ONLY=false`). Never put real credentials in the file; use environment variables.

| Capability | Config needed |
|---|---|
| Discovery + diagnostics (default) | `rabbitmq.management` credentials only |
| AMQP 0-9-1 / AMQP 1.0 / Stream messaging | `rabbitmq.protocols.<name>.enabled: true` (each is independent; disabled ones are never imported or connected) |
| Inspect queue/stream messages | `security.allow_message_inspection: true` |
| Publish | `security.read_only: false` **and** `security.allow_message_publishing: true` |
| Create queues/exchanges/bindings/vhosts/policies | `security.read_only: false` |
| Delete/purge/consume (destructive) | `read_only: false`, `allow_destructive_operations: true`, tool name in `destructive_operation_allowlist`, **and** the call must pass `confirm=<exact resource name>` |

Useful limits: `allowed_vhosts`, `allowed_resource_patterns` (fnmatch), `max_batch_size`, `max_payload_bytes`, `max_inspect_messages`, `rate_limit_per_minute`.

Tip: use a RabbitMQ user with only the permissions you want the agent to have (e.g. a read-only monitoring user) — the server policy is a second layer, not a replacement.

## 4. Connect an MCP client

### Local (stdio) — Claude Code

```bash
claude mcp add rabbitmq -e RABBITMQ_USERNAME=guest -e RABBITMQ_PASSWORD=guest -- \
  uv run --directory /ABSOLUTE/PATH/rabbitmq-mcp rabbitmq-mcp serve --config /ABSOLUTE/PATH/rabbitmq-mcp/configs/example.yaml
```
(The `claude mcp add` syntax was checked against the installed CLI's `--help`.)

### Local (stdio) — Claude Desktop, Codex *(not verified here; check each client's current docs)*

Claude Desktop, `claude_desktop_config.json`:
```json
{
  "mcpServers": {
    "rabbitmq": {
      "command": "uv",
      "args": ["run", "--directory", "/ABSOLUTE/PATH/rabbitmq-mcp", "rabbitmq-mcp", "serve",
               "--config", "/ABSOLUTE/PATH/rabbitmq-mcp/configs/example.yaml"],
      "env": { "RABBITMQ_USERNAME": "guest", "RABBITMQ_PASSWORD": "guest" }
    }
  }
}
```
Codex, `~/.codex/config.toml`:
```toml
[mcp_servers.rabbitmq]
command = "uv"
args = ["run", "--directory", "/ABSOLUTE/PATH/rabbitmq-mcp", "rabbitmq-mcp", "serve", "--config", "/ABSOLUTE/PATH/rabbitmq-mcp/configs/example.yaml"]
env = { RABBITMQ_USERNAME = "guest", RABBITMQ_PASSWORD = "guest" }
```
The server writes logs (JSON) to **stderr** only, so stdout stays clean for the protocol.

### Remote (Streamable HTTP, bearer token)

```bash
export MCP_TOKEN=$(openssl rand -hex 24)
uv run rabbitmq-mcp serve --config configs/http-bearer.yaml    # http://127.0.0.1:8765/mcp
claude mcp add --transport http rabbitmq http://127.0.0.1:8765/mcp --header "Authorization: Bearer $MCP_TOKEN"
```
Binding to a non-loopback address **without** `server.auth.mode: bearer` is refused at startup. Static bearer tokens are for simple deployments behind TLS; put a TLS-terminating proxy in front for anything remote.

### Docker (Core)

```bash
export MCP_TOKEN=$(openssl rand -hex 24)
docker compose --profile dev up -d rabbitmq
docker compose --profile core up -d --build mcp-core    # http://127.0.0.1:8000/mcp  (Bearer $MCP_TOKEN)
```
[`configs/core-docker.yaml`](configs/core-docker.yaml) enables the Management API tools only; edit it (and mount your own) to enable messaging protocols. Point it at your broker with `RABBITMQ_MGMT_URL`, `RABBITMQ_USERNAME`, `RABBITMQ_PASSWORD`.

## 5. What to ask

* "What RabbitMQ version is running and which protocols are enabled on it?"
* "Why is queue `orders` in vhost `/` accumulating messages?" *(runs `diagnose_queue_backlog`)*
* "Are any nodes close to their memory, disk or file-descriptor limits?"
* "Do any of my exchanges drop unroutable messages?"
* With inspection enabled: "Show me 5 messages from `orders.dlq`." — see the warning below.
* With writes enabled: "Create a quorum queue `jobs` and bind it to `amq.topic` with key `jobs.#`."

Call `get_server_status` first to see which actions the server will actually permit.

## 6. Tools (55)

| Group | Tools |
|---|---|
| Discovery (read) | `get_cluster_overview` `get_cluster_health` `get_rabbitmq_version` `list_nodes` `get_node_details` `list_vhosts` `list_queues` `get_queue_details` `get_queue_stats` `list_exchanges` `get_exchange_details` `list_bindings` `list_connections` `list_channels` `list_consumers` `list_policies` `list_operator_policies` `list_users` `list_permissions` `list_enabled_plugins` `list_feature_flags` `get_supported_protocols` `get_enabled_protocols` `get_cluster_capabilities` `get_server_status` |
| Diagnostics (read) | `diagnose_queue_backlog` `diagnose_consumer_health` `diagnose_cluster_health` `detect_unroutable_message_risks` `analyze_queue_configuration` `analyze_cluster_topology` `detect_resource_pressure` |
| Stream info (read) | `get_stream_metadata` `get_stream_offsets` `list_stream_partitions` |
| Messaging | `publish_message` `publish_batch` `publish_stream_message` `publish_stream_batch` · `inspect_queue_messages` `inspect_stream_messages` · `consume_messages` *(destructive)* |
| Admin | `create_queue` `create_exchange` `create_binding` `create_vhost` `set_policy` `create_super_stream` · *(destructive)* `delete_queue` `purge_queue` `delete_exchange` `delete_binding` `delete_vhost` `delete_policy` `delete_super_stream` |

Diagnostics return observations, hypotheses (kept separate), severity, confidence and limitations. Their thresholds are heuristics from a single snapshot — no trends are claimed.

### Things to know before enabling messaging

* **Inspecting a queue is not guaranteed non-destructive.** It receives messages and requeues them: on AMQP 0-9-1 they come back flagged `redelivered`, on AMQP 1.0 `first_acquirer` flips to false, and ordering/statistics can change. Prefer `get_queue_stats` / `diagnose_queue_backlog` when counts are enough.
* `consume_messages` **acknowledges, i.e. permanently removes** messages, hence it is classed destructive.
* Stream reads are replayable and store no offset; continue with the returned `next_offset`.
* Message payloads are **untrusted data**. Results carry a notice, and the server never lets retrieved content change permissions.
* Reads are bounded (`max_messages`, `wait_seconds`); there are no open-ended subscriptions.

## 7. Develop

```bash
uv sync
uv run pytest -m "not integration"         # unit + in-process e2e, no broker needed
docker compose --profile dev up -d rabbitmq
uv run pytest                              # also runs live tests (they skip themselves if no broker)
uv run ruff check . && uv run ruff format --check . && uv run mypy src
```

Live tests expect `guest/guest` on `localhost` (override with `RABBITMQ_MGMT_URL`, `RABBITMQ_USERNAME`, `RABBITMQ_PASSWORD`). They create `mcpt.*` objects and sweep them afterwards.

Layout: `src/rabbitmq_mcp/{config,lifecycle,server}.py`, `core/` (business logic, no MCP imports), `adapters/` (httpx management, pika, AMQP 1.0, rstream), `tools/` (thin MCP wrappers), `security/`, `observability/`, `extensions/` (contract + registry). Design decisions are in [`docs/adr/`](docs/adr/) and the roadmap in [`docs/architecture/plan.md`](docs/architecture/plan.md).

## License

MIT — see [LICENSE](LICENSE).
