# rabbitmq-mcp

MCP server for RabbitMQ (**Core**) with an optional **AI Expert** extension (docs/RAG).
`AI Expert = Core + Knowledge Extension`; Core never depends on the extension.

> **Status: Phases 1-3 done (foundation, Core read-only, messaging + admin).** Implemented: config (YAML + safe env interpolation),
> server-enforced security policy, audit/metrics/logging, extension contract, stdio + Streamable HTTP
> (bearer auth), CLI (`serve`, `config validate`), 
> Management API client, 24 read-only tools, capability discovery, 7 deterministic diagnostic tools, Core Docker image.
> Phase 3 adds adapters for pika / AMQP 1.0 v2 RC / rstream, 10 messaging tools and 12 admin tools.
> **Not yet implemented:** AI Expert extension (Phase 4+). See `docs/development/known-limitations.md`.
> `knowledge` CLI commands are placeholders. Live-tested only against one single-node RabbitMQ 4.4.1.

## Mandatory clients
AMQP 0-9-1: `pika` · AMQP 1.0: `rabbitmq-amqp-python-client==2.0.0rc1` (release candidate) · Stream: `rstream`.
See `docs/development/compatibility.md`.

## Develop
```bash
uv sync
uv run pytest -m "not integration"; uv run ruff check .; uv run mypy src
uv run rabbitmq-mcp config validate --config configs/http-bearer.yaml
```
## Security defaults
Read-only; inspection/publishing/destructive off; remote HTTP requires bearer auth; payloads/secrets redacted in logs.
See `docs/adr/`.

## Run the Core (Docker)
```bash
export MCP_TOKEN=$(openssl rand -hex 24)
docker compose --profile dev up -d rabbitmq
docker compose --profile core up -d --build mcp-core     # http://127.0.0.1:8000/mcp, Authorization: Bearer $MCP_TOKEN
uv run pytest -m integration                              # live tests (need the broker)
```
