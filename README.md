# rabbitmq-mcp

MCP server for RabbitMQ (**Core**) with an optional **AI Expert** extension (docs/RAG).
`AI Expert = Core + Knowledge Extension`; Core never depends on the extension.

> **Status: Phase 1 (foundation) only.** Implemented: config (YAML + safe env interpolation),
> server-enforced security policy, audit/metrics/logging, extension contract, stdio + Streamable HTTP
> (bearer auth), CLI (`serve`, `config validate`), one tool (`get_server_status`).
> **Not yet implemented:** Management API tools, protocol adapters, diagnostics, AI Expert.
> `knowledge` CLI commands are placeholders. Nothing here has been tested against a live RabbitMQ.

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
