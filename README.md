# RabbitMQ MCP server. 

Project is still work in progress. 

An [MCP](https://modelcontextprotocol.io) server that lets an AI agent inspect and (optionally) operate a RabbitMQ cluster.

Read-only by default. Publishing, writes and destructive operations stay off until you enable them in the config.

## 1. Install the code

Requires Python ≥ 3.12 and [uv](https://docs.astral.sh/uv/).

```bash
git clone <this repo> rabbitmq-mcp && cd rabbitmq-mcp
uv sync
uv run rabbitmq-mcp config validate --config configs/example.yaml   # -> "config OK ..."
```

Need a broker to try it on?

```bash
docker compose --profile dev up -d rabbitmq    # AMQP 5672, management 15672, stream 5552, guest/guest
```

Connect it to Claude Code (use absolute paths):

```bash
claude mcp add rabbitmq -e RABBITMQ_USERNAME=guest -e RABBITMQ_PASSWORD=guest -- \
  uv run --directory /ABSOLUTE/PATH/rabbitmq-mcp rabbitmq-mcp serve --config /ABSOLUTE/PATH/rabbitmq-mcp/configs/example.yaml
```

### Configure with a config file

Replace `/ABSOLUTE/PATH` with the path where you cloned the repo.

**Claude (JSON).** Claude Code reads a `.mcp.json` file in your project root. Claude Desktop uses `claude_desktop_config.json` and the same format:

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

**Codex (TOML, not JSON).** Codex doesn't use a JSON file. Its config is `~/.codex/config.toml`:

```toml
[mcp_servers.rabbitmq]
command = "uv"
args = ["run", "--directory", "/ABSOLUTE/PATH/rabbitmq-mcp", "rabbitmq-mcp", "serve", "--config", "/ABSOLUTE/PATH/rabbitmq-mcp/configs/example.yaml"]
env = { RABBITMQ_USERNAME = "guest", RABBITMQ_PASSWORD = "guest" }
```

Restart the client after editing. These two snippets are not tested here, so check each client's current docs if one doesn't load.

### Permissions

Permissions are set in the `security:` section of [`configs/example.yaml`](configs/example.yaml). For example, publishing needs `read_only: false` and `allow_message_publishing: true`.

## 2. Install the AI Expert

The AI Expert is an optional extension that searches the RabbitMQ documentation. It is **retrieval only**: the server returns passages with source URLs and your agent writes the answer.

Enable it in your config, then build the index:

```yaml
extensions:
  ai_expert:
    enabled: true
    sources: ["https://www.rabbitmq.com/docs"]   # http(s) URLs (bounded crawl) or local directories
    # embedder: sentence-transformers   # semantic search; needs `uv sync --extra expert`
    # store: qdrant                     # needs the extra; default "local" is a JSON file in data_dir
```

```bash
uv run rabbitmq-mcp knowledge ingest --config configs/example.yaml   # or: --source ./some/docs
uv run rabbitmq-mcp knowledge status --config configs/example.yaml
```

Tools added: `search_rabbitmq_docs`, `get_knowledge_status`. With the default `hash` embedder, search is lexical and needs no model download; `sentence-transformers` gives semantic matching. See [known limitations](docs/development/known-limitations.md).

## License

MIT — see [LICENSE](LICENSE).
