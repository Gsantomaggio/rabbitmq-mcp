# Compatibility matrix (initial, UNVERIFIED until integration tests run)

| Component | Version / pin | Source of truth | Status |
|---|---|---|---|
| Python | >=3.12 (dev on 3.14.10) | pyproject | unit tests pass on 3.14 only so far |
| MCP Python SDK | `mcp>=2.3,<3` (2.3.0 resolved) | PyPI | FastMCP was **renamed `MCPServer`** in 2.x; used here |
| AMQP 0-9-1 | `pika` 1.5.1 (`BlockingConnection`, ADR 0004) | PyPI | live-tested on 4.4.1 |
| AMQP 1.0 | `rabbitmq-amqp-python-client==2.0.0rc1` (tag `v2.0.0-rc.1`, commit `374c239`) | PyPI / v2_main | RC; client states "tested against RabbitMQ 4.3.0"; **synchronous, no deps**; live-tested on 4.4.1 |
| Stream | `rstream` 1.1.1 | PyPI | live-tested on 4.4.1; has a super-stream key-routing bug (worked around) |
| RabbitMQ | CI matrix 4.1, 4.2 (proposed); client authors validate 4.3.0 | - | **Full suite (unit + 36 live tests) passes on 4.1.8, 4.2.9 and 4.4.1** (single node, Docker, macOS; CI also ran 4.1/4.2 on Linux); 3.x and multi-node NOT run; some AMQP 1.0 v2 features need 4.4+ (deferral, stream initial offset) |

Rows move to "verified" only when integration tests have actually run against that version.
