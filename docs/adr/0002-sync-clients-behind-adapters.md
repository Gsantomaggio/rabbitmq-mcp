# ADR 0002: Blocking protocol clients run in worker threads behind adapters
Status: accepted. `pika` (BlockingConnection) and `rabbitmq-amqp-python-client` v2 are synchronous
(the latter has internal delivery threads; one Connection is thread-safe, Publisher/Consumer should be
per-thread). Adapters own a dedicated executor / thread per connection and expose async methods, so the
MCP event loop never blocks and Pika's thread-affinity rules are respected. `rstream` is asyncio-native.
Protocol semantics (AMQP 0-9-1 ack, AMQP 1.0 settlement, stream offsets) are NOT unified.
