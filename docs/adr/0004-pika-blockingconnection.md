# ADR 0004: Pika `BlockingConnection` on a dedicated worker thread
Status: accepted (revisit before Pika 2.0).
Pika 1.5.1 marks `BlockingConnection` deprecated ("removed in Pika 2.0") in favour of the new thread-safe
`pika.Connection` (background IOLoop). We keep `BlockingConnection` because its publisher-confirm and
`mandatory` semantics are plain exceptions (`UnroutableError`, `NackError`), which map directly onto our
result model, and it is the long-documented API. Mitigations: all calls run on ONE worker thread (Pika
thread affinity); the connection is opened lazily and re-opened if found closed (BlockingConnection services
heartbeats only during calls); `pika>=1.3.2,<2` is pinned; the DeprecationWarning is suppressed at the single
construction site. Migration path: re-implement `AMQP091Adapter` over `pika.Connection` (callback confirms).
