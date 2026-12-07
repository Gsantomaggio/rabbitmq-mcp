# Implementation plan / status
Phase 1 Foundation: DONE (config, policy, audit, metrics, extension contract+registry, server, CLI, CI, tests).
Phase 2 Core: DONE (see below). 
  - ManagementClient (httpx; GET-only bounded retries, pagination, TLS verify, error mapping)
  - 24 spec read-only tools + 7 diagnostic tools + get_server_status; capability discovery with the 4 separated views
  - Core Dockerfile target + compose `core` profile; verified container -> broker over bearer-authenticated HTTP
  - Not done / limitations: single-node broker only (cluster behaviour, partitions, leader imbalance untested live);
    version tables in capabilities.py are from memory of release history and unverified until Phase 4 docs ingestion;
    diagnostics thresholds are heuristics; `expert` Docker target arrives in Phase 4.
Phase 3 Messaging adapters + admin tools: DONE (see docs/development/known-limitations.md).
  - AMQP091Adapter (pika, 1 worker thread), AMQP10Adapter (v2 RC, thread pool), StreamProtocolAdapter (rstream, asyncio)
  - 10 messaging tools + 12 admin tools; destructive ones need allowlist + confirm=<resource> (server enforced)
  - consume_messages is classified DESTRUCTIVE (it acks => removes). Deviation from the brief's list of examples.
  - 130 tests pass incl. 36 live (broker 4.4.1). Stream adapter has a documented reconnect gap.
Phase 3 (original line): Phase 4 AI Expert. Phase 5 combined intelligence. Phase 6 hardening.
Known deviations: see ADRs; `knowledge` CLI commands are stubs that exit 2 until Phase 4.
