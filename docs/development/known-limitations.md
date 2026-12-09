# Known limitations and library findings (Phase 3)

Everything below was **observed against RabbitMQ 4.4.1 (single node, Erlang 29.1.3)** unless noted.

## Library findings
| Library | Finding | Handling |
|---|---|---|
| rstream 1.1.1 | `SuperStreamProducer(routing=RouteType.Key)` caches the first route (`DefaultSuperstreamMetadata.routes`) and sends every later message to the same partition. | Key routing resolved with `client.route()` and published to the partition via a plain `Producer`; regression test `test_super_stream_lifecycle_and_key_routing`. Hash routing uses the library path (tested: same key -> same partition, keys spread). |
| rstream 1.1.1 | No stream-stats call; `send_wait` returns a client publishing id, not an offset. Default consumer decoder returns raw bytes. | `get_stream_offsets` *observes* first/last offsets by short reads; results label publishing ids; `amqp_decoder` passed explicitly with raw fallback. |
| rabbitmq-amqp-python-client 2.0.0rc1 | RC. `Header(priority=None)` fails to encode. No `py.typed`. | Only set fields are passed; mypy override. Whole RC surface confined to `adapters/amqp10/adapter.py`. |
| pika 1.5.1 | `BlockingConnection` deprecated (removed in 2.0). | ADR 0004; pinned `<2`. |
| RabbitMQ mgmt API | `DELETE /queues/{v}/{q}/contents` returns **406** if `Accept: application/json` is sent. | No Accept header sent; regression test. |
| RabbitMQ 4.1.8 + AMQP 1.0 client | A consumer attached with `initial_credits(2)` **received 5 unsettled messages** (4.2.9 and 4.4.1 did not in our tests). Link credit is not a reliable bound. | `settle_split` settles only the first N and **always requeues the surplus**, even in consume mode (otherwise messages the caller never saw would be removed). Unit + live regression tests. Surplus requeues are state-affecting too (`first_acquirer=false`). |
| RabbitMQ mgmt API | Stats for a new queue are absent for a few seconds. | `get_queue_stats.stats_available=false`. |

## Observed inspection semantics (why inspection is "state-affecting")
* AMQP 0-9-1 (`basic_get` + `nack requeue`): the second look shows `redelivered=true`; order preserved on a classic queue with no other consumers.
* AMQP 1.0 (`requeue()` = release): `first_acquirer` flips true -> false; `delivery_count` stays 0.
* Not measured: effect on quorum delivery limits, ordering with competing consumers, queue statistics. Tool text says "can"; it is not a measured guarantee.

## Not done / not verified
* TLS for AMQP 0-9-1, AMQP 1.0, Stream and Management (code paths written, **never exercised**).
* Multi-node clusters, other RabbitMQ versions, Windows/Linux (tested on macOS + Docker only).
* AMQP 1.0 stream-queue consumption (filters/offsets) - use the Stream tools instead.
* Per-protocol least-privilege credentials are configurable (separate users per protocol) but not tested.
* Adapter auto-reconnect: Pika/AMQP 1.0 reconnect lazily on next call; Stream producer is not recreated after a connection loss mid-session (it is rebuilt only at process restart) - **TODO**.
* Rate limiting is per-server-process, not per-client.

# Phase 4 (AI Expert)
Verified by unit tests only (local dir ingest, mocked HTTP crawl, in-process server). **Not run:** a real crawl of rabbitmq.com, and no live test with the optional backends.
* `QdrantStore` and `SentenceTransformerEmbedder` are written against the libraries' documented APIs but **have never been executed** (PyPI was unreachable when this was built). Treat as untested.
* Default `hash` embedder is lexical (feature hashing): matches shared words, not synonyms. Its relevance was only checked on a 3-page fixture; `min_score` (0.05) is an untuned guess.
* The crawler is a simple BFS: no robots.txt handling, no rate limiting, no incremental updates (`update` == full re-ingest per source). Point it at a docs mirror or local checkout for large runs.
* `LocalStore` loads the whole index in memory and scans linearly; fine for thousands of chunks, not for much more.
* Changing embedder/dimensions makes the old index unusable (reported as `stale_reason`; re-ingest).
* `pyproject.toml` dropped the unused `beautifulsoup4` extra (stdlib parser used); `uv.lock` was not regenerated — run `uv lock`.
* Version tables in `capabilities.py` still unverified against ingested docs.
