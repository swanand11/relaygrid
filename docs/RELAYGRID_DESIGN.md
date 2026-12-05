# RelayGrid Kafka-Native Delivery Design

## Purpose and assumptions

RelayGrid accepts tenant events and delivers them to every active subscribed HTTPS endpoint. Kafka is authoritative for accepted event flow, delivery intents, worker coordination, retries, completion, and DLQ transitions. PostgreSQL remains a queryable compatibility projection and configuration source for the administrative publisher, not the delivery hot-path scheduler.

The system provides at-least-once HTTP delivery. Exactly-once remote side effects are impossible to guarantee across a worker crash after an HTTP response; receivers must deduplicate by stable `delivery_id`. Events have a tenant, `order_id`/partition key, sequence number, event type, and payload. Sequence numbers begin at 1 for each tenant/order stream.

## Component diagram

```text
Producer
   |
   v
API/Auth -- durable Kafka publish --> relaygrid.events.v2
   |                                      |
   | compatibility projection             v
   +--> PostgreSQL              Fan-out + configuration cache
                                          |
                                          v
                              relaygrid.delivery-intents.v2
                                          |
                              Kafka consumer group: workers
                                          |
                         weighted deficit + ordering gate
                           /          |             \
                          v           v              v
                      HTTPS A      HTTPS B       HTTPS ...
                          |           |              |
                 results/state  retries/429       DLQ after retries
```

Multiple worker instances share the delivery consumer group; Kafka partitions provide ownership and rebalancing. Tenant fairness is applied over ready work, while the ordering gate blocks only one tenant/order/endpoint stream.

## Data model and identity

- `EventEnvelope`: `event_id`, producer event ID, tenant ID, partition key, sequence, event type, payload, timestamps, and correlation ID.
- `DeliveryIntent`: one per `(event_id, endpoint_id)`, with deterministic `delivery_id = UUIDv5(event_id, endpoint_id)`, ordering key, attempt, endpoint configuration version, and payload.
- `DeliveryState`: immutable transitions such as `PROCESSING`, `RETRY_WAIT`, `DELIVERED`, and `DLQ`.
- `DeliveryResult`: HTTP status, response time, attempt, outcome, and retry timing.
- `EndpointConfig`: tenant mapping, endpoint URL, subscribed event types, rate limit, circuit policy, retry policy, and signing-key references.

The Kafka configuration topic materializes tenant-to-endpoint mappings in each worker. API acknowledgements and PostgreSQL delivery projections use the same deterministic delivery ID as Kafka, allowing receipt reconciliation without UUID translation.

## Consistency and ordering

The API publishes the canonical event to Kafka with broker acknowledgement and idempotent producer settings before returning acceptance. Fan-out publishes every endpoint intent and commits the source event offset only after all intent sends are acknowledged. A worker commits a delivery offset only after HTTP success, durable retry publication, or durable DLQ publication.

The ordering gate requires the exact next sequence for each `(tenant, order_id, endpoint)`. A retry is removed from active scheduling without becoming terminal; when its retry intent returns, it keeps its place at the head of that stream. A delivered or DLQ delivery advances the stream. Other streams remain eligible for weighted deficit scheduling.

## Failure handling

- **Kafka unavailable:** API returns temporary unavailability rather than claiming acceptance; uncommitted consumer offsets are retried.
- **Configuration cache cold or stale:** fan-out does not acknowledge the event while cache bootstrap is incomplete; versioned stale updates are rejected.
- **Worker crash/rebalance:** source offsets remain uncommitted until durable outcome publication; the next group member reprocesses the stable intent.
- **HTTP timeout/network failure:** exponential backoff with jitter produces a durable retry intent.
- **HTTP 429:** `Retry-After` is parsed and the retry dispatcher waits until the due timestamp.
- **Endpoint rate limit/circuit open:** work is deferred without allowing unrelated tenant/order streams to starve.
- **Repeated failure:** after the initial attempt plus four retries, a stable-ID DLQ record is published.
- **Ambiguous HTTP completion:** a retry may repeat the same delivery ID; endpoint deduplication is required.

## Intentionally left out

RelayGrid does not claim exactly-once HTTP effects, distributed transactions spanning Kafka/PostgreSQL/HTTP, or a universal rollback for a remote endpoint. Historical legacy rows are not rewritten automatically. The browser dashboard is operational telemetry, not an authoritative audit ledger; Kafka topics and reconciliation tooling are authoritative. Automated control-plane publication of every PostgreSQL configuration change, full rolling-restart certification, and a fully materialized per-order browser timeline remain separate production-hardening work.
