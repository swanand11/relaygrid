# ADR: Kafka Delivery-Intent Log and Recovery Replay

Status: **Approved for implementation**

## Decision

RelayGrid will use Kafka as a durable, replayable delivery-intent log while
PostgreSQL remains authoritative for delivery status, leases, retries, DLQ,
circuit breakers, and ordering eligibility.

The transactional outbox publishes a delivery-intent envelope containing the
stable `delivery_id`, event/tenant/endpoint identifiers, partition key, and
sequence number. A worker consumes the envelope, validates the corresponding
PostgreSQL row, acquires its PostgreSQL lease, performs HTTPS delivery, commits
the durable result, and only then commits the Kafka offset.

## Topics and partitioning

- `relaygrid.delivery-intents`: replayable work notifications.
- `relaygrid.delivery-results`: optional append-only audit stream.
- `relaygrid.dlq`: terminal failure/operator audit stream.

Delivery-intent records are keyed by `(tenant_id, endpoint_id, partition_key)`.
The topic partition count is configurable and must be sized for worker
parallelism. Kafka ordering is a transport aid; PostgreSQL eligibility remains
the final ordering gate.

## Recovery and safety

Offsets are committed only after a durable PostgreSQL state transition. A
worker crash therefore causes Kafka redelivery. Replayed records are safe:
the PostgreSQL lease and status checks make processing idempotent by stable
`delivery_id`. A periodic PostgreSQL recovery scan remains as a safety net for
rows whose notification was delayed or never published.

This design preserves at-least-once HTTP delivery and explicitly does not claim
exactly-once HTTP delivery. Later events for a key cannot overtake an earlier
unresolved event, while independent keys continue concurrently.

## Migration boundary

The existing `relaygrid.events` topic and outbox contract remain compatible
during migration. Producers and consumers must be deployed with versioned
envelopes and a dual-read period before retiring the current wake-up topic.
No Kafka or PostgreSQL volume reset is permitted.

## Required follow-up

Implement bounded asynchronous outbox publication, delivery-intent topic
creation, consumer-group replay handling, offset-after-commit ordering, and
reconciliation tests before claiming performance acceptance.
