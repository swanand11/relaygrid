# Direct Kafka acceptance cutover

The ingestion process no longer starts `OutboxPublisher`; no PostgreSQL outbox
claim, lease, or `published_at` update is executed by the API or worker hot
path. `app/services/outbox_publisher.py` remains available only as a controlled
legacy-drain tool during rollback and must be run explicitly against historical
rows.

The API validates/authenticates, constructs the versioned `events.v2` envelope,
publishes with `acks=all` and idempotence enabled, waits for broker
acknowledgement, and only then commits the SQL compatibility projection and
returns 202. A publication exception returns 503 and rolls back the projection.
Stable producer event IDs make ambiguous retries safe at the consumer boundary.

The next consumer cutover is intentionally separate: event consumers resolve
subscription versions from a bounded configuration cache populated by versioned
configuration events, emit deterministic intents, and commit offsets only after
intent acknowledgement. Until that consumer is enabled, legacy delivery
execution remains a migration component, not evidence of Kafka-authoritative
delivery completion.
