"""Direct accepted-event publication; no PostgreSQL outbox polling."""
from __future__ import annotations

import os
from functools import lru_cache
from datetime import UTC, datetime
from uuid import UUID

from app.delivery.kafka_authority.contracts import EventEnvelope, TOPICS, kafka_key
from app.delivery.kafka_authority.producer import create_authoritative_producer, publish_durable
from app.models.shared import Event


class EventPublicationUnavailable(RuntimeError):
    """Kafka did not durably acknowledge the accepted event."""


@lru_cache(maxsize=1)
def _producer():
    return create_authoritative_producer()


def publish_event(event: Event, *, correlation_id: str | None = None) -> None:
    # KafkaProducer is thread-safe; reuse one bounded producer per API process
    # instead of creating a broker connection for every accepted event.
    producer = _producer()
    envelope = EventEnvelope(
        event_id=event.id,
        producer_event_id=event.producer_event_id,
        tenant_id=event.tenant_id,
        partition_key=event.partition_key,
        sequence_no=event.sequence_no,
        event_type=event.event_type,
        payload=event.payload,
        occurred_at=event.occurred_at,
        accepted_at=event.accepted_at or datetime.now(UTC),
        correlation_id=correlation_id or str(event.id),
    )
    try:
        publish_durable(
            producer,
            os.getenv("KAFKA_EVENTS_TOPIC", TOPICS["events"]),
            kafka_key(event.tenant_id, event.partition_key),
            envelope.to_dict(),
            timeout=float(os.getenv("KAFKA_PUBLISH_TIMEOUT_SECONDS", "30")),
        )
    except Exception as exc:
        raise EventPublicationUnavailable("Kafka did not acknowledge event publication") from exc
