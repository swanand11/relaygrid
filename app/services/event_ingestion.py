import uuid
from uuid import UUID, uuid5
from time import perf_counter
from dataclasses import dataclass
from datetime import UTC, datetime

from sqlalchemy import select, text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session
from prometheus_client import Histogram

from app.auth.schemas import TenantContext
from app.models.shared import Delivery, DeliveryStatus, Event, Outbox
from app.schemas.shared import ProducerEventRequest
from app.services.subscription_resolution import resolve_subscribed_endpoints
from app.delivery.kafka_authority.contracts import stable_delivery_id

subscription_resolution_duration = Histogram(
    "relaygrid_subscription_resolution_duration_seconds",
    "Subscription resolution duration",
)
delivery_row_creation_duration = Histogram(
    "relaygrid_delivery_row_creation_duration_seconds",
    "Delivery row construction duration",
)


@dataclass(frozen=True)
class IngestResult:
    event: Event
    duplicate: bool
    deliveries: tuple[Delivery, ...] = ()


class EventConflict(Exception):
    """Producer event ID or stream sequence conflicts with accepted data."""


IDEMPOTENCY_NAMESPACE = UUID("d6f0e1d2-7d38-4b2b-9d2b-3a4f8a9cf201")


def ingest_event(db: Session, tenant: TenantContext, request: ProducerEventRequest,
                 *, idempotency_key: str | None = None) -> IngestResult:
    """Persist event and contiguous watermark atomically.

    PostgreSQL's stream upsert serializes all requests for a (tenant, key),
    including first writers. The event uniqueness constraints arbitrate
    producer-ID races; the transaction is rolled back before conflict lookup.
    """
    occurred_at = request.occurred_at or datetime.now(UTC)
    event_id = uuid5(IDEMPOTENCY_NAMESPACE, f"{tenant.tenant_id}:{idempotency_key}") if idempotency_key else uuid.uuid4()
    event = Event(
        id=event_id, tenant_id=tenant.tenant_id,
        producer_event_id=request.event_id if idempotency_key is None else idempotency_key, partition_key=request.order_id,
        sequence_no=request.sequence, event_type=request.event_type,
        payload=request.payload, occurred_at=occurred_at,
    )
    try:
        # Authentication may already have started the request-scoped session's
        # transaction. Use a savepoint in that case; the API commits the outer
        # transaction before returning success. Standalone callers own commit.
        owns_transaction = not db.in_transaction()
        transaction = db.begin() if owns_transaction else db.begin_nested()
        with transaction:
            # INSERT..ON CONFLICT obtains/locks the stream row even on concurrent
            # initial requests. The cursor itself advances only after event insert.
            db.execute(text("""
                INSERT INTO event_streams (tenant_id, partition_key, contiguous_sequence)
                VALUES (:tenant_id, :partition_key, 0)
                ON CONFLICT (tenant_id, partition_key) DO UPDATE
                SET contiguous_sequence = event_streams.contiguous_sequence
            """), {"tenant_id": tenant.tenant_id, "partition_key": request.order_id})
            db.add(event)
            db.flush()
            db.execute(text("""
                WITH RECURSIVE contiguous(n) AS (
                    SELECT es.contiguous_sequence FROM event_streams es
                    WHERE es.tenant_id = :tenant_id AND es.partition_key = :partition_key
                    UNION ALL
                    SELECT contiguous.n + 1 FROM contiguous
                    JOIN events e ON e.tenant_id = :tenant_id
                      AND e.partition_key = :partition_key
                      AND e.sequence_no = contiguous.n + 1
                )
                UPDATE event_streams
                SET contiguous_sequence = (SELECT MAX(n) FROM contiguous)
                WHERE tenant_id = :tenant_id AND partition_key = :partition_key
            """), {"tenant_id": tenant.tenant_id, "partition_key": request.order_id})
            stage_started = perf_counter()
            endpoints = resolve_subscribed_endpoints(db, tenant, request.event_type)
            subscription_resolution_duration.observe(perf_counter() - stage_started)
            stage_started = perf_counter()
            deliveries = [Delivery(
                # The delivery identity is part of the Kafka contract. Keep
                # the PostgreSQL projection on the same deterministic ID so
                # API acknowledgements, retries, receipts, and reconciliation
                # all refer to one logical delivery.
                id=stable_delivery_id(event.id, endpoint.id), tenant_id=tenant.tenant_id, event_id=event.id,
                endpoint_id=endpoint.id, partition_key=request.order_id,
                sequence_no=request.sequence, status=DeliveryStatus.PENDING,
                attempt_count=0, next_attempt_at=None,
            ) for endpoint in endpoints]
            delivery_row_creation_duration.observe(perf_counter() - stage_started)
            db.add_all(deliveries)
            db.add(Outbox(
                id=uuid.uuid4(), tenant_id=tenant.tenant_id,
                event_id=event.id, message_type="EVENT_ACCEPTED",
            ))
        return IngestResult(event=event, duplicate=False, deliveries=tuple(deliveries))
    except IntegrityError:
        db.rollback()
        existing_id = db.scalar(select(Event).where(
            Event.tenant_id == tenant.tenant_id,
            Event.producer_event_id == (idempotency_key or request.event_id),
        ))
        if existing_id is not None:
            if (existing_id.partition_key == request.order_id
                    and existing_id.sequence_no == request.sequence
                    and existing_id.event_type == request.event_type
                    and existing_id.payload == request.payload):
                return IngestResult(event=existing_id, duplicate=True)
            raise EventConflict("producer event ID conflicts with an accepted event") from None
        raise EventConflict("sequence number is already accepted") from None
