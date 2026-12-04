"""SQLAlchemy query builders for delivery eligibility."""
from __future__ import annotations

from datetime import datetime
from uuid import UUID

from sqlalchemy import and_, exists, func, not_, or_, select
from sqlalchemy.sql import Select

from app.delivery.eligibility.exceptions import InvalidEligibilityArgument
from app.models import Delivery, DeliveryStatus, Endpoint, Event, EventStream


def validate_aware_datetime(value: datetime) -> datetime:
    """Reject naive timestamps so comparisons always use an explicit instant."""
    if value.tzinfo is None or value.utcoffset() is None:
        raise InvalidEligibilityArgument("now must be timezone-aware")
    return value


def sequence_is_contiguous_statement(tenant_id: UUID, partition_key: str, sequence_no: int) -> Select[tuple[bool]]:
    """Return whether a producer sequence is at or below its accepted watermark."""
    return select(
        exists(
            select(1).where(
                EventStream.tenant_id == tenant_id,
                EventStream.partition_key == partition_key,
                EventStream.contiguous_sequence >= sequence_no,
            )
        )
    )


def eligible_delivery_statement(
    *,
    now: datetime,
    tenant_id: UUID | None = None,
) -> Select[Delivery]:
    """Build an eligibility query; callers may add ordering/limits for their use case."""
    validate_aware_datetime(now)
    earlier = Delivery.__table__.alias("earlier_delivery")
    earlier_unresolved = exists(
        select(1)
        .select_from(earlier)
        .where(
            earlier.c.tenant_id == Delivery.tenant_id,
            earlier.c.endpoint_id == Delivery.endpoint_id,
            earlier.c.partition_key == Delivery.partition_key,
            earlier.c.sequence_no < Delivery.sequence_no,
            earlier.c.status != DeliveryStatus.DELIVERED.value,
            not_(
                and_(
                    earlier.c.status == DeliveryStatus.DLQ.value,
                    earlier.c.operator_resolved_at.is_not(None),
                )
            ),
        )
    )
    retry_is_due = or_(
        and_(
            Delivery.status == DeliveryStatus.PENDING,
            or_(Delivery.next_attempt_at.is_(None), Delivery.next_attempt_at <= now),
        ),
        and_(
            Delivery.status == DeliveryStatus.RETRY_WAIT,
            Delivery.next_attempt_at.is_not(None),
            Delivery.next_attempt_at <= now,
        ),
    )

    event_belongs_to_tenant = exists(
        select(1).where(Event.id == Delivery.event_id, Event.tenant_id == Delivery.tenant_id)
    )
    endpoint_is_active_for_tenant = exists(
        select(1).where(
            Endpoint.id == Delivery.endpoint_id,
            Endpoint.tenant_id == Delivery.tenant_id,
            Endpoint.is_active.is_(True),
        )
    )
    producer_sequence_is_contiguous = exists(
        select(1).where(
            EventStream.tenant_id == Delivery.tenant_id,
            EventStream.partition_key == Delivery.partition_key,
            EventStream.contiguous_sequence >= Delivery.sequence_no,
        )
    )

    statement = select(Delivery).where(
        event_belongs_to_tenant,
        endpoint_is_active_for_tenant,
        producer_sequence_is_contiguous,
        retry_is_due,
        ~earlier_unresolved,
    )
    if tenant_id is not None:
        statement = statement.where(Delivery.tenant_id == tenant_id)
    return statement


def eligible_deliveries_by_tenant_statement(
    *,
    now: datetime,
    per_tenant_limit: int | None = 1,
    tenant_id: UUID | None = None,
) -> Select[Delivery]:
    """Return each tenant's oldest eligible rows, without global FIFO bias."""
    if per_tenant_limit is not None and per_tenant_limit < 1:
        raise InvalidEligibilityArgument("per_tenant_limit must be positive or None")

    eligible = eligible_delivery_statement(now=now, tenant_id=tenant_id).subquery("eligible")
    ranked = (
        select(
            eligible.c.id.label("delivery_id"),
            eligible.c.tenant_id.label("tenant_id"),
            func.row_number()
            .over(
                partition_by=eligible.c.tenant_id,
                order_by=(eligible.c.created_at, eligible.c.id),
            )
            .label("tenant_rank"),
        )
        .subquery("ranked_eligible")
    )
    statement = (
        select(Delivery)
        .join(ranked, ranked.c.delivery_id == Delivery.id)
        .order_by(ranked.c.tenant_id, ranked.c.tenant_rank)
    )
    if per_tenant_limit is not None:
        statement = statement.where(ranked.c.tenant_rank <= per_tenant_limit)
    return statement
