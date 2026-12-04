"""Thin synchronous SQLAlchemy repository over the shared PostgreSQL tables."""
from __future__ import annotations

from collections import defaultdict
from datetime import UTC, datetime
from uuid import UUID

from sqlalchemy import select
from sqlalchemy.orm import Session

from app.delivery.eligibility.queries import (
    eligible_deliveries_by_tenant_statement,
    eligible_delivery_statement,
    sequence_is_contiguous_statement,
    validate_aware_datetime,
)
from app.models import Delivery


def is_producer_sequence_contiguous(
    session: Session,
    *,
    tenant_id: UUID,
    partition_key: str,
    sequence_no: int,
) -> bool:
    if sequence_no < 1:
        return False
    return bool(
        session.scalar(sequence_is_contiguous_statement(tenant_id, partition_key, sequence_no))
    )


def find_next_eligible_delivery(
    session: Session,
    *,
    now: datetime | None = None,
    tenant_id: UUID | None = None,
) -> Delivery | None:
    """Return one deterministic candidate; this is not a fair scheduler or a claim."""
    instant = validate_aware_datetime(now or datetime.now(UTC))
    statement = eligible_delivery_statement(now=instant, tenant_id=tenant_id).order_by(
        Delivery.created_at, Delivery.id
    ).limit(1)
    return session.scalar(statement)


def list_eligible_deliveries_by_tenant(
    session: Session,
    *,
    now: datetime | None = None,
    per_tenant_limit: int | None = 1,
    tenant_id: UUID | None = None,
) -> dict[UUID, list[Delivery]]:
    """Return candidates grouped by tenant, with an optional independent tenant cap."""
    instant = validate_aware_datetime(now or datetime.now(UTC))
    statement = eligible_deliveries_by_tenant_statement(
        now=instant,
        per_tenant_limit=per_tenant_limit,
        tenant_id=tenant_id,
    )
    grouped: dict[UUID, list[Delivery]] = defaultdict(list)
    for delivery in session.scalars(statement):
        grouped[delivery.tenant_id].append(delivery)
    return dict(grouped)
