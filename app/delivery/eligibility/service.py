"""Public service interface for read-only delivery eligibility decisions."""
from __future__ import annotations

from datetime import datetime
from uuid import UUID

from sqlalchemy.orm import Session

from app.delivery.eligibility.repository import (
    find_next_eligible_delivery,
    is_producer_sequence_contiguous,
    list_eligible_deliveries_by_tenant,
)
from app.models import Delivery


class DeliveryEligibilityService:
    """Evaluate whether endpoint-specific delivery rows may be attempted now.

    The service does not claim or mutate deliveries. A future worker must use
    the documented ordering-key lock protocol and re-check eligibility in its
    claim transaction.
    """

    def __init__(self, session: Session) -> None:
        self._session = session

    def next_eligible(
        self, *, now: datetime | None = None, tenant_id: UUID | None = None
    ) -> Delivery | None:
        return find_next_eligible_delivery(self._session, now=now, tenant_id=tenant_id)

    def eligible_by_tenant(
        self,
        *,
        now: datetime | None = None,
        per_tenant_limit: int | None = 1,
        tenant_id: UUID | None = None,
    ) -> dict[UUID, list[Delivery]]:
        return list_eligible_deliveries_by_tenant(
            self._session,
            now=now,
            per_tenant_limit=per_tenant_limit,
            tenant_id=tenant_id,
        )

    def is_sequence_contiguous(
        self, *, tenant_id: UUID, partition_key: str, sequence_no: int
    ) -> bool:
        return is_producer_sequence_contiguous(
            self._session,
            tenant_id=tenant_id,
            partition_key=partition_key,
            sequence_no=sequence_no,
        )
