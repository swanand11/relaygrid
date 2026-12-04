"""Atomic delivery claims and lease lifecycle operations for PostgreSQL."""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Callable
from uuid import UUID, uuid4

from sqlalchemy import Text, cast, func, literal, select, update
from sqlalchemy.orm import Session

from app.delivery.eligibility.queries import eligible_delivery_statement
from app.delivery.eligibility.service import DeliveryEligibilityService
from app.delivery.leases.exceptions import ClaimLost, InvalidLeaseConfiguration
from app.models import Delivery, DeliveryStatus


@dataclass(frozen=True, slots=True)
class DeliveryClaim:
    """Fenced owner handle returned for one processing delivery."""

    delivery_id: UUID
    tenant_id: UUID
    partition_key: str
    endpoint_id: UUID
    worker_id: str
    claim_token: UUID
    lease_until: datetime

    @property
    def owner_key(self) -> str:
        """The persisted owner value; claim token changes on every reassignment."""
        return f"{self.worker_id}:{self.claim_token.hex}"


@dataclass(frozen=True, slots=True)
class RecoveredLease:
    delivery_id: UUID
    prior_lease_until: datetime


class LeaseManager:
    """Claim eligible work and enforce database-time, token-checked lease changes.

    `locked_by` stores `worker_id:claim_token`. The worker id stays stable for
    observability while the fresh UUID claim token fences stale process copies.
    """

    def __init__(
        self,
        session_factory: Callable[[], Session],
        *,
        lease_seconds: float = 30.0,
        max_candidate_scan: int = 32,
        recovery_batch_size: int = 100,
    ) -> None:
        if lease_seconds <= 0:
            raise InvalidLeaseConfiguration("lease_seconds must be positive")
        if max_candidate_scan < 1:
            raise InvalidLeaseConfiguration("max_candidate_scan must be positive")
        if recovery_batch_size < 1:
            raise InvalidLeaseConfiguration("recovery_batch_size must be positive")
        self._session_factory = session_factory
        self.lease_seconds = lease_seconds
        self.max_candidate_scan = max_candidate_scan
        self.recovery_batch_size = recovery_batch_size

    @staticmethod
    def _validate_worker_id(worker_id: str) -> None:
        if not worker_id or len(worker_id) > 200:
            raise InvalidLeaseConfiguration("worker_id must contain 1 to 200 characters")

    @staticmethod
    def _db_now(session: Session) -> datetime:
        now = session.scalar(select(func.clock_timestamp()))
        if now is None:
            raise RuntimeError("database clock returned no timestamp")
        return now

    @staticmethod
    def _ordering_lock_statement(delivery: Delivery):
        # Hash JSONB's canonical tuple representation to avoid delimiter ambiguity.
        identity = func.jsonb_build_array(
            delivery.tenant_id, delivery.partition_key, delivery.endpoint_id
        )
        identity_text = cast(identity, Text)
        lock_key = func.hashtextextended(identity_text, literal(0))
        return select(func.pg_try_advisory_xact_lock(lock_key))

    @staticmethod
    def lock_ordering_identity(
        session: Session,
        *,
        tenant_id: UUID,
        partition_key: str,
        endpoint_id: UUID,
    ) -> None:
        """Take the same transaction lock used by claims before state transitions."""
        identity = func.jsonb_build_array(tenant_id, partition_key, endpoint_id)
        lock_key = func.hashtextextended(cast(identity, Text), literal(0))
        session.scalar(select(func.pg_advisory_xact_lock(lock_key)))

    def claim_candidate(self, delivery_id: UUID, *, worker_id: str) -> DeliveryClaim | None:
        """Try one candidate; return None if it stopped being eligible or its key is locked."""
        self._validate_worker_id(worker_id)
        with self._session_factory() as session:
            with session.begin():
                candidate = session.get(Delivery, delivery_id)
                if candidate is None:
                    return None
                tenant_id = candidate.tenant_id
                partition_key = candidate.partition_key
                endpoint_id = candidate.endpoint_id
                locked = session.scalar(self._ordering_lock_statement(candidate))
                if not locked:
                    return None

                now = self._db_now(session)
                eligible = session.scalar(
                    eligible_delivery_statement(now=now, tenant_id=tenant_id)
                    .where(
                        Delivery.id == delivery_id,
                        Delivery.partition_key == partition_key,
                        Delivery.endpoint_id == endpoint_id,
                    )
                    .with_for_update(of=Delivery)
                )
                if eligible is None:
                    return None

                claim_token = uuid4()
                owner_key = f"{worker_id}:{claim_token.hex}"
                claimed = session.execute(
                    update(Delivery)
                    .where(Delivery.id == delivery_id)
                    .values(
                        status=DeliveryStatus.PROCESSING,
                        locked_by=owner_key,
                        lease_until=func.clock_timestamp()
                        + literal(timedelta(seconds=self.lease_seconds)),
                        updated_at=func.clock_timestamp(),
                    )
                    .returning(Delivery.lease_until)
                ).one_or_none()
                if claimed is None:
                    return None
                return DeliveryClaim(
                    delivery_id=delivery_id,
                    tenant_id=tenant_id,
                    partition_key=partition_key,
                    endpoint_id=endpoint_id,
                    worker_id=worker_id,
                    claim_token=claim_token,
                    lease_until=claimed.lease_until,
                )

    def claim_next(self, *, worker_id: str) -> DeliveryClaim | None:
        """Claim one eligible row, boundedly skipping candidates invalidated by races."""
        self._validate_worker_id(worker_id)
        attempted: set[UUID] = set()
        for _ in range(self.max_candidate_scan):
            with self._session_factory() as session:
                now = self._db_now(session)
                candidate: Delivery | None
                if not attempted:
                    candidate = DeliveryEligibilityService(session).next_eligible(now=now)
                else:
                    candidate = session.scalar(
                        eligible_delivery_statement(now=now)
                        .where(Delivery.id.not_in(attempted))
                        .order_by(Delivery.created_at, Delivery.id)
                        .limit(1)
                    )
                candidate_id = candidate.id if candidate is not None else None
            if candidate_id is None:
                return None
            attempted.add(candidate_id)
            claim = self.claim_candidate(candidate_id, worker_id=worker_id)
            if claim is not None:
                return claim
        return None

    def renew(self, claim: DeliveryClaim, *, lease_seconds: float | None = None) -> DeliveryClaim:
        duration = self.lease_seconds if lease_seconds is None else lease_seconds
        if duration <= 0:
            raise InvalidLeaseConfiguration("lease_seconds must be positive")
        with self._session_factory() as session:
            with session.begin():
                lease_until = session.scalar(
                    update(Delivery)
                    .where(
                        Delivery.id == claim.delivery_id,
                        Delivery.status == DeliveryStatus.PROCESSING,
                        Delivery.locked_by == claim.owner_key,
                        Delivery.lease_until > func.clock_timestamp(),
                    )
                    .values(
                        lease_until=func.clock_timestamp() + literal(timedelta(seconds=duration)),
                        updated_at=func.clock_timestamp(),
                    )
                    .returning(Delivery.lease_until)
                )
                if lease_until is None:
                    raise ClaimLost(f"claim for delivery {claim.delivery_id} is no longer current")
                return DeliveryClaim(
                    delivery_id=claim.delivery_id,
                    tenant_id=claim.tenant_id,
                    partition_key=claim.partition_key,
                    endpoint_id=claim.endpoint_id,
                    worker_id=claim.worker_id,
                    claim_token=claim.claim_token,
                    lease_until=lease_until,
                )

    def release_unstarted(self, claim: DeliveryClaim) -> None:
        """Return work to PENDING only when the executor has not begun the request."""
        with self._session_factory() as session:
            with session.begin():
                released = session.scalar(
                    update(Delivery)
                    .where(
                        Delivery.id == claim.delivery_id,
                        Delivery.status == DeliveryStatus.PROCESSING,
                        Delivery.locked_by == claim.owner_key,
                        Delivery.lease_until > func.clock_timestamp(),
                    )
                    .values(
                        status=DeliveryStatus.PENDING,
                        next_attempt_at=None,
                        locked_by=None,
                        lease_until=None,
                        updated_at=func.clock_timestamp(),
                    )
                    .returning(Delivery.id)
                )
                if released is None:
                    raise ClaimLost(f"claim for delivery {claim.delivery_id} is no longer current")

    def require_owned(self, session: Session, claim: DeliveryClaim) -> Delivery:
        """Lock and return a live owned row inside the caller's result transaction."""
        if not session.in_transaction():
            raise ValueError("require_owned must be called inside a transaction")
        delivery = session.scalar(
            select(Delivery)
            .where(
                Delivery.id == claim.delivery_id,
                Delivery.status == DeliveryStatus.PROCESSING,
                Delivery.locked_by == claim.owner_key,
                Delivery.lease_until > func.clock_timestamp(),
            )
            .with_for_update(of=Delivery)
        )
        if delivery is None:
            raise ClaimLost(f"claim for delivery {claim.delivery_id} is no longer current")
        return delivery

    def finish_claim(
        self,
        session: Session,
        claim: DeliveryClaim,
        *,
        status: DeliveryStatus,
        next_attempt_at: datetime | None = None,
        dlq_reason: str | None = None,
    ) -> Delivery:
        """Fence and release a claim as one Component 2 state transition.

        Callers include related state changes in their surrounding transaction.
        This is the supported path for updating lease columns after completion.
        """
        if status not in (DeliveryStatus.RETRY_WAIT, DeliveryStatus.DLQ, DeliveryStatus.DELIVERED):
            raise ValueError("finish_claim only supports RETRY_WAIT, DLQ, or DELIVERED")
        delivery = self.require_owned(session, claim)
        now = self._db_now(session)
        delivery.status = status
        delivery.next_attempt_at = next_attempt_at if status == DeliveryStatus.RETRY_WAIT else None
        delivery.locked_by = None
        delivery.lease_until = None
        delivery.updated_at = now
        if status == DeliveryStatus.DLQ:
            delivery.dlq_reason = dlq_reason
            delivery.dlq_entered_at = now
            delivery.operator_resolved_at = None
        elif status == DeliveryStatus.DELIVERED:
            delivery.delivered_at = now
            delivery.last_error = None
        elif delivery.operator_resolved_at is None:
            delivery.dlq_reason = None
        return delivery

    def expired_claims(self, *, limit: int | None = None) -> list[RecoveredLease]:
        """Read the earliest expired processing leases using database time."""
        bound = self.recovery_batch_size if limit is None else limit
        if bound < 1:
            raise InvalidLeaseConfiguration("limit must be positive")
        with self._session_factory() as session:
            rows = session.execute(
                select(Delivery.id, Delivery.lease_until)
                .where(
                    Delivery.status == DeliveryStatus.PROCESSING,
                    Delivery.lease_until <= func.clock_timestamp(),
                )
                .order_by(Delivery.lease_until, Delivery.id)
                .limit(bound)
            ).all()
            return [RecoveredLease(delivery_id=row.id, prior_lease_until=row.lease_until) for row in rows]

    def recover_expired(self, *, limit: int | None = None) -> list[UUID]:
        """Atomically recover a bounded set of expired claims, safe to repeat."""
        bound = self.recovery_batch_size if limit is None else limit
        if bound < 1:
            raise InvalidLeaseConfiguration("limit must be positive")
        expired_ids = (
            select(Delivery.id)
            .where(
                Delivery.status == DeliveryStatus.PROCESSING,
                Delivery.lease_until <= func.clock_timestamp(),
            )
            .order_by(Delivery.lease_until, Delivery.id)
            .limit(bound)
            .with_for_update(skip_locked=True)
            .cte("expired_to_recover")
        )
        with self._session_factory() as session:
            with session.begin():
                recovered = session.scalars(
                    update(Delivery)
                    .where(
                        Delivery.id.in_(select(expired_ids.c.id)),
                        Delivery.status == DeliveryStatus.PROCESSING,
                        Delivery.lease_until <= func.clock_timestamp(),
                    )
                    .values(
                        status=DeliveryStatus.RETRY_WAIT,
                        next_attempt_at=func.clock_timestamp(),
                        locked_by=None,
                        lease_until=None,
                        updated_at=func.clock_timestamp(),
                    )
                    .returning(Delivery.id)
                ).all()
                return list(recovered)
