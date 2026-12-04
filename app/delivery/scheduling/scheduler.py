"""PostgreSQL-coordinated weighted deficit round-robin delivery scheduler."""
from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import UTC, datetime
from time import perf_counter
from typing import Callable, Protocol
from uuid import UUID

from sqlalchemy import func, select, update
from sqlalchemy.orm import Session

from app.delivery.eligibility.service import DeliveryEligibilityService
from app.delivery.leases import DeliveryClaim, LeaseManager
from app.delivery.scheduling.exceptions import InvalidSchedulerConfiguration
from app.models import Tenant, TenantSchedulingState

logger = logging.getLogger(__name__)

# The two-int advisory-lock namespace is separate from C2's one-bigint locks.
_SCHEDULER_LOCK_NAMESPACE = (0x5247, 0x5343)


class SchedulerMetrics(Protocol):
    """Optional low-cardinality metrics sink; tenant IDs stay in structured logs."""

    def observe_schedule(
        self,
        *,
        outcome: str,
        eligible_tenants: int,
        candidates_scanned: int,
        duration_seconds: float,
    ) -> None: ...


@dataclass(frozen=True, slots=True)
class _Candidate:
    tenant_id: UUID
    delivery_id: UUID
    weight: int
    deficit: int
    quantum: int
    reserved_at: datetime


class TenantFairScheduler:
    """Select and claim one delivery using fixed-weight DRR.

    A tenant's quantum is its ``base_weight`` and a delivery costs one unit.
    A transaction-scoped PostgreSQL advisory lock serializes only candidate
    selection and deficit reservation. The lock and transaction are released
    before Component 2 attempts the atomic claim.
    """

    def __init__(
        self,
        session_factory: Callable[[], Session],
        lease_manager: LeaseManager,
        *,
        max_candidate_scan: int = 32,
        max_weight: int = 1000,
        metrics: SchedulerMetrics | None = None,
    ) -> None:
        if max_candidate_scan < 1:
            raise InvalidSchedulerConfiguration("max_candidate_scan must be positive")
        if max_weight < 1:
            raise InvalidSchedulerConfiguration("max_weight must be positive")
        self._session_factory = session_factory
        self._lease_manager = lease_manager
        self.max_candidate_scan = max_candidate_scan
        self.max_weight = max_weight
        self._metrics = metrics

    def claim_next(self, *, worker_id: str) -> DeliveryClaim | None:
        """Schedule fairly and ask Component 2 to claim the selected candidate."""
        started = perf_counter()
        attempted_tenants: set[UUID] = set()
        eligible_tenants = 0
        outcome = "empty"
        tenants_scanned = 0

        while tenants_scanned < self.max_candidate_scan:
            remaining_scan = self.max_candidate_scan - tenants_scanned
            reservation, eligible_count, examined = self._reserve_next(
                attempted_tenants, scan_budget=remaining_scan
            )
            tenants_scanned += examined
            eligible_tenants = max(eligible_tenants, eligible_count)
            if reservation is None:
                break

            attempted_tenants.add(reservation.tenant_id)
            claim = self._lease_manager.claim_candidate(
                reservation.delivery_id, worker_id=worker_id
            )
            if claim is not None:
                outcome = "claimed"
                logger.info(
                    "tenant delivery scheduled",
                    extra={
                        "tenant_id": str(reservation.tenant_id),
                        "delivery_id": str(reservation.delivery_id),
                        "weight": reservation.weight,
                        "deficit_before": reservation.deficit,
                        "deficit_after": reservation.deficit - 1,
                        "eligible_tenants": eligible_tenants,
                        "candidates_scanned": tenants_scanned,
                        "claim_succeeded": True,
                    },
                )
                return self._finish_metrics(
                    claim,
                    outcome,
                    eligible_tenants,
                    tenants_scanned,
                    started,
                )

            outcome = "claim_failed"
            self._discard_failed_reservation(reservation)
            logger.info(
                "tenant delivery candidate could not be claimed",
                extra={
                    "tenant_id": str(reservation.tenant_id),
                    "delivery_id": str(reservation.delivery_id),
                    "weight": reservation.weight,
                    "deficit_before": reservation.deficit,
                    "eligible_tenants": eligible_tenants,
                    "candidates_scanned": tenants_scanned,
                    "claim_succeeded": False,
                },
            )

        self._emit_metrics(
            outcome=outcome,
            eligible_tenants=eligible_tenants,
            candidates_scanned=tenants_scanned,
            duration_seconds=perf_counter() - started,
        )
        return None

    def _reserve_next(
        self, attempted_tenants: set[UUID], *, scan_budget: int
    ) -> tuple[_Candidate | None, int, int]:
        """Atomically scan a bounded rotation and reserve a unit before claim."""
        with self._session_factory() as session:
            with session.begin():
                session.execute(
                    select(func.pg_advisory_xact_lock(*_SCHEDULER_LOCK_NAMESPACE))
                )
                now = session.scalar(select(func.clock_timestamp()))
                # Materialize the active tenant rotation, not the full delivery
                # backlog. Component 1 is then queried separately for each
                # tenant in the bounded rotation scan.
                active_rows = session.execute(
                    select(Tenant, TenantSchedulingState)
                    .outerjoin(
                        TenantSchedulingState,
                        TenantSchedulingState.tenant_id == Tenant.id,
                    )
                    .where(Tenant.is_active.is_(True))
                ).all()
                states: dict[UUID, TenantSchedulingState] = {}
                for tenant, state in active_rows:
                    self._validate_weight(tenant.base_weight)
                    if state is None:
                        state = TenantSchedulingState(
                            tenant_id=tenant.id,
                            weight=tenant.base_weight,
                            quantum=tenant.base_weight,
                            deficit=0,
                        )
                        session.add(state)
                    elif state.weight != tenant.base_weight or state.quantum != tenant.base_weight:
                        # A changed weight starts a fresh fair turn.
                        state.weight = tenant.base_weight
                        state.quantum = tenant.base_weight
                        state.deficit = 0
                    elif state.deficit < 0:
                        state.deficit = 0
                    states[tenant.id] = state

                # Disabled tenants leave the rotation with no stored credit.
                inactive_states = session.scalars(
                    select(TenantSchedulingState)
                    .join(Tenant, Tenant.id == TenantSchedulingState.tenant_id)
                    .where(Tenant.is_active.is_(False))
                ).all()
                for state in inactive_states:
                    state.deficit = 0

                positive_ids = {
                    tenant_id for tenant_id, state in states.items()
                    if state.deficit > 0
                }
                if positive_ids:
                    ordered_ids = sorted(
                        states,
                        key=lambda tenant_id: self._rotation_key(
                            tenant_id, states, positive_ids
                        ),
                    )
                else:
                    ordered_ids = sorted(
                        states,
                        key=lambda tenant_id: (
                            states[tenant_id].last_scheduled_at is not None,
                            states[tenant_id].last_scheduled_at
                            or datetime.min.replace(tzinfo=UTC),
                            str(tenant_id),
                        ),
                    )

                eligible_count = 0
                examined = 0
                for tenant_id in ordered_ids:
                    if tenant_id in attempted_tenants:
                        continue
                    if examined >= scan_budget:
                        break
                    examined += 1
                    state = states[tenant_id]
                    candidates_by_tenant = DeliveryEligibilityService(
                        session
                    ).eligible_by_tenant(
                        now=now,
                        per_tenant_limit=1,
                        tenant_id=tenant_id,
                    )
                    deliveries = candidates_by_tenant.get(tenant_id, [])
                    if not deliveries:
                        state.deficit = 0
                        state.last_scheduled_at = now
                        state.updated_at = now
                        continue

                    eligible_count += 1
                    balance_before_cost = state.deficit or state.quantum
                    state.deficit = balance_before_cost - 1
                    state.last_scheduled_at = now
                    state.updated_at = now
                    session.flush()
                    return (
                        _Candidate(
                            tenant_id=tenant_id,
                            delivery_id=deliveries[0].id,
                            weight=state.weight,
                            deficit=balance_before_cost,
                            quantum=state.quantum,
                            reserved_at=now,
                        ),
                        eligible_count,
                        examined,
                    )
                return None, eligible_count, examined

    @staticmethod
    def _rotation_key(
        tenant_id: UUID,
        states: dict[UUID, TenantSchedulingState],
        positive_ids: set[UUID],
    ):
        state = states[tenant_id]
        if tenant_id in positive_ids:
            recency = (
                -state.last_scheduled_at.timestamp()
                if state.last_scheduled_at is not None
                else float("inf")
            )
            return (0, recency, datetime.min.replace(tzinfo=UTC), str(tenant_id))
        return (
            1,
            0,
            state.last_scheduled_at or datetime.min.replace(tzinfo=UTC),
            str(tenant_id),
        )

    def _discard_failed_reservation(self, reservation: _Candidate) -> None:
        """Drop this tenant's turn after C2 rejects its snapshot candidate."""
        with self._session_factory() as session:
            with session.begin():
                session.execute(
                    select(func.pg_advisory_xact_lock(*_SCHEDULER_LOCK_NAMESPACE))
                )
                session.execute(
                    update(TenantSchedulingState)
                    .where(
                        TenantSchedulingState.tenant_id == reservation.tenant_id,
                        TenantSchedulingState.weight == reservation.weight,
                        TenantSchedulingState.quantum == reservation.quantum,
                        TenantSchedulingState.last_scheduled_at == reservation.reserved_at,
                    )
                    .values(deficit=0)
                )

    def _validate_weight(self, weight: int) -> None:
        if weight < 1 or weight > self.max_weight:
            raise InvalidSchedulerConfiguration(
                f"tenant weight must be between 1 and {self.max_weight}"
            )

    def _finish_metrics(
        self,
        claim: DeliveryClaim,
        outcome: str,
        eligible_tenants: int,
        candidates_scanned: int,
        started: float,
    ) -> DeliveryClaim:
        self._emit_metrics(
            outcome=outcome,
            eligible_tenants=eligible_tenants,
            candidates_scanned=candidates_scanned,
            duration_seconds=perf_counter() - started,
        )
        return claim

    def _emit_metrics(
        self,
        *,
        outcome: str,
        eligible_tenants: int,
        candidates_scanned: int,
        duration_seconds: float,
    ) -> None:
        if self._metrics is None:
            return
        try:
            self._metrics.observe_schedule(
                outcome=outcome,
                eligible_tenants=eligible_tenants,
                candidates_scanned=candidates_scanned,
                duration_seconds=duration_seconds,
            )
        except Exception:
            logger.exception("tenant scheduler metrics sink failed")
