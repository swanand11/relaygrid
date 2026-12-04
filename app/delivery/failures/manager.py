"""Durable retry, endpoint controls, DLQ cascade, and ordered replay."""
from __future__ import annotations

import logging
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from datetime import datetime, timedelta
from enum import StrEnum
from uuid import UUID, uuid4

from sqlalchemy import delete, func, select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.orm import Session

from app.delivery.executor import ExecutionOutcome, OutcomeCategory
from app.delivery.failures.exceptions import ReplayNotAllowed, ResolutionNotAllowed
from app.delivery.failures.metrics import FailureMetrics
from app.delivery.failures.policy import RetryPolicy
from app.delivery.leases import DeliveryClaim, LeaseManager
from app.models import (
    Delivery,
    DeliveryResolutionAudit,
    DeliveryStatus,
    Endpoint,
    EndpointCircuitBreaker,
    EndpointCircuitFailure,
    EndpointRateLimitState,
    Event,
)

logger = logging.getLogger(__name__)
_PENDING_METRICS: ContextVar[list[tuple[str, float, str | None]] | None] = ContextVar("failure_metrics", default=None)


class DecisionKind(StrEnum):
    PERMITTED = "permitted"
    DEFERRED = "deferred"
    DELIVERED = "delivered"
    RETRY_SCHEDULED = "retry_scheduled"
    DEAD_LETTERED = "dead_lettered"
    IGNORED = "ignored"


@dataclass(frozen=True, slots=True)
class FailureDecision:
    kind: DecisionKind
    delivery_id: UUID
    next_attempt_at: datetime | None = None
    attempt_number: int | None = None
    reason: str | None = None


class FailureManager:
    """Apply one durable failure decision for an existing Component 2 claim.

    Call ``authorize_attempt`` after claiming and before Component 4 execution.
    Call ``apply_outcome`` after Component 4 returns, and only then mark the
    WorkerLifecycle claim finished. PostgreSQL coordinates every endpoint-wide
    token, cooldown, and breaker decision across processes.
    """

    def __init__(
        self,
        session_factory: Callable[[], Session],
        lease_manager: LeaseManager,
        *,
        retry_after_max_seconds: float = 3600,
        probe_retry_seconds: float = 1,
        metrics: FailureMetrics | None = None,
    ) -> None:
        if retry_after_max_seconds <= 0 or probe_retry_seconds <= 0:
            raise ValueError("failure-management limits must be positive")
        self._session_factory = session_factory
        self._leases = lease_manager
        self._retry_after_max_seconds = retry_after_max_seconds
        self._probe_retry_seconds = probe_retry_seconds
        self._metrics = metrics

    def authorize_attempt(self, claim: DeliveryClaim) -> FailureDecision:
        """Reserve one endpoint token and any HALF_OPEN probe without waiting."""
        with self._transaction() as session:
            self._leases.lock_ordering_identity(
                session,
                tenant_id=claim.tenant_id,
                partition_key=claim.partition_key,
                endpoint_id=claim.endpoint_id,
            )
            delivery = self._leases.require_owned(session, claim)
            endpoint = session.scalar(
                select(Endpoint).where(Endpoint.id == delivery.endpoint_id).with_for_update()
            )
            if endpoint is None or not endpoint.is_active:
                return self._defer_claim(
                    session, claim, delivery, self._db_now(session) + timedelta(seconds=1),
                    "endpoint_inactive",
                )
            now = self._db_now(session)
            rate = self._lock_rate_state(session, endpoint, now)
            breaker = self._lock_breaker_state(session, endpoint.id, now)

            if breaker.state == "OPEN":
                if breaker.opened_until is not None and breaker.opened_until > now:
                    return self._defer_claim(session, claim, delivery, breaker.opened_until, "circuit_open")
                breaker.state = "HALF_OPEN"
                breaker.opened_until = None
                breaker.transitioned_at = now
                self._record("circuit_state_transition", outcome="half_open")
                logger.info("endpoint circuit transitioned", extra={"endpoint_id": str(endpoint.id), "state": "HALF_OPEN"})

            if breaker.state == "HALF_OPEN" and breaker.probe_delivery_id is not None:
                probe_live = session.scalar(
                    select(Delivery.id).where(
                        Delivery.id == breaker.probe_delivery_id,
                        Delivery.locked_by == breaker.probe_owner_key,
                        Delivery.lease_until > now,
                    )
                )
                if probe_live is not None:
                    due = max(now + timedelta(seconds=self._probe_retry_seconds), rate.cooldown_until or now)
                    return self._defer_claim(session, claim, delivery, due, "circuit_probe_in_flight")
                breaker.probe_delivery_id = None
                breaker.probe_owner_key = None

            if rate.cooldown_until is not None and rate.cooldown_until > now:
                return self._defer_claim(session, claim, delivery, rate.cooldown_until, "endpoint_cooldown")

            elapsed = max(0.0, (now - rate.refilled_at).total_seconds())
            rate.tokens = min(
                float(endpoint.rate_limit_burst),
                float(rate.tokens) + elapsed * float(endpoint.rate_limit_per_second),
            )
            rate.refilled_at = now
            if rate.tokens < 1.0:
                wait_seconds = (1.0 - rate.tokens) / float(endpoint.rate_limit_per_second)
                due = now + timedelta(seconds=max(0.001, wait_seconds))
                self._record("rate_limit_deferred")
                self._record("token_bucket_exhausted")
                return self._defer_claim(session, claim, delivery, due, "endpoint_rate_limited")

            rate.tokens -= 1.0
            if breaker.state == "HALF_OPEN":
                breaker.probe_delivery_id = delivery.id
                breaker.probe_owner_key = claim.owner_key
            return FailureDecision(DecisionKind.PERMITTED, delivery.id)

    def apply_outcome(self, outcome: ExecutionOutcome) -> FailureDecision:
        """Persist success, retry, or terminal DLQ result under the live claim."""
        claim = outcome.claim
        if outcome.category in (OutcomeCategory.CLAIM_LOST, OutcomeCategory.WORKER_STOPPING):
            return FailureDecision(DecisionKind.IGNORED, claim.delivery_id, reason=outcome.category.value)

        decision: FailureDecision
        with self._transaction() as session:
            self._leases.lock_ordering_identity(
                session,
                tenant_id=claim.tenant_id,
                partition_key=claim.partition_key,
                endpoint_id=claim.endpoint_id,
            )
            delivery = self._leases.require_owned(session, claim)
            endpoint = session.get(Endpoint, delivery.endpoint_id)
            if endpoint is None:
                raise RuntimeError("delivery endpoint disappeared")
            now = self._db_now(session)
            rate = self._lock_rate_state(session, endpoint, now)
            breaker = self._lock_breaker_state(session, endpoint.id, now)
            self._record_circuit_result(session, endpoint, breaker, claim, outcome, now)

            if outcome.succeeded:
                self._leases.finish_claim(session, claim, status=DeliveryStatus.DELIVERED)
                decision = FailureDecision(
                    DecisionKind.DELIVERED, delivery.id, attempt_number=outcome.attempt_number
                )
            else:
                policy = RetryPolicy(
                    base_delay_ms=endpoint.retry_base_ms,
                    max_delay_ms=endpoint.retry_max_ms,
                    max_attempts=endpoint.max_attempts,
                )
                attempt_number = outcome.attempt_number or max(1, delivery.attempt_count)
                reason = self._reason(outcome)
                retryable = self._is_retryable(outcome.category)
                self._record("failure_classification", outcome=outcome.category.value)
                if outcome.category == OutcomeCategory.HTTP_429:
                    self._record("http_429")
                    requested = policy.retry_after_seconds(
                        outcome.retry_after,
                        now=now,
                        maximum_seconds=self._retry_after_max_seconds,
                    )
                    delay = requested
                    if delay is None:
                        delay = min(self._retry_after_max_seconds, max(1.0, endpoint.retry_base_ms / 1000))
                    cooldown = now + timedelta(seconds=delay)
                    if rate.cooldown_until is None or cooldown > rate.cooldown_until:
                        rate.cooldown_until = cooldown
                    self._record("endpoint_cooldown_seconds", value=delay)

                exhausted = delivery.attempt_count >= endpoint.max_attempts
                if not retryable or exhausted:
                    dlq_reason = reason if not exhausted else f"maximum attempts ({endpoint.max_attempts}) exhausted: {reason}"
                    self._leases.finish_claim(
                        session,
                        claim,
                        status=DeliveryStatus.DLQ,
                        dlq_reason=dlq_reason,
                    )
                    self._cascade_dlq(session, delivery, reason=dlq_reason, now=now)
                    self._record("retry_exhausted" if exhausted else "dlq_entry", outcome=outcome.category.value)
                    decision = FailureDecision(
                        DecisionKind.DEAD_LETTERED,
                        delivery.id,
                        attempt_number=outcome.attempt_number,
                        reason=dlq_reason,
                    )
                else:
                    delay = policy.delay_seconds(attempt_number)
                    due = now + timedelta(seconds=delay)
                    if (
                        outcome.category == OutcomeCategory.HTTP_429
                        and rate.cooldown_until is not None
                    ):
                        due = max(due, rate.cooldown_until)
                    self._leases.finish_claim(
                        session,
                        claim,
                        status=DeliveryStatus.RETRY_WAIT,
                        next_attempt_at=due,
                    )
                    self._record("retry_scheduled", outcome=outcome.category.value)
                    self._record("retry_scheduling_delay_seconds", value=delay)
                    decision = FailureDecision(
                        DecisionKind.RETRY_SCHEDULED,
                        delivery.id,
                        next_attempt_at=due,
                        attempt_number=outcome.attempt_number,
                        reason=reason,
                    )

        logger.info(
            "delivery failure decision committed",
            extra={
                "delivery_id": str(claim.delivery_id),
                "tenant_id": str(claim.tenant_id),
                "endpoint_id": str(claim.endpoint_id),
                "partition_key": claim.partition_key,
                "attempt_number": decision.attempt_number,
                "decision": decision.kind,
                "failure_category": outcome.category.value,
                "next_attempt_at": decision.next_attempt_at.isoformat() if decision.next_attempt_at else None,
            },
        )
        return decision

    def replay_next(
        self,
        *,
        tenant_id: UUID,
        partition_key: str,
        endpoint_id: UUID,
        operator_id: str,
    ) -> UUID | None:
        """Replay only the earliest unresolved DLQ row for one ordering identity."""
        operator_id = operator_id.strip()
        if not operator_id or len(operator_id) > 255:
            raise ReplayNotAllowed("a valid operator identity is required")
        with self._transaction() as session:
            self._leases.lock_ordering_identity(
                session, tenant_id=tenant_id, partition_key=partition_key, endpoint_id=endpoint_id
            )
            delivery = session.scalar(
                select(Delivery)
                .where(
                    Delivery.tenant_id == tenant_id,
                    Delivery.partition_key == partition_key,
                    Delivery.endpoint_id == endpoint_id,
                    Delivery.status != DeliveryStatus.DELIVERED,
                    Delivery.operator_resolved_at.is_(None),
                )
                .order_by(Delivery.sequence_no)
                .limit(1)
                .with_for_update()
            )
            if delivery is None:
                return None
            if delivery.status == DeliveryStatus.RETRY_WAIT and delivery.dlq_reason is not None:
                return delivery.id  # idempotent replay request; already queued
            if delivery.status != DeliveryStatus.DLQ:
                raise ReplayNotAllowed("an earlier unresolved delivery must finish before DLQ replay")
            event = session.get(Event, delivery.event_id)
            endpoint = session.get(Endpoint, delivery.endpoint_id)
            if event is None or event.tenant_id != tenant_id:
                raise ReplayNotAllowed("delivery event is missing or belongs to another tenant")
            if endpoint is None or endpoint.tenant_id != tenant_id or not endpoint.is_active:
                raise ReplayNotAllowed("delivery endpoint is missing, inactive, or belongs to another tenant")
            now = self._db_now(session)
            delivery.status = DeliveryStatus.RETRY_WAIT
            delivery.next_attempt_at = now
            delivery.updated_at = now
            self._record("dlq_replay")
            logger.info(
                "DLQ delivery replay queued",
                extra={"delivery_id": str(delivery.id), "tenant_id": str(tenant_id), "endpoint_id": str(endpoint_id), "partition_key": partition_key, "operator_id": operator_id},
            )
            return delivery.id

    def resolve_dlq(self, delivery_id: UUID, *, operator_id: str, reason: str) -> datetime:
        """Explicitly release an earliest DLQ ordering blocker and record its operator."""
        operator_id = operator_id.strip()
        reason = reason.strip()
        if not operator_id or len(operator_id) > 255 or not reason:
            raise ResolutionNotAllowed("operator identity and a non-empty reason are required")
        with self._transaction() as session:
            target = session.get(Delivery, delivery_id)
            if target is None:
                raise ResolutionNotAllowed("delivery does not exist")
            self._leases.lock_ordering_identity(
                session,
                tenant_id=target.tenant_id,
                partition_key=target.partition_key,
                endpoint_id=target.endpoint_id,
            )
            target = session.scalar(
                select(Delivery).where(Delivery.id == delivery_id).with_for_update()
            )
            if target is None or target.status != DeliveryStatus.DLQ:
                raise ResolutionNotAllowed("only a DLQ delivery can be resolved")
            if target.operator_resolved_at is not None:
                audit = session.scalar(
                    select(DeliveryResolutionAudit).where(DeliveryResolutionAudit.delivery_id == delivery_id)
                )
                if audit is None:
                    raise RuntimeError("resolved delivery is missing its audit record")
                return audit.resolved_at
            earliest = session.scalar(
                select(Delivery.id)
                .where(
                    Delivery.tenant_id == target.tenant_id,
                    Delivery.endpoint_id == target.endpoint_id,
                    Delivery.partition_key == target.partition_key,
                    Delivery.status != DeliveryStatus.DELIVERED,
                    Delivery.operator_resolved_at.is_(None),
                )
                .order_by(Delivery.sequence_no)
                .limit(1)
            )
            if earliest != delivery_id:
                raise ResolutionNotAllowed("only the earliest unresolved delivery may be resolved")
            now = self._db_now(session)
            target.operator_resolved_at = now
            target.updated_at = now
            session.add(
                DeliveryResolutionAudit(
                    id=uuid4(),
                    delivery_id=target.id,
                    tenant_id=target.tenant_id,
                    endpoint_id=target.endpoint_id,
                    partition_key=target.partition_key,
                    operator_id=operator_id,
                    reason=reason,
                    resolved_at=now,
                )
            )
            self._record("operator_resolution")
            logger.warning(
                "DLQ ordering blocker explicitly resolved",
                extra={"delivery_id": str(target.id), "tenant_id": str(target.tenant_id), "endpoint_id": str(target.endpoint_id), "partition_key": target.partition_key, "operator_id": operator_id, "reason": reason},
            )
            return now

    def _lock_rate_state(self, session: Session, endpoint: Endpoint, now: datetime) -> EndpointRateLimitState:
        session.execute(
            insert(EndpointRateLimitState)
            .values(endpoint_id=endpoint.id, tokens=float(endpoint.rate_limit_burst), refilled_at=now)
            .on_conflict_do_nothing(index_elements=[EndpointRateLimitState.endpoint_id])
        )
        state = session.scalar(
            select(EndpointRateLimitState)
            .where(EndpointRateLimitState.endpoint_id == endpoint.id)
            .with_for_update()
        )
        if state is None:
            raise RuntimeError("endpoint rate-limit state could not be initialized")
        return state

    def _lock_breaker_state(
        self, session: Session, endpoint_id: UUID, now: datetime
    ) -> EndpointCircuitBreaker:
        session.execute(
            insert(EndpointCircuitBreaker)
            .values(endpoint_id=endpoint_id, state="CLOSED", transitioned_at=now)
            .on_conflict_do_nothing(index_elements=[EndpointCircuitBreaker.endpoint_id])
        )
        state = session.scalar(
            select(EndpointCircuitBreaker)
            .where(EndpointCircuitBreaker.endpoint_id == endpoint_id)
            .with_for_update()
        )
        if state is None:
            raise RuntimeError("endpoint circuit state could not be initialized")
        return state

    def _record_circuit_result(
        self,
        session: Session,
        endpoint: Endpoint,
        breaker: EndpointCircuitBreaker,
        claim: DeliveryClaim,
        outcome: ExecutionOutcome,
        now: datetime,
    ) -> None:
        is_probe = (
            breaker.state == "HALF_OPEN"
            and breaker.probe_delivery_id == claim.delivery_id
            and breaker.probe_owner_key == claim.owner_key
        )
        qualifying = self._counts_toward_breaker(outcome.category)
        response_received = outcome.http_status is not None
        if is_probe and response_received and not qualifying:
            breaker.state = "CLOSED"
            breaker.opened_until = None
            breaker.probe_delivery_id = None
            breaker.probe_owner_key = None
            breaker.transitioned_at = now
            session.execute(delete(EndpointCircuitFailure).where(EndpointCircuitFailure.endpoint_id == endpoint.id))
            self._record("circuit_state_transition", outcome="closed")
            self._record("half_open_probe", outcome="success")
            logger.info("endpoint circuit transitioned", extra={"endpoint_id": str(endpoint.id), "state": "CLOSED"})
            return
        if is_probe and qualifying:
            self._open_circuit(session, endpoint, breaker, now, probe=True)
            return
        if breaker.state != "CLOSED" or not qualifying:
            if is_probe:
                breaker.probe_delivery_id = None
                breaker.probe_owner_key = None
            return

        session.add(EndpointCircuitFailure(id=uuid4(), endpoint_id=endpoint.id, occurred_at=now))
        threshold_time = now - timedelta(seconds=endpoint.circuit_window_seconds)
        session.execute(
            delete(EndpointCircuitFailure).where(
                EndpointCircuitFailure.endpoint_id == endpoint.id,
                EndpointCircuitFailure.occurred_at < threshold_time,
            )
        )
        failures = session.scalar(
            select(func.count()).select_from(EndpointCircuitFailure).where(
                EndpointCircuitFailure.endpoint_id == endpoint.id,
                EndpointCircuitFailure.occurred_at >= threshold_time,
            )
        ) or 0
        if failures >= endpoint.circuit_failure_threshold:
            self._open_circuit(session, endpoint, breaker, now, probe=False)

    def _open_circuit(
        self,
        session: Session,
        endpoint: Endpoint,
        breaker: EndpointCircuitBreaker,
        now: datetime,
        *,
        probe: bool,
    ) -> None:
        breaker.state = "OPEN"
        breaker.opened_until = now + timedelta(seconds=endpoint.circuit_open_seconds)
        self._record("circuit_open_duration_seconds", value=endpoint.circuit_open_seconds)
        breaker.probe_delivery_id = None
        breaker.probe_owner_key = None
        breaker.transitioned_at = now
        self._record("circuit_state_transition", outcome="open")
        if probe:
            self._record("half_open_probe", outcome="failure")
        logger.warning(
            "endpoint circuit opened",
            extra={"endpoint_id": str(endpoint.id), "opened_until": breaker.opened_until.isoformat()},
        )

    def _cascade_dlq(self, session: Session, failed: Delivery, *, reason: str, now: datetime) -> int:
        cascade_reason = f"blocked by earlier DLQ delivery {failed.id}: {reason}"[:4000]
        later = session.scalars(
            select(Delivery)
            .where(
                Delivery.tenant_id == failed.tenant_id,
                Delivery.endpoint_id == failed.endpoint_id,
                Delivery.partition_key == failed.partition_key,
                Delivery.sequence_no > failed.sequence_no,
                Delivery.status.in_((DeliveryStatus.PENDING, DeliveryStatus.RETRY_WAIT)),
            )
            .order_by(Delivery.sequence_no)
            .with_for_update()
        ).all()
        for delivery in later:
            delivery.status = DeliveryStatus.DLQ
            delivery.next_attempt_at = None
            delivery.dlq_reason = cascade_reason
            delivery.dlq_entered_at = now
            delivery.operator_resolved_at = None
            delivery.updated_at = now
        if later:
            self._record("dlq_cascade", value=len(later))
        return len(later)

    @staticmethod
    def _is_retryable(category: OutcomeCategory) -> bool:
        return category not in {
            OutcomeCategory.SUCCESS,
            OutcomeCategory.HTTP_4XX,
            OutcomeCategory.SIGNING_CONFIGURATION_FAILURE,
            OutcomeCategory.SERIALIZATION_FAILURE,
            OutcomeCategory.ENDPOINT_POLICY_FAILURE,
            OutcomeCategory.WORKER_STOPPING,
            OutcomeCategory.CLAIM_LOST,
        }

    @staticmethod
    def _counts_toward_breaker(category: OutcomeCategory) -> bool:
        return category in {
            OutcomeCategory.HTTP_5XX,
            OutcomeCategory.CONNECT_TIMEOUT,
            OutcomeCategory.READ_TIMEOUT,
            OutcomeCategory.WRITE_TIMEOUT,
            OutcomeCategory.POOL_TIMEOUT,
            OutcomeCategory.OVERALL_TIMEOUT,
            OutcomeCategory.TLS_FAILURE,
            OutcomeCategory.CONNECTION_FAILURE,
            OutcomeCategory.NETWORK_FAILURE,
        }

    @staticmethod
    def _reason(outcome: ExecutionOutcome) -> str:
        safe_status = f" HTTP {outcome.http_status}" if outcome.http_status is not None else ""
        return f"{outcome.category.value}{safe_status}"[:1000]

    def _defer_claim(
        self,
        session: Session,
        claim: DeliveryClaim,
        delivery: Delivery,
        due: datetime,
        reason: str,
    ) -> FailureDecision:
        self._leases.finish_claim(
            session,
            claim,
            status=DeliveryStatus.RETRY_WAIT,
            next_attempt_at=due,
        )
        self._record("execution_deferred", outcome=reason)
        return FailureDecision(DecisionKind.DEFERRED, delivery.id, next_attempt_at=due, reason=reason)

    @staticmethod
    def _db_now(session: Session) -> datetime:
        now = session.scalar(select(func.clock_timestamp()))
        if now is None:
            raise RuntimeError("database clock returned no timestamp")
        return now

    @contextmanager
    def _transaction(self) -> Iterator[Session]:
        """Emit metrics only after the database transaction commits."""
        pending: list[tuple[str, float, str | None]] = []
        token = _PENDING_METRICS.set(pending)
        try:
            with self._session_factory() as session, session.begin():
                yield session
            if self._metrics is not None:
                for metric, value, outcome in pending:
                    self._emit_metric(metric, value=value, outcome=outcome)
        finally:
            _PENDING_METRICS.reset(token)

    def _record(self, metric: str, *, value: float = 1.0, outcome: str | None = None) -> None:
        pending = _PENDING_METRICS.get()
        if pending is not None:
            pending.append((metric, value, outcome))
        elif self._metrics is not None:
            self._emit_metric(metric, value=value, outcome=outcome)

    def _emit_metric(self, metric: str, *, value: float, outcome: str | None) -> None:
        if self._metrics is None:
            return
        try:
            self._metrics.record(metric, value=value, outcome=outcome)
        except Exception:
            logger.exception("failure-management metrics sink failed")
