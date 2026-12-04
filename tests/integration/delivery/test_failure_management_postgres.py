from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest
from sqlalchemy import func, select, text, update

from app.delivery.executor import ExecutionOutcome, OutcomeCategory
from app.delivery.failures import (
    DecisionKind,
    FailureManager,
    ReplayNotAllowed,
    ResolutionNotAllowed,
)
from app.delivery.leases import LeaseManager
from app.delivery.leases.exceptions import ClaimLost
from app.models import (
    Delivery,
    DeliveryAttempt,
    DeliveryResolutionAudit,
    DeliveryStatus,
    Endpoint,
    EndpointCircuitBreaker,
    EndpointCircuitFailure,
    EndpointRateLimitState,
    Event,
    EventStream,
    Tenant,
)


def _world(session, *, partitions=("stream",), max_attempts=8, rate=10, burst=10, threshold=5):
    tenant = Tenant(name=f"failure-{uuid4()}", api_key_hash=f"failure-{uuid4()}")
    session.add(tenant)
    session.flush()
    endpoint = Endpoint(
        tenant_id=tenant.id,
        name="primary",
        url="https://partner.example/hook",
        max_attempts=max_attempts,
        rate_limit_per_second=rate,
        rate_limit_burst=burst,
        circuit_failure_threshold=threshold,
        circuit_window_seconds=60,
        circuit_open_seconds=3,
        retry_base_ms=100,
        retry_max_ms=1000,
    )
    session.add(endpoint)
    session.flush()
    deliveries = {}
    for partition_key in partitions:
        upper = 0
        for sequence in range(1, 4):
            now = datetime.now(UTC)
            event = Event(
                tenant_id=tenant.id,
                producer_event_id=f"event-{uuid4()}",
                partition_key=partition_key,
                sequence_no=sequence,
                event_type="TEST",
                payload={"sequence": sequence},
                occurred_at=now,
            )
            session.add(event)
            session.flush()
            delivery = Delivery(
                tenant_id=tenant.id,
                event_id=event.id,
                endpoint_id=endpoint.id,
                partition_key=partition_key,
                sequence_no=sequence,
                status=DeliveryStatus.PENDING,
            )
            session.add(delivery)
            deliveries[(partition_key, sequence)] = delivery
            upper = sequence
        session.add(
            EventStream(
                tenant_id=tenant.id,
                partition_key=partition_key,
                contiguous_sequence=upper,
            )
        )
    session.commit()
    return tenant, endpoint, deliveries


def _claim(manager, delivery, worker="worker"):
    claim = manager.claim_candidate(delivery.id, worker_id=worker)
    assert claim is not None
    return claim


def _outcome(claim, category, *, attempt=1, status=None, retry_after=None):
    now = datetime.now(UTC)
    return ExecutionOutcome(
        claim=claim,
        attempt_number=attempt,
        started_at=now,
        finished_at=now,
        duration_ms=1,
        category=category,
        http_status=status,
        retry_after=retry_after,
        error_message=category.value if category != OutcomeCategory.SUCCESS else None,
    )


def _mark_attempt(session_factory, claim, number=1):
    with session_factory() as session, session.begin():
        delivery = session.get(Delivery, claim.delivery_id)
        delivery.attempt_count = number
        session.add(
            DeliveryAttempt(
                delivery_id=delivery.id,
                attempt_number=number,
                started_at=datetime.now(UTC),
                finished_at=datetime.now(UTC),
            )
        )


@pytest.fixture
def failure_world(pg_session, pg_session_factory):
    tenant, endpoint, deliveries = _world(pg_session, partitions=("a", "b", "c", "d"))
    leases = LeaseManager(pg_session_factory, lease_seconds=5)
    failures = FailureManager(pg_session_factory, leases, retry_after_max_seconds=10)
    return {
        "tenant": tenant,
        "endpoint": endpoint,
        "deliveries": deliveries,
        "leases": leases,
        "failures": failures,
        "sessions": pg_session_factory,
    }


def test_retry_outcome_persists_due_time_and_releases_fenced_claim(failure_world):
    delivery = failure_world["deliveries"][("a", 1)]
    claim = _claim(failure_world["leases"], delivery)
    _mark_attempt(failure_world["sessions"], claim)
    scheduled_at = datetime.now(UTC)
    result = failure_world["failures"].apply_outcome(
        _outcome(claim, OutcomeCategory.HTTP_5XX, status=503)
    )
    assert result.kind == DecisionKind.RETRY_SCHEDULED
    with failure_world["sessions"]() as session:
        stored = session.get(Delivery, delivery.id)
        assert stored.status == DeliveryStatus.RETRY_WAIT
        assert stored.next_attempt_at is not None
        assert stored.next_attempt_at >= scheduled_at - timedelta(milliseconds=10)
        assert stored.next_attempt_at <= scheduled_at + timedelta(milliseconds=1100)
        assert stored.locked_by is None and stored.lease_until is None
        assert stored.attempt_count == 1
    # The next sequence remains blocked by the durable retry state.
    assert failure_world["leases"].claim_candidate(
        failure_world["deliveries"][("a", 2)].id, worker_id="later"
    ) is None


def test_success_transitions_to_delivered_and_keeps_stable_delivery_identity(failure_world):
    delivery = failure_world["deliveries"][("a", 1)]
    claim = _claim(failure_world["leases"], delivery)
    result = failure_world["failures"].apply_outcome(
        _outcome(claim, OutcomeCategory.SUCCESS, status=204)
    )
    assert result.kind == DecisionKind.DELIVERED
    with failure_world["sessions"]() as session:
        stored = session.get(Delivery, delivery.id)
        assert stored.status == DeliveryStatus.DELIVERED
        assert stored.delivered_at is not None
        assert stored.id == delivery.id
    assert failure_world["leases"].claim_candidate(
        failure_world["deliveries"][("a", 2)].id, worker_id="later"
    ) is not None


@pytest.mark.parametrize(
    ("category", "expected"),
    [
        (OutcomeCategory.HTTP_4XX, DecisionKind.DEAD_LETTERED),
        (OutcomeCategory.SIGNING_CONFIGURATION_FAILURE, DecisionKind.DEAD_LETTERED),
        (OutcomeCategory.SERIALIZATION_FAILURE, DecisionKind.DEAD_LETTERED),
        (OutcomeCategory.ENDPOINT_POLICY_FAILURE, DecisionKind.DEAD_LETTERED),
        (OutcomeCategory.HTTP_REDIRECT, DecisionKind.RETRY_SCHEDULED),
        (OutcomeCategory.HTTP_5XX, DecisionKind.RETRY_SCHEDULED),
        (OutcomeCategory.CONNECT_TIMEOUT, DecisionKind.RETRY_SCHEDULED),
        (OutcomeCategory.READ_TIMEOUT, DecisionKind.RETRY_SCHEDULED),
        (OutcomeCategory.WRITE_TIMEOUT, DecisionKind.RETRY_SCHEDULED),
        (OutcomeCategory.TLS_FAILURE, DecisionKind.RETRY_SCHEDULED),
        (OutcomeCategory.NETWORK_FAILURE, DecisionKind.RETRY_SCHEDULED),
        (OutcomeCategory.EXECUTION_FAILURE, DecisionKind.RETRY_SCHEDULED),
    ],
)
def test_component4_outcome_classification(failure_world, category, expected):
    delivery = failure_world["deliveries"][("a", 1)]
    claim = _claim(failure_world["leases"], delivery)
    _mark_attempt(failure_world["sessions"], claim)
    result = failure_world["failures"].apply_outcome(_outcome(claim, category))
    assert result.kind == expected


def test_maximum_attempts_includes_initial_request_and_cascades_only_same_ordering_key(
    pg_session, pg_session_factory
):
    _tenant, _endpoint, deliveries = _world(pg_session, partitions=("blocked", "other"), max_attempts=1)
    leases = LeaseManager(pg_session_factory, lease_seconds=5)
    failures = FailureManager(pg_session_factory, leases)
    first = deliveries[("blocked", 1)]
    claim = _claim(leases, first)
    _mark_attempt(pg_session_factory, claim)

    result = failures.apply_outcome(_outcome(claim, OutcomeCategory.HTTP_5XX, status=500))
    assert result.kind == DecisionKind.DEAD_LETTERED
    with pg_session_factory() as session:
        blocked = session.scalars(
            select(Delivery).where(Delivery.partition_key == "blocked").order_by(Delivery.sequence_no)
        ).all()
        unrelated = session.scalars(
            select(Delivery).where(Delivery.partition_key == "other").order_by(Delivery.sequence_no)
        ).all()
        assert [row.status for row in blocked] == [DeliveryStatus.DLQ] * 3
        assert blocked[0].dlq_entered_at is not None
        assert "maximum attempts (1)" in blocked[0].dlq_reason
        assert "blocked by earlier DLQ delivery" in blocked[1].dlq_reason
        assert [row.status for row in unrelated] == [DeliveryStatus.PENDING] * 3
        assert session.scalar(select(func.count()).select_from(DeliveryAttempt).where(DeliveryAttempt.delivery_id == first.id)) == 1
    assert leases.claim_candidate(deliveries[("blocked", 2)].id, worker_id="blocked") is None
    assert leases.claim_candidate(deliveries[("other", 1)].id, worker_id="unrelated") is not None


def test_429_persists_endpoint_cooldown_and_does_not_block_another_endpoint(
    pg_session, pg_session_factory
):
    tenant, endpoint, deliveries = _world(pg_session, partitions=("429", "same", "same-2"))
    other = Endpoint(tenant_id=tenant.id, name="other", url="https://other.example/hook")
    pg_session.add(other)
    pg_session.flush()
    ev = Event(
        tenant_id=tenant.id,
        producer_event_id=f"other-{uuid4()}",
        partition_key="other-key",
        sequence_no=1,
        event_type="TEST",
        payload={},
        occurred_at=datetime.now(UTC),
    )
    pg_session.add(ev)
    pg_session.flush()
    pg_session.add(Delivery(tenant_id=tenant.id, event_id=ev.id, endpoint_id=other.id, partition_key="other-key", sequence_no=1))
    pg_session.add(EventStream(tenant_id=tenant.id, partition_key="other-key", contiguous_sequence=1))
    pg_session.commit()
    unrelated = pg_session.scalar(select(Delivery).where(Delivery.endpoint_id == other.id))
    leases = LeaseManager(pg_session_factory, lease_seconds=5)
    failures = FailureManager(pg_session_factory, leases, retry_after_max_seconds=10)
    claim = _claim(leases, deliveries[("429", 1)])
    _mark_attempt(pg_session_factory, claim)
    outcome = _outcome(claim, OutcomeCategory.HTTP_429, status=429, retry_after="3")
    decision = failures.apply_outcome(outcome)
    assert decision.next_attempt_at is not None
    with pg_session_factory() as session:
        rate = session.get(EndpointRateLimitState, endpoint.id)
        assert rate.cooldown_until is not None
        assert rate.cooldown_until >= datetime.now(UTC) + timedelta(seconds=2)
    same_endpoint_claims = [
        _claim(leases, deliveries[(partition, 1)], f"cooldown-{partition}")
        for partition in ("same", "same-2")
    ]
    with ThreadPoolExecutor(max_workers=2) as pool:
        same_endpoint_decisions = list(pool.map(failures.authorize_attempt, same_endpoint_claims))
    assert [decision.kind for decision in same_endpoint_decisions] == [DecisionKind.DEFERRED] * 2
    other_claim = _claim(leases, unrelated)
    assert failures.authorize_attempt(other_claim).kind == DecisionKind.PERMITTED


def test_token_bucket_burst_refill_and_cross_worker_coordination(failure_world):
    endpoint = failure_world["endpoint"]
    with failure_world["sessions"]() as session, session.begin():
        session.execute(
            update(Endpoint)
            .where(Endpoint.id == endpoint.id)
            .values(rate_limit_per_second=1, rate_limit_burst=1)
        )
    claims = [
        _claim(failure_world["leases"], failure_world["deliveries"][(partition, 1)], f"w-{partition}")
        for partition in ("a", "b")
    ]
    with ThreadPoolExecutor(max_workers=2) as pool:
        decisions = list(pool.map(failure_world["failures"].authorize_attempt, claims))
    assert sorted(decision.kind for decision in decisions) == sorted(
        [DecisionKind.PERMITTED, DecisionKind.DEFERRED]
    )
    deferred_claim = claims[next(i for i, decision in enumerate(decisions) if decision.kind == DecisionKind.DEFERRED)]
    with failure_world["sessions"]() as session:
        deferred = session.get(Delivery, deferred_claim.delivery_id)
        assert deferred.status == DeliveryStatus.RETRY_WAIT
        assert deferred.attempt_count == 0
        assert session.scalar(
            select(func.count()).select_from(DeliveryAttempt).where(
                DeliveryAttempt.delivery_id == deferred.id
            )
        ) == 0
    third = _claim(failure_world["leases"], failure_world["deliveries"][("c", 1)], "restart-worker")
    restarted = FailureManager(failure_world["sessions"], failure_world["leases"])
    assert restarted.authorize_attempt(third).kind == DecisionKind.DEFERRED
    with failure_world["sessions"]() as session, session.begin():
        session.execute(
            update(EndpointRateLimitState)
            .where(EndpointRateLimitState.endpoint_id == endpoint.id)
            .values(tokens=0, refilled_at=func.clock_timestamp() - text("interval '2 seconds'"))
        )
    reloaded_claim = _claim(failure_world["leases"], failure_world["deliveries"][("d", 1)], "refill-worker")
    assert failure_world["failures"].authorize_attempt(reloaded_claim).kind == DecisionKind.PERMITTED


def test_breaker_opens_for_qualifying_failures_half_opens_one_probe_and_closes(failure_world, pg_session):
    endpoint = failure_world["endpoint"]
    with failure_world["sessions"]() as session, session.begin():
        session.execute(update(Endpoint).where(Endpoint.id == endpoint.id).values(circuit_failure_threshold=2, circuit_open_seconds=5))
    for partition in ("a", "b"):
        delivery = failure_world["deliveries"][(partition, 1)]
        claim = _claim(failure_world["leases"], delivery)
        _mark_attempt(failure_world["sessions"], claim)
        failure_world["failures"].apply_outcome(_outcome(claim, OutcomeCategory.HTTP_5XX, status=500))
    with failure_world["sessions"]() as session:
        breaker = session.get(EndpointCircuitBreaker, endpoint.id)
        assert breaker.state == "OPEN"
        assert session.scalar(select(func.count()).select_from(EndpointCircuitFailure).where(EndpointCircuitFailure.endpoint_id == endpoint.id)) == 2

    tenant = failure_world["tenant"]
    independent_endpoint = Endpoint(
        tenant_id=tenant.id,
        name="independent",
        url="https://independent.example/hook",
    )
    pg_session.add(independent_endpoint)
    pg_session.flush()
    event = Event(
        tenant_id=tenant.id,
        producer_event_id=f"independent-{uuid4()}",
        partition_key="independent-key",
        sequence_no=1,
        event_type="TEST",
        payload={},
        occurred_at=datetime.now(UTC),
    )
    pg_session.add(event)
    pg_session.flush()
    independent_delivery = Delivery(
        tenant_id=tenant.id,
        event_id=event.id,
        endpoint_id=independent_endpoint.id,
        partition_key=event.partition_key,
        sequence_no=1,
    )
    pg_session.add(independent_delivery)
    pg_session.add(EventStream(tenant_id=tenant.id, partition_key=event.partition_key, contiguous_sequence=1))
    pg_session.commit()
    independent_claim = _claim(failure_world["leases"], independent_delivery, "independent-endpoint")
    assert failure_world["failures"].authorize_attempt(independent_claim).kind == DecisionKind.PERMITTED
    with failure_world["sessions"]() as session:
        assert session.get(EndpointCircuitBreaker, independent_endpoint.id).state == "CLOSED"

    with failure_world["sessions"]() as session, session.begin():
        session.execute(update(EndpointCircuitBreaker).where(EndpointCircuitBreaker.endpoint_id == endpoint.id).values(opened_until=func.clock_timestamp() - text("interval '1 second'")))
    probe_claims = [
        _claim(failure_world["leases"], failure_world["deliveries"][(partition, 1)], f"probe-{partition}")
        for partition in ("c", "d")
    ]
    with ThreadPoolExecutor(max_workers=2) as pool:
        probe_decisions = list(pool.map(failure_world["failures"].authorize_attempt, probe_claims))
    assert sorted(item.kind for item in probe_decisions) == sorted(
        [DecisionKind.PERMITTED, DecisionKind.DEFERRED]
    )
    probe_index = next(i for i, item in enumerate(probe_decisions) if item.kind == DecisionKind.PERMITTED)
    probe_claim = probe_claims[probe_index]
    failure_world["failures"].apply_outcome(_outcome(probe_claim, OutcomeCategory.SUCCESS, status=204))
    with failure_world["sessions"]() as session:
        breaker = session.get(EndpointCircuitBreaker, endpoint.id)
        assert breaker.state == "CLOSED"
        assert breaker.probe_delivery_id is None
        assert session.scalar(select(func.count()).select_from(EndpointCircuitFailure).where(EndpointCircuitFailure.endpoint_id == endpoint.id)) == 0


def test_failed_half_open_probe_reopens_circuit(failure_world):
    endpoint = failure_world["endpoint"]
    with failure_world["sessions"]() as session, session.begin():
        session.add(EndpointCircuitBreaker(endpoint_id=endpoint.id, state="HALF_OPEN"))
    claim = _claim(failure_world["leases"], failure_world["deliveries"][("a", 1)])
    assert failure_world["failures"].authorize_attempt(claim).kind == DecisionKind.PERMITTED
    failure_world["failures"].apply_outcome(_outcome(claim, OutcomeCategory.CONNECT_TIMEOUT))
    with failure_world["sessions"]() as session:
        breaker = session.get(EndpointCircuitBreaker, endpoint.id)
        assert breaker.state == "OPEN"
        assert breaker.opened_until > datetime.now(UTC)


def test_dlq_replay_is_ordered_idempotent_and_preserves_delivery_id(failure_world):
    first, second = (failure_world["deliveries"][("a", sequence)] for sequence in (1, 2))
    with failure_world["sessions"]() as session, session.begin():
        for row in (first, second):
            stored = session.get(Delivery, row.id)
            stored.status = DeliveryStatus.DLQ
            stored.dlq_reason = "operator requested replay"
            stored.dlq_entered_at = func.clock_timestamp()
    def replay():
        return failure_world["failures"].replay_next(
            tenant_id=failure_world["tenant"].id,
            partition_key="a",
            endpoint_id=failure_world["endpoint"].id,
            operator_id="ops-user-17",
        )
    with ThreadPoolExecutor(max_workers=2) as pool:
        replay_results = list(pool.map(lambda _: replay(), range(2)))
    assert replay_results == [first.id, first.id]
    with failure_world["sessions"]() as session:
        replay = session.get(Delivery, first.id)
        still_blocked = session.get(Delivery, second.id)
        assert replay.status == DeliveryStatus.RETRY_WAIT
        assert replay.next_attempt_at <= datetime.now(UTC)
        assert replay.id == first.id and replay.sequence_no == first.sequence_no
        assert still_blocked.status == DeliveryStatus.DLQ
    claim = _claim(failure_world["leases"], first, "replay")
    failure_world["failures"].apply_outcome(_outcome(claim, OutcomeCategory.SUCCESS, status=200))
    assert failure_world["failures"].replay_next(
        tenant_id=failure_world["tenant"].id,
        partition_key="a",
        endpoint_id=failure_world["endpoint"].id,
        operator_id="ops-user-17",
    ) == second.id


def test_replay_refuses_to_skip_an_earlier_non_dlq_delivery(failure_world):
    with failure_world["sessions"]() as session, session.begin():
        later = session.get(Delivery, failure_world["deliveries"][("a", 2)].id)
        later.status = DeliveryStatus.DLQ
        later.dlq_reason = "failed"
    with pytest.raises(ReplayNotAllowed):
        failure_world["failures"].replay_next(
            tenant_id=failure_world["tenant"].id,
            partition_key="a",
            endpoint_id=failure_world["endpoint"].id,
            operator_id="ops-user-17",
        )


def test_failed_replay_returns_to_dlq_after_attempt_limit(failure_world):
    delivery = failure_world["deliveries"][("a", 1)]
    with failure_world["sessions"]() as session, session.begin():
        row = session.get(Delivery, delivery.id)
        row.status = DeliveryStatus.DLQ
        row.attempt_count = 1
        row.dlq_reason = "initial attempt exhausted"
        row.dlq_entered_at = func.clock_timestamp()
        session.add(
            DeliveryAttempt(
                delivery_id=row.id,
                attempt_number=1,
                started_at=datetime.now(UTC),
                finished_at=datetime.now(UTC),
            )
        )
        endpoint = session.get(Endpoint, row.endpoint_id)
        endpoint.max_attempts = 1
    failure_world["failures"].replay_next(
        tenant_id=failure_world["tenant"].id,
        partition_key="a",
        endpoint_id=failure_world["endpoint"].id,
        operator_id="ops-user-17",
    )
    claim = _claim(failure_world["leases"], delivery, "replay-fails")
    _mark_attempt(failure_world["sessions"], claim, number=2)
    result = failure_world["failures"].apply_outcome(
        _outcome(claim, OutcomeCategory.HTTP_5XX, status=500, attempt=2)
    )
    assert result.kind == DecisionKind.DEAD_LETTERED
    with failure_world["sessions"]() as session:
        row = session.get(Delivery, delivery.id)
        assert row.status == DeliveryStatus.DLQ
        assert row.attempt_count == 2
        assert row.dlq_reason.startswith("maximum attempts (1) exhausted")
        assert session.scalar(select(func.count()).select_from(DeliveryAttempt).where(DeliveryAttempt.delivery_id == delivery.id)) == 2


def test_operator_resolution_is_explicit_audited_and_releases_ordering(failure_world):
    first = failure_world["deliveries"][("a", 1)]
    with failure_world["sessions"]() as session, session.begin():
        stored = session.get(Delivery, first.id)
        stored.status = DeliveryStatus.DLQ
        stored.dlq_reason = "permanent partner rejection"
    with pytest.raises(ResolutionNotAllowed):
        failure_world["failures"].resolve_dlq(first.id, operator_id="ops", reason=" ")
    resolved_at = failure_world["failures"].resolve_dlq(
        first.id, operator_id="ops-user-17", reason="Partner contract retired; skip with approval CHG-8"
    )
    assert failure_world["failures"].resolve_dlq(
        first.id, operator_id="another-operator", reason="retry duplicate call"
    ) == resolved_at
    with failure_world["sessions"]() as session:
        first_row = session.get(Delivery, first.id)
        audit = session.scalar(select(DeliveryResolutionAudit).where(DeliveryResolutionAudit.delivery_id == first.id))
        assert first_row.status == DeliveryStatus.DLQ
        assert first_row.operator_resolved_at == resolved_at
        assert audit.operator_id == "ops-user-17"
        assert "CHG-8" in audit.reason
    assert failure_world["leases"].claim_candidate(
        failure_world["deliveries"][("a", 2)].id, worker_id="after-resolution"
    ) is not None


def test_stale_worker_cannot_retry_or_dlq_after_reassignment(failure_world):
    delivery = failure_world["deliveries"][("a", 1)]
    stale_claim = _claim(failure_world["leases"], delivery, "stale")
    _mark_attempt(failure_world["sessions"], stale_claim)
    with failure_world["sessions"]() as session, session.begin():
        session.execute(
            update(Delivery)
            .where(Delivery.id == delivery.id)
            .values(lease_until=func.clock_timestamp() - text("interval '1 second'"))
        )
    failure_world["leases"].recover_expired()
    fresh_claim = _claim(failure_world["leases"], delivery, "fresh")
    with pytest.raises(ClaimLost):
        failure_world["failures"].apply_outcome(
            _outcome(stale_claim, OutcomeCategory.HTTP_5XX, status=503)
        )
    with failure_world["sessions"]() as session:
        stored = session.get(Delivery, delivery.id)
        assert stored.status == DeliveryStatus.PROCESSING
        assert stored.locked_by == fresh_claim.owner_key
        assert stored.dlq_reason is None


def test_dlq_cascade_rolls_back_as_one_transaction(pg_session, pg_session_factory):
    _, _, deliveries = _world(pg_session, partitions=("rollback",), max_attempts=1)
    leases = LeaseManager(pg_session_factory, lease_seconds=5)
    failures = FailureManager(pg_session_factory, leases)
    first = deliveries[("rollback", 1)]
    claim = _claim(leases, first)
    _mark_attempt(pg_session_factory, claim)
    with pg_session_factory() as session, session.begin():
        session.execute(text("""
            CREATE FUNCTION reject_cascade_test() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
                IF NEW.sequence_no = 2 AND NEW.status = 'DLQ' THEN
                    RAISE EXCEPTION 'forced cascade failure';
                END IF;
                RETURN NEW;
            END $$;
            CREATE TRIGGER reject_cascade_test BEFORE UPDATE ON deliveries
            FOR EACH ROW EXECUTE FUNCTION reject_cascade_test();
        """))
    with pytest.raises(Exception, match="forced cascade failure"):
        failures.apply_outcome(_outcome(claim, OutcomeCategory.HTTP_5XX, status=500))
    with pg_session_factory() as session:
        rows = session.scalars(select(Delivery).where(Delivery.partition_key == "rollback").order_by(Delivery.sequence_no)).all()
        assert rows[0].status == DeliveryStatus.PROCESSING
        assert rows[0].locked_by == claim.owner_key
        assert [row.status for row in rows[1:]] == [DeliveryStatus.PENDING, DeliveryStatus.PENDING]
