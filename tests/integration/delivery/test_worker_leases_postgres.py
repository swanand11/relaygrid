from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from threading import Barrier
from time import perf_counter, sleep
from uuid import uuid4

import pytest
from sqlalchemy import func, insert, select, text, update
from sqlalchemy.dialects import postgresql

from app.delivery.leases import DeliveryClaim, LeaseManager, WorkerLifecycle
from app.delivery.leases.exceptions import ClaimLost, WorkerStopping
from app.delivery.eligibility.queries import eligible_delivery_statement
from app.models import Delivery, DeliveryStatus, Endpoint, Event, EventStream, Tenant


@pytest.fixture
def lease_world(pg_session, pg_session_factory):
    now = datetime.now(UTC)
    tenant = Tenant(name="lease-tenant", api_key_hash=f"lease-hash-{uuid4()}")
    pg_session.add(tenant)
    pg_session.flush()
    endpoint = Endpoint(tenant_id=tenant.id, name="lease-endpoint", url="http://lease.invalid")
    pg_session.add(endpoint)
    pg_session.flush()

    class LeaseWorld:
        def __init__(self):
            self.session = pg_session
            self.session_factory = pg_session_factory
            self.tenant = tenant
            self.endpoint = endpoint
            self.now = now
            self.manager = LeaseManager(pg_session_factory, lease_seconds=60)

        def add_order(self, key: str, sequences: int, *, status=DeliveryStatus.PENDING):
            stream = EventStream(
                tenant_id=self.tenant.id,
                partition_key=key,
                contiguous_sequence=sequences,
            )
            self.session.add(stream)
            deliveries = []
            for sequence in range(1, sequences + 1):
                event = Event(
                    tenant_id=self.tenant.id,
                    producer_event_id=f"{key}-{sequence}-{uuid4()}",
                    partition_key=key,
                    sequence_no=sequence,
                    event_type="TEST",
                    payload={"sequence": sequence},
                    occurred_at=self.now,
                )
                self.session.add(event)
                self.session.flush()
                delivery = Delivery(
                    tenant_id=self.tenant.id,
                    event_id=event.id,
                    endpoint_id=self.endpoint.id,
                    partition_key=key,
                    sequence_no=sequence,
                    status=status,
                )
                self.session.add(delivery)
                deliveries.append(delivery)
            self.session.commit()
            return deliveries

        def expire(self, delivery_id):
            self.session.execute(
                update(Delivery)
                .where(Delivery.id == delivery_id)
                .values(lease_until=func.clock_timestamp() - text("interval '1 second'"))
            )
            self.session.commit()

        def delivery(self, delivery_id):
            self.session.expire_all()
            return self.session.get(Delivery, delivery_id)

    return LeaseWorld()


def test_claim_assigns_processing_owner_and_database_lease_atomically(lease_world):
    delivery, = lease_world.add_order("order-1", 1)
    claim = lease_world.manager.claim_candidate(delivery.id, worker_id="worker-stable")
    assert claim is not None
    persisted = lease_world.delivery(delivery.id)
    assert persisted.status == DeliveryStatus.PROCESSING
    assert persisted.locked_by == claim.owner_key
    assert persisted.lease_until > datetime.now(UTC)
    assert claim.worker_id == "worker-stable"
    assert len(claim.claim_token.hex) == 32


def test_ineligible_later_delivery_cannot_be_claimed(lease_world):
    first, second = lease_world.add_order("order-1", 2)
    assert lease_world.manager.claim_candidate(second.id, worker_id="worker-a") is None
    assert lease_world.delivery(second.id).status == DeliveryStatus.PENDING
    claim = lease_world.manager.claim_candidate(first.id, worker_id="worker-a")
    assert claim is not None


def test_claimed_delivery_remains_ordering_barrier(lease_world):
    first, second = lease_world.add_order("order-1", 2)
    assert lease_world.manager.claim_candidate(first.id, worker_id="worker-a") is not None
    assert lease_world.manager.claim_candidate(second.id, worker_id="worker-b") is None
    assert lease_world.delivery(second.id).status == DeliveryStatus.PENDING


@pytest.mark.parametrize("blocking_status", [DeliveryStatus.RETRY_WAIT, DeliveryStatus.DLQ])
def test_retry_wait_and_dlq_predecessors_remain_claim_barriers(lease_world, blocking_status):
    first, second = lease_world.add_order("order-1", 2)
    values = {"status": blocking_status}
    if blocking_status == DeliveryStatus.RETRY_WAIT:
        values["next_attempt_at"] = lease_world.now + timedelta(minutes=1)
    lease_world.session.execute(
        update(Delivery).where(Delivery.id == first.id).values(**values)
    )
    lease_world.session.commit()
    assert lease_world.manager.claim_candidate(second.id, worker_id="worker-b") is None
    assert lease_world.delivery(second.id).status == DeliveryStatus.PENDING


def test_two_workers_cannot_claim_same_delivery_concurrently(lease_world):
    delivery, = lease_world.add_order("order-1", 1)
    barrier = Barrier(2)

    def try_claim(worker):
        barrier.wait()
        return lease_world.manager.claim_candidate(delivery.id, worker_id=worker)

    with ThreadPoolExecutor(max_workers=2) as pool:
        claims = list(pool.map(try_claim, ("worker-a", "worker-b")))
    assert sum(claim is not None for claim in claims) == 1
    owner = next(claim for claim in claims if claim is not None)
    assert lease_world.delivery(delivery.id).locked_by == owner.owner_key


def test_two_workers_cannot_claim_later_delivery_while_first_is_unresolved(lease_world):
    first, second = lease_world.add_order("order-1", 2)
    barrier = Barrier(2)

    def try_claim(delivery_id, worker):
        barrier.wait()
        return lease_world.manager.claim_candidate(delivery_id, worker_id=worker)

    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [
            pool.submit(try_claim, first.id, "worker-a"),
            pool.submit(try_claim, second.id, "worker-b"),
        ]
        claims = [future.result() for future in futures]
    assert sum(claim is not None for claim in claims) == 1
    assert lease_world.delivery(first.id).status == DeliveryStatus.PROCESSING
    assert lease_world.delivery(second.id).status == DeliveryStatus.PENDING


def test_different_ordering_identities_can_be_claimed_concurrently(lease_world):
    first, = lease_world.add_order("order-1", 1)
    second, = lease_world.add_order("order-2", 1)
    barrier = Barrier(2)

    def try_claim(delivery_id, worker):
        barrier.wait()
        return lease_world.manager.claim_candidate(delivery_id, worker_id=worker)

    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [
            pool.submit(try_claim, first.id, "worker-a"),
            pool.submit(try_claim, second.id, "worker-b"),
        ]
        claims = [future.result() for future in futures]
    assert all(claim is not None for claim in claims)
    assert {claim.delivery_id for claim in claims} == {first.id, second.id}


def test_same_event_key_can_be_claimed_at_two_distinct_endpoints(lease_world):
    event = Event(
        tenant_id=lease_world.tenant.id,
        producer_event_id=f"shared-event-{uuid4()}",
        partition_key="order-1",
        sequence_no=1,
        event_type="TEST",
        payload={},
        occurred_at=lease_world.now,
    )
    endpoint_b = Endpoint(
        tenant_id=lease_world.tenant.id,
        name="lease-endpoint-b",
        url="http://lease-b.invalid",
    )
    lease_world.session.add_all([event, endpoint_b])
    lease_world.session.flush()
    lease_world.session.add(EventStream(
        tenant_id=lease_world.tenant.id,
        partition_key="order-1",
        contiguous_sequence=1,
    ))
    first = Delivery(
        tenant_id=lease_world.tenant.id,
        event_id=event.id,
        endpoint_id=lease_world.endpoint.id,
        partition_key="order-1",
        sequence_no=1,
        status=DeliveryStatus.PENDING,
    )
    second = Delivery(
        tenant_id=lease_world.tenant.id,
        event_id=event.id,
        endpoint_id=endpoint_b.id,
        partition_key="order-1",
        sequence_no=1,
        status=DeliveryStatus.PENDING,
    )
    lease_world.session.add_all([first, second])
    lease_world.session.commit()

    barrier = Barrier(2)

    def try_claim(delivery_id, worker):
        barrier.wait()
        return lease_world.manager.claim_candidate(delivery_id, worker_id=worker)

    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [
            pool.submit(try_claim, first.id, "worker-a"),
            pool.submit(try_claim, second.id, "worker-b"),
        ]
        claims = [future.result() for future in futures]
    assert all(claim is not None for claim in claims)
    assert {claim.delivery_id for claim in claims} == {first.id, second.id}


def test_candidate_is_rechecked_after_lock_acquisition(lease_world):
    delivery, = lease_world.add_order("order-1", 1)
    lease_world.session.execute(
        update(Delivery).where(Delivery.id == delivery.id).values(status=DeliveryStatus.DLQ)
    )
    lease_world.session.commit()
    assert lease_world.manager.claim_candidate(delivery.id, worker_id="worker-a") is None
    assert lease_world.delivery(delivery.id).status == DeliveryStatus.DLQ


def test_claim_next_skips_candidate_invalidated_after_initial_eligibility_read(lease_world, monkeypatch):
    first, = lease_world.add_order("order-1", 1)
    second, = lease_world.add_order("order-2", 1)
    from app.delivery.eligibility.service import DeliveryEligibilityService

    original = DeliveryEligibilityService.next_eligible
    first_call = True

    def invalidate_candidate(service, *, now=None, tenant_id=None):
        nonlocal first_call
        candidate = original(service, now=now, tenant_id=tenant_id)
        if first_call and candidate is not None:
            first_call = False
            with lease_world.session_factory() as concurrent_session:
                with concurrent_session.begin():
                    concurrent_session.execute(
                        update(Delivery)
                        .where(Delivery.id == candidate.id)
                        .values(status=DeliveryStatus.DLQ)
                    )
        return candidate

    monkeypatch.setattr(DeliveryEligibilityService, "next_eligible", invalidate_candidate)
    claim = lease_world.manager.claim_next(worker_id="worker-a")
    assert claim is not None
    assert claim.delivery_id == second.id
    assert lease_world.delivery(first.id).status == DeliveryStatus.DLQ


def test_ordering_lock_contention_rejects_claim_then_allows_retry(lease_world):
    delivery, = lease_world.add_order("order-1", 1)
    with lease_world.session_factory() as locking_session:
        with locking_session.begin():
            row = locking_session.get(Delivery, delivery.id)
            assert locking_session.scalar(
                lease_world.manager._ordering_lock_statement(row)
            ) is True
            assert lease_world.manager.claim_candidate(delivery.id, worker_id="worker-a") is None
    claim = lease_world.manager.claim_candidate(delivery.id, worker_id="worker-a")
    assert claim is not None


def test_only_current_owner_can_renew_or_release(lease_world):
    delivery, = lease_world.add_order("order-1", 1)
    claim = lease_world.manager.claim_candidate(delivery.id, worker_id="worker-a")
    assert claim is not None
    forged = DeliveryClaim(
        delivery_id=claim.delivery_id,
        tenant_id=claim.tenant_id,
        partition_key=claim.partition_key,
        endpoint_id=claim.endpoint_id,
        worker_id=claim.worker_id,
        claim_token=uuid4(),
        lease_until=claim.lease_until,
    )
    with pytest.raises(ClaimLost):
        lease_world.manager.renew(forged)
    with pytest.raises(ClaimLost):
        lease_world.manager.release_unstarted(forged)
    renewed = lease_world.manager.renew(claim, lease_seconds=120)
    assert renewed.lease_until > claim.lease_until
    lease_world.manager.release_unstarted(renewed)
    released = lease_world.delivery(delivery.id)
    assert released.status == DeliveryStatus.PENDING
    assert released.locked_by is None and released.lease_until is None


def test_require_owned_locks_live_row_for_executor_result_transaction(lease_world):
    delivery, = lease_world.add_order("order-1", 1)
    claim = lease_world.manager.claim_candidate(delivery.id, worker_id="worker-a")
    assert claim is not None
    with lease_world.session_factory() as result_session:
        with result_session.begin():
            owned = lease_world.manager.require_owned(result_session, claim)
            owned.status = DeliveryStatus.DELIVERED
            owned.locked_by = None
            owned.lease_until = None
    assert lease_world.delivery(delivery.id).status == DeliveryStatus.DELIVERED


def test_expired_claim_detected_and_recovered(lease_world):
    delivery, = lease_world.add_order("order-1", 1)
    claim = lease_world.manager.claim_candidate(delivery.id, worker_id="worker-a")
    assert claim is not None
    lease_world.expire(delivery.id)
    expired = lease_world.manager.expired_claims()
    assert [entry.delivery_id for entry in expired] == [delivery.id]
    assert lease_world.manager.recover_expired() == [delivery.id]
    recovered = lease_world.delivery(delivery.id)
    assert recovered.status == DeliveryStatus.RETRY_WAIT
    assert recovered.next_attempt_at <= datetime.now(UTC)
    assert recovered.locked_by is None and recovered.lease_until is None
    assert lease_world.manager.recover_expired() == []


def test_recovery_preserves_order_and_stale_worker_is_fenced(lease_world):
    first, second = lease_world.add_order("order-1", 2)
    stale = lease_world.manager.claim_candidate(first.id, worker_id="worker-a")
    assert stale is not None
    lease_world.expire(first.id)
    assert lease_world.manager.recover_expired() == [first.id]
    assert lease_world.manager.claim_candidate(second.id, worker_id="worker-b") is None
    current = lease_world.manager.claim_candidate(first.id, worker_id="worker-b")
    assert current is not None and current.claim_token != stale.claim_token
    with pytest.raises(ClaimLost):
        lease_world.manager.renew(stale)
    with pytest.raises(ClaimLost):
        lease_world.manager.release_unstarted(stale)
    with lease_world.session_factory() as stale_result_session:
        with stale_result_session.begin():
            with pytest.raises(ClaimLost):
                lease_world.manager.require_owned(stale_result_session, stale)
    assert lease_world.manager.claim_candidate(second.id, worker_id="worker-c") is None


def test_concurrent_recovery_workers_recover_an_expired_lease_once(lease_world):
    delivery, = lease_world.add_order("order-1", 1)
    assert lease_world.manager.claim_candidate(delivery.id, worker_id="worker-a") is not None
    lease_world.expire(delivery.id)
    barrier = Barrier(2)

    def recover():
        barrier.wait()
        return lease_world.manager.recover_expired()

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(lambda _: recover(), range(2)))
    recovered_ids = [delivery_id for result in results for delivery_id in result]
    assert recovered_ids == [delivery.id]
    assert lease_world.delivery(delivery.id).status == DeliveryStatus.RETRY_WAIT


def test_recovery_batch_is_bounded(lease_world):
    rows = [lease_world.add_order(f"order-{i}", 1)[0] for i in range(3)]
    claims = [lease_world.manager.claim_candidate(row.id, worker_id=f"worker-{i}") for i, row in enumerate(rows)]
    assert all(claim is not None for claim in claims)
    for row in rows:
        lease_world.expire(row.id)
    recovered = lease_world.manager.recover_expired(limit=2)
    assert len(recovered) == 2
    assert len(lease_world.manager.expired_claims()) == 1


def test_shutdown_stops_claims_and_releases_unstarted_work(lease_world):
    delivery, = lease_world.add_order("order-1", 1)
    lifecycle = WorkerLifecycle(lease_world.manager)
    claim = lifecycle.claim_next(worker_id="worker-a")
    assert claim is not None
    report = lifecycle.shutdown(grace_period_seconds=0)
    assert report.released_unstarted == (delivery.id,)
    assert lifecycle.claim_next(worker_id="worker-a") is None
    with pytest.raises(WorkerStopping):
        lifecycle.mark_started(claim)
    assert lease_world.delivery(delivery.id).status == DeliveryStatus.PENDING


def test_shutdown_waits_for_started_work_to_finish(lease_world):
    delivery, = lease_world.add_order("order-1", 1)
    lifecycle = WorkerLifecycle(lease_world.manager)
    claim = lifecycle.claim_next(worker_id="worker-a")
    assert claim is not None
    lifecycle.mark_started(claim)

    def finish_after_short_work():
        sleep(0.05)
        lifecycle.finished(claim)

    with ThreadPoolExecutor(max_workers=1) as pool:
        future = pool.submit(finish_after_short_work)
        report = lifecycle.shutdown(grace_period_seconds=2)
        future.result()
    assert report.unfinished_started == ()
    assert report.released_unstarted == ()
    assert lease_world.delivery(delivery.id).status == DeliveryStatus.PROCESSING


def test_shutdown_leaves_unfinished_started_work_recoverable(lease_world):
    delivery, = lease_world.add_order("order-1", 1)
    lifecycle = WorkerLifecycle(lease_world.manager)
    claim = lifecycle.claim_next(worker_id="worker-a")
    assert claim is not None
    lifecycle.mark_started(claim)
    report = lifecycle.shutdown(grace_period_seconds=0)
    assert report.unfinished_started == (delivery.id,)
    assert lease_world.delivery(delivery.id).status == DeliveryStatus.PROCESSING
    lease_world.expire(delivery.id)
    assert lease_world.manager.recover_expired() == [delivery.id]


def test_claim_time_uses_postgres_clock_and_timestamp_is_aware(lease_world):
    delivery, = lease_world.add_order("order-1", 1)
    before = datetime.now(UTC)
    claim = lease_world.manager.claim_candidate(delivery.id, worker_id="worker-a")
    after = datetime.now(UTC)
    assert claim is not None
    assert before < claim.lease_until < after + timedelta(seconds=120)


def test_claim_contention_and_expiry_recovery_metrics_at_3000_deliveries(lease_world):
    key_count = 100
    sequences_per_key = 30
    now = lease_world.now
    event_rows = []
    delivery_rows = []
    stream_rows = []
    expired_tail_ids = []
    candidate_ids = []
    for key_num in range(key_count):
        key = f"volume-order-{key_num}"
        stream_rows.append({
            "tenant_id": lease_world.tenant.id,
            "partition_key": key,
            "contiguous_sequence": sequences_per_key,
        })
        for sequence in range(1, sequences_per_key + 1):
            event_id = uuid4()
            delivery_id = uuid4()
            event_rows.append({
                "id": event_id,
                "tenant_id": lease_world.tenant.id,
                "producer_event_id": f"volume-{key_num}-{sequence}",
                "partition_key": key,
                "sequence_no": sequence,
                "event_type": "VOLUME",
                "payload": {},
                "occurred_at": now,
            })
            is_tail = sequence == sequences_per_key
            is_expired = is_tail and key_num >= key_count // 2
            status = (
                "PROCESSING" if is_expired else
                "PENDING" if is_tail else
                "DELIVERED"
            )
            values = {
                "id": delivery_id,
                "tenant_id": lease_world.tenant.id,
                "event_id": event_id,
                "endpoint_id": lease_world.endpoint.id,
                "partition_key": key,
                "sequence_no": sequence,
                "status": status,
                "attempt_count": 0,
                "created_at": now + timedelta(microseconds=key_num),
                "updated_at": now,
            }
            if is_expired:
                values.update(
                    locked_by=f"abandoned-{key_num}:oldtoken",
                    lease_until=now - timedelta(seconds=1),
                )
                expired_tail_ids.append(delivery_id)
            elif is_tail:
                candidate_ids.append(delivery_id)
            delivery_rows.append(values)
    lease_world.session.execute(insert(Event), event_rows)
    lease_world.session.execute(insert(EventStream), stream_rows)
    lease_world.session.execute(insert(Delivery), delivery_rows)
    lease_world.session.commit()
    for table in ("deliveries", "events", "endpoints", "event_streams"):
        lease_world.session.execute(text(f"ANALYZE {table}"))
    lease_world.session.commit()

    candidate_query = eligible_delivery_statement(now=now, tenant_id=lease_world.tenant.id)
    literal_sql = candidate_query.compile(
        dialect=postgresql.dialect(), compile_kwargs={"literal_binds": True}
    )
    with lease_world.session_factory() as plan_session:
        candidate_plan = plan_session.execute(
            text(f"EXPLAIN (ANALYZE, BUFFERS, FORMAT TEXT) {literal_sql}")
        ).scalars().all()
    candidate_exec_ms = next(
        float(line.split(":", 1)[1].strip().split()[0])
        for line in candidate_plan
        if line.strip().startswith("Execution Time:")
    )

    claim_start = perf_counter()
    claim = lease_world.manager.claim_next(worker_id="perf-worker")
    claim_ms = (perf_counter() - claim_start) * 1000
    assert claim is not None and claim.delivery_id in candidate_ids

    contended_candidate = next(delivery_id for delivery_id in candidate_ids if delivery_id != claim.delivery_id)
    with lease_world.session_factory() as lock_session:
        with lock_session.begin():
            row = lock_session.get(Delivery, contended_candidate)
            assert lock_session.scalar(lease_world.manager._ordering_lock_statement(row)) is True
            contention_start = perf_counter()
            assert lease_world.manager.claim_candidate(
                contended_candidate, worker_id="contended-worker"
            ) is None
            contention_ms = (perf_counter() - contention_start) * 1000

    recovery_statement = (
        select(Delivery.id)
        .where(
            Delivery.status == DeliveryStatus.PROCESSING,
            Delivery.lease_until <= func.clock_timestamp(),
        )
        .order_by(Delivery.lease_until, Delivery.id)
        .limit(100)
        .with_for_update(skip_locked=True)
    )
    recovery_sql = recovery_statement.compile(
        dialect=postgresql.dialect(), compile_kwargs={"literal_binds": True}
    )
    with lease_world.session_factory() as plan_session:
        recovery_plan = plan_session.execute(
            text(f"EXPLAIN (ANALYZE, BUFFERS, FORMAT TEXT) {recovery_sql}")
        ).scalars().all()
    recovery_exec_ms = next(
        float(line.split(":", 1)[1].strip().split()[0])
        for line in recovery_plan
        if line.strip().startswith("Execution Time:")
    )
    recovery_start = perf_counter()
    recovered = lease_world.manager.recover_expired(limit=100)
    recovery_ms = (perf_counter() - recovery_start) * 1000
    assert set(recovered) == set(expired_tail_ids)
    print(
        "lease performance (3000 deliveries): "
        f"eligibility_explain={candidate_exec_ms:.3f}ms "
        f"claim_call={claim_ms:.3f}ms "
        f"contended_claim_call={contention_ms:.3f}ms "
        f"recovery_explain={recovery_exec_ms:.3f}ms "
        f"recover_50_expired={recovery_ms:.3f}ms"
    )
    print("claim plan:\n" + "\n".join(candidate_plan))
    print("recovery plan:\n" + "\n".join(recovery_plan))
