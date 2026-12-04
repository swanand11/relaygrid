from __future__ import annotations

from collections import Counter
from concurrent.futures import ThreadPoolExecutor
import os
from threading import Barrier
from time import perf_counter
from uuid import uuid4

import pytest
from sqlalchemy import insert, select, text

from app.delivery.leases import LeaseManager
from app.delivery.scheduling import (
    InvalidSchedulerConfiguration,
    TenantFairScheduler,
)
from app.models import (
    Delivery,
    DeliveryStatus,
    Endpoint,
    Event,
    EventStream,
    Tenant,
    TenantSchedulingState,
)


def _add_tenant_work(session, *, name: str, weight: int, count: int):
    tenant = Tenant(
        name=name,
        api_key_hash=f"scheduler-{uuid4()}",
        base_weight=weight,
    )
    session.add(tenant)
    session.flush()
    endpoint = Endpoint(
        tenant_id=tenant.id,
        name=f"endpoint-{uuid4()}",
        url="http://scheduler.invalid",
    )
    session.add(endpoint)
    session.flush()

    streams = []
    events = []
    deliveries = []
    for item in range(count):
        key = f"{name}-{item}"
        event_id = uuid4()
        streams.append(
            {
                "tenant_id": tenant.id,
                "partition_key": key,
                "contiguous_sequence": 1,
            }
        )
        events.append(
            {
                "id": event_id,
                "tenant_id": tenant.id,
                "producer_event_id": f"{key}-{uuid4()}",
                "partition_key": key,
                "sequence_no": 1,
                "event_type": "TEST",
                "payload": {"item": item},
                "occurred_at": tenant.created_at,
            }
        )
        deliveries.append(
            {
                "id": uuid4(),
                "tenant_id": tenant.id,
                "event_id": event_id,
                "endpoint_id": endpoint.id,
                "partition_key": key,
                "sequence_no": 1,
                "status": DeliveryStatus.PENDING,
            }
        )
    if streams:
        session.execute(insert(EventStream), streams)
        session.execute(insert(Event), events)
        session.execute(insert(Delivery), deliveries)
    session.commit()
    return tenant


@pytest.fixture
def scheduler_factory(pg_session, pg_session_factory):
    manager = LeaseManager(pg_session_factory, lease_seconds=60)
    return lambda **kwargs: TenantFairScheduler(
        pg_session_factory, manager, **kwargs
    )


def test_weighted_drr_produces_long_run_ratio(pg_session, scheduler_factory):
    tenants = [
        _add_tenant_work(pg_session, name="weight-four", weight=4, count=12),
        _add_tenant_work(pg_session, name="weight-two", weight=2, count=6),
        _add_tenant_work(pg_session, name="weight-one", weight=1, count=3),
    ]
    scheduler = scheduler_factory()

    counts = Counter()
    for index in range(21):
        claim = scheduler.claim_next(worker_id=f"fair-{index}")
        assert claim is not None
        counts[claim.tenant_id] += 1

    assert counts == {tenants[0].id: 12, tenants[1].id: 6, tenants[2].id: 3}


def test_idle_tenant_credit_is_reset_and_new_tenant_joins(pg_session, scheduler_factory):
    idle = Tenant(name="idle", api_key_hash=f"idle-{uuid4()}", base_weight=20)
    pg_session.add(idle)
    pg_session.flush()
    pg_session.add(
        TenantSchedulingState(
            tenant_id=idle.id, weight=20, quantum=20, deficit=19
        )
    )
    active = _add_tenant_work(pg_session, name="new-active", weight=1, count=1)

    claim = scheduler_factory().claim_next(worker_id="idle-reset")
    assert claim is not None
    assert claim.tenant_id == active.id
    pg_session.expire_all()
    assert pg_session.get(TenantSchedulingState, idle.id).deficit == 0


def test_weight_change_takes_effect_and_resets_previous_deficit(
    pg_session, scheduler_factory
):
    tenant = _add_tenant_work(pg_session, name="weight-change", weight=2, count=2)
    pg_session.add(
        TenantSchedulingState(
            tenant_id=tenant.id, weight=1, quantum=1, deficit=1
        )
    )
    pg_session.execute(
        Tenant.__table__.update()
        .where(Tenant.id == tenant.id)
        .values(base_weight=4)
    )
    pg_session.commit()

    claim = scheduler_factory().claim_next(worker_id="weight-change")
    assert claim is not None
    pg_session.expire_all()
    state = pg_session.get(TenantSchedulingState, tenant.id)
    assert state.weight == 4
    assert state.quantum == 4
    assert state.deficit == 3


def test_scheduler_uses_c2_and_failed_claim_relinquishes_tenant_turn(
    pg_session, pg_session_factory
):
    tenants = [
        _add_tenant_work(pg_session, name="failed-a", weight=3, count=1),
        _add_tenant_work(pg_session, name="failed-b", weight=3, count=1),
    ]

    class FailingLeaseManager:
        attempted = []

        def claim_candidate(self, delivery_id, *, worker_id):
            self.attempted.append(delivery_id)
            return None

    lease_manager = FailingLeaseManager()
    scheduler = TenantFairScheduler(
        pg_session_factory,
        lease_manager,
        max_candidate_scan=2,
    )
    assert scheduler.claim_next(worker_id="fails") is None
    assert len(lease_manager.attempted) == 2
    assert len(set(lease_manager.attempted)) == 2
    pg_session.expire_all()
    states = [pg_session.get(TenantSchedulingState, tenant.id) for tenant in tenants]
    assert all(state is not None and state.deficit == 0 for state in states)


def test_concurrent_scheduler_instances_preserve_state_and_claim_exclusivity(
    pg_session, pg_session_factory
):
    tenants = [
        _add_tenant_work(pg_session, name="concurrent-a", weight=3, count=20),
        _add_tenant_work(pg_session, name="concurrent-b", weight=2, count=20),
    ]
    barrier = Barrier(8)

    def claim(index):
        scheduler = TenantFairScheduler(
            pg_session_factory,
            LeaseManager(pg_session_factory, lease_seconds=60),
        )
        barrier.wait()
        return scheduler.claim_next(worker_id=f"concurrent-{index}")

    with ThreadPoolExecutor(max_workers=8) as pool:
        claims = list(pool.map(claim, range(8)))

    assert all(claim is not None for claim in claims)
    assert len({claim.delivery_id for claim in claims}) == len(claims)
    with pg_session_factory() as session:
        states = session.scalars(select(TenantSchedulingState)).all()
        assert {state.tenant_id for state in states} == {tenant.id for tenant in tenants}
        assert all(state.deficit >= 0 for state in states)


def test_scheduler_rejects_out_of_range_persisted_weight(
    pg_session, pg_session_factory
):
    tenant = _add_tenant_work(pg_session, name="high-weight", weight=1001, count=1)
    scheduler = TenantFairScheduler(
        pg_session_factory,
        LeaseManager(pg_session_factory),
    )
    with pytest.raises(InvalidSchedulerConfiguration):
        scheduler.claim_next(worker_id="invalid-weight")


@pytest.mark.skipif(
    os.getenv("RUN_SCHEDULER_LOAD_TESTS") != "1",
    reason="set RUN_SCHEDULER_LOAD_TESTS=1 to seed the 100k delivery workload",
)
def test_scheduler_100k_delivery_backlog_keeps_small_tenant_schedulable(
    pg_session, pg_session_factory
):
    """Load acceptance probe; prints scheduling latency and service distribution."""
    flood = _add_tenant_work(
        pg_session, name="flood-100k", weight=1, count=100_000
    )
    small = _add_tenant_work(
        pg_session, name="small-continuous", weight=1, count=100
    )
    pg_session.execute(text("ANALYZE deliveries"))
    pg_session.execute(text("ANALYZE events"))
    pg_session.execute(text("ANALYZE event_streams"))
    pg_session.commit()
    scheduler = TenantFairScheduler(
        pg_session_factory,
        LeaseManager(pg_session_factory, lease_seconds=60),
    )

    small_wait_ms = []
    counts = Counter()
    started = perf_counter()
    for index in range(100):
        before = perf_counter()
        claim = scheduler.claim_next(worker_id=f"load-{index}")
        assert claim is not None
        counts[claim.tenant_id] += 1
        if claim.tenant_id == small.id:
            small_wait_ms.append((perf_counter() - before) * 1000)
    elapsed = perf_counter() - started
    print(
        {
            "seeded_flood_deliveries": 100_000,
            "seeded_small_deliveries": 100,
            "claims": sum(counts.values()),
            "small_tenant_claims": counts[small.id],
            "small_tenant_first_claim_ms": small_wait_ms[0] if small_wait_ms else None,
            "small_tenant_p95_claim_call_ms": (
                sorted(small_wait_ms)[int((len(small_wait_ms) - 1) * 0.95)]
                if small_wait_ms
                else None
            ),
            "elapsed_seconds": elapsed,
            "flood_tenant_id": str(flood.id),
        }
    )
    assert counts[small.id] >= 45
