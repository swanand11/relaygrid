from __future__ import annotations

from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid4

import pytest
from sqlalchemy import func, insert, select, text
from sqlalchemy.dialects import postgresql
from sqlalchemy.exc import IntegrityError

from app.delivery.eligibility.queries import eligible_delivery_statement
from app.delivery.eligibility.repository import (
    find_next_eligible_delivery,
    is_producer_sequence_contiguous,
    list_eligible_deliveries_by_tenant,
)
from app.models import Delivery, DeliveryStatus, Endpoint, Event, EventStream, Tenant


@pytest.fixture
def world(pg_session):
    now = datetime.now(UTC)
    tenant = Tenant(name="tenant-a", api_key_hash=f"hash-{uuid4()}")
    pg_session.add(tenant)
    pg_session.flush()
    endpoint_a = Endpoint(tenant_id=tenant.id, name="endpoint-a", url="http://a.invalid")
    endpoint_b = Endpoint(tenant_id=tenant.id, name="endpoint-b", url="http://b.invalid")
    pg_session.add_all([endpoint_a, endpoint_b])
    pg_session.flush()

    class World:
        def __init__(self):
            self.session = pg_session
            self.now = now
            self.tenant = tenant
            self.endpoint_a = endpoint_a
            self.endpoint_b = endpoint_b

        def add_tenant(self, name: str):
            row = Tenant(name=name, api_key_hash=f"hash-{uuid4()}")
            self.session.add(row)
            self.session.flush()
            return row

        def add_endpoint(self, owner: Tenant, name: str, *, active: bool = True):
            row = Endpoint(
                tenant_id=owner.id,
                name=name,
                url=f"http://{name}.invalid",
                is_active=active,
            )
            self.session.add(row)
            self.session.flush()
            return row

        def set_watermark(self, owner: Tenant, key: str, sequence: int):
            row = self.session.get(EventStream, (owner.id, key))
            if row is None:
                row = EventStream(
                    tenant_id=owner.id,
                    partition_key=key,
                    contiguous_sequence=sequence,
                )
                self.session.add(row)
            else:
                row.contiguous_sequence = sequence
            self.session.flush()
            return row

        def add_delivery(
            self,
            owner: Tenant,
            endpoint: Endpoint,
            key: str,
            sequence: int,
            *,
            status: DeliveryStatus = DeliveryStatus.PENDING,
            next_attempt_at: datetime | None = None,
            producer_event_id: str | None = None,
            event_type: str | None = None,
        ) -> Delivery:
            event = self.add_event(
                owner,
                key,
                sequence,
                producer_event_id=producer_event_id,
                event_type=event_type,
            )
            return self.add_existing_event_delivery(
                owner, endpoint, event, status=status, next_attempt_at=next_attempt_at
            )

        def add_event(
            self,
            owner: Tenant,
            key: str,
            sequence: int,
            *,
            producer_event_id: str | None = None,
            event_type: str | None = None,
        ) -> Event:
            event = Event(
                tenant_id=owner.id,
                producer_event_id=producer_event_id or f"event-{uuid4()}",
                partition_key=key,
                sequence_no=sequence,
                event_type=event_type or f"TYPE_{sequence}",
                payload={"sequence": sequence},
                occurred_at=self.now,
            )
            self.session.add(event)
            self.session.flush()
            return event

        def add_existing_event_delivery(
            self,
            owner: Tenant,
            endpoint: Endpoint,
            event: Event,
            *,
            status: DeliveryStatus = DeliveryStatus.PENDING,
            next_attempt_at: datetime | None = None,
        ) -> Delivery:
            delivery = Delivery(
                tenant_id=owner.id,
                event_id=event.id,
                endpoint_id=endpoint.id,
                partition_key=event.partition_key,
                sequence_no=event.sequence_no,
                status=status,
                next_attempt_at=next_attempt_at,
            )
            self.session.add(delivery)
            self.session.flush()
            return delivery

        def candidates(self, owner_id: UUID | None = None):
            return list(
                self.session.scalars(
                    eligible_delivery_statement(now=self.now, tenant_id=owner_id).order_by(
                        Delivery.partition_key, Delivery.sequence_no
                    )
                )
            )

    return World()


def test_delivered_predecessor_releases_next_pending(world):
    world.set_watermark(world.tenant, "order-42", 2)
    world.add_delivery(world.tenant, world.endpoint_a, "order-42", 1, status=DeliveryStatus.DELIVERED)
    second = world.add_delivery(world.tenant, world.endpoint_a, "order-42", 2)
    assert [d.id for d in world.candidates()] == [second.id]


def test_pending_predecessor_blocks_later_delivery(world):
    world.set_watermark(world.tenant, "order-42", 2)
    first = world.add_delivery(world.tenant, world.endpoint_a, "order-42", 1)
    second = world.add_delivery(world.tenant, world.endpoint_a, "order-42", 2)
    assert [d.id for d in world.candidates()] == [first.id]


def test_due_retry_wait_can_be_candidate_after_delivered_predecessor(world):
    world.set_watermark(world.tenant, "order-42", 2)
    world.add_delivery(world.tenant, world.endpoint_a, "order-42", 1, status=DeliveryStatus.DELIVERED)
    due = world.add_delivery(
        world.tenant,
        world.endpoint_a,
        "order-42",
        2,
        status=DeliveryStatus.RETRY_WAIT,
        next_attempt_at=world.now,
    )
    assert [d.id for d in world.candidates()] == [due.id]


def test_future_retry_wait_is_not_eligible(world):
    world.set_watermark(world.tenant, "order-42", 2)
    world.add_delivery(world.tenant, world.endpoint_a, "order-42", 1, status=DeliveryStatus.DELIVERED)
    future = world.add_delivery(
        world.tenant,
        world.endpoint_a,
        "order-42",
        2,
        status=DeliveryStatus.RETRY_WAIT,
        next_attempt_at=world.now + timedelta(minutes=1),
    )
    assert future.id not in {d.id for d in world.candidates()}


@pytest.mark.parametrize("blocking_status", [DeliveryStatus.RETRY_WAIT, DeliveryStatus.PROCESSING, DeliveryStatus.DLQ])
def test_unresolved_predecessor_statuses_block_later_delivery(world, blocking_status):
    world.set_watermark(world.tenant, "order-42", 2)
    world.add_delivery(
        world.tenant,
        world.endpoint_a,
        "order-42",
        1,
        status=blocking_status,
        next_attempt_at=world.now if blocking_status == DeliveryStatus.RETRY_WAIT else None,
    )
    later = world.add_delivery(world.tenant, world.endpoint_a, "order-42", 2)
    assert later.id not in {d.id for d in world.candidates()}


def test_dlq_replay_remains_blocking_until_replay_succeeds(world):
    world.set_watermark(world.tenant, "order-42", 2)
    failed = world.add_delivery(
        world.tenant, world.endpoint_a, "order-42", 1, status=DeliveryStatus.DLQ
    )
    later = world.add_delivery(world.tenant, world.endpoint_a, "order-42", 2)
    assert later.id not in {d.id for d in world.candidates()}
    failed.status = DeliveryStatus.RETRY_WAIT
    failed.next_attempt_at = world.now
    world.session.flush()
    assert later.id not in {d.id for d in world.candidates()}
    failed.status = DeliveryStatus.DELIVERED
    failed.next_attempt_at = None
    world.session.flush()
    assert [d.id for d in world.candidates()] == [later.id]


def test_different_partition_keys_progress_independently(world):
    world.set_watermark(world.tenant, "order-42", 2)
    world.set_watermark(world.tenant, "order-43", 1)
    world.add_delivery(world.tenant, world.endpoint_a, "order-42", 1)
    blocked_later = world.add_delivery(world.tenant, world.endpoint_a, "order-42", 2)
    independent = world.add_delivery(world.tenant, world.endpoint_a, "order-43", 1)
    candidate_ids = {d.id for d in world.candidates()}
    assert independent.id in candidate_ids
    assert blocked_later.id not in candidate_ids


def test_different_endpoints_progress_independently(world):
    world.set_watermark(world.tenant, "order-42", 2)
    event = world.add_event(world.tenant, "order-42", 1)
    world.add_existing_event_delivery(world.tenant, world.endpoint_a, event, status=DeliveryStatus.DLQ)
    independent = world.add_existing_event_delivery(world.tenant, world.endpoint_b, event)
    assert [d.id for d in world.candidates()] == [independent.id]


def test_tenant_filtering_and_independence(world):
    other_tenant = world.add_tenant("tenant-b")
    other_endpoint = world.add_endpoint(other_tenant, "endpoint-b")
    world.set_watermark(world.tenant, "order-42", 1)
    world.set_watermark(other_tenant, "order-42", 1)
    world.add_delivery(world.tenant, world.endpoint_a, "order-42", 1, status=DeliveryStatus.DLQ)
    candidate = world.add_delivery(other_tenant, other_endpoint, "order-42", 1)
    assert [d.id for d in world.candidates(other_tenant.id)] == [candidate.id]
    assert world.candidates(world.tenant.id) == []


def test_producer_sequence_gap_blocks_later_events_without_delivery_row(world):
    world.set_watermark(world.tenant, "order-42", 1)
    world.add_delivery(world.tenant, world.endpoint_a, "order-42", 1, status=DeliveryStatus.DELIVERED)
    third = world.add_delivery(world.tenant, world.endpoint_a, "order-42", 3)
    assert not is_producer_sequence_contiguous(
        world.session, tenant_id=world.tenant.id, partition_key="order-42", sequence_no=3
    )
    assert third.id not in {d.id for d in world.candidates()}


def test_filling_gap_advances_watermark_and_releases_sparse_endpoint_delivery(world):
    world.set_watermark(world.tenant, "order-42", 1)
    world.add_delivery(world.tenant, world.endpoint_a, "order-42", 1, status=DeliveryStatus.DELIVERED)
    third = world.add_delivery(world.tenant, world.endpoint_a, "order-42", 3)
    # Sequence 2 was accepted but this endpoint did not subscribe to its event type.
    gap_event = Event(
        tenant_id=world.tenant.id,
        producer_event_id=f"unsubscribed-{uuid4()}",
        partition_key="order-42",
        sequence_no=2,
        event_type="UNSUBSCRIBED_TYPE",
        payload={},
        occurred_at=world.now,
    )
    world.session.add(gap_event)
    world.session.flush()
    world.set_watermark(world.tenant, "order-42", 3)
    assert is_producer_sequence_contiguous(
        world.session, tenant_id=world.tenant.id, partition_key="order-42", sequence_no=3
    )
    assert [d.id for d in world.candidates()] == [third.id]


def test_sparse_subscription_does_not_infer_delivery_sequence_gap(world):
    world.set_watermark(world.tenant, "order-42", 3)
    first = world.add_delivery(world.tenant, world.endpoint_a, "order-42", 1, status=DeliveryStatus.DELIVERED)
    third = world.add_delivery(world.tenant, world.endpoint_a, "order-42", 3)
    assert first.sequence_no == 1
    assert [d.id for d in world.candidates()] == [third.id]


def test_duplicate_producer_event_cannot_add_another_ordering_row(world):
    world.set_watermark(world.tenant, "order-42", 1)
    world.add_delivery(
        world.tenant,
        world.endpoint_a,
        "order-42",
        1,
        producer_event_id="stable-producer-id",
    )
    duplicate = Event(
        tenant_id=world.tenant.id,
        producer_event_id="stable-producer-id",
        partition_key="order-42",
        sequence_no=1,
        event_type="TYPE_1",
        payload={},
        occurred_at=world.now,
    )
    with pytest.raises(IntegrityError):
        with world.session.begin_nested():
            world.session.add(duplicate)
            world.session.flush()
    delivery_count = world.session.scalar(
        select(func.count()).select_from(Delivery).where(Delivery.tenant_id == world.tenant.id)
    )
    assert delivery_count == 1


def test_inactive_endpoint_is_excluded_while_other_endpoint_progresses(world):
    world.set_watermark(world.tenant, "order-42", 1)
    world.endpoint_a.is_active = False
    event = world.add_event(world.tenant, "order-42", 1)
    available = world.add_existing_event_delivery(world.tenant, world.endpoint_b, event)
    world.add_existing_event_delivery(world.tenant, world.endpoint_a, event)
    assert [d.id for d in world.candidates()] == [available.id]


def test_multiple_eligible_keys_return_independently_and_group_by_tenant(world):
    world.set_watermark(world.tenant, "order-42", 1)
    world.set_watermark(world.tenant, "order-43", 1)
    first = world.add_delivery(world.tenant, world.endpoint_a, "order-42", 1)
    second = world.add_delivery(world.tenant, world.endpoint_a, "order-43", 1)
    grouped = list_eligible_deliveries_by_tenant(
        world.session, now=world.now, per_tenant_limit=None
    )
    grouped_ids = {d.id for d in grouped[world.tenant.id]}
    assert grouped_ids == {first.id, second.id}
    assert find_next_eligible_delivery(world.session, now=world.now).id in grouped_ids


def test_unresolved_predecessor_prevents_later_candidate(world):
    world.set_watermark(world.tenant, "order-42", 4)
    world.add_delivery(world.tenant, world.endpoint_a, "order-42", 1, status=DeliveryStatus.DELIVERED)
    blocker = world.add_delivery(world.tenant, world.endpoint_a, "order-42", 2, status=DeliveryStatus.DLQ)
    later = world.add_delivery(world.tenant, world.endpoint_a, "order-42", 3)
    candidates = world.candidates()
    assert blocker.id not in {d.id for d in candidates}
    assert later.id not in {d.id for d in candidates}


def test_retry_wait_with_null_timestamp_is_not_eligible(world):
    world.set_watermark(world.tenant, "order-42", 1)
    retry = world.add_delivery(
        world.tenant,
        world.endpoint_a,
        "order-42",
        1,
        status=DeliveryStatus.RETRY_WAIT,
    )
    assert retry.id not in {d.id for d in world.candidates()}


def test_explain_analyze_with_realistic_delivery_volume(world):
    tenant_id = world.tenant.id
    endpoint_id = world.endpoint_a.id
    now = world.now
    key_count = 100
    sequences_per_key = 30
    event_rows = []
    delivery_rows = []
    stream_rows = []
    for key_num in range(key_count):
        key = f"volume-order-{key_num}"
        stream_rows.append({
            "tenant_id": tenant_id,
            "partition_key": key,
            "contiguous_sequence": sequences_per_key,
        })
        for sequence in range(1, sequences_per_key + 1):
            event_id = uuid4()
            event_rows.append({
                "id": event_id,
                "tenant_id": tenant_id,
                "producer_event_id": f"volume-{key_num}-{sequence}",
                "partition_key": key,
                "sequence_no": sequence,
                "event_type": "VOLUME",
                "payload": {},
                "occurred_at": now,
            })
            delivery_rows.append({
                "id": uuid4(),
                "tenant_id": tenant_id,
                "event_id": event_id,
                "endpoint_id": endpoint_id,
                "partition_key": key,
                "sequence_no": sequence,
                "status": "PENDING" if sequence == sequences_per_key else "DELIVERED",
                "attempt_count": 0,
                "created_at": now + timedelta(microseconds=key_num),
                "updated_at": now,
            })
    world.session.execute(insert(Event), event_rows)
    world.session.execute(insert(EventStream), stream_rows)
    world.session.execute(insert(Delivery), delivery_rows)
    world.session.flush()
    for table in ("deliveries", "events", "endpoints", "event_streams"):
        world.session.execute(text(f"ANALYZE {table}"))

    stmt = eligible_delivery_statement(now=now, tenant_id=tenant_id)
    compiled = stmt.compile(
        dialect=postgresql.dialect(), compile_kwargs={"literal_binds": True}
    )
    plan = world.session.execute(
        text(f"EXPLAIN (ANALYZE, BUFFERS, FORMAT TEXT) {compiled}")
    ).scalars().all()
    print("\n".join(plan))
    assert any("Execution Time" in line for line in plan)
    candidates = list(world.session.scalars(stmt))
    assert len(candidates) == key_count
