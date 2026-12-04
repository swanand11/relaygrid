import os
import uuid
from datetime import UTC, datetime

import pytest
from sqlalchemy import create_engine, select
from sqlalchemy.orm import Session

from app.auth.schemas import TenantContext
from app.models.shared import (
    Delivery,
    DeliveryStatus,
    Endpoint,
    Event,
    EventStream,
    Outbox,
    Subscription,
    Tenant,
)
from app.schemas.shared import ProducerEventRequest
from app.services.event_ingestion import EventConflict, ingest_event


@pytest.fixture
def db_factory():
    url = os.getenv("TEST_DATABASE_URL")
    if not url:
        pytest.skip("TEST_DATABASE_URL must point to migrated PostgreSQL for fan-out integration tests")
    engine = create_engine(url, pool_pre_ping=True)
    yield lambda: Session(engine, expire_on_commit=False)
    engine.dispose()


@pytest.fixture
def tenant_context(db_factory):
    tenant_id = uuid.uuid4()
    with db_factory() as db:
        db.add(Tenant(id=tenant_id, name="fanout-test", api_key_hash=str(uuid.uuid4())))
        db.commit()
    context = TenantContext(tenant_id=tenant_id, tenant_name="fanout-test", base_weight=1)
    yield context
    with db_factory() as db:
        db.query(Outbox).filter(Outbox.tenant_id == tenant_id).delete()
        db.query(Delivery).filter(Delivery.tenant_id == tenant_id).delete()
        db.query(Event).filter(Event.tenant_id == tenant_id).delete()
        db.query(EventStream).filter(EventStream.tenant_id == tenant_id).delete()
        db.query(Subscription).filter(Subscription.tenant_id == tenant_id).delete()
        db.query(Endpoint).filter(Endpoint.tenant_id == tenant_id).delete()
        db.query(Tenant).filter(Tenant.id == tenant_id).delete()
        db.commit()


def add_endpoint(db, tenant_id, name, event_type="ORDER_PAID", active=True, sub_active=True):
    endpoint = Endpoint(id=uuid.uuid4(), tenant_id=tenant_id, name=name,
                        url=f"https://{name}.example", is_active=active)
    db.add(endpoint)
    db.flush()
    db.add(Subscription(id=uuid.uuid4(), tenant_id=tenant_id, endpoint_id=endpoint.id,
                        event_type=event_type, is_active=sub_active))
    return endpoint


def event_request(event_id="event-1", key="orders", seq=1, event_type="ORDER_PAID"):
    return ProducerEventRequest(event_id=event_id, event_type=event_type, order_id=key,
                                sequence=seq, payload={"ok": True})


def test_fanout_outbox_empty_subscriptions_and_idempotency(db_factory, tenant_context):
    with db_factory() as db:
        endpoints = [add_endpoint(db, tenant_context.tenant_id, f"ep-{i}") for i in range(2)]
        add_endpoint(db, tenant_context.tenant_id, "inactive-sub", sub_active=False)
        add_endpoint(db, tenant_context.tenant_id, "inactive-endpoint", active=False)
        add_endpoint(db, tenant_context.tenant_id, "other-type", event_type="OTHER")
        db.commit()

    accepted = ingest_event(db_factory(), tenant_context, event_request())
    assert accepted.duplicate is False
    assert len(accepted.deliveries) == 2
    assert {d.endpoint_id for d in accepted.deliveries} == {e.id for e in endpoints}
    assert all(d.status == DeliveryStatus.PENDING and d.attempt_count == 0 for d in accepted.deliveries)

    with db_factory() as db:
        event_row = db.get(Event, accepted.event.id)
        deliveries = db.scalars(select(Delivery).where(Delivery.event_id == accepted.event.id)).all()
        outboxes = db.scalars(select(Outbox).where(Outbox.event_id == accepted.event.id)).all()
        assert event_row.tenant_id == tenant_context.tenant_id
        assert len(deliveries) == 2
        assert len(outboxes) == 1
        assert outboxes[0].tenant_id == tenant_context.tenant_id
        assert outboxes[0].published_at is None

    duplicate = ingest_event(db_factory(), tenant_context, event_request())
    assert duplicate.duplicate is True
    with db_factory() as db:
        assert len(db.scalars(select(Event).where(Event.tenant_id == tenant_context.tenant_id)).all()) == 1
        assert len(db.scalars(select(Delivery).where(Delivery.event_id == accepted.event.id)).all()) == 2
        assert len(db.scalars(select(Outbox).where(Outbox.event_id == accepted.event.id)).all()) == 1

    no_sub = ingest_event(
        db_factory(),
        tenant_context,
        event_request("unmatched", key="other-stream", event_type="UNMATCHED"),
    )
    assert no_sub.event is not None and no_sub.deliveries == ()
    with db_factory() as db:
        outbox = db.scalar(select(Outbox).where(Outbox.event_id == no_sub.event.id))
        assert outbox is not None and outbox.published_at is None


def test_delivery_insert_failure_rolls_back_event_cursor_and_outbox(db_factory, tenant_context):
    with db_factory() as db:
        endpoint = add_endpoint(db, tenant_context.tenant_id, "collision")
        existing_event = Event(
            id=uuid.uuid4(),
            tenant_id=tenant_context.tenant_id,
            producer_event_id="existing-collision",
            partition_key="atomic",
            sequence_no=1,
            event_type="ORDER_PAID",
            payload={},
            occurred_at=datetime.now(UTC),
        )
        db.add(existing_event)
        db.flush()
        db.add(Delivery(id=uuid.uuid4(), tenant_id=tenant_context.tenant_id,
                        event_id=existing_event.id, endpoint_id=endpoint.id,
                        partition_key="atomic", sequence_no=1, status=DeliveryStatus.PENDING,
                        attempt_count=0))
        db.commit()
    # Force the endpoint/partition/sequence unique constraint during the fan-out insert.
    req = event_request("atomic-event", key="atomic", seq=1)
    with pytest.raises(EventConflict):
        ingest_event(db_factory(), tenant_context, req)
    with db_factory() as db:
        assert db.scalar(select(Event).where(Event.tenant_id == tenant_context.tenant_id,
                                             Event.producer_event_id == "atomic-event")) is None
        assert db.get(EventStream, (tenant_context.tenant_id, "atomic")) is None
        assert db.scalar(select(Outbox).where(Outbox.tenant_id == tenant_context.tenant_id,
                                             Outbox.event_id == select(Event.id).where(
                                                 Event.producer_event_id == "atomic-event").scalar_subquery())) is None

