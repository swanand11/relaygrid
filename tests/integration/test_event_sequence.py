import os
import uuid
from concurrent.futures import ThreadPoolExecutor

import pytest
from sqlalchemy import create_engine, select
from sqlalchemy.orm import Session

from app.auth.schemas import TenantContext
from app.models.shared import Delivery, Event, EventStream, Outbox, Tenant
from app.schemas.shared import ProducerEventRequest
from app.services.event_ingestion import EventConflict, ingest_event


@pytest.fixture
def pg_session_factory():
    url = os.getenv("TEST_DATABASE_URL")
    if not url:
        pytest.skip("TEST_DATABASE_URL must point to PostgreSQL for sequence integration tests")
    engine = create_engine(url, pool_pre_ping=True)
    yield lambda: Session(engine, expire_on_commit=False)
    engine.dispose()


@pytest.fixture
def identity(pg_session_factory):
    tenant_id = uuid.uuid4()
    with pg_session_factory() as db:
        db.add(Tenant(id=tenant_id, name="sequence-test", api_key_hash=str(uuid.uuid4())))
        db.commit()
    yield TenantContext(tenant_id=tenant_id, tenant_name="sequence-test", base_weight=1)
    with pg_session_factory() as db:
        db.query(Outbox).filter(Outbox.tenant_id == tenant_id).delete()
        db.query(Delivery).filter(Delivery.tenant_id == tenant_id).delete()
        db.query(Event).filter(Event.tenant_id == tenant_id).delete()
        db.query(EventStream).filter(EventStream.tenant_id == tenant_id).delete()
        db.query(Tenant).filter(Tenant.id == tenant_id).delete()
        db.commit()


def request(n, event_id=None, key="stream"):
    return ProducerEventRequest(event_id=event_id or f"evt-{n}", event_type="ORDER_PAID",
                                order_id=key, sequence=n, payload={"n": n})


def send(factory, ctx, req):
    with factory() as db:
        return ingest_event(db, ctx, req)


def test_out_of_order_gap_fill_duplicate_and_conflict(pg_session_factory, identity):
    factory, ctx = pg_session_factory, identity
    send(factory, ctx, request(1))
    send(factory, ctx, request(3))
    with factory() as db:
        cursor = db.get(EventStream, (ctx.tenant_id, "stream"))
        assert cursor.contiguous_sequence == 1
    assert send(factory, ctx, request(2)).duplicate is False
    with factory() as db:
        assert db.get(EventStream, (ctx.tenant_id, "stream")).contiguous_sequence == 3
        assert len(db.scalars(select(Event).where(Event.tenant_id == ctx.tenant_id)).all()) == 3
    assert send(factory, ctx, request(2)).duplicate is True
    with pytest.raises(EventConflict):
        send(factory, ctx, request(2, event_id="different"))


def test_streams_are_isolated_by_partition_and_tenant(pg_session_factory, identity):
    factory = pg_session_factory
    other = TenantContext(tenant_id=uuid.uuid4(), tenant_name="other", base_weight=1)
    with factory() as db:
        db.add(Tenant(id=other.tenant_id, name="other", api_key_hash=str(uuid.uuid4())))
        db.commit()
    # The second tenant is scoped to this test and cleaned in its own finally path.
    send(factory, identity, request(2))
    send(factory, identity, request(1, key="other-key"))
    send(factory, other, request(1))
    with factory() as db:
        assert db.get(EventStream, (identity.tenant_id, "stream")).contiguous_sequence == 0
        assert db.get(EventStream, (identity.tenant_id, "other-key")).contiguous_sequence == 1
        assert db.get(EventStream, (other.tenant_id, "stream")).contiguous_sequence == 1
        db.query(Outbox).filter(Outbox.tenant_id == other.tenant_id).delete()
        db.query(Event).filter(Event.tenant_id == other.tenant_id).delete()
        db.query(EventStream).filter(EventStream.tenant_id == other.tenant_id).delete()
        db.query(Tenant).filter(Tenant.id == other.tenant_id).delete()
        db.commit()


def test_concurrent_first_events_serialize_and_same_sequence_conflicts(pg_session_factory, identity):
    factory, ctx = pg_session_factory, identity
    with ThreadPoolExecutor(max_workers=8) as pool:
        results = list(pool.map(lambda n: send(factory, ctx, request(n)), range(1, 9)))
    assert len(results) == 8
    with factory() as db:
        assert db.get(EventStream, (ctx.tenant_id, "stream")).contiguous_sequence == 8

    same = request(9, event_id="same")
    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [pool.submit(send, factory, ctx, same) for _ in range(2)]
        results = [f.result() for f in futures]
    assert sum(result.duplicate for result in results) == 1
    with factory() as db:
        assert len(db.scalars(select(Event).where(Event.tenant_id == ctx.tenant_id,
                                                  Event.sequence_no == 9)).all()) == 1
