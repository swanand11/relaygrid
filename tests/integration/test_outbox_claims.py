import os
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone

import pytest
from sqlalchemy import create_engine, select
from sqlalchemy.orm import Session, sessionmaker

from app.models.shared import Event, Outbox, Tenant
from app.services.outbox_publisher import claim_batch, mark_published


@pytest.fixture
def db_factory():
    url = os.getenv("TEST_DATABASE_URL")
    if not url:
        pytest.skip("TEST_DATABASE_URL must point to migrated PostgreSQL")
    engine = create_engine(url, pool_pre_ping=True)
    yield sessionmaker(engine, class_=Session, expire_on_commit=False)
    engine.dispose()


@pytest.fixture
def outbox_records(db_factory):
    tenant_id, event_id = uuid.uuid4(), uuid.uuid4()
    with db_factory() as db:
        db.add(Tenant(id=tenant_id, name="outbox-test", api_key_hash=str(uuid.uuid4())))
        db.flush()
        db.add(Event(id=event_id, tenant_id=tenant_id, producer_event_id="outbox-test",
                     partition_key="outbox-test", sequence_no=1, event_type="T", payload={},
                     occurred_at=datetime.now(timezone.utc)))
        db.flush()
        ids = [uuid.uuid4() for _ in range(4)]
        db.add_all([Outbox(id=x, tenant_id=tenant_id, event_id=event_id, message_type="EVENT_ACCEPTED") for x in ids])
        db.commit()
    yield ids
    with db_factory() as db:
        db.query(Outbox).filter(Outbox.id.in_(ids)).delete(synchronize_session=False)
        db.query(Event).filter(Event.id == event_id).delete()
        db.query(Tenant).filter(Tenant.id == tenant_id).delete()
        db.commit()


def test_bounded_concurrent_claims_and_no_overlap(db_factory, outbox_records):
    with ThreadPoolExecutor(max_workers=2) as pool:
        batches = list(pool.map(lambda _: claim_batch(db_factory, batch_size=2), range(2)))
    left, right = [{claim.id for claim in batch} for batch in batches]
    assert len(left) <= 2 and len(right) <= 2
    assert left.isdisjoint(right)
    assert len(left | right) == 4


def test_expired_lease_recovery_and_stale_token_rejection(db_factory, outbox_records):
    claims = claim_batch(db_factory, batch_size=1, lease_seconds=1)
    first = claims[0]
    with db_factory() as db, db.begin():
        row = db.get(Outbox, first.id)
        row.claim_expires_at = datetime.now(timezone.utc) - timedelta(seconds=1)
    recovered = claim_batch(db_factory, batch_size=1)
    assert recovered[0].id == first.id
    assert recovered[0].token != first.token
    assert mark_published(db_factory, first) is False

