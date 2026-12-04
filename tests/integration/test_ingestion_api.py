import os
import uuid

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import create_engine, select
from sqlalchemy.orm import Session

from app.auth.credentials import generate_api_key, hash_api_key
from app.core.database import get_db
from app.main import app
from app.models.shared import Delivery, Endpoint, Event, EventStream, Outbox, Subscription, Tenant, TenantSchedulingState


@pytest.fixture
def api_db():
    url = os.getenv("TEST_DATABASE_URL") or os.getenv("DATABASE_URL")
    if not url:
        pytest.skip("DATABASE_URL must point to migrated PostgreSQL for ingestion API tests")
    engine = create_engine(url, pool_pre_ping=True)
    tenant_id, key = uuid.uuid4(), generate_api_key()
    with Session(engine) as db:
        db.add(Tenant(id=tenant_id, name="api-test", api_key_hash=hash_api_key(key)))
        db.commit()

    def override_db():
        with Session(engine, expire_on_commit=False) as db:
            yield db

    app.dependency_overrides[get_db] = override_db
    yield TestClient(app), engine, tenant_id, key
    app.dependency_overrides.clear()
    with Session(engine) as db:
        db.query(Outbox).filter(Outbox.tenant_id == tenant_id).delete()
        db.query(Delivery).filter(Delivery.tenant_id == tenant_id).delete()
        db.query(Event).filter(Event.tenant_id == tenant_id).delete()
        db.query(EventStream).filter(EventStream.tenant_id == tenant_id).delete()
        db.query(Subscription).filter(Subscription.tenant_id == tenant_id).delete()
        db.query(Endpoint).filter(Endpoint.tenant_id == tenant_id).delete()
        db.query(TenantSchedulingState).filter(TenantSchedulingState.tenant_id == tenant_id).delete()
        db.query(Tenant).filter(Tenant.id == tenant_id).delete()
        db.commit()
    engine.dispose()


def body(**overrides):
    value = {"event_id": "api-event", "event_type": "ORDER_PAID", "order_id": "api-orders",
             "sequence": 1, "payload": {"value": 1}}
    value.update(overrides)
    return value


def test_api_auth_validation_commit_fanout_and_idempotency(api_db):
    client, engine, tenant_id, key = api_db
    assert client.post("/v1/events", json=body()).status_code == 401
    assert client.post("/v1/events", headers={"X-API-Key": "invalid"}, json=body()).status_code == 401
    with Session(engine) as db:
        endpoint = Endpoint(id=uuid.uuid4(), tenant_id=tenant_id, name="api-endpoint",
                            url="https://receiver.example", is_active=True)
        db.add(endpoint)
        db.flush()
        db.add(Subscription(id=uuid.uuid4(), tenant_id=tenant_id, endpoint_id=endpoint.id,
                            event_type="ORDER_PAID", is_active=True))
        db.commit()

    headers = {"X-API-Key": key}
    assert client.post("/v1/events", headers=headers, json=body(sequence=0)).status_code == 422
    first = client.post("/v1/events", headers=headers, json=body(tenant_id=str(uuid.uuid4())))
    assert first.status_code == 422
    first = client.post("/v1/events", headers=headers, json=body())
    assert first.status_code == 202
    response = first.json()
    assert response["duplicate"] is False and len(response["delivery_ids"]) == 1
    event_id = uuid.UUID(response["event_id"])
    with Session(engine) as db:
        assert db.get(Event, event_id) is not None
        assert len(db.scalars(select(Delivery).where(Delivery.event_id == event_id)).all()) == 1
        outbox = db.scalar(select(Outbox).where(Outbox.event_id == event_id))
        assert outbox is not None and outbox.published_at is None
    retry = client.post("/v1/events", headers=headers, json=body())
    assert retry.status_code == 202 and retry.json()["duplicate"] is True
    conflict = client.post("/v1/events", headers=headers, json=body(event_id="different"))
    assert conflict.status_code == 409
