"""Opt-in real PostgreSQL/Kafka integration of API, outbox, worker, and partner."""
from __future__ import annotations

import asyncio
import base64
import json
import os
import time
import uuid
from datetime import UTC, datetime, timedelta

import httpx
import pytest
from cryptography.hazmat.primitives.ciphers.aead import AESGCM
from sqlalchemy import create_engine, func, select
from sqlalchemy.orm import Session, sessionmaker
from fastapi.testclient import TestClient

from app.auth.credentials import generate_api_key, hash_api_key
from app.core.database import get_db
from app.delivery.executor import EndpointUrlPolicy, PinnedAddressRegistry
from app.delivery.worker.config import WorkerConfig
from app.main import app
from app.models import (
    Delivery, DeliveryAttempt, DeliveryResolutionAudit, DeliveryStatus,
    Endpoint, EndpointCircuitBreaker, EndpointCircuitFailure,
    EndpointRateLimitState, EndpointSigningKey, Event, EventStream, Outbox,
    Subscription, Tenant, TenantSchedulingState,
)
from app.services.outbox_publisher import create_kafka_producer
from app.worker_main import create_runtime

pytestmark = pytest.mark.skipif(
    os.getenv("RELAYGRID_E2E") != "1",
    reason="run scripts/test-e2e.sh to start Docker infrastructure and enable this test",
)

_ENCRYPTION_KEY = bytes(range(32))


def _encrypt_secret(endpoint_id: uuid.UUID, key_id: str, secret: bytes) -> bytes:
    nonce = os.urandom(12)
    aad = f"relaygrid:endpoint-signing-key:v1:{endpoint_id}:{key_id}".encode()
    return b"RGK1" + nonce + AESGCM(_ENCRYPTION_KEY).encrypt(nonce, secret, aad)


def test_ingestion_outbox_kafka_worker_multi_endpoint_and_idempotency():
    database_url = os.getenv("TEST_DATABASE_URL") or os.getenv("DATABASE_URL")
    if not database_url:
        pytest.fail("DATABASE_URL or TEST_DATABASE_URL is required")
    engine = create_engine(database_url, pool_pre_ping=True)
    factory = sessionmaker(engine, expire_on_commit=False)
    tenant_id = uuid.uuid4()
    api_key = generate_api_key()
    encryption_key_b64 = base64.b64encode(_ENCRYPTION_KEY).decode()
    seen_delivery_ids: list[str] = []
    processed_notifications: list[tuple[uuid.UUID, tuple[uuid.UUID, ...]]] = []
    mock_partner = httpx.MockTransport(
        lambda request: _accept_partner_request(request, seen_delivery_ids)
    )
    async_client = httpx.AsyncClient(transport=mock_partner)
    endpoint_ids: list[uuid.UUID] = []

    with Session(engine) as session:
        session.add(Tenant(id=tenant_id, name=f"e2e-{tenant_id}", api_key_hash=hash_api_key(api_key)))
        session.flush()
        now = datetime.now(UTC)
        for index in range(2):
            endpoint = Endpoint(
                id=uuid.uuid4(), tenant_id=tenant_id, name=f"e2e-partner-{index}",
                url="https://partner.example/webhook",
            )
            session.add(endpoint)
            session.flush()
            endpoint_ids.append(endpoint.id)
            session.add(Subscription(
                id=uuid.uuid4(), tenant_id=tenant_id, endpoint_id=endpoint.id,
                event_type="ORDER_PAID", is_active=True,
            ))
            session.add(EndpointSigningKey(
                id=uuid.uuid4(), endpoint_id=endpoint.id, key_id="e2e-key",
                encrypted_secret=_encrypt_secret(endpoint.id, "e2e-key", b"e2e-partner-secret"),
                is_active=True, valid_from=now - timedelta(minutes=1), valid_until=None,
            ))
        session.commit()

    def override_db():
        with factory() as session:
            yield session

    app.dependency_overrides[get_db] = override_db
    config = WorkerConfig(
        database_url=database_url,
        signing_key_b64=encryption_key_b64,
        max_in_flight=4,
        lease_seconds=10,
        lease_renew_interval_seconds=2,
        http_timeout_seconds=3,
        shutdown_grace_seconds=4,
        recovery_interval_seconds=.2,
        recovery_batch_size=20,
        poll_min_seconds=.01,
        poll_max_seconds=.05,
        kafka_bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"),
        kafka_topic=os.getenv("KAFKA_OUTBOX_TOPIC", "relaygrid.events"),
        kafka_group_id=f"relaygrid-e2e-{tenant_id}",
    )
    policy = EndpointUrlPolicy(
        PinnedAddressRegistry(),
        resolver=lambda _host, _port: _public_test_address(),
    )
    runtime, runtime_engine = create_runtime(
        config,
        url_policy=policy,
        client=async_client,
        handoff_callback=lambda event, delivery_ids: processed_notifications.append((event, delivery_ids)),
    )
    event_id = f"e2e-{uuid.uuid4()}"
    request_body = {
        "event_id": event_id,
        "event_type": "ORDER_PAID",
        "order_id": f"e2e-order-{uuid.uuid4()}",
        "sequence": 1,
        "payload": {"amount": 42},
    }
    try:
        with TestClient(app) as client:
            first = client.post("/v1/events", headers={"X-API-Key": api_key}, json=request_body)
            assert first.status_code == 202, first.text
            accepted = first.json()
            assert accepted["duplicate"] is False
            assert len(accepted["delivery_ids"]) == 2
            retry = client.post("/v1/events", headers={"X-API-Key": api_key}, json=request_body)
            assert retry.status_code == 202 and retry.json()["duplicate"] is True

            async def run_worker_and_verify():
                await runtime.start()
                try:
                    deadline = time.monotonic() + 30
                    statuses: list[DeliveryStatus] = []
                    while time.monotonic() < deadline:
                        with factory() as session:
                            statuses = list(session.scalars(
                                select(Delivery.status).where(
                                    Delivery.id.in_([uuid.UUID(x) for x in accepted["delivery_ids"]])
                                )
                            ).all())
                        if len(statuses) == 2 and all(x == DeliveryStatus.DELIVERED for x in statuses):
                            break
                        await asyncio.sleep(.05)
                    assert statuses == [DeliveryStatus.DELIVERED, DeliveryStatus.DELIVERED]
                    assert sorted(seen_delivery_ids) == sorted(accepted["delivery_ids"])
                    event_uuid = uuid.UUID(accepted["event_id"])
                    handoff_deadline = time.monotonic() + 15
                    while time.monotonic() < handoff_deadline and not any(
                        observed == event_uuid for observed, _ in processed_notifications
                    ):
                        await asyncio.sleep(.05)
                    matching_handoffs = [
                        ids for observed, ids in processed_notifications if observed == event_uuid
                    ]
                    assert matching_handoffs and set(matching_handoffs[0]) == {
                        uuid.UUID(delivery_id) for delivery_id in accepted["delivery_ids"]
                    }

                    with factory() as session:
                        event = session.scalar(select(Event).where(Event.producer_event_id == event_id))
                        assert event is not None
                        deliveries = list(session.scalars(select(Delivery).where(Delivery.event_id == event.id)).all())
                        outbox = session.scalar(select(Outbox).where(Outbox.event_id == event.id))
                        assert len(deliveries) == 2 and outbox is not None and outbox.published_at is not None
                        assert {str(row.id) for row in deliveries} == set(accepted["delivery_ids"])

                    # Publish the same stable outbox envelope again via the real broker.
                    duplicate_envelope = json.dumps({
                        "outbox_id": str(outbox.id), "event_id": str(outbox.event_id),
                        "tenant_id": str(outbox.tenant_id), "message_type": outbox.message_type,
                    }, separators=(",", ":")).encode()
                    producer = create_kafka_producer()
                    producer.send(
                        config.kafka_topic,
                        key=str(outbox.event_id).encode(),
                        value=duplicate_envelope,
                        timeout=10,
                    )
                    producer.close(timeout=10)
                    duplicate_deadline = time.monotonic() + 15
                    while time.monotonic() < duplicate_deadline:
                        if sum(observed == event_uuid for observed, _ in processed_notifications) >= 2:
                            break
                        await asyncio.sleep(.05)
                    assert sum(observed == event_uuid for observed, _ in processed_notifications) >= 2
                    with factory() as session:
                        assert session.scalar(select(Event).where(Event.producer_event_id == event_id)) is not None
                        assert session.scalar(
                            select(func.count()).select_from(Delivery).where(Delivery.event_id == event.id)
                        ) == 2
                finally:
                    await runtime.stop()

            asyncio.run(run_worker_and_verify())
    finally:
        app.dependency_overrides.clear()
        runtime_engine.dispose()
        asyncio.run(async_client.aclose())
        with Session(engine) as session:
            event_ids = list(session.scalars(select(Event.id).where(Event.tenant_id == tenant_id)).all())
            session.query(Outbox).filter(Outbox.tenant_id == tenant_id).delete(synchronize_session=False)
            session.query(DeliveryAttempt).filter(DeliveryAttempt.delivery_id.in_(
                select(Delivery.id).where(Delivery.tenant_id == tenant_id)
            )).delete(synchronize_session=False)
            session.query(DeliveryResolutionAudit).filter(
                DeliveryResolutionAudit.tenant_id == tenant_id
            ).delete(synchronize_session=False)
            session.query(EndpointCircuitBreaker).filter(
                EndpointCircuitBreaker.endpoint_id.in_(endpoint_ids)
            ).delete(synchronize_session=False)
            session.query(Delivery).filter(Delivery.tenant_id == tenant_id).delete(synchronize_session=False)
            session.query(Event).filter(Event.id.in_(event_ids)).delete(synchronize_session=False)
            session.query(EventStream).filter(EventStream.tenant_id == tenant_id).delete(synchronize_session=False)
            session.query(Subscription).filter(Subscription.tenant_id == tenant_id).delete(synchronize_session=False)
            session.query(EndpointRateLimitState).filter(
                EndpointRateLimitState.endpoint_id.in_(endpoint_ids)
            ).delete(synchronize_session=False)
            session.query(EndpointCircuitFailure).filter(
                EndpointCircuitFailure.endpoint_id.in_(endpoint_ids)
            ).delete(synchronize_session=False)
            session.query(EndpointSigningKey).filter(EndpointSigningKey.endpoint_id.in_(endpoint_ids)).delete(synchronize_session=False)
            session.query(Endpoint).filter(Endpoint.id.in_(endpoint_ids)).delete(synchronize_session=False)
            session.query(TenantSchedulingState).filter(
                TenantSchedulingState.tenant_id == tenant_id
            ).delete(synchronize_session=False)
            session.query(Tenant).filter(Tenant.id == tenant_id).delete(synchronize_session=False)
            session.commit()
        engine.dispose()


def _accept_partner_request(request: httpx.Request, seen: list[str]) -> httpx.Response:
    seen.append(request.headers["X-RelayGrid-Delivery-Id"])
    return httpx.Response(202, json={"accepted": True})


async def _public_test_address() -> tuple[str, ...]:
    # MockTransport handles the actual request; URL policy still validates/pins
    # a globally routable address as it does for a production endpoint.
    return ("93.184.216.34",)
