from __future__ import annotations

import asyncio
import json
import os
from datetime import UTC, datetime, timedelta
from urllib.parse import unquote
from uuid import uuid4

import httpx
import pytest
from cryptography.hazmat.primitives.ciphers.aead import AESGCM
from sqlalchemy import func, select, text, update

from app.delivery.executor import (
    AesGcmSecretDecryptor,
    EndpointUrlPolicy,
    ExecutionOutcome,
    HttpDeliveryExecutor,
    OutcomeCategory,
    PinnedAddressRegistry,
    canonical_signing_input,
    verify_signature,
)
from app.delivery.leases import LeaseManager
from app.models import (
    Delivery,
    DeliveryAttempt,
    DeliveryStatus,
    Endpoint,
    EndpointSigningKey,
    Event,
    EventStream,
    Tenant,
)


_ENCRYPTION_KEY = bytes(range(32))
_SIGNING_SECRETS = {
    "rotate-old": b"non-production-old-secret",
    "rotate-new": b"non-production-new-secret",
    "expired": b"non-production-expired-secret",
    "inactive": b"non-production-inactive-secret",
}


def _encrypt_secret(endpoint_id, key_id: str, secret: bytes) -> bytes:
    nonce = os.urandom(12)
    aad = f"relaygrid:endpoint-signing-key:v1:{endpoint_id}:{key_id}".encode()
    return b"RGK1" + nonce + AESGCM(_ENCRYPTION_KEY).encrypt(nonce, secret, aad)


def _create_delivery_world(
    session,
    *,
    endpoint_url: str = "https://partner.example/hook?version=1",
    signing_keys: tuple[str, ...] = ("rotate-old", "rotate-new"),
):
    now = datetime.now(UTC)
    tenant = Tenant(
        name=f"executor-{uuid4()}",
        api_key_hash=f"executor-{uuid4()}",
    )
    session.add(tenant)
    session.flush()
    endpoint = Endpoint(
        tenant_id=tenant.id,
        name="partner",
        url=endpoint_url,
    )
    session.add(endpoint)
    session.flush()

    event = Event(
        tenant_id=tenant.id,
        producer_event_id=f"evt-{uuid4()}",
        partition_key="order-42",
        sequence_no=1,
        event_type="ORDER_PAID",
        payload={"amount": 1500, "items": ["café", {"sku": "a-1"}]},
        occurred_at=now,
    )
    session.add(event)
    session.flush()
    session.add(
        EventStream(
            tenant_id=tenant.id,
            partition_key="order-42",
            contiguous_sequence=1,
        )
    )
    delivery = Delivery(
        tenant_id=tenant.id,
        event_id=event.id,
        endpoint_id=endpoint.id,
        partition_key=event.partition_key,
        sequence_no=event.sequence_no,
        status=DeliveryStatus.PENDING,
    )
    session.add(delivery)
    for key_id in signing_keys:
        session.add(
            EndpointSigningKey(
                endpoint_id=endpoint.id,
                key_id=key_id,
                encrypted_secret=_encrypt_secret(
                    endpoint.id, key_id, _SIGNING_SECRETS[key_id]
                ),
                is_active=True,
                valid_from=now - timedelta(days=1),
                valid_until=None,
            )
        )
    if "expired" in _SIGNING_SECRETS:
        session.add(
            EndpointSigningKey(
                endpoint_id=endpoint.id,
                key_id="expired",
                encrypted_secret=_encrypt_secret(
                    endpoint.id, "expired", _SIGNING_SECRETS["expired"]
                ),
                is_active=True,
                valid_from=now - timedelta(days=2),
                valid_until=now - timedelta(days=1),
            )
        )
    if "inactive" in _SIGNING_SECRETS:
        session.add(
            EndpointSigningKey(
                endpoint_id=endpoint.id,
                key_id="inactive",
                encrypted_secret=_encrypt_secret(
                    endpoint.id, "inactive", _SIGNING_SECRETS["inactive"]
                ),
                is_active=False,
                valid_from=now - timedelta(days=1),
                valid_until=None,
            )
        )
    session.commit()
    return tenant, endpoint, event, delivery


def _executor(session_factory, manager, client, *, total_timeout_seconds=5.0):
    async def resolver(host: str, port: int):
        assert host == "partner.example"
        assert port == 443
        return ["93.184.216.34"]

    policy = EndpointUrlPolicy(PinnedAddressRegistry(), resolver=resolver)
    return HttpDeliveryExecutor(
        session_factory,
        manager,
        AesGcmSecretDecryptor(_ENCRYPTION_KEY),
        url_policy=policy,
        client=client,
        total_timeout_seconds=total_timeout_seconds,
        lease_renew_interval_seconds=min(0.2, manager.lease_seconds / 3),
    )


@pytest.fixture
def executor_world(pg_session, pg_session_factory):
    tenant, endpoint, event, delivery = _create_delivery_world(pg_session)
    manager = LeaseManager(pg_session_factory, lease_seconds=2)
    claim = manager.claim_candidate(delivery.id, worker_id="http-executor")
    assert claim is not None
    return {
        "tenant": tenant,
        "endpoint": endpoint,
        "event": event,
        "delivery": delivery,
        "manager": manager,
        "claim": claim,
        "session_factory": pg_session_factory,
    }


def test_exact_signed_json_bytes_and_dual_key_rotation_are_transmitted(executor_world):
    captured = []

    def partner(request: httpx.Request):
        with executor_world["session_factory"]() as session:
            idle_transactions = session.scalar(
                select(func.count())
                .select_from(text("pg_stat_activity"))
                .where(text("state = 'idle in transaction' AND pid <> pg_backend_pid()"))
            )
            assert idle_transactions == 0
            in_flight_attempt = session.scalar(
                select(DeliveryAttempt).where(
                    DeliveryAttempt.delivery_id == executor_world["delivery"].id
                )
            )
            assert in_flight_attempt.finished_at is None
        captured.append(request)
        return httpx.Response(202, json={"accepted": True})

    client = httpx.AsyncClient(transport=httpx.MockTransport(partner))
    executor = _executor(
        executor_world["session_factory"], executor_world["manager"], client
    )
    outcome = asyncio.run(executor.execute(executor_world["claim"]))
    asyncio.run(client.aclose())

    assert isinstance(outcome, ExecutionOutcome)
    assert outcome.category == OutcomeCategory.SUCCESS
    assert outcome.http_status == 202
    assert outcome.attempt_number == 1
    request = captured[0]
    assert request.method == "POST"
    assert request.headers["Content-Type"] == "application/json"
    assert request.headers["X-RelayGrid-Event-Id"] == str(executor_world["event"].id)
    assert request.headers["X-RelayGrid-Delivery-Id"] == str(executor_world["delivery"].id)
    body = request.content
    envelope = json.loads(body)
    assert envelope["payload"] == executor_world["event"].payload
    assert envelope["tenant_id"] == str(executor_world["tenant"].id)
    assert envelope["partition_key"] == "order-42"
    assert "café".encode() in body
    timestamp = request.headers["X-RelayGrid-Timestamp"]
    signing_input = canonical_signing_input(
        timestamp=timestamp,
        method=request.method,
        path_and_query=request.url.raw_path,
        body=body,
    )
    signatures = request.headers.get_list("X-RelayGrid-Signature")
    assert len(signatures) == 2
    key_ids = set()
    for header in signatures:
        fields = dict(field.split("=", 1) for field in header.split(";")[1:])
        key_id = unquote(fields["key_id"])
        key_ids.add(key_id)
        assert fields["algorithm"] == "hmac-sha256"
        assert verify_signature(_SIGNING_SECRETS[key_id], signing_input, fields["signature"])
    assert key_ids == {"rotate-old", "rotate-new"}
    assert "expired" not in str(signatures)
    assert "inactive" not in str(signatures)

    with executor_world["session_factory"]() as session:
        persisted = session.get(Delivery, executor_world["delivery"].id)
        attempt = session.scalar(select(DeliveryAttempt).where(DeliveryAttempt.delivery_id == persisted.id))
        assert persisted.status == DeliveryStatus.PROCESSING
        assert persisted.attempt_count == 1
        assert attempt.finished_at is not None
        assert attempt.http_status == 202
        assert attempt.response_excerpt == '{"accepted":true}'
        assert attempt.duration_ms is not None


def test_delivery_id_remains_stable_and_attempt_number_advances_on_retry(executor_world):
    delivery_ids = []

    def partner(request: httpx.Request):
        delivery_ids.append(request.headers["X-RelayGrid-Delivery-Id"])
        return httpx.Response(200, content=b"ok")

    client = httpx.AsyncClient(transport=httpx.MockTransport(partner))
    executor = _executor(
        executor_world["session_factory"], executor_world["manager"], client
    )
    first_outcome = asyncio.run(executor.execute(executor_world["claim"]))
    with executor_world["session_factory"]() as session, session.begin():
            session.execute(
                update(Delivery)
                .where(Delivery.id == executor_world["delivery"].id)
                .values(
                    status=DeliveryStatus.RETRY_WAIT,
                    next_attempt_at=func.clock_timestamp() - text("interval '1 second'"),
                    locked_by=None,
                    lease_until=None,
                )
            )
    next_claim = executor_world["manager"].claim_candidate(
        executor_world["delivery"].id, worker_id="http-executor-retry"
    )
    assert next_claim is not None
    second_outcome = asyncio.run(executor.execute(next_claim))
    asyncio.run(client.aclose())

    assert first_outcome.attempt_number == 1
    assert second_outcome.attempt_number == 2
    assert delivery_ids == [str(executor_world["delivery"].id)] * 2


@pytest.mark.parametrize(
    ("status", "category", "retry_after"),
    [
        (302, OutcomeCategory.HTTP_REDIRECT, None),
        (400, OutcomeCategory.HTTP_4XX, None),
        (429, OutcomeCategory.HTTP_429, "3"),
        (503, OutcomeCategory.HTTP_5XX, None),
    ],
)
def test_http_status_and_retry_after_are_returned(executor_world, status, category, retry_after):
    def partner(request: httpx.Request):
        return httpx.Response(status, headers={"Retry-After": retry_after} if retry_after else {})

    client = httpx.AsyncClient(transport=httpx.MockTransport(partner))
    executor = _executor(
        executor_world["session_factory"], executor_world["manager"], client
    )
    outcome = asyncio.run(executor.execute(executor_world["claim"]))
    asyncio.run(client.aclose())

    assert outcome.category == category
    assert outcome.http_status == status
    assert outcome.retry_after == retry_after


def test_large_response_excerpt_is_bounded_and_redacted(executor_world):
    def partner(request: httpx.Request):
        return httpx.Response(200, content=b'{"token":"abc123","data":"' + b"x" * 200 + b'"}')

    client = httpx.AsyncClient(transport=httpx.MockTransport(partner))
    executor = _executor(
        executor_world["session_factory"],
        executor_world["manager"],
        client,
    )
    executor.max_response_excerpt_bytes = 64
    outcome = asyncio.run(executor.execute(executor_world["claim"]))
    asyncio.run(client.aclose())

    assert outcome.response_truncated
    assert len(outcome.response_excerpt.encode()) <= 64
    assert "abc123" not in outcome.response_excerpt


def test_missing_valid_signing_key_is_persisted_without_http(executor_world):
    with executor_world["session_factory"]() as session, session.begin():
            session.execute(
                update(EndpointSigningKey)
                .where(EndpointSigningKey.endpoint_id == executor_world["endpoint"].id)
                .values(is_active=False)
            )

    def should_not_send(request: httpx.Request):
        pytest.fail("executor sent an unsigned request")

    client = httpx.AsyncClient(transport=httpx.MockTransport(should_not_send))
    executor = _executor(
        executor_world["session_factory"], executor_world["manager"], client
    )
    outcome = asyncio.run(executor.execute(executor_world["claim"]))
    asyncio.run(client.aclose())

    assert outcome.category == OutcomeCategory.SIGNING_CONFIGURATION_FAILURE
    assert outcome.attempt_number == 1
    with executor_world["session_factory"]() as session:
        attempt = session.scalar(select(DeliveryAttempt).where(DeliveryAttempt.delivery_id == executor_world["delivery"].id))
        assert attempt.finished_at is not None
        assert attempt.http_status is None
        assert attempt.error_message == OutcomeCategory.SIGNING_CONFIGURATION_FAILURE.value


def test_stale_claim_cannot_persist_http_outcome(executor_world):
    def partner(request: httpx.Request):
        with executor_world["session_factory"]() as session, session.begin():
                session.execute(
                    update(Delivery)
                    .where(Delivery.id == executor_world["delivery"].id)
                    .values(lease_until=func.clock_timestamp() - text("interval '1 second'"))
                )
        executor_world["manager"].recover_expired()
        replacement = executor_world["manager"].claim_candidate(
            executor_world["delivery"].id, worker_id="replacement-worker"
        )
        assert replacement is not None
        return httpx.Response(200, content=b"accepted")

    client = httpx.AsyncClient(transport=httpx.MockTransport(partner))
    executor = _executor(
        executor_world["session_factory"], executor_world["manager"], client
    )
    outcome = asyncio.run(executor.execute(executor_world["claim"]))
    asyncio.run(client.aclose())

    assert outcome.category == OutcomeCategory.CLAIM_LOST
    with executor_world["session_factory"]() as session:
        attempt = session.scalar(select(DeliveryAttempt).where(DeliveryAttempt.delivery_id == executor_world["delivery"].id))
        delivery = session.get(Delivery, executor_world["delivery"].id)
        assert attempt.finished_at is None
        assert delivery.status == DeliveryStatus.PROCESSING
        assert delivery.locked_by.startswith("replacement-worker:")
        assert delivery.last_http_status is None


def test_connection_failure_is_structured(executor_world):
    def partner(request: httpx.Request):
        raise httpx.ConnectError("private details must not escape", request=request)

    client = httpx.AsyncClient(transport=httpx.MockTransport(partner))
    executor = _executor(
        executor_world["session_factory"], executor_world["manager"], client
    )
    outcome = asyncio.run(executor.execute(executor_world["claim"]))
    asyncio.run(client.aclose())

    assert outcome.category == OutcomeCategory.CONNECTION_FAILURE
    assert outcome.error_message == OutcomeCategory.CONNECTION_FAILURE.value
    assert outcome.http_status is None


def test_unclaimed_delivery_cannot_be_executed(executor_world):
    executor_world["manager"].release_unstarted(executor_world["claim"])

    def should_not_send(request: httpx.Request):
        pytest.fail("executor sent an unclaimed delivery")

    client = httpx.AsyncClient(transport=httpx.MockTransport(should_not_send))
    executor = _executor(
        executor_world["session_factory"], executor_world["manager"], client
    )
    outcome = asyncio.run(executor.execute(executor_world["claim"]))
    asyncio.run(client.aclose())

    assert outcome.category == OutcomeCategory.CLAIM_LOST
    with executor_world["session_factory"]() as session:
        assert session.scalar(
            select(func.count()).select_from(DeliveryAttempt)
        ) == 0


def test_different_ordering_identities_execute_concurrently(executor_world, pg_session):
    _tenant, _endpoint, _event, delivery = _create_delivery_world(pg_session)
    second_claim = executor_world["manager"].claim_candidate(
        delivery.id, worker_id="parallel-executor"
    )
    assert second_claim is not None
    in_flight = 0
    max_in_flight = 0

    class ParallelTransport(httpx.AsyncBaseTransport):
        async def handle_async_request(self, request):
            nonlocal in_flight, max_in_flight
            in_flight += 1
            max_in_flight = max(max_in_flight, in_flight)
            await asyncio.sleep(0.05)
            in_flight -= 1
            return httpx.Response(200, content=b"ok")

    client = httpx.AsyncClient(transport=ParallelTransport())
    executor = _executor(
        executor_world["session_factory"], executor_world["manager"], client
    )

    async def execute_both():
        return await asyncio.gather(
            executor.execute(executor_world["claim"]),
            executor.execute(second_claim),
        )

    outcomes = asyncio.run(execute_both())
    asyncio.run(client.aclose())

    assert all(outcome.category == OutcomeCategory.SUCCESS for outcome in outcomes)
    assert max_in_flight == 2


def test_overall_timeout_is_persisted_as_a_failed_attempt(executor_world):
    class SlowTransport(httpx.AsyncBaseTransport):
        async def handle_async_request(self, request):
            await asyncio.sleep(0.2)
            return httpx.Response(200, content=b"too late")

    client = httpx.AsyncClient(transport=SlowTransport())
    executor = _executor(
        executor_world["session_factory"],
        executor_world["manager"],
        client,
        total_timeout_seconds=0.01,
    )
    outcome = asyncio.run(executor.execute(executor_world["claim"]))
    asyncio.run(client.aclose())

    assert outcome.category == OutcomeCategory.OVERALL_TIMEOUT
    with executor_world["session_factory"]() as session:
        attempt = session.scalar(
            select(DeliveryAttempt).where(
                DeliveryAttempt.delivery_id == executor_world["delivery"].id
            )
        )
        assert attempt.finished_at is not None
        assert attempt.error_message == OutcomeCategory.OVERALL_TIMEOUT.value


def test_lease_renews_while_http_request_is_in_flight(executor_world):
    class DelayedTransport(httpx.AsyncBaseTransport):
        async def handle_async_request(self, request):
            await asyncio.sleep(0.5)
            return httpx.Response(200, content=b"accepted")

    client = httpx.AsyncClient(transport=DelayedTransport())
    executor = _executor(
        executor_world["session_factory"], executor_world["manager"], client
    )
    outcome = asyncio.run(executor.execute(executor_world["claim"]))
    asyncio.run(client.aclose())

    assert outcome.category == OutcomeCategory.SUCCESS
    with executor_world["session_factory"]() as session:
        delivery = session.get(Delivery, executor_world["delivery"].id)
        assert delivery.lease_until > executor_world["claim"].lease_until
