"""PostgreSQL-backed forced termination and replacement test with a mock partner."""
from __future__ import annotations

import asyncio
import multiprocessing
import os
import time
from datetime import UTC, datetime
from uuid import uuid4

import httpx
from sqlalchemy import create_engine, select
from sqlalchemy.orm import sessionmaker

from app.delivery.executor import (
    AesGcmSecretDecryptor,
    EndpointUrlPolicy,
    HttpDeliveryExecutor,
    PinnedAddressRegistry,
)
from app.delivery.failures import FailureManager
from app.delivery.leases import LeaseManager
from app.delivery.scheduling import TenantFairScheduler
from app.delivery.worker.config import WorkerConfig
from app.delivery.worker.runtime import WorkerRuntime
from app.models import Delivery, DeliveryStatus, Event, EventStream
from tests.integration.delivery.test_http_executor_postgres import (
    _create_delivery_world,
)


def _worker_process(
    database_url: str,
    schema: str,
    ready,
    first_request,
    release_first_request,
    worker_ids,
    request_ids,
    hold_requests: bool,
) -> None:
    engine = create_engine(
        database_url,
        pool_pre_ping=True,
        connect_args={"options": f"-csearch_path={schema}"},
    )
    session_factory = sessionmaker(engine, expire_on_commit=False)
    lease_manager = LeaseManager(session_factory, lease_seconds=2, recovery_batch_size=10)
    request_number = 0

    async def partner(request: httpx.Request) -> httpx.Response:
        nonlocal request_number
        request_number += 1
        request_ids.put(request.headers["X-RelayGrid-Delivery-Id"])
        if hold_requests and request_number == 1:
            first_request.set()
            await asyncio.to_thread(release_first_request.wait)
        return httpx.Response(202, json={"accepted": True})

    async def resolver(_host: str, _port: int):
        return ["93.184.216.34"]

    client = httpx.AsyncClient(transport=httpx.MockTransport(partner))
    executor = HttpDeliveryExecutor(
        session_factory,
        lease_manager,
        AesGcmSecretDecryptor(bytes(range(32))),
        url_policy=EndpointUrlPolicy(PinnedAddressRegistry(), resolver=resolver),
        client=client,
        total_timeout_seconds=1,
        lease_renew_interval_seconds=.4,
    )
    runtime = WorkerRuntime(
        WorkerConfig(
            database_url=database_url,
            signing_key_b64="AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8=",
            max_in_flight=2,
            lease_seconds=2,
            lease_renew_interval_seconds=.4,
            http_timeout_seconds=1,
            shutdown_grace_seconds=1,
            recovery_interval_seconds=.1,
            recovery_batch_size=10,
            poll_min_seconds=.005,
            poll_max_seconds=.025,
        ),
        lease_manager,
        TenantFairScheduler(session_factory, lease_manager),
        FailureManager(session_factory, lease_manager),
        executor,
        ping_database=lambda: _ping(session_factory),
    )

    async def run() -> None:
        await runtime.start()
        worker_ids.put(runtime.worker_id)
        ready.set()
        try:
            while True:
                await asyncio.sleep(.1)
        finally:
            await runtime.stop()
            await client.aclose()
            engine.dispose()

    asyncio.run(run())


def _ping(session_factory) -> None:
    with session_factory() as session:
        session.execute(select(1))


def test_forced_worker_replacement_recovers_ordered_deliveries(
    pg_session, pg_session_factory
) -> None:
    database_url = os.environ["DATABASE_URL"]
    schema = pg_session_factory.schema  # type: ignore[attr-defined]
    tenant, endpoint, first_event, first_delivery = _create_delivery_world(pg_session)
    second_event = Event(
        tenant_id=tenant.id,
        producer_event_id=f"replacement-{uuid4()}",
        partition_key=first_event.partition_key,
        sequence_no=2,
        event_type="ORDER_PAID",
        payload={"sequence": 2},
        occurred_at=datetime.now(UTC),
    )
    pg_session.add(second_event)
    pg_session.flush()
    second_delivery = Delivery(
        tenant_id=tenant.id,
        event_id=second_event.id,
        endpoint_id=endpoint.id,
        partition_key=first_event.partition_key,
        sequence_no=2,
        status=DeliveryStatus.PENDING,
    )
    pg_session.add(second_delivery)
    stream = pg_session.get(EventStream, (tenant.id, first_event.partition_key))
    assert stream is not None
    stream.contiguous_sequence = 2
    pg_session.commit()

    context = multiprocessing.get_context("fork")
    first_ready = context.Event()
    second_ready = context.Event()
    first_request = context.Event()
    release = context.Event()
    worker_ids = context.Queue()
    request_ids = context.Queue()
    first_worker = context.Process(
        target=_worker_process,
        args=(database_url, schema, first_ready, first_request, release, worker_ids, request_ids, True),
    )
    replacement = context.Process(
        target=_worker_process,
        args=(database_url, schema, second_ready, first_request, release, worker_ids, request_ids, False),
    )
    first_worker.start()
    try:
        assert first_ready.wait(10), "initial worker did not become ready"
        first_id = worker_ids.get(timeout=2)
        assert first_request.wait(10), "first worker did not start its partner request"
        replacement.start()
        assert second_ready.wait(10), "replacement worker did not become ready"
        second_id = worker_ids.get(timeout=2)
        assert first_id != second_id

        # The first ordering identity is still PROCESSING, so the second row
        # cannot overtake it while the old partner request is blocked.
        with pg_session_factory() as session:
            assert session.scalar(select(Delivery.status).where(Delivery.id == second_delivery.id)) == DeliveryStatus.PENDING

        first_worker.kill()
        first_worker.join(timeout=5)
        assert not first_worker.is_alive()

        deadline = time.monotonic() + 12
        while time.monotonic() < deadline:
            with pg_session_factory() as session:
                statuses = session.scalars(
                    select(Delivery.status)
                    .where(Delivery.id.in_((first_delivery.id, second_delivery.id)))
                    .order_by(Delivery.sequence_no)
                ).all()
            if statuses == [DeliveryStatus.DELIVERED, DeliveryStatus.DELIVERED]:
                break
            time.sleep(.05)
        assert statuses == [DeliveryStatus.DELIVERED, DeliveryStatus.DELIVERED]

        observed = []
        while not request_ids.empty():
            observed.append(request_ids.get_nowait())
        assert observed.count(str(first_delivery.id)) >= 2
        assert str(second_delivery.id) in observed
    finally:
        if first_worker.is_alive():
            release.set()
            first_worker.kill()
            first_worker.join(timeout=5)
        if replacement.is_alive():
            replacement.terminate()
            replacement.join(timeout=5)
