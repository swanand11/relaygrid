from __future__ import annotations

import asyncio
import base64
from time import monotonic

import httpx
from sqlalchemy import select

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
from app.models import Delivery, DeliveryStatus
from tests.integration.delivery.test_http_executor_postgres import (
    _create_delivery_world,
)


def test_worker_runtime_orchestrates_components_and_commits_before_shutdown(
    pg_session, pg_session_factory
) -> None:
    _tenant, _endpoint, _event, delivery = _create_delivery_world(pg_session)
    manager = LeaseManager(pg_session_factory, lease_seconds=3)
    captured_ids: list[str] = []

    def partner(request: httpx.Request) -> httpx.Response:
        captured_ids.append(request.headers["X-RelayGrid-Delivery-Id"])
        return httpx.Response(202, json={"accepted": True})

    async def resolver(_host: str, _port: int):
        return ["93.184.216.34"]

    client = httpx.AsyncClient(transport=httpx.MockTransport(partner))
    executor = HttpDeliveryExecutor(
        pg_session_factory,
        manager,
        AesGcmSecretDecryptor(bytes(range(32))),
        url_policy=EndpointUrlPolicy(PinnedAddressRegistry(), resolver=resolver),
        client=client,
        total_timeout_seconds=1,
        lease_renew_interval_seconds=.5,
    )
    scheduler = TenantFairScheduler(pg_session_factory, manager)
    runtime = WorkerRuntime(
        WorkerConfig(
            database_url="postgresql+psycopg://integration/relaygrid",
            signing_key_b64=base64.b64encode(bytes(range(32))).decode(),
            max_in_flight=2,
            lease_seconds=3,
            lease_renew_interval_seconds=.5,
            http_timeout_seconds=1,
            shutdown_grace_seconds=1,
            recovery_interval_seconds=.1,
            recovery_batch_size=10,
            poll_min_seconds=.005,
            poll_max_seconds=.025,
        ),
        manager,
        scheduler,
        FailureManager(pg_session_factory, manager),
        executor,
        ping_database=lambda: _ping(pg_session_factory),
    )

    async def run() -> None:
        await runtime.start()
        deadline = monotonic() + 8
        while monotonic() < deadline:
            with pg_session_factory() as session:
                status = session.scalar(select(Delivery.status).where(Delivery.id == delivery.id))
            if status == DeliveryStatus.DELIVERED:
                break
            await asyncio.sleep(.025)
        assert status == DeliveryStatus.DELIVERED
        assert runtime.ready
        await runtime.stop()
        assert not runtime.ready
        await client.aclose()

    asyncio.run(run())
    assert captured_ids == [str(delivery.id)]


def _ping(session_factory) -> None:
    with session_factory() as session:
        session.execute(select(1))
