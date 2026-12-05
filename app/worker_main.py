"""Standalone delivery worker management API and Prometheus endpoint."""
from __future__ import annotations

import base64
import json
import logging
import os
import threading
import uuid
from collections.abc import Callable
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from uuid import UUID

from fastapi import FastAPI, HTTPException, Response
import httpx
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine
from sqlalchemy.orm import sessionmaker

from app.delivery.executor import (
    AesGcmSecretDecryptor,
    EndpointUrlPolicy,
    HttpDeliveryExecutor,
    PinnedAddressRegistry,
)
from app.delivery.failures import FailureManager, PrometheusFailureMetrics
from app.delivery.leases import LeaseManager, WorkerLifecycle
from app.delivery.scheduling import TenantFairScheduler
from app.delivery.worker.config import WorkerConfig
from app.delivery.worker.kafka_handoff import KafkaDeliveryHandoff
from app.delivery.worker.metrics import WorkerPrometheusMetrics
from app.delivery.worker.runtime import WorkerRuntime
from app.core.database import _pool_settings
from app.delivery.kafka_authority.config_cache import ConfigurationCache
from app.delivery.kafka_authority.config_consumer import ConfigConsumer
from app.delivery.kafka_authority.fanout_consumer import FanoutConsumer
from app.delivery.kafka_authority.native_worker import KafkaNativeWorker
from app.delivery.kafka_authority.retry_consumer import RetryConsumer


class _JsonLogFormatter(logging.Formatter):
    _standard_fields = set(logging.makeLogRecord({}).__dict__) | {"message", "asctime"}

    def format(self, record: logging.LogRecord) -> str:
        payload = {
            "timestamp": datetime.now(UTC).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }
        payload.update({
            key: value for key, value in record.__dict__.items()
            if key not in self._standard_fields and not key.startswith("_")
        })
        if record.exc_info:
            payload["exception"] = self.formatException(record.exc_info)
        return json.dumps(payload, default=str, separators=(",", ":"))


_handler = logging.StreamHandler()
_handler.setFormatter(_JsonLogFormatter())
logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO").upper(),
    handlers=[_handler],
    force=True,
)


def create_runtime(
    config: WorkerConfig | None = None,
    *,
    url_policy: EndpointUrlPolicy | None = None,
    client: httpx.AsyncClient | None = None,
    handoff_callback: Callable[[UUID, tuple[UUID, ...]], None] | None = None,
) -> tuple[WorkerRuntime, Engine]:
    if os.getenv("WORKER_EXECUTION_MODE", "kafka") == "kafka":
        raise RuntimeError("PostgreSQL delivery runtime is disabled in Kafka execution mode")
    config = config or WorkerConfig.from_environment()
    config.validate()
    engine = create_engine(config.database_url, **_pool_settings())
    session_factory = sessionmaker(engine, expire_on_commit=False)
    metrics = WorkerPrometheusMetrics()
    leases = LeaseManager(
        session_factory,
        lease_seconds=config.lease_seconds,
        recovery_batch_size=config.recovery_batch_size,
    )
    scheduler = TenantFairScheduler(session_factory, leases, metrics=metrics)
    failures = FailureManager(
        session_factory,
        leases,
        metrics=PrometheusFailureMetrics(),
    )
    allow_private = os.getenv("WORKER_ALLOW_PRIVATE_ENDPOINTS", "false").lower() == "true"
    url_policy = url_policy or EndpointUrlPolicy(PinnedAddressRegistry(), allow_private_addresses=allow_private)
    executor = HttpDeliveryExecutor(
        session_factory,
        leases,
        AesGcmSecretDecryptor(
            base64.b64decode(config.signing_key_b64, validate=True)
        ),
        url_policy=url_policy,
        client=client,
        ca_file=os.getenv("WORKER_PARTNER_CA_FILE"),
        total_timeout_seconds=config.http_timeout_seconds,
        lease_renew_interval_seconds=config.lease_renew_interval_seconds,
        metrics=metrics,
    )
    lifecycle = WorkerLifecycle(
        leases,
        claim_provider=lambda *, worker_id: scheduler.claim_next(worker_id=worker_id),
    )

    def ping_database() -> None:
        with engine.connect() as connection:
            connection.execute(text("SELECT 1"))

    runtime = WorkerRuntime(
        config,
        leases,
        scheduler,
        failures,
        executor,
        lifecycle=lifecycle,
        ping_database=ping_database,
    )
    def on_handoff(event_id: UUID, delivery_ids: tuple[UUID, ...]) -> None:
        runtime.notify_durable_work(event_id, delivery_ids)
        if handoff_callback is not None:
            handoff_callback(event_id, delivery_ids)

    runtime.kafka_handoff = KafkaDeliveryHandoff(
        session_factory, config, on_processed=on_handoff,
    )
    return runtime, engine


@asynccontextmanager
async def lifespan(app: FastAPI):
    config = WorkerConfig.from_environment()
    if os.getenv("WORKER_EXECUTION_MODE", "kafka") == "kafka":
        cache = ConfigurationCache(max_entries=int(os.getenv("KAFKA_CONFIG_CACHE_MAX_ENTRIES", "10000")))
        stop_kafka = threading.Event()
        # Configuration is a local materialized cache. Each worker must replay
        # the retained config stream on restart; sharing a committed group here
        # would leave a restarted cache empty at the end offset.
        config_consumer = ConfigConsumer(cache, config.kafka_bootstrap_servers,
                                         group_id=f"relaygrid-config-cache-{uuid.uuid4().hex}")
        fanout_consumer = FanoutConsumer(cache, bootstrap=config.kafka_bootstrap_servers)
        native = KafkaNativeWorker(cache, bootstrap=config.kafka_bootstrap_servers, group_id=config.kafka_group_id, max_in_flight=config.max_in_flight)
        retry_consumer = RetryConsumer(config.kafka_bootstrap_servers)
        threads = [threading.Thread(target=config_consumer.run, args=(stop_kafka,), name="kafka-config-cache", daemon=True),
                   threading.Thread(target=fanout_consumer.run, args=(stop_kafka,), name="kafka-fanout", daemon=True),
                   threading.Thread(target=retry_consumer.run, args=(stop_kafka,), name="kafka-retry-scheduler", daemon=True)]
        app.state.native_worker = native; app.state.kafka_config_cache = cache; app.state.kafka_threads = threads
        try:
            for thread in threads: thread.start()
            native.start()
            yield
        finally:
            native.stop(); stop_kafka.set()
            for thread in threads: thread.join(timeout=5)
        return
    runtime, engine = create_runtime(config)
    cache = ConfigurationCache(max_entries=int(os.getenv("KAFKA_CONFIG_CACHE_MAX_ENTRIES", "10000")))
    stop_kafka = threading.Event()
    config_consumer = ConfigConsumer(cache, config.kafka_bootstrap_servers)
    fanout_consumer = FanoutConsumer(cache, bootstrap=config.kafka_bootstrap_servers)
    config_thread = threading.Thread(target=config_consumer.run, args=(stop_kafka,), name="kafka-config-cache", daemon=True)
    fanout_thread = threading.Thread(target=fanout_consumer.run, args=(stop_kafka,), name="kafka-fanout", daemon=True)
    app.state.runtime = runtime
    app.state.engine = engine
    app.state.kafka_config_cache = cache
    try:
        config_thread.start()
        fanout_thread.start()
        await runtime.start()
        yield
    finally:
        stop_kafka.set()
        config_thread.join(timeout=5)
        fanout_thread.join(timeout=5)
        await runtime.stop()
        engine.dispose()


app = FastAPI(title="Relaygrid Delivery Worker", lifespan=lifespan)


@app.get("/health/live")
async def live() -> dict[str, str]:
    return {"status": "live"}


@app.get("/health/ready")
async def ready() -> dict[str, str]:
    native = getattr(app.state, "native_worker", None)
    if native is not None and native.ready and not native.stop_event.is_set():
        return {"status": "ready"}
    runtime = getattr(app.state, "runtime", None)
    if runtime is None or not runtime.ready:
        raise HTTPException(status_code=503, detail="worker is not ready")
    return {"status": "ready"}


@app.get("/metrics")
async def metrics() -> Response:
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


if __name__ == "__main__":
    import uvicorn

    selected = WorkerConfig.from_environment()
    uvicorn.run(app, host=selected.host, port=selected.port, log_config=None)
