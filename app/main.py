"""RelayGrid authenticated ingestion API and transactional outbox publisher."""
from __future__ import annotations

import os
from time import perf_counter
from contextlib import asynccontextmanager
from threading import Thread
from typing import Annotated

from fastapi import Depends, FastAPI, HTTPException
from fastapi.responses import Response
from prometheus_client import CONTENT_TYPE_LATEST, Histogram, generate_latest
from sqlalchemy.orm import Session

from app.auth.dependencies import get_current_tenant
from app.auth.schemas import TenantContext
from app.core.database import dispose_engine, get_db, get_session_factory, record_transaction_duration
from app.schemas.shared import ProducerEventRequest
from app.services.event_ingestion import EventConflict, ingest_event
from app.services.outbox_publisher import OutboxPublisher


@asynccontextmanager
async def lifespan(app: FastAPI):
    publisher = OutboxPublisher(
        get_session_factory(),
        None,
        topic=os.environ.get("KAFKA_OUTBOX_TOPIC", "relaygrid.events"),
    )
    worker = Thread(target=publisher.run, name="outbox-publisher", daemon=True)
    app.state.outbox_publisher = publisher
    worker.start()
    try:
        yield
    finally:
        publisher.stop()
        worker.join(timeout=publisher.send_timeout + 2)
        publisher.close()
        dispose_engine()


app = FastAPI(title="Relaygrid Ingestion API", lifespan=lifespan)
api_request_duration = Histogram("relaygrid_api_request_duration_seconds", "API request duration", ["method", "path", "status"])


@app.middleware("http")
async def measure_request(request, call_next):
    started = perf_counter()
    response = await call_next(request)
    api_request_duration.labels(request.method, request.url.path, str(response.status_code)).observe(perf_counter() - started)
    return response


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok"}


@app.get("/metrics")
def metrics() -> Response:
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.get("/v1/producer/tenant")
def authenticated_tenant(
    tenant: Annotated[TenantContext, Depends(get_current_tenant)],
) -> dict[str, str]:
    """Small protected surface demonstrating the trusted tenant dependency."""
    return {"tenant_id": str(tenant.tenant_id), "tenant_name": tenant.tenant_name}


@app.post("/v1/events", status_code=202)
def accept_event(
    event: ProducerEventRequest,
    tenant: Annotated[TenantContext, Depends(get_current_tenant)],
    db: Annotated[Session, Depends(get_db)],
) -> dict[str, object]:
    started = perf_counter()
    try:
        result = ingest_event(db, tenant, event)
    except EventConflict as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from None
    try:
        db.commit()
    except Exception:
        db.rollback()
        raise HTTPException(
            status_code=503,
            detail="Event acceptance temporarily unavailable",
        ) from None
    finally:
        record_transaction_duration(perf_counter() - started)
    return {
        "event_id": str(result.event.id),
        "duplicate": result.duplicate,
        "delivery_ids": [str(delivery.id) for delivery in result.deliveries],
    }


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(app, host="0.0.0.0", port=int(os.getenv("APP_PORT", "8000")))
