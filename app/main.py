"""Relaygrid API application."""

from typing import Annotated
from contextlib import asynccontextmanager
from threading import Thread
import os

from fastapi import Depends, FastAPI, HTTPException
from sqlalchemy.orm import Session

from app.auth.dependencies import get_current_tenant
from app.auth.schemas import TenantContext
from app.core.database import get_db, get_session_factory
from app.schemas.shared import ProducerEventRequest
from app.services.event_ingestion import EventConflict, ingest_event
from app.services.outbox_publisher import OutboxPublisher, create_kafka_producer


@asynccontextmanager
async def lifespan(app: FastAPI):
    publisher = OutboxPublisher(
        get_session_factory(), None,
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


app = FastAPI(title="Relaygrid", lifespan=lifespan)


@app.get("/health")
def health():
    return {"status": "ok"}


@app.get("/v1/producer/tenant")
def authenticated_tenant(tenant: Annotated[TenantContext, Depends(get_current_tenant)]):
    """Small protected surface demonstrating the trusted tenant dependency."""
    return {"tenant_id": str(tenant.tenant_id), "tenant_name": tenant.tenant_name}


@app.post("/v1/events", status_code=202)
def accept_event(
    event: ProducerEventRequest,
    tenant: Annotated[TenantContext, Depends(get_current_tenant)],
    db: Annotated[Session, Depends(get_db)],
):
    try:
        result = ingest_event(db, tenant, event)
    except EventConflict as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from None
    try:
        db.commit()
    except Exception:
        db.rollback()
        raise HTTPException(status_code=503, detail="Event acceptance temporarily unavailable") from None
    return {
        "event_id": str(result.event.id),
        "duplicate": result.duplicate,
        "delivery_ids": [str(delivery.id) for delivery in result.deliveries],
    }

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)
