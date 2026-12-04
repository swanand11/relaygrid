"""Relaygrid API application."""

from typing import Annotated

from fastapi import Depends, FastAPI, HTTPException
from sqlalchemy.orm import Session

from app.auth.dependencies import get_current_tenant
from app.auth.schemas import TenantContext
from app.core.database import get_db
from app.schemas.shared import ProducerEventRequest
from app.services.event_ingestion import EventConflict, ingest_event
from app.services.subscription_resolution import resolve_subscribed_endpoints

app = FastAPI(title="Relaygrid")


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
    endpoints = resolve_subscribed_endpoints(db, tenant, event.event_type)
    return {
        "event_id": str(result.event.id),
        "duplicate": result.duplicate,
        "matching_endpoint_ids": [str(endpoint.id) for endpoint in endpoints],
    }

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)
