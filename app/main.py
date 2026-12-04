"""Relaygrid API application."""

from typing import Annotated

from fastapi import Depends, FastAPI

from app.auth.dependencies import get_current_tenant
from app.auth.schemas import TenantContext

app = FastAPI(title="Relaygrid")


@app.get("/health")
def health():
    return {"status": "ok"}


@app.get("/v1/producer/tenant")
def authenticated_tenant(tenant: Annotated[TenantContext, Depends(get_current_tenant)]):
    """Small protected surface demonstrating the trusted tenant dependency."""
    return {"tenant_id": str(tenant.tenant_id), "tenant_name": tenant.tenant_name}

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)
