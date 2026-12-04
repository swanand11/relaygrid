import hmac
import logging
from typing import Annotated

from fastapi import Depends, HTTPException, Request, status
from sqlalchemy import select
from sqlalchemy.orm import Session

from app.auth.credentials import hash_api_key, valid_api_key_format
from app.auth.schemas import TenantContext
from app.core.database import get_db
from app.models.shared import Tenant

logger = logging.getLogger(__name__)
_AUTH_ERROR = "Invalid or missing API key"


def get_current_tenant(request: Request, db: Annotated[Session, Depends(get_db)]) -> TenantContext:
    key = request.headers.get("X-API-Key")
    if not key or not valid_api_key_format(key):
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail=_AUTH_ERROR,
                            headers={"WWW-Authenticate": "ApiKey"})
    digest = hash_api_key(key)
    try:
        tenant = db.scalar(select(Tenant).where(Tenant.api_key_hash == digest))
    except Exception:
        # Exception messages can contain DSNs, credentials, or query parameters.
        # Record only a fixed event name; do not attach traceback or exception text.
        logger.error("Tenant authentication database lookup failed")
        raise HTTPException(status_code=503, detail="Authentication service unavailable") from None
    if tenant is None or not hmac.compare_digest(tenant.api_key_hash, digest) or not tenant.is_active:
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail=_AUTH_ERROR,
                            headers={"WWW-Authenticate": "ApiKey"})
    return TenantContext(tenant_id=tenant.id, tenant_name=tenant.name, base_weight=tenant.base_weight)
