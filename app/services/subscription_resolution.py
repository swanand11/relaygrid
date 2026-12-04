from sqlalchemy import select
from sqlalchemy.orm import Session

from app.auth.schemas import TenantContext
from app.models.shared import Endpoint, Subscription


def resolve_subscribed_endpoints(
    db: Session,
    tenant: TenantContext,
    event_type: str,
) -> list[Endpoint]:
    """Return active endpoints subscribed to an exact event type for this tenant."""
    statement = (
        select(Endpoint)
        .join(Subscription, Subscription.endpoint_id == Endpoint.id)
        .where(
            Subscription.tenant_id == tenant.tenant_id,
            Subscription.event_type == event_type,
            Subscription.is_active.is_(True),
            Endpoint.tenant_id == tenant.tenant_id,
            Endpoint.is_active.is_(True),
        )
        .distinct()
        .order_by(Endpoint.id)
    )
    return list(db.scalars(statement).all())
