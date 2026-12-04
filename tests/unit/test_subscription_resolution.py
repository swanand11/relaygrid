import uuid

from sqlalchemy import create_engine, event, select
from sqlalchemy.orm import Session

from app.auth.schemas import TenantContext
from app.models.shared import Base, Delivery, Endpoint, EventStream, Subscription, Tenant
from app.services.subscription_resolution import resolve_subscribed_endpoints


def make_tenant(db, name):
    row = Tenant(id=uuid.uuid4(), name=name, api_key_hash=str(uuid.uuid4()))
    db.add(row)
    db.flush()
    return row, TenantContext(tenant_id=row.id, tenant_name=name, base_weight=1)


def make_endpoint(db, tenant, name, active=True):
    endpoint = Endpoint(id=uuid.uuid4(), tenant_id=tenant.id, name=name,
                        url=f"https://{name}.example", is_active=active)
    db.add(endpoint)
    db.flush()
    return endpoint


def subscribe(db, tenant, endpoint, event_type, active=True):
    db.add(Subscription(id=uuid.uuid4(), tenant_id=tenant.id, endpoint_id=endpoint.id,
                       event_type=event_type, is_active=active))


def test_resolves_only_active_matching_endpoints_for_authenticated_tenant():
    engine = create_engine("sqlite://")
    Base.metadata.create_all(engine)
    with Session(engine) as db:
        tenant_a, context_a = make_tenant(db, "A")
        tenant_b, context_b = make_tenant(db, "B")
        ep1 = make_endpoint(db, tenant_a, "one")
        ep2 = make_endpoint(db, tenant_a, "two")
        wrong_type = make_endpoint(db, tenant_a, "wrong-type")
        inactive_sub = make_endpoint(db, tenant_a, "inactive-sub")
        inactive_ep = make_endpoint(db, tenant_a, "inactive-endpoint", active=False)
        foreign = make_endpoint(db, tenant_b, "foreign")
        subscribe(db, tenant_a, ep1, "order.created")
        subscribe(db, tenant_a, ep2, "order.created")
        subscribe(db, tenant_a, wrong_type, "order.cancelled")
        subscribe(db, tenant_a, inactive_sub, "order.created", active=False)
        subscribe(db, tenant_a, inactive_ep, "order.created")
        subscribe(db, tenant_b, foreign, "order.created")
        db.commit()

        result = resolve_subscribed_endpoints(db, context_a, "order.created")
        assert {endpoint.id for endpoint in result} == {ep1.id, ep2.id}
        assert len(result) == 2
        assert resolve_subscribed_endpoints(db, context_a, "missing") == []
        assert resolve_subscribed_endpoints(db, context_b, "order.created") == [foreign]
        assert resolve_subscribed_endpoints(db, context_a, "order.cancelled") == [wrong_type]

        # Resolution is read-only with respect to delivery and sequence state.
        assert db.scalars(select(Delivery)).all() == []
        assert db.scalars(select(EventStream)).all() == []
    engine.dispose()


def test_query_is_single_select_without_n_plus_one():
    engine = create_engine("sqlite://")
    Base.metadata.create_all(engine)
    statements = []
    event.listen(engine, "before_cursor_execute", lambda conn, cursor, statement, params, context, many: statements.append(statement))
    with Session(engine) as db:
        row, context = make_tenant(db, "empty")
        db.commit()
        assert resolve_subscribed_endpoints(db, context, "event") == []
        selects = [sql for sql in statements if sql.lstrip().upper().startswith("SELECT")]
        assert len(selects) == 1
        assert "JOIN subscriptions" in selects[0]
    engine.dispose()
