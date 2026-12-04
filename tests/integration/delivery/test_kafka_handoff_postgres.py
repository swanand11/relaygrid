from __future__ import annotations

import json
from uuid import uuid4

import pytest

from app.delivery.worker.kafka_handoff import locate_durable_deliveries
from app.models import Delivery, Event
from tests.integration.delivery.test_http_executor_postgres import _create_delivery_world


def test_notification_resolves_existing_deliveries_idempotently(pg_session, pg_session_factory):
    _tenant, _endpoint, event, delivery = _create_delivery_world(pg_session)
    envelope = json.dumps({
        "outbox_id": str(uuid4()),
        "event_id": str(event.id),
        "tenant_id": str(event.tenant_id),
        "message_type": "EVENT_ACCEPTED",
    }).encode()

    first = locate_durable_deliveries(pg_session_factory, envelope)
    duplicate = locate_durable_deliveries(pg_session_factory, envelope)

    assert first == duplicate == (delivery.id,)
    with pg_session_factory() as session:
        assert session.get(Event, event.id) is not None
        assert len(session.query(Delivery).filter(Delivery.event_id == event.id).all()) == 1


def test_notification_for_missing_durable_event_is_not_acknowledgeable(pg_session_factory):
    envelope = json.dumps({
        "outbox_id": str(uuid4()),
        "event_id": str(uuid4()),
        "tenant_id": str(uuid4()),
        "message_type": "EVENT_ACCEPTED",
    }).encode()

    with pytest.raises(LookupError, match="is not durable"):
        locate_durable_deliveries(pg_session_factory, envelope)
