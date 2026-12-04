from datetime import datetime, timezone

import pytest
from sqlalchemy import UniqueConstraint

from app.models import Base, DeliveryStatus
from app.schemas import ProducerEventRequest


def test_example_producer_event_validates():
    event = ProducerEventRequest.model_validate({
        "event_id": "evt_1002",
        "event_type": "ORDER_PAID",
        "order_id": "order_42",
        "sequence": 2,
        "payload": {"amount": 1500},
        "occurred_at": "2026-12-04T09:30:00Z",
    })
    assert event.event_id == "evt_1002"
    assert event.order_id == "order_42"
    assert event.sequence == 2
    assert event.occurred_at == datetime(2026, 12, 4, 9, 30, tzinfo=timezone.utc)


def test_producer_event_rejects_naive_time_and_extra_tenant():
    with pytest.raises(ValueError):
        ProducerEventRequest.model_validate({"event_id":"e", "event_type":"T", "order_id":"o", "sequence":1, "payload":{}, "occurred_at":"2026-01-01T00:00:00"})
    with pytest.raises(ValueError):
        ProducerEventRequest.model_validate({"event_id":"e", "event_type":"T", "order_id":"o", "sequence":1, "payload":{}, "tenant_id":"spoof"})


def test_statuses_are_frozen():
    assert [status.value for status in DeliveryStatus] == ["PENDING", "PROCESSING", "RETRY_WAIT", "DELIVERED", "DLQ"]


def test_model_table_inventory_and_important_constraints():
    assert set(Base.metadata.tables) == {
        "tenants", "events", "endpoints", "subscriptions", "deliveries",
        "delivery_attempts", "outbox", "tenant_scheduling_state",
        "endpoint_signing_keys", "event_streams",
        "endpoint_rate_limit_state", "endpoint_circuit_breakers",
        "endpoint_circuit_failures", "delivery_resolution_audit",
    }
    event_constraints = Base.metadata.tables["events"].constraints
    delivery_constraints = Base.metadata.tables["deliveries"].constraints
    assert ("tenant_id", "producer_event_id") in {
        tuple(column.name for column in constraint.columns)
        for constraint in event_constraints
        if isinstance(constraint, UniqueConstraint)
    }
    assert ("event_id", "endpoint_id") in {
        tuple(column.name for column in constraint.columns)
        for constraint in delivery_constraints
        if isinstance(constraint, UniqueConstraint)
    }
