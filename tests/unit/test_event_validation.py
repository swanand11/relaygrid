import pytest
from pydantic import ValidationError

from app.schemas.shared import ProducerEventRequest


def valid():
    return {"event_id": "evt-1", "event_type": "ORDER_PAID", "order_id": "order-1",
            "sequence": 1, "payload": {"amount": 4}}


def test_valid_event_and_optional_timestamp():
    assert ProducerEventRequest.model_validate(valid()).sequence == 1


@pytest.mark.parametrize("change", [
    {"event_id": None}, {"event_type": ""}, {"order_id": " "},
    {"sequence": 0}, {"sequence": -1}, {"sequence": True},
    {"payload": []}, {"tenant_id": "spoof"},
])
def test_invalid_event_fields_rejected(change):
    with pytest.raises(ValidationError):
        ProducerEventRequest.model_validate(valid() | change)


def test_oversized_payload_rejected():
    with pytest.raises(ValidationError, match="1 MiB"):
        ProducerEventRequest.model_validate(valid() | {"payload": {"data": "x" * (1024 * 1024)}})
