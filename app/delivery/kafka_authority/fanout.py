from __future__ import annotations
from collections.abc import Iterable
from .contracts import DeliveryIntent, EventEnvelope

def generate_intents(event: EventEnvelope, endpoints: Iterable[tuple[object, str]]) -> tuple[DeliveryIntent, ...]:
    """Pure, replay-safe fan-out. endpoints contain (endpoint_id, config version)."""
    return tuple(DeliveryIntent.for_event(event, endpoint_id, version) for endpoint_id, version in endpoints)
