from __future__ import annotations
from dataclasses import dataclass, field
from collections.abc import Iterable
from uuid import UUID
from .state import DeliveryState

@dataclass
class DeliveryProjection:
    states: dict[UUID, DeliveryState] = field(default_factory=dict)
    offsets: dict[tuple[str, int], int] = field(default_factory=dict)

    def apply(self, record: dict, *, topic: str, partition: int, offset: int) -> bool:
        did = UUID(record["delivery_id"])
        previous = self.states.get(did)
        target = DeliveryState(record["to_state"])
        if previous is not None and previous != DeliveryState(record["from_state"]):
            return False  # divergence is reported, never silently overwritten
        self.states[did] = target
        self.offsets[(topic, partition)] = offset + 1
        return True

def rebuild(records: Iterable[tuple[str, int, int, dict]]) -> DeliveryProjection:
    projection = DeliveryProjection()
    for topic, partition, offset, record in records:
        projection.apply(record, topic=topic, partition=partition, offset=offset)
    return projection
