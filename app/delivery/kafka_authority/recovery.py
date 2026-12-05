"""Deterministic reconstruction of Kafka-authoritative delivery state."""
from __future__ import annotations
from dataclasses import dataclass, field
from uuid import UUID
from .state import DeliveryState

@dataclass
class RecoveredDelivery:
    delivery_id: UUID
    state: DeliveryState
    attempt: int = 0
    next_attempt_at: str | None = None
    ordering_key: str | None = None
    owner_epoch: int = 0

@dataclass
class StateReconstruction:
    deliveries: dict[UUID, RecoveredDelivery] = field(default_factory=dict)
    source_offsets: dict[tuple[str, int], int] = field(default_factory=dict)

    def apply(self, record: dict, *, topic: str, partition: int, offset: int) -> bool:
        did = UUID(record["delivery_id"])
        current = self.deliveries.get(did)
        epoch = int(record.get("owner_epoch", 0))
        if current and epoch < current.owner_epoch: return False
        if current and current.state == DeliveryState.DELIVERED and record["to_state"] != DeliveryState.DELIVERED: return False
        self.deliveries[did] = RecoveredDelivery(did, DeliveryState(record["to_state"]), int(record.get("attempt", 0)), record.get("next_attempt_at"), record.get("ordering_key"), epoch)
        self.source_offsets[(topic, partition)] = max(offset + 1, self.source_offsets.get((topic, partition), 0))
        return True

def reconstruct(records):
    result = StateReconstruction()
    for topic, partition, offset, record in records: result.apply(record, topic=topic, partition=partition, offset=offset)
    return result
