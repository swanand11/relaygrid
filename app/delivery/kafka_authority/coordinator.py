"""Kafka delivery-plane scheduling and ordering coordinator."""
from __future__ import annotations
from dataclasses import dataclass, field
from uuid import UUID
from .fairness import WeightedDeficitFairQueue
from .ordering import OrderingGate

@dataclass(frozen=True)
class Work:
    tenant_id: str
    ordering_key: str
    sequence_no: int
    delivery_id: UUID
    intent: dict

@dataclass
class KafkaWorkCoordinator:
    """Selects eligible work without SQL; checkpoint() is published to Kafka."""
    weights: dict[str, int] = field(default_factory=dict)
    fair: WeightedDeficitFairQueue = field(init=False)
    gate: OrderingGate = field(default_factory=OrderingGate)
    pending: dict[UUID, Work] = field(default_factory=dict)
    checkpoint_cursor: int = 0

    def __post_init__(self): self.fair = WeightedDeficitFairQueue(self.weights)

    def add(self, intent: dict) -> None:
        work = Work(intent["tenant_id"], intent["ordering_key"], int(intent["sequence_no"]), UUID(intent["delivery_id"]), intent)
        self.pending[work.delivery_id] = work
        self.gate.register(work.ordering_key, work.sequence_no, work.delivery_id)

    def choose(self) -> Work | None:
        ready_tenants = {work.tenant_id for work in self.pending.values() if self.gate.may_execute(work.ordering_key, work.sequence_no)}
        tenant = self.fair.choose(ready_tenants)
        if tenant is None: return None
        choices = [work for work in self.pending.values() if work.tenant_id == tenant and self.gate.may_execute(work.ordering_key, work.sequence_no)]
        return min(choices, key=lambda work: (work.sequence_no, str(work.delivery_id))) if choices else None

    def completed(self, delivery_id: UUID) -> None:
        self.gate.complete(delivery_id); self.pending.pop(delivery_id, None); self.checkpoint_cursor += 1

    def deferred(self, delivery_id: UUID) -> None:
        """Remove a retrying item without advancing its ordering stream."""
        self.pending.pop(delivery_id, None)

    def checkpoint(self) -> dict:
        return {"schema_version": 2, "cursor": self.checkpoint_cursor, "weights": self.fair.weights,
                "deficits": self.fair.deficits, "pending_delivery_ids": [str(x) for x in self.pending]}

    def restore(self, record: dict) -> None:
        self.checkpoint_cursor = max(self.checkpoint_cursor, int(record.get("cursor", 0)))
        for tenant, deficit in record.get("deficits", {}).items():
            self.fair.deficits[tenant] = int(deficit)
        for tenant, weight in record.get("weights", {}).items():
            self.fair.weights[tenant] = int(weight)
