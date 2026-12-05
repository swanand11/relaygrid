from __future__ import annotations
from dataclasses import dataclass, field
from collections import defaultdict
from uuid import UUID

@dataclass
class OrderingGate:
    """Strict per-order/endpoint gate backed by Kafka state."""
    sequences: dict[str, dict[int, UUID]] = field(default_factory=lambda: defaultdict(dict))
    terminal: set[UUID] = field(default_factory=set)
    next_sequence: dict[str, int] = field(default_factory=dict)
    delivery_keys: dict[UUID, tuple[str, int]] = field(default_factory=dict)

    def register(self, key: str, sequence: int, delivery_id: UUID) -> None:
        self.sequences[key][sequence] = delivery_id
        self.delivery_keys[delivery_id] = (key, sequence)
        self.next_sequence.setdefault(key, 1)
        # A retry re-enters the same logical stream. It is not terminal until
        # the HTTP request succeeds or the delivery is moved to DLQ.
        self.terminal.discard(delivery_id)

    def may_execute(self, key: str, sequence: int) -> bool:
        if sequence != self.next_sequence.get(key, 1):
            return False
        delivery_id = self.sequences.get(key, {}).get(sequence)
        return delivery_id is not None and delivery_id not in self.terminal

    def complete(self, delivery_id: UUID) -> None:
        self.terminal.add(delivery_id)
        key_sequence = self.delivery_keys.get(delivery_id)
        if key_sequence:
            key, sequence = key_sequence
            if sequence == self.next_sequence.get(key, 1):
                self.next_sequence[key] = sequence + 1

    def unresolved_before(self, key: str, sequence: int) -> tuple[UUID, ...]:
        return tuple(self.sequences[key][n] for n in sorted(self.sequences.get(key, {})) if n < sequence and self.sequences[key][n] not in self.terminal)
