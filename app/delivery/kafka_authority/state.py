from __future__ import annotations
from dataclasses import dataclass
from enum import StrEnum
from datetime import datetime
from uuid import UUID

class DeliveryState(StrEnum):
    PENDING = "PENDING"; PROCESSING = "PROCESSING"; RETRY_WAIT = "RETRY_WAIT"; DELIVERED = "DELIVERED"; DLQ = "DLQ"

VALID = {
    DeliveryState.PENDING: {DeliveryState.PROCESSING},
    DeliveryState.PROCESSING: {DeliveryState.DELIVERED, DeliveryState.RETRY_WAIT, DeliveryState.DLQ},
    DeliveryState.RETRY_WAIT: {DeliveryState.PROCESSING, DeliveryState.DLQ},
    DeliveryState.DELIVERED: set(), DeliveryState.DLQ: {DeliveryState.PENDING},
}

@dataclass(frozen=True)
class StateTransition:
    delivery_id: UUID; from_state: DeliveryState; to_state: DeliveryState; attempt: int
    at: datetime; next_attempt_at: datetime | None = None; reason: str | None = None

def transition(current: DeliveryState, target: DeliveryState, *, delivery_id: UUID, attempt: int,
               at: datetime, next_attempt_at: datetime | None = None, reason: str | None = None) -> StateTransition:
    if target not in VALID[current]: raise ValueError(f"invalid delivery transition {current} -> {target}")
    return StateTransition(delivery_id, current, target, attempt, at, next_attempt_at, reason)
