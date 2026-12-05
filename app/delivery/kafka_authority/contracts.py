from __future__ import annotations

import hashlib
import json
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from typing import Any, ClassVar
from uuid import UUID, uuid5

SCHEMA_VERSION = 2
NAMESPACE = UUID("f47ac10b-58cc-4372-a567-0e02b2c3d479")
TOPICS = {
    "events": "relaygrid.events.v2", "intents": "relaygrid.delivery-intents.v2",
    "results": "relaygrid.delivery-results.v2", "retries": "relaygrid.delivery-retries.v2",
    "state": "relaygrid.delivery-state.v2", "dlq": "relaygrid.delivery-dlq.v2",
    "checkpoints": "relaygrid.checkpoints.v2", "invalid": "relaygrid.invalid.v2", "config": "relaygrid.config.v2",
}

def canonical_json(value: dict[str, Any]) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()

def stable_delivery_id(event_id: UUID, endpoint_id: UUID) -> UUID:
    return uuid5(NAMESPACE, f"delivery:{event_id}:{endpoint_id}")

def kafka_key(tenant_id: UUID, partition_key: str, endpoint_id: UUID | None = None) -> bytes:
    # Endpoint is included for intents/state so endpoint streams never interleave.
    suffix = f":{endpoint_id}" if endpoint_id else ""
    return f"{tenant_id}:{partition_key}{suffix}".encode()

@dataclass(frozen=True)
class EventEnvelope:
    event_id: UUID
    producer_event_id: str
    tenant_id: UUID
    partition_key: str
    sequence_no: int
    event_type: str
    payload: dict[str, Any]
    occurred_at: datetime
    accepted_at: datetime
    correlation_id: str
    schema_version: ClassVar[int] = SCHEMA_VERSION

    def to_dict(self) -> dict[str, Any]:
        value = asdict(self)
        value["schema_version"] = self.schema_version
        for key in ("event_id", "tenant_id"):
            value[key] = str(value[key])
        for key in ("occurred_at", "accepted_at"):
            value[key] = value[key].astimezone(UTC).isoformat()
        return value

@dataclass(frozen=True)
class DeliveryIntent:
    message_id: UUID
    tenant_id: UUID
    event_id: UUID
    delivery_id: UUID
    endpoint_id: UUID
    partition_key: str
    sequence_no: int
    ordering_key: str
    attempt: int
    created_at: datetime
    correlation_id: str
    subscription_version: str
    payload: dict[str, Any]
    event_type: str = ""
    schema_version: ClassVar[int] = SCHEMA_VERSION

    @classmethod
    def for_event(cls, event: EventEnvelope, endpoint_id: UUID, subscription_version: str) -> "DeliveryIntent":
        did = stable_delivery_id(event.event_id, endpoint_id)
        return cls(uuid5(NAMESPACE, f"message:{did}"), event.tenant_id, event.event_id, did,
                   endpoint_id, event.partition_key, event.sequence_no,
                   f"{event.tenant_id}:{event.partition_key}:{endpoint_id}", 1,
                   event.accepted_at, event.correlation_id, subscription_version, event.payload, event.event_type)

    def to_dict(self) -> dict[str, Any]:
        value = asdict(self); value["schema_version"] = self.schema_version
        for key in ("message_id", "tenant_id", "event_id", "delivery_id", "endpoint_id"): value[key] = str(value[key])
        value["created_at"] = value["created_at"].astimezone(UTC).isoformat()
        return value

@dataclass(frozen=True)
class DeliveryResult:
    delivery_id: UUID
    tenant_id: UUID
    endpoint_id: UUID
    attempt: int
    outcome: str
    http_status: int | None
    retry_after_seconds: float | None
    occurred_at: datetime
    correlation_id: str
    response_ms: int | None = None

    def to_dict(self) -> dict[str, Any]:
        value = asdict(self); value["schema_version"] = SCHEMA_VERSION
        for key in ("delivery_id", "tenant_id", "endpoint_id"): value[key] = str(value[key])
        value["occurred_at"] = value["occurred_at"].astimezone(UTC).isoformat()
        return value

def event_fingerprint(event: EventEnvelope) -> str:
    return hashlib.sha256(canonical_json(event.to_dict())).hexdigest()
