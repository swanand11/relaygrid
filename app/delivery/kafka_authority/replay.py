from __future__ import annotations
from datetime import UTC, datetime
from uuid import UUID, uuid4
from .contracts import TOPICS, canonical_json, kafka_key

def replay_dlq(record: dict, *, actor: str, reason: str, producer, generation: int = 1) -> None:
    """Replay an existing DLQ record without allocating a new logical ID."""
    delivery_id = UUID(record["delivery_id"])
    audit = {"schema_version": 2, "replay_id": str(uuid4()), "delivery_id": str(delivery_id),
             "event_id": record["event_id"], "actor": actor, "reason": reason,
             "generation": generation, "occurred_at": datetime.now(UTC).isoformat()}
    producer.send(TOPICS["state"], key=str(delivery_id).encode(), value=canonical_json({
        "schema_version": 2, "delivery_id": str(delivery_id), "event_id": record["event_id"],
        "from_state": "DLQ", "to_state": "PENDING", "attempt": 0,
        "at": audit["occurred_at"], "replay_generation": generation,
    })).get(timeout=30)
    producer.send(TOPICS["intents"], key=kafka_key(record["tenant_id"], record["partition_key"], record["endpoint_id"]),
                  value=canonical_json({**record, "attempt": 1, "replay_generation": generation})).get(timeout=30)
    producer.send(TOPICS["dlq"], key=str(delivery_id).encode(), value=canonical_json({**audit, "type": "REPLAY"})).get(timeout=30)
