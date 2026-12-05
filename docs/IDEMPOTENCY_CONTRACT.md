# Event identity and idempotency contract

`Idempotency-Key` is optional for backwards compatibility and is scoped to the
authenticated tenant. When supplied, the event ID is deterministically derived
from `(tenant_id, Idempotency-Key)` using UUIDv5. Retries therefore retain the
same event ID even when the first Kafka publication timed out after broker
acceptance. A different request for the same key conflicts with the existing
accepted record instead of creating another logical event.

The event envelope and every intent, result, retry, DLQ, and replay record carry
the same immutable event ID; delivery IDs are deterministic from
`(event_id, endpoint_id)`. HTTP delivery remains at-least-once.

The compatibility implementation currently arbitrates the first request with
the existing tenant-scoped SQL uniqueness constraint while direct Kafka
publication remains the acceptance boundary. Full Kafka-backed idempotency
arbitration requires the configuration/idempotency consumer and compacted claim
stream cutover; this remains an explicit gap and is not claimed as atomic CAS.
