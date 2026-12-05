# Legacy worker retirement boundary

The existing `app/worker_main.py` entry point now defaults to
`WORKER_EXECUTION_MODE=kafka`. In this mode it does not construct
`TenantFairScheduler`, `LeaseManager`, `FailureManager`, `WorkerLifecycle`, or
the PostgreSQL `KafkaDeliveryHandoff`; it starts the Kafka configuration cache,
fan-out consumer, and Kafka delivery worker instead. The former SQL runtime is
available only with the explicit `WORKER_EXECUTION_MODE=legacy-postgres`
rollback setting and must not be enabled concurrently with Kafka workers.

The Kafka worker writes state/result/retry/DLQ records before acknowledging its
intent offset and preserves `event_id` and `delivery_id`. HTTP remains
at-least-once. The retry topic is durable, but a production deployment still
needs a dedicated due-time retry consumer and durable cross-worker ordering gate
before the full acceptance criteria can be claimed.
