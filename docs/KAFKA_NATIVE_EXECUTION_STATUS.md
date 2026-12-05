# Kafka-native execution status

Implemented in this increment:

- `ConfigurationCache`: bounded, version-ordered endpoint cache with stale
  update rejection, expiry, deletion, readiness, and lag instrumentation.
- `FanoutConsumer`: validates v2 event envelopes, resolves subscriptions from
  the local cache, publishes deterministic endpoint intents, waits for every
  broker acknowledgement, and commits only after output publication.
- Invalid input quarantine topic (`relaygrid.invalid.v2`) with source topic,
  partition, offset, reason, and payload excerpt.
- Configuration and invalid-message topics are provisioned in local Compose.

Known limitations are intentional and explicit: configuration publishing and
cache bootstrap wiring are not yet connected to the worker process; the legacy
worker still claims PostgreSQL deliveries; and fan-out currently uses durable
idempotent output plus replay-safe IDs rather than Kafka consume-transform-
produce transactions. Consequently this is not yet a complete Kafka-native
execution pipeline.
