# Relaygrid P4 Architecture Contract

This document is the shared v1 contract for the independently implemented Ingestion Plane and Delivery Plane. The executable schema is `migrations/001_shared_foundation.sql`; shared SQLAlchemy definitions live in `app/models/shared.py`; shared Pydantic contracts live in `app/schemas/shared.py`. If prose and code disagree, treat the migration and models as executable truth, then correct this document in a reviewed foundation change before plane implementations rely on the discrepancy.

## 1. Objective and requirements

Relaygrid accepts tenant events and delivers each accepted event to each matching subscribed partner endpoint. The system is multi-tenant, at-least-once, ordered per endpoint and partition key, and allows unrelated keys to progress in parallel. It must support retry with exponential backoff and jitter, per-key failure isolation, ordered dead-letter replay, weighted fair tenant scheduling using Deficit Round Robin (DRR), endpoint token buckets, HTTP 429 `Retry-After`, endpoint circuit breakers, HMAC signatures with overlapping signing-key rotation, worker lease recovery, graceful shutdown, observability, and zero-loss rolling deployment. PostgreSQL is the durable source of truth. Local development uses Docker Compose and no hosted infrastructure.

The foundation commit defines shared vocabulary, tables, models, indexes, and testable contract. Schema presence does not mean the associated runtime feature is implemented.

## 2. Architecture and ownership

```text
 Tenant producers
       |
       v
+----------------------+       PostgreSQL       +----------------------+
| Ingestion Plane      |------------------------>| Durable events,      |
| FastAPI interfaces   |  one transaction:       | subscriptions,       |
| auth, validation,    |  event + deliveries +  | shared delivery state|
| dedupe, fanout       |  outbox                 +----------+-----------+
+----------------------+                                    |
                                                           | outbox relay
                                                           v
                                                     +-----------+
                                                     | Kafka     |
                                                     | 3 local   |
                                                     | partitions|
                                                     +-----+-----+
                                                           | handoff/wakeup
                                                           v
+----------------------+       PostgreSQL       +----------------------+
| Delivery Plane       |<---------------------->| claims, ordering,    |
| DRR, eligibility,    |                        | attempts, retries,   |
| limits, breaker,     |                        | DLQ, leases          |
| signing, HTTP        |                        +----------------------+
+----------+-----------+
           |                         +-------+
           +------------------------>|Redis | fast coordination/cache only
           |                         +-------+
           v
     Partner endpoints
```

Kafka transports handoff and may be partitioned by stream. It is neither the durable source of accepted work nor the fairness scheduler. The three partitions are a local starting configuration, not a scaling ceiling. Redis is an optimization; losing Redis data must not lose accepted events or pending deliveries.

### Plane responsibilities

**Ingestion owns:** producer authentication and tenant resolution; validation of event IDs and sequence numbers; deduplication; atomic persistence of event, matching delivery rows, and outbox; producer sequence tracking; subscription resolution; durable handoff publication. A submitted tenant ID is never trusted.

**Delivery owns:** delivery eligibility and safe claims; endpoint/key ordering; tenant DRR; endpoint token buckets and circuit breakers; Retry-After; signatures and partner HTTP; attempt history; retry timing; DLQ transitions and ordered replay; expired lease recovery; graceful stop and rolling recovery.

Both planes use one shared database and these shared models. Ingestion creates delivery rows; Delivery updates those same rows. Neither plane may make a second authoritative copy of delivery state or redefine event, tenant, subscription, or status semantics.

## 3. Frozen stack

| Concern | Frozen choice | Role |
|---|---|---|
| HTTP API | Python + FastAPI | Producer/control interfaces |
| Database | PostgreSQL | Durable authority |
| Message transport | Kafka | Handoff/transport |
| Cache and coordination | Redis | Non-authoritative fast coordination |
| Partner HTTP | httpx | Delivery requests |
| Tests | Pytest | Automated invariants |
| Metrics | Prometheus | Observability |
| Local containers | Docker + Docker Compose | Local environment |
| CI | GitHub Actions | Build, test, scan |

Do not replace these or add infrastructure without approval. The foundation Compose stack provisions PostgreSQL and an app image used to run shared migrations, verification, and tests. PostgreSQL is published on host port 5432 by default for database clients. Kafka and Redis are required for the complete local platform and will be added with their plane/runtime work.

## 4. Vocabulary

- **Tenant:** authenticated customer boundary. `tenants.id` is internal identity resolved from the credential hash; it is not accepted as producer authority.
- **Producer event ID:** tenant-scoped idempotency key supplied as `event_id`.
- **Event:** immutable accepted producer data plus tenant and canonical ordering metadata.
- **Endpoint:** tenant-owned partner URL and delivery policy.
- **Subscription:** active tenant endpoint subscription to one event type.
- **Delivery:** one stable record for one event and endpoint. Its UUID remains the external idempotency identifier across attempts and replays.
- **Partition key:** producer lifecycle/entity key (`order_id` in the example) that defines a stream per tenant; Delivery scopes that stream to an endpoint.
- **Ordering stream:** `(tenant_id, partition_key, endpoint_id)`; for example `shop_01 + order_42 + endpoint_A`.
- **Delivery attempt:** one recorded partner request try, uniquely numbered within the delivery.
- **Outbox entry:** durable notification to relay after the event transaction commits.
- **Contiguous sequence:** highest sequence such that all positive sequence numbers from the beginning through that number have been accepted for a tenant/key stream.

## 5. Database inventory and ownership

All ten tables are created by `migrations/001_shared_foundation.sql`. Times are PostgreSQL `timestamptz` (timezone-aware). IDs are UUIDs. JSON payloads use JSONB. Foreign keys use `ON DELETE RESTRICT` to preserve history.

| Table | Main fields | Constraints / indexes | Writer/owner |
|---|---|---|---|
| `tenants` | id, name, api_key_hash, base_weight, is_active, created_at | unique API-key hash; positive base weight | Ingestion/admin; shared identity |
| `events` | id, tenant_id, producer_event_id, partition_key, sequence_no, event_type, payload, occurred_at, accepted_at | unique `(tenant_id, producer_event_id)` and `(tenant_id, partition_key, sequence_no)`; stream lookup index | Ingestion |
| `endpoints` | id, tenant_id, name, url, is_active, rate_limit_per_second, rate_limit_burst, max_attempts, retry_base_ms, retry_max_ms, circuit_failure_threshold, circuit_window_seconds, circuit_open_seconds, created_at | unique `(tenant_id, name)`; composite `(id, tenant_id)` supports tenant-safe subscription FK; positive policy values | Configuration/Ingestion; Delivery consumes |
| `subscriptions` | id, tenant_id, endpoint_id, event_type, is_active | endpoint must belong to same tenant; unique `(endpoint_id, event_type)`; composite endpoint/tenant foreign key prevents cross-tenant subscription; active tenant/type lookup index | Ingestion/configuration |
| `deliveries` | id, tenant_id, event_id, endpoint_id, partition_key, sequence_no, status, attempt_count, next_attempt_at, locked_by, lease_until, last_http_status, last_error, dlq_reason, delivered_at, created_at, updated_at | unique `(event_id, endpoint_id)` and `(endpoint_id, partition_key, sequence_no)`; scheduling, ordering, expired-lease indexes | Ingestion creates; Delivery updates |
| `delivery_attempts` | id, delivery_id, attempt_number, started_at, finished_at, http_status, response_excerpt, error_message, duration_ms | unique `(delivery_id, attempt_number)` | Delivery |
| `outbox` | id, tenant_id, event_id, message_type, published_at, created_at | unpublished partial index | Ingestion inserts; outbox relay marks published |
| `tenant_scheduling_state` | tenant_id, weight, deficit, quantum, last_scheduled_at, updated_at | tenant primary key; positive weight/quantum | Delivery (DRR state) |
| `endpoint_signing_keys` | id, endpoint_id, key_id, encrypted_secret, is_active, valid_from, valid_until, created_at | unique `(endpoint_id, key_id)`; validity check; active lookup index | Secret/configuration management; Delivery reads |
| `event_streams` | tenant_id, partition_key, contiguous_sequence | composite primary key; nonnegative sequence | Ingestion |

`endpoint_signing_keys.encrypted_secret` stores ciphertext only. Key encryption/decryption material is external runtime configuration and must never be committed. SQL migration/model lengths, defaults, nullability, constraints, and indexes are the executable details.

Component 5's additive `migrations/002_failure_management.sql` owns four additional runtime tables (`endpoint_rate_limit_state`, `endpoint_circuit_breakers`, `endpoint_circuit_failures`, `delivery_resolution_audit`) and two delivery timestamps (`dlq_entered_at`, `operator_resolved_at`). These additions do not change the frozen set of five delivery statuses or the P4 foundation migration. The operator marker lets eligibility clear a DLQ ordering blocker while retaining DLQ as the truthful delivery outcome; its corresponding audit row records the operator, reason, and time.

### Frozen delivery statuses

Exactly these enum values are valid:

- `PENDING`: accepted and waiting for scheduling.
- `PROCESSING`: claimed by a worker.
- `RETRY_WAIT`: a previous attempt failed; waiting for its retry time.
- `DELIVERED`: successfully delivered.
- `DLQ`: retry limit exhausted; awaiting replay or intervention.

There is no `BLOCKED` status. A row is blocked in scheduling terms if an earlier subscribed delivery for the same endpoint/key remains unresolved. An earlier `DLQ` row remains unresolved until replay succeeds or an approved operator action explicitly resolves it. Never skip it silently.

## 6. Producer event contract and canonical representation

Example producer request:

```json
{
  "event_id": "evt_1002",
  "event_type": "ORDER_PAID",
  "order_id": "order_42",
  "sequence": 2,
  "payload": { "amount": 1500 },
  "occurred_at": "2026-12-04T09:30:00Z"
}
```

`occurred_at` is optional at the boundary; when omitted, ingestion supplies the acceptance-time policy. Naive timestamps are rejected. Canonical internal data includes `tenant_id` from authentication, `producer_event_id`, `partition_key` from `order_id`, `sequence_no` from `sequence`, `event_type`, `payload`, and `occurred_at`. The Pydantic boundary model intentionally rejects unknown fields such as producer-supplied `tenant_id`.

Producer rules: event ID is unique per tenant; sequence is positive, monotonically increasing and contiguous per tenant/partition key; a retry uses the same ID and sequence. Do not silently skip a missing sequence. Future sequence rows may be accepted while an earlier sequence is missing, but must not deliver before the gap closes.

## 7. Ordering and sequence rules

The logical delivery ordering key is `(tenant_id, partition_key, endpoint_id)`. Sequence uniqueness on events is `(tenant_id, partition_key, sequence_no)` and on deliveries is `(endpoint_id, partition_key, sequence_no)`. Delivery eligibility requires all of the following:

1. `sequence_no` is no greater than `event_streams.contiguous_sequence` for that tenant/key.
2. No earlier subscribed delivery for the same endpoint/key remains unresolved (`PENDING`, `PROCESSING`, `RETRY_WAIT`, or `DLQ`); only a successful delivery or explicitly approved resolution clears it.
3. Retry time has arrived.
4. Endpoint is active and its rate limiter and circuit breaker permit work.

A missing sequence keeps later events ineligible without inventing a delivery row for an event not yet accepted. `event_streams` stores the contiguous watermark; the ingestion transaction that receives a missing predecessor must advance the watermark across all already persisted consecutive events. Kafka ordering helps transport but does not replace these database checks. Different keys, and different endpoint streams, can progress independently.

## 8. Atomic acceptance and outbox handoff

For a newly accepted event, ingestion writes the immutable event, one delivery per active matching subscription, the stream watermark update, and an outbox entry in one PostgreSQL transaction. Deduplication must return/reconcile the original accepted event and must not create duplicate delivery rows. The outbox relay publishes messages to Kafka and only then records publication; crashes can publish duplicates, so consumers must be idempotent. Kafka loss/replay cannot erase database work. Delivery work is recoverable from PostgreSQL delivery records.

## 9. Retry, DLQ, and replay

Delivery uses capped exponential backoff with full jitter and endpoint retry settings; `max_attempts` includes the initial request (default 8). HTTP 429 honors and caps `Retry-After` and applies a durable cooldown for that endpoint only. A failed delivery blocks only its endpoint/key; unrelated keys continue. Exhaustion moves the delivery and later pending/retry deliveries for that key to DLQ in sequence order. DLQ replay selects only the earliest unresolved delivery and preserves its original ID and order. An explicit audited operator resolution may release an ordering blocker without marking the delivery as partner-delivered. Every request attempt has a durable `delivery_attempts` record. Retries and replay are at-least-once, so partners should deduplicate using the stable delivery ID. The system must not claim exactly-once external effects.

## 10. Fairness, limits, and circuit breakers

Fairness is per tenant, implemented as logical per-tenant queues over PostgreSQL delivery rows and fixed-weight DRR. Tenant weight determines quantum; with continuous eligible work and weights 3:1, service should approximate a 3:1 share. A single global FIFO is forbidden. `tenant_scheduling_state` is delivery-plane state. Dynamic latency-aware weights are a future enhancement and cannot replace the fixed baseline.

Rate limiting and circuit breakers are per endpoint. Rate limit settings and breaker thresholds/windows/open durations live with the endpoint. Breaker runtime states are closed, open, and half-open. Component 5 coordinates token buckets, 429 cooldowns, breaker state, and half-open probes in PostgreSQL so worker restarts cannot reset decisions; Redis is not required. Rate limits, breakers, and Retry-After for one endpoint must not stall unrelated endpoints.

## 11. HMAC and key rotation

Partner requests are signed with HMAC using endpoint keys. Stored secrets are encrypted at rest in `encrypted_secret`; plaintext must never be persisted or committed. Key IDs identify signatures. Rotation permits two keys to be valid simultaneously; each delivery request during overlap carries signatures for both active valid keys. Delivery runtime owns request signing. Encryption key management and signature header wire format must be specified by the delivery implementation and documented before release; they are not encoded by this schema alone.

## 12. Claims, leases, shutdown, and delivery semantics

Workers claim rows safely across processes and record `locked_by`/`lease_until`; claims must include durable eligibility/order checks and must not hold a transaction open during partner network calls. A lease expiry makes a processing delivery recoverable; recovery must tolerate a request that may have reached the partner before the worker died. A worker acknowledges work only after successful partner delivery is durably recorded. Graceful shutdown stops new claims, finishes or safely releases/lets leases expire for in-flight work, and flushes durable attempt/result state. Rolling deployments rely on PostgreSQL state and lease recovery, not in-memory ownership.

Duplicate external requests are possible and allowed by the at-least-once contract. Stable delivery IDs support consumer idempotency. No accepted event or pending delivery may be lost when Kafka or Redis restarts.

## 13. Modification rules and deferred features

Frozen decisions in this contract, the migration, status enum, canonical schemas, uniqueness rules, and ownership boundaries require a reviewed shared-contract change before alteration. Plane agents may add implementation files, plane-owned services/repositories, and tests, but may not create another event/delivery schema, introduce statuses, change tenant identity semantics, alter sequence or subscription meaning, or independently migrate shared columns. Any necessary shared migration is coordinated and documented by the foundation owner.

Deferred from foundation: complete ingestion API; complete delivery worker; DRR execution; dynamic scheduling; retry execution engine; DLQ replay engine; HMAC request execution; circuit-breaker and rate-limiter execution; full mock partner; 100,000-event load test; Kubernetes deployment. Kafka and Redis Compose services, Prometheus instrumentation, and full operational deployment are also runtime work. These features must follow the frozen contract when implemented.

Known limitations: no producer authentication implementation or key provisioning exists yet; API `occurred_at` defaulting is a plane policy; no automated immutable-event trigger is included, so repositories must treat event payloads as append-only. Component 5's additive migration contains endpoint coordination and operator-resolution audit state; the frozen P4 delivery enum and original foundation migration remain unchanged.

## 14. Required test invariants

Plane implementations must test at least:

1. Duplicate tenant/event ID creates no second event or delivery set.
2. Tenant credentials determine ownership; spoofed tenant IDs cannot cross tenants.
3. Event, all subscribed deliveries, and outbox commit or roll back atomically.
4. Sequence gaps block later delivery; filling a gap advances the contiguous watermark correctly.
5. Ordering holds per endpoint/key across retries, workers, and replay; unrelated keys/endpoints progress.
6. Only the five frozen statuses are stored; state transitions preserve unresolved DLQ blocking.
7. Delivery and attempt uniqueness hold under concurrent claims/retries.
8. Expired leases recover without losing work; duplicate external requests retain the same delivery ID.
9. Retry backoff is bounded/jittered; 429 delay applies only to its endpoint; exhaustion DLQs blocked later rows in order.
10. DRR with continuously eligible tenants approximates configured weight proportions and avoids global FIFO starvation.
11. Endpoint token buckets and closed/open/half-open breakers isolate endpoints.
12. Key rotation signs with every currently valid active key; plaintext secrets are not stored.
13. Kafka duplicate publication/consumption and Redis loss do not lose accepted work.
14. Graceful shutdown and rolling worker replacement preserve pending work and ordering.
15. Time fields are timezone-aware at API/model boundaries.
