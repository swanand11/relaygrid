# Component 1: Delivery Eligibility and Ordering

## Responsibilities

This component makes read-only decisions about whether an existing `deliveries` row can be attempted now. It implements eligibility checks over the shared PostgreSQL schema and returns candidates for later scheduler/worker components. It does not mutate delivery rows, claim work, make HTTP requests, execute retries, use Redis, implement DRR, or handle DLQ replay.

Public entry point: `app.delivery.eligibility.DeliveryEligibilityService`.

- `next_eligible(now=None, tenant_id=None)` returns one deterministic eligible row or `None`. The ordering is for reproducibility; it does not implement tenant fairness.
- `eligible_by_tenant(now=None, per_tenant_limit=1, tenant_id=None)` returns a mapping from tenant UUID to that tenant's oldest eligible rows. The SQL applies the optional limit independently per tenant.
- `is_sequence_contiguous(tenant_id, partition_key, sequence_no)` checks the persisted producer-stream watermark.

Times passed in are timezone-aware. If omitted, the service uses the current UTC time.

## Ordering identity and schema mapping

The ordering identity is `(tenant_id, partition_key, endpoint_id)`. For example, `tenant_01 + order_42 + endpoint_A` is independent of `tenant_01 + order_43 + endpoint_A` and `tenant_01 + order_42 + endpoint_B`.

The `deliveries` row carries all three values. `events` and `event_streams` provide the producer stream watermark keyed by `(tenant_id, partition_key)`. The `endpoints` join verifies the endpoint is active and belongs to the same tenant. The query also joins `events` by both event ID and tenant to avoid returning corrupt cross-tenant rows. No shared tables, statuses, or schema fields were changed.

## Eligibility rules

A candidate must:

1. Have status `PENDING` or `RETRY_WAIT`.
2. Have a due schedule. A `PENDING` row with null `next_attempt_at` means due immediately. `RETRY_WAIT` requires a non-null retry timestamp at or before `now`.
3. Have `sequence_no <= event_streams.contiguous_sequence` for its tenant and key.
4. Belong to an active endpoint owned by the same tenant.
5. Have no earlier actual delivery row for the same tenant, endpoint, and key whose state is unresolved.

Every earlier status except `DELIVERED` is unresolved: `PENDING`, `PROCESSING`, `RETRY_WAIT`, and unresolved `DLQ` rows block later rows. There is no `BLOCKED` status. Successful replay changes a DLQ row to `DELIVERED`. The audited Component 5 operator-resolution marker explicitly releases a DLQ blocker without falsely recording it as partner-delivered.

The engine trusts `event_streams.contiguous_sequence` to be correctly maintained by ingestion. It does not infer the watermark by scanning events and does not manufacture delivery rows for missing producer events.

## SQL query strategy

The SQLAlchemy query in `queries.py` keeps `deliveries` as its candidate relation and performs correlated `EXISTS` checks for the event tenant, active endpoint ownership, and producer stream watermark. It filters currently due `PENDING`/`RETRY_WAIT` work and uses a correlated `NOT EXISTS` anti-join for earlier unresolved deliveries. An operator-resolved DLQ row remains DLQ for audit, but no longer blocks. PostgreSQL may transform these predicates into semi/anti joins in its plan.

The predecessor check only searches actual delivery records. This is necessary for sparse subscriptions: if an endpoint has delivery rows for sequences 1 and 3, there is no synthetic sequence-2 delivery to block 3. The producer watermark still prevents delivery 3 while producer sequence 2 is missing.

The query supports tenant filtering. The grouped candidate query uses `row_number()` partitioned by tenant, so a cap does not accidentally become a global FIFO cap.

## Example outcomes

| Producer watermark | Endpoint delivery rows | Eligible rows |
|---:|---|---|
| 1 | seq 1 PENDING; seq 3 PENDING | seq 1 only; seq 3 is beyond the watermark |
| 3 | seq 1 DELIVERED; seq 3 PENDING; no seq 2 delivery | seq 3; sequence 2 may be unsubscribed |
| 3 | seq 1 PROCESSING; seq 3 PENDING | none for this key/endpoint |
| 3 | seq 1 DLQ; seq 3 PENDING | none for this key/endpoint |
| 3 | endpoint A seq 1 DLQ; endpoint B seq 1 PENDING | endpoint B seq 1 only |
| 3 | key order-42 seq 1 DLQ; key order-43 seq 1 PENDING | order-43 seq 1 only |
| 3 | seq 1 DELIVERED; seq 2 RETRY_WAIT due in future | none until retry time |

## Component 2 integration contract

Eligibility results are snapshots, not ownership claims. A future worker must not select a candidate, release the database transaction, and then mark it processing later.

For atomic claiming, Component 2 should use a short transaction and serialize by ordering identity:

1. Select a candidate ordering identity.
2. Acquire a transaction-scoped advisory lock derived from `(tenant_id, partition_key, endpoint_id)`; for example, hash a canonical tuple with `hashtextextended` and use `pg_try_advisory_xact_lock(bigint)`. Hash collisions only serialize unrelated keys and do not permit out-of-order work.
3. Re-run the eligibility predicate for that identity after acquiring the lock. Do not rely on the earlier candidate snapshot.
4. Lock the eligible delivery row (`FOR UPDATE`), set status to `PROCESSING`, populate `locked_by` and `lease_until`, then commit.
5. Make no partner network call while holding this transaction or advisory lock.

After commit, another worker may acquire the ordering lock, but the first delivery is now `PROCESSING`, so the anti-join excludes later rows for that key. Different keys and endpoints use different locks and can proceed independently. The worker/lease component owns claim, lease expiry and state transitions; this component exposes no claim API.

## Existing indexes and performance

The query uses existing schema indexes only:

- `uq_deliveries_endpoint_partition_sequence` supports predecessor lookups by endpoint/key/sequence.
- `ix_deliveries_ordering` includes endpoint/key/sequence/status for ordering scans.
- `ix_deliveries_tenant_schedulable` supports tenant/status/schedule candidate lookup.
- `event_streams` primary key supports tenant/key watermark lookup.
- Endpoint and event primary keys support ownership joins.

The PostgreSQL integration performance test inserts 3,000 endpoint deliveries over 100 keys, with each key's earlier rows delivered and final row pending, then runs `ANALYZE` and `EXPLAIN (ANALYZE, BUFFERS)`. On the local PostgreSQL 16 test container, the query returned one candidate per key in about 0.67 ms execution time (about 3.06 ms planning time) after statistics collection. The plan used a bitmap scan through `ix_deliveries_tenant_schedulable`, hashed the 100 stream rows, applied an anti-join for earlier unresolved deliveries, and used primary-key lookups for events/endpoints. The 3,000-row predecessor anti-side used a sequential scan, which is reasonable at this test size; larger deployments should repeat the plan check with production-like cardinality and status distribution. The plan is printed under pytest `-s`. No extra index is added without plan evidence.

## Tests

Unit tests validate query arguments and timezone handling. PostgreSQL integration tests exercise sequence ordering, retry times, unresolved statuses, endpoint/key/tenant isolation, sequence gaps, sparse subscriptions, duplicate producer-event uniqueness, grouped candidates and a 3,000-row query plan. Integration tests require `DATABASE_URL` and create/drop isolated temporary schemas; they skip when run without a database URL.

## Known limitations

- The repository contains no ingestion plane, so the component assumes ingestion persists `event_streams.contiguous_sequence` transactionally and correctly.
- Duplicate producer-event idempotency behavior belongs to ingestion. This component tests that the shared uniqueness constraint prevents a duplicate event row; it cannot test missing ingestion logic.
- The eligibility read is not concurrency-safe as a claim by itself. Component 2 must implement the transaction-scoped ordering lock and recheck protocol above.
- Circuit breaker and rate-limit eligibility are excluded here; they are later endpoint-level delivery checks.
- The endpoint active flag is checked at candidate query time. A future claim transaction must check it again after taking the ordering lock.
