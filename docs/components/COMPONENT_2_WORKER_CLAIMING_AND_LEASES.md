# Component 2: Worker Claiming and Lease Management

## Scope and public interfaces

The lease manager claims one delivery at a time and owns its processing lease. It does not execute partner HTTP calls, update attempts based on HTTP responses, run DRR, apply retry policy, or implement rate limits, breakers, signatures, or DLQ replay.

Public module: `app.delivery.leases`.

- `LeaseManager(session_factory, lease_seconds=30, max_candidate_scan=32, recovery_batch_size=100)`
- `claim_next(worker_id) -> DeliveryClaim | None`: uses Component 1 to find candidates, claims at most one, and skips a bounded number of candidates invalidated by races.
- `claim_candidate(delivery_id, worker_id) -> DeliveryClaim | None`: atomically attempts the supplied candidate after a database eligibility recheck.
- `renew(claim, lease_seconds=None) -> DeliveryClaim`: extends only a live current lease.
- `release_unstarted(claim) -> None`: returns current unstarted work to `PENDING`; callers must only use it before the HTTP executor begins a request.
- `require_owned(session, claim) -> Delivery`: locks a live owned processing row inside the caller's transaction. The HTTP executor must use it in the same transaction that persists its result/state transition.
- `finish_claim(session, claim, status, next_attempt_at=None, dlq_reason=None) -> Delivery`: validates ownership and commits a supported `DELIVERED`, `RETRY_WAIT`, or `DLQ` transition within the caller's transaction, releasing the lease fields atomically. Related retry/circuit/DLQ changes belong in that same transaction.
- `expired_claims(limit=None) -> list[RecoveredLease]`: observes expired leases without mutation.
- `recover_expired(limit=None) -> list[UUID]`: atomically changes expired claims to immediately due `RETRY_WAIT` and clears owner/lease fields.
- `WorkerLifecycle(lease_manager)`: tracks claims as unstarted or started, rejects new work during shutdown, releases unstarted work, waits for started work up to the grace period, and leaves unfinished started work leased for recovery.

A `DeliveryClaim` includes delivery/ordering identity, stable `worker_id`, a fresh per-claim UUID token, and the database-generated lease expiration.

## Claiming and Component 1 integration

`claim_next` calls `DeliveryEligibilityService.next_eligible` for its first candidate. It reuses Component 1's `eligible_delivery_statement` for candidate scans and exact post-lock rechecks; no ordering predicate is copied into this module. A scan is bounded by `max_candidate_scan` and is not a claim batch. A future DRR scheduler should choose a tenant candidate through Component 1 and pass its delivery ID to `claim_candidate`.

For each candidate the manager:

1. Reads its immutable tenant/key/endpoint identity.
2. Acquires `pg_try_advisory_xact_lock(hashtextextended(jsonb_build_array(tenant_id, partition_key, endpoint_id)::text, 0))`.
3. Reads PostgreSQL `clock_timestamp()` and re-runs the Component 1 eligibility predicate for that exact delivery with `SELECT ... FOR UPDATE`.
4. If still eligible, atomically sets `PROCESSING`, the owner token, and `lease_until = clock_timestamp() + lease_duration`, returning the database-generated expiration.
5. Commits before returning the claim. No partner network call occurs inside the transaction.

If the lock is held or eligibility changed, the candidate is abandoned and `claim_next` advances to another eligible candidate, up to its scan bound. `claim_candidate` returns `None` for a stale or contended candidate.

## Exclusive ownership and fencing

The shared schema has no `lease_generation` column. To avoid a schema change, `locked_by` stores `worker_id:claim_token`, with a fresh random UUID token on every claim/reclaim. The stable worker identity is preserved in the prefix; the unique token fences old claim handles. The string is bounded to fit `varchar(255)`.

Every renew, release, and `require_owned` operation checks delivery ID, `PROCESSING` status, exact owner value, and `lease_until > clock_timestamp()`. A stale handle therefore cannot mutate a reassigned row even if it has the same stable worker ID. `require_owned` uses `FOR UPDATE` and must remain in the same transaction as the executor's result update.

The token is a database compare-and-set fencing capability, not a monotonic external fencing sequence. It protects database state. It cannot retract an HTTP request that was already sent after a worker became stale; external delivery remains at-least-once and partners should deduplicate by delivery ID.

## Ordering and recovery

The advisory lock serializes concurrent claim transactions for `(tenant_id, partition_key, endpoint_id)`. After the claim transaction commits, the durable `PROCESSING` row blocks later rows through Component 1's anti-join. Separate identities can be claimed concurrently.

Recovery selects at most `limit` expired `PROCESSING` rows ordered by lease expiration, using `FOR UPDATE SKIP LOCKED`, then updates them in the same statement/transaction to `RETRY_WAIT`, `next_attempt_at = clock_timestamp()`, and null owner/lease values. Recovery does not mark a delivery delivered or increment attempt count because a crashed worker may have sent a request without recording the result. The row remains unresolved and continues blocking later rows. Repeated and concurrent recovery calls are safe; only one worker updates each row.

Database `clock_timestamp()` is authoritative for lease creation, renewals, expiry detection, and recovery. Application clocks are not used to decide lease validity.

## Shutdown behavior

`WorkerLifecycle.claim_next` holds its local condition lock until the DB claim is registered, preventing shutdown from missing an in-flight claim. `shutdown(grace_period_seconds)` first stops accepting new claims, returns unstarted claims to `PENDING` through owner-checked release, then waits for started claims until the grace deadline. Completed work is removed from the local registry by `finished(claim)` after the executor has durably recorded its result. Any started work still active at the deadline is left `PROCESSING` with its lease intact; normal expiry recovery makes it retryable later. The lifecycle does not infer request success or failure.

The executor must call `mark_started` immediately before starting partner I/O. If shutdown has started, `mark_started` rejects the claim, allowing the lifecycle to release it as unstarted.

## Configuration and operational bounds

- Default lease duration: 30 seconds.
- Default candidate scan bound: 32 candidates per `claim_next` call.
- Default recovery batch size: 100 expired rows.
- Candidate scan and recovery limits must be positive; lease duration must be positive.
- Worker ID must be stable across that worker's process lifetime and no longer than 200 characters.
- Component 5 adds endpoint coordination and resolution-audit tables in migration 002; it adds no delivery status, Redis lease, or Docker Compose service.

## Test and performance evidence

PostgreSQL integration tests use isolated per-test schemas and independent pooled sessions. They race claim attempts and recovery workers, then assert the persisted delivery state and ownership values. The suite verifies same-delivery exclusivity, per-key exclusivity, different-key concurrency, post-lock eligibility changes, owner checks, stale-token rejection, recovery, ordering after recovery, and shutdown handling.

A PostgreSQL performance test seeds 3,000 deliveries across 100 ordering keys: 50 eligible tails, 50 expired processing tails, and delivered predecessors. On the local PostgreSQL 16 container after `ANALYZE`, the candidate `EXPLAIN ANALYZE` took 0.472 ms; the recovery candidate plan took 0.140 ms and used `ix_deliveries_expired_lease`. End-to-end `claim_candidate`/`claim_next` call timing, including session creation and transaction commit, was 15.195 ms in the uncontended case. A claim attempt while the ordering advisory lock was held returned in 10.745 ms (the lock is try-only; this includes connection/session overhead). Recovering 50 expired rows took 6.419 ms. The claim plan used `ix_deliveries_tenant_schedulable`, the stream lookup, event/endpoint primary keys, and an anti-join. These are local measurements on 3,000 rows, not production-scale guarantees. The suite does not measure long-duration high-contention throughput; the concurrency tests verify correctness under overlapping transactions.

## Component 3 executor contract

The future executor should:

1. Obtain a `DeliveryClaim`; do not persist or reconstruct its token.
2. Call lifecycle `mark_started` immediately before network I/O.
3. Renew as needed before expiry; if renewal raises `ClaimLost`, stop acting on the claim.
4. In a short result transaction, call `LeaseManager.require_owned(session, claim)` and persist the HTTP result/state transition before commit.
5. Call lifecycle `finished(claim)` only after that durable transaction commits.
6. On shutdown before I/O begins, leave the claim unstarted so shutdown can release it. If I/O has begun and outcome is uncertain, leave the lease to expire rather than assuming failure.

## Known limitations

- The shared `locked_by` field combines worker ID and claim token. Any future consumer that expects it to equal only a worker name must use `DeliveryClaim.worker_id` instead.
- There is no persisted attempt-start marker. Safe release is limited to work the local lifecycle knows has not started.
- A fresh random token fences database writes but is not a monotonic token that a remote endpoint can compare. At-least-once requests may still duplicate after crashes or lease expiry.
- Advisory lock hashing may serialize unrelated identities on a hash collision, but cannot permit concurrent claims for the same identity.
- Recovery batch throughput and contention need larger-volume load tests before production sizing.
