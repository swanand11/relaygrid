# Component 5: Failure Management and DLQ

## Responsibility and call sequence

`FailureManager` owns retry decisions, endpoint rate/circuit coordination, DLQ cascade, ordered replay, and explicit operator resolution. It consumes Component 4's `ExecutionOutcome` and never sends HTTP. PostgreSQL is authoritative; no process-local limiter or breaker state is used.

For each Component 2 claim, the worker calls `authorize_attempt(claim)` before Component 4:

1. `PERMITTED`: call `HttpDeliveryExecutor.execute(claim)`.
2. `DEFERRED`: the manager already changed the delivery to due-at `RETRY_WAIT`, released the claim through `LeaseManager.finish_claim`, and no HTTP attempt was created. Finish the worker lifecycle claim.
3. After execution, call `apply_outcome(outcome)`. It atomically commits delivery status and endpoint breaker/cooldown changes. Call `WorkerLifecycle.finished(claim)` only after this returns successfully.

A stale claim raises `ClaimLost` during a state transition and cannot alter delivery or endpoint state. `CLAIM_LOST` and `WORKER_STOPPING` outcomes are ignored by the state machine. Transactions end before HTTP and before any waiting; deferrals persist a future time and return immediately.

## Retry policy and attempt limit

Endpoint fields are `max_attempts`, `retry_base_ms`, and `retry_max_ms`. `max_attempts` **includes the initial request**. Component 4 increments `deliveries.attempt_count` when it durably creates each `delivery_attempts` row. If a retryable result arrives when `attempt_count >= max_attempts`, that delivery enters DLQ. A terminal result enters DLQ immediately.

The jitter policy is full jitter:

```text
cap_ms = min(retry_max_ms, retry_base_ms × 2^(attempt_number - 1))
delay_ms = U(0, cap_ms)
next_attempt_at = database_now + delay_ms
```

The initial HTTP request has attempt number 1. The attempt number is taken from Component 4's outcome; if a structured pre-attempt execution error has no attempt number, the manager uses at least 1 for the backoff exponent, but does not invent a Component 4 attempt record. Delays are nonnegative and capped by `retry_max_ms`. Retries retain the same delivery ID and Component 1 continues to enforce per-key ordering and due time.

## Outcome classification

| Component 4 outcome | Action | Counts toward circuit |
|---|---|---|
| `SUCCESS` (2xx) | `DELIVERED` | No; successful recovery probe closes breaker |
| `HTTP_4XX` | Terminal DLQ | No; a received 4xx is a successful reachability probe |
| `HTTP_429` | Retry with `Retry-After`; endpoint-wide cooldown | No |
| `HTTP_5XX` | Retry or exhaust to DLQ | Yes |
| Redirect, other HTTP status | Retry or exhaust to DLQ | No |
| Connect/read/write/pool/overall timeout | Retry or exhaust to DLQ | Yes |
| TLS, connection, network failure | Retry or exhaust to DLQ | Yes |
| Signing, serialization, endpoint-policy failure | Terminal DLQ | No |
| Unexpected execution or attempt-persistence failure | Retry or exhaust to DLQ | No |
| `CLAIM_LOST`, `WORKER_STOPPING` | Ignore; ownership/lifecycle handles it | No |

A 4xx is terminal rather than blanket-retried. Redirects are retried because Component 4 deliberately does not follow them. No additional HTTP classification is invented beyond Component 4's enum.

## HTTP 429 and endpoint cooldown

`Retry-After` accepts delta-seconds (including decimal seconds) and HTTP-date. Invalid, negative, non-finite, or past values are ignored. Valid values are capped at `retry_after_max_seconds` (default 3600). The delivery retry time is the later of the jittered backoff and the durable endpoint cooldown. If the header is malformed or absent, a 429 still applies a conservative endpoint cooldown of at least one second, capped by the same upper bound.

The cooldown is stored in `endpoint_rate_limit_state.cooldown_until`, keyed by endpoint. Every worker checks it before reserving a token, so restarts and other workers observe the same restriction. A different endpoint is unaffected.

## PostgreSQL token bucket

Each endpoint has one row in `endpoint_rate_limit_state`: token balance, last refill timestamp, and optional cooldown. A new row starts full at the endpoint's configured burst capacity. Under `SELECT ... FOR UPDATE`, a request refills as:

```text
balance = min(rate_limit_burst, balance + elapsed_database_seconds × rate_limit_per_second)
```

One token is consumed per permitted delivery request. If balance is below one, the manager computes `(1 - balance) / rate_limit_per_second`, sets a due retry time, releases the claim, and returns. Database row locking makes concurrent reservations across worker processes serialize; committed token state survives restart. Endpoint rows isolate buckets. The limiter takes no database lock while waiting because it never waits.

## Circuit breaker

`endpoint_circuit_breakers` persists `CLOSED`, `OPEN`, or `HALF_OPEN`, open-until time, and the probe delivery/claim owner. Qualifying failure timestamps are stored in `endpoint_circuit_failures` and pruned outside the configured `circuit_window_seconds` while the breaker row is locked.

- **CLOSED:** requests may reserve tokens. HTTP 5xx, timeouts, TLS, connection, and network failures are counted. At `circuit_failure_threshold` within the rolling window, transition to OPEN.
- **OPEN:** until `opened_until`, requests defer without consuming a token or creating a Component 4 attempt. Once due, the next eligible request changes the state to HALF_OPEN.
- **HALF_OPEN:** exactly one live Component 2 claim is reserved as the probe. Other workers defer. The reservation is considered stale only when that delivery's persisted claim owner no longer has a live lease. Any HTTP response other than 5xx or a transport failure demonstrates reachability and closes the circuit; a qualifying failure reopens it for `circuit_open_seconds`. A preflight error releases the probe reservation without counting an endpoint failure.

Breaker rows serialize multiple workers. A breaker is per endpoint; 429 and ordinary 4xx do not add failures. In-flight requests already permitted while CLOSED may finish after the breaker opens; their late successes do not close it.

## DLQ, cascade, and ordering

Terminal failures and exhausted retries transition to the existing `DLQ` status, store `dlq_reason`, and set `dlq_entered_at`. Attempts, event, endpoint, sequence, and stable delivery ID remain intact. Under the Component 2 advisory lock for `(tenant_id, partition_key, endpoint_id)`, the same transaction moves all later pending/retry-wait deliveries for that identity to DLQ with a reason naming the earlier failed delivery. A transaction rollback leaves the failed row, cascade, and endpoint coordination unchanged. Other identities are untouched.

An unresolved DLQ row remains an ordering blocker through Component 1. No new status is introduced.

## Ordered replay and operator resolution

`replay_next(tenant_id, partition_key, endpoint_id, operator_id)` requires the authenticated caller identity and locks that ordering identity and selects its earliest unresolved delivery. It replays only when that row is DLQ and its event and active endpoint still belong to the tenant. It moves the row to an immediately due `RETRY_WAIT`; it does not recreate the delivery or erase attempts. Repeated replay calls while that row remains queued return the same delivery ID. Later DLQ deliveries remain blocked. After successful delivery, the next call can queue the next DLQ row. A replay that fails can be retried under normal policy and return to DLQ when exhausted. The service has no operator-authentication subsystem; the application caller must authenticate and authorize the supplied identity before invoking replay or resolution.

`resolve_dlq(delivery_id, operator_id, reason)` is the explicit skip path. It requires the earliest unresolved row to be DLQ, a nonempty reason, and operator identity. It leaves status as DLQ, writes `operator_resolved_at`, and inserts one immutable `delivery_resolution_audit` record in the same transaction. It does not claim that the partner received the event. Component 1 treats this audited marker as resolved for ordering, so later work can proceed. Repeating the same resolution is idempotent and preserves the original audit actor and reason. A later DLQ row cannot be resolved ahead of an earlier unresolved delivery.

## Schema and migration

The frozen P4 migration and five delivery statuses remain unchanged. Additive `migrations/002_failure_management.sql` adds `deliveries.dlq_entered_at` and `deliveries.operator_resolved_at`, plus four Component 5 tables: `endpoint_rate_limit_state`, `endpoint_circuit_breakers`, `endpoint_circuit_failures`, and `delivery_resolution_audit`. The migration runner applies 001 then 002 and is safe to rerun. SQLAlchemy models include those additions for isolated integration-test schemas.

The operator-resolution timestamp is needed so Component 1 can distinguish unresolved DLQ blockers without changing status. The audit table records operator, reason, ordering identity, and database timestamp. No Redis, hosted service, or new queue is involved.

## Integration and observability

- **Component 1:** `RETRY_WAIT` remains gated by `next_attempt_at`; an unresolved DLQ blocks later rows. Only audited operator resolution or durable delivery clears it.
- **Component 2:** `require_owned` fences transitions; `finish_claim` is the only API that releases claim columns when a claimed delivery is committed as delivered, retried, or DLQ.
- **Component 3:** the existing tenant fair scheduler remains the only scheduler. Rate/circuit deferrals return work to PostgreSQL promptly so unrelated eligible work can proceed.
- **Component 4:** outcomes and attempt numbers are consumed as-is; HTTP and signing remain Component 4 responsibilities.

`PrometheusFailureMetrics` exports bounded metric and outcome labels and never uses delivery, event, tenant, endpoint, or partition IDs as labels. The counters cover retry schedule/exhaustion, DLQ entry/cascade/replay, 429/cooldown, rate deferral/token exhaustion, circuit transitions/probe results, classifications, and operator resolution. Delay and cooldown values use histograms. Structured logs include delivery, tenant, endpoint, partition, attempt, category, and transition context; logs contain no payload or signing secret. A worker process should mount the standard Prometheus registry scrape app at its metrics endpoint.

## Validation and limitations

PostgreSQL integration tests use independent sessions against the Docker PostgreSQL service. They cover retry persistence and order, maximum attempts and atomic cascade rollback, endpoint cooldown isolation, concurrent token reservations, refill across manager recreation, breaker threshold and one concurrent half-open probe, endpoint isolation, ordered/idempotent concurrent replay, audited operator resolution, and stale-claim rejection.

The repository still has no running worker service or representative partner load harness. Tests validate database coordination and state transitions, not the requested 100,000-event multi-tenant performance scenario or real partner latency. The caller must wire `authorize_attempt` before every Component 4 request and apply every outcome before acknowledging the worker claim.
