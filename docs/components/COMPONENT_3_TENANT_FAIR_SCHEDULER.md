# Component 3: Tenant Fair Scheduler

## Responsibilities and interfaces

`TenantFairScheduler` chooses one tenant's candidate and delegates the atomic
claim to Component 2. It asks Component 1's `eligible_by_tenant` method for at
most one oldest eligible delivery per tenant. It does not reproduce sequence,
retry-time, endpoint-activity, or earlier-delivery checks. `LeaseManager` still
owns the ordering advisory lock, recheck, durable `PROCESSING` transition, and
lease token.

Create the scheduler with the application's SQLAlchemy session factory and a
`LeaseManager`, then call `claim_next(worker_id=...)`. The API returns the C2
`DeliveryClaim`, or `None` when no candidate could be claimed within the scan
bound. It does not execute delivery work.

## DRR policy

- Delivery scheduling cost is one deficit unit.
- Tenant `base_weight` is the fixed positive weight and quantum. The default
  comes from the shared schema and is 1. The scheduler accepts weights from 1
  through 1000; larger persisted values are rejected until the operational
  bound is deliberately changed.
- `tenant_scheduling_state.weight` and `.quantum` are synchronized from
  `tenants.base_weight` when the tenant is visited. A weight change takes
  effect on the next scheduling pass and resets that tenant's deficit to zero.
- A tenant with remaining positive deficit continues its current burst. When no
  eligible tenant has positive deficit, the least recently scheduled eligible
  tenant is visited; ties use tenant UUID for deterministic ordering. The visit
  adds one quantum, then a successful claim costs one unit.
- `last_scheduled_at` persists the rotation across processes. A successful
  reservation updates it using PostgreSQL `clock_timestamp()`.
- When a tenant has no currently eligible work, its deficit is reset to zero.
  Inactive tenants are excluded and their existing deficit is cleared. New
  tenants enter with zero deficit on their first eligible scheduling pass.

With continuously eligible tenants of weights 4, 2, and 1, successful claim
opportunities converge to 4:2:1. These are scheduling opportunities, not
guaranteed HTTP throughput. Endpoint latency, retry behavior, worker capacity,
and endpoint controls still affect completed-delivery throughput.

## Concurrent workers and transaction boundaries

PostgreSQL is the authority for scheduling state. Each selection/reservation
uses a transaction-scoped two-integer advisory lock in a key space separate from
Component 2's one-bigint ordering locks. The transaction reads the active
tenant rotation, asks Component 1 for tenant-filtered eligibility one tenant at
a time, clears idle deficits, synchronizes visited tenant weights, reserves one
deficit unit, and advances the rotation. This avoids materializing a tenant's
full backlog for a scheduling decision. It commits before calling
`LeaseManager.claim_candidate`, so no scheduler transaction or global
scheduling lock is held during the C2 claim or delivery execution.

The reservation prevents concurrent scheduler instances from spending the same
deficit unit. If C2 rejects a stale/contended candidate, the scheduler clears
that tenant's remaining deficit for this turn and moves it behind the other
tenants. This avoids repeatedly retrying a tenant whose candidate cannot be
claimed. It then tries another tenant, up to
`max_candidate_scan` (default 32). A failed candidate advances the timestamp so
it does not block later candidates in that scheduling call. The scan bound
counts inspected tenants. If more than 32 idle tenants precede a busy tenant,
repeated polling advances through the persisted rotation until it reaches that
tenant.

A process crash after reservation commit but before a successful claim can lose
one unit of deficit. The existing schema has no reservation record to recover
that unit. This creates bounded fairness skew rather than duplicate ownership
or delivery-state corruption. Scheduler instances never keep a database
transaction open during HTTP delivery.

## Failure and special cases

- No eligible work in the bounded scan: return `None`, clear deficits for
  visited active tenants, and leave delivery state unchanged.
- Retry not due, unresolved earlier delivery, inactive endpoint, or missing
  contiguous producer sequence: Component 1 omits the candidate; the scheduler
  skips that tenant. It does not change retry or ordering behavior.
- Inactive tenant: omit it from rotation even if an eligibility snapshot
  includes its delivery; clear any existing deficit.
- C2 claim race or ordering-lock contention: clear that tenant's deficit for
  this turn, log the failed attempt, and scan another tenant within the bound.
- Weight changed: synchronize weight and quantum and start with zero deficit.
- Large tenant backlog: query Component 1 for one candidate from each visited
  tenant, so memory use is independent of backlog size. The scan bound limits
  tenant queries per call.

Circuit-breaker and endpoint rate-limit enforcement are not implemented in the
current repository's eligibility or claim APIs; this scheduler does not add or
change those behaviors.

## Logging and metrics

The repository has no existing Prometheus client or metric registry. The
scheduler emits standard structured log records for successful and failed
claims, including tenant and delivery IDs, weight, deficit before/after,
eligible tenant count, scan count, and claim outcome. It also accepts an
optional `SchedulerMetrics` sink with low-cardinality outcome, eligible tenant
count, candidate scan count, and duration fields. Tenant IDs are intentionally
not metric labels. Sink errors are logged and do not fail scheduling.

## Tests and performance

PostgreSQL integration tests cover the 4:2:1 long-run ratio, idle deficit reset,
failed-claim turn relinquishment, invalid weight handling, and eight concurrent
scheduler instances claiming distinct rows without lost state. They use the
existing isolated-schema PostgreSQL test fixture.

The 100,000-delivery stress probe is opt-in to keep normal test runs small. Run
it with:

```sh
RUN_SCHEDULER_LOAD_TESTS=1 pytest -q -s tests/integration/delivery/test_tenant_fair_scheduler_postgres.py::test_scheduler_100k_delivery_backlog_keeps_small_tenant_schedulable
```

It seeds 100,000 independent eligible deliveries for one tenant and 100 for a
second tenant, executes 100 scheduler calls, and prints the service distribution,
small-tenant claim-call latency, and elapsed time. The claim-call timing is not
accept-to-delivery latency: there is no delivery executor or HTTP result path in
this repository yet. Scheduler latency cannot establish the overall two-second
accept-to-delivery target without that path.

## Limitations

- The existing state schema has no global cursor or durable reservation
  identifier. `last_scheduled_at` provides a deterministic persisted rotation;
  a crash can lose one reserved deficit unit.
- The scheduler lock briefly serializes selection/reservation across scheduler
  instances. Candidate eligibility queries and C2 claims run in that critical
  section's transaction boundary as described above; delivery I/O does not.
- The fairness guarantee applies to claim opportunities among continuously
  eligible tenants. It does not guarantee equal completion latency or endpoint
  throughput.
- Prometheus is named in the architecture contract as a future observability
  target, but no client/exporter is present. The optional metrics protocol
  avoids introducing a monitoring dependency.
