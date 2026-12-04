# Phase 4 Performance Diagnosis

Status: **DIAGNOSED; remediation not yet implemented; full 100,000-event run remains blocked.**

## Reproduction

The bounded reproduction used the existing Compose stack and Phase 4A provisioning:

```sh
docker compose run --rm -v "$PWD/.phase4a:/run/phase4a" app \
  python scripts/provision_phase4a.py provision --output /run/phase4a/tenants.json
docker compose run --rm -v "$PWD/.phase4a:/run/phase4a" app python -c 'import asyncio,json; from harness.performance_workload import run_workload; d=json.load(open("/run/phase4a/tenants.json")); print(asyncio.run(run_workload("http://app:8000", {"A":d["tenants"]["A"]["api_key"],"B":d["tenants"]["B"]["api_key"]}, {"A":1000,"B":10}, "/run/phase4a/diag.jsonl", concurrency=32)))'
```

The run submitted 1,010 requests in 42.75 seconds (about 23.6 submission attempts/s); 942 were accepted. The ledger is per-event and records submission/response timestamps.

API response latency calculated from the ledger:

| Tenant | samples | p50 | p95 | p99 | max |
|---|---:|---:|---:|---:|---:|
| A | 1,000 | 1.054 s | 3.666 s | 4.939 s | 8.898 s |
| B | 10 | 0.176 s | 0.324 s | 0.324 s | 0.324 s |

These are API response latencies, not accept-to-delivery latencies. No 2-second delivery claim is made.

## Evidence and stage separation

- Authentication performs one indexed `tenants.api_key_hash` lookup per request.
- Event persistence performs a stream upsert, event insert, recursive contiguous-watermark update, subscription lookup, delivery inserts, and outbox insert in one transaction.
- The API dependency `get_db()` creates a new SQLAlchemy engine for every request (`create_engine(...)` is inside the generator). Therefore every request creates a fresh pool rather than reusing a process-level pool. This is the strongest identified ingestion bottleneck and explains the low throughput despite low container CPU.
- The app is a single process/container. Synchronous database handlers execute through the server threadpool; concurrency 32 therefore amplifies connection and transaction setup overhead rather than providing a reusable DB pool.
- Outbox publishing is a separate background thread and uses a leased batch query. After the diagnostic run, the outbox count was 957 with zero unpublished rows, showing that outbox publication was not the acceptance bottleneck for this bounded run.
- Delivery rows were created (945 observed for the diagnostic data); worker processing was not the limiting stage for API response completion. Delivery backlog remained because the diagnostic endpoints were subsequently scoped-teardown and the run was not an acceptance delivery run.

## PostgreSQL measurements

Post-run snapshots (the stack was otherwise healthy):

- `pg_stat_activity`: 1 active diagnostic query, 5 idle sessions, 5 sessions with empty state; no observed lock wait in the snapshot.
- Container stats: PostgreSQL ~1.14% CPU and 249 MiB memory; app ~0.13% CPU and 129 MiB; worker ~6.56% CPU and 111 MiB.
- No destructive operation was performed. The existing volume was preserved.
- `pg_stat_statements` is not installed, so historical per-query duration data is unavailable. This is a measurement limitation, not evidence of no contention.
- Table/index statistics show indexed event and delivery access, but repeated sequential scans on small hot tables (`tenants`, `event_streams`, `deliveries`, `outbox`) are visible. The current data volume is too small for a reliable planner conclusion.

Relevant indexes inspected include `tenants_api_key_hash_key`, `uq_events_tenant_producer_event`, `ix_events_tenant_partition_sequence`, `ix_deliveries_tenant_schedulable`, `ix_deliveries_ordering`, and partial unpublished-outbox indexes. No missing-index defect is proven by this run.

## Ranked root causes

1. **Per-request SQLAlchemy engine/pool construction (high confidence).** Direct code evidence in `app/core/database.py`; low app/DB CPU with ~23 requests/s and multi-second tail latency supports connection setup/transaction overhead.
2. **One synchronous transaction performs all ingestion work (medium confidence).** The recursive watermark update and subscription/delivery/outbox writes are serialized before the response; this is contractually correct but increases tail latency under concurrency.
3. **Insufficient observability (high confidence).** No `pg_stat_statements`, request-stage timers, pool checkout metrics, or outbox/delivery rate metrics were captured, preventing exact transaction-duration and pool-wait attribution.
4. **Delivery backlog is not an ingestion proof.** Worker and endpoint state must be measured separately; API response timing cannot be used to infer delivery fairness.

## Minimal remediation plan (not implemented)

1. Move the API engine/session factory to process scope, configure an explicit bounded pool and checkout timeout, and add pool checkout/wait metrics.
2. Add request-stage timers around authentication, ingestion transaction, outbox publishing, and delivery-row creation.
3. Enable `pg_stat_statements` in a controlled environment (without resetting the volume) and capture `pg_stat_activity`, lock waits, and `EXPLAIN (ANALYZE, BUFFERS)` for the eligibility and outbox claim queries.
4. Add a bounded diagnostic benchmark and regression thresholds for API p95, acceptance rate, pool wait, outbox lag, and delivery claim rate.
5. Re-run a small controlled workload, then a repeatable 100,000 + 10 workload only after the measurements demonstrate the bottleneck is addressed.

Risks: changing engine lifetime or pool sizing can expose leaked sessions or increase database connection pressure; stage instrumentation must avoid logging credentials or payloads. Regression tests should cover transaction rollback, duplicate producer IDs, ordering serialization, and outbox at-least-once publication.

The full acceptance workload must remain **NOT RUN** until this remediation and measurement plan is reviewed and implemented.

## RCA follow-up: synthetic single-key serialization

The harness default previously generated every event for a tenant on one
`order_id` (`orders=1`). The ingestion contract correctly serializes updates to
one `(tenant, partition_key)` stream, so a 1,000 + 10 run with concurrency 32
and the worker paused still took 66.79 seconds. This reproduced the bottleneck
without scheduler or delivery contention and is expected ordering behavior, not
a lock bug. The harness default is now 16 independent ordering keys, preserving
per-key ordering while measuring independent-key progress. The workload reports
the configured key count explicitly.

## Pool-reuse remediation comparison (2026-12-05)

Implemented in commit `TBD` (process-scoped engine/session factory):

- API and worker each create one engine per process.
- Pool defaults are bounded and configurable: `DB_POOL_SIZE=8`, `DB_MAX_OVERFLOW=4`, `DB_POOL_TIMEOUT_SECONDS=10`, `DB_POOL_RECYCLE_SECONDS=1800`, `DB_POOL_PRE_PING=true`.
- API lifespan disposes its engine; worker lifespan already disposes its own engine.
- Prometheus metrics include pool checkouts/check-ins, in-use connections, acquisition failures, checkout timing, and transaction duration. API metrics are exposed at `/metrics`; worker metrics remain at its existing endpoint.
- API request duration, subscription-resolution duration, and delivery-row construction duration are also exposed with bounded labels (method/path/status only).
- Sessions remain request/unit-of-work scoped.

Equivalent bounded run: 1,000 Tenant A + 10 Tenant B, concurrency 32.

| Measurement | Before | After |
|---|---:|---:|
| Attempts/sec | 23.6 | 66.2 |
| Accepted events | 942/1,010 | 1,010/1,010 |
| Tenant A API p50 | 1.054 s | 0.419 s |
| Tenant A API p95 | 3.666 s | 0.853 s |
| Tenant A API p99 | 4.939 s | 1.018 s |
| Tenant A max | 8.898 s | 2.135 s |
| Tenant B API p50 | 0.176 s | 0.405 s |
| Tenant B API p95 | 0.324 s | 0.510 s |
| Post-run app CPU | 0.13% | 38.45% |
| Post-run PostgreSQL CPU | 1.14% | 37.49% |

The after run completed all 1,010 submissions and materially reduced tail latency. These remain API acceptance measurements, not delivery latency measurements. Pool wait histograms are now available through `/metrics`; a historical before-value was unavailable because the old implementation had no reusable pool instrumentation.

The full 100,000 + 10 acceptance workload remains **NOT RUN**. The prior integration command also exposed a pre-existing fixture teardown foreign-key failure for `tenant_scheduling_state`; this was not caused by the pool change and was not altered in this remediation.

## RCA: 16-key harness sequence bug

The initial 16-key implementation assigned `sequence = index % orders + 1`, replaying sequence numbers for each key. The API correctly returned HTTP 409 for those duplicates; this was a harness defect, not stale PostgreSQL data or a production ordering failure. Live metrics showed 2,034 conflict responses while PostgreSQL contained only 16 persisted events. The fix assigns `sequence = index // orders + 1`, and regression coverage verifies monotonic per-key sequences. A corrected 1,010-event run accepted **1,010/1,010** events.
