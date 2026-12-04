# Phase 4 100K Acceptance Results

## Verdict: INCOMPLETE — preflight resolved; workload intentionally not started

The acceptance workload was not started because mandatory preflight conditions
were not satisfied. No acceptance claim is made.

### Preflight evidence

- Working tree: clean.
- Required harness commit: `8c1ba35 fix: correct per-key performance workload sequences`.
- Sequence calculation verified: `sequence = index // orders + 1`.
- Workload defaults verified: 16 ordering keys and concurrency 64 (the planned run configuration would explicitly pass `orders=16`).
- Harness tests: **11 passed, 1 warning**.
- PostgreSQL: healthy.
- Kafka: healthy.
- Redis: healthy.
- API: healthy.
- Delivery worker: preflight start succeeded and container reported healthy. Logs showed successful group membership and assignment of all three Kafka partitions; transient Kafka handoff frame/JSON errors were logged while PostgreSQL polling remained available. A controlled HTTPS delivery verification completed successfully.
- HTTPS mock partner: healthcheck corrected to use `https://mock-partner:9000/health` with `/run/certs/ca.pem`; container now reports **healthy**.
- Host filesystem: 441 GB total, 378 GB used, 41 GB available (91% used). PostgreSQL data directory was 164 MB and Kafka data directory 11 MB. Capacity is likely sufficient for a single 100K JSONL run, but the 9–10% free-space margin is a material storage risk; no pruning was performed.
- Persistent database snapshot: 5 tenants, 16 events, 1 delivery, 16 outbox rows; no stale 100K benchmark data was present.

### Acceptance criteria

| Criterion | Verdict | Evidence |
|---|---|---|
| 100,000 Tenant A + 10 Tenant B accepted | NOT RUN | Worker/HTTPS preflight failed |
| No unexplained HTTP 409 conflicts | NOT RUN | No workload started |
| Complete endpoint delivery reconciliation | NOT RUN | No workload started |
| No missing deliveries | NOT RUN | No workload started |
| Stable delivery IDs | NOT RUN | No workload started |
| Zero out-of-order receipts | NOT RUN | No workload started |
| Tenant B p95 accept-to-delivery <2s | NOT RUN | No workload started |
| Independent-key failure isolation | NOT RUN | No workload started |
| Retry/DLQ/circuit-breaker correctness | NOT RUN | No workload started |
| No unexplained pending deliveries | NOT RUN | No workload started |

### Preflight resolution

1. ✅ Mock-partner HTTPS healthcheck fixed and verified healthy.
2. ✅ Worker started with the existing test CA and verified healthy.
3. ✅ Controlled HTTPS delivery verification: 2/2 credentials, acceptance timestamps, delivery IDs, and partner receipts correlated.
4. ⚠️ Disk capacity is usable but risky at 41 GB free; monitor continuously during any future 100K run.

The 100K workload was deliberately **not started**, per the preflight-only instruction.

## 100K execution attempt (2026-12-05)

The workload was launched after the resolved preflight using `orders=16`,
concurrency 64, HTTPS delivery, and isolated tenants. Progress reached 6,617
ledger measurements after approximately 80 seconds; disk remained at 91% used
with approximately 42 GB free. API CPU reached about 122%, PostgreSQL about
35%, worker about 15%, and PostgreSQL active connections reached 24. The run
was stopped before completion because the projected runtime was not bounded for
this session. The partial ledger is preserved at `.phase4a/final100k.jsonl`;
no delivery or acceptance criterion is claimed from it. Generated tenants were
scoped-teardown removed after stopping the worker.

Final verdict: **INCOMPLETE**. Full 100K submission, end-to-end delivery
reconciliation, ordering validation, Tenant B delivery percentiles, and
rolling-worker acceptance remain unverified.

## Operational cleanup and rerun readiness

- Removed only dangling images and unreferenced Docker build cache; no tagged
  images referenced by containers, containers, networks, PostgreSQL volume, or
  Kafka volume were removed.
- Build-cache cleanup reclaimed **20.21 GB**. Host free space improved from
  approximately 41 GB (91% used) to 61 GB (86% used).
- PostgreSQL and Kafka data directories remain approximately 164 MB and 11 MB.
- The full RelayGrid Compose stack was restarted and all services reported
  healthy, including the delivery worker and HTTPS mock partner.
- Recommended safety threshold for a future run: 15 GB free space.

The fresh 100K execution has not yet been launched after cleanup.

## Fresh execution attempt after cleanup

The workload was launched with the cleaned Docker environment, 16 ordering
keys, concurrency 64, and a separate ledger. It was stopped at 5,700 rows:
5,660 accepted and 40 HTTP 503 responses. API metrics reported 80 database pool
acquisition failures. PostgreSQL showed no lock storm at capture time. This is
an incomplete run and confirms bounded API pool saturation as the next
remediation target. The partial ledger remains at
`.phase4a/final100k_fresh.jsonl`.

Verdict remains **INCOMPLETE**; no delivery, ordering, reconciliation, or
Tenant B SLO criterion is claimed.

## Pool remediation status

API and worker pool defaults are now `16 + 8` with a 20-second timeout. The
combined maximum across one API and one worker is 48 connections versus
PostgreSQL `max_connections=100`. Checkout timing now measures forced session
connection acquisition rather than reporting synthetic zero waits. Focused
tests pass: **78 passed, 1 warning**. Staged performance validation is still
required before another 100K attempt.

## Staged pool-validation results

- 1,000 + 10 at concurrency 16: **PASS**, 1,010/1,010 accepted, 13.39s.
- 5,000 + 10 at concurrency 32 with fresh tenants: **PASS**, 5,010/5,010 accepted, 63.19s.
- 10,000 + 10 at concurrency 64 with fresh tenants: **FAIL**, 9,936/10,010 accepted, 40 HTTP 500 responses and 34 transport errors, 142.46s. Evidence remains in `.phase4a/staged/stage_10000.jsonl`.

The 10k stage failure blocks 100K readiness. No 100K workload was started after this staged failure, and no delivery, ordering, or zero-loss acceptance claim is made.

## RCA and remediation update (2026-12-05)

The failed 10k stage was caused by API database-pool acquisition timeouts: the
40 HTTP 500 responses aligned with the 20-second pool timeout, followed by 34
transport `ReadError`s. Database size, stale benchmark rows, and lock waits were
ruled out as the primary cause. The API and worker defaults were changed from
`16 + 8` to `24 + 8` connections (bounded overflow, 20-second timeout), for a
combined maximum of 64 connections against PostgreSQL `max_connections=100`.

Repeat validation using fresh scoped tenants, 16 ordering keys, concurrency 64,
and 10,000 + 10 submissions produced **10,010/10,010 HTTP 202** responses in
128.423 seconds. No 500 or transport errors occurred; evidence is preserved in
`.phase4a/rca/repeat10k.jsonl`.

Status: bounded ingestion remediation **PASS**. HTTPS delivery correlation,
full reconciliation, Tenant B delivery latency, rolling-worker recovery, and
the 100K workload remain **NOT RUN / NOT VERIFIED**. Overall Phase 4 acceptance
remains **INCOMPLETE**.
