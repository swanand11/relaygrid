# Phase 4 100K Performance Diagnosis

The prior 100K attempt reached 6,617 ledger records in about 80 seconds at
concurrency 64. It was incomplete and produced no acceptance evidence.

Evidence indicates two distinct issues:

1. The original 16-key harness sequence bug reused sequence numbers and caused
   HTTP 409 conflicts. Commit `8c1ba35` fixed this with
   `sequence = index // orders + 1`; the corrected 1,010-event run accepted
   1,010/1,010 events.
2. Docker storage pressure was material: the host had approximately 41 GB free
   and 24.75 GB build cache. Removing only unreferenced build cache reclaimed
   20.21 GB, leaving approximately 61 GB free. PostgreSQL and Kafka data were
   small (164 MB and 11 MB), so persistent database volume contents were not the
   throughput cause.

The previous partial run also showed API CPU above 120%, PostgreSQL around 35%,
worker around 15%, and 24 active database connections. The next run must record
API request counters, pool metrics, PostgreSQL locks/connections, outbox lag,
Kafka lag, worker attempts, and mock receipts continuously. A 15 GB free-space
floor is the safety stop condition.

No production ordering, retry, lease, fairness, or HTTPS behavior was changed
for this cleanup. Full acceptance remains unverified until a fresh run completes
and reconciles every accepted event.

## Fresh rerun evidence (2026-12-05)

The fresh 100K attempt was stopped at 5,700 ledger rows (5,660 accepted,
40 HTTP 503). The API reported 80 pool acquisition failures. PostgreSQL had no
lock wait storm or high active-query count at capture time (one active query;
background writer/checkpointer activity otherwise). This identifies API pool
saturation—not stale PostgreSQL rows or Kafka volume contents—as the immediate
runtime blocker at concurrency 64. The configured API pool is bounded at 8 plus
4 overflow, while 64 synchronous requests compete for connections and the
worker has its own pool. The pool-wait histogram currently records zero because
the instrumentation observes after checkout rather than measuring time before
checkout; that metric needs correction before claiming precise wait data.

The partial ledger is preserved at `.phase4a/final100k_fresh.jsonl`; generated
tenants were scoped-teardown removed after stopping the worker. No acceptance,
delivery, ordering, or zero-loss criterion is claimed.

## Pool remediation (2026-12-05)

The API and worker pool defaults are now 16 base connections plus 8 bounded
overflow, with a 20-second timeout, 30-minute recycle, and pre-ping. With one
API and one worker process, the configured maximum is 48 connections, below
PostgreSQL `max_connections=100`, leaving headroom for administration and
monitoring. `get_db()` now forces checkout before yielding and records the
actual acquisition interval; failed acquisition is counted separately.

Focused validation after the change: **78 passed, 1 warning**. A staged load
comparison and fresh 100K run remain pending; no acceptance claim is made.

## Staged validation after pool remediation

- Stage 1 (1,000 + 10, concurrency 16): 1,010/1,010 accepted; HTTP 202 only; 13.39s.
- Stage 2 (5,000 + 10, concurrency 32, fresh tenants): 5,010/5,010 accepted; HTTP 202 only; 63.19s.
- Stage 3 (10,000 + 10, concurrency 64, fresh tenants): 9,936/10,010 accepted; 40 HTTP 500 responses and 34 transport errors; 142.46s. This stage failed and blocks 100K readiness. Partial evidence is preserved at `.phase4a/staged/stage_10000.jsonl`.

No 100K run should start until the stage-3 500/transport failures are root-caused.

## Root cause and repeat validation (2026-12-05)

Inspection of the preserved stage-3 ledger showed that the 40 HTTP 500 responses
each took approximately the configured 20-second database pool timeout. The 34
`ReadError` transport failures began after that timeout burst, so they are
secondary client failures rather than evidence of stale database data. The
database was only about 29 MB with five tenants and no lock-wait storm; active
connections were well below `max_connections=100` outside the saturated API
request burst. The immediate bottleneck was therefore API connection-pool
exhaustion at concurrency 64.

The bounded pool was increased conservatively from 16 base connections plus 8
overflow to 24 base plus 8 overflow for both the API and worker. One API and one
worker can now use at most 64 connections, leaving 36 connections below the
PostgreSQL limit for monitoring and administration. No transaction, ordering, or
delivery semantics changed.

A fresh isolated repeat with the same 10,000 + 10 workload, concurrency 64, and
16 ordering keys completed with **10,010/10,010 HTTP 202 responses** in
128.423 seconds, with no HTTP 500 responses and no transport errors. The ledger
is preserved at `.phase4a/rca/repeat10k.jsonl`. This validates the ingestion
pool remediation for the bounded workload; it does not constitute 100K or
end-to-end delivery acceptance.
