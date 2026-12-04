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
