# Component 6: Worker Lifecycle, Recovery, and Observability

## Runtime

The `delivery-worker` Compose service runs the delivery worker and its FastAPI
management server as a process separate from the `app` ingestion API and
outbox publisher. Startup validates its environment, creates a PostgreSQL
pool, verifies the database, creates the C2 lease manager, C3 fair scheduler,
C5 failure manager, and C4 HTTP executor, then starts dispatch and expired-lease
recovery. Kafka is not a delivery source; PostgreSQL remains the durable source
of delivery work.

Dispatch is bounded by `WORKER_MAX_IN_FLIGHT` (default 16). Each claim is made
through C3 and C2, authorized by C5, sent by C4, and committed by C5 before C2
lifecycle tracking is finished. C4 performs lease renewals during HTTP I/O. If
outcome persistence fails, local tracking is detached while the database lease
is left in place for expiry and recovery. The worker does not hold a database
transaction open during partner HTTP requests.

All replicas run the existing idempotent C2 expired-lease recovery in batches.
Recovery does not add tables, statuses, or queue semantics. The database lease
and claim token remain the fencing boundary.

## Shutdown and health

SIGTERM/SIGINT makes readiness false, stops new dispatch and recovery work, and
lets active requests finish for `WORKER_SHUTDOWN_GRACE_SECONDS` (default 30).
Unstarted claims are released by C2; unfinished started claims are retained
until expiry for another worker to recover. Compose allows 35 seconds before
force stopping the delivery-worker container, leaving time for the configured
grace period.

- `/health/live` reports that the HTTP process can respond.
- `/health/ready` reports initialized services and a recently successful DB
  check. It does not depend on partner endpoints.
- `/metrics` serves the shared Prometheus registry.

## Prometheus and labels

Compose starts official `prom/prometheus:v3.13.5`, persists its data in
`prometheus_data`, and scrapes `delivery-worker:8001/metrics`. From the host,
the UI is `http://localhost:9090`; worker health and metrics are on port 8001
by default. The ingestion API and outbox publisher remain a separate `app`
process on port 8000.

Worker metrics include ready state, active and available execution slots,
claim/execution outcomes, execution and scheduler durations, C4 lease renewal
success/failure, expired lease recovery count/duration, startup/shutdown
duration, and bounded database operation errors. Existing C5 failure metrics
remain available. Labels use bounded outcome or operation values only; delivery,
tenant, endpoint, and event identifiers appear only in structured logs.

## Configuration

Copy `.env.example` to `.env` and set `ENDPOINT_SIGNING_ENCRYPTION_KEY_B64` to
`openssl rand -base64 32`. Use the same key for the lifetime of encrypted
endpoint signing-key data. Worker tuning variables and defaults are listed in
the example environment file.

## Validation

Run `./scripts/test.sh` for unit and PostgreSQL integration tests. The current
suite covers configuration, scheduler-to-failure-manager orchestration, durable
completion, and forced process termination during a mock partner request. A
replacement process recovers the expired lease, preserves the delivery ID, and
delivers the next sequence only after the first one commits. C2's PostgreSQL
tests also cover lease recovery and claim fencing.

The 100,000-event multi-tenant acceptance run has not been performed. The
large-volume workload generator and the slow/flapping/429 endpoint simulation
suite are not implemented yet, so there is no measured tenant-B
accept-to-delivery p95 or full acceptance loss/order report. Do not infer those
performance results from these component tests.
