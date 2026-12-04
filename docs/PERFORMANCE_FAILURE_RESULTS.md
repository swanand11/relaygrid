# Phase 4 performance and failure results

Status: **NOT RUN — the full Phase 4 acceptance workload is not complete.**

## Environment inspected

- PostgreSQL: `postgres:16-alpine`, existing `postgres_data` volume, host port 5432.
- Kafka: `apache/kafka:4.1.2`, single-node KRaft, topic `relaygrid.events`, three partitions.
- Redis: `redis:7.4-alpine`, non-authoritative.
- API: Compose `app`, port 8000.
- Delivery worker: Compose `delivery-worker`, port 8001, default `WORKER_MAX_IN_FLIGHT=16`, 30-second leases, 8-second renewals, 5-second recovery polling.
- Mock partner: Compose service on port 9000 with in-memory recorder.
- PostgreSQL access was repaired before this phase with the approved `ALTER ROLE relaygrid PASSWORD 'relaygrid-local'`; no data or volume reset occurred.

## Commands inspected or available

```sh
docker compose ps
docker compose config --quiet
docker compose up -d --build postgres redis kafka kafka-init app delivery-worker mock-partner
docker compose run --rm app python -m pytest -q
python -m harness.load_test --url http://localhost:8000 --api-key <key> --events 1000 --tenants 3
```

The correctness suite currently passes with **170 passed, 9 skipped, 1 warning**.

## Phase 4A infrastructure now available

### Secure HTTPS correlation smoke test

The mock partner now supports a test-only CA and certificate (`mock-partner`/`localhost` SANs). The worker trusts that CA through `WORKER_PARTNER_CA_FILE=/run/certs/ca.pem`; private addresses and port 9000 are enabled only with the explicit local-test flag `WORKER_ALLOW_PRIVATE_ENDPOINTS=true`. Production defaults still require HTTPS, public resolution, and configured ports.

Commands executed:

```sh
./scripts/generate_mock_partner_certs.sh
DOCKER_CONFIG=/tmp/relaygrid-docker-config WORKER_PARTNER_CA_FILE=/run/certs/ca.pem WORKER_ALLOW_PRIVATE_ENDPOINTS=true docker compose up -d --build app delivery-worker mock-partner
docker compose run --rm -v "$PWD/.phase4a:/run/phase4a" -v "$PWD/.phase4a/certs:/run/certs:ro" app python -m harness.verify_phase4a --url http://app:8000 --partner https://mock-partner:9000 --ca-file /run/certs/ca.pem --database-url postgresql+psycopg://relaygrid:relaygrid-local@postgres:5432/relaygrid --metadata /run/phase4a/tenants.json --ledger /run/phase4a/verify3.jsonl
```

Measured result: 2/2 independent credentials accepted; 2 unique correlation IDs; 2/2 server acceptance timestamps; 2/2 delivery IDs; 2/2 HTTPS mock receipts correlated to authoritative delivery IDs. No TLS verification was disabled. Harness tests pass: **8 passed, 1 warning**.

- `harness/performance_workload.py` submits separate Tenant A/B credentials concurrently and writes one JSONL measurement per event.
- `scripts/provision_phase4a.py` creates isolated tenants, healthy endpoints, subscriptions, signing keys, and weights; teardown targets only generated tenant IDs.
- `harness/reconcile.py` compares the producer ledger, PostgreSQL delivery state, and exported mock-partner receipts.
- `harness/rolling_controller.py` records Compose worker stop/start lifecycle transitions.
- Phase 4A harness tests: **7 passed, 1 warning**.

Provision and run the required workload with:

```sh
mkdir -p .phase4a
docker compose run --rm -v "$PWD/.phase4a:/run/phase4a" app python scripts/provision_phase4a.py provision --output /run/phase4a/tenants.json
docker compose run --rm -v "$PWD/.phase4a:/run/phase4a" app python -m harness.performance_workload --url http://app:8000 --tenant-a-key "$TENANT_A_KEY" --tenant-b-key "$TENANT_B_KEY" --tenant-a-events 100000 --tenant-b-events 10 --concurrency 64 --ledger /run/phase4a/events.jsonl
curl -fsS http://localhost:9000/admin/requests > .phase4a/receipts.json
docker compose run --rm -v "$PWD/.phase4a:/run/phase4a" app python -m harness.reconcile --ledger /run/phase4a/events.jsonl --receipts /run/phase4a/receipts.json
python -m harness.rolling_controller --grace 35
docker compose run --rm -v "$PWD/.phase4a:/run/phase4a" app python scripts/provision_phase4a.py teardown --output /run/phase4a/tenants.json
```

The workload and rolling commands have not been executed yet.

## Why the required workload was not run

The original `harness/load_test.py` was not sufficient for the Phase 4 contract. Phase 4A now supplies the missing infrastructure, but the acceptance run remains intentionally pending until the operator starts the expensive 100,000-event scenario.

1. The original driver accepted one API key; `performance_workload.py` now accepts separate Tenant A and Tenant B credentials.
2. `performance_workload.py` submits concurrently and writes per-event JSONL measurements.
3. The ledger records client submission and response-confirmed acceptance timestamps; authoritative database timestamps are reconciled afterward.
4. Mock-partner receipts are exported through the admin API and reconciled with PostgreSQL delivery rows.
5. `provision_phase4a.py` provisions generated tenants, healthy endpoints, subscriptions, weights, and encrypted signing keys.
6. `rolling_controller.py` provides the Compose graceful stop/start lifecycle path; crash-boundary injection still requires an extension before the rolling acceptance run.

The 100,000-event acceptance workload has not been run, and no reduced workload is being presented as Phase 4 acceptance evidence.

## Acceptance status

| Requirement | Status | Evidence |
|---|---|---|
| Tenant A submits 100,000 events concurrently with Tenant B | NOT RUN | Phase 4A driver exists; workload not executed |
| Tenant B p95 accept-to-delivery < 2 seconds | NOT RUN | Workload not executed |
| All 10 Tenant B events delivered | NOT RUN | Workload not executed |
| Tenant A throughput and completion time | NOT RUN | No complete workload run |
| Ordering under complete workload | NOT RUN | No complete workload recorder export |
| Rolling worker deployment | NOT RUN | Graceful controller exists; required run and crash-boundary scenarios not executed |
| Zero lost recoverable deliveries | NOT RUN | No rolling run or measured reconciliation |
| Stable delivery IDs for duplicates | PARTIAL | Covered by existing correctness and E2E tests, not Phase 4 rolling load |

The 100,000 + 10 acceptance workload, percentile measurements, rolling replacement under sustained traffic, crash-boundary scenarios, and full reconciliation remain **NOT RUN**. The current rolling controller supports graceful Compose stop/start only; hard termination and persistence-boundary injection still require implementation before those criteria can be evaluated.

## Pool-reuse remediation comparison

The API and worker now use process-scoped SQLAlchemy engines with bounded configurable pools (`DB_POOL_SIZE=8`, `DB_MAX_OVERFLOW=4`, 10-second checkout timeout, 30-minute recycle, pre-ping enabled). API `/metrics` exposes pool and transaction metrics; worker metrics remain on port 8001. An equivalent 1,010-event comparison improved acceptance throughput from 23.6 to 66.2 attempts/sec and Tenant A p95 API latency from 3.666s to 0.853s. All 1,010 events were accepted after remediation. These are API acceptance measurements, not full Phase 4 delivery measurements.

The 100,000 + 10 workload and rolling deployment acceptance remain **NOT RUN**.

## Scheduler/staged validation follow-up

- The previously flaky concurrent scheduler test passed in isolation, but complete-suite runs remain unstable: one run failed scheduler claim exclusivity and a subsequent run failed the HTTP executor's idle-transaction assertion. A third isolated scheduler run passed. No arbitrary sleeps/retries or production scheduler changes were added.
- A 5,000 + 10 staged run completed 5,010/5,010 API submissions in 73.80s (~67.9 attempts/sec). Tenant A API p50/p95/p99/max: 0.423/0.827/1.103/1.685s. Tenant B: 0.312/0.397/0.397/0.397s. Resource snapshot: app 32.44% CPU, PostgreSQL 51.84% CPU, worker 25.02% CPU.
- During scoped cleanup, the active delivery worker caused a PostgreSQL deadlock while deleting `tenant_scheduling_state`. Cleanup succeeded after stopping the worker, proving teardown must not race active scheduler transactions.
- The rebuilt API `/metrics` endpoint is live; initial counters show balanced pool checkout/check-in and zero acquisition failures.

Because suite stability is unresolved and cleanup can deadlock against active scheduling, larger stages and full acceptance remain **NOT RUN**.

## Follow-up validation

- Integration API fixture teardown now removes `tenant_scheduling_state` before its parent tenant, scoped to the generated test tenant. The targeted ingestion, unit, and harness suites pass: **77 passed, 1 warning**.
- Complete integration execution reached a known flaky concurrent scheduler test failure; rerunning that isolated test passed (`1 passed`). No production scheduler change was made.
- API metrics now include request duration, transaction duration, subscription resolution, and delivery-row construction. Pool metrics remain bounded and exposed without event or partition labels.
- No larger staged workload or full acceptance workload was started after this validation; Phase 4 remains **NOT RUN**.

## Final-gap verification (2026-12-05)

- Added `hard_terminate_worker`, which invokes Docker Compose `kill -s SIGKILL delivery-worker` and starts a replacement. This is distinct from graceful shutdown.
- Added reconciliation checks for missing receipts, duplicate receipts, stable delivery-ID mismatches, and out-of-order receipt sequences.
- Harness tests: **10 passed, 1 warning**.
- The full workload was started with 100,000 Tenant A events and 10 Tenant B events at concurrency 64. It was stopped before completion after sustained database/API throughput proved insufficient for a timely run; the partial ledger contained 6,990 accepted/rejected measurements and therefore is not acceptance evidence. No latency or throughput claim is made.
- The isolated tenants were scoped-teardown removed. The PostgreSQL volume was not reset or replaced.

Hard termination, lease recovery, and persistence-boundary behavior remain covered by the existing PostgreSQL worker-recovery integration test, but a complete Docker rolling run under the full workload was not completed.

## Required-scope acceptance attempt

- The two previously unstable tests passed together: `2 passed`.
- Complete integration suite passed on the subsequent run: **101 passed, 9 skipped, 1 warning**.
- The required 10,000 + 10 workload was started with concurrency 32 and the HTTPS-configured worker. It was stopped after 5,239 measurements because throughput remained approximately 1,000 requests/minute and the run was not converging in a bounded acceptance window. This incomplete run is not acceptance evidence.
- No Tenant B delivery percentiles, complete receipt reconciliation, ordering result, or zero-loss claim is reported.
- The worker was stopped before scoped teardown; generated tenants were removed with `--no-deps` teardown while PostgreSQL remained healthy. No volume reset occurred.

The current project scope treats 10,000 + 10 as the required final workload; 25,000 and 100,000 runs are not required. Final acceptance and rolling-worker acceptance remain **NOT RUN** because the 10k workload did not finish end to end.

## RCA update: stale data ruled out

Inspection of the persistent volume found a 29 MB database with 5 tenants, 16 events, 1 delivery, and 16 outbox rows; stale volume data was not responsible for the failed run. The actual cause was a harness bug in 16-key sequence generation: repeated keys reused sequence numbers and produced HTTP 409 conflicts. The corrected generator now uses monotonic sequences per key. Harness tests pass (`11 passed, 1 warning`) and a corrected 1,010-event run accepted 1,010/1,010 events.

## Final corrected-harness attempt

- Started with 16 ordering keys, HTTPS mock partner, API, and delivery worker enabled.
- Kafka was initially unhealthy; it was restarted without touching its volume, then API/worker were started with `--no-deps` once PostgreSQL and the broker process were available.
- The required 10,000 + 10 workload was started at concurrency 32 and stopped after 1,968 ledger measurements because throughput again remained near 1,000 requests/minute. The run is incomplete.
- No delivery percentile, receipt reconciliation, ordering, or zero-loss claim is made. Rolling-worker acceptance was not started.
- Isolated tenants were removed after stopping the worker. Phase 4 remains **NOT RUN / FAIL (blocked by incomplete acceptance execution)**.

## Required remediation before execution

Run the exact 100,000 + 10 workload on the existing volume, export receipts, reconcile against PostgreSQL, and execute rolling worker replacement during traffic. Add crash-boundary injection before claiming the full rolling acceptance criteria. Until those measurements exist, Phase 4 remains NOT RUN.
