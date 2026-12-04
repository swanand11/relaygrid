# Phase 4 performance and failure results

Status: **NOT RUN — Phase 4A harness is now implemented; required acceptance measurements are not yet available.**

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

## Required remediation before execution

Run the exact 100,000 + 10 workload on the existing volume, export receipts, reconcile against PostgreSQL, and execute rolling worker replacement during traffic. Add crash-boundary injection before claiming the full rolling acceptance criteria. Until those measurements exist, Phase 4 remains NOT RUN.
