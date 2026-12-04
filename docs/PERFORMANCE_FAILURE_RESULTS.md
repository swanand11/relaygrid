# Phase 4 performance and failure results

Status: **NOT RUN — required measurements are not available.**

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

## Why the required workload was not run

The existing `harness/load_test.py` is not sufficient for the Phase 4 contract:

1. It accepts one API key and cannot concurrently authenticate Tenant A and Tenant B.
2. It submits requests serially through one `httpx.Client`.
3. It records submission duration only; it does not persist per-event acceptance timestamps.
4. It does not correlate acceptance timestamps with mock-partner receipt timestamps.
5. It does not provision two tenants, healthy endpoints, subscriptions, or encrypted endpoint signing keys.
6. The mock partner recorder is process-local memory, so a separate load process cannot retrieve its records without using the HTTP admin API and exporting a complete run snapshot.
7. There is no existing rolling-deployment command or orchestration script that injects worker termination at the required lease/result boundaries.

Running `--events 100000` with this driver would therefore produce neither the required Tenant B p95 accept-to-delivery measurement nor defensible ordering, loss, duplicate, or rolling-recovery evidence. No reduced workload is being presented as Phase 4 acceptance evidence.

## Acceptance status

| Requirement | Status | Evidence |
|---|---|---|
| Tenant A submits 100,000 events concurrently with Tenant B | NOT RUN | Harness lacks multi-key concurrent workload driver |
| Tenant B p95 accept-to-delivery < 2 seconds | NOT RUN | Acceptance and receipt timestamps are not correlated |
| All 10 Tenant B events delivered | NOT RUN | Required two-tenant scenario is not provisioned |
| Tenant A throughput and completion time | NOT RUN | No complete workload run |
| Ordering under complete workload | NOT RUN | No complete workload recorder export |
| Rolling worker deployment | NOT RUN | No deployment/crash orchestration harness exists |
| Zero lost recoverable deliveries | NOT RUN | No rolling run or measured reconciliation |
| Stable delivery IDs for duplicates | PARTIAL | Covered by existing correctness and E2E tests, not Phase 4 rolling load |

## Required remediation before execution

Extend the harness with a two-tenant concurrent producer, per-event acceptance ledger, mock-partner recorder export, PostgreSQL delivery reconciliation, and a rolling-worker controller. Then run the exact 100,000 + 10 workload on the existing volume and record cold-start and steady-state repetitions. Until those changes and measurements exist, Phase 4 must remain NOT RUN.
