# RelayGrid

Kafka-native tenant event ingestion and signed HTTPS delivery with ordering, retries, DLQ, endpoint controls, and weighted tenant fairness.

RelayGrid is **at-least-once**, not exactly-once HTTP delivery. A crash after a remote endpoint accepts a request can cause a repeat with the same stable `delivery_id`.

## Run

Requirements: Docker Engine, Docker Compose v2, and at least 15 GB free disk.

This is the complete local demo. It uses the existing database and Kafka volumes; it does not reset them.

```bash
# 1. Configure .env. Keep ENDPOINT_SIGNING_ENCRYPTION_KEY_B64 stable.
#    If absent, generate one with:
#    openssl rand -base64 32

# 2. Generate the local HTTPS certificate used by mock-partner.
./scripts/generate_mock_partner_certs.sh

# 3. Start API, Kafka, PostgreSQL, mock partner, and both Kafka workers.
docker compose up -d --build
curl --retry 20 --retry-delay 2 --retry-all-errors -fsS http://localhost:8000/health

# 4. Provision isolated demo tenants/endpoints without deleting existing data.
mkdir -p .phase4a
docker compose run --rm -v "$PWD/.phase4a:/run/phase4a" app \
  python scripts/provision_phase4a.py provision \
  --output /run/phase4a/tenants.json

# 5. Load the generated API keys into this shell.
export TENANT_A_KEY="$(.venv/bin/python -c 'import json; print(json.load(open(".phase4a/tenants.json"))["tenants"]["A"]["api_key"])')"
export TENANT_B_KEY="$(.venv/bin/python -c 'import json; print(json.load(open(".phase4a/tenants.json"))["tenants"]["B"]["api_key"])')"

# 6. Publish the versioned endpoint configuration to Kafka.
docker compose run --rm --no-deps app python scripts/publish_kafka_config.py

# 7. Run a 1K end-to-end demonstration and persist the JSONL ledger.
docker compose run --rm -v "$PWD/.phase4a:/run/phase4a" app \
  python -m harness.performance_workload --url http://app:8000 \
  --tenant-a-key "$TENANT_A_KEY" --tenant-b-key "$TENANT_B_KEY" \
  --tenant-a-events 990 --tenant-b-events 10 --orders 200 \
  --concurrency 32 --run-id validation-1k \
  --ledger /run/phase4a/validation-1k.jsonl

# 8. Export HTTPS receipts and run the required latency/reconciliation report.
curl --cacert .phase4a/certs/ca.pem -fsS https://localhost:9000/admin/requests > .phase4a/receipts.json
.venv/bin/python scripts/analyze_latency.py \
  --ledger .phase4a/validation-1k.jsonl \
  --receipts .phase4a/receipts.json \
  --output .phase4a/validation-1k-latency.json
```

Open http://localhost:8000/dashboard while the run is active. Do not validate delivery from the browser dashboard alone: every demonstration or load run must save the producer JSONL ledger and run `scripts/analyze_latency.py`. This report is the required evidence for ingestion latency, accept-to-delivery latency, missing receipts, and duplicate attempts. The run is not complete until every tenant has `missing_receipts: 0`. `--receipts` is optional only for ingestion-only measurements and mandatory for end-to-end delivery validation.

To clean up only the generated demo data after preserving reports:

```bash
docker compose run --rm -v "$PWD/.phase4a:/run/phase4a" app \
  python scripts/provision_phase4a.py teardown \
  --output /run/phase4a/tenants.json
```

Services:

- API: http://localhost:8000
- Dashboard: http://localhost:8000/dashboard
- Worker metrics: http://localhost:8001/metrics
- Prometheus: http://localhost:9090
- HTTPS mock partner: https://localhost:9000
- Kafka: localhost:29092
- PostgreSQL: localhost:5432

Do not use `docker compose down -v` against a data-bearing environment.

## API

```bash
curl -X POST http://localhost:8000/v1/events \
  -H "X-API-Key: $RELAYGRID_API_KEY" \
  -H "Idempotency-Key: order-123-paid" \
  -H 'content-type: application/json' \
  -d '{"event_id":"producer-order-123-paid","event_type":"ORDER_PAID","order_id":"order-123","sequence":1,"payload":{"amount":100}}'
```

The API returns `202` after Kafka acknowledges the event. New delivery IDs are deterministic for `(event_id, endpoint_id)` and remain stable across retry, restart, rebalance, DLQ, and replay.

## Architecture

```text
API -> relaygrid.events.v2 -> fan-out + Kafka config cache
    -> relaygrid.delivery-intents.v2 -> fair/order coordinator
    -> HTTPS endpoint -> state/results, retry topic, or DLQ
```

Topics:

- `relaygrid.events.v2` — accepted events
- `relaygrid.config.v2` — versioned tenant/endpoint/subscription configuration
- `relaygrid.delivery-intents.v2` — event/endpoint work
- `relaygrid.delivery-state.v2` — durable state transitions
- `relaygrid.delivery-results.v2` — terminal results
- `relaygrid.delivery-retries.v2` — due-time retries
- `relaygrid.delivery-dlq.v2` — exhausted deliveries
- `relaygrid.checkpoints.v2` — scheduler checkpoints

With `WORKER_EXECUTION_MODE=kafka`, the existing worker entry point runs the config consumer, fan-out consumer, retry consumer, and Kafka-native delivery worker. PostgreSQL polling and SQL delivery claims are disabled.

## Ordering and fairness

Ordering is per:

```text
tenant_id + partition_key/order_id + endpoint_id
```

The worker requires contiguous sequence progression. Sequence 2 arriving before sequence 1 remains pending; only that order/endpoint stream is blocked. Other keys and tenants continue.

The scheduler uses weighted deficit scheduling over ready tenant work. It is not one global FIFO queue. Worker consumer groups own Kafka partitions, allowing multiple workers to process partitions in parallel.

## Delivery behavior

Implemented:

- HTTPS HMAC signing
- Dual signing-key references for rotation
- Per-endpoint token-bucket rate limiting
- HTTP 429 `Retry-After`
- Exponential backoff with jitter
- Durable Kafka retry scheduling
- Endpoint circuit breaker
- One initial attempt plus four retries, then Kafka DLQ
- Stable IDs and durable state before source offset acknowledgement
- Replay primitives preserving delivery identity

## Dashboard

The dashboard shows per-tenant ingestion total, ingestion p95, delivery p95, scheduler selections, delivered count, DLQ count, endpoint counts, and fairness status. It aggregates both workers. `Ingested total` is historical for that tenant, not just the latest run.

The browser dashboard is an operational view, not the reconciliation authority. For a reproducible report, use the JSONL analyzer below. It calculates ingestion latency from the workload ledger and accept-to-delivery latency from the mock-partner receipt export, and reports p50/p95/p99, missing receipts, and duplicate receipt attempts per tenant.

```text
GET /health
GET /metrics
GET /dashboard/data
GET http://localhost:8001/metrics
```

### JSONL latency and receipt reconciliation

The workload generator writes one JSON object per submitted event. The analyzer is useful even without partner receipts (ingestion latency only), and becomes an end-to-end report when `--receipts` is supplied:

```bash
.venv/bin/python scripts/analyze_latency.py \
  --ledger .phase4a/stage5k-live.jsonl \
  --receipts .phase4a/receipts.json \
  --output .phase4a/stage5k-latency.json
```

The receipt file is the JSON response exported by the mock partner's `/admin/requests` endpoint. The report's `missing_receipts` must be zero for every tenant before calling a run complete. `duplicate_receipt_attempts` is expected to be non-zero only when retries or crash recovery caused repeated HTTP attempts; all attempts retain the same logical delivery identity.

## Tests

```bash
.venv/bin/pytest -q tests/unit/test_kafka_authority.py tests/unit/test_kafka_coordinator.py tests/unit/test_kafka_recovery.py tests/unit/test_kafka_offset_safety.py tests/unit/test_retry_consumer.py tests/unit/test_performance_workload.py
docker compose run --rm app pytest -q tests/integration/test_kafka_native_smoke.py
bash scripts/test-e2e.sh
```

CI is defined in `.github/workflows/ci.yml` and runs compile/lint/test/dependency checks and Docker builds.

## Load tests

```bash
docker compose run --rm -v "$PWD/.phase4a:/run/phase4a" app \
  python -m harness.performance_workload --url http://app:8000 \
  --tenant-a-key "$TENANT_A_KEY" --tenant-b-key "$TENANT_B_KEY" \
  --tenant-a-events 990 --tenant-b-events 10 --orders 200 --concurrency 32 \
  --run-id lifecycle-1k --ledger /run/phase4a/lifecycle-1k.jsonl
```

The generator emits `ORDER_PAID`, `ORDER_SHIPPED`, `ORDER_DELIVERED`, then `ORDER_UPDATED` by sequence. Use multiple events per order to test lifecycle or out-of-order behavior; one unique order per event can only show sequence 1. Stop if free disk falls below 15 GB.

For a 10K fairness/reconciliation demo (9,990 Tenant A and 10 Tenant B), run the generator and then analyze the resulting JSONL:

```bash
docker compose run --rm -v "$PWD/.phase4a:/run/phase4a" app \
  python -m harness.performance_workload --url http://app:8000 \
  --tenant-a-key "$TENANT_A_KEY" --tenant-b-key "$TENANT_B_KEY" \
  --tenant-a-events 9990 --tenant-b-events 10 --orders 10000 \
  --concurrency 32 --run-id demo-10k --ledger /run/phase4a/demo-10k.jsonl

.venv/bin/python scripts/analyze_latency.py \
  --ledger .phase4a/demo-10k.jsonl \
  --receipts .phase4a/receipts.json \
  --output .phase4a/demo-10k-latency.json
```

For a lifecycle demo with five ordered events per order, use `--orders 2000`; inspect the generated event types and per-order receipt reconciliation rather than treating a unique-order run as a lifecycle test. The 10K command is a validation procedure; this README does not claim a new 10K pass until its generated report shows zero missing receipts and the worker metrics agree with it.

## Achieved

- Kafka-native acceptance, config cache, fan-out, delivery worker, retries, DLQ, replay primitives
- Per-tenant/per-order/per-endpoint ordering gate
- Weighted deficit tenant scheduling and two-worker consumer-group operation
- Stable IDs for new Kafka-native projections
- HMAC HTTPS delivery, key rotation references, rate limiting, 429 handling, circuit controls
- Restart-safe contiguous offset commits
- Live 1K and 5K staged runs with zero missing HTTPS event receipts in recorded runs
- Live 429 testing with corrected full Retry-After timing
- JSONL latency/reconciliation analyzer with automated unit coverage

## Known limits and failed assumptions

1. Delivery is at-least-once, not exactly-once.
2. PostgreSQL remains a compatibility projection; it is not Kafka worker discovery or scheduling authority.
3. Worker counters can reset on restart; ingestion totals use the accepted-event projection.
4. Historical rows may contain legacy random delivery IDs; old data is not rewritten automatically.
5. The full per-order browser timeline is not a certified audit projection; aggregate tenant metrics are the supported operator view.
6. Full 100K acceptance is not certified. A prior 10K run exposed throughput and monitoring defects and must be rerun after current fixes.
7. Rolling deployment proof is incomplete; traffic-plus-restart acceptance remains required.
8. Circuit/rate live evidence is narrower than production certification; sustained multi-endpoint rate and circuit half-open tests remain.
9. Run `scripts/publish_kafka_config.py` after endpoint/subscription changes until an automated control-plane publisher exists.
10. Receipt reconciliation is the completeness source; metrics are operational indicators.

## RCA summary

Fixes addressed: per-request producer throttling; Kafka idempotence/in-flight configuration; fan-out acknowledgement while config cache was empty; worker exceptions terminating the Kafka loop; retry re-entry incorrectly marked terminal; early Retry-After dispatch; API/Kafka delivery-ID mismatch; dashboard single-worker aggregation; Prometheus label-order parsing; and a generator that emitted only `ORDER_PAID` with one order per event.

## Readiness

Current readiness status: **READY for Level 1 and Level 2 smoke acceptance, pending rolling-restart certification**.

Passed smoke evidence:

- Level 1 delivery smoke: signed HTTPS delivery, retries, DLQ path, health checks, and per-key ordering.
- Level 2 delivery smoke: weighted tenant scheduling, endpoint rate controls, HTTP 429 `Retry-After`, circuit-control path, two-worker Kafka execution, and dashboard observability.
- Staged delivery latency evidence: Tenant B remained below the 2-second target in the completed staged run.
- Staged reconciliation evidence: accepted events matched HTTPS receipts with zero missing logical event receipts in the recorded 1K and 5K runs.

Remaining production gate:

- Perform a rolling worker restart/rebalance during active traffic and prove no lost deliveries, no ordering violations, stable delivery IDs, and no accidental resend of a completed delivery.

Until that rolling-restart test passes, the final deployment verdict is **READY WITH ONE OPEN CERTIFICATION GATE**, not fully production-certified.
