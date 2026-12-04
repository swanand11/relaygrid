# RelayGrid mock partner and assessment harness

Start the independent partner service with `uvicorn harness.mock_partner:app --host 0.0.0.0 --port 9000`, or use the `mock-partner` Compose service. Configure a logical endpoint and test key:

```sh
curl -X POST http://localhost:9000/admin/endpoints/healthy -H 'content-type: application/json' \
  -d '{"mode":"healthy","keys":{"key-1":"test-secret"}}'
```

Delivery routes are `/partner/{endpoint}/deliver`. Modes are `healthy`, `slow`, `flapping`, `rate_limited`, `always_failing`, and `recovering`; set `delay_seconds`, `failure_probability`, `retry_after_seconds`, `response_code`, `available`, `recover_at`, and `seed` through the same admin endpoint. Requests are retained in memory and returned by `/admin/requests`; `/admin/reset` clears history. Duplicate requests remain recorded, while `unique_delivery_ids` provides logical deduplication observation.

The verifier independently reconstructs the existing timestamp/method/path/body canonical input and checks HMAC-SHA256 with constant-time comparison. It accepts any valid active key, including overlapping rotation keys, and rejects unknown, expired, stale, or modified signatures. Test helpers are in `harness/signatures.py`.

Generate real API traffic with `python -m harness.load_test --url http://localhost:8000 --api-key <key> --events 1000 --tenants 3`. The full assessment workload is `--events 100000`; use the smaller mode for development. `event_generator.py` emits monotonically ordered lifecycle sequences per tenant/order. `ordering_checker.py`, `invariant_checker.py`, and `report_generator.py` consume recorded requests and produce structured JSON reports. The harness does not claim exactly-once HTTP delivery; repeated attempts with one stable delivery ID are expected.

## Phase 4A workload and rolling tests

Provision isolated tenants/endpoints without resetting the database volume:

Ensure `.env` contains the same 32-byte base64 `ENDPOINT_SIGNING_ENCRYPTION_KEY_B64`
used by `delivery-worker`; Compose passes this existing variable to the
provisioning container so endpoint secrets can be encrypted consistently.
For an HTTPS Phase 4A run, first generate the local CA and server certificate,
then start Compose with `WORKER_PARTNER_CA_FILE=/run/certs/ca.pem` and
`WORKER_ALLOW_PRIVATE_ENDPOINTS=true` for the worker, mounting `.phase4a/certs`
at `/run/certs` in both services:

```sh
./scripts/generate_mock_partner_certs.sh
```

```sh
mkdir -p .phase4a
docker compose run --rm -v "$PWD/.phase4a:/run/phase4a" app python scripts/provision_phase4a.py provision --output /run/phase4a/tenants.json
```

Export the two generated API keys from that protected file, then run the exact workload with a durable JSONL ledger:

```sh
docker compose run --rm -v "$PWD/.phase4a:/run/phase4a" app python -m harness.performance_workload --url http://app:8000 \
  --tenant-a-key "$TENANT_A_KEY" --tenant-b-key "$TENANT_B_KEY" \
  --tenant-a-events 100000 --tenant-b-events 10 --concurrency 64 --ledger /run/phase4a/events.jsonl
```

Export mock-partner receipts with `curl http://localhost:9000/admin/requests > .phase4a/receipts.json`, reconcile against PostgreSQL with `harness.reconcile`, and record the output. During active traffic, run `python -m harness.rolling_controller --grace 35`; it uses the Compose stop/start path and emits lifecycle timestamps. Teardown only the generated tenant IDs after preserving the reports:

```sh
docker compose run --rm -v "$PWD/.phase4a:/run/phase4a" app python scripts/provision_phase4a.py teardown --output /run/phase4a/tenants.json
```
