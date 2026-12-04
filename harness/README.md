# RelayGrid mock partner and assessment harness

Start the independent partner service with `uvicorn harness.mock_partner:app --host 0.0.0.0 --port 9000`, or use the `mock-partner` Compose service. Configure a logical endpoint and test key:

```sh
curl -X POST http://localhost:9000/admin/endpoints/healthy -H 'content-type: application/json' \
  -d '{"mode":"healthy","keys":{"key-1":"test-secret"}}'
```

Delivery routes are `/partner/{endpoint}/deliver`. Modes are `healthy`, `slow`, `flapping`, `rate_limited`, `always_failing`, and `recovering`; set `delay_seconds`, `failure_probability`, `retry_after_seconds`, `response_code`, `available`, `recover_at`, and `seed` through the same admin endpoint. Requests are retained in memory and returned by `/admin/requests`; `/admin/reset` clears history. Duplicate requests remain recorded, while `unique_delivery_ids` provides logical deduplication observation.

The verifier independently reconstructs the existing timestamp/method/path/body canonical input and checks HMAC-SHA256 with constant-time comparison. It accepts any valid active key, including overlapping rotation keys, and rejects unknown, expired, stale, or modified signatures. Test helpers are in `harness/signatures.py`.

Generate real API traffic with `python -m harness.load_test --url http://localhost:8000 --api-key <key> --events 1000 --tenants 3`. The full assessment workload is `--events 100000`; use the smaller mode for development. `event_generator.py` emits monotonically ordered lifecycle sequences per tenant/order. `ordering_checker.py`, `invariant_checker.py`, and `report_generator.py` consume recorded requests and produce structured JSON reports. The harness does not claim exactly-once HTTP delivery; repeated attempts with one stable delivery ID are expected.
