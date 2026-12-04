# RelayGrid P4 correctness results

## Executed evidence

- Unit plus harness suite after this phase: **69 passed, 1 warning**.
- The previously validated isolated Docker suite was **167 passed, 9 skipped, 1 warning** before this audit-only change.
- Real broker-backed ingestion-to-worker test: passed, including two-endpoint fan-out, duplicate producer submission, duplicate Kafka notification, stable delivery IDs, and durable `DELIVERED` state.
- Harness tests: **3 passed, 1 upstream Starlette/httpx deprecation warning**.
- Mock partner Compose image built and service health returned HTTP 200.
- API and worker health endpoints returned HTTP 200; worker metrics exposed readiness; Prometheus target reported `up`.
- Compose configuration and conflict-marker checks passed.

The attempted full suite against the default Compose PostgreSQL volume produced
**77 passed, 9 skipped, 93 errors** because that pre-existing volume rejects the
configured `relaygrid-local` password. The failures are connection setup errors,
not assertion failures. The isolated Compose project used for the prior full
suite remains the valid database-backed verification environment; it should be
recreated with `./scripts/test-e2e.sh` or an equivalent isolated project before
rerunning all PostgreSQL tests.

## Coverage interpretation

The current suite provides strong PostgreSQL component coverage for ordering eligibility, claims, leases, scheduler selection, retry/DLQ policy, circuit/rate state, signing, and runtime behavior. The end-to-end test proves the integrated happy path and duplicate notification handling.

The full Aptos assessment workload (100,000 events with measured Tenant B p95 accept-to-partner latency below two seconds) has not been run in this verification pass. No weighted fairness ratio, crash-at-each-boundary measurement, or long-running circuit/recovery measurement should be treated as proven until those dedicated scenarios are executed.

The system retains at-least-once HTTP semantics. Duplicate partner attempts remain possible and are identified by stable delivery IDs; exactly-once external effects are not claimed.
