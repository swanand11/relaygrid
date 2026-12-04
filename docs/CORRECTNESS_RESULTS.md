# RelayGrid P4 correctness results

## Executed evidence

- Unit plus harness suite after this phase: **69 passed, 1 warning**.
- The previously validated isolated Docker suite was **167 passed, 9 skipped, 1 warning** before this audit-only change.
- Final full Docker correctness suite after restoring TCP access: **170 passed, 9 skipped, 1 warning** in 44.69 seconds.
- Real broker-backed ingestion-to-worker test: passed, including two-endpoint fan-out, duplicate producer submission, duplicate Kafka notification, stable delivery IDs, and durable `DELIVERED` state.
- Harness tests: **3 passed, 1 upstream Starlette/httpx deprecation warning**.
- Mock partner Compose image built and service health returned HTTP 200.
- API and worker health endpoints returned HTTP 200; worker metrics exposed readiness; Prometheus target reported `up`.
- Compose configuration and conflict-marker checks passed.

The existing PostgreSQL volume initially rejected the configured
`relaygrid-local` password. Local socket access as the existing `relaygrid`
superuser confirmed the database and roles were intact. With explicit approval,
the only database change made was:

```sql
ALTER ROLE relaygrid PASSWORD 'relaygrid-local';
```

No volume, database, table, role, authentication rule, or application data was
deleted or recreated. TCP access was then verified and the final full suite
passed with the counts above.

## Coverage interpretation

The current suite provides strong PostgreSQL component coverage for ordering eligibility, claims, leases, scheduler selection, retry/DLQ policy, circuit/rate state, signing, and runtime behavior. The end-to-end test proves the integrated happy path and duplicate notification handling.

The full Aptos assessment workload (100,000 events with measured Tenant B p95 accept-to-partner latency below two seconds) has not been run in this verification pass. No weighted fairness ratio, crash-at-each-boundary measurement, or long-running circuit/recovery measurement should be treated as proven until those dedicated scenarios are executed.

The system retains at-least-once HTTP semantics. Duplicate partner attempts remain possible and are identified by stable delivery IDs; exactly-once external effects are not claimed.
