# RelayGrid P4 correctness test plan

This plan follows `docs/ARCHITECTURE_CONTRACT.md`; no acceptance matrix file was present. PostgreSQL remains authoritative, Kafka is transport, Redis is non-authoritative, and all observed HTTP behavior remains at-least-once.

## Workstream A — ordering and key isolation

Invariant: each `(tenant, partition_key, endpoint)` advances in sequence; gaps, unresolved retries, and DLQ rows block only that stream. Verification uses concurrent PostgreSQL workers, deterministic event fixtures, and the mock partner recorder. Existing coverage is in `test_eligibility_postgres.py`, `test_event_sequence.py`, `test_worker_leases_postgres.py`, and `test_planes_e2e.py`. Remaining coverage is concurrent claim races and crash timing.

Files: `tests/correctness/test_ordering_concurrency.py`, `tests/integration/delivery/test_eligibility_postgres.py`, `harness/ordering_checker.py`, and the results document. Risk: tests must coordinate barriers without replacing database locks.

## Workstream B — weighted fair scheduling

Invariant: continuous eligible work receives service proportional to tenant weights and low-volume tenants make progress under a large backlog. Verification records claims/completions over a fixed interval for 3:1 and 10:1 weights, with concurrent workers and blocked endpoints. Existing coverage is `test_tenant_fair_scheduler_postgres.py`; measured share and p95 accept-to-receipt latency remain to be added.

Files: `tests/correctness/test_weighted_fairness.py`, `harness/load_test.py`, `harness/report_generator.py`, and the results document. It depends on stable ordering fixtures from A.

## Workstream C — retries, DLQ, rate limits, and circuits

Invariant: retries are capped exponential backoff with jitter; 429 cooldowns honor capped Retry-After; exhausted work enters DLQ; endpoint controls do not stall unrelated endpoints. Existing coverage is `test_failure_management_postgres.py`, `test_failure_policy.py`, and `test_http_executor_postgres.py`. Missing evidence is real worker plus partner behavior and controlled time.

Files: `tests/correctness/test_failure_controls.py`, existing failure-management integration tests, and mock partner behavior/recorder files. It depends on A for ordered blocker fixtures.

## Workstream D — signing and worker lifecycle

Invariant: exact request bytes validate under either active rotation key; invalid/expired keys fail; leases recover after crashes; graceful shutdown stops claims and preserves in-flight recoverability. Existing coverage is executor signing, lease, process recovery, and runtime tests. Missing evidence is real mock-partner verification with dual headers and failure injection at lifecycle boundaries.

Files: `tests/correctness/test_signing_and_lifecycle.py`, worker lifecycle integration tests, `harness/signatures.py`, `harness/mock_partner.py`, and the recorder. It depends on the recorder contract and endpoint fixtures.

## Conflicts and execution

The shared conflict points are the recorder, mock partner, load/report code, lifecycle seams, and the two result documents. Assign recorder/signature semantics to D, endpoint behavior to C, and metrics aggregation to B; changes to production delivery code require a failing regression first.

Recommended order: establish fixtures and controlled time; execute A; execute B; execute C; execute D; rerun all workstreams after any fix; run the Docker-backed suite; then write results.
