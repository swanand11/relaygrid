# Phase 4 100K Acceptance Results

## Verdict: INCOMPLETE — preflight resolved; workload intentionally not started

The acceptance workload was not started because mandatory preflight conditions
were not satisfied. No acceptance claim is made.

### Preflight evidence

- Working tree: clean.
- Required harness commit: `8c1ba35 fix: correct per-key performance workload sequences`.
- Sequence calculation verified: `sequence = index // orders + 1`.
- Workload defaults verified: 16 ordering keys and concurrency 64 (the planned run configuration would explicitly pass `orders=16`).
- Harness tests: **11 passed, 1 warning**.
- PostgreSQL: healthy.
- Kafka: healthy.
- Redis: healthy.
- API: healthy.
- Delivery worker: preflight start succeeded and container reported healthy. Logs showed successful group membership and assignment of all three Kafka partitions; transient Kafka handoff frame/JSON errors were logged while PostgreSQL polling remained available. A controlled HTTPS delivery verification completed successfully.
- HTTPS mock partner: healthcheck corrected to use `https://mock-partner:9000/health` with `/run/certs/ca.pem`; container now reports **healthy**.
- Host filesystem: 441 GB total, 378 GB used, 41 GB available (91% used). PostgreSQL data directory was 164 MB and Kafka data directory 11 MB. Capacity is likely sufficient for a single 100K JSONL run, but the 9–10% free-space margin is a material storage risk; no pruning was performed.
- Persistent database snapshot: 5 tenants, 16 events, 1 delivery, 16 outbox rows; no stale 100K benchmark data was present.

### Acceptance criteria

| Criterion | Verdict | Evidence |
|---|---|---|
| 100,000 Tenant A + 10 Tenant B accepted | NOT RUN | Worker/HTTPS preflight failed |
| No unexplained HTTP 409 conflicts | NOT RUN | No workload started |
| Complete endpoint delivery reconciliation | NOT RUN | No workload started |
| No missing deliveries | NOT RUN | No workload started |
| Stable delivery IDs | NOT RUN | No workload started |
| Zero out-of-order receipts | NOT RUN | No workload started |
| Tenant B p95 accept-to-delivery <2s | NOT RUN | No workload started |
| Independent-key failure isolation | NOT RUN | No workload started |
| Retry/DLQ/circuit-breaker correctness | NOT RUN | No workload started |
| No unexplained pending deliveries | NOT RUN | No workload started |

### Preflight resolution

1. ✅ Mock-partner HTTPS healthcheck fixed and verified healthy.
2. ✅ Worker started with the existing test CA and verified healthy.
3. ✅ Controlled HTTPS delivery verification: 2/2 credentials, acceptance timestamps, delivery IDs, and partner receipts correlated.
4. ⚠️ Disk capacity is usable but risky at 41 GB free; monitor continuously during any future 100K run.

The 100K workload was deliberately **not started**, per the preflight-only instruction.
