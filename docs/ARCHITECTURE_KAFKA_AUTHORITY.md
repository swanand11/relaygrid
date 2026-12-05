# Kafka-authoritative delivery plane

Kafka is the durable source of truth for accepted events, endpoint fan-out,
delivery state transitions, retry eligibility, results, and DLQ/replay. A
delivery ID is `UUIDv5(namespace, "delivery:<event_id>:<endpoint_id>")`; replay
therefore cannot create a second logical delivery. HTTP remains at-least-once:
a partner may receive the same stable delivery ID more than once.

## Contracts

| Topic | Key | Owner / policy |
|---|---|---|
| `relaygrid.events.v2` | tenant + partition key | accepted event log, 7d+ retention |
| `relaygrid.delivery-intents.v2` | tenant + partition key + endpoint | fan-out log, 7d+ retention |
| `relaygrid.delivery-results.v2` | delivery ID | worker results, 30d retention |
| `relaygrid.delivery-state.v2` | delivery ID | transition log, 30d retention |
| `relaygrid.delivery-retries.v2` | ordering key | durable retry records, 30d retention |
| `relaygrid.delivery-dlq.v2` | ordering key | terminal records, 90d retention |
| `relaygrid.checkpoints.v2` | projection/group | compacted offsets/snapshots |

All values are canonical JSON with `schema_version=2`; IDs are stable and
timestamps are RFC3339 UTC. `acks=all`, idempotent producers, bounded retries,
and finite delivery timeout are required. A single-broker development cluster
is not production durable: production must set replication factor and
`min.insync.replicas` to topology-supported values (normally 3/2).

The ordering stream is `(tenant_id, partition_key, endpoint_id)`. Workers own
Kafka partitions; a state reducer admits only the next sequence after the
previous delivery is terminal. Retry records remain ahead of later records in
the reducer, so waiting deliveries cannot be overtaken. Independent streams
run concurrently. Tenant fairness is weighted deficit round-robin over ready
streams; deficit and cursor checkpoints are Kafka records, not PostgreSQL rows.

PostgreSQL retains tenant/endpoint/subscription/key configuration and rebuildable
reporting projections. It is not consulted to claim, schedule, retry, transition,
or complete a delivery. Projections consume authoritative topics with a
`(topic, partition, next_offset)` checkpoint. Rebuild reads logs/snapshots only
and never invokes HTTP.

## Crash and migration contract

Workers publish `PROCESSING`, perform HTTP, then publish a result. Crashes before
or during HTTP cause replay; after partner acceptance the duplicate has the same
delivery ID. Result publication precedes input-offset commit. Fan-out is pure and
versioned by subscription configuration, and deterministic IDs make replay safe.

Migration bootstraps outstanding SQL deliveries with original IDs and terminal
states, runs shadow reducers, then cuts over with an explicit single-writer
flag. The old scheduler remains disabled during rollback; old records/topics are
retained until reconciliation proves equivalence. Reconciliation reports missing
fan-out, intents, transitions, retries, DLQ records, orphan results, projection
divergence, stuck partitions, duplicate IDs, and ordering violations; recovery
replays existing IDs only.
