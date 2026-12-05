# Delivery mapping and ordering RCA

## Required behavior

An accepted event is resolved to active subscriptions for its authenticated
tenant. Each matching endpoint receives one deterministic intent with
`delivery_id = UUIDv5(event_id, endpoint_id)`. The intent key includes
`tenant_id`, `order_id` (`partition_key`), and `endpoint_id`, so unrelated
orders and endpoints can continue independently.

For one `(tenant, order_id, endpoint)` stream, the worker executes only the
next sequence number. A sequence arriving early remains in Kafka pending work;
it cannot overtake the missing sequence. When the earlier delivery reaches a
terminal state—delivered or DLQ—the next sequence becomes eligible. Other
streams remain eligible and are selected by weighted deficit fairness.

## Root cause found

1. Fan-out could acknowledge an event while the configuration cache was empty
   during worker restart. That created an accepted event with zero intents.
2. Worker execution exceptions could terminate the native consumer loop,
   leaving offsets and delivery reconciliation incomplete.
3. The API projection returned random PostgreSQL delivery UUIDs while Kafka
   used deterministic delivery IDs, so receipt reconciliation by delivery ID
   reported false missing deliveries.
4. Ordering previously treated an unseen earlier sequence as non-blocking, so
   sequence 2 could run before sequence 1 if Kafka delivered them out of order.

## Remediation

- Fan-out waits for configuration-cache readiness and retries without committing
  the source offset until all endpoint intents are broker-acknowledged.
- Worker exceptions become durable retry records instead of killing the worker.
- PostgreSQL delivery projections and API acknowledgements use the same stable
  Kafka delivery ID.
- OrderingGate requires exact contiguous sequence progression per order and
  endpoint while allowing unrelated streams to proceed.
- Endpoint configuration publishes at most five total attempts: initial try
  plus four retries, then a `relaygrid.delivery-dlq.v2` record.

## Evidence

The corrected 1K run accepted 1,000/1,000 events and produced HTTPS receipts
for all 1,000 event IDs, including 10/10 Tenant B events. The pre-remediation
run exposed the delivery-ID mismatch; new configuration and stable IDs are
required for the next run to certify exact delivery-ID reconciliation.
