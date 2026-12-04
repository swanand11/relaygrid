# Relaygrid

Relaygrid is a multi-tenant event delivery platform foundation. The shared v1 contract is in [docs/ARCHITECTURE_CONTRACT.md](docs/ARCHITECTURE_CONTRACT.md); it defines ownership, the durable schema, producer contract, statuses, ordering, retry, and scheduling.

## Docker-first local development

All application dependencies, migrations, verification, and tests run in Docker Compose. The host needs Docker and Docker Compose.

```sh
cp .env.example .env
# Set ENDPOINT_SIGNING_ENCRYPTION_KEY_B64 in .env to the output of: openssl rand -base64 32
docker compose up -d --build postgres redis kafka kafka-init
./scripts/migrate.sh
docker compose run --rm app alembic upgrade head
./scripts/verify-db.sh
./scripts/test.sh
docker compose up -d --build app delivery-worker prometheus
docker compose up -d --build mock-partner
```

The `app` service runs the authenticated ingestion API and its transactional
outbox publisher. The separate `delivery-worker` service consumes
`relaygrid.events` as a durable PostgreSQL handoff notification and independently
runs the existing scheduler and delivery runtime. Kafka offsets are committed
after the consumer confirms the event and its delivery rows in PostgreSQL;
duplicate notifications only repeat that lookup. The scheduler continues
recovering work from PostgreSQL, so Kafka is not the durable work queue. Worker
defaults are documented in `.env.example`; set
`ENDPOINT_SIGNING_ENCRYPTION_KEY_B64` before starting the worker. Keep that key
stable and back it up securely because it decrypts stored endpoint signing
secrets.

API, worker status, and monitoring:

- Ingestion API health: `http://localhost:8000/health`
- Worker liveness: `http://localhost:8001/health/live`
- Worker readiness: `http://localhost:8001/health/ready`
- Worker metrics: `http://localhost:8001/metrics`
- Prometheus UI: `http://localhost:9090` (scrapes `delivery-worker:8001/metrics`)

Prometheus uses the official `prom/prometheus:v3.13.5` image and stores its
time-series data in the `prometheus_data` volume. Override `APP_HOST_PORT`,
`WORKER_HOST_PORT`, or `PROMETHEUS_HOST_PORT` in `.env` if a host port is
occupied.

The independent mock partner is available at `http://localhost:9000`. Its
logical endpoint routes, behavior controls, signature verifier, and assessment
commands are documented in [harness/README.md](harness/README.md).

### PostgreSQL access

PostgreSQL is published at `localhost:${POSTGRES_PORT}` (default `localhost:5432`). Database and user are both `relaygrid`; password is `POSTGRES_PASSWORD` from `.env`.

### Kafka and Redis access

Kafka runs in single-node KRaft mode; no Zookeeper is used. Compose creates the `relaygrid.events` topic with three partitions and replication factor one through the one-shot `kafka-init` service. The outbox publisher and delivery service use this topic.

- From another Compose container: `kafka:9092`
- From the host: `localhost:${KAFKA_HOST_PORT}` (default `localhost:29092`)

The API and worker containers receive `KAFKA_BOOTSTRAP_SERVERS=kafka:9092` and `KAFKA_OUTBOX_TOPIC=relaygrid.events`; the worker group defaults to `relaygrid-delivery-workers` (`KAFKA_CONSUMER_GROUP_ID`). Override `KAFKA_HOST_PORT` in `.env` to avoid a host port conflict. `KAFKA_CLUSTER_ID` is the stable single-node KRaft cluster ID; keep it unchanged while retaining `kafka_data`.

Redis runs locally as `redis:7.4-alpine`, is health-checked, and is available at
`redis://redis:6379/0` to Compose services or `localhost:${REDIS_HOST_PORT}` on
the host. Current delivery coordination remains PostgreSQL-backed; Redis is
non-authoritative and is not yet used by the worker runtime.

Verify readiness and topic creation:

```sh
docker compose ps
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --describe --topic relaygrid.events
```

Run a producer-to-consumer smoke test through the Kafka container:

```sh
./scripts/kafka-smoke.sh
```

For a clean local database and broker state, remove the persistent volumes and recreate services:

```sh
docker compose down -v
docker compose up -d --build postgres redis kafka kafka-init
./scripts/migrate.sh
./scripts/verify-db.sh
```

The SQL migrations are safe to rerun, including after a partial bootstrap. The verifier checks the shared tables, constraints, indexes, and exact status enum; Alembic adds the outbox claim lease columns. The pytest suite runs in the API image. Run the full real-broker integration path with `./scripts/test-e2e.sh`; it starts an isolated Compose project on alternate ports, then tests the API, outbox publisher, Kafka consumer, scheduler, multi-endpoint delivery, and duplicate notifications. Override `COMPOSE_PROJECT_NAME` and the `*_PORT` values if those ports are occupied.

No host Python, `psql`, or separately managed database is required. Do not put production secrets in source control.

## Tenant authentication (local development)

The API authenticates producers with `X-API-Key`. Configure `DATABASE_URL` with the existing PostgreSQL service (for example, from inside the Compose network, `postgresql+psycopg://relaygrid:<password>@postgres:5432/relaygrid`). Create an isolated development tenant after migrations:

```sh
docker compose run --rm app python scripts/create_dev_tenant.py "Local producer"
```

The command prints a 256-bit API key once. Save it in a local secret store; only its SHA-256 digest is persisted in `tenants.api_key_hash`. Authenticate with `curl -H 'X-API-Key: <key>' http://localhost:8000/v1/producer/tenant`. Protected routes consume `get_current_tenant` and must scope database work using the returned immutable `TenantContext.tenant_id`, never a request body tenant ID.

### Producer event API

`POST /v1/events` requires `X-API-Key` and accepts a JSON object with required `event_id`, `event_type`, `order_id` (the partition key), positive 32-bit `sequence`, and object `payload`. `occurred_at` is optional and must include a timezone when supplied. Identifiers are limited to 255 characters; payload JSON is limited to 1 MiB. Producer-supplied tenant IDs and unknown fields are rejected.

Events are scoped by authenticated tenant and `order_id`. Sequence gaps are accepted but the contiguous cursor stays before the gap; filling it advances across already accepted consecutive events. Replaying the same event ID with matching event data returns the original event as a duplicate (`202`, `duplicate: true`). Reusing that event ID with different data or using an occupied sequence for another event returns `409 Conflict`. Invalid request data returns `422`; missing/invalid credentials return `401`.

Example request:

```sh
curl -X POST http://localhost:8000/v1/events \
  -H 'X-API-Key: <key>' -H 'Content-Type: application/json' \
  -d '{"event_id":"evt-1002","event_type":"ORDER_PAID","order_id":"order-42","sequence":2,"payload":{"amount":1500}}'
```

Successful acceptance returns `202 Accepted`, for example:

```json
{"event_id":"<stable-event-uuid>","duplicate":false,"delivery_ids":["<delivery-uuid>"]}
```

A matching retry returns `202` with the same event ID, `duplicate: true`, and no newly created deliveries. Invalid bodies return `422`; sequence or event-ID conflicts return `409`; missing, malformed, invalid, or inactive tenant credentials return `401`. Empty matching subscriptions are valid and return an empty `delivery_ids` list. Acceptance means the event, sequence cursor, matching delivery rows, and unpublished outbox notification committed in PostgreSQL; it does not mean a webhook was delivered. Kafka publication is performed asynchronously by the outbox worker and does not block this request.

### Transactional outbox publisher

Ingestion inserts an unpublished outbox row with the event and deliveries. The background publisher claims bounded batches using PostgreSQL row locks and expiring claim leases, then publishes outside the claim transaction to `KAFKA_OUTBOX_TOPIC` (default `relaygrid.events`). Messages are compact JSON containing stable `outbox_id`, `event_id`, `tenant_id`, and `message_type`, keyed by `event_id`; they are wake-up notifications and consumers retrieve durable work from PostgreSQL. Kafka acknowledgement precedes marking the outbox row published. If Kafka accepts a message and the database update fails, retry may publish the same stable identifiers again; publishing is at least once, not exactly once.

The foundation SQL migration remains the baseline. Apply the additive lease migration with `alembic upgrade head` after `001_shared_foundation.sql` to add `claim_token`, `claim_expires_at`, and the unpublished-claim index.

## Running the 30-Tenant Happy-Path Demo

Start the local PostgreSQL/Kafka services and apply both database migrations before provisioning:

```sh
docker compose up -d --build postgres kafka kafka-init
./scripts/migrate.sh
docker compose run --rm app alembic upgrade head
mkdir -p .secrets
docker compose run --rm -v "$PWD/.secrets:/app/.secrets" app python scripts/setup_demo_tenants.py
```

Provisioning creates `demo-shop-01` through `demo-shop-30`, with distinct generated keys. PostgreSQL stores only the existing authentication hash. Plaintext credentials are written once to `.secrets/demo_tenants.json` with owner-only permissions; that directory is Git-ignored. The script refuses to overwrite an existing credentials file or rotate keys for pre-existing demo tenants. To safely rerun, retain and back up the credentials file. If the file is lost while the tenants remain, remove those demo tenant records and their dependent demo data explicitly before provisioning again.

There is no endpoint/subscription seed utility in this project. For delivery fan-out, configure two active endpoints per tenant and active subscriptions for `order.created` and `order.updated` using the existing database contract before running the producer. Without subscriptions, events are still accepted and persisted, with no delivery rows.

Start the API and publisher, then run the real HTTP mock producer from a one-off app container (which reaches the API as `app:8000`):

```sh
docker compose up -d --build app
docker compose run --rm -v "$PWD/.secrets:/app/.secrets" -e RELAYGRID_URL=http://app:8000 app python scripts/mock_producer.py
```

The default sends five events for each of 30 tenants (150 requests). To send a smaller smoke run or change the total, use `--events-per-tenant`; for example:

```sh
docker compose run --rm -v "$PWD/.secrets:/app/.secrets" -e RELAYGRID_URL=http://app:8000 app python scripts/mock_producer.py --events-per-tenant 1
```

Optional settings are `--timeout`, `--delay`, `--url`, `--credentials`, and the `RELAYGRID_URL` environment variable. The producer prints response counts, status codes, latency, and redacted per-tenant results; it never prints API keys. Inspect persisted demo data with PostgreSQL queries such as:

```sql
SELECT t.name, count(e.id) AS events
FROM tenants t LEFT JOIN events e ON e.tenant_id = t.id
WHERE t.name LIKE 'demo-shop-%' GROUP BY t.name ORDER BY t.name;

SELECT t.name, count(d.id) AS deliveries
FROM tenants t LEFT JOIN deliveries d ON d.tenant_id = t.id
WHERE t.name LIKE 'demo-shop-%' GROUP BY t.name ORDER BY t.name;

SELECT t.name, count(o.id) AS outbox_rows, count(o.id) FILTER (WHERE o.published_at IS NULL) AS unpublished
FROM tenants t LEFT JOIN outbox o ON o.tenant_id = t.id
WHERE t.name LIKE 'demo-shop-%' GROUP BY t.name ORDER BY t.name;
```

Run those using `docker compose exec postgres psql -U relaygrid -d relaygrid`. For a complete local reset, `docker compose down -v` removes the database and Kafka volumes; it does not remove `.secrets/demo_tenants.json`. Keep or remove that file deliberately to match the reset database state.
