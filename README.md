# Relaygrid

Relaygrid is a multi-tenant event delivery platform foundation. The shared v1 contract is in [docs/ARCHITECTURE_CONTRACT.md](docs/ARCHITECTURE_CONTRACT.md); it defines ownership, the durable schema, producer contract, statuses, ordering, retry, and scheduling.

## Docker-first local development

All application dependencies, migrations, verification, and tests run in Docker Compose. The host needs Docker and Docker Compose.

```sh
cp .env.example .env
# Set ENDPOINT_SIGNING_ENCRYPTION_KEY_B64 in .env to the output of: openssl rand -base64 32
docker compose up -d --build postgres kafka kafka-init
./scripts/migrate.sh
./scripts/verify-db.sh
./scripts/test.sh
docker compose up -d --build app prometheus
```

The delivery worker is the `app` service. It uses PostgreSQL as its durable
work source and does not require Kafka to dispatch deliveries. The outbox topic
remains `relaygrid.events` for the publisher. Worker defaults are documented in
`.env.example`; set `ENDPOINT_SIGNING_ENCRYPTION_KEY_B64` before starting the
worker. Keep that key stable and back it up securely because it decrypts stored
endpoint signing secrets.

Worker status and monitoring:

- Liveness: `http://localhost:8000/health/live`
- Readiness: `http://localhost:8000/health/ready`
- Worker metrics: `http://localhost:8000/metrics`
- Prometheus UI: `http://localhost:9090` (scrapes `app:8000/metrics`)

Prometheus uses the official `prom/prometheus:v3.13.5` image and stores its
time-series data in the `prometheus_data` volume. Override `WORKER_HOST_PORT`
or `PROMETHEUS_HOST_PORT` in `.env` if either host port is occupied.

### PostgreSQL access

PostgreSQL is published at `localhost:${POSTGRES_PORT}` (default `localhost:5432`). Database and user are both `relaygrid`; password is `POSTGRES_PASSWORD` from `.env`.

### Kafka access

Kafka runs in single-node KRaft mode; no Zookeeper is used. Compose creates the `relaygrid.events` topic with three partitions and replication factor one through the one-shot `kafka-init` service. The outbox publisher and delivery service use this topic.

- From another Compose container: `kafka:9092`
- From the host: `localhost:${KAFKA_HOST_PORT}` (default `localhost:29092`)

The app container receives `KAFKA_BOOTSTRAP_SERVERS=kafka:9092` and `KAFKA_OUTBOX_TOPIC=relaygrid.events`. Override `KAFKA_HOST_PORT` in `.env` to avoid a host port conflict. `KAFKA_CLUSTER_ID` is the stable single-node KRaft cluster ID; keep it unchanged while retaining `kafka_data`.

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
docker compose up -d --build postgres kafka kafka-init
./scripts/migrate.sh
./scripts/verify-db.sh
```

The database migration is safe to rerun, including after a partial bootstrap. The verifier checks the ten tables, required constraints and indexes, and exact status enum. The pytest suite runs in the app container. Redis and the ingestion plane are not part of this local stack yet.

No host Python, `psql`, or separately managed database is required. Do not put production secrets in source control.
