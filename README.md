# Relaygrid

Relaygrid is a multi-tenant event delivery platform foundation. The shared v1 contract is in [docs/ARCHITECTURE_CONTRACT.md](docs/ARCHITECTURE_CONTRACT.md); it defines ownership, the durable schema, producer contract, statuses, ordering, retry, and scheduling.

## Docker-first local development

All application dependencies, migrations, verification, and tests run in Docker Compose. The host only needs Docker and Docker Compose.

```sh
cp .env.example .env
docker compose up -d --build postgres
./scripts/migrate.sh
./scripts/verify-db.sh
./scripts/test.sh
```

PostgreSQL is available to a host database client at `localhost:5432` by default. Connection details are database `relaygrid`, user `relaygrid`, password from `.env` (`relaygrid-local` by default). To choose another host port, set `POSTGRES_PORT` in `.env`.

To inspect logs or stop services:

```sh
docker compose logs -f postgres
docker compose down
```

For a completely fresh database, remove its persistent volume and recreate it:

```sh
docker compose down -v
docker compose up -d --build postgres
./scripts/migrate.sh
./scripts/verify-db.sh
```

The migration is safe to rerun, including after a partial bootstrap. The verifier checks the ten tables, required constraints and indexes, and exact status enum. The pytest suite runs in the app container. Runtime Kafka/Redis services and the two planes are not implemented in this foundation commit.

No host Python, `psql`, or separately managed database is required. Do not put production secrets in source control.
