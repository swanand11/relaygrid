#!/bin/sh
set -eu

# Isolate E2E data and use alternate host ports so an existing local stack and
# database volume remain untouched. Each setting can be overridden by caller.
export COMPOSE_PROJECT_NAME="${COMPOSE_PROJECT_NAME:-relaygrid-e2e}"
export POSTGRES_PORT="${POSTGRES_PORT:-55432}"
export REDIS_HOST_PORT="${REDIS_HOST_PORT:-16379}"
export KAFKA_HOST_PORT="${KAFKA_HOST_PORT:-39092}"
export APP_HOST_PORT="${APP_HOST_PORT:-18000}"
export WORKER_HOST_PORT="${WORKER_HOST_PORT:-18001}"
export PROMETHEUS_HOST_PORT="${PROMETHEUS_HOST_PORT:-19090}"

# Start the shared infrastructure. The pytest case starts the actual API
# lifespan and delivery runtime so the outbox, broker, and consumer are exercised.
docker compose up -d --build postgres redis kafka kafka-init
docker compose build app delivery-worker
./scripts/migrate.sh
docker compose run --rm app alembic upgrade head
docker compose run --rm \
  -e RELAYGRID_E2E=1 \
  -e KAFKA_BOOTSTRAP_SERVERS=kafka:9092 \
  -e KAFKA_OUTBOX_TOPIC=relaygrid.events \
  app python -m pytest -q tests/integration/test_planes_e2e.py
