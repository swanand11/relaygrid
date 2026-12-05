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

# Start the two-plane stack. This script must never exercise the retired SQL
# scheduler as an acceptance test.
export WORKER_EXECUTION_MODE=kafka
export KAFKA_EVENTS_TOPIC=relaygrid.events.v2
export KAFKA_DELIVERY_INTENT_TOPIC=relaygrid.delivery-intents.v2
docker compose up -d --build postgres redis kafka kafka-init mock-partner app delivery-worker
docker compose run --rm \
  -e RELAYGRID_E2E=1 \
  -e KAFKA_BOOTSTRAP_SERVERS=kafka:9092 \
  -e KAFKA_EVENTS_TOPIC=relaygrid.events.v2 \
  -e KAFKA_DELIVERY_INTENT_TOPIC=relaygrid.delivery-intents.v2 \
  -e WORKER_EXECUTION_MODE=kafka \
  -e RELAYGRID_TEST_API_KEY="${RELAYGRID_TEST_API_KEY:?set the protected test tenant API key}" \
  app python -m pytest -q tests/integration/test_kafka_native_smoke.py
