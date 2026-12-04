#!/bin/sh
set -eu

docker compose up -d postgres
docker compose exec -T postgres psql -U relaygrid -d relaygrid -v ON_ERROR_STOP=1 < migrations/001_shared_foundation.sql
docker compose exec -T postgres psql -U relaygrid -d relaygrid -v ON_ERROR_STOP=1 < migrations/002_failure_management.sql
