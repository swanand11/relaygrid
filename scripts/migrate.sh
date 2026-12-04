#!/bin/sh
set -eu
exec docker compose run --rm app sh -c 'psql "$DATABASE_URL" -v ON_ERROR_STOP=1 -f migrations/001_shared_foundation.sql'
