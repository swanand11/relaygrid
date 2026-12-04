#!/bin/sh
set -eu
docker compose build app
exec docker compose run --rm app python -m pytest -q
