#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

COMPOSE=(docker compose -f deploy/docker-compose.yml --env-file .env --profile core --profile test)

echo "==> Starting core stack"
"${COMPOSE[@]}" up -d --build

echo "==> Running integration test"
"${COMPOSE[@]}" run --rm itest

echo "==> Integration test finished successfully"
