#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

BASE=(docker compose -f deploy/docker-compose.yml --env-file .env --profile core)

echo "==> Starting core stack"
"${BASE[@]}" up -d

echo "==> Running integration test"
"${BASE[@]}" --profile test run --rm itest

echo "==> Integration test finished successfully"
