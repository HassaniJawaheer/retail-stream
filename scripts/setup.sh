#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
uv sync --locked
docker compose up -d --wait kafka postgres
docker compose run --rm kafka-init
uv run --locked retail-ops init
