#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
component="${1:-}"
if (( $# )); then shift; fi
case "$component" in
    outbox) exec uv run --locked retail-outbox "$@" ;;
    validation) exec uv run --locked retail-stream "$@" ;;
    analytics) exec uv run --locked retail-business "$@" ;;
    windows) exec uv run --locked retail-aggregate "$@" ;;
    worker) exec uv run --locked retail-ops worker "$@" ;;
    dashboard) exec uv run --locked streamlit run src/retail_stream/dashboard.py --server.address 127.0.0.1 --server.headless true "$@" ;;
    simulate)
        if (( $# == 0 )); then set -- --count 20 --rate 2; fi
        exec uv run --locked retail-ops simulate "$@"
        ;;
    *) echo "Usage : $0 {outbox|validation|analytics|windows|worker|dashboard|simulate} [options]" >&2; exit 2 ;;
esac
