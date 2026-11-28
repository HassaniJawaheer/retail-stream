#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
delay="${START_DELAY_SECONDS:-3}"
if [[ ! "$delay" =~ ^[0-9]+$ ]]; then
    echo "START_DELAY_SECONDS doit être un entier positif ou nul." >&2
    exit 2
fi
mkdir -p .state/logs
exec 9>.state/start.lock
flock -n 9 || { echo "Un lancement global est déjà actif." >&2; exit 1; }
pids=()
cleanup() {
    trap '' INT TERM
    for pid in "${pids[@]}"; do kill -TERM -- "-$pid" 2>/dev/null || true; done
    for ((attempt=0; attempt<30; attempt++)); do
        alive=0
        for pid in "${pids[@]}"; do
            if kill -0 -- "-$pid" 2>/dev/null; then alive=1; fi
        done
        if (( alive == 0 )); then break; fi
        sleep 1
    done
    for pid in "${pids[@]}"; do kill -KILL -- "-$pid" 2>/dev/null || true; done
    wait || true
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
bash scripts/setup.sh
for component in validation analytics windows outbox worker dashboard; do
    setsid bash scripts/run.sh "$component" >>".state/logs/$component.log" 2>&1 9>&- &
    pids+=("$!")
    echo "$component lancé — .state/logs/$component.log"
    sleep "$delay"
    for pid in "${pids[@]}"; do
        if ! kill -0 "$pid" 2>/dev/null; then
            echo "Un traitement s’est arrêté. Consulter .state/logs/." >&2
            exit 1
        fi
    done
done
echo "Dashboard : http://127.0.0.1:8501 (disponible après son démarrage)"
echo "Générer des commandes : bash scripts/run.sh simulate"
echo "Ctrl+C arrête les traitements ; Kafka et PostgreSQL restent disponibles."
status=0
wait -n "${pids[@]}" || status=$?
echo "Un traitement s’est arrêté (code $status). Consulter .state/logs/." >&2
exit 1
