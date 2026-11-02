#!/usr/bin/env bash
# start dashboardu (osoba D) w sesji tmux "d-dashboard", uruchamiac z katalogu repo, np. na n5:
#   dashboard/start.sh            # tematy produkcyjne: alerts, anomalies, weather.current
#   dashboard/start.sh dev-a-     # tematy testowe z prefiksem (np. dev-a-alerts)
#   dashboard/start.sh demo       # bez Kafki, sztuczne dane z dashboard/demo.py
# zmienne opcjonalne: KAFKA_BOOTSTRAP (domyslnie n1:9092,n2:9092,n3:9092), PORT (domyslnie 8501)
set -euo pipefail
MODE="${1:-prod}"
cd "$(dirname "$0")/.."
command -v tmux >/dev/null || { echo "brak tmux"; exit 1; }
[ -d dashboard/.venv ] || python3 -m venv dashboard/.venv
# shellcheck disable=SC1091
. dashboard/.venv/bin/activate
pip install -q -r dashboard/requirements.txt
mkdir -p out
PORT="${PORT:-8501}"
if [ "$MODE" = demo ]; then
  python dashboard/demo.py out/demo
  ENVS="KAFKA_BOOTSTRAP= DASHBOARD_DATA=out/demo"
else
  PREFIX=""; [ "$MODE" != prod ] && PREFIX="$MODE"
  ENVS="KAFKA_BOOTSTRAP=${KAFKA_BOOTSTRAP:-n1:9092,n2:9092,n3:9092} TOPIC_PREFIX=$PREFIX"
fi
if tmux has-session -t d-dashboard 2>/dev/null; then
  echo "dashboard juz dziala (zatrzymanie: tmux kill-session -t d-dashboard)"; exit 0
fi
tmux new-session -d -s d-dashboard "bash -lc '. dashboard/.venv/bin/activate && $ENVS streamlit run dashboard/app.py \
  --server.headless true --server.address 0.0.0.0 --server.port $PORT --browser.gatherUsageStats false \
  --client.toolbarMode minimal --theme.base light 2>&1 | tee -a out/d-dashboard.log'"
echo "uruchomiono dashboard (tryb $MODE) na porcie $PORT, log: out/d-dashboard.log"
echo "z laptopa: ssh -L $PORT:$(hostname):$PORT student@10.7.11.26 , potem http://localhost:$PORT"
