#!/usr/bin/env bash
# Start producenta i detektora anomalii (osoba C) w dwoch sesjach tmux. Uruchamiac na n4 z katalogu repo:
#   producers/n4_start.sh dev     # tematy testowe dev-c-opensky.states, dev-c-weather.current, dev-c-anomalies (domyslnie)
#   producers/n4_start.sh prod    # tematy produkcyjne: opensky.states, weather.current, anomalies
# Zmienne opcjonalne: KAFKA_BOOTSTRAP (domyslnie n1:9092,n2:9092,n3:9092), BASELINE (plik norm B).
set -euo pipefail
MODE="${1:-dev}"
case "$MODE" in dev|prod) ;; *) echo "uzycie: $0 [dev|prod]"; exit 1 ;; esac
cd "$(dirname "$0")/.."

command -v tmux >/dev/null || { echo "brak tmux"; exit 1; }
[ -d .venv ] || python3 -m venv .venv
# shellcheck disable=SC1091
. .venv/bin/activate
pip install -q -r producers/requirements.txt
mkdir -p out

if [ ! -f credentials.json ] && [ ! -f "$HOME/os-c/.env" ] && [ -z "${OPENSKY_CLIENT_ID:-}" ]; then
  echo "UWAGA: brak danych logowania OpenSky (credentials.json, ~/os-c/.env albo OPENSKY_CLIENT_ID/SECRET)."
  echo "       Producent poleci anonimowo (male limity, wspolne dla adresu uczelni)."
fi

# Normy od B jako ksztalt doby dla reguly spadku odlotow (opcjonalnie, nic sie nie psuje bez nich).
if [ -z "${BASELINE:-}" ]; then
  HDFS="$(command -v hdfs || true)"; [ -z "$HDFS" ] && [ -x "$HOME/cluster/hadoop/bin/hdfs" ] && HDFS="$HOME/cluster/hadoop/bin/hdfs"
  if [ -n "$HDFS" ] && [ ! -s out/baseline.jsonl ]; then
    "$HDFS" dfs -getmerge /data/curated/baseline out/baseline.jsonl 2>/dev/null \
      && echo "pobrano normy B: out/baseline.jsonl" || echo "normy B niedostepne (jeszcze ich nie ma w HDFS?) - detektor dziala bez nich"
  fi
  [ -s out/baseline.jsonl ] && BASELINE=out/baseline.jsonl
fi

FLAG=""; [ "$MODE" = prod ] && FLAG="--prod"
BASE_ARG=""; [ -n "${BASELINE:-}" ] && BASE_ARG="--baseline $BASELINE"

start() {  # nazwa sesji, polecenie
  if tmux has-session -t "$1" 2>/dev/null; then
    echo "sesja $1 juz dziala (zatrzymaj: producers/n4_stop.sh)"
  else
    tmux new-session -d -s "$1" "bash -lc '. .venv/bin/activate && $2 2>&1 | tee -a out/$1.log'"
    echo "uruchomiono $1 (tryb $MODE)"
  fi
}

start c-producer  "SINK=kafka python producers/producer.py $FLAG"
start c-anomalies "python anomalies/detector.py --kafka $FLAG $BASE_ARG"
echo
tmux ls
echo "podglad: tmux attach -t c-producer   (wyjscie: Ctrl+B potem D)   albo: producers/n4_status.sh"
