#!/usr/bin/env bash
# Dremio OSS (Web UI nad warstwami medallion w HDFS). Domyslnie na n5, UI: http://n5:9047
#   infra/dremio.sh install   # pobranie, rozpakowanie, konfiguracja (raz)
#   infra/dremio.sh start | stop | status
#   infra/dremio.sh setup     # zrodlo HDFS + spaces bronze/silver/gold + widoki (raz, po pierwszym starcie)
# Haslo konta admina NIE jest w repo: DREMIO_PASSWORD z .env albo srodowiska.
set -euo pipefail
cd "$(dirname "$0")/.."

BASE="${DREMIO_BASE:-$HOME/cluster/dremio}"
URL="${DREMIO_URL:-https://download.dremio.com/community-server/dremio-community-LATEST.tar.gz}"
JH="${JAVA_HOME:-/usr/lib/jvm/java-17-openjdk-amd64}"

case "${1:-status}" in
install)
  [ -d "$JH" ] || { echo "brak javy w $JH (ustaw JAVA_HOME)"; exit 1; }
  mkdir -p "$BASE" "$HOME/dl"
  if [ ! -x "$BASE/current/bin/dremio" ]; then
    if [ ! -s "$HOME/dl/dremio.tar.gz" ]; then
      curl -fL --progress-bar -o "$HOME/dl/dremio.tar.gz.part" "$URL"
      mv "$HOME/dl/dremio.tar.gz.part" "$HOME/dl/dremio.tar.gz"
    fi
    gzip -t "$HOME/dl/dremio.tar.gz"
    tar xzf "$HOME/dl/dremio.tar.gz" -C "$BASE"
    ln -sfn "$BASE/$(ls -1 "$BASE" | grep '^dremio-community' | sort | tail -1)" "$BASE/current"
  fi
  mkdir -p "$BASE/data" "$BASE/log"
  # dane i logi poza katalogiem instalacji; HDFS jako zrodlo konfiguruje sie w UI/API (setup)
  cat > "$BASE/current/conf/dremio-env" <<EOF
JAVA_HOME=$JH
DREMIO_JAVA_SERVER_EXTRA_OPTS=""
DREMIO_MAX_HEAP_MEMORY_SIZE_MB=${DREMIO_HEAP_MB:-4096}
DREMIO_MAX_DIRECT_MEMORY_SIZE_MB=${DREMIO_DIRECT_MB:-4096}
DREMIO_LOG_DIR=$BASE/log
EOF
  cat > "$BASE/current/conf/dremio.conf" <<EOF
paths: {
  local: "$BASE/data"
  dist: "file://$BASE/data/pdfs"
}
services.coordinator.enabled: true
services.executor.enabled: true
EOF
  echo "zainstalowano w $BASE/current; dalej: infra/dremio.sh start" ;;
start)
  "$BASE/current/bin/dremio" start
  echo "UI: http://$(hostname):9047 (pierwsze uruchomienie trwa ok. minute)" ;;
stop)   "$BASE/current/bin/dremio" stop ;;
status) "$BASE/current/bin/dremio" status || true
        curl -s -o /dev/null -w "UI http %{http_code}\n" --max-time 5 http://localhost:9047 || echo "UI nie odpowiada" ;;
setup)
  # z .env bierzemy tylko haslo (reszta pliku moze nie byc poprawnym kodem powloki)
  if [ -z "${DREMIO_PASSWORD:-}" ] && [ -f .env ]; then
    DREMIO_PASSWORD="$(grep -E '^DREMIO_PASSWORD=' .env | tail -1 | cut -d= -f2- | tr -d '\"'"'"'')"
    export DREMIO_PASSWORD
  fi
  : "${DREMIO_PASSWORD:?ustaw DREMIO_PASSWORD w .env (min. 8 znakow, litera i cyfra)}"
  python3 infra/dremio_setup.py ;;
*) echo "uzycie: $0 install | start | stop | status | setup"; exit 1 ;;
esac
