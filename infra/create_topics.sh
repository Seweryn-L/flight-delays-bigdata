#!/usr/bin/env bash
# tematy kafki i katalogi hdfs dla calego projektu, uruchamiac na n1, tylko osoba A.
# mozna puszczac wiele razy (--if-not-exists, mkdir -p).
#   infra/create_topics.sh          # produkcyjne + testowe dev-a-, dev-c-, dev-d-
set -euo pipefail
KT="$HOME/cluster/kafka/bin/kafka-topics.sh"
HDFS="${HADOOP_HOME:-$HOME/cluster/hadoop}/bin/hdfs"
BOOT=n1:9092

make() {
  "$KT" --bootstrap-server "$BOOT" --create --if-not-exists --topic "$1" \
    --partitions 3 --replication-factor 3 --config min.insync.replicas=2 >/dev/null
  echo "temat $1"
}

# produkcja oraz te same nazwy z prefiksem osoby: strumien A czyta <prefiks>opensky.states
# i <prefiks>weather.current, a pisze <prefiks>alerts, wiec caly lancuch dziala na jednym prefiksie
for prefix in "" dev-a- dev-c- dev-d-; do
  for t in opensky.states weather.current alerts anomalies; do
    make "$prefix$t"
  done
done

"$HDFS" dfs -mkdir -p /data/raw /data/curated /models /checkpoints /dev/a /dev/b /dev/c /dev/d
echo "katalogi hdfs gotowe"
"$KT" --bootstrap-server "$BOOT" --list
