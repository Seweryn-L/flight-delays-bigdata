#!/usr/bin/env bash
# zatrzymanie klastra w odwrotnej kolejnosci, uruchamiac na n1, tylko osoba A
# nie testowane na klastrze, przy pierwszym uzyciu obserwuj wynik
set -uo pipefail

source ~/.bashrc

echo "spark"
"$SPARK_HOME/sbin/stop-workers.sh"
"$SPARK_HOME/sbin/stop-master.sh"

echo "kafka"
for n in n1 n2 n3; do
  ssh "$n" "~/cluster/kafka/bin/kafka-server-stop.sh" || true
done

echo "hdfs"
"$HADOOP_HOME/sbin/stop-dfs.sh"
