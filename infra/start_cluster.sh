#!/usr/bin/env bash
# start calego klastra, uruchamiac na n1, tylko osoba A
set -euo pipefail

source ~/.bashrc

echo "hdfs"
"$HADOOP_HOME/sbin/start-dfs.sh"

echo "kafka"
for n in n1 n2 n3; do
  ssh "$n" "~/cluster/kafka/bin/kafka-server-start.sh -daemon ~/cluster/kafka/config/cluster.properties"
done

echo "spark"
"$SPARK_HOME/sbin/start-master.sh"
"$SPARK_HOME/sbin/start-workers.sh"

echo "gotowe, kontrola: infra/status.sh"
