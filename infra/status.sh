#!/usr/bin/env bash
# szybka kontrola, co dziala na ktorym wezle
for n in n1 n2 n3 n4 n5; do
  echo "== $n"
  ssh "$n" jps | grep -v Jps
done
echo "== hdfs"
hdfs dfsadmin -report | grep -E "Live datanodes"
echo "== kafka"
~/cluster/kafka/bin/kafka-topics.sh --bootstrap-server n1:9092 --list
