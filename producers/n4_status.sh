#!/usr/bin/env bash
# Stan producenta i detektora (osoba C): sesje tmux, ostatnie linie logow, liczba wpisow.
cd "$(dirname "$0")/.." || exit 1
echo "== sesje tmux"; tmux ls 2>&1 | grep -E "c-producer|c-anomalies" || echo "brak (producent i detektor nie dzialaja)"
for s in c-producer c-anomalies; do
  echo; echo "== out/$s.log (ostatnie 8 linii)"
  tail -n 8 "out/$s.log" 2>/dev/null || echo "brak logu"
done
echo
echo "== bledy w logu producenta (ostatnie 5)"
grep -E "blad|429|UWAGA" out/c-producer.log 2>/dev/null | tail -n 5 || true
echo
N=$(grep -c '^ANOMALIA' out/c-anomalies.log 2>/dev/null || true)
echo "== anomalie wykryte od startu: ${N:-0}"
echo "   podglad tematu (kafka-console-consumer):"
echo "   kafka-console-consumer.sh --bootstrap-server n1:9092 --topic opensky.states --max-messages 5"
