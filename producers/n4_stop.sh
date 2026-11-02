#!/usr/bin/env bash
# Zatrzymuje producenta i detektor (osoba C): najpierw Ctrl+C, zeby zdazyly oproznic bufory i zapisac stan.
for s in c-producer c-anomalies; do
  if tmux has-session -t "$s" 2>/dev/null; then
    tmux send-keys -t "$s" C-c
    for _ in 1 2 3 4 5 6 7 8 9 10; do
      sleep 1
      tmux has-session -t "$s" 2>/dev/null || break
    done
    tmux has-session -t "$s" 2>/dev/null && tmux kill-session -t "$s"
    echo "zatrzymano $s"
  else
    echo "$s nie dziala"
  fi
done
