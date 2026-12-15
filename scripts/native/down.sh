#!/usr/bin/env bash
# Stop everything started by scripts/native/up.sh (SIGTERM first, so services drain).
cd "$(dirname "$0")/../.."
shopt -s nullglob
for f in .run/pids/*.pid; do
  pid=$(cat "$f")
  kill "$pid" 2>/dev/null && echo "stopping $(basename "$f" .pid) ($pid)"
done
sleep 2
for f in .run/pids/*.pid; do
  kill -9 "$(cat "$f")" 2>/dev/null || true
  rm -f "$f"
done
