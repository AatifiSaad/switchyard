#!/usr/bin/env bash
# Run the whole platform as local processes, without Docker.
#
# Needs: Python 3.11+, `pip install -e ".[dev]"`, a Postgres with the pgvector extension and a Redis,
# reachable at SY_DATABASE_URL / SY_REDIS_URL. Uses the Redis Streams bus by default; set
# SY_BUS=kafka and SY_KAFKA_BOOTSTRAP to use a Kafka you run yourself.
#
#   scripts/native/up.sh        start everything (logs in .run/logs)
#   scripts/native/down.sh      stop everything
set -euo pipefail
cd "$(dirname "$0")/../.."

export SY_BUS="${SY_BUS:-redis}"
export SY_DATABASE_URL="${SY_DATABASE_URL:-postgresql://switchyard:switchyard@localhost:5432/switchyard}"
export SY_REDIS_URL="${SY_REDIS_URL:-redis://localhost:6379/0}"
export SY_GATEWAY_URL="${SY_GATEWAY_URL:-http://localhost:8000}"
export SY_WEBHOOK_BLOCK_PRIVATE_TARGETS=false   # the demo receiver runs on localhost
export SY_WEBHOOK_BACKOFF_BASE_S="${SY_WEBHOOK_BACKOFF_BASE_S:-0.5}"
export SY_WEBHOOK_BACKOFF_MAX_S="${SY_WEBHOOK_BACKOFF_MAX_S:-5}"
WORKERS="${WORKERS:-2}"

mkdir -p .run/logs .run/pids
PY="${PYTHON:-python3}"

start() {  # name, metrics port, command...
  local name=$1 port=$2; shift 2
  SY_METRICS_PORT=$port nohup "$PY" -m switchyard "$@" > ".run/logs/$name.log" 2>&1 &
  echo $! > ".run/pids/$name.pid"
  echo "started $name (pid $!)"
}

wait_http() {
  for _ in $(seq 1 60); do curl -sf "$1" > /dev/null && return 0; sleep 0.5; done
  echo "timed out waiting for $1" >&2; return 1
}

"$PY" -m switchyard init

start fake-a 0 fake-provider --name fake-a --port 9001
start fake-b 0 fake-provider --name fake-b --port 9002
start receiver 0 receiver --port 9100
wait_http http://localhost:9001/healthz
wait_http http://localhost:9002/healthz

start gateway 0 gateway --port 8000
wait_http http://localhost:8000/readyz
start api 0 api --port 8080
wait_http http://localhost:8080/readyz

start relay 9101 relay
for i in $(seq 1 "$WORKERS"); do start "worker-$i" $((9101 + i * 10)) worker; done
start dispatcher 9103 dispatcher

echo
echo "gateway  http://localhost:8000   (OpenAI-compatible: /v1/chat/completions, /v1/embeddings)"
echo "api      http://localhost:8080   (jobs, RAG, webhooks)"
echo "fakes    http://localhost:9001/admin/faults  http://localhost:9002/admin/faults"
echo "receiver http://localhost:9100/admin/received"
