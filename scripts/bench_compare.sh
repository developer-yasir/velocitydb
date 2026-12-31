#!/usr/bin/env bash
# Reproducible head-to-head benchmark: Redis vs VelocityDB using redis-benchmark
set -euo pipefail

REDIS_PORT="${REDIS_PORT:-16399}"
VDB_PORT="${VDB_PORT:-16398}"
STUDIO_PORT="${STUDIO_PORT:-18080}"
VDB_BIN="${VDB_BIN:-./target/release/velocitydb}"

if ! command -v redis-benchmark >/dev/null 2>&1; then
  echo "Error: redis-benchmark not found. Install redis-tools first."
  exit 1
fi

if [ ! -x "$VDB_BIN" ]; then
  echo "Building VelocityDB release binary..."
  cargo build --release --bin velocitydb
fi

cleanup() {
  [ -n "${REDIS_PID:-}" ] && kill "$REDIS_PID" 2>/dev/null || true
  [ -n "${VDB_PID:-}" ] && kill "$VDB_PID" 2>/dev/null || true
}
trap cleanup EXIT

echo "=== System Info ==="
uname -srm
nproc
echo ""

if command -v redis-server >/dev/null 2>&1; then
  echo "=== Benchmarking Redis ($(redis-server --version | awk '{print $3}')) on 127.0.0.1:${REDIS_PORT} ==="
  redis-server --port "$REDIS_PORT" --save "" --appendonly no --daemonize no >/tmp/redis_bench.log 2>&1 &
  REDIS_PID=$!
  sleep 1
  echo "-- Non-pipelined (P=1, c=50, n=100,000) --"
  redis-benchmark -h 127.0.0.1 -p "$REDIS_PORT" -c 50 -n 100000 -P 1 -t set,get --csv
  echo "-- Pipelined (P=16, c=50, n=500,000) --"
  redis-benchmark -h 127.0.0.1 -p "$REDIS_PORT" -c 50 -n 500000 -P 16 -t set,get --csv
  echo "-- Deep Pipelined (P=50, c=150, n=1,000,000) --"
  redis-benchmark -h 127.0.0.1 -p "$REDIS_PORT" -c 150 -n 1000000 -P 50 -t set,get --csv
  kill "$REDIS_PID" 2>/dev/null || true
  wait "$REDIS_PID" 2>/dev/null || true
  unset REDIS_PID
  echo ""
fi

echo "=== Benchmarking VelocityDB on 127.0.0.1:${VDB_PORT} ==="
STUDIO_BIND_ADDR="127.0.0.1:${STUDIO_PORT}" "$VDB_BIN" "127.0.0.1:${VDB_PORT}" >/tmp/vdb_bench.log 2>&1 &
VDB_PID=$!
sleep 2

echo "-- Non-pipelined (P=1, c=50, n=100,000) --"
redis-benchmark -h 127.0.0.1 -p "$VDB_PORT" -c 50 -n 100000 -P 1 -t set,get --csv
echo "-- Pipelined (P=16, c=50, n=500,000) --"
redis-benchmark -h 127.0.0.1 -p "$VDB_PORT" -c 50 -n 500000 -P 16 -t set,get --csv
echo "-- Deep Pipelined (P=50, c=150, n=1,000,000) --"
redis-benchmark -h 127.0.0.1 -p "$VDB_PORT" -c 150 -n 1000000 -P 50 -t set,get --csv
