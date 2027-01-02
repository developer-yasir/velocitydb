#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BIN="${ROOT_DIR}/target/release/velocitydb"
TMP_DIR="$(mktemp -d)"

cleanup() {
  for pid in "${REDIS_PID:-}" "${VDB_RAM_PID:-}" "${VDB_AOF_PID:-}"; do
    if [[ -n "$pid" ]] && kill -0 "$pid" 2>/dev/null; then
      kill "$pid" 2>/dev/null || true
      wait "$pid" 2>/dev/null || true
    fi
  done
  rm -rf "$TMP_DIR"
}
trap cleanup EXIT

if [[ ! -x "$BIN" ]]; then
  echo "Building release binary..."
  (cd "$ROOT_DIR" && cargo build --release --bin velocitydb)
fi

for tool in redis-server redis-benchmark; do
  if ! command -v "$tool" >/dev/null 2>&1; then
    echo "Error: $tool is required to run head-to-head benchmarks." >&2
    exit 1
  fi
done

wait_ready() {
  local port="$1"
  for _ in $(seq 1 60); do
    if redis-cli -p "$port" PING >/dev/null 2>&1; then
      return 0
    fi
    sleep 0.1
  done
  echo "Port $port failed to become ready" >&2
  exit 1
}

run_suite() {
  local name="$1"
  local port="$2"
  echo ""
  echo "============================================================"
  echo " $name (port $port)"
  echo "============================================================"
  echo "--- P=1 (c=50, n=100k, -r 100000) ---"
  redis-benchmark -h 127.0.0.1 -p "$port" -t set,get -c 50 -n 100000 -r 100000 -q
  echo "--- P=1 Multi-thread (--threads 4, c=50, n=100k, -r 100000) ---"
  redis-benchmark -h 127.0.0.1 -p "$port" -t set,get --threads 4 -c 50 -n 100000 -r 100000 -q
  echo "--- P=16 (c=50, n=500k, -r 100000) ---"
  redis-benchmark -h 127.0.0.1 -p "$port" -t set,get -c 50 -n 500000 -P 16 -r 100000 -q
  echo "--- P=50 (c=150, n=1M, -r 100000) ---"
  redis-benchmark -h 127.0.0.1 -p "$port" -t set,get -c 150 -n 1000000 -P 50 -r 100000 -q
}

mkdir -p "$TMP_DIR/redis" "$TMP_DIR/vdb_ram" "$TMP_DIR/vdb_aof"

redis-server --port 16390 --dir "$TMP_DIR/redis" --save "" --appendonly no --protected-mode no >/dev/null 2>&1 &
REDIS_PID=$!
wait_ready 16390
run_suite "Redis $(redis-server --version | awk '{print $3}' | tr -d 'v=') (RAM: --save '' --appendonly no)" 16390
kill "$REDIS_PID" && wait "$REDIS_PID" 2>/dev/null || true
REDIS_PID=""

"$BIN" --port 16391 --studio-port 18091 --data-dir "$TMP_DIR/vdb_ram" --appendonly no >/dev/null 2>&1 &
VDB_RAM_PID=$!
wait_ready 16391
run_suite "VelocityDB (RAM: --appendonly no)" 16391
kill "$VDB_RAM_PID" && wait "$VDB_RAM_PID" 2>/dev/null || true
VDB_RAM_PID=""

"$BIN" --port 16392 --studio-port 18092 --data-dir "$TMP_DIR/vdb_aof" --appendonly yes --appendfsync everysec >/dev/null 2>&1 &
VDB_AOF_PID=$!
wait_ready 16392
run_suite "VelocityDB (Durable AOF: everysec)" 16392
kill "$VDB_AOF_PID" && wait "$VDB_AOF_PID" 2>/dev/null || true
VDB_AOF_PID=""
