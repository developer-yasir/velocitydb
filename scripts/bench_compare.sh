#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BIN="${ROOT_DIR}/target/release/veldis"
TMP_DIR="$(mktemp -d)"
RESULTS_FILE="${1:-${ROOT_DIR}/docs/benchmarks-v2.1-raw.txt}"

cleanup() {
  for pid in "${REDIS_PID:-}" "${REDIS_AOF_PID:-}" "${VDB_RAM_PID:-}" "${VDB_AOF_PID:-}"; do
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
  (cd "$ROOT_DIR" && cargo build --release --bin veldis)
fi

for tool in redis-server redis-benchmark redis-cli; do
  if ! command -v "$tool" >/dev/null 2>&1; then
    echo "Error: $tool is required to run head-to-head benchmarks." >&2
    exit 1
  fi
done

wait_ready() {
  local port="$1"
  for _ in $(seq 1 60); do
    if redis-cli -h 127.0.0.1 -p "$port" PING >/dev/null 2>&1; then
      return 0
    fi
    sleep 0.1
  done
  echo "Port $port failed to become ready" >&2
  exit 1
}

measure_case() {
  local port="$1"
  local label="$2"
  shift 2
  local out
  out=$(redis-benchmark -h 127.0.0.1 -p "$port" "$@" 2>&1 | tr -d '\r')
  local rps p50 p95 p99
  rps=$(echo "$out" | grep "throughput summary:" | awk '{print $3}')
  local lat_line
  lat_line=$(echo "$out" | awk '/avg[[:space:]]+min[[:space:]]+p50/{getline; print}')
  p50=$(echo "$lat_line" | awk '{print $3}')
  p95=$(echo "$lat_line" | awk '{print $4}')
  p99=$(echo "$lat_line" | awk '{print $5}')
  printf "  %-46s | %12s req/s | p50=%6sms | p95=%6sms | p99=%6sms\n" \
    "$label" "${rps:-n/a}" "${p50:-n/a}" "${p95:-n/a}" "${p99:-n/a}"
}

run_suite() {
  local name="$1"
  local port="$2"
  local pid="$3"
  echo ""
  echo "================================================================================"
  echo " $name (port $port)"
  echo "================================================================================"

  local rss_before
  rss_before=$(ps -p "$pid" -o rss= | tr -d ' ')

  measure_case "$port" "c=1, d=64B SET (P=1)"       -t set -c 1   -n 20000  -d 64   -r 100000
  measure_case "$port" "c=1, d=64B GET (P=1)"       -t get -c 1   -n 20000  -d 64   -r 100000
  measure_case "$port" "c=10, d=64B SET (P=1)"      -t set -c 10  -n 50000  -d 64   -r 100000
  measure_case "$port" "c=10, d=64B GET (P=1)"      -t get -c 10  -n 50000  -d 64   -r 100000
  measure_case "$port" "c=50, d=64B SET (P=1)"      -t set -c 50  -n 100000 -d 64   -r 100000
  measure_case "$port" "c=50, d=64B GET (P=1)"      -t get -c 50  -n 100000 -d 64   -r 100000
  measure_case "$port" "c=100, d=64B SET (P=1)"     -t set -c 100 -n 100000 -d 64   -r 100000
  measure_case "$port" "c=100, d=64B GET (P=1)"     -t get -c 100 -n 100000 -d 64   -r 100000
  measure_case "$port" "c=500, d=64B SET (P=1)"     -t set -c 500 -n 100000 -d 64   -r 100000
  measure_case "$port" "c=500, d=64B GET (P=1)"     -t get -c 500 -n 100000 -d 64   -r 100000
  measure_case "$port" "c=50, d=4096B SET (P=1)"    -t set -c 50  -n 40000  -d 4096 -r 20000
  measure_case "$port" "c=50, d=4096B GET (P=1)"    -t get -c 50  -n 40000  -d 4096 -r 20000
  measure_case "$port" "c=50, 4-thr SET (P=1)"      -t set --threads 4 -c 50 -n 100000 -d 64 -r 100000
  measure_case "$port" "c=50, 4-thr GET (P=1)"      -t get --threads 4 -c 50 -n 100000 -d 64 -r 100000
  measure_case "$port" "c=50, P=16 SET (d=64B)"     -t set -c 50  -n 500000 -d 64   -P 16 -r 100000
  measure_case "$port" "c=50, P=16 GET (d=64B)"     -t get -c 50  -n 500000 -d 64   -P 16 -r 100000
  measure_case "$port" "c=150, P=50 SET (d=64B)"    -t set -c 150 -n 1000000 -d 64  -P 50 -r 100000
  measure_case "$port" "c=150, P=50 GET (d=64B)"    -t get -c 150 -n 1000000 -d 64  -P 50 -r 100000

  local rss_after
  rss_after=$(ps -p "$pid" -o rss= | tr -d ' ')
  printf "  RSS Memory (KiB): idle=%s -> after_load=%s\n" "${rss_before:-n/a}" "${rss_after:-n/a}"
}

mkdir -p "$TMP_DIR/redis_ram" "$TMP_DIR/redis_aof" "$TMP_DIR/vdb_ram" "$TMP_DIR/vdb_aof"

{
  echo "Veldis v2.1.0 vs Redis Head-to-Head Reproducible Benchmark"
  echo "Timestamp: $(date -u +%Y-%m-%dT%H:%M:%SZ)"
  echo "Kernel:    $(uname -srm)"
  echo "CPU:       $(lscpu | awk -F: '/Model name/{print $2}' | xargs) ($(nproc) cores)"
  echo "Tooling:   $(redis-benchmark --version)"

  redis-server --bind 127.0.0.1 --port 16390 --dir "$TMP_DIR/redis_ram" --save "" --appendonly no --protected-mode no >/dev/null 2>&1 &
  REDIS_PID=$!
  wait_ready 16390
  run_suite "Redis $(redis-server --version | awk '{print $3}' | tr -d 'v=') (RAM: --appendonly no)" 16390 "$REDIS_PID"
  kill "$REDIS_PID" && wait "$REDIS_PID" 2>/dev/null || true
  REDIS_PID=""

  redis-server --bind 127.0.0.1 --port 16391 --dir "$TMP_DIR/redis_aof" --save "" --appendonly yes --appendfsync everysec --protected-mode no >/dev/null 2>&1 &
  REDIS_AOF_PID=$!
  wait_ready 16391
  run_suite "Redis $(redis-server --version | awk '{print $3}' | tr -d 'v=') (AOF: everysec)" 16391 "$REDIS_AOF_PID"
  kill "$REDIS_AOF_PID" && wait "$REDIS_AOF_PID" 2>/dev/null || true
  REDIS_AOF_PID=""

  "$BIN" --bind 127.0.0.1:16392 --no-studio --data-dir "$TMP_DIR/vdb_ram" --appendonly no >/dev/null 2>&1 &
  VDB_RAM_PID=$!
  wait_ready 16392
  run_suite "Veldis v2.1.0 (RAM: --appendonly no)" 16392 "$VDB_RAM_PID"
  kill "$VDB_RAM_PID" && wait "$VDB_RAM_PID" 2>/dev/null || true
  VDB_RAM_PID=""

  "$BIN" --bind 127.0.0.1:16393 --no-studio --data-dir "$TMP_DIR/vdb_aof" --appendonly yes --appendfsync everysec >/dev/null 2>&1 &
  VDB_AOF_PID=$!
  wait_ready 16393
  run_suite "Veldis v2.1.0 (AOF: everysec)" 16393 "$VDB_AOF_PID"
  kill "$VDB_AOF_PID" && wait "$VDB_AOF_PID" 2>/dev/null || true
  VDB_AOF_PID=""
} | tee "$RESULTS_FILE"
