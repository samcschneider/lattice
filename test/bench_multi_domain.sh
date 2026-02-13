#!/bin/bash
# bench_multi_domain.sh — benchmark Lattice Kafka server with varying domain counts.
#
# Runs kafka-bench produce against a standalone server with domains=1,2,4
# and prints a comparison table.
#
# Prerequisites:
#   - dune build (server binary)
#   - bench/kafka-bench/kafka-bench (pre-built Go binary)

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
ROOT_DIR="$(dirname "$SCRIPT_DIR")"
SERVER_BIN="$ROOT_DIR/_build/default/bin/lattice_kafka_server.exe"
BENCH_BIN="$ROOT_DIR/bench/kafka-bench/kafka-bench"
PORT=19092
DATA_DIR="/tmp/lattice-bench-multi-domain"
RESULTS_DIR="/tmp/lattice-bench-results"
TOPIC="bench"
PARTITIONS=6
RECORD_SIZE=256
NUM_RECORDS=500000
ACKS=1
PRODUCERS=8
DOMAIN_COUNTS="${DOMAIN_COUNTS:-1 2 4}"

# Build server
echo "Building server..."
(cd "$ROOT_DIR" && opam exec -- dune build bin/lattice_kafka_server.exe 2>&1)

if [ ! -f "$SERVER_BIN" ]; then
  echo "ERROR: Server binary not found at $SERVER_BIN"
  exit 1
fi
if [ ! -f "$BENCH_BIN" ]; then
  echo "ERROR: Bench binary not found at $BENCH_BIN"
  exit 1
fi

rm -rf "$RESULTS_DIR"
mkdir -p "$RESULTS_DIR"

cleanup() {
  if [ -n "${SERVER_PID:-}" ] && kill -0 "$SERVER_PID" 2>/dev/null; then
    kill "$SERVER_PID" 2>/dev/null || true
    wait "$SERVER_PID" 2>/dev/null || true
  fi
  rm -rf "$DATA_DIR"
}
trap cleanup EXIT

for DOMAINS in $DOMAIN_COUNTS; do
  echo ""
  echo "=========================================="
  echo " Benchmark: domains=$DOMAINS"
  echo "=========================================="

  # Clean data dir
  rm -rf "$DATA_DIR"
  mkdir -p "$DATA_DIR"

  # Start server
  "$SERVER_BIN" \
    --port "$PORT" \
    --data-dir "$DATA_DIR" \
    --topic "$TOPIC" \
    --partitions "$PARTITIONS" \
    --domains "$DOMAINS" &
  SERVER_PID=$!

  # Wait for server to be ready
  echo "Waiting for server (pid=$SERVER_PID) on port $PORT..."
  for i in $(seq 1 30); do
    if nc -z localhost "$PORT" 2>/dev/null; then
      break
    fi
    sleep 0.2
  done

  if ! nc -z localhost "$PORT" 2>/dev/null; then
    echo "ERROR: Server failed to start within 6 seconds"
    kill "$SERVER_PID" 2>/dev/null || true
    echo "{}" > "$RESULTS_DIR/domains-$DOMAINS.json"
    continue
  fi
  echo "Server ready."

  # Run benchmark
  echo "Running: $PRODUCERS producers, $NUM_RECORDS records, ${RECORD_SIZE}B, acks=$ACKS, $PARTITIONS partitions"
  OUTPUT=$("$BENCH_BIN" produce \
    --bootstrap-servers "localhost:$PORT" \
    --topic "$TOPIC" \
    --partitions "$PARTITIONS" \
    --record-size "$RECORD_SIZE" \
    --num-records "$NUM_RECORDS" \
    --acks "$ACKS" \
    --producers "$PRODUCERS" 2>&1) || true

  echo "$OUTPUT"

  # Extract JSON from last line and save to file
  JSON_LINE=$(echo "$OUTPUT" | grep '^{' | tail -1 || true)
  if [ -n "$JSON_LINE" ]; then
    echo "$JSON_LINE" > "$RESULTS_DIR/domains-$DOMAINS.json"
  else
    echo "{}" > "$RESULTS_DIR/domains-$DOMAINS.json"
  fi

  # Stop server
  kill "$SERVER_PID" 2>/dev/null || true
  wait "$SERVER_PID" 2>/dev/null || true
  unset SERVER_PID

  # Brief pause for port release
  sleep 1
done

# Print comparison table
echo ""
echo "=========================================="
echo " Multi-Domain Benchmark Results"
echo "=========================================="
printf "%-8s  %12s  %10s  %12s  %12s\n" "Domains" "Records/sec" "MB/sec" "p50 (us)" "p99 (us)"
printf "%-8s  %12s  %10s  %12s  %12s\n" "-------" "-----------" "------" "--------" "--------"

for DOMAINS in $DOMAIN_COUNTS; do
  JSON_FILE="$RESULTS_DIR/domains-$DOMAINS.json"
  if [ ! -f "$JSON_FILE" ] || [ "$(cat "$JSON_FILE")" = "{}" ]; then
    printf "%-8s  %12s  %10s  %12s  %12s\n" "$DOMAINS" "FAILED" "-" "-" "-"
  else
    RPS=$(python3 -c "import json; d=json.load(open('$JSON_FILE')); print(f'{d[\"records_per_sec\"]:.0f}')" 2>/dev/null || echo "?")
    MBPS=$(python3 -c "import json; d=json.load(open('$JSON_FILE')); print(f'{d[\"mb_per_sec\"]:.1f}')" 2>/dev/null || echo "?")
    P50=$(python3 -c "import json; d=json.load(open('$JSON_FILE')); print(f'{d[\"latency_p50_us\"]:.0f}')" 2>/dev/null || echo "?")
    P99=$(python3 -c "import json; d=json.load(open('$JSON_FILE')); print(f'{d[\"latency_p99_us\"]:.0f}')" 2>/dev/null || echo "?")
    printf "%-8s  %12s  %10s  %12s  %12s\n" "$DOMAINS" "$RPS" "$MBPS" "$P50" "$P99"
  fi
done

rm -rf "$RESULTS_DIR"
echo ""
echo "Done."
