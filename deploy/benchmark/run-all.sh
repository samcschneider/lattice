#!/usr/bin/env bash
#
# Run the full benchmark matrix across Lattice, Kafka, and Redpanda.
# Assumes all three systems are deployed and the bench-jobs namespace exists.
#
# Usage: ./run-all.sh [--dry-run]
set -euo pipefail

DRY_RUN="${1:-}"
RESULTS_DIR="results/$(date +%Y%m%d-%H%M%S)"
mkdir -p "$RESULTS_DIR"

# Bootstrap server addresses
declare -A BOOTSTRAP=(
  [lattice]="lattice-0.lattice-headless.lattice-bench.svc:9092"
  [kafka]="kafka-kafka-bootstrap.kafka-bench.svc:9092"
  [redpanda]="redpanda-0.redpanda.redpanda-bench.svc:9092"
)

# Ensure bench-jobs namespace exists
kubectl get namespace bench-jobs >/dev/null 2>&1 || kubectl create namespace bench-jobs

apply_job() {
  local tmpl="$1"; shift
  local job_yaml
  job_yaml=$(cat "$tmpl")
  for kv in "$@"; do
    local key="${kv%%=*}" val="${kv#*=}"
    job_yaml="${job_yaml//\$\{$key\}/$val}"
  done
  if [[ "$DRY_RUN" == "--dry-run" ]]; then
    echo "--- DRY RUN ---"
    echo "$job_yaml"
    echo "---"
  else
    echo "$job_yaml" | kubectl apply -f -
  fi
}

wait_for_job() {
  local job_name="$1" namespace="${2:-bench-jobs}"
  echo "Waiting for $job_name..."
  kubectl wait --for=condition=complete "job/$job_name" -n "$namespace" --timeout=600s
}

collect_result() {
  local job_name="$1" output_file="$2" namespace="${3:-bench-jobs}"
  local pod
  pod=$(kubectl get pods -n "$namespace" -l "job-name=$job_name" -o jsonpath='{.items[0].metadata.name}')
  kubectl logs -n "$namespace" "$pod" | tail -1 > "$output_file"
  echo "Result saved to $output_file"
}

run_produce_scenario() {
  local target="$1" scenario="$2" records="$3" record_size="$4" \
        batch_size="$5" acks="$6" producers="$7" partitions="$8" linger_ms="$9"

  local job_name="produce-${target}-${scenario}"

  # Delete old job if exists
  kubectl delete job "$job_name" -n bench-jobs --ignore-not-found=true

  apply_job deploy/benchmark/produce-job.yaml.tmpl \
    "TARGET=$target" "BOOTSTRAP=${BOOTSTRAP[$target]}" "SCENARIO=$scenario" \
    "RECORDS=$records" "RECORD_SIZE=$record_size" "BATCH_SIZE=$batch_size" \
    "ACKS=$acks" "PRODUCERS=$producers" "PARTITIONS=$partitions" "LINGER_MS=$linger_ms"

  if [[ "$DRY_RUN" != "--dry-run" ]]; then
    wait_for_job "$job_name"
    collect_result "$job_name" "$RESULTS_DIR/${job_name}.json"
  fi
}

run_consume_scenario() {
  local target="$1" duration="$2" partitions="$3"
  local job_name="consume-${target}"

  kubectl delete job "$job_name" -n bench-jobs --ignore-not-found=true

  apply_job deploy/benchmark/consume-job.yaml.tmpl \
    "TARGET=$target" "BOOTSTRAP=${BOOTSTRAP[$target]}" \
    "DURATION=$duration" "PARTITIONS=$partitions"

  if [[ "$DRY_RUN" != "--dry-run" ]]; then
    wait_for_job "$job_name"
    collect_result "$job_name" "$RESULTS_DIR/${job_name}.json"
  fi
}

echo "=== Benchmark Matrix ==="
echo "Results directory: $RESULTS_DIR"
echo

# Run each scenario 3 times, across all targets
for run in 1 2 3; do
  echo "--- Run $run/3 ---"

  for target in lattice kafka redpanda; do
    echo "Target: $target"

    # Scenario 1: Unbatched single-producer (per-record latency)
    run_produce_scenario "$target" "unbatched-r$run" \
      100000 256 1 1 1 6 0

    # Scenario 2: Batched throughput
    run_produce_scenario "$target" "batched-r$run" \
      1000000 1024 16384 1 1 6 0

    # Scenario 3: Replicated durability
    run_produce_scenario "$target" "replicated-r$run" \
      100000 256 16384 -1 1 6 0

    # Scenario 4: Multi-producer scale
    run_produce_scenario "$target" "multi-r$run" \
      1000000 256 16384 1 8 24 0

    # Scenario 5: Consumer throughput (produce first, then consume)
    run_produce_scenario "$target" "prefill-r$run" \
      10000000 256 16384 1 4 6 0
    run_consume_scenario "$target" "30s" 6

    # Scenario 6: Simultaneous produce + consume (produce in background)
    run_produce_scenario "$target" "mixed-r$run" \
      1000000 256 16384 1 4 24 0
  done
done

echo
echo "=== Benchmark complete ==="
echo "Results in: $RESULTS_DIR"
