#!/bin/bash
# Run kafka-bench benchmarks against Lattice and/or Kafka on GKE
set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${SCRIPT_DIR}/../config.sh"

RESULTS_DIR="${SCRIPT_DIR}/../results/$(date +%Y%m%d-%H%M%S)"

# Bootstrap addresses
LATTICE_BOOTSTRAP="lattice-0.lattice-headless.${LATTICE_NAMESPACE}.svc:9092"
KAFKA_BOOTSTRAP="kafka-kafka-bootstrap.${KAFKA_NAMESPACE}.svc:9092"

# =============================================================================
# Run a produce benchmark job
# =============================================================================
run_produce() {
    local target=$1 bootstrap=$2 scenario=$3
    local records=$4 record_size=$5 batch_size=$6
    local acks=$7 producers=$8 partitions=$9 linger_ms=${10}

    local job_name="produce-${target}-${scenario}"

    kubectl delete job "$job_name" -n "$BENCH_NAMESPACE" --ignore-not-found=true 2>/dev/null

    log "  [produce] ${target}/${scenario}: ${records} records, ${record_size}B, batch=${batch_size}, acks=${acks}, producers=${producers}"

    cat <<EOF | kubectl apply -f -
apiVersion: batch/v1
kind: Job
metadata:
  name: ${job_name}
  namespace: ${BENCH_NAMESPACE}
spec:
  backoffLimit: 1
  ttlSecondsAfterFinished: 3600
  template:
    spec:
      restartPolicy: Never
      containers:
        - name: bench
          image: ${BENCH_FULL_IMAGE}
          args:
            - produce
            - "--bootstrap-servers"
            - "${bootstrap}"
            - "--topic"
            - "bench"
            - "--partitions"
            - "${partitions}"
            - "--record-size"
            - "${record_size}"
            - "--num-records"
            - "${records}"
            - "--batch-size"
            - "${batch_size}"
            - "--linger-ms"
            - "${linger_ms}"
            - "--acks"
            - "${acks}"
            - "--producers"
            - "${producers}"
          resources:
            requests:
              cpu: "2"
              memory: "2Gi"
            limits:
              memory: "2Gi"
EOF

    kubectl wait --for=condition=complete "job/${job_name}" -n "$BENCH_NAMESPACE" --timeout=1800s
    collect_job_result "$job_name" "${target}-${scenario}"
}

# =============================================================================
# Run a consume benchmark job
# =============================================================================
run_consume() {
    local target=$1 bootstrap=$2 duration=$3 partitions=$4
    local num_records=${5:-0} consumers=${6:-1}

    local job_name="consume-${target}"

    kubectl delete job "$job_name" -n "$BENCH_NAMESPACE" --ignore-not-found=true 2>/dev/null

    log "  [consume] ${target}: duration=${duration}, partitions=${partitions}, num-records=${num_records}, consumers=${consumers}"

    cat <<EOF | kubectl apply -f -
apiVersion: batch/v1
kind: Job
metadata:
  name: ${job_name}
  namespace: ${BENCH_NAMESPACE}
spec:
  backoffLimit: 1
  ttlSecondsAfterFinished: 3600
  template:
    spec:
      restartPolicy: Never
      containers:
        - name: bench
          image: ${BENCH_FULL_IMAGE}
          args:
            - consume
            - "--bootstrap-servers"
            - "${bootstrap}"
            - "--topic"
            - "bench"
            - "--partitions"
            - "${partitions}"
            - "--duration"
            - "${duration}"
            - "--num-records"
            - "${num_records}"
            - "--consumers"
            - "${consumers}"
          resources:
            requests:
              cpu: "2"
              memory: "2Gi"
            limits:
              memory: "2Gi"
EOF

    kubectl wait --for=condition=complete "job/${job_name}" -n "$BENCH_NAMESPACE" --timeout=1800s
    collect_job_result "$job_name" "${target}-consume"
}

# =============================================================================
# Collect job result
# =============================================================================
collect_job_result() {
    local job_name=$1 label=$2

    local pod
    pod=$(kubectl get pods -n "$BENCH_NAMESPACE" -l "job-name=$job_name" \
        -o jsonpath='{.items[0].metadata.name}' 2>/dev/null || true)

    if [ -n "$pod" ]; then
        kubectl logs -n "$BENCH_NAMESPACE" "$pod" | tail -1 > "${RESULTS_DIR}/${label}.json"
        log "  -> saved ${label}.json"
    else
        error "No pod found for job $job_name"
    fi
}

# =============================================================================
# Run full benchmark matrix for one target
# =============================================================================
run_matrix() {
    local target=$1 bootstrap=$2 run=$3
    local p=${LATTICE_PARTITIONS}

    log "--- ${target} (run ${run}) ---"

    # Scenario 1: Unbatched single-producer (per-record latency)
    run_produce "$target" "$bootstrap" "unbatched-r${run}" \
        100000 256 1 1 1 "$p" 0

    # Scenario 2: Batched throughput
    run_produce "$target" "$bootstrap" "batched-r${run}" \
        1000000 1024 16384 1 1 "$p" 0

    # Scenario 3: Replicated durability (acks=-1)
    run_produce "$target" "$bootstrap" "replicated-r${run}" \
        100000 256 16384 -1 1 "$p" 0

    # Scenario 4: Multi-producer scale
    run_produce "$target" "$bootstrap" "multi-r${run}" \
        1000000 256 16384 1 8 24 0

    # Scenario 5: Consumer throughput (prefill then consume)
    run_produce "$target" "$bootstrap" "prefill-r${run}" \
        1000000 256 16384 1 4 "$p" 0
    run_consume "$target" "$bootstrap" "60s" "$p" 1000000 3

    # Scenario 6: Simultaneous produce + consume
    run_produce "$target" "$bootstrap" "mixed-r${run}" \
        1000000 256 16384 1 4 24 0
}

# =============================================================================
# Quick smoke test (single scenario, fewer records)
# =============================================================================
run_quick() {
    local target=$1 bootstrap=$2

    log "--- Quick smoke test: ${target} ---"

    run_produce "$target" "$bootstrap" "quick" \
        100000 256 16384 1 2 "${LATTICE_PARTITIONS}" 0

    run_consume "$target" "$bootstrap" "30s" "${LATTICE_PARTITIONS}" 100000 2
}

# =============================================================================
# Merge results
# =============================================================================
merge_results() {
    log "Merging results..."
    echo "[" > "${RESULTS_DIR}/all-results.json"
    local first=true
    for f in "${RESULTS_DIR}"/*.json; do
        [[ "$(basename "$f")" == "all-results.json" ]] && continue
        if $first; then first=false; else echo "," >> "${RESULTS_DIR}/all-results.json"; fi
        cat "$f" >> "${RESULTS_DIR}/all-results.json"
    done
    echo "]" >> "${RESULTS_DIR}/all-results.json"
    log "Combined results: ${RESULTS_DIR}/all-results.json"
}

# =============================================================================
# Main
# =============================================================================
main() {
    local mode=${1:-"both"}  # both, lattice, kafka, quick

    mkdir -p "$RESULTS_DIR"
    kubectl get namespace "$BENCH_NAMESPACE" >/dev/null 2>&1 || kubectl create namespace "$BENCH_NAMESPACE"

    log "=== Benchmark ==="
    log "Mode: $mode"
    log "Results: $RESULTS_DIR"
    log ""

    case $mode in
        both)
            for run in 1 2 3; do
                run_matrix "lattice" "$LATTICE_BOOTSTRAP" "$run"
                run_matrix "kafka" "$KAFKA_BOOTSTRAP" "$run"
            done
            ;;
        lattice)
            for run in 1 2 3; do
                run_matrix "lattice" "$LATTICE_BOOTSTRAP" "$run"
            done
            ;;
        kafka)
            for run in 1 2 3; do
                run_matrix "kafka" "$KAFKA_BOOTSTRAP" "$run"
            done
            ;;
        quick)
            run_quick "lattice" "$LATTICE_BOOTSTRAP"
            run_quick "kafka" "$KAFKA_BOOTSTRAP"
            ;;
        quick-lattice)
            run_quick "lattice" "$LATTICE_BOOTSTRAP"
            ;;
        quick-kafka)
            run_quick "kafka" "$KAFKA_BOOTSTRAP"
            ;;
        *)
            error "Unknown mode: $mode (use: both, lattice, kafka, quick, quick-lattice, quick-kafka)"
            exit 1
            ;;
    esac

    merge_results

    log ""
    log "=== Benchmark Complete ==="
    log "Results: $RESULTS_DIR"
}

main "$@"
