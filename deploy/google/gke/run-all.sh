#!/bin/bash
# Full GKE benchmark workflow — Lattice vs Kafka
set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${SCRIPT_DIR}/config.sh"

# =============================================================================
# Usage
# =============================================================================
usage() {
    cat <<EOF
Usage: $0 [OPTIONS] [COMMAND]

Commands:
  all         Run full workflow: setup, deploy, benchmark, cleanup (default)
  setup       Create GKE cluster and push images only
  deploy      Deploy Lattice + Kafka only (use --target to deploy one)
  benchmark   Run benchmarks only (use --mode to select targets)
  cleanup     Delete cluster and resources

Options:
  -h, --help              Show this help message
  -n, --no-cleanup        Don't cleanup after benchmark
  --replicas N            Lattice replicas (default: 3)
  --kafka-replicas N      Kafka replicas (default: 3)
  --partitions N          Topic partitions (default: 6)
  --target TARGET         Deploy target: all, lattice, kafka (default: all)
  --mode MODE             Benchmark mode: both, lattice, kafka, quick (default: both)

Examples:
  $0                                    # Full workflow (3 nodes each, all benchmarks)
  $0 --replicas 5 --no-cleanup         # 5-node Lattice, keep cluster
  $0 --replicas 7 --kafka-replicas 7   # 7-node comparison
  $0 benchmark --mode quick            # Quick smoke test only
  $0 deploy --target lattice           # Deploy only Lattice
  $0 cleanup                           # Tear down everything

EOF
    exit 0
}

# =============================================================================
# Parse Arguments
# =============================================================================
COMMAND="all"
NO_CLEANUP=false
DEPLOY_TARGET="all"
BENCH_MODE="both"

while [[ $# -gt 0 ]]; do
    case $1 in
        -h|--help)
            usage
            ;;
        -n|--no-cleanup)
            NO_CLEANUP=true
            shift
            ;;
        --replicas)
            export LATTICE_REPLICAS="$2"
            shift 2
            ;;
        --kafka-replicas)
            export KAFKA_REPLICAS="$2"
            shift 2
            ;;
        --partitions)
            export LATTICE_PARTITIONS="$2"
            shift 2
            ;;
        --target)
            DEPLOY_TARGET="$2"
            shift 2
            ;;
        --mode)
            BENCH_MODE="$2"
            shift 2
            ;;
        all|setup|deploy|benchmark|cleanup)
            COMMAND="$1"
            shift
            ;;
        *)
            error "Unknown option: $1"
            usage
            ;;
    esac
done

# =============================================================================
# Commands
# =============================================================================
do_setup() {
    "${SCRIPT_DIR}/scripts/setup.sh"
}

do_deploy() {
    "${SCRIPT_DIR}/scripts/deploy.sh" "$DEPLOY_TARGET"
}

do_benchmark() {
    "${SCRIPT_DIR}/scripts/benchmark.sh" "$BENCH_MODE"
}

do_cleanup() {
    "${SCRIPT_DIR}/scripts/cleanup.sh" --yes
}

# =============================================================================
# Main
# =============================================================================
main() {
    log "=============================================="
    log "  Lattice vs Kafka — GKE Benchmark"
    log "=============================================="
    log ""
    log "Command:          $COMMAND"
    log "Lattice replicas: $LATTICE_REPLICAS"
    log "Kafka replicas:   $KAFKA_REPLICAS"
    log "Partitions:       $LATTICE_PARTITIONS"
    log "Deploy target:    $DEPLOY_TARGET"
    log "Bench mode:       $BENCH_MODE"
    log "Cleanup:          $([ "$NO_CLEANUP" = true ] && echo "disabled" || echo "enabled")"
    log ""

    case $COMMAND in
        all)
            do_setup
            do_deploy
            do_benchmark
            if [ "$NO_CLEANUP" = false ]; then
                do_cleanup
            else
                log "Skipping cleanup (--no-cleanup specified)"
                log "Run './scripts/cleanup.sh' to delete the cluster later"
            fi
            ;;
        setup)
            do_setup
            ;;
        deploy)
            do_deploy
            ;;
        benchmark)
            do_benchmark
            ;;
        cleanup)
            do_cleanup
            ;;
        *)
            error "Unknown command: $COMMAND"
            usage
            ;;
    esac

    log ""
    log "=============================================="
    log "  Complete!"
    log "=============================================="
}

main
