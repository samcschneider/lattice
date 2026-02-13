#!/bin/bash
# GKE Benchmark Configuration — Lattice vs Kafka

# =============================================================================
# GCP Project Settings
# =============================================================================
PROJECT_ID="${PROJECT_ID:-$(gcloud config get-value project 2>/dev/null)}"
REGION="${REGION:-europe-west2}"
ZONE="${ZONE:-europe-west2-a}"

# =============================================================================
# Cluster Settings
# =============================================================================
CLUSTER_NAME="${CLUSTER_NAME:-lattice-bench}"
NODE_MACHINE_TYPE="${NODE_MACHINE_TYPE:-e2-standard-4}"  # 4 vCPU, 16 GB
NODES_PER_ZONE="${NODES_PER_ZONE:-3}"

# =============================================================================
# Container Registry
# =============================================================================
REGISTRY="${REGISTRY:-${REGION}-docker.pkg.dev/${PROJECT_ID}/lattice-bench}"
LATTICE_IMAGE="${LATTICE_IMAGE:-lattice-kafka}"
BENCH_IMAGE="${BENCH_IMAGE:-kafka-bench}"
IMAGE_TAG="${IMAGE_TAG:-latest}"

# =============================================================================
# Lattice Settings
# =============================================================================
LATTICE_NAMESPACE="${LATTICE_NAMESPACE:-lattice-bench}"
LATTICE_REPLICAS="${LATTICE_REPLICAS:-3}"
LATTICE_PARTITIONS="${LATTICE_PARTITIONS:-6}"
LATTICE_REPLICATION_FACTOR="${LATTICE_REPLICATION_FACTOR:-2}"
LATTICE_TOPIC="${LATTICE_TOPIC:-bench}"

# =============================================================================
# Kafka (Strimzi) Settings
# =============================================================================
KAFKA_NAMESPACE="${KAFKA_NAMESPACE:-kafka-bench}"
KAFKA_REPLICAS="${KAFKA_REPLICAS:-3}"

# =============================================================================
# Benchmark Settings
# =============================================================================
BENCH_NAMESPACE="${BENCH_NAMESPACE:-bench-jobs}"

# =============================================================================
# Derived Values
# =============================================================================
LATTICE_FULL_IMAGE="${REGISTRY}/${LATTICE_IMAGE}:${IMAGE_TAG}"
BENCH_FULL_IMAGE="${REGISTRY}/${BENCH_IMAGE}:${IMAGE_TAG}"

# =============================================================================
# Helper Functions
# =============================================================================
log() {
    echo "[$(date '+%Y-%m-%d %H:%M:%S')] $*"
}

error() {
    echo "[$(date '+%Y-%m-%d %H:%M:%S')] ERROR: $*" >&2
}

wait_for_cluster() {
    log "Waiting for GKE cluster to be ready..."
    while true; do
        STATUS=$(gcloud container clusters describe "$CLUSTER_NAME" --region "$REGION" --format="value(status)" 2>/dev/null)
        if [ "$STATUS" = "RUNNING" ]; then
            log "Cluster is ready"
            break
        fi
        log "Status: $STATUS"
        sleep 15
    done
}

wait_for_pods() {
    local label=$1
    local namespace=$2
    local expected=$3
    local timeout=${4:-300}

    log "Waiting for $expected pods with label $label in $namespace..."
    kubectl wait --for=condition=ready pod -l "$label" -n "$namespace" --timeout="${timeout}s"
}
