#!/bin/bash
# Cleanup GKE resources
set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${SCRIPT_DIR}/../config.sh"

# =============================================================================
# Delete Kubernetes Resources
# =============================================================================
delete_k8s_resources() {
    log "Deleting Kubernetes resources..."

    # Delete benchmark jobs
    kubectl delete namespace "$BENCH_NAMESPACE" --ignore-not-found=true 2>/dev/null || true

    # Delete Lattice
    kubectl delete namespace "$LATTICE_NAMESPACE" --ignore-not-found=true 2>/dev/null || true

    # Delete Kafka (Strimzi)
    kubectl delete namespace "$KAFKA_NAMESPACE" --ignore-not-found=true 2>/dev/null || true

    log "Kubernetes resources deleted"
}

# =============================================================================
# Delete GKE Cluster
# =============================================================================
delete_cluster() {
    log "Deleting GKE cluster: $CLUSTER_NAME"

    if ! gcloud container clusters describe "$CLUSTER_NAME" --region "$REGION" &>/dev/null; then
        log "Cluster does not exist"
        return 0
    fi

    gcloud container clusters delete "$CLUSTER_NAME" \
        --region "$REGION" \
        --quiet \
        --async

    log "Cluster deletion initiated (async)"
}

# =============================================================================
# Delete Container Images (Optional)
# =============================================================================
delete_images() {
    local do_delete=${1:-false}

    if [ "$do_delete" = "true" ]; then
        log "Deleting container images..."

        gcloud artifacts docker images delete "${LATTICE_FULL_IMAGE}" \
            --quiet --delete-tags 2>/dev/null || true
        gcloud artifacts docker images delete "${BENCH_FULL_IMAGE}" \
            --quiet --delete-tags 2>/dev/null || true

        log "Images deleted"
    fi
}

# =============================================================================
# Main
# =============================================================================
main() {
    local delete_images_flag=${1:-false}

    log "=== GKE Cleanup ==="
    log "Project: $PROJECT_ID"
    log "Cluster: $CLUSTER_NAME"
    log ""

    read -p "Are you sure you want to delete the cluster? (y/N) " confirm
    if [ "$confirm" != "y" ] && [ "$confirm" != "Y" ]; then
        log "Aborted"
        exit 0
    fi

    delete_k8s_resources
    delete_cluster
    delete_images "$delete_images_flag"

    log ""
    log "=== Cleanup Complete ==="
    log "Note: Cluster deletion is async. Check GCP console for status."
}

# Allow skipping confirmation with --yes flag
if [ "$1" = "--yes" ] || [ "$1" = "-y" ]; then
    SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
    source "${SCRIPT_DIR}/../config.sh"

    log "=== GKE Cleanup (auto-confirmed) ==="
    delete_k8s_resources
    delete_cluster
    delete_images "${2:-false}"
    log "=== Cleanup Complete ==="
else
    main "$@"
fi
