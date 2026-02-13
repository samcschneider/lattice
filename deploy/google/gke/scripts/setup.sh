#!/bin/bash
# Setup GKE cluster and push container images
set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${SCRIPT_DIR}/../config.sh"

PROJECT_ROOT="${SCRIPT_DIR}/../../../.."

# =============================================================================
# Create Artifact Registry Repository
# =============================================================================
create_registry() {
    log "Creating Artifact Registry repository..."

    if gcloud artifacts repositories describe lattice-bench \
        --location="$REGION" --project="$PROJECT_ID" &>/dev/null; then
        log "Repository already exists"
    else
        gcloud artifacts repositories create lattice-bench \
            --repository-format=docker \
            --location="$REGION" \
            --project="$PROJECT_ID"
        log "Repository created"
    fi

    log "Configuring Docker authentication..."
    gcloud auth configure-docker "${REGION}-docker.pkg.dev" --quiet
}

# =============================================================================
# Build and Push Docker Images
# =============================================================================
build_and_push_images() {
    cd "$PROJECT_ROOT"

    # Build lattice-kafka binary (requires OCaml 5.2.0+ox)
    log "Building lattice-kafka binary..."
    eval $(opam env --switch=5.2.0+ox)
    dune build bin/lattice_kafka_server.exe

    # Build lattice-kafka image
    log "Building lattice-kafka Docker image..."
    docker build --no-cache -f deploy/lattice/Dockerfile -t "${LATTICE_IMAGE}:${IMAGE_TAG}" .
    docker tag "${LATTICE_IMAGE}:${IMAGE_TAG}" "${LATTICE_FULL_IMAGE}"
    log "Pushing ${LATTICE_FULL_IMAGE}..."
    docker push "${LATTICE_FULL_IMAGE}"

    # Build kafka-bench image
    log "Building kafka-bench Docker image..."
    docker build --no-cache -f bench/kafka-bench/Dockerfile -t "${BENCH_IMAGE}:${IMAGE_TAG}" bench/kafka-bench/
    docker tag "${BENCH_IMAGE}:${IMAGE_TAG}" "${BENCH_FULL_IMAGE}"
    log "Pushing ${BENCH_FULL_IMAGE}..."
    docker push "${BENCH_FULL_IMAGE}"

    log "Images pushed successfully"
}

# =============================================================================
# Create GKE Cluster
# =============================================================================
create_cluster() {
    log "Creating GKE cluster: $CLUSTER_NAME"

    if gcloud container clusters describe "$CLUSTER_NAME" --region "$REGION" &>/dev/null; then
        log "Cluster already exists"
        return 0
    fi

    gcloud container clusters create "$CLUSTER_NAME" \
        --region "$REGION" \
        --num-nodes "$NODES_PER_ZONE" \
        --machine-type "$NODE_MACHINE_TYPE" \
        --disk-type pd-standard \
        --disk-size 100

    log "Cluster created"
}

# =============================================================================
# Get Cluster Credentials
# =============================================================================
get_credentials() {
    log "Getting cluster credentials..."
    gcloud container clusters get-credentials "$CLUSTER_NAME" --region "$REGION"

    log "Verifying nodes..."
    kubectl get nodes
}

# =============================================================================
# Main
# =============================================================================
main() {
    log "=== GKE Setup ==="
    log "Project: $PROJECT_ID"
    log "Region: $REGION"
    log "Cluster: $CLUSTER_NAME"
    log "Lattice image: ${LATTICE_FULL_IMAGE}"
    log "Bench image: ${BENCH_FULL_IMAGE}"
    log ""

    create_registry
    build_and_push_images
    create_cluster
    wait_for_cluster
    get_credentials

    log ""
    log "=== Setup Complete ==="
    log "Next step: ./scripts/deploy.sh"
}

main "$@"
