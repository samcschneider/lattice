#!/bin/bash
# Deploy Lattice cluster and Kafka (Strimzi) cluster to GKE
set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${SCRIPT_DIR}/../config.sh"

MANIFESTS_DIR="${SCRIPT_DIR}/../manifests"

# =============================================================================
# Generate Lattice Manifests
# =============================================================================
generate_lattice_manifests() {
    log "Generating Lattice manifests (${LATTICE_REPLICAS} replicas)..."

    cat > "${MANIFESTS_DIR}/lattice-namespace.yaml" <<EOF
apiVersion: v1
kind: Namespace
metadata:
  name: ${LATTICE_NAMESPACE}
EOF

    cat > "${MANIFESTS_DIR}/lattice-services.yaml" <<EOF
apiVersion: v1
kind: Service
metadata:
  name: lattice-headless
  namespace: ${LATTICE_NAMESPACE}
  labels:
    app: lattice-cluster
spec:
  clusterIP: None
  selector:
    app: lattice-cluster
  ports:
    - name: kafka
      port: 9092
      targetPort: 9092
    - name: cluster
      port: 7000
      targetPort: 7000
  publishNotReadyAddresses: true
---
apiVersion: v1
kind: Service
metadata:
  name: lattice-cluster
  namespace: ${LATTICE_NAMESPACE}
  labels:
    app: lattice-cluster
spec:
  type: ClusterIP
  selector:
    app: lattice-cluster
  ports:
    - name: kafka
      port: 9092
      targetPort: 9092
EOF

    cat > "${MANIFESTS_DIR}/lattice-statefulset.yaml" <<EOF
apiVersion: apps/v1
kind: StatefulSet
metadata:
  name: lattice
  namespace: ${LATTICE_NAMESPACE}
spec:
  serviceName: lattice-headless
  podManagementPolicy: Parallel
  replicas: ${LATTICE_REPLICAS}
  selector:
    matchLabels:
      app: lattice-cluster
  template:
    metadata:
      labels:
        app: lattice-cluster
    spec:
      terminationGracePeriodSeconds: 10
      containers:
        - name: lattice
          image: ${LATTICE_FULL_IMAGE}
          imagePullPolicy: Always
          ports:
            - containerPort: 9092
              name: kafka
            - containerPort: 7000
              name: cluster
          env:
            - name: POD_NAME
              valueFrom:
                fieldRef:
                  fieldPath: metadata.name
            - name: LATTICE_SERVICE_NAME
              value: "lattice-headless"
            - name: LATTICE_NAMESPACE
              value: "${LATTICE_NAMESPACE}"
            - name: LATTICE_EXPECTED_REPLICAS
              value: "${LATTICE_REPLICAS}"
            - name: LATTICE_PARTITIONS
              value: "${LATTICE_PARTITIONS}"
            - name: LATTICE_REPLICATION_FACTOR
              value: "${LATTICE_REPLICATION_FACTOR}"
            - name: LATTICE_TOPIC
              value: "${LATTICE_TOPIC}"
          resources:
            requests:
              cpu: "500m"
              memory: "2Gi"
            limits:
              # No CPU limit — io_uring needs burst capacity
              memory: "4Gi"
          volumeMounts:
            - name: data
              mountPath: /data
          readinessProbe:
            tcpSocket:
              port: 9092
            initialDelaySeconds: 5
            periodSeconds: 10
          livenessProbe:
            tcpSocket:
              port: 7000
            initialDelaySeconds: 10
            periodSeconds: 15
      volumes:
        - name: data
          emptyDir:
            sizeLimit: 50Gi
EOF

    log "Lattice manifests generated"
}

# =============================================================================
# Generate Kafka (Strimzi) Manifests
# =============================================================================
generate_kafka_manifests() {
    log "Generating Kafka manifests (${KAFKA_REPLICAS} replicas)..."

    cat > "${MANIFESTS_DIR}/kafka-namespace.yaml" <<EOF
apiVersion: v1
kind: Namespace
metadata:
  name: ${KAFKA_NAMESPACE}
EOF

    cat > "${MANIFESTS_DIR}/kafka-cluster.yaml" <<EOF
apiVersion: kafka.strimzi.io/v1
kind: KafkaNodePool
metadata:
  name: dual-role
  namespace: ${KAFKA_NAMESPACE}
  labels:
    strimzi.io/cluster: kafka
spec:
  replicas: ${KAFKA_REPLICAS}
  roles:
    - controller
    - broker
  storage:
    type: persistent-claim
    size: 100Gi
    deleteClaim: true
  resources:
    requests:
      cpu: "500m"
      memory: "2Gi"
    limits:
      memory: "4Gi"
  jvmOptions:
    -Xms: "2048m"
    -Xmx: "2048m"
---
apiVersion: kafka.strimzi.io/v1
kind: Kafka
metadata:
  name: kafka
  namespace: ${KAFKA_NAMESPACE}
  annotations:
    strimzi.io/kraft: enabled
    strimzi.io/node-pools: enabled
spec:
  kafka:
    version: 4.1.1
    listeners:
      - name: plain
        port: 9092
        type: internal
        tls: false
    config:
      offsets.topic.replication.factor: 3
      transaction.state.log.replication.factor: 3
      transaction.state.log.min.isr: 2
      default.replication.factor: 3
      min.insync.replicas: 2
      num.partitions: ${LATTICE_PARTITIONS}
      log.retention.hours: 1
      log.segment.bytes: 1073741824
    template:
      pod:
        affinity:
          podAntiAffinity:
            preferredDuringSchedulingIgnoredDuringExecution:
              - weight: 100
                podAffinityTerm:
                  labelSelector:
                    matchLabels:
                      strimzi.io/name: kafka-kafka
                  topologyKey: kubernetes.io/hostname
  entityOperator:
    topicOperator: {}
---
apiVersion: kafka.strimzi.io/v1
kind: KafkaTopic
metadata:
  name: bench
  namespace: ${KAFKA_NAMESPACE}
  labels:
    strimzi.io/cluster: kafka
spec:
  partitions: ${LATTICE_PARTITIONS}
  replicas: 3
  config:
    retention.ms: 3600000
EOF

    log "Kafka manifests generated"
}

# =============================================================================
# Generate Benchmark Manifests
# =============================================================================
generate_bench_manifests() {
    log "Generating benchmark manifests..."

    cat > "${MANIFESTS_DIR}/bench-namespace.yaml" <<EOF
apiVersion: v1
kind: Namespace
metadata:
  name: ${BENCH_NAMESPACE}
EOF

    log "Benchmark namespace manifest generated"
}

# =============================================================================
# Deploy Lattice
# =============================================================================
deploy_lattice() {
    log "Deploying Lattice cluster..."

    kubectl apply -f "${MANIFESTS_DIR}/lattice-namespace.yaml"
    kubectl apply -f "${MANIFESTS_DIR}/lattice-services.yaml"
    kubectl apply -f "${MANIFESTS_DIR}/lattice-statefulset.yaml"

    log "Waiting for Lattice pods..."
    kubectl -n "$LATTICE_NAMESPACE" rollout status statefulset/lattice --timeout=300s

    log "Lattice pods:"
    kubectl -n "$LATTICE_NAMESPACE" get pods -l app=lattice-cluster
}

# =============================================================================
# Deploy Kafka (Strimzi)
# =============================================================================
deploy_kafka() {
    log "Installing Strimzi operator..."

    # Install Strimzi CRDs + operator into kafka namespace
    kubectl apply -f "https://strimzi.io/install/latest?namespace=${KAFKA_NAMESPACE}" -n "${KAFKA_NAMESPACE}" 2>/dev/null || \
        kubectl create namespace "${KAFKA_NAMESPACE}" && \
        kubectl apply -f "https://strimzi.io/install/latest?namespace=${KAFKA_NAMESPACE}" -n "${KAFKA_NAMESPACE}"

    log "Waiting for Strimzi operator..."
    kubectl -n "${KAFKA_NAMESPACE}" rollout status deployment/strimzi-cluster-operator --timeout=120s

    log "Deploying Kafka cluster..."
    kubectl apply -f "${MANIFESTS_DIR}/kafka-cluster.yaml"

    log "Waiting for Kafka cluster (this may take a few minutes)..."
    kubectl -n "${KAFKA_NAMESPACE}" wait kafka/kafka --for=condition=Ready --timeout=600s

    log "Kafka pods:"
    kubectl -n "${KAFKA_NAMESPACE}" get pods
}

# =============================================================================
# Deploy Benchmark Namespace
# =============================================================================
deploy_bench() {
    kubectl apply -f "${MANIFESTS_DIR}/bench-namespace.yaml"
}

# =============================================================================
# Main
# =============================================================================
main() {
    local target=${1:-"all"}

    log "=== Deploying to GKE ==="
    log "Lattice: ${LATTICE_REPLICAS} replicas"
    log "Kafka: ${KAFKA_REPLICAS} replicas"
    log ""

    generate_lattice_manifests
    generate_kafka_manifests
    generate_bench_manifests

    case $target in
        all)
            deploy_lattice
            deploy_kafka
            deploy_bench
            ;;
        lattice)
            deploy_lattice
            deploy_bench
            ;;
        kafka)
            deploy_kafka
            deploy_bench
            ;;
        *)
            error "Unknown target: $target (use: all, lattice, kafka)"
            exit 1
            ;;
    esac

    log ""
    log "=== Deployment Complete ==="
    log ""
    log "Lattice bootstrap: lattice-0.lattice-headless.${LATTICE_NAMESPACE}.svc:9092"
    log "Kafka bootstrap:   kafka-kafka-bootstrap.${KAFKA_NAMESPACE}.svc:9092"
    log ""
    log "Next step: ./scripts/benchmark.sh"
}

main "$@"
