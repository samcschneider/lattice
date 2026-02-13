#!/bin/bash
# Lattice scaling benchmark: run produce+consume for a given cluster size.
# Usage: ./run_scaling_test.sh <num_pods> [cpu_millicores]
#   e.g. ./run_scaling_test.sh 5 2500
set -euo pipefail

PODS=${1:?Usage: run_scaling_test.sh <num_pods> [cpu_millicores]}
CPU_M=${2:-500}
NAMESPACE="lattice-bench"
PARTITIONS=39
BENCH_IMAGE="europe-west2-docker.pkg.dev/test-cluster-485019/lattice-bench/kafka-bench:latest"
RECORDS=1000000
MEM="2Gi"

echo "=== Scaling test: ${PODS} pods, ${CPU_M}m CPU, ${PARTITIONS} partitions ==="

# 1. Delete existing statefulset and PVCs
echo "Cleaning up..."
kubectl delete statefulset lattice -n "$NAMESPACE" --ignore-not-found 2>/dev/null || true
sleep 5
kubectl delete pvc -l app=lattice-cluster -n "$NAMESPACE" --ignore-not-found 2>/dev/null || true
sleep 3

# 2. Deploy
echo "Deploying ${PODS}-pod cluster (${CPU_M}m CPU each)..."
kubectl apply -f - <<EOF
apiVersion: apps/v1
kind: StatefulSet
metadata:
  name: lattice
  namespace: ${NAMESPACE}
spec:
  serviceName: lattice-headless
  podManagementPolicy: Parallel
  replicas: ${PODS}
  selector:
    matchLabels:
      app: lattice-cluster
  template:
    metadata:
      labels:
        app: lattice-cluster
    spec:
      containers:
        - name: lattice
          image: europe-west2-docker.pkg.dev/test-cluster-485019/lattice-bench/lattice-kafka:latest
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
              value: "${NAMESPACE}"
            - name: LATTICE_PARTITIONS
              value: "${PARTITIONS}"
            - name: LATTICE_EXPECTED_REPLICAS
              value: "${PODS}"
          resources:
            requests:
              cpu: "${CPU_M}m"
              memory: "${MEM}"
            limits:
              cpu: "${CPU_M}m"
              memory: "${MEM}"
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
              port: 9092
            initialDelaySeconds: 10
            periodSeconds: 15
  volumeClaimTemplates:
    - metadata:
        name: data
      spec:
        accessModes: ["ReadWriteOnce"]
        resources:
          requests:
            storage: 2Gi
EOF

# 3. Wait for all pods
echo "Waiting for ${PODS} pods to be ready..."
kubectl rollout status statefulset/lattice -n "$NAMESPACE" --timeout=300s

# 4. Wait for cluster to stabilize (DNS discovery + heartbeats)
echo "Waiting 30s for cluster to stabilize..."
sleep 30

# 5. Check health
echo "Checking cluster health..."
for i in $(seq 0 $((PODS - 1))); do
  DEAD=$(kubectl logs "lattice-${i}" -n "$NAMESPACE" 2>/dev/null | grep -c "marked as DEAD" || true)
  ACCEPTED=$(kubectl logs "lattice-${i}" -n "$NAMESPACE" 2>/dev/null | grep -c "Accepted cluster" || true)
  echo "  lattice-${i}: accepted=${ACCEPTED} dead_events=${DEAD}"
done

# 6. Run produce benchmark
echo ""
echo "--- Produce: ${PODS} pods × ${CPU_M}m ---"
kubectl run "bench-${PODS}p-${CPU_M}m-produce" --rm -i --restart=Never -n "$NAMESPACE" \
  --image="$BENCH_IMAGE" \
  -- produce \
  --bootstrap-servers lattice-cluster:9092 \
  --topic bench \
  --partitions "$PARTITIONS" \
  --record-size 256 \
  --num-records "$RECORDS" \
  --batch-size 16384 \
  --linger-ms 5 \
  --acks 1 \
  --producers 4 \
  2>&1

# 7. Run consume benchmark
echo ""
echo "--- Consume: ${PODS} pods × ${CPU_M}m ---"
kubectl run "bench-${PODS}p-${CPU_M}m-consume" --rm -i --restart=Never -n "$NAMESPACE" \
  --image="$BENCH_IMAGE" \
  -- consume \
  --bootstrap-servers lattice-cluster:9092 \
  --topic bench \
  --partitions "$PARTITIONS" \
  --num-records "$RECORDS" \
  --consumers "$PODS" \
  --duration 60s \
  2>&1

echo ""
echo "=== Done: ${PODS} pods × ${CPU_M}m ==="
