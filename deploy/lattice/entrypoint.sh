#!/bin/sh
set -eu

NODE_ID="${POD_NAME##*-}"
HOST="${POD_NAME}.lattice-headless.${LATTICE_NAMESPACE}.svc.cluster.local"

TOPIC="${LATTICE_TOPIC:-bench}"
PARTITIONS="${LATTICE_PARTITIONS:-6}"
REPLICATION="${LATTICE_REPLICATION_FACTOR:-2}"

exec /usr/local/bin/lattice-kafka \
  --cluster --port 9092 --cluster-port 7000 --data-dir /data \
  --topic "$TOPIC" --partitions "$PARTITIONS" --replication-factor "$REPLICATION" \
  --node-id "$NODE_ID" --host "$HOST" \
  --discovery-mode dns --service-name "$LATTICE_SERVICE_NAME" \
  --namespace "$LATTICE_NAMESPACE" --expected-replicas "$LATTICE_EXPECTED_REPLICAS" \
  --domains "${LATTICE_DOMAINS:-2}"
