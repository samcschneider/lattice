#!/bin/bash
# 3-node cluster replication test
# Launches 3 lattice-kafka nodes, produces messages to leader partitions,
# waits for replication, and verifies segments exist on followers.
#
# Assignment (6 partitions, RF=2, 3 nodes):
#   p0: leader=0, follower=1
#   p1: leader=1, follower=2
#   p2: leader=2, follower=0
#   p3: leader=0, follower=1
#   p4: leader=1, follower=2
#   p5: leader=2, follower=0

BINARY=./_build/default/bin/lattice_kafka_server.exe
TOPIC=bench
PARTITIONS=6
RF=2

DATA0=/tmp/lattice-cluster-test/node0
DATA1=/tmp/lattice-cluster-test/node1
DATA2=/tmp/lattice-cluster-test/node2

KAFKA_PORT0=19092
KAFKA_PORT1=19093
KAFKA_PORT2=19094
CLUSTER_PORT0=17000
CLUSTER_PORT1=17001
CLUSTER_PORT2=17002

cleanup() {
  echo
  echo "Cleaning up..."
  kill $PID0 $PID1 $PID2 2>/dev/null || true
  wait $PID0 $PID1 $PID2 2>/dev/null || true
  rm -rf /tmp/lattice-cluster-test
}
trap cleanup EXIT

echo "=== 3-Node Cluster Replication Test ==="
echo

# Clean previous data
rm -rf /tmp/lattice-cluster-test
mkdir -p $DATA0 $DATA1 $DATA2

# Peer strings
PEERS0="1:localhost:$CLUSTER_PORT1:$KAFKA_PORT1,2:localhost:$CLUSTER_PORT2:$KAFKA_PORT2"
PEERS1="0:localhost:$CLUSTER_PORT0:$KAFKA_PORT0,2:localhost:$CLUSTER_PORT2:$KAFKA_PORT2"
PEERS2="0:localhost:$CLUSTER_PORT0:$KAFKA_PORT0,1:localhost:$CLUSTER_PORT1:$KAFKA_PORT1"

echo "Starting node 0 (kafka=$KAFKA_PORT0, cluster=$CLUSTER_PORT0)..."
$BINARY --cluster --node-id 0 --host localhost \
  --port $KAFKA_PORT0 --cluster-port $CLUSTER_PORT0 \
  --data-dir $DATA0 --topic $TOPIC --partitions $PARTITIONS \
  --replication-factor $RF --peers "$PEERS0" --domains 1 \
  > /tmp/lattice-cluster-test/node0.log 2>&1 &
PID0=$!

echo "Starting node 1 (kafka=$KAFKA_PORT1, cluster=$CLUSTER_PORT1)..."
$BINARY --cluster --node-id 1 --host localhost \
  --port $KAFKA_PORT1 --cluster-port $CLUSTER_PORT1 \
  --data-dir $DATA1 --topic $TOPIC --partitions $PARTITIONS \
  --replication-factor $RF --peers "$PEERS1" --domains 1 \
  > /tmp/lattice-cluster-test/node1.log 2>&1 &
PID1=$!

echo "Starting node 2 (kafka=$KAFKA_PORT2, cluster=$CLUSTER_PORT2)..."
$BINARY --cluster --node-id 2 --host localhost \
  --port $KAFKA_PORT2 --cluster-port $CLUSTER_PORT2 \
  --data-dir $DATA2 --topic $TOPIC --partitions $PARTITIONS \
  --replication-factor $RF --peers "$PEERS2" --domains 1 \
  > /tmp/lattice-cluster-test/node2.log 2>&1 &
PID2=$!

echo "Waiting for nodes to start (4s)..."
sleep 4

# Check that all processes are still alive
ALL_UP=true
for pid_var in PID0 PID1 PID2; do
  pid=${!pid_var}
  if ! kill -0 $pid 2>/dev/null; then
    echo "FAIL: Node $pid_var (PID $pid) died during startup!"
    ALL_UP=false
  fi
done

if [ "$ALL_UP" = false ]; then
  echo "=== Node 0 log ===" && cat /tmp/lattice-cluster-test/node0.log
  echo "=== Node 1 log ===" && cat /tmp/lattice-cluster-test/node1.log
  echo "=== Node 2 log ===" && cat /tmp/lattice-cluster-test/node2.log
  exit 1
fi
echo "All 3 nodes running."
echo

# Produce 100 messages to partition 0 on node 0 (leader for p0)
# Use a single kcat invocation with newline-delimited messages
echo "=== Producing 100 messages to partition 0 via node 0 (leader) ==="
seq 1 100 | sed 's/^/msg-/' | timeout 10 kcat -b 127.0.0.1:$KAFKA_PORT0 -P -t $TOPIC -p 0 2>&1
PRODUCE_RC=$?
echo "Produce exit code: $PRODUCE_RC"

if [ $PRODUCE_RC -ne 0 ]; then
  echo "Produce failed! Checking logs..."
  echo "=== Node 0 log (last 20) ===" && tail -20 /tmp/lattice-cluster-test/node0.log
  exit 1
fi

echo "Waiting for replication (5s)..."
sleep 5

# Produce 50 messages with explicit acks=all (acks=-1)
echo
echo "=== Producing 50 messages with explicit acks=all ==="
seq 1 50 | sed 's/^/ack-test-/' | timeout 15 kcat -b 127.0.0.1:$KAFKA_PORT0 -P -t $TOPIC -p 0 -X acks=all 2>&1
ACKS_RC=$?
echo "Acks=all produce exit code: $ACKS_RC"

if [ $ACKS_RC -ne 0 ]; then
  echo "Acks=all produce failed! Checking logs..."
  echo "=== Node 0 log (last 20) ===" && tail -20 /tmp/lattice-cluster-test/node0.log
  exit 1
fi

# Verify acks=all messages can be consumed back
echo "Consuming acks=all messages from leader..."
ACKS_MSGS=$(timeout 5 kcat -b 127.0.0.1:$KAFKA_PORT0 -C -t $TOPIC -p 0 -o -50 -c 50 -e 2>/dev/null)
ACKS_COUNT=$(echo "$ACKS_MSGS" | grep -c "ack-test-" || true)
echo "Got $ACKS_COUNT ack-test messages back"

echo
echo "=== Checking segment files ==="
echo

# Show what's in each node's data directory
for node in 0 1 2; do
  eval data_dir=\$DATA$node
  echo "--- Node $node data ---"
  if [ -d "$data_dir" ]; then
    for stream_dir in "$data_dir"/bench-*; do
      if [ -d "$stream_dir" ]; then
        stream_name=$(basename "$stream_dir")
        for seg in "$stream_dir"/seg-*.dat; do
          if [ -f "$seg" ]; then
            seg_size=$(stat -c%s "$seg" 2>/dev/null || echo "?")
            echo "  $stream_name/$(basename $seg)  size=$seg_size"
          fi
        done
      fi
    done
  else
    echo "  (no data directory)"
  fi
  # Also check offset files
  if [ -d "$data_dir/offsets" ]; then
    for meta in "$data_dir/offsets"/*.meta; do
      if [ -f "$meta" ]; then
        echo "  offsets/$(basename $meta)"
      fi
    done
  fi
  echo
done

# Verify: node 0 should have bench-0 segment (leader), node 1 should too (follower)
echo "=== Verification ==="
PASS=0
FAIL=0

check() {
  local desc=$1
  local condition=$2
  if eval "$condition"; then
    echo "  PASS: $desc"
    PASS=$((PASS + 1))
  else
    echo "  FAIL: $desc"
    FAIL=$((FAIL + 1))
  fi
}

check "Node 0 has bench-0 segments (leader)" "ls $DATA0/bench-0/seg-*.dat >/dev/null 2>&1"
check "Node 0 has bench-3 segments (leader)" "ls $DATA0/bench-3/seg-*.dat >/dev/null 2>&1"
check "Node 1 has bench-0 segments (follower)" "ls $DATA1/bench-0/seg-*.dat >/dev/null 2>&1"
check "Node 2 does NOT have bench-0 segments" "! ls $DATA2/bench-0/seg-*.dat >/dev/null 2>&1"

# Verify offsets were tracked on the follower
check "Node 1 has offset metadata for bench-0" "test -f $DATA1/offsets/bench-0.meta"
check "Acks=all produce succeeded" "[ $ACKS_RC -eq 0 ]"
check "Acks=all messages consumable (>=40)" "[ $ACKS_COUNT -ge 40 ]"

echo
echo "=== Consuming from node 0 (leader for p0) — first 5 messages ==="
LEADER_MSGS=$(timeout 3 kcat -b 127.0.0.1:$KAFKA_PORT0 -C -t $TOPIC -p 0 -o beginning -c 5 -e 2>/dev/null)
echo "$LEADER_MSGS"

# Verify data integrity: compare binary segment data between leader and follower
echo
echo "=== Binary segment comparison (leader vs follower) ==="
LEADER_SEG=$DATA0/bench-0/seg-0000000000000000.dat
FOLLOWER_SEG=$DATA1/bench-0/seg-0000000000000000.dat

if [ -f "$LEADER_SEG" ] && [ -f "$FOLLOWER_SEG" ]; then
  # Compare the first 64KB (actual data region — rest is pre-allocated zeros)
  LEADER_HASH=$(dd if=$LEADER_SEG bs=65536 count=1 2>/dev/null | md5sum | cut -d' ' -f1)
  FOLLOWER_HASH=$(dd if=$FOLLOWER_SEG bs=65536 count=1 2>/dev/null | md5sum | cut -d' ' -f1)
  echo "  Leader  first 64KB hash: $LEADER_HASH"
  echo "  Follower first 64KB hash: $FOLLOWER_HASH"
  check "Segment data matches (first 64KB)" "[ '$LEADER_HASH' = '$FOLLOWER_HASH' ]"
else
  echo "  Segments not found for comparison"
  FAIL=$((FAIL + 1))
fi

echo
echo "=== Node logs (last 30 lines each) ==="
for node in 0 1 2; do
  echo "--- Node $node ---"
  tail -30 /tmp/lattice-cluster-test/node$node.log
  echo
done

echo "=== Results: $PASS passed, $FAIL failed ==="
[ $FAIL -eq 0 ] && exit 0 || exit 1
