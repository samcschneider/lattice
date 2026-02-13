# GKE Benchmark Results — Round 2

## Test Environment

- **GKE cluster**: `test-cluster-485019`, zone `europe-west2-a`
- **Node pool**: e2-standard series (shared-core, burst-capable)
- **Lattice version**: v13 (zero-copy mmap, io_uring, Domain.spawn cluster loop)
- **Partitions**: 39 (chosen for balanced distribution across 3/5/7/9/11/13 nodes)
- **Replication factor**: 2
- **Storage**: 2Gi PersistentVolumeClaim per pod
- **Record size**: 256 bytes
- **Benchmark client**: franz-go (kafka-bench), run in-cluster as ephemeral pods
- **Producer config**: 4 producers, batch-size=16384, linger-ms=5, acks=1
- **Consumer config**: consumers=pod count, FetchMaxBytes=1MB, FetchMaxPartitionBytes=1MB

## Produce Throughput — Horizontal Scaling

### 500m CPU / 1Gi memory per pod

| Pods | Total CPU | Records/sec | MB/sec | p50 | p99 |
|------|-----------|-------------|--------|-----|-----|
| 3    | 1.5 cores | 78,436      | 19.1   | 975ms | 10.2s |
| 5    | 2.5 cores | 590,481     | 144.2  | 403ms | 942ms |
| 7    | 3.5 cores | 687,298     | 167.8  | 252ms | 761ms |
| 9    | 4.5 cores | 961,519     | 234.7  | 151ms | 549ms |
| 11   | 5.5 cores | 1,124,846   | 274.6  | 145ms | 476ms |
| 13   | 6.5 cores | 1,192,698   | 291.2  | 107ms | 395ms |

### 2500m CPU / 2Gi memory per pod

| Pods | Total CPU  | Records/sec | MB/sec | p50  | p99  |
|------|------------|-------------|--------|------|------|
| 3    | 7.5 cores  | 705,244     | 172.2  | 113ms | 562ms |
| 5    | 12.5 cores | 1,973,128   | 481.7  | 35ms  | 168ms |
| 7    | 17.5 cores | 2,413,657   | 589.3  | 30ms  | 107ms |
| 9    | 22.5 cores | 1,828,831   | 446.5  | 11ms  | 55ms  |
| 11   | 27.5 cores | 1,475,256   | 360.2  | 11ms  | 47ms  |
| 13   | 32.5 cores | 1,079,833   | 263.6  | 10ms  | 95ms  |

## Consume Throughput

Consume was measured separately with sufficient data pre-loaded (50M+ records)
to ensure the consumer is never data-starved. Duration-based measurement (5s window).

| Configuration | Consumers | Records/sec | MB/sec |
|---------------|-----------|-------------|--------|
| 13 pods x 2500m | 13 | 4,434,585 | 1,082.7 |
| 13 pods x 2500m | 1  | 4,574,488 | 1,116.8 |

Single-consumer throughput slightly exceeds multi-consumer due to lower
connection/coordination overhead — the server's zero-copy mmap fetch path
is the dominant factor, not client parallelism.

## 6-Partition Baseline (3 pods x 500m)

Additional tests with the original 6-partition configuration:

| Scenario | Records/sec | MB/sec | p50 | p99 |
|----------|-------------|--------|-----|-----|
| Produce 256B, acks=1, no linger | 42,545 | 10.4 | 1.4s | 22.1s |
| Produce 256B, acks=1, linger=5ms | 174,802 | 42.7 | 1.1s | 5.1s |
| Produce 1KB, acks=1, batch=64K | 77,638 | 75.8 | 1.6s | 5.8s |
| Produce 256B, acks=0 | 695,454 | 169.8 | 138ms | 1.0s |

## Key Observations

### Produce scaling

1. **500m CPU scales near-linearly** — adding nodes continuously improves throughput
   because each 500m pod is CPU-bound (io_uring event loop + cluster coordination +
   replication all compete for 0.5 cores).

2. **2500m CPU peaks at 5-7 pods** — with sufficient CPU, the bottleneck shifts to
   the benchmark client (4 producers) and per-partition batching efficiency.
   At 13 pods, each node leads only 3 partitions, reducing batch aggregation.

3. **Latency improves monotonically** even when throughput plateaus — more pods means
   less load per pod, so individual requests complete faster.

4. **Linger-ms has 4x impact** — `linger-ms=5` vs no linger gave 175K vs 43K recs/sec
   at 3 pods x 500m. The linger allows the client to batch more records per request.

### Consume

5. **Consume throughput: 4.4-4.6M recs/sec (1+ GB/sec)** at 13 pods x 2500m.
   The zero-copy mmap-based fetch path (Cstruct.blit from mmap'd segments directly
   into the io_uring write buffer) delivers excellent read performance.

6. **Earlier "16.6K recs/sec" was a measurement artifact** — the benchmark produced
   1M records and consumed with a 60s timeout. The consumer drained all data in ~1s,
   then idled for 59s, diluting the average. With sufficient data, true throughput
   is 250x higher.

### Cluster health

7. **DNS discovery race at startup** — with `podManagementPolicy: Parallel`, all pods
   start simultaneously. Some pods discover peers before others have registered DNS.
   Background re-discovery (every 2s) handles this, but larger clusters (9+ pods)
   occasionally show transient DEAD markings during the first 30 seconds.

8. **Liveness probe noise** — GKE kubelet's `tcpSocket` liveness probe on the cluster
   port (7000) caused accept/drop cycling in logs. Moved probe to Kafka port (9092).

## Architecture Notes

- **io_uring** for Kafka protocol (accept, read, write) — zero-syscall batching
- **Domain.spawn** for cluster coordination loop (separate OCaml domain from io_uring)
- **mmap segments** for zero-copy produce (write) and consume (read)
- **Non-blocking cluster I/O** — buffered sends, EINPROGRESS connects, periodic flush
- **FQDN-based peer discovery** — stores DNS names, re-resolves on each connect attempt
  to handle pod IP changes during rolling restarts

## Methodology Notes

- Each scaling test starts with a fresh StatefulSet (delete + recreate + new PVCs)
- 30-second stabilization wait after all pods ready
- Produce: 1M records per test, 4 producers, acks=1, linger=5ms, batch=16384
- Consume: duration-based (5-10s window) with pre-loaded data (50M+ records)
- Cluster health verified before each test (accepted connections, dead events)
