# GKE Cluster Benchmark Results — Lattice vs Kafka 4.1.1

First distributed benchmark comparing Lattice and Apache Kafka running on identical GKE hardware with the same Go benchmark client (franz-go).

## Environment

| Property | Value |
|----------|-------|
| GKE cluster | `lattice-bench`, europe-west2 |
| Nodes | 6 (2 per zone, e2-standard-4: 4 vCPU, 16 GB) |
| Lattice | 3 replicas, StatefulSet, io_uring, OxCaml 5.2.0+ox |
| Kafka | 3 replicas, Strimzi 0.45, Kafka 4.1.1 KRaft mode |
| Bench client | Go 1.22, franz-go, `kafka-bench` |
| Topic | `bench`, 6 partitions |
| Lattice replication factor | 2 |
| Kafka replication factor | 3 (Strimzi default) |

### Resource Allocation

| | Lattice | Kafka |
|--|---------|-------|
| CPU request | 500m | 500m |
| CPU limit | none (io_uring burst) | none (Strimzi default) |
| Memory request | 2 Gi | 2 Gi |
| Memory limit | 4 Gi | 4 Gi |
| JVM heap | N/A | 2 GB (-Xms/-Xmx) |
| Storage | emptyDir (50 Gi) | PVC (100 Gi, pd-standard) |

## Results

### Quick Produce (100K records, 256B, batch=16384, acks=1, 2 producers)

| Metric | Lattice | Kafka | Ratio |
|--------|---------|-------|-------|
| Records/sec | **323,815** | 117,731 | **2.75x Lattice** |
| Throughput | **79.1 MB/s** | 28.7 MB/s | **2.75x Lattice** |
| p50 latency | **83 ms** | 366 ms | **4.4x faster** |
| p95 latency | **166 ms** | 642 ms | **3.9x faster** |
| p99 latency | **194 ms** | 713 ms | **3.7x faster** |
| Duration | **0.31s** | 0.85s | — |

Lattice is 2.75x faster on produce throughput and has 4.4x lower median latency for this workload. This is Lattice's strongest scenario: moderate record count, small records, few producers, acks=1.

### Replicated Produce (100K records, 256B, batch=16384, acks=-1, 1 producer)

| Metric | Lattice | Kafka | Ratio |
|--------|---------|-------|-------|
| Records/sec | 5,728 | **57,550** | **0.1x (Kafka 10x)** |
| Throughput | 1.4 MB/s | **14.1 MB/s** | **0.1x** |
| p50 latency | 5,976 ms | **664 ms** | **9x slower** |
| p99 latency | 16,441 ms | **1,531 ms** | **10.7x slower** |

Kafka is 10x faster with replicated writes (acks=all/ISR). Lattice's replication acknowledgment path has severe overhead — 6-second median latency suggests the produce response waits for synchronous replication to all replicas before acknowledging, with significant per-record overhead.

### Multi-Producer Scale (1M records, 256B, batch=16384, acks=1, 8 producers, 24 partitions)

| Metric | Lattice | Kafka | Ratio |
|--------|---------|-------|-------|
| Records/sec | 22,997 | **454,949** | **0.05x (Kafka 20x)** |
| Throughput | 5.6 MB/s | **111.1 MB/s** | **0.05x** |
| p50 latency | 14,197 ms | **869 ms** | **16x slower** |
| p99 latency | 35,652 ms | **1,280 ms** | **28x slower** |

Kafka is 20x faster under multi-producer load. This is Lattice's worst scenario. With 8 concurrent producers writing to 24 partitions, Lattice's single-threaded event loop becomes a severe bottleneck. The 14-second median latency indicates deep queueing.

### Large Record Produce (1M records, 1024B, batch=16384, acks=1, 1 producer)

| Metric | Lattice | Notes |
|--------|---------|-------|
| Records/sec | 3,836 | **~260 seconds for 1M records** |
| Throughput | 3.7 MB/s | |
| p50 latency | 21,201 ms | |
| p99 latency | 54,559 ms | |

No Kafka comparison (test matrix was interrupted), but this is clearly pathological for Lattice. A single producer writing 1024B records at 3.7 MB/s with 21-second median latency suggests a fundamental issue with larger record sizes — likely buffer management or encode path overhead that scales poorly with record size.

### Consume (10s duration, 100K records available)

| Metric | Lattice | Kafka |
|--------|---------|-------|
| Records/sec | 10,000 | 10,000 |
| Throughput | 2.44 MB/s | 2.44 MB/s |

Both consumed all 100K available records at the same rate — this test was data-limited, not throughput-limited. A proper consume benchmark needs a much larger dataset (which requires fixing the produce bottlenecks first).

## Resource Usage (at rest, post-benchmark)

Measured with `kubectl top` after all benchmark jobs completed, no active load.

### CPU

| Pod | Lattice | Kafka |
|-----|---------|-------|
| Node 0 | **1000m** | 36m |
| Node 1 | **999m** | 41m |
| Node 2 | **999m** | 47m |
| **Total (3 brokers)** | **~3000m** | **~124m** |
| Strimzi operator | — | 4m |
| Entity operator | — | 4m |

Lattice is consuming **~1 full CPU per node at idle**. This is likely the io_uring event loop spinning (`io_uring_enter` polling) and/or the cluster heartbeat loop busy-waiting. Kafka idles at 36-47m (0.036-0.047 CPU) per broker — **24x less CPU at rest**.

This is a significant issue: Lattice wastes ~3 vCPU doing nothing. The io_uring poll loop should sleep when there are no pending completions, and the cluster heartbeat loop should use timed waits instead of busy polling.

### Memory

| Pod | Lattice | Kafka |
|-----|---------|-------|
| Node 0 | **405 Mi** | 784 Mi |
| Node 1 | **410 Mi** | 878 Mi |
| Node 2 | **417 Mi** | 889 Mi |
| **Total (3 brokers)** | **~1.2 Gi** | **~2.6 Gi** |
| Strimzi operator | — | 271 Mi |
| Entity operator | — | 212 Mi |
| **Total (all)** | **~1.2 Gi** | **~3.0 Gi** |

Lattice uses **2.1x less memory** than Kafka's broker processes (1.2 vs 2.6 Gi), and **2.5x less** than the full Kafka deployment including operators. Kafka's JVM heap is set to 2 GB (-Xms/-Xmx), so the 784-889 Mi RSS includes JVM overhead, metaspace, and off-heap buffers below the heap max. Lattice's ~410 Mi is the native OCaml process with RocksDB block cache.

### Disk

| Pod | Lattice | Kafka |
|-----|---------|-------|
| Node 0 | **1.6 Gi** | 306 Mi |
| Node 1 | **1.6 Gi** | 306 Mi |
| Node 2 | **1.8 Gi** | 306 Mi |
| **Total** | **~5.0 Gi** | **~918 Mi** |

Lattice uses **5.4x more disk** than Kafka for the same data. This is expected: Lattice stores data in RocksDB (LSM-tree with write-ahead log, multiple SST levels, bloom filters, manifest files) while Kafka uses append-only log segments. The RocksDB storage overhead is the cost of random-access indexing capability.

### Resource Efficiency Summary

| Resource | Lattice | Kafka | Winner |
|----------|---------|-------|--------|
| Idle CPU | 3000m | 124m | **Kafka (24x)** |
| Memory | 1.2 Gi | 2.6 Gi (brokers) | **Lattice (2.1x)** |
| Disk | 5.0 Gi | 918 Mi | **Kafka (5.4x)** |

Lattice's memory advantage is real and structural (native code vs JVM). The disk overhead is a known tradeoff for RocksDB indexing. The idle CPU issue is a bug that should be fixed.

## Cluster Formation

Cluster formation worked correctly on first deploy:

- All 3 Lattice pods started in parallel (`podManagementPolicy: Parallel`)
- DNS peer discovery via per-pod FQDNs (`lattice-{i}.lattice-headless.ns.svc.cluster.local`)
- Background re-discovery every 2s until all peers found, then bootstrap partition assignments
- No SUSPECT/DEAD transitions — clean heartbeat protocol
- Each node correctly shows leader/follower roles for its assigned partitions
- Replication verified: follower nodes have segment data only for assigned partitions

## Action Items

### P0: Critical Performance Issues

1. ~~**Single-threaded event loop bottleneck**~~ **FIXED** (branch: `oxcaml-mmap`)
   - **Symptom**: 20x slower than Kafka under 8-producer load; 14s median latency
   - **Root cause**: Multi-domain infrastructure existed (`SO_REUSEPORT`, per-domain rings, `Domain.spawn`) but shared mutable state had data races when domains > 1.
   - **Fix**: Added `Mutex.t` to `Kafka_segment.t` and `Kafka_server.t` (segment_lock, hw_lock), changed `running` to `bool Atomic.t`, changed `iter_batches_in_segment` to accept `~max_batch_count` snapshot. Entrypoint defaults to `--domains 2`.
   - **Local validation**: domains=2 shows +17% throughput (2.77M vs 2.37M rec/s), 19% lower p50. No crashes under multi-domain load.
   - **Status**: Pending GKE re-validation with 8-producer workload.

2. ~~**Replication acknowledgment overhead**~~ **FIXED** (commit e680e6c, pending GKE validation)
   - **Symptom**: 10x slower than Kafka with acks=-1; 6s median latency for 256B records
   - **Root cause**: Old WAL-first architecture blocked the produce handler waiting for synchronous replication.
   - **Fix**: `handle_produce` now returns `ProduceDeferred` immediately for acks=-1, parks the client connection (`c.parked <- true`), and the io_uring event loop continues serving other clients. Replication batches are sent every 10ms via `replication_tick`. HW recomputes on every follower ack (`recompute_high_watermark`). `check_pending_acks` resolves parked clients at ~100Hz as HW advances.
   - **Status**: Pending GKE re-validation with acks=-1 workload.

3. ~~**Large record performance degradation**~~ **FIXED** (commit e680e6c, pending GKE validation)
   - **Symptom**: 3.8K rec/s for 1024B records vs 323K rec/s for 256B records (85x slower)
   - **Root cause**: Old WAL-first produce path did full `Kafka_record_batch.decode` (per-record varint parsing, per-record `Bytes.create`, HLC timestamps, dirty list growth). Varint decode cost scaled with payload size, causing the 85x cliff.
   - **Fix**: Zero-copy produce path eliminates all per-record work. `record_count_raw` reads 4 bytes at fixed offset (O(1)). `raw_bytes_view` references recv buffer without copying. `append_batch` does a single memcpy into mmap. Produce cost is O(batch_size) with O(1) per-batch overhead, independent of record size.
   - **Status**: Pending GKE re-validation with 1024B record workload.

4. ~~**Idle CPU spin (1 full core per node at rest)**~~ **FIXED** (pending GKE validation)
   - **Symptom**: Each Lattice pod consumes ~1000m CPU with no active load. Kafka uses 36-47m at idle.
   - **Fix**: Already addressed in a prior change.
   - **Status**: Pending GKE re-validation. Expect idle CPU to drop to <50m per node.

### P1: Important Improvements

5. **Batch-size=1 produces zero records**
   - Both Lattice and Kafka returned 0 records with `--batch-size 1` in `kafka-bench`. This is likely a franz-go client issue (batch_size=1 may mean "1 byte max batch" not "1 record per batch"), but needs verification. The unbatched latency test is important for positioning.
   - **Fix**: Debug `kafka-bench` Go code — check if `batch.size=1` means 1 byte (rejecting all records) or 1 record. May need a `--no-batch` flag instead.

6. **Consumer throughput testing**
   - Current consume test was data-limited (100K records over 10s = 10K/s). Need to pre-fill a large dataset and test sustained sequential consumption.
   - **Prerequisite**: Fix produce throughput issues first so we can efficiently pre-fill millions of records.
   - **Test plan**: Pre-fill 10M records (256B), then consume with multiple consumers. Compare Lattice fetch path vs Kafka consumer throughput.

7. **io_uring integration for cluster protocol**
   - The Kafka server uses io_uring (`kafka_uring_server.ml`) but the cluster protocol in `kafka_cluster_node.ml` still uses blocking `Unix.read`/`Unix.write` for inter-node communication (heartbeats, replication).
   - **Fix**: Unify cluster inter-node I/O onto the io_uring event loop. This eliminates syscall overhead for heartbeats and enables batched replication submissions.

### P2: Benchmark Infrastructure

8. **Benchmark matrix robustness**
   - The `kubectl wait --timeout=600s` was too short for large workloads (10M records). Fixed to 1800s, but should also add progress monitoring (periodic log tailing) so we can detect stuck jobs early.
   - Reduced prefill from 10M to 1M records. Should be tuned based on actual cluster throughput once P0 issues are fixed.

9. **Complete the comparison matrix**
   - Missing: Kafka batched (1M × 1024B single producer) for direct comparison with Lattice's worst case.
   - Missing: Multi-run statistical significance (currently single-run data).
   - Missing: Tail latency under sustained load (run for 60s+ instead of record-count-limited).

10. **Scaling tests (5, 7, 9 nodes)**
   - The GKE cluster has 6 nodes (24 vCPU). Can test up to 5-node clusters within quota.
   - Need quota increase (to 48+ vCPU) for 7- and 9-node cluster tests.
   - DNS peer discovery code verified to scale to arbitrary replica counts.

## Hypothesis: Why Lattice Wins Small and Loses Big

The quick produce test (2 producers, 100K × 256B, acks=1) shows Lattice at 2.75x Kafka's throughput. But at 8 producers or acks=-1, Kafka is 10-20x faster. The pattern suggests:

**Lattice's per-request overhead is low, but it can only process one request at a time.** With 2 producers and small records, the single-threaded loop keeps up. With 8 producers or blocking replication waits, the queue depth grows unboundedly and latency explodes.

Kafka's JVM overhead per-request is higher (~3-4x per the quick test), but it handles requests concurrently across multiple I/O threads and partitions. Under load, Kafka's throughput scales linearly while Lattice's is capped by the single thread.

**The fix is multi-domain partition-parallel I/O** — the same architecture used in the effects project's `cluster_uring_server.ml`. This would turn Lattice's per-request efficiency advantage into a throughput advantage across the board.

The resource data reinforces this: Lattice already burns 1 full CPU per node at idle (busy-polling io_uring), so it's paying the CPU cost of a multi-threaded architecture while only getting single-threaded throughput. Fixing the idle spin and adding multi-domain parallelism would both reduce idle waste and dramatically improve throughput under load.

On the positive side, Lattice uses 2.1x less memory than Kafka — a structural advantage of native code over JVM that will hold as we scale up. This means Lattice can run on smaller/cheaper instances or fit more partitions per node.
