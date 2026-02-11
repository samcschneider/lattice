# Kafka Wire Protocol Benchmark Results

## Summary

Lattice implements a Kafka-compatible TCP endpoint (6 APIs: ApiVersions, Metadata, Produce, Fetch, ListOffsets, InitProducerId). A Go benchmark client (franz-go) runs identical workloads against both Lattice and Apache Kafka.

### Results (1M records, 256B, batch-size=16384, acks=1, single producer, local)

| Metric | Kafka | Lattice | Gap |
|--------|-------|---------|-----|
| **Produce** | 414K rec/s (101 MB/s) | 192K rec/s (47 MB/s) | 2.2x |
| **Consume** | 133K rec/s (32 MB/s) | 110K rec/s (27 MB/s) | 1.2x |

### Optimization History

| Change | Produce | Consume |
|--------|---------|---------|
| Baseline (per-record RocksDB sync) | 192 rec/s | 580 rec/s |
| WAL-first architecture | 7.5K rec/s | 734 rec/s |
| In-memory offset tracker (no sync RocksDB writes) | 26K rec/s | ~same |
| Direct fetch from offset cache + payload caching | 135K rec/s | 110K rec/s |
| Array-based offset storage (replaces Hashtbl) | 192K rec/s | 110K rec/s |

## How Tests Were Executed

### Prerequisites

- OCaml 5.2.0+ox switch (required for unboxed int64# types)
- Go 1.21+ (for franz-go benchmark client)
- Docker (for Apache Kafka comparison)

### Build

```bash
# Build Lattice Kafka server
opam exec --switch 5.2.0+ox -- dune build bin/lattice_kafka_server.exe

# Build Go benchmark client
cd bench/kafka-bench && go build -o kafka-bench . && cd ../..
```

### Start Servers

```bash
# Start Apache Kafka (KRaft mode, Docker)
docker run -d --name kafka-bench \
  -p 9092:9092 \
  -e KAFKA_CFG_NODE_ID=0 \
  -e KAFKA_CFG_PROCESS_ROLES=controller,broker \
  -e KAFKA_CFG_LISTENERS=PLAINTEXT://:9092,CONTROLLER://:9093 \
  -e KAFKA_CFG_ADVERTISED_LISTENERS=PLAINTEXT://127.0.0.1:9092 \
  -e KAFKA_CFG_CONTROLLER_QUORUM_VOTERS=0@localhost:9093 \
  -e KAFKA_CFG_CONTROLLER_LISTENER_NAMES=CONTROLLER \
  -e KAFKA_CFG_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT \
  apache/kafka:latest

# Start Lattice Kafka server
opam exec --switch 5.2.0+ox -- ./_build/default/bin/lattice_kafka_server.exe \
  --port 19092 --data-dir /tmp/lattice-kafka-test \
  --topic bench --partitions 6 --node-id 0 --host 127.0.0.1
```

### Run Benchmarks

```bash
# Produce (adjust --bootstrap-servers for each target)
./bench/kafka-bench/kafka-bench produce \
  --bootstrap-servers 127.0.0.1:19092 \
  --topic bench --partitions 6 \
  --record-size 256 --num-records 1000000 \
  --batch-size 16384 --linger-ms 0 --acks 1 --producers 1

# Consume
./bench/kafka-bench/kafka-bench consume \
  --bootstrap-servers 127.0.0.1:19092 \
  --topic bench --partitions 6 --duration 10s
```

### Correctness Verification

```bash
# Verify with kcat
kcat -b 127.0.0.1:19092 -L                    # metadata listing
echo "hello" | kcat -b 127.0.0.1:19092 -P -t bench  # produce
kcat -b 127.0.0.1:19092 -C -t bench -o beginning -c 1  # consume
```

## Architecture

### Key Files

- `lib/kafka/kafka_server.ml` — TCP server, request dispatch (Unix.select loop)
- `lib/kafka/kafka_codec.ml` — Kafka wire protocol encode/decode
- `lib/kafka/kafka_record_batch.ml` — RecordBatch format (61-byte header + varint records)
- `lib/kafka/kafka_offset_tracker.ml` — In-memory offset-to-HLC mapping with async RocksDB persistence
- `lib/kafka/kafka_types.ml` — Request/response ADTs
- `lib/kafka/kafka_topic_config.ml` — Static topic/partition config
- `lib/kafka/crc32c_stubs.c` — CRC-32C via SSE4.2 intrinsics
- `bin/lattice_kafka_server.ml` — Server entry point
- `bench/kafka-bench/` — Go benchmark client (franz-go)
- `deploy/lattice/Dockerfile` — Runtime-only Docker image

### Key Design Decisions

- **WAL-first writes**: Events go to WAL + memory buffer, background thread flushes to RocksDB (Throughput durability = no fsync, batch=1000)
- **In-memory offset tracker**: Offset-to-HLC and payload arrays indexed by sequential offset. Async RocksDB persistence every 1000 records. Enables zero-copy fetch path.
- **Direct fetch path**: Fetch reads payloads directly from offset tracker arrays, bypassing WAL buffer read_stream (avoids RocksDB iterator, dedup, sort overhead)
- **Single-threaded Unix.select**: Matches existing cluster.ml pattern. Main remaining bottleneck vs Kafka's multi-threaded Netty.

### Known Remaining Gaps

- Single-threaded server (vs Kafka's multi-threaded I/O)
- Dirty list in offset tracker uses cons-list (allocation per record)
- No compression support (franz-go must use `NoCompression()`)
- No consumer group protocol (assign-mode only)

### Optimization Opportunities

- **Pre-allocated encode buffers**: `Kafka_record_batch.encode` allocates `rec_buf` (record_count * 512) and `buf` (total_len) per batch. `Kafka_codec.Enc` allocates per response frame. Pre-allocating reusable per-connection buffers would eliminate GC pressure on the fetch hot path.
- **Cons-list elimination**: `offset_tracker.dirty` accumulates `(stream_id, offset, hlc)` tuples via cons. A ring buffer or pre-allocated array would avoid per-record allocation on the produce path.
- **Multicore**: Domain-based parallelism for partition-level request dispatch (each partition could be handled by a separate domain).
- **Sendfile/writev**: Batch multiple partition responses into a single syscall instead of per-frame `write_full`.
- **io_uring**: The effects codebase (`/home/sam/ocaml/effects`) has full io_uring bindings (`ocaml-uring` v2.7.0) and production-grade servers. `cluster_uring_server.ml` (784 LOC) is the template: multi-domain, ring depth 4096, pre-allocated buffer pools, batched submissions, zero-allocation event ring. Replacing the current `Unix.select` + `read`/`write` with io_uring would eliminate per-I/O syscall overhead, enable kernel-side buffer management (`read_fixed`/`write_fixed`), and support multi-domain parallelism with `SO_REUSEPORT`.
