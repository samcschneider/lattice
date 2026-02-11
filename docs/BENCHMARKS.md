# Lattice Performance Benchmarks

Baseline measurements for the Lattice distributed messaging infrastructure,
establishing reference numbers before the OxCaml migration.

## Methodology

Each benchmark:
1. Runs a warmup phase to stabilize JIT/caches
2. Calls `Gc.compact()` before measurement
3. Captures `Gc.stat().minor_words` before/after for allocation counting
4. Measures wall-clock time via `Unix.gettimeofday`
5. Reports: ops/sec, ns/op, allocations/op (and MB/s where applicable)

All benchmarks use `(wrapped false)` libraries matching production layout.
RocksDB benchmarks use `sync:false` to isolate OCaml overhead from fsync latency.

## Benchmark Suites

### HLC (`bench_hlc`)
- `tick`: Generate next HLC timestamp (mutable clock state)
- `compare`: Compare two HLC values
- `to_int64` / `of_int64`: Pack/unpack HLC to 64-bit integer
- `to_hex` / `of_hex`: Hex string encode/decode for RocksDB keys

### CRC32 (`bench_crc32`)
- CRC32 computation via zlib at buffer sizes: 64B, 256B, 1KB, 4KB, 16KB
- Reports both ops/sec and MB/sec throughput

### WAL (`bench_wal`)
- Entry encode/decode at payload sizes: 64B, 256B, 1KB, 4KB
- Encode+decode+CRC roundtrip
- WAL writer sustained append at various payload sizes

### WAL Buffer (`bench_wal_buffer`)
- Single-stream and multi-stream add throughput
- Batch add (100 entries per batch)
- Query throughput at various buffer sizes (100, 1K, 10K)
- `mark_flushed` throughput

### RocksDB (`bench_rocksdb`)
- Point put at value sizes: 64B, 256B, 1KB, 4KB
- Point get (hit and miss)
- Iterator scan over 10K sequential keys
- WriteBatch at batch sizes: 10, 100, 1000

### Sharded Store (`bench_sharded_store`)
- End-to-end append (HLC tick + serialize + RocksDB write)
- Batch append (10 events)
- Stream read (full 1K stream, limited to 100)
- Stream head lookup
- Mixed workload (80% read, 20% write)

## Running Benchmarks

```bash
# Build
dune build

# Individual benchmark
dune exec bench/bench_hlc.exe

# Full suite with JSON report
dune exec bench/bench_runner.exe

# Results written to bench-results.json
```

## OCaml 5.4.0 Baseline (2026-02-11)

### Environment

| Property | Value |
|----------|-------|
| CPU | Intel Core Ultra 9 275HX |
| RAM | 93.7 GB |
| Kernel | 6.17.9-76061709-generic |
| OCaml | 5.4.0 |
| RocksDB | 8.9.1 |

### HLC

| Operation | ops/sec | ns/op | alloc/op |
|-----------|---------|-------|----------|
| tick | 40.5M | 24.7 | 7.0 |
| compare | 445M | 2.2 | 0.0 |
| to_int64 | 745M | 1.3 | 3.0 |
| of_int64 | 445M | 2.2 | 7.0 |
| to_hex | 9.9M | 101.4 | 63.0 |
| of_hex | 21.6M | 46.3 | 17.0 |

### CRC32 (via zlib)

| Buffer Size | ops/sec | ns/op | MB/s | alloc/op |
|-------------|---------|-------|------|----------|
| 64B | 4.2M | 235 | 259 | 174 |
| 256B | 3.8M | 262 | 931 | 174 |
| 1KB | 2.5M | 400 | 2,439 | 174 |
| 4KB | 1.2M | 857 | 4,556 | 174 |
| 16KB | 308K | 3,244 | 4,817 | 174 |

### WAL Entry

| Operation | ops/sec | ns/op | alloc/op |
|-----------|---------|-------|----------|
| encode 64B | 3.6M | 275 | 220 |
| encode 256B | 2.9M | 348 | 268 |
| encode 1KB | 2.3M | 439 | 460 |
| encode 4KB | 719K | 1,392 | 185 |
| decode 64B | 3.8M | 263 | 246 |
| decode 256B | 2.9M | 346 | 294 |
| decode 1KB | 2.2M | 449 | 486 |
| decode 4KB | 730K | 1,370 | 219 |
| roundtrip 256B | 1.4M | 697 | 562 |

### WAL Writer (no fsync)

| Payload | ops/sec | ns/op | alloc/op |
|---------|---------|-------|----------|
| 64B | 1.6M | 625 | 243 |
| 256B | 1.3M | 790 | 315 |
| 1KB | 928K | 1,078 | 603 |

### WAL Buffer

| Operation | ops/sec | ns/op | alloc/op |
|-----------|---------|-------|----------|
| add (single stream) | 2.4M | 419 | 62 |
| add (1K streams) | 2.1M | 484 | 107 |
| add_batch (100) | 22K | 45,526 | 11,781 |
| query (100 events) | 1.7M | 591 | 1,802 |
| query (1K events) | 133K | 7,534 | 18,002 |
| query (10K events) | 38K | 26,629 | 45,002 |
| mark_flushed | 16K | 61,673 | 24,041 |

### RocksDB (sync=false)

| Operation | ops/sec | ns/op | alloc/op |
|-----------|---------|-------|----------|
| put 64B | 440K | 2,272 | 435 |
| put 256B | 353K | 2,836 | 435 |
| put 1KB | 273K | 3,668 | 435 |
| put 4KB | 159K | 6,295 | 435 |
| get 256B (hit) | 725K | 1,380 | 495 |
| get (miss) | 937K | 1,067 | 355 |
| scan 10K keys | 186 | 5.4ms | 4.1M |
| WriteBatch 10 | 87K | 11,467 | 3,684 |
| WriteBatch 100 | 10.5K | 94,902 | 34,014 |
| WriteBatch 1000 | 1.1K | 886K | 337K |

### Sharded Store (end-to-end, sync=false)

| Operation | ops/sec | ns/op | alloc/op |
|-----------|---------|-------|----------|
| append 64B | 152K | 6,575 | 1,629 |
| append 256B | 149K | 6,726 | 1,722 |
| append 1KB | 122K | 8,189 | 1,752 |
| append_batch 10 | 57K | 17,532 | 7,455 |
| read 1K events | 1.3K | 770K | 649K |
| read limit=100 | 13.5K | 73,932 | 65,311 |
| get_stream_head | 1.0M | 995 | 482 |
| mixed 80r/20w | 111K | 8,969 | 5,863 |

### Key Observations

- **HLC compare is zero-alloc** at 445M ops/sec — good candidate for unboxing with OxCaml
- **CRC32 bottleneck is ctypes FFI overhead** (174 alloc/op constant across sizes), not computation
- **RocksDB FFI overhead** ~435 alloc/op per put — ctypes allocates for each foreign call
- **WAL encode/decode scales linearly** with payload size, dominated by memory allocation
- **Sharded store append** ~150K/sec end-to-end at 256B — WAL + RocksDB + HLC + serialization
- **get_stream_head** is fast (1M/sec) — single RocksDB point lookup
