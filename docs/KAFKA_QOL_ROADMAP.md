# Lattice: Kafka Quality-of-Life Roadmap

This document captures known Apache Kafka pain points that Lattice can address
to attract users through developer experience and quality-of-life improvements
rather than raw performance. Each item includes the user pain, competitor
landscape, and implementation notes.

Research date: February 2026.

---

## Strategic positioning

Lattice is not trying to win throughput benchmarks against Kafka or Redpanda.
Instead, the strategy is to be the Kafka-compatible system that fixes the things
Kafka users actually complain about day-to-day. Two features are unique to
Lattice and form the core differentiators:

1. **Per-key access** -- read all records for a specific key without scanning
   partitions. No other Kafka-compatible system offers this.
2. **Embeddable library mode** -- an in-process broker that starts in
   milliseconds for testing, then scales to production. The "SQLite to Postgres"
   play.

Everything else below adds incremental value on top of these two pillars.

---

## Tier 1: Core differentiators (unique to Lattice)

### 1. Per-key reads and per-key ordering

**User pain:** Kafka's ordering is per-partition, but most users actually want
per-key ordering. One slow message blocks all unrelated messages in the same
partition (head-of-line blocking). Retrieving all messages for a specific entity
key requires scanning entire partitions. Gunnar Morling's widely-shared "rebuild
Kafka from scratch" post identifies eliminating the partition abstraction in
favour of per-key semantics as the #1 architectural change he would make.

**Competitor landscape:**
- Kafka: offset-based reads only, no key access
- Redpanda: identical to Kafka, no key access (Console UI has a key search
  feature but it is not a wire protocol capability)
- Bufstream, WarpStream, AutoMQ: no key access

**Current Lattice status:** `kafka_key_indexer.ml` implements background indexing
of record keys into RocksDB with prefix-scan lookups. Storage layer is complete.
Not yet exposed through the Kafka wire protocol.

**Implementation direction:**
- Expose key-based reads via the Kafka Fetch API (custom header or protocol
  extension) or a lightweight sidecar API
- Consider per-key consumer semantics: a consumer that subscribes to a key
  pattern and receives only matching records
- Explore per-key ordering within a partition to solve head-of-line blocking
  without requiring users to over-partition

**Impact:** High. This is the deepest technical moat. No other system does this.

---

### 2. Embeddable in-process test server

**User pain:** There is no in-memory Kafka for unit testing. EmbeddedKafka is
"prone to sporadic failures" and forces developers to "play with tricky
sleep-like delays." Some test suites take 30 minutes because every test spins up
a broker. One team reported cutting CI from 18 minutes to 3 by replacing
Testcontainers with MockProducer for business logic tests, but MockProducer does
not actually test wire protocol behaviour.

**Competitor landscape:**
- Kafka: EmbeddedKafka (JVM, slow, flaky), Testcontainers (~10-30s startup)
- Redpanda: Testcontainers (~1s startup), `rpk container start`, but still an
  external process requiring Docker. Cannot be embedded -- C++ Seastar
  architecture prevents library use.
- WarpStream, AutoMQ: no embeddable mode

**Current Lattice status:** Single native binary, no JVM, no ZooKeeper. The
architecture already supports in-process use.

**Implementation direction:**
- Library API: `Lattice.start_embedded ~port:0` returns a handle with the
  assigned port, `Lattice.stop handle` shuts down cleanly
- Target <10ms startup for a single-partition broker
- Provide test helpers: `with_lattice (fun port -> ...)` for scoped lifecycle
- Package as an opam library so OCaml projects can add it as a test dependency
- Consider a Docker image optimised for Testcontainers use for non-OCaml
  ecosystems (Go, Java, Python, Rust)
- Distribution strategy: developers discover Lattice through testing, realise
  they can deploy it for small-to-medium production workloads

**Impact:** High. This is a distribution/adoption strategy as much as a feature.
No Kafka-compatible system offers true in-process embedding.

---

### 3. Resizable partitions

**User pain:** Kafka partition count can only increase, never decrease. If you
over-provision, you must delete and recreate the topic entirely. Adding
partitions creates data imbalance because existing data does not move. Hard
limits (4,000 per broker, 200,000 per cluster) create planning anxiety. Getting
partition counts wrong is expensive.

**Competitor landscape:**
- Kafka: increase only, never decrease
- Redpanda: same as Kafka
- All competitors: same limitation

**Current Lattice status:** Planned, not yet implemented.

**Implementation direction:**
- Allow partition count to decrease with automatic data migration
- Support partition splitting and merging without topic recreation
- Consider auto-scaling partition count based on throughput

**Impact:** High. Every Kafka user has been burned by this. No competitor
addresses it.

---

## Tier 2: Open territory (no competitor addresses well)

### 4. Topic wildcards and hierarchical subscriptions

**User pain:** Kafka topics are flat strings. Users want MQTT/NATS-style
hierarchical subscriptions: `orders.eu.*`, `events.payments.**`. Kafka only
supports regex-based subscription with periodic refresh, which is clunky and
has surprising edge cases.

**Competitor landscape:**
- Kafka: regex subscription only
- Redpanda: same regex subscription, had a regression where `--regex` was
  completely broken in v23.3.12
- NATS, MQTT: have this and developers love it

**Implementation direction:**
- Support `.`-delimited topic hierarchies with `*` (single level) and `**`
  (multi-level) wildcards
- Match subscription patterns against topic names during Fetch
- Pure server-side logic, minimal protocol impact
- Consider prefix-based topic routing for efficient matching

**Impact:** Medium-high. Low implementation cost, high developer delight.

---

### 5. Built-in dead letter queue

**User pain:** Kafka has no native DLQ mechanism. Every team reinvents retry
logic, exponential backoff, and poison-pill handling. Each framework
(Spring-Kafka, Quarkus, etc.) does it differently. This is table-stakes in
RabbitMQ and SQS.

**Competitor landscape:**
- Kafka: application-level only
- Redpanda: explicitly states "does not offer a built-in DLQ mechanism"
- RabbitMQ, SQS: built-in DLQ support

**Implementation direction:**
- Broker-managed DLQ with configurable retry policy per topic or consumer group
- On N consecutive nacks for a record, broker moves it to `{topic}.dlq` and
  advances the consumer offset
- Configurable: max retries, backoff strategy, DLQ topic naming convention
- Expose DLQ metadata (original topic, partition, offset, failure count, last
  error) as record headers

**Impact:** Medium-high. Eliminates boilerplate that every Kafka consumer team
writes.

---

### 6. Broker-side schema validation

**User pain:** Kafka treats messages as opaque bytes. Bad data is discovered
downstream, sometimes hours later. The Schema Registry is a separate service
with its own operational burden, a single-writer bottleneck, and no actual
versioning -- only compatibility checks. Schema evolution is operationally
expensive.

**Competitor landscape:**
- Kafka: opaque bytes, separate Schema Registry
- Redpanda: embedded Schema Registry (operational win), but schema ID validation
  only checks that the ID is registered -- does NOT validate the payload conforms
  to the schema. Enterprise license required.
- Bufstream: actual payload validation for Protobuf only. The most advanced
  offering, but narrow format support.

**Implementation direction:**
- Embed schema validation directly in the produce path
- Reject malformed messages with clear error before they enter the log
- Support multiple formats: Protobuf, JSON Schema, Avro
- Consider a simple built-in schema registry or accept schemas via topic
  configuration
- Optional: format-aware log compaction (compact by schema-defined key fields)

**Impact:** Medium-high. Prevents data quality issues at the source. Bufstream
is the only competitor doing real validation, and only for Protobuf.

---

### 7. Modern consumer group rebalancing (from day one)

**User pain:** Kafka's most notorious pain point. A single misbehaving consumer
triggers stop-the-world rebalance for the entire group. Cascading failures during
deployments. Consumer groups stuck in "rebalancing" state. KIP-848 in Kafka 4.0
fixes this but requires opt-in and is not yet the default protocol.

**Competitor landscape:**
- Kafka: KIP-848 available in 4.0+ but not default, requires `group.protocol=consumer`
- Redpanda: supports KIP-429 cooperative rebalancing only, NOT KIP-848. No
  public roadmap for KIP-848.

**Implementation direction:**
- Ship with cooperative, incremental rebalancing as the only behaviour
- No legacy eager protocol to support -- clean-slate advantage
- Broker-side partition assignment (KIP-848 model) from day one
- Target: adding/removing a consumer affects only the partitions being
  reassigned, not the entire group

**Impact:** Medium. Important for production credibility but users need to
actually run consumer groups at scale to feel the difference.

---

### 8. Retention-aware consumer protection

**User pain:** Kafka deletes old segments regardless of whether consumers have
read them. Slow consumers silently lose data with no warning. By the time you
notice, the data is gone.

**Competitor landscape:**
- Kafka: no protection, segments deleted by time/size policy regardless
- Redpanda: better lag metrics (`redpanda_kafka_consumer_group_lag_max`) but no
  protection mechanism

**Implementation direction:**
- Track consumer group high-watermarks per partition
- Optional per-topic policy: `retention.consumer.protection=warn|block|none`
  - `warn`: log a warning when retention is about to delete unconsumed segments
  - `block`: refuse to delete segments that haven't been consumed by all
    registered consumer groups (with configurable timeout)
  - `none`: standard Kafka behaviour (default for compatibility)
- Expose "time until data loss" metric per consumer group

**Impact:** Medium. Prevents a class of silent data loss that every Kafka
operator has experienced.

---

### 9. Read-your-own-writes confirmation

**User pain:** Producers have no way to know when downstream consumers have
processed their messages. Useful for request-reply patterns, cache invalidation,
and distributed coordination without a separate RPC layer.

**Competitor landscape:**
- Kafka: no explicit support beyond acks=all (which only confirms write, not
  consumption)
- Redpanda: no support
- No competitor addresses this

**Implementation direction:**
- The broker already tracks consumer offsets. Extend with a simple API:
  "has offset X been consumed by group G?"
- Blocking variant: wait until offset X is consumed by group G (with timeout)
- Could be exposed as a Kafka protocol extension or sidecar HTTP endpoint
- Consider a callback/webhook mechanism for async notification

**Impact:** Medium. Niche but high-value for teams building request-reply or
saga patterns on top of Kafka.

---

### 10. Clear error messages and diagnostics

**User pain:** Kafka errors are cryptic. Developers spend hours debugging
`UNKNOWN_SERVER_ERROR` or `NOT_LEADER_FOR_PARTITION` without context. Even
Redpanda has documented issues with error messages -- GitHub issues track
problems like displaying error codes without the broker's error message text,
and configuration errors showing internal C++ type names.

**Competitor landscape:**
- Kafka: notoriously poor error messages
- Redpanda: better tooling (`rpk debug bundle`, `rpk cluster self-test`) but
  actual error messages are a documented weak point with open GitHub issues

**Implementation direction:**
- Include human-readable context in every error response
- Log actionable suggestions server-side (e.g., "NOT_LEADER_FOR_PARTITION:
  partition 3 leadership moved to broker 2 at 14:32:01 due to rebalance.
  Client should refresh metadata.")
- Structured error responses with: error code, human message, suggested action,
  relevant metadata
- Request tracing: assign a trace ID to each request, log it server-side,
  return it in error responses for correlation

**Impact:** Low-medium per feature, but cumulative effect on first-contact
experience is significant. Costs almost nothing to implement.

---

## Tier 3: Worth tracking but lower priority

### 11. In-broker stream transforms

**Context:** Redpanda's Data Transforms feature runs WASM VMs inside the broker
for simple ETL (format conversion, filtering, enrichment, PII redaction). No
Kafka equivalent exists. The feature handles "the 60% of stream processing that
is mundane transformations" without a separate Flink/Streams deployment.

**Assessment:** Interesting but complex to implement well. Redpanda has a
multi-year head start and the Seastar/Wasmtime integration is non-trivial.
Consider this only after core differentiators are solid. OCaml's strong type
system could offer a differentiated approach (e.g., typed transform pipelines
compiled to native code instead of WASM).

---

### 12. Multi-tenancy and resource isolation

**User pain:** Kafka has no strong tenant isolation. A high-throughput tenant can
monopolize cluster resources. ACLs are verbose and do not scale. No per-tenant
observability. Large blast radius for shared failures.

**Assessment:** Important for platform teams but requires significant
infrastructure (quotas, rate limiting, namespace isolation, per-tenant metrics).
Consider after core features are mature.

---

### 13. Simpler exactly-once semantics

**User pain:** Kafka's exactly-once requires deep understanding of transaction
boundaries, producer IDs, and sequence numbers. `InitProducerId` is currently a
placeholder in Lattice.

**Assessment:** Complex to implement correctly. Most users don't need it. The
ones who do are deeply invested in Kafka already. Low priority.

---

## Competitor reference

### Redpanda

Core value proposition: "Kafka compatibility without the complexity." Single C++
binary, no JVM, no ZooKeeper. Strong on operational simplicity and performance.

**What they have that Kafka doesn't:**
- Data Transforms (WASM in-broker processing)
- Embedded Schema Registry and HTTP Proxy
- `rpk` CLI (unified, modern, replaces Kafka's script collection)
- Redpanda Console (web UI with topic browsing, key search)
- Redpanda Connect (300+ connectors, acquired Benthos)
- Follower fetching (read from nearest replica)
- Tiered storage (S3/GCS/Azure, production-ready, enterprise license)

**What they don't address:**
- Per-key access (same partition model as Kafka)
- Topic hierarchies (same regex subscription)
- Built-in DLQ (application-level only)
- Real schema validation (ID check only, not payload)
- KIP-848 rebalancing (no public roadmap)
- Retention-aware consumer protection
- Embeddable/in-process mode (C++ Seastar architecture prevents this)

### Other competitors

- **WarpStream** (Confluent): stateless agents + S3. Cost play, not QoL.
- **AutoMQ**: fork of Kafka compute layer + S3. Strongest compatibility story
  among object-storage alternatives.
- **Bufstream** (Buf): S3 + broker-side Protobuf schema validation. Most
  differentiated competitor on the schema-aware broker front.
- **NATS/JetStream**: lightweight Go binary, sub-ms latency, minimal concepts.
  Positioned as "you probably don't need Kafka" rather than a replacement.

---

## Implementation priority (suggested order)

1. **Per-key reads via wire protocol** -- expose existing key indexer through
   Kafka API. Immediate unique value.
2. **Embeddable library mode** -- `Lattice.start_embedded` API for testing.
   Distribution/adoption strategy.
3. **Resizable partitions** -- already planned, high-impact unique feature.
4. **Topic wildcards** -- low effort, high delight.
5. **Built-in DLQ** -- eliminates common boilerplate.
6. **Clear error messages** -- ongoing, costs nothing, improves every
   interaction.
7. **Broker-side schema validation** -- differentiated if done with real payload
   validation across formats.
8. **Modern rebalancing** -- important for production credibility.
9. **Retention-aware consumer protection** -- prevents silent data loss.
10. **Read-your-own-writes** -- niche but high-value for specific patterns.
