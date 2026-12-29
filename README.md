# 🦀 oxideMq

> **oxideMq** is an ultra-fast, diskless, Apache Kafka® wire-compatible streaming broker written in **100% pure Rust (1.101.0)**. It decouples compute from storage by streaming record batches to Amazon S3 (or S3-compatible object storage) via `S3Stream`, backed by a hardware-CRC32C Write-Ahead Log (WAL), dual-tier sharded caching, background S3 compaction, and time/size retention GC.

[![CI](https://github.com/ehlerst/oxideMq/actions/workflows/ci.yml/badge.svg)](https://github.com/ehlerst/oxideMq/actions/workflows/ci.yml)
[![Release](https://github.com/ehlerst/oxideMq/actions/workflows/release.yml/badge.svg)](https://github.com/ehlerst/oxideMq/actions/workflows/release.yml)
[![Docker Image](https://img.shields.io/badge/docker-ehlers320%2Foxidemq-blue?logo=docker)](https://hub.docker.com/r/ehlers320/oxidemq)
[![License](https://img.shields.io/badge/license-Apache--2.0%20OR%20MIT-green)](LICENSE-APACHE)

📖 **[Documentation](https://ehlerst.github.io/oxideMq/)** · 🐳 **[Docker Hub](https://hub.docker.com/r/ehlers320/oxidemq)** · 📋 **[API Status (35 APIs)](docs/api-status.md)** · 🗺️ **[Roadmap](docs/roadmap.md)**

---

## ✨ Key Capabilities (`v1.0.0`)

- **Zero-Dependency Multi-Broker Stateless Compute Scale-Out on Shared S3 (`v1.0.0`)**:
  - **S3-CAS Linearizable Coordination**: Multiple stateless `oxidemq` compute nodes share a single S3 bucket with **zero ZooKeeper, etcd, or Raft sidecars** using S3 conditional writes (`If-None-Match: *` / `If-Match: <etag>`).
  - **Clock-Skew-Immune Liveness & Dual-Layer Fencing**: Zero-contention per-broker lease documents (`_oxidemq/leases/node-{id}.json`) tracked purely on local monotonic `Instant` clocks + S3-side per-stream epoch-fenced manifests (`streams/{id}/manifest.json` with `leader_epoch` and `committed_epoch_ends`) rejecting zombie uploads, compactions, retention deletions, and truncations directly at S3.
  - **Automatic Failover, Self-Healing & Controlled Rebalance**: Sub-lease-TTL hard `SIGKILL` failover (`5.28s` verified on 5s lease TTL) with zero data loss, automatic crashed-slot self-heal for single-node/StatefulSet restarts alongside live duplicate `node_id` fail-fast detection, CAS-persisted consumer group offsets across coordinator failover, globally disjoint `producer_id` blocks, and controlled scale-out rebalancing (`POST /_oxidemq/cluster/rebalance`).
  - **Configurable Durability / RPO**: Choose between high-throughput WAL-buffered async S3 upload (default) or **Zero-RPO Synchronous S3 Durability** (`OXIDEMQ_S3_SYNC_ACKS_ALL=true` on `acks=-1`, flushing epoch-fenced objects + manifest CAS to S3 before acknowledging producers).
- **35 Apache Kafka® Wire Protocol APIs (Kafka 4.x Ready)**: Zero-copy `Bytes`/`BytesMut` framing for `Produce`, vectored `writev` `Fetch` (`v0–v11`) with **KIP-227 Incremental Fetch Sessions** and async `max_wait_ms`/`min_bytes` long-polling, `Metadata` (`v0–v12` with **KIP-516 Topic UUIDs**), `ListOffsets`, **KIP-848 Next-Gen Consumer Group Protocol** (`ConsumerGroupHeartbeat` API key 68 with server-side cooperative `uniform`/`range` assignment), full Classic Consumer Groups (`JoinGroup` v0–v5 with KIP-394 & static membership, `SyncGroup` v0–v3, `Heartbeat` v0–v3, `LeaveGroup` v0–v3, `OffsetCommit`, `OffsetFetch`), Transactions, SASL (`PLAIN`, `SCRAM-SHA-256`, `SCRAM-SHA-512`), Deny-precedence Kafka ACLs, `CreateTopics`/`DeleteTopics`/`CreatePartitions`, `DeleteRecords` (KIP-107), and `DescribeConfigs`/`AlterConfigs`.
- **Diskless S3Stream Storage & Stateless Recovery**:
  - Vectored `FileWal` with streaming hardware CRC32C (`x86_64` SSE4.2 / `aarch64` ARMv8 CRC + Slicing-by-8 fallback) and automatic WAL segment pruning after S3 upload.
  - 32-shard Tier 1 `LogCache` (hot tail reads) + 16-shard single-flight Tier 2 `BlockCache` (cold S3 reads with bounded concurrency & non-competing prefetch).
  - Background `StreamCompactor` merging small S3 objects into compacted segments + time/size S3 Log Retention GC (`retention.ms` / `retention.bytes`, per-topic `AlterConfigs` overrides, real `log_start_offset` enforcement).
  - Atomic local + S3-mirrored cluster metadata checkpoints (with dirty-version tracking to avoid idle S3 churn) enabling full stateless recovery even after complete local disk wipe.
- **Prometheus + OTLP Observability & Live Web Console**: Native `/metrics` and `/_oxidemq/metrics` endpoints (Prometheus/OpenMetrics text + `?format=json`), optional fail-open OTLP/HTTP JSON log exporter (Grafana Loki / OTel collectors) and 31-metric OTLP metrics exporter, plus a zero-dependency embedded dark-mode Web Console (`:8082`) showing live Produce/Fetch throughput, S3 uploads/compactions/retention GC, Tier 1 `LogCache` & Tier 2 `BlockCache` efficiency, per-partition watermarks, and consumer group member & lag tracking.
- **Single Standalone Binary**: Serves Kafka PLAINTEXT (`:9092`), SSL/TLS (`:9093`), Confluent Schema Registry v1 (`:8081`), and Embedded Admin API + Web Console (`:8082`) with Chaos Fault Injection and deterministic state snapshots.

| Architectural Metric | oxideMq (Pure Rust 1.101.0) | AutoMQ (Java / JVM) | Apache Kafka® 4.4.0 (KRaft) | Advantage |
| :--- | :--- | :--- | :--- | :--- |
| **Implementation Language** | **100% Pure Rust** | Java + C++ (JNI / JVM) | Java / Scala (JVM) | Zero JNI bridges, memory safe |
| **Docker Image Size** | **~26–42 MB** (Debian slim) | ~2,540 MB | ~550 MB | **13–60× smaller** container |
| **Cold Start / Readiness** | **2.42 µs** core / **178 ms** ready | 13,404 ms | ~10,000 ms | **75× faster first-produce** |
| **Idle Memory RSS** | **4.78–4.98 MiB** | ~11,960 MiB (11.68 GiB) | ~1,000 MiB | **> 200–2,400× lower idle RAM** |
| **GC Pause Spikes** | **0 ms (Zero GC, RAII)** | Stop-the-world GC | Stop-the-world GC | **Deterministic tail latency** |
| **Storage Model** | S3Stream + Pruned WAL | S3Stream + EBS/WAL | Local Disk Replication | **426× less local disk** |
| **Built-In Services** | Schema Registry + Web UI + Chaos + OTLP | Separate components | Separate components | Single standalone binary |

---

## ⚔️ Verified 360-Second 2.5GbE Endurance Benchmarks vs. Apache Kafka 4.4.0

To eliminate short-burst illusions, all head-to-head network benchmarks run **sustained 360-second (6-minute) overlapping workloads** across a dedicated physical **2.5GbE** link using official Apache Kafka `4.4.0` Java clients, cross-checked against Linux kernel NIC counters (`/sys/class/net/*/statistics`) and systemd cgroup CPU/memory accounting:

- **Broker Hardware**: 4 vCPU, 4 GiB RAM Linux container on 2.5GbE NIC.
- **Load Generators**: Two separate dedicated 2.5GbE client nodes (`load1` + `load2`).
- **Object Storage**: Dedicated S3-compatible server ([RustStack](https://github.com/ehlerst/ruststack)) over the same 2.5GbE fabric.

### 1. Live Continuous Produce + Tailing Consume + Bounded S3 Retention GC (360s)

8 partitions, concurrent live producer (`load1`) + live tailing consumer group (`load2`), `retention.bytes=128 MiB/partition` (1 GiB retention cap):

| Metric (360s Continuous Soak) | oxideMq `v0.7+` (S3Stream) | Apache Kafka `4.4.0` (KRaft) | oxideMq Advantage |
| :--- | :--- | :--- | :--- |
| **Sustained Live Delivery** | **64,000,000 rec (61.04 GiB)** | 53,000,000 rec (50.54 GiB) | **+20.3% higher throughput** |
| **Live Throughput** | **175,634 rec/s (171.5 MiB/s)** | 145,981 rec/s (142.6 MiB/s) | **+29.6k rec/s faster** |
| **10s Idle Consumer Broker CPU** | **18.55 ms** (18 RPCs / 17 long-polls) | 1,751.47 ms | **94.4× lower idle CPU** |
| **Broker CPU Efficiency** | **3.55 µs/rec** *(incl. S3 upload/compact/GC)* | 3.75 µs/rec | **5.4% less CPU/record** |
| **Peak Broker RAM** | **891 MiB** | 1,049 MiB *(JVM heap alone)* | **Zero GC pauses** |
| **OS Thread Count** | **15 threads** | 111 threads | **7.4× fewer threads** |
| **Local Broker Disk Used** | **19 MiB** *(984 WAL segs pruned)* | 7.9 GiB | **426× smaller local disk** |
| **Consumer Group Rebalance** | **380 ms** | 3,408 ms | **9.0× faster rebalance** |
| **S3 Lifecycle Work Done** | **53,375 uploads · 208 compactions · 47,512 expired (65.1 GB)** | Local disk only | **0 restarts / 0 OOMs** |

### 2. Dual-Consumer Cold S3 Endurance Soak After Full WAL Disk Wipe (360s)

Dataset: `2,000,000 × 1 KiB` records (`1.95 GiB`, 4× `BlockCache` capacity, 8 partitions). Local WAL is wiped completely before consumption so **100% of reads stream cold from S3** with full hardware CRC32C verification:

| Metric (360s 2× Consumers) | oxideMq (Cold S3Stream) | Apache Kafka `4.4.0` (Local Page Cache) | Result |
| :--- | :--- | :--- | :--- |
| **Total Delivered** | **84,000,000 rec (80.11 GiB)** | 82,000,000 rec (78.20 GiB) | **+2.4% more data delivered** |
| **Kernel NIC TX Wire Rate** | **240.95 MB/s (1.928 Gbps)** | 235.00 MB/s (1.880 Gbps) | **Matches/beats local `sendfile()`** |
| **Local Broker Disk Used** | **5.5 KiB** *(metadata only)* | 2.0 GiB | **True diskless cold streaming** |
| **Stability** | **0 restarts / 0 OOMs** | 0 restarts / 0 OOMs | Bounded single-flight `BlockCache` |

### 3. Footprint Comparison vs. AutoMQ 3.9.1 (JVM S3 Broker)

| Resource & Boot Metric | oxideMq (Pure Rust) | AutoMQ 3.9.1 (`automqinc/automq`) | oxideMq Advantage |
| :--- | :--- | :--- | :--- |
| **Idle Memory (RSS)** | **4.98 MiB** | 11,960 MiB (11.68 GiB) | **> 2,400× lower memory** |
| **Initial Partition Ready** | **178 ms** | 13,404 ms (13.4 s) | **75× faster readiness** |
| **Idle CPU Utilization** | **0.00%** | 5.15% | **Zero idle CPU** |
| **OS Thread Count** | **9–15 threads** | 214 threads | **14–24× fewer threads** |

### 4. `v1.0.0` Real NVMe Disk-Backed S3 & Multi-Broker Scale-Out Qualification

Verified against real POSIX NVMe disk-backed S3 (**VersityGW v1.12.0** on NVMe SSD, 8-core/16-thread AMD Ryzen 7 5800H, 28 GiB RAM, `oxidemq-bench --cluster` with strict `KafkaErrorCode::None` validation on every batch, 1 KiB records, batch size 50):

| Qualification Workload (Real NVMe Disk-Backed S3) | Records | Throughput | Bandwidth | P50 / P99 Latency | Errors | Notes & Lifecycle Telemetry |
| :--- | ---: | ---: | ---: | ---: | ---: | :--- |
| **1-Broker Async `FileWal` + S3 + Compaction** | 3,600,000 (3.52 GiB) | **731,438 rec/s** | **714.29 MB/s** | **0.61 ms / 3.48 ms** | **0** | 12.63 MiB idle RSS; 12 compactions |
| **3-Broker Scale-Out on Shared S3 (`4/4/4` parts)** | 3,600,000 (3.52 GiB) | **620,319 rec/s** *(shared 1 NVMe)* | **605.78 MB/s** | **0.67 ms / 3.09 ms** | **0** | **100% (3,517.8 MiB) flushed to S3** across 3 nodes (`3,273` uploads, `48` compactions, `54` WAL segs purged, `13.1–13.5 MiB` idle RSS/node) |
| **3-Broker Zero-RPO Sync S3 (`acks=-1`, `SYNC_ACKS_ALL=true`)** | 60,000 (58.59 MiB) | **123,080 rec/s** | **120.20 MB/s** | **4.64 ms / 7.31 ms** | **0** | Every batch synchronously written via S3 `If-None-Match` + `manifest.json` CAS (`400/400/400` per node, `41.8 MiB` RSS) |
| **1-Broker Durable `FileWal` (`fsync=true`) + S3** | 360,000 (351.56 MiB) | **42,026 rec/s** | **41.04 MB/s** | **14.06 ms / 23.46 ms** | **0** | Single WAL fsync pipeline |
| **3-Broker Durable `FileWal` (`fsync=true`) + S3** | 360,000 (351.56 MiB) | **70,442 rec/s (+67.6%)** | **68.79 MB/s** | **7.48 ms / 15.84 ms (-46.8% P50)** | **0** | +67.6% throughput & -46.8% P50 latency even sharing 1 NVMe SSD |
| **Single-Node In-Memory Hot-Path Regression Check** | 3,200,000 (3.13 GiB) | **3,510,241 rec/s** | **3,427.97 MB/s (27.42 Gbps)** | **0.20 ms / 0.36 ms** | **0** | Zero single-node hot-path regression |
| **3-Broker Chaos: Hard `SIGKILL` Failover + Rebalance** | 132 verified msgs | **5.28 s failover** *(5s TTL)* | Zero-RPO S3 | — | **0 lost** | 120/120 pre-kill records recovered from S3, live duplicate `node_id` rejected (exit 1), `POST /_oxidemq/cluster/rebalance` restored `4/4/4`, `DeleteTopics` left 0 S3 orphans |

---

## 🏛️ Workspace Architecture

```text
oxideMq/
├── Cargo.toml                      # Workspace root (8 crates), fat-LTO release profile
├── rust-toolchain.toml             # Pinned Rust 1.101.0 toolchain
├── .cargo/config.toml              # Cargo 1.100+ 3-day registry cooldown
├── Dockerfile                      # Multi-arch Debian slim container
├── crates/
│   ├── oxidemq-core/               # Shared types, errors, OxideConfig, AlignedBuffer, hardware CRC32C
│   ├── oxidemq-wal/                # Write-Ahead Log framing, MemoryWal, FileWal, pruning, crash recovery
│   ├── oxidemq-s3stream/           # S3Stream, 32-shard LogCache, 16-shard BlockCache, Uploader, Compactor, Retention GC
│   ├── oxidemq-protocol/           # Pure-Rust zero-copy Kafka wire protocol (35 APIs, KIP-227/516/848)
│   ├── oxidemq-broker/             # BrokerEngine, ClusterState, GroupCoordinator, Txns, SASL, ACLs, SchemaRegistry, ChaosEngine, BrokerMetrics
│   ├── oxidemq-server/             # `oxidemq` daemon (:9092, :9093, :8081, :8082), OTLP exporter, Web Console
│   ├── oxidemq-benchmarks/         # Criterion micro/macro benchmarks + `oxidemq-bench` load generator
│   └── oxidemq-compat-tests/       # Pure-Rust protocol & Testcontainers compatibility suites
├── compat/java-testcontainers/     # Official Apache Kafka Java client JUnit 5 Testcontainers suite
└── docs/                           # GitHub Pages site, API status, roadmap, technical docs
```

---

## 📊 Criterion Microbenchmark Highlights

| Component | Operation | Verified Result |
|---|---|---|
| **Hardware CRC32C** | SSE4.2 / ARMv8 CRC | **31.5 GiB/s** |
| **WAL Framing** | Encode / Decode | **18.4 GiB/s** |
| **WAL Crash Recovery** | Segment Scan | **4.83 GiB/s** (~4.9M rec/s) |
| **Tier 1 `LogCache`** | Tail Read Hit | **40.4 ns** (**23.55 GiB/s**) |
| **Wire Protocol** | Request Header Decode | **7.09 ns** (~141M ops/s/core) |
| **Broker Engine** | 16 KiB Produce Batch | **2.92 µs** (**5.22 GiB/s**) |
| **Chaos Fast Path** | Atomic Disabled Check | **6.84 ns** (~146M checks/s) |
| **Cold Start** | Storage & State Engine Boot | **2.42 µs** |

---

## 🐳 Running with Docker

Pre-built multi-arch (`linux/amd64`, `linux/arm64`) images are published to Docker Hub:

```bash
docker run -d \
  --name oxidemq \
  -p 9092:9092 \
  -p 9093:9093 \
  -p 8081:8081 \
  -p 8082:8082 \
  ehlers320/oxidemq:latest
```

- **Kafka Wire Protocol (PLAINTEXT)**: `127.0.0.1:9092`
- **Kafka Wire Protocol (SSL/TLS)**: `127.0.0.1:9093`
- **Confluent Schema Registry v1**: `http://127.0.0.1:8081`
- **Embedded Web Console & Admin API**: `http://127.0.0.1:8082`

---

## ⚙️ Configuration & Environment Variables

### S3Stream, WAL, Compaction & Retention GC

```bash
oxidemq start \
  --host 0.0.0.0 \
  --kafka-port 9092 \
  --admin-port 8082 \
  --wal-dir /var/lib/oxidemq/wal \
  --s3-endpoint http://s3-backend:4566 \
  --s3-bucket oxidemq-bucket \
  --s3-region us-east-1
```

| Environment Variable | Default | Purpose |
|---|---|---|
| `OXIDEMQ_WAL_DIR` | *(in-memory)* | Local `FileWal` directory (segments pruned automatically after S3 upload) |
| `OXIDEMQ_S3_ENDPOINT` / `OXIDEMQ_S3_BUCKET` | *(in-memory)* | S3 or S3-compatible endpoint and bucket name |
| `OXIDEMQ_LOG_CACHE_BYTES` | `256 MiB` | Tier 1 sharded hot-tail cache capacity |
| `OXIDEMQ_BLOCK_CACHE_BYTES` | `512 MiB` | Tier 2 sharded single-flight cold S3 cache capacity |
| `OXIDEMQ_S3_MAX_CONCURRENT_GETS` | `4` | Global concurrency cap on cold S3 object downloads |
| `OXIDEMQ_S3_COMPACT_TARGET_BYTES` | `32 MiB` | Target size for background S3 object compaction |
| `OXIDEMQ_RETENTION_MS` | `-1` (unlimited) | Default time-based S3 object retention (overridable per topic via `AlterConfigs`) |
| `OXIDEMQ_RETENTION_BYTES` | `-1` (unlimited) | Default per-partition size-based S3 retention (overridable per topic via `AlterConfigs`) |
| `OXIDEMQ_RETENTION_CHECK_INTERVAL_SECS` | `30` | Background S3 retention reaper interval |
| `OXIDEMQ_CLUSTER_MODE` | `false` | Enable multi-broker S3-CAS stateless compute coordination (requires S3 configured) |
| `OXIDEMQ_NODE_ID` | `1` | Unique numeric broker ID within the cluster |
| `OXIDEMQ_CLUSTER_ID` | `oxidemq-cluster-1` | Shared cluster identifier enforced via S3 topology validation |
| `OXIDEMQ_ADVERTISED_HOST` / `OXIDEMQ_ADVERTISED_PORT` | `127.0.0.1` / `9092` | Externally reachable broker endpoint advertised in `Metadata` & `FindCoordinator` |
| `OXIDEMQ_CLUSTER_LEASE_MS` | `15000` | Monotonic peer failover lease TTL in milliseconds (minimum `3000`) |
| `OXIDEMQ_CLUSTER_HEARTBEAT_MS` | `3000` | Per-broker S3 lease heartbeat interval in milliseconds |
| `OXIDEMQ_S3_SYNC_ACKS_ALL` | `false` | When `true`, `Produce` with `acks=-1` synchronously flushes to S3 + manifest CAS before acking (zero-RPO mode) |

### Multi-Broker Stateless Cluster Quickstart (3 Nodes on Shared S3)

```bash
# Start 3 stateless brokers pointing at the same S3 bucket (no ZooKeeper/etcd/Raft required)
for i in 1 2 3; do
  OXIDEMQ_CLUSTER_MODE=true \
  OXIDEMQ_NODE_ID=$i \
  OXIDEMQ_CLUSTER_ID=prod-cluster \
  OXIDEMQ_S3_ENDPOINT=http://s3-backend:9000 \
  OXIDEMQ_S3_BUCKET=oxidemq-prod \
  OXIDEMQ_WAL_DIR=/var/lib/oxidemq/wal-$i \
  OXIDEMQ_ADVERTISED_HOST=127.0.0.1 \
  OXIDEMQ_ADVERTISED_PORT=$((9091 + i)) \
  oxidemq start --kafka-port $((9091 + i)) --admin-port $((8081 + i)) \
    --enable-ssl false --enable-schema-registry false &
done

# Check readiness (returns 503 if S3 lease expires) & rebalance after scaling out
curl http://127.0.0.1:8082/_oxidemq/ready
curl -X POST http://127.0.0.1:8082/_oxidemq/cluster/rebalance
```

### Observability: Prometheus `/metrics` & Optional Fail-Open OTLP

Built-in metrics are always available with zero extra config on the Admin port (`:8082`):

```bash
# Scrape Prometheus / OpenMetrics text exposition directly
curl http://127.0.0.1:8082/metrics
curl http://127.0.0.1:8082/_oxidemq/metrics

# Or fetch structured JSON telemetry
curl http://127.0.0.1:8082/_oxidemq/metrics?format=json
```

Optional push-based OTLP/HTTP JSON log & metrics export:

```bash
# Export structured logs to Loki or an OTel Collector and 31 metrics every 10s
OXIDEMQ_OTLP_ENDPOINT="http://loki:3100/otlp" \
OXIDEMQ_OTLP_METRICS_ENDPOINT="http://otel-collector:4318" \
OXIDEMQ_OTLP_METRICS_INTERVAL_SECS=10 \
oxidemq start
```

If either OTLP endpoint is unreachable or unresolvable, `oxideMq` still starts immediately, logs rate-limited diagnostics to stdout, and never blocks the Kafka hot path.

---

## 🧪 Testcontainers Support (Java & Rust)

### Java (`compat/java-testcontainers`)

```java
@Testcontainers
class MyServiceIntegrationTest {

    @Container
    static final OxideMqContainer oxidemq = new OxideMqContainer();

    @Test
    void testKafkaProduce() throws Exception {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, oxidemq.getBootstrapServers());
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());

        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            producer.send(new ProducerRecord<>("my-topic", "key", "val")).get();
        }
    }
}
```

### Rust (`testcontainers` crate)

```rust
use testcontainers::runners::AsyncRunner;
use testcontainers::GenericImage;

let image = GenericImage::new("ehlers320/oxidemq", "latest")
    .with_exposed_port(9092.tcp())
    .with_exposed_port(8082.tcp());
let container = image.start().await.unwrap();
let kafka_port = container.get_host_port_ipv4(9092.tcp()).await.unwrap();
```

---

## 🖥️ Built-In Services & Security

- **Embedded Web Console (`:8082`)**: Zero-dependency dark-mode live dashboard with Produce/Fetch throughput, `Fetch` long-polls, S3 uploads/compactions/retention GC, WAL pruning, Tier 1/Tier 2 cache hit-rate & occupancy bars, searchable partition watermarks, consumer group member & per-partition lag breakdown, Chaos Fault Injection (`Produce`, `Fetch`, `Wal`, `S3Storage`), and deterministic state snapshot dump/restore.
- **Confluent Schema Registry v1 (`:8081`)**: Avro, Protobuf, and JSON Schema registration, compatibility checks, and optional wire magic-byte validation (`--enable-schema-validation true`).
- **SASL Authentication**: `PLAIN`, `SCRAM-SHA-256`, and `SCRAM-SHA-512` over PLAINTEXT or TLS (`--enable-sasl --require-sasl --sasl-users "alice=secret"`).
- **Kafka ACLs (RBAC)**: `DescribeAcls`, `CreateAcls`, `DeleteAcls` with Deny precedence, literal & prefixed resource patterns, and super-user bypass (`--enable-acls --super-users "User:admin"`).

---

## 🧪 Verification & Development

```bash
# Formatting check (required by CI)
cargo fmt --all -- --check

# Strict Clippy check (required by CI)
RUSTFLAGS="-D warnings" cargo clippy --workspace --all-targets --all-features

# Run all unit and integration tests across the workspace
cargo test --workspace --all-targets

# Build stripped fat-LTO release binary
cargo build --release -p oxidemq-server

# Run comparative Criterion benchmarks
cargo bench -p oxidemq-benchmarks --bench phase6_comparative
```

---

## 📜 License & Clean-Room Heritage

- Dual-licensed under [Apache License, Version 2.0](LICENSE-APACHE) or [MIT License](LICENSE-MIT) at your option.
- Clean-room attribution details and independent engineering verification are documented in [NOTICE](NOTICE).
