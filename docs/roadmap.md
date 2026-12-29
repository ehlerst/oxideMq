# oxideMq — Engineering Roadmap

## Released Milestones (`v0.1.0` – `v0.7.1`)

### Core Engine & Wire Protocol
- **Rust 1.101.0 Speed-First Toolchain:** Fat LTO (`codegen-units = 1`, `trim-paths = "all"`), `#[optimize(speed)]` hot paths, and runtime-detected hardware CRC32C (`x86_64` SSE4.2 / `aarch64` ARMv8 CRC + Slicing-by-8 fallback).
- **34 Kafka Binary Wire Protocol APIs:** Zero-copy `Bytes`/`BytesMut` framing covering `Produce`, `Fetch`, `Metadata`, `ListOffsets`, `ApiVersions`, full Classic Consumer Groups (`JoinGroup` v0–v5, `SyncGroup` v0–v3, `Heartbeat` v0–v3, `LeaveGroup` v0–v3, `OffsetCommit`, `OffsetFetch`, `FindCoordinator`), Transactions (`InitProducerId`, `AddPartitionsToTxn`, `AddOffsetsToTxn`, `EndTxn`), Admin (`CreateTopics`, `DeleteTopics`, `CreatePartitions`, `DeleteRecords`, `DescribeConfigs`, `AlterConfigs`, `ListGroups`, `DescribeGroups`, `DeleteGroups`), Security (`SaslHandshake`, `SaslAuthenticate`, `DescribeAcls`, `CreateAcls`, `DeleteAcls`), and legacy controller compatibility APIs.
- **Zero-Copy Vectored `Fetch` & Async Long-Polling (`v0.6.1`–`v0.7.0`):** `write_vectored` (`writev`) streaming directly from `LogCache`/`BlockCache` slices with per-stream Dekker-safe `tokio::sync::Notify` long-polling (`max_wait_ms` / `min_bytes`), cutting idle consumer broker CPU by **94.4×** vs Apache Kafka `4.4.0`.

### S3Stream Storage, Durability & Lifecycle
- **FileWal + Automatic WAL Segment Pruning (`v0.2.0`–`v0.5.0`):** Vectored `FileWal` writes with streaming hardware CRC32C framing, async background `S3Uploader`, and automatic pruning of uploaded WAL segments.
- **Crash & Stateless S3 Recovery (`v0.5.0`):** Atomic local + S3-mirrored cluster metadata checkpoints (with dirty-version tracking for zero idle churn), automatic S3 `.data` / `.compacted.data` discovery, and unuploaded WAL replay on boot — allowing full broker recovery even after total local disk wipe.
- **Dual-Tier Sharded Caching (`v0.2.3`, `v0.6.1`):** 32-shard `LogCache` (Tier 1 hot tail) + 16-shard single-flight `BlockCache` (Tier 2 cold S3 objects with `OXIDEMQ_S3_MAX_CONCURRENT_GETS` concurrency cap, non-competing prefetch, and cross-shard eviction).
- **Background S3 Compaction & Retention GC (`v0.5.0`, `v0.7.0`):** Automatic merging of small S3 objects into compacted segments (`OXIDEMQ_S3_COMPACT_TARGET_BYTES`), plus time- and size-based S3 object expiration (`retention.ms` / `retention.bytes`, per-topic `AlterConfigs` overrides, and `log_start_offset` advancement).

### Security, Ecosystem & Observability
- **Built-In Services:** PLAINTEXT (`:9092`), TLS/SSL (`:9093`), Confluent Schema Registry v1 (`:8081`), and Embedded Admin API + Web Console (`:8082`) with Chaos Fault Injection and deterministic state snapshots.
- **Fail-Open OTLP/HTTP JSON Observability (`v0.3.0`, `v0.4.0`, `v0.7.0`):** Zero-dependency async OTLP log exporter and 27-metric OTLP metrics exporter compatible with OpenTelemetry collectors and Grafana Loki, with non-blocking hot paths and fail-open startup.
- **Verified 360-Second 2.5 GbE Endurance Benchmarks (`v0.6.1`, `v0.7.0`):** Sustained 6-minute overlapping producer/consumer soaks verified against kernel NIC counters and systemd cgroups, outperforming Apache Kafka `4.4.0` in both cold S3 streaming and live tailing + retention GC workloads with **426× smaller local disk footprint** and **0 restarts/OOMs**.

---

## Upcoming Roadmap

### Next Up (`v0.8.0`) — Embedded Admin Console & `/_oxidemq/metrics`
- Expose `/_oxidemq/metrics` (JSON + Prometheus/OpenMetrics text format) covering all broker throughput, S3 upload/compaction/retention GC, `LogCache`/`BlockCache` hit-rate, `Fetch` long-poll, WAL pruning, and process memory metrics.
- Upgrade the zero-dependency embedded dark-mode Web Console (`:8082`) with live telemetry cards, cache efficiency bars, per-partition `log_start_offset` / `high_watermark` / depth views, and detailed consumer group members & partition lag tracking.

### Kafka 4.x Protocol Modernization (`v0.9.0`)
- **KIP-848 (`ConsumerGroupHeartbeat`, API key 68):** Native Kafka 4.x server-side consumer group protocol alongside existing Classic `JoinGroup`/`SyncGroup` support.
- **KIP-227 Incremental Fetch Sessions (`Fetch` v7–v11):** Stateful incremental fetch sessions for high-efficiency polling across 100+ partition workloads.

### Production Scale & Multi-Broker Compute (`v1.0.0`)
- **Disk-Backed S3 Backend Qualification:** Full multi-tens-of-GB endurance testing against real disk-backed S3 backends (MinIO, Garage, AWS S3) including real range-read tail latency profiling and SigV4 edge cases.
- **Multi-Broker Stateless Compute Scale-Out:** Shared metadata coordination (S3 conditional `PutObject` ETag/CAS or external consensus) so multiple stateless `oxidemq` compute nodes can horizontally serve partitions from the same S3 bucket with instant failover.
