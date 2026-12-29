# oxideMq — Engineering Roadmap

## Released Milestones (`v0.1.0` – `v1.0.0`)

### Core Engine & Wire Protocol
- **Rust 1.101.0 Speed-First Toolchain:** Fat LTO (`codegen-units = 1`, `trim-paths = "all"`), `#[optimize(speed)]` hot paths, and runtime-detected hardware CRC32C (`x86_64` SSE4.2 / `aarch64` ARMv8 CRC + Slicing-by-8 fallback).
- **35 Kafka Binary Wire Protocol APIs (Kafka 4.x Ready):** Zero-copy `Bytes`/`BytesMut` framing covering `Produce`, `Fetch` (`v0–v11` with KIP-227 incremental sessions), `Metadata` (`v0–v12` with KIP-516 deterministic Topic UUIDs), `ListOffsets`, `ApiVersions`, **KIP-848 Next-Gen Consumer Groups** (`ConsumerGroupHeartbeat` API key 68 with server-side cooperative `uniform`/`range` assignment), full Classic Consumer Groups (`JoinGroup` v0–v5, `SyncGroup` v0–v3, `Heartbeat` v0–v3, `LeaveGroup` v0–v3, `OffsetCommit`, `OffsetFetch`, `FindCoordinator`), Transactions, Admin, Security (`SaslHandshake`, `SaslAuthenticate`, `Describe/Create/DeleteAcls`), and legacy controller compatibility APIs.
- **Zero-Copy Vectored `Fetch` & Async Long-Polling (`v0.6.1`–`v0.7.0`):** `write_vectored` (`writev`) streaming directly from `LogCache`/`BlockCache` slices with per-stream Dekker-safe `tokio::sync::Notify` long-polling (`max_wait_ms` / `min_bytes`), cutting idle consumer broker CPU by **94.4×** vs Apache Kafka `4.4.0`.

### S3Stream Storage, Durability & Lifecycle
- **FileWal + Automatic WAL Segment Pruning (`v0.2.0`–`v0.5.0`):** Vectored `FileWal` writes with streaming hardware CRC32C framing, async background `S3Uploader`, and automatic pruning of uploaded WAL segments.
- **Crash & Stateless S3 Recovery (`v0.5.0`):** Atomic local + S3-mirrored cluster metadata checkpoints (with dirty-version tracking for zero idle churn), automatic S3 `.data` / `.compacted.data` discovery, and unuploaded WAL replay on boot — allowing full broker recovery even after total local disk wipe.
- **Dual-Tier Sharded Caching (`v0.2.3`, `v0.6.1`):** 32-shard `LogCache` (Tier 1 hot tail) + 16-shard single-flight `BlockCache` (Tier 2 cold S3 objects with `OXIDEMQ_S3_MAX_CONCURRENT_GETS` concurrency cap, non-competing prefetch, and cross-shard eviction).
- **Background S3 Compaction & Retention GC (`v0.5.0`, `v0.7.0`):** Automatic merging of small S3 objects into compacted segments (`OXIDEMQ_S3_COMPACT_TARGET_BYTES`), plus time- and size-based S3 object expiration (`retention.ms` / `retention.bytes`, per-topic `AlterConfigs` overrides, and `log_start_offset` advancement).

### Security, Ecosystem & Observability
- **Built-In Services:** PLAINTEXT (`:9092`), TLS/SSL (`:9093`), Confluent Schema Registry v1 (`:8081`), and Embedded Admin API + Web Console (`:8082`) with Chaos Fault Injection and deterministic state snapshots.
- **Prometheus `/metrics`, Fail-Open OTLP & Upgraded Admin Console (`v0.3.0`, `v0.4.0`, `v0.7.0`, `v0.8.0`):** Native `/metrics` and `/_oxidemq/metrics` (Prometheus/OpenMetrics text + `?format=json`), zero-dependency async OTLP/HTTP JSON log exporter (Grafana Loki / OTel collectors) and 31-metric OTLP metrics exporter, plus a live zero-dependency dark-mode Web Console (`:8082`) surfacing throughput, S3 uploads/compactions/retention GC, `LogCache`/`BlockCache` hit rates & occupancy, per-partition watermarks, and consumer group members & lag.
- **Verified 360-Second 2.5 GbE Endurance Benchmarks (`v0.6.1`, `v0.7.0`):** Sustained 6-minute overlapping producer/consumer soaks verified against kernel NIC counters and systemd cgroups, outperforming Apache Kafka `4.4.0` in both cold S3 streaming and live tailing + retention GC workloads with **426× smaller local disk footprint** and **0 restarts/OOMs**.

### Production Scale & Multi-Broker Stateless Compute (`v1.0.0` — Released)
- **Zero-Dependency S3-CAS Multi-Broker Coordination:** Linearizable `_oxidemq/cluster_topology.json` updates via S3 conditional writes (`If-None-Match` / `If-Match`), zero-contention per-broker lease heartbeats (`_oxidemq/leases/node-{id}.json`), clock-skew-immune local monotonic liveness detection, crashed-slot self-healing vs live duplicate `node_id` fail-fast rejection, and controlled scale-out rebalancing (`POST /_oxidemq/cluster/rebalance`).
- **Dual-Layer Split-Brain Fencing & Configurable Zero-RPO Durability:** Lock-free local monotonic lease fencing (`NotLeaderOrFollower` / `NotCoordinator`) paired with S3-side per-stream `manifest.json` CAS (`leader_epoch` + `committed_epoch_ends`) rejecting zombie uploads, compactions, retention deletions, and `DeleteRecords` truncations directly at S3, plus optional `OXIDEMQ_S3_SYNC_ACKS_ALL=true` synchronous S3 durability on `acks=-1`.
- **Real NVMe Disk-Backed S3 & 3-Broker Qualification:** Verified end-to-end against real POSIX NVMe disk-backed S3 (VersityGW v1.12.0) — 731k rec/s single-node async S3, 620k rec/s 3-broker shared-S3 with 100% S3 drain & WAL purging, 123k rec/s (4.64 ms P50) 3-broker zero-RPO sync S3, +67.6% throughput / -46.8% P50 latency on `fsync=true` 3-broker scale-out, and 5.28s hard `SIGKILL` failover with 0 lost records and 0 orphaned S3 objects on `DeleteTopics`.

---

## Future Post-1.0 Exploration
- **Cross-Broker Multi-Partition Transactions (`WriteTxnMarkers`):** Distributed 2PC marker fan-out across peer brokers for transactions spanning partitions led by different nodes.
- **Follower Read Replicas (KIP-392):** Rack-aware cold S3 tailing from nearby stateless compute nodes without cross-AZ transfer fees.
