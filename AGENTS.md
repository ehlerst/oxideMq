# AGENTS.md — oxideMq Engineering & Agent Guide

This document provides repository architecture, toolchain requirements, performance invariants, and workflow conventions for AI coding agents and human contributors working on **oxideMq**.

---

## 1. Project Overview

**oxideMq** is an ultra-fast, diskless, Apache Kafka® wire-compatible streaming broker written in **100% pure Rust**. It decouples compute and storage by streaming record batches to Amazon S3 (or S3-compatible object storage such as RustStack) via `S3Stream`, backed by a Write-Ahead Log (WAL) and dual-tier caching (`LogCache` + `BlockCache`).

A single standalone `oxidemq` binary serves:
- **Kafka Wire Protocol (PLAINTEXT)**: port `9092`
- **Kafka Wire Protocol (SSL/TLS)**: port `9093`
- **Confluent Schema Registry v1**: port `8081`
- **Embedded Web Console & Admin/Chaos API**: port `8082`

### Core Performance & Footprint Invariants
Always protect these headline characteristics when making changes:
- **Idle RSS**: ~4.78–4.98 MiB (avoid eager global pre-allocations or heavyweight background threads).
- **Cold Start**: Microsecond storage/state boot (~2.42 µs) and sub-200 ms first-produce readiness.
- **Zero-GC Deterministic Latency**: Zero-copy `Bytes`/`BytesMut` framing and RAII deallocation with no stop-the-world pauses.
- **Hot-Path Throughput**: Hardware-accelerated CRC32C (`x86_64` SSE4.2 / `aarch64` ARMv8 CRC), zero-copy Kafka protocol framing, and lock-free chaos fast-path checks (`AtomicBool`).

---

## 2. Toolchain & Rust 1.101.0 Conventions

- **Rust Version**: **1.101.0**, pinned in `rust-toolchain.toml`, declared as `rust-version = "1.101.0"` in `[workspace.package]` (inherited by all workspace crates), and enforced across all GitHub Actions workflows. Do not introduce nightly-only `#![feature(...)]` gates.
- **Speed-First Optimizations & Hardware Intrinsics (Rust 1.101.0)**:
  - **Prioritize runtime throughput and tail latency over binary size.** Do not annotate runtime paths with `#[optimize(size)]`.
  - Use `#[optimize(speed)]` on hot data-plane paths: CRC32C & aligned buffer copies (`oxidemq-core/src/bytes_util.rs`), WAL framing & `MemoryWal` (`oxidemq-wal`), Kafka TCP codec/headers/varint parser (`oxidemq-protocol`), `LogCache`/`BlockCache`/`S3Stream` (`oxidemq-s3stream`), `Partition`, `ClusterState`, `ChaosEngine::check_fault`, and `BrokerEngine` request/frame/connection dispatch (`oxidemq-broker`).
  - Use `#[inline]` on hot `async fn` entrypoints (`BrokerEngine::process_connection`), which Rust 1.101.0 applies to the generated `poll` method.
  - Keep `BrokerEngine::process_connection` and `handle_connection_frame_into` zero-copy / buffer-reusing (`BytesMut` + `read_buf`, in-place 4-byte length prefix patching) and `Partition::patch_record_batches` zero-copy via `Bytes::try_into_mut` with early non-v2 bypass.
  - `oxidemq-core/src/bytes_util.rs` leverages Rust 1.101.0's `#[inline(always)]` + `#[target_feature]` support for hardware-accelerated SSE4.2 (`x86_64`) and ARMv8 CRC (`aarch64`) CRC32C checksums with runtime feature detection and a compile-time Slicing-by-8 fallback.
- **Supply-Chain Cooldown**: `.cargo/config.toml` sets `[registry] global-min-publish-age = "3 days"` (Cargo 1.100+ / RFC 3923) so `cargo update` ignores newly published crate versions until they have aged 3 days.
- **Release Profile (`Cargo.toml`)**:
  ```toml
  [profile.release]
  opt-level = 3
  lto = "fat"
  codegen-units = 1
  panic = "abort"
  strip = true
  trim-paths = "all"
  ```
  Full cross-crate LTO (`lto = "fat"`) with `codegen-units = 1` maximizes cross-crate inlining and dead-code elimination across all 8 workspace crates, while Cargo 1.101.0's `trim-paths = "all"` strips embedded absolute host paths for smaller, reproducible binaries.

---

## 3. Workspace Layout

```text
.
├── Cargo.toml                         # Workspace root (8 crates), shared deps, fat-LTO release & bench profiles
├── rust-toolchain.toml                # Pinned Rust 1.101.0 toolchain (clippy, rustfmt)
├── .cargo/config.toml                 # Cargo 1.100+ registry min-publish-age cooldown
├── Dockerfile                         # Minimal Debian slim image wrapping docker-bin/${TARGETARCH}/oxidemq
├── Makefile                           # Build, test, lint, benchmark, and Docker shortcuts
├── crates/
│   ├── oxidemq-core/                  # Shared types, errors, OxideConfig, AlignedBuffer, hardware CRC32C
│   ├── oxidemq-wal/                   # Write-Ahead Log framing, MemoryWal, FileWal, segments, crash recovery
│   ├── oxidemq-s3stream/              # S3Stream storage, LogCache (Tier 1), BlockCache (Tier 2), Uploader, Compactor
│   ├── oxidemq-protocol/              # Pure-Rust zero-copy Kafka wire protocol codec, headers, varints, messages
│   ├── oxidemq-broker/                # BrokerEngine, ClusterState, Partition, GroupCoordinator, Transactions, SASL, ACLs, SchemaRegistry, ChaosEngine
│   ├── oxidemq-server/                # `oxidemq` CLI & daemon (Kafka 9092, TLS 9093, Schema Registry 8081, Admin/UI 8082)
│   ├── oxidemq-benchmarks/            # Criterion micro/macro benchmarks (Phases 0–10) + `oxidemq-bench` load generator
│   └── oxidemq-compat-tests/          # Pure-Rust broker/protocol and Testcontainers compatibility suites
├── compat/
│   └── java-testcontainers/           # Official Apache Kafka Java client JUnit 5 Testcontainers suite
├── docs/                              # GitHub Pages SEO site (`index.html`, `styles.css`, `sitemap.xml`, `robots.txt`, `architecture.svg`) + markdown specs
└── .github/workflows/                 # CI (`ci.yml`), multi-arch Docker release (`release.yml`), comparative benchmarks (`compare-alternatives.yml`)
```

---

## 4. Architecture & Correctness Invariants

1. **Zero-Copy Protocol & Framing (`oxidemq-protocol`)**:
   - Keep `KafkaFrameCodec`, `RequestHeader`, `ResponseHeader`, and `KafkaDecoder`/`KafkaEncoder` operating directly on `Bytes` / `BytesMut` slices without unnecessary intermediate `Vec<u8>` copies.
   - Preserve `MAX_KAFKA_FRAME_SIZE` (100 MiB) and negative frame length validation.
2. **Broker Dispatch & Chaos Fast Path (`oxidemq-broker`)**:
   - `ChaosEngine::check_fault` checks `self.enabled.load(Ordering::Relaxed)` first so disabled chaos injection avoids acquiring `self.rules.read()`.
   - When adding or modifying Kafka API keys, keep `ApiKey`, `ApiVersions` supported version ranges, and `BrokerEngine::handle_connection_request` routing in sync.
   - Maintain SASL authentication gating (`is_sasl_required()`) and ACL authorization checks before executing protected operations.
3. **WAL & Storage Durability (`oxidemq-wal`, `oxidemq-s3stream`)**:
   - Every `WalRecord` frame carries `WAL_MAGIC` (`0x5F57414C`) and a CRC32C checksum over `seq..payload`; never weaken checksum verification in `WalRecord::decode`.
   - `AlignedBuffer` must preserve power-of-two alignment (default 4096 bytes) for `O_DIRECT` safety; document `// Safety:` invariants on every `unsafe` block.
4. **Admin & Control-Plane Isolation (`oxidemq-server`)**:
   - Admin routes (`/_oxidemq/health`, `/_oxidemq/version`, `/_oxidemq/status`, `/_oxidemq/state/*`, `/_oxidemq/chaos/*`, `/_oxidemq/advertised`, `/` UI) and Schema Registry HTTP routes must stay isolated from the Kafka TCP hot path.

---

## 5. Essential Commands

CI enforces `RUSTFLAGS="-D warnings"`, `cargo fmt --all -- --check`, and `cargo clippy --workspace --all-targets --all-features`. Run these before committing:

```bash
# Formatting check (required by CI)
cargo fmt --all -- --check

# Strict Clippy check (required by CI)
RUSTFLAGS="-D warnings" cargo clippy --workspace --all-targets --all-features

# Run all unit and integration tests across the workspace
cargo test --workspace --all-targets

# Build stripped fat-LTO release binary
cargo build --release -p oxidemq-server

# Run local broker daemon (Kafka :9092, TLS :9093, Schema Registry :8081, Admin :8082)
RUST_LOG=info cargo run -p oxidemq-server -- start

# Run Testcontainers integration tests (requires Docker)
RUN_TESTCONTAINERS=1 cargo test -p oxidemq-compat-tests --test container_test

# Run comparative Criterion benchmarks
cargo bench -p oxidemq-benchmarks --bench phase6_comparative

# Update dependencies (respects 3-day registry cooldown in .cargo/config.toml)
cargo update
```

---

## 6. CI / GitHub Actions Workflows

All Rust workflows are pinned to Rust **1.101.0**:
- `.github/workflows/ci.yml`: Runs `cargo fmt --all -- --check`, `cargo clippy --workspace --all-targets --all-features` (`RUSTFLAGS="-D warnings"`), `cargo test --workspace --all-targets`, Rust Testcontainers, and the official Apache Kafka Java client Testcontainers suite (`compat/java-testcontainers`).
- `.github/workflows/release.yml`: Runs workspace tests, cross-compiles `x86_64-unknown-linux-gnu` and `aarch64-unknown-linux-gnu`, and builds/pushes the multi-arch Docker image `ehlers320/oxidemq` on pushes to `main` and `v*` tags.
- `.github/workflows/compare-alternatives.yml`: Smoke-tests Phase 6 & Phase 7 comparative Criterion benchmarks and generates the architectural comparison matrix.

---

## 7. Docs, SEO & Release Checklist

GitHub Pages serves **`main` → `/docs`** (`https://ehlerst.github.io/oxideMq/`):
1. Ensure working tree is clean on `main` and `cargo fmt --all -- --check`, `RUSTFLAGS="-D warnings" cargo clippy --workspace --all-targets --all-features`, and `cargo test --workspace --all-targets` all pass.
2. When bumping `[workspace.package].version` in `Cargo.toml`, refresh `Cargo.lock` (`cargo check --workspace`), update `"softwareVersion"` in `docs/index.html` JSON-LD, and update `<lastmod>` in `docs/sitemap.xml`.
3. Commit on `main` and push (`git push origin main`), and optionally tag `vX.Y.Z` (`git tag vX.Y.Z && git push origin vX.Y.Z`) to publish versioned multi-arch Docker images via `.github/workflows/release.yml`.
