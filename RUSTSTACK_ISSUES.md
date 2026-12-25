# 🛰️ RustStack Issue Tracker & Compatibility Matrix

> This document tracks AWS service features, edge cases, and API behaviors required by **oxideMq** that are either missing, partially implemented, or requested as enhancements in **RustStack** (`~/git/ruststack`).

---

## 📋 Integration Status Overview

| Service | Target Capability | Required for oxideMq | RustStack Support Status | Tracking / Notes |
|---|---|---|---|---|
| **S3** | `PutObject` & `aws-chunked` streaming | S3Stream batch uploads (`aws-sdk-s3`) | ✅ Supported (`ruststack-s3` `v0.6.1+`) | Verified `aws-chunked` decoding & trailer checksums |
| **S3** | `GetObject` with `Range` header | S3Stream historical / cold reads | ✅ Supported (`ByteRange` parser) | `Range: bytes=start-end` tested |
| **S3** | `DeleteObjects` (Multi-Object) | Compactor garbage collection | ✅ Supported (`DeleteObjects` XML) | Verified in `ruststack-s3` |
| **S3** | `ListObjectsV2` | Stream discovery & recovery | ✅ Supported | Continuation token supported |
| **S3** | `CompleteMultipartUpload` Checksums | Large compacted segment uploads | ✅ Supported (`ruststack-s3` `v0.8.0`) | Hardware SSE4.2/ARMv8 CRC32C, CRC32, SHA1, SHA256 & composite checksums |
| **S3** | S3 Express One Zone latency tier | Ultra-low latency WAL tier | ✅ Supported (`ruststack-s3`) | Resolved in Issue #RS-001 |

---

## 🔍 Logged Issues & Feature Requests

### Issue #RS-001: S3 Express One Zone / Directory Bucket Emulation
- **Component**: `ruststack-s3`
- **Type**: Feature Request
- **Description**: S3 Express One Zone delivers single-digit millisecond latency for append logs. Adding an optional low-latency in-memory directory bucket configuration to `ruststack-s3` will allow local stress-testing of S3-based WAL offloading under extreme IOPS without simulated round-trip overhead.
- **Impact on oxideMq**: Enables local high-throughput WAL replication testing directly against emulated S3 Express One Zone directory buckets (`--x-s3` suffix, `Bucket.Type = Directory`, `CreateSession` API authentication, and `EXPRESS_ONEZONE` storage class).
- **Status**: ✅ Resolved / Supported (`ruststack-s3`)
- **Verification & Benchmarks**:
  - Integration test suite: `crates/ruststack-compat-tests/tests/test_s3_express_and_checksums_compat.rs`
  - Criterion benchmark: 4 KB WAL record Put ~36.7 µs (~27,000 ops/sec), Get ~193 ns (>5M ops/sec)

---

## ⚖️ Architectural & Performance Comparison: RustStack S3 (`v0.8.0`) vs. MinIO

A comparative evaluation was performed between **RustStack S3 `v0.8.0`** (`~/git/ruststack`, Rust `1.101.0`, fat LTO, hardware CRC32C) and **MinIO** to validate tiering backends for oxideMq `S3Stream`:

| Metric / Dimension | RustStack S3 (`v0.8.0`) | MinIO (Enterprise / Standalone Node) | oxideMq Evaluation & Impact |
|---|---|---|---|
| **Runtime Footprint (Idle RSS)** | **~2.2–3.6 MiB** (`--services s3`) | **~245 MiB** | **~70–110× lighter**, matching oxideMq's sub-8 MiB broker ethos |
| **Binary Footprint** | **~6.4 MiB** (`--features s3`) / **14 MiB** (all 37 services) | ~100+ MiB | Ultra-lean single static binary |
| **Process Cold-Start** | **< 230 ms** | **~1,200 ms** | Instant container/process start enables rapid integration & wire tests |
| **Licensing** | **Apache 2.0 / MIT** | **GNU AGPLv3** | Permissive Apache-2.0 / MIT licensing |
| **S3 Express One Zone** | **✅ Supported** (Directory buckets `--x-s3`, `CreateSession`) | ❌ Unsupported | Enables sub-ms directory bucket append log tiering |
| **Streaming & Checksums** | ✅ `aws-chunked` streaming + hardware CRC32C, CRC32, SHA1, SHA256 | ✅ Full CRC32, CRC32C, SHA1, SHA256 | Verified live with `aws-sdk-s3` (`oxideMq v0.2.0` `S3Stream`) |
| **Byte-Range Reads** | ✅ Verified (`bytes=start-end`) | ✅ Verified | Parity on historical block and index seeks |
| **Deployment Mode** | Native Rust embedded crate or standalone daemon | External Go binary daemon | Runs zero-cost in-process, standalone LXC, or via Testcontainers |

### Identified Gaps & Findings
1. **Zero Blocking Gaps**: RustStack `v0.8.0` S3 satisfies all functional requirements for `oxideMq` `S3Stream` storage (`CreateBucket`, `PutObject` with `aws-chunked` streaming & trailer checksums, `GetObject` with Range headers, `ListObjectsV2`, `DeleteObjects`, and `CompleteMultipartUpload`), verified live under 2.5 GbE multi-client streaming (`oxideMq v0.2.0` + `FileWal` + live background `S3Stream` uploader, `>755 MiB` across `1,000+` immutable `.data` objects).
2. **Recommendation**: Default to **RustStack S3 (`v0.8.0+`)** for local development, CI workflows, and end-to-end S3Stream benchmarking due to its ~3.6 MiB idle RSS, hardware CRC32C acceleration, and permissive licensing. MinIO and Amazon S3 remain fully supported via standard S3 API compatibility.

---

## 🛠️ How to Report New Gaps
When a test or integration with `ruststack` fails due to an unsupported AWS operation or header:
1. Document the exact HTTP request, headers, and operation.
2. Note the expected AWS behavior according to official AWS S3 specifications.
3. Record the RustStack file and handler in `crates/ruststack-s3/src/handlers.rs`.
4. Provide a temporary workaround within `oxideMq` (e.g. fallback to standard API).
5. Append a new issue entry to this tracker.

