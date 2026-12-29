# Kafka Wire Protocol API Status

`oxideMq` implements **35 Apache Kafka® binary wire protocol API keys** in pure Rust (`oxidemq-protocol` + `oxidemq-broker`) using zero-copy `Bytes`/`BytesMut` framing, verified continuously against the official Apache Kafka Java client Testcontainers suite.

## Supported API Matrix

| API Key | Name | Versions | Category | Status | Notes |
|---:|---|---|---|---|---|
| 0 | `Produce` | `v0–v7` | Data Plane | Complete | Zero-copy RecordBatch v2, hardware CRC32C, WAL + S3Stream |
| 1 | `Fetch` | `v0–v11` | Data Plane | Complete | Zero-copy vectored `writev`, KIP-227 incremental Fetch sessions, async `max_wait_ms`/`min_bytes` long-polling, `log_start_offset` |
| 2 | `ListOffsets` | `v0–v5` | Data Plane | Complete | Earliest (`-2`), latest (`-1`), timestamp lookup |
| 3 | `Metadata` | `v0–v12` | Cluster | Complete | Flexible v9–v12, KIP-516 deterministic Topic UUIDs (v10+), auto topic creation, ACL `Describe` |
| 4 | `LeaderAndIsr` | `v0–v3` | Controller (Legacy) | Complete | Wire-compatible no-op in single-node S3Stream mode |
| 5 | `StopReplica` | `v0–v1` | Controller (Legacy) | Complete | Wire-compatible no-op in single-node S3Stream mode |
| 6 | `UpdateMetadata` | `v0–v2` | Controller (Legacy) | Complete | Wire-compatible no-op in single-node S3Stream mode |
| 7 | `ControlledShutdown` | `v0–v1` | Controller (Legacy) | Complete | Wire-compatible no-op in single-node S3Stream mode |
| 8 | `OffsetCommit` | `v0–v2` | Consumer Groups | Complete | Durable committed offset snapshots (local WAL + S3 mirror) |
| 9 | `OffsetFetch` | `v0–v5` | Consumer Groups | Complete | Partition-scoped and `topics: None` fetch-all support |
| 10 | `FindCoordinator` | `v0–v2` | Consumer Groups | Complete | Group & transaction coordinator discovery |
| 11 | `JoinGroup` | `v0–v5` | Consumer Groups | Complete | Multi-member async rebalance barrier, KIP-394 `MemberIdRequired`, static membership, protocol voting |
| 12 | `Heartbeat` | `v0–v3` | Consumer Groups | Complete | `RebalanceInProgress` signaling, `group_instance_id` support, session expiry |
| 13 | `LeaveGroup` | `v0–v3` | Consumer Groups | Complete | Single-member and v3 batched `members` leave |
| 14 | `SyncGroup` | `v0–v3` | Consumer Groups | Complete | Async leader-to-follower assignment distribution |
| 15 | `DescribeGroups` | `v0–v2` | Group Admin | Complete | Active members, protocol data, assignments, state machine |
| 16 | `ListGroups` | `v0–v2` | Group Admin | Complete | Lists all active/empty consumer groups |
| 17 | `SaslHandshake` | `v0–v1` | Security | Complete | `PLAIN`, `SCRAM-SHA-256`, `SCRAM-SHA-512` negotiation |
| 18 | `ApiVersions` | `v0–v3` | Discovery | Complete | Advertises all 35 supported API keys & version ranges |
| 19 | `CreateTopics` | `v0–v4` | Topic Admin | Complete | Partitions, configs (`retention.ms`, `retention.bytes`, etc.), `validate_only` |
| 20 | `DeleteTopics` | `v0–v3` | Topic Admin | Complete | Topic teardown & cache cleanup |
| 21 | `DeleteRecords` | `v0–v2` | Retention / Admin | Complete | KIP-107 `log_start_offset` advancement & cache eviction |
| 22 | `InitProducerId` | `v0–v4` | Transactions | Complete | Producer ID & epoch allocation |
| 24 | `AddPartitionsToTxn` | `v0–v3` | Transactions | Complete | Transactional partition registration |
| 25 | `AddOffsetsToTxn` | `v0–v3` | Transactions | Complete | Transactional consumer offset registration |
| 26 | `EndTxn` | `v0–v3` | Transactions | Complete | Transaction commit / abort markers |
| 29 | `DescribeAcls` | `v0–v2` | Security (ACLs) | Complete | Literal & prefixed resource filtering |
| 30 | `CreateAcls` | `v0–v2` | Security (ACLs) | Complete | Deny-precedence RBAC rule creation |
| 31 | `DeleteAcls` | `v0–v2` | Security (ACLs) | Complete | Filter-based ACL deletion |
| 32 | `DescribeConfigs` | `v0–v2` | Config Admin | Complete | Topic & broker dynamic/static config inspection |
| 33 | `AlterConfigs` | `v0–v1` | Config Admin | Complete | Runtime `retention.ms`, `retention.bytes`, `cleanup.policy` updates |
| 36 | `SaslAuthenticate` | `v0–v2` | Security | Complete | RFC 4616 PLAIN & RFC 5802/7677 SCRAM-SHA-256/512 |
| 37 | `CreatePartitions` | `v0–v2` | Topic Admin | Complete | Live partition expansion & `validate_only` |
| 42 | `DeleteGroups` | `v0–v2` | Group Admin | Complete | Safe empty/dead group deletion (`NonEmptyGroup` protection) |
| 68 | `ConsumerGroupHeartbeat` | `v0` | Consumer Groups (KIP-848) | Complete | Kafka 4.x next-gen server-side cooperative `uniform`/`range` rebalance protocol |

## Planned Protocol Additions

- **API Key 75 (`DescribeTopicPartitions`) — KIP-966:** Paginated partition metadata queries for ultra-large topic clusters (1,000+ partitions).
- **Fetch v12+ (Flexible Fetch with Topic UUIDs):** Extends KIP-227 incremental Fetch sessions to flexible encoding using Topic UUIDs directly.
