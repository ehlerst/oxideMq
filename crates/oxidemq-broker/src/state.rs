use crate::coordinator::GroupCoordinator;
use crate::router::{ClusterState, TopicRegistration};
use bytes::Bytes;
use oxidemq_core::error::{OxideMqError, Result};
use oxidemq_core::types::TopicPartition;
use oxidemq_s3stream::client::ObjectStorage;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fs;
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};
use tracing::{info, warn};

/// Local filename used to persist cluster topology & offsets atomically inside the WAL directory.
pub const CLUSTER_METADATA_FILENAME: &str = "cluster_metadata.json";

/// S3 object key used to mirror cluster topology & offsets for stateless/diskless recovery.
pub const CLUSTER_METADATA_S3_KEY: &str = "_oxidemq/cluster_metadata.json";

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PartitionSnapshot {
    pub topic: String,
    pub partition: i32,
    pub stream_id: u64,
    pub high_watermark: i64,
    pub log_start_offset: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConsumerGroupSnapshot {
    pub group_id: String,
    pub state: String,
    pub generation_id: i32,
    pub leader_id: Option<String>,
    pub offsets: HashMap<String, i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClusterStateSnapshot {
    pub node_id: i32,
    pub cluster_id: String,
    #[serde(default)]
    pub next_stream_id: u64,
    #[serde(default)]
    pub topics: Vec<TopicRegistration>,
    pub partitions: Vec<PartitionSnapshot>,
    pub consumer_groups: Vec<ConsumerGroupSnapshot>,
    pub timestamp_ms: u64,
}

/// Summary report returned after startup crash recovery from metadata, S3, and WAL.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct ClusterRecoveryReport {
    pub metadata_source: Option<String>,
    pub topics_restored: usize,
    pub partitions_restored: usize,
    pub s3_objects_recovered: usize,
    pub wal_records_replayed: usize,
    pub consumer_groups_restored: usize,
}

impl ClusterStateSnapshot {
    pub fn capture(cluster: &ClusterState, coordinator: &GroupCoordinator) -> Self {
        let topics = cluster.dump_topic_registrations();
        let partitions = cluster.dump_partition_snapshots();
        let consumer_groups = coordinator.dump_group_snapshots();
        let timestamp_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0);

        Self {
            node_id: cluster.node_id(),
            cluster_id: cluster.cluster_id().to_string(),
            next_stream_id: cluster.next_stream_id(),
            topics,
            partitions,
            consumer_groups,
            timestamp_ms,
        }
    }

    pub fn apply(&self, cluster: &ClusterState, coordinator: &GroupCoordinator) -> Result<()> {
        cluster.reset();
        coordinator.reset();

        if self.next_stream_id > 0 {
            cluster.set_next_stream_id_at_least(self.next_stream_id);
        }

        for reg in &self.topics {
            cluster.restore_topic_registration(reg.clone());
        }

        for p_snap in &self.partitions {
            if p_snap.stream_id > 0 {
                cluster.restore_partition(
                    &p_snap.topic,
                    p_snap.partition,
                    p_snap.stream_id,
                    p_snap.log_start_offset,
                );
            } else {
                let tp = TopicPartition::new(&p_snap.topic, p_snap.partition);
                let _ = cluster.get_or_create_partition(&tp);
            }
        }

        for g_snap in &self.consumer_groups {
            for (tp_str, &offset) in &g_snap.offsets {
                let parts: Vec<&str> = tp_str.split(':').collect();
                if parts.len() == 2 {
                    if let Ok(part_num) = parts[1].parse::<i32>() {
                        let tp = TopicPartition::new(parts[0], part_num);
                        coordinator.commit_offset(&g_snap.group_id, tp, offset);
                    }
                }
            }
        }

        Ok(())
    }

    /// Atomically persists this snapshot locally (`<path>.tmp` -> rename) and optionally
    /// mirrors it to S3 (`_oxidemq/cluster_metadata.json`).
    pub fn persist(
        &self,
        metadata_path: Option<&Path>,
        s3_storage: Option<&dyn ObjectStorage>,
    ) -> Result<()> {
        let json = serde_json::to_vec_pretty(self)
            .map_err(|e| OxideMqError::Storage(format!("Failed to serialize metadata: {}", e)))?;

        if let Some(path) = metadata_path {
            if let Some(parent) = path.parent() {
                fs::create_dir_all(parent)?;
            }
            let tmp_path = path.with_extension("json.tmp");
            fs::write(&tmp_path, &json)?;
            fs::rename(&tmp_path, path)?;
        }

        if let Some(storage) = s3_storage {
            storage.put_object(CLUSTER_METADATA_S3_KEY, Bytes::from(json))?;
        }

        Ok(())
    }

    /// Recovers full broker state on startup:
    /// 1. Loads persisted cluster metadata (local WAL dir first, falling back to S3).
    /// 2. Restores topic registrations, partition -> `stream_id` mappings, and `next_stream_id`.
    /// 3. Discovers immutable S3 `.data` / `.compacted.data` objects for every stream.
    /// 4. Replays unuploaded `FileWal` records (`offset >= uploaded_offset`) into Tier 1 `LogCache`
    ///    and advances high watermarks accurately using Kafka RecordBatch v2 record counts.
    /// 5. Restores committed consumer group offsets.
    pub fn recover_cluster(
        cluster: &ClusterState,
        coordinator: &GroupCoordinator,
        metadata_path: Option<&Path>,
        recover_from_s3: bool,
    ) -> Result<ClusterRecoveryReport> {
        let mut report = ClusterRecoveryReport::default();

        // 1. Load metadata snapshot (preferring local file if present, falling back to S3 mirror)
        let local_snap = metadata_path.and_then(|p| {
            if !p.exists() {
                return None;
            }
            match fs::read(p)
                .ok()
                .and_then(|b| serde_json::from_slice::<ClusterStateSnapshot>(&b).ok())
            {
                Some(snap) => Some((snap, format!("local:{}", p.display()))),
                None => {
                    warn!("Ignoring unreadable local metadata file {:?}", p);
                    None
                }
            }
        });

        let s3_snap = if recover_from_s3 {
            match cluster.storage().get_object(CLUSTER_METADATA_S3_KEY) {
                Ok(bytes) => match serde_json::from_slice::<ClusterStateSnapshot>(&bytes) {
                    Ok(snap) => Some((snap, format!("s3:{}", CLUSTER_METADATA_S3_KEY))),
                    Err(e) => {
                        warn!("Ignoring unreadable S3 metadata snapshot: {}", e);
                        None
                    }
                },
                Err(_) => None,
            }
        } else {
            None
        };

        // Pick whichever snapshot has the newer timestamp if both exist.
        let chosen = match (local_snap, s3_snap) {
            (Some((l, ls)), Some((s, ss))) => {
                if s.timestamp_ms > l.timestamp_ms {
                    Some((s, ss))
                } else {
                    Some((l, ls))
                }
            }
            (Some(l), None) => Some(l),
            (None, Some(s)) => Some(s),
            (None, None) => None,
        };

        let Some((snapshot, source)) = chosen else {
            return Ok(report);
        };

        report.metadata_source = Some(source.clone());

        // 2. Restore topics, partitions (with original stream IDs), and consumer group offsets
        snapshot.apply(cluster, coordinator)?;
        report.topics_restored = snapshot.topics.len();
        report.partitions_restored = snapshot.partitions.len();
        report.consumer_groups_restored = snapshot.consumer_groups.len();

        // Build stream_id -> Partition map for fast S3 discovery & WAL replay
        let mut stream_map = HashMap::with_capacity(snapshot.partitions.len());
        for part in cluster.all_partitions() {
            // 3. Discover persisted S3 objects for this stream
            if recover_from_s3 {
                match part.stream.recover_from_s3() {
                    Ok(count) => {
                        report.s3_objects_recovered += count;
                    }
                    Err(e) => {
                        warn!(
                            "Failed S3 object discovery for stream {} ({}): {}",
                            part.stream.stream_id(),
                            part.topic_partition,
                            e
                        );
                    }
                }
            }
            stream_map.insert(part.stream.stream_id(), part);
        }

        // 4. Replay unuploaded WAL records into LogCache & advance high watermarks
        let wal_records = cluster.wal().read_all_records()?;
        for rec in wal_records {
            if let Some(part) = stream_map.get(&rec.stream_id) {
                let uploaded_off = part.stream.uploaded_offset();
                if rec.offset < uploaded_off {
                    continue;
                }
                let count = kafka_batch_record_count(&rec.payload);
                part.stream.replay_record(rec.offset, rec.payload, count);
                report.wal_records_replayed += 1;
            }
        }

        info!(
            "Cluster recovery complete (source={}): topics={}, partitions={}, s3_objects={}, wal_records_replayed={}, groups={}",
            source,
            report.topics_restored,
            report.partitions_restored,
            report.s3_objects_recovered,
            report.wal_records_replayed,
            report.consumer_groups_restored
        );

        Ok(report)
    }
}

/// Extracts the record count of a Kafka RecordBatch v2 payload (`last_offset_delta + 1`),
/// defaulting to 1 for raw/v0/non-v2 payloads.
fn kafka_batch_record_count(payload: &[u8]) -> i64 {
    if payload.len() >= 27 && payload[16] == 2 {
        let delta = i32::from_be_bytes([payload[23], payload[24], payload[25], payload[26]]);
        (delta as i64).max(0) + 1
    } else {
        1
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use oxidemq_core::config::WalConfig;
    use oxidemq_s3stream::block_cache::BlockCache;
    use oxidemq_s3stream::client::MemoryObjectStorage;
    use oxidemq_s3stream::log_cache::LogCache;
    use oxidemq_wal::file::FileWal;
    use oxidemq_wal::memory::MemoryWal;
    use oxidemq_wal::WalEngine;
    use std::sync::Arc;
    use tempfile::tempdir;

    #[test]
    fn test_cluster_state_snapshot_roundtrip() {
        let wal = Arc::new(MemoryWal::new());
        let storage = Arc::new(MemoryObjectStorage::new());
        let log_cache = Arc::new(LogCache::new(1024 * 1024));
        let block_cache = Arc::new(BlockCache::new(1024 * 1024));
        let cluster = ClusterState::new(
            1,
            "127.0.0.1",
            9092,
            "test-cluster",
            wal,
            storage,
            log_cache,
            block_cache,
        );
        let coordinator = GroupCoordinator::new();

        let tp = TopicPartition::new("my-topic", 0);
        cluster.get_or_create_partition(&tp);
        coordinator.commit_offset("group-1", tp.clone(), 42);

        let snap = ClusterStateSnapshot::capture(&cluster, &coordinator);
        assert_eq!(snap.partitions.len(), 1);
        assert_eq!(snap.consumer_groups.len(), 1);

        // Apply to a clean cluster
        snap.apply(&cluster, &coordinator).unwrap();
        assert_eq!(cluster.partition_count(), 1);
        assert_eq!(coordinator.fetch_offset("group-1", &tp), Some(42));
    }

    #[test]
    fn test_full_crash_recovery_s3_and_unuploaded_wal_replay() {
        let dir = tempdir().unwrap();
        let meta_path = dir.path().join(CLUSTER_METADATA_FILENAME);
        let storage = Arc::new(MemoryObjectStorage::new());

        // Phase 1: Start broker, create topic, append 2 records, upload first to S3, leave second in WAL only
        let stream_id = {
            let wal = Arc::new(
                FileWal::open(WalConfig {
                    dir: dir.path().to_path_buf(),
                    sync_to_disk: false,
                    ..WalConfig::default()
                })
                .unwrap(),
            );
            let log_cache = Arc::new(LogCache::new(1024 * 1024));
            let block_cache = Arc::new(BlockCache::new(1024 * 1024));
            let cluster = ClusterState::new(
                1,
                "127.0.0.1",
                9092,
                "recovery-cluster",
                wal.clone(),
                storage.clone(),
                log_cache,
                block_cache,
            );
            let coordinator = GroupCoordinator::new();

            cluster
                .create_topic("orders", 2, 1, HashMap::new())
                .unwrap();
            let p0 = cluster.get_or_create_partition_by_name("orders", 0);
            let sid = p0.stream.stream_id();

            // Record 0 -> uploaded to S3
            p0.append_records(Bytes::from_static(b"batch-in-s3"))
                .unwrap();
            let flushed = p0.stream.flush_to_s3(1024 * 1024).unwrap();
            assert!(flushed.is_some());

            // Record 1 -> stays in FileWal only (simulates crash before S3 upload)
            p0.append_records(Bytes::from_static(b"batch-only-in-wal"))
                .unwrap();
            wal.flush().unwrap();

            coordinator.commit_offset("cg-orders", TopicPartition::new("orders", 0), 1);

            let snap = ClusterStateSnapshot::capture(&cluster, &coordinator);
            snap.persist(Some(&meta_path), Some(storage.as_ref()))
                .unwrap();
            sid
        };

        // Phase 2: Fresh broker instance with empty caches recovers from metadata + S3 + FileWal
        {
            let wal = Arc::new(
                FileWal::open(WalConfig {
                    dir: dir.path().to_path_buf(),
                    sync_to_disk: false,
                    ..WalConfig::default()
                })
                .unwrap(),
            );
            let log_cache = Arc::new(LogCache::new(1024 * 1024));
            let block_cache = Arc::new(BlockCache::new(1024 * 1024));
            let cluster = ClusterState::new(
                1,
                "127.0.0.1",
                9092,
                "recovery-cluster",
                wal,
                storage.clone(),
                log_cache,
                block_cache,
            );
            let coordinator = GroupCoordinator::new();

            let report = ClusterStateSnapshot::recover_cluster(
                &cluster,
                &coordinator,
                Some(&meta_path),
                true,
            )
            .unwrap();

            assert_eq!(report.topics_restored, 1);
            assert_eq!(report.partitions_restored, 2);
            assert_eq!(report.s3_objects_recovered, 1);
            assert_eq!(report.wal_records_replayed, 1);
            assert_eq!(report.consumer_groups_restored, 1);

            let p0 = cluster.get_partition_by_name("orders", 0).unwrap();
            assert_eq!(p0.stream.stream_id(), stream_id);
            assert_eq!(p0.stream.uploaded_offset(), 1);
            assert_eq!(p0.high_watermark(), 2);

            // Offset 0 served cold from S3!
            let cold = p0.read_records(0, 1024).unwrap();
            assert_eq!(cold.len(), 1);
            assert_eq!(cold[0].1.as_ref(), b"batch-in-s3");

            // Offset 1 served hot from replayed WAL -> LogCache!
            let hot = p0.read_records(1, 1024).unwrap();
            assert_eq!(hot.len(), 1);
            assert_eq!(hot[0].1.as_ref(), b"batch-only-in-wal");

            // Consumer group offset restored!
            assert_eq!(
                coordinator.fetch_offset("cg-orders", &TopicPartition::new("orders", 0)),
                Some(1)
            );
        }

        // Phase 3: Stateless recovery from S3 alone (local WAL + local metadata wiped!)
        {
            let empty_dir = tempdir().unwrap();
            let wal = Arc::new(
                FileWal::open(WalConfig {
                    dir: empty_dir.path().to_path_buf(),
                    sync_to_disk: false,
                    ..WalConfig::default()
                })
                .unwrap(),
            );
            let log_cache = Arc::new(LogCache::new(1024 * 1024));
            let block_cache = Arc::new(BlockCache::new(1024 * 1024));
            let cluster = ClusterState::new(
                1,
                "127.0.0.1",
                9092,
                "recovery-cluster",
                wal,
                storage.clone(),
                log_cache,
                block_cache,
            );
            let coordinator = GroupCoordinator::new();

            let report = ClusterStateSnapshot::recover_cluster(
                &cluster,
                &coordinator,
                Some(&empty_dir.path().join(CLUSTER_METADATA_FILENAME)),
                true,
            )
            .unwrap();

            assert_eq!(report.s3_objects_recovered, 1);
            assert_eq!(report.wal_records_replayed, 0);
            let p0 = cluster.get_partition_by_name("orders", 0).unwrap();
            assert_eq!(p0.high_watermark(), 1);
            let cold = p0.read_records(0, 1024).unwrap();
            assert_eq!(cold[0].1.as_ref(), b"batch-in-s3");
        }
    }
}
