use crate::cluster_coord::{BrokerRegistration, PartitionAssignment, SharedClusterTopology};
use crate::partition::Partition;
use oxidemq_core::types::TopicPartition;
use oxidemq_protocol::messages::{
    BrokerMetadata, CreatePartitionsAssignment, DescribeConfigsResourceResult,
    DescribeConfigsSynonym, MetadataResponse, PartitionMetadata, TopicMetadata,
};
use oxidemq_protocol::KafkaErrorCode;
use oxidemq_s3stream::block_cache::BlockCache;
use oxidemq_s3stream::client::ObjectStorage;
use oxidemq_s3stream::log_cache::LogCache;
use oxidemq_s3stream::stream::S3Stream;
use oxidemq_wal::WalEngine;
use parking_lot::{Mutex, RwLock};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicI32, AtomicU64, Ordering};
use std::sync::Arc;
use tracing::{info, warn};

/// Configuration and metadata registration for an explicitly created topic.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct TopicRegistration {
    pub name: String,
    pub num_partitions: i32,
    pub replication_factor: i16,
    pub configs: HashMap<String, String>,
}

/// Maximum partition index stored in the O(1) dense `Vec` fast path.
/// Matches `create_topic`'s 10,000-partition ceiling; out-of-range or negative
/// partition IDs fall back to `sparse` to prevent unbounded allocations.
const MAX_DENSE_PARTITIONS: usize = 10_000;

/// Per-topic partition table with O(1) dense-index lookup for standard `0..N`
/// partition IDs and a sparse fallback map for out-of-range IDs.
#[derive(Default)]
struct TopicPartitions {
    dense: Vec<Option<Arc<Partition>>>,
    sparse: HashMap<i32, Arc<Partition>>,
    count: usize,
}

impl TopicPartitions {
    #[inline]
    #[optimize(speed)]
    fn get(&self, partition: i32) -> Option<&Arc<Partition>> {
        if let Ok(idx) = usize::try_from(partition) {
            if idx < self.dense.len() {
                return self.dense[idx].as_ref();
            }
            if idx < MAX_DENSE_PARTITIONS {
                return None;
            }
        }
        self.sparse.get(&partition)
    }

    fn insert(&mut self, partition: i32, part: Arc<Partition>) {
        if let Ok(idx) = usize::try_from(partition) {
            if idx < MAX_DENSE_PARTITIONS {
                if idx >= self.dense.len() {
                    self.dense.resize_with(idx + 1, || None);
                }
                if self.dense[idx].replace(part).is_none() {
                    self.count += 1;
                }
                return;
            }
        }
        if self.sparse.insert(partition, part).is_none() {
            self.count += 1;
        }
    }

    #[inline]
    fn len(&self) -> usize {
        self.count
    }

    #[inline]
    fn is_empty(&self) -> bool {
        self.count == 0
    }

    fn max_partition_plus_one(&self) -> i32 {
        let dense_max = self
            .dense
            .iter()
            .rposition(|slot| slot.is_some())
            .map(|idx| idx as i32 + 1)
            .unwrap_or(0);
        let sparse_max = self
            .sparse
            .keys()
            .map(|&p| p.saturating_add(1))
            .max()
            .unwrap_or(0);
        dense_max.max(sparse_max)
    }

    fn iter_partitions(&self) -> impl Iterator<Item = (i32, &Arc<Partition>)> {
        let dense_iter = self
            .dense
            .iter()
            .enumerate()
            .filter_map(|(idx, slot)| slot.as_ref().map(|p| (idx as i32, p)));
        let sparse_iter = self.sparse.iter().map(|(&idx, p)| (idx, p));
        dense_iter.chain(sparse_iter)
    }
}

/// Immutable, atomically-swapped multi-broker topology snapshot guaranteeing
/// zero torn reads across brokers/controller/topics/partition ownership and
/// zero-allocation `(&str, i32)` leadership checks on the hot path.
#[derive(Default)]
struct TopologyView {
    controller_id: i32,
    brokers: Vec<BrokerRegistration>,
    partitions_by_topic: HashMap<String, HashMap<i32, PartitionAssignment>>,
    topics: HashMap<String, TopicRegistration>,
}

/// Central broker cluster state tracking all active topics, partitions, and S3 streams.
pub struct ClusterState {
    node_id: i32,
    host: RwLock<String>,
    port: AtomicI32,
    rack: RwLock<Option<String>>,
    cluster_id: String,
    partitions: RwLock<HashMap<String, TopicPartitions>>,
    topics: Arc<RwLock<HashMap<String, TopicRegistration>>>,
    wal: Arc<dyn WalEngine>,
    storage: Arc<dyn ObjectStorage>,
    log_cache: Arc<LogCache>,
    block_cache: Arc<BlockCache>,
    next_stream_id: AtomicU64,
    metadata_version: AtomicU64,
    /// Multi-broker cluster mode flag (fast-path Relaxed check = ~0.3 ns when false).
    multi_broker: AtomicBool,
    controller_id: AtomicI32,
    /// Atomically-swapped authoritative multi-broker topology snapshot.
    topology_view: RwLock<Arc<TopologyView>>,
    /// Serializes `apply_shared_topology` calls so concurrent heartbeats & RPCs never
    /// interleave or regress `topology_view` to a stale epoch (NEW-C3).
    apply_lock: Mutex<()>,
    /// Highest `SharedClusterTopology.epoch` applied locally.
    applied_topology_epoch: AtomicU64,
    /// True if any newly owned partition failed S3 recovery and must be retried.
    has_failed_recoveries: AtomicBool,
    /// Tracks `(leader_epoch, stream_id)` currently recovered and ready for locally owned partitions.
    owned_epochs: RwLock<HashMap<(String, i32), (i32, u64)>>,
}

impl ClusterState {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        node_id: i32,
        host: impl Into<String>,
        port: i32,
        cluster_id: impl Into<String>,
        wal: Arc<dyn WalEngine>,
        storage: Arc<dyn ObjectStorage>,
        log_cache: Arc<LogCache>,
        block_cache: Arc<BlockCache>,
    ) -> Self {
        Self {
            node_id,
            host: RwLock::new(host.into()),
            port: AtomicI32::new(port),
            rack: RwLock::new(None),
            cluster_id: cluster_id.into(),
            partitions: RwLock::new(HashMap::new()),
            topics: Arc::new(RwLock::new(HashMap::new())),
            wal,
            storage,
            log_cache,
            block_cache,
            next_stream_id: AtomicU64::new(100),
            metadata_version: AtomicU64::new(0),
            multi_broker: AtomicBool::new(false),
            controller_id: AtomicI32::new(node_id),
            topology_view: RwLock::new(Arc::new(TopologyView {
                controller_id: node_id,
                ..TopologyView::default()
            })),
            apply_lock: Mutex::new(()),
            applied_topology_epoch: AtomicU64::new(0),
            has_failed_recoveries: AtomicBool::new(false),
            owned_epochs: RwLock::new(HashMap::new()),
        }
    }

    pub fn set_rack(&self, rack: Option<String>) {
        *self.rack.write() = rack;
    }

    #[inline]
    pub fn is_multi_broker(&self) -> bool {
        self.multi_broker.load(Ordering::Relaxed)
    }

    #[inline]
    pub fn controller_id(&self) -> i32 {
        self.controller_id.load(Ordering::Relaxed)
    }

    /// Returns `true` if this broker is currently the leader for `(topic, partition)`.
    /// In single-node mode (`!multi_broker`), this is a single relaxed atomic load.
    /// In multi-broker mode, performs a zero-allocation `(&str, i32)` lookup.
    #[inline]
    #[optimize(speed)]
    pub fn is_partition_leader(&self, topic: &str, partition: i32) -> bool {
        if !self.multi_broker.load(Ordering::Relaxed) {
            return true;
        }
        let view = self.topology_view.read();
        view.partitions_by_topic
            .get(topic)
            .and_then(|parts| parts.get(&partition))
            .is_some_and(|pa| pa.leader_node_id == self.node_id)
    }

    /// Returns the authoritative `leader_epoch` for `(topic, partition)` (0 in single-node mode).
    #[inline]
    pub fn partition_leader_epoch(&self, topic: &str, partition: i32) -> i32 {
        if !self.multi_broker.load(Ordering::Relaxed) {
            return 0;
        }
        let view = self.topology_view.read();
        view.partitions_by_topic
            .get(topic)
            .and_then(|parts| parts.get(&partition))
            .map(|pa| pa.leader_epoch)
            .unwrap_or(0)
    }

    /// Returns the authoritative `(node_id, host, port)` broker coordinating `key`
    /// (`group_id` or `transactional_id`).
    pub fn coordinator_broker_for_key(&self, key: &str) -> (i32, String, i32) {
        if !self.multi_broker.load(Ordering::Relaxed) {
            return (self.node_id, self.host(), self.port());
        }
        let view = self.topology_view.read();
        if view.brokers.is_empty() {
            return (self.node_id, self.host(), self.port());
        }
        let mut h: u64 = 0xcbf2_9ce4_8422_2325;
        for &b in key.as_bytes() {
            h ^= b as u64;
            h = h.wrapping_mul(0x0000_0100_0000_01b3);
        }
        let chosen = &view.brokers[(h as usize) % view.brokers.len()];
        (chosen.node_id, chosen.host.clone(), chosen.port)
    }

    /// Applies an authoritative `SharedClusterTopology` snapshot from S3 CAS atomically:
    /// 0. Serialized under `apply_lock` with monotonic `applied_topology_epoch` guard (never
    ///    regresses `TopologyView` to an older epoch under concurrent heartbeats/RPCs — NEW-C3).
    /// 1. Demotes lost partitions FIRST (revokes local leadership, wakes long-pollers, evicts
    ///    handles, and trims `LogCache` + `Wal`) to close any demotion TOCTOU window.
    /// 2. Recovers EVERY newly acquired partition from shared S3 at its `leader_epoch` BEFORE
    ///    publishing local leadership — skipping S3 `ListObjectsV2` ONLY for `stream_id`s
    ///    explicitly listed in `brand_new_stream_ids` (allocated empty inside this CAS — NEW-C2).
    /// 3. Atomically swaps `TopologyView` and bumps `metadata_version` only on actual changes.
    ///
    /// Returns `true` if the set of alive broker `node_id`s changed.
    pub fn apply_shared_topology(
        &self,
        topo: &SharedClusterTopology,
        brand_new_stream_ids: Option<&HashSet<u64>>,
    ) -> bool {
        let _apply_guard = self.apply_lock.lock();
        let prev_epoch = self.applied_topology_epoch.load(Ordering::Acquire);
        if topo.epoch < prev_epoch {
            return false;
        }
        if topo.epoch == prev_epoch
            && prev_epoch > 0
            && !self.has_failed_recoveries.load(Ordering::Acquire)
        {
            return false;
        }

        self.multi_broker.store(true, Ordering::Release);
        self.set_next_stream_id_at_least(topo.next_stream_id);
        self.controller_id
            .store(topo.controller_id, Ordering::Relaxed);

        let new_brokers: Vec<BrokerRegistration> = topo.brokers.values().cloned().collect();
        let mut new_parts_by_topic: HashMap<String, HashMap<i32, PartitionAssignment>> =
            HashMap::new();
        for pa in topo.partitions.values() {
            new_parts_by_topic
                .entry(pa.topic.clone())
                .or_default()
                .insert(pa.partition, pa.clone());
        }
        let new_topics: HashMap<String, TopicRegistration> = topo
            .topics
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();

        // Compare against previous TopologyView to detect broker membership & topology changes.
        let (brokers_changed, topology_changed) = {
            let old_view = self.topology_view.read();
            let old_ids: Vec<i32> = old_view.brokers.iter().map(|b| b.node_id).collect();
            let new_ids: Vec<i32> = new_brokers.iter().map(|b| b.node_id).collect();
            let b_changed = old_ids != new_ids;
            let t_changed = old_view.controller_id != topo.controller_id
                || old_view.topics != new_topics
                || old_view.partitions_by_topic != new_parts_by_topic;
            (b_changed, t_changed)
        };

        // Determine newly acquired and lost partitions relative to `owned_epochs`.
        let mut newly_owned: Vec<PartitionAssignment> = Vec::new();
        let mut lost_keys: Vec<(String, i32, u64)> = Vec::new();
        {
            let owned = self.owned_epochs.read();
            for pa in topo.partitions.values() {
                if pa.leader_node_id == self.node_id {
                    let key = (pa.topic.clone(), pa.partition);
                    if owned.get(&key).copied() != Some((pa.leader_epoch, pa.stream_id)) {
                        newly_owned.push(pa.clone());
                    }
                }
            }
            for (key, &(_ep, sid)) in owned.iter() {
                let still_mine = new_parts_by_topic
                    .get(&key.0)
                    .and_then(|m| m.get(&key.1))
                    .is_some_and(|pa| pa.leader_node_id == self.node_id);
                if !still_mine {
                    lost_keys.push((key.0.clone(), key.1, sid));
                }
            }
        }

        // Step 1: Demote lost partitions BEFORE evicting handles or recovering new ones.
        if !lost_keys.is_empty() {
            {
                let old_view = Arc::clone(&*self.topology_view.read());
                let mut demoted_parts = old_view.partitions_by_topic.clone();
                for (topic, pidx, _) in &lost_keys {
                    if let Some(tmap) = demoted_parts.get_mut(topic) {
                        if let Some(new_pa) = new_parts_by_topic
                            .get(topic)
                            .and_then(|m| m.get(pidx))
                            .cloned()
                        {
                            tmap.insert(*pidx, new_pa);
                        } else {
                            tmap.remove(pidx);
                        }
                        if tmap.is_empty() {
                            demoted_parts.remove(topic);
                        }
                    }
                }
                *self.topology_view.write() = Arc::new(TopologyView {
                    controller_id: old_view.controller_id,
                    brokers: old_view.brokers.clone(),
                    partitions_by_topic: demoted_parts,
                    topics: old_view.topics.clone(),
                });
            }

            // Evict demoted handles, wake any Fetch long-pollers, and trim LogCache + WAL.
            let mut evicted_parts: Vec<(Arc<Partition>, u64)> = Vec::with_capacity(lost_keys.len());
            {
                let mut parts = self.partitions.write();
                let mut owned = self.owned_epochs.write();
                for (topic, pidx, sid) in &lost_keys {
                    owned.remove(&(topic.clone(), *pidx));
                    if let Some(tp) = parts.get_mut(topic) {
                        let mut removed = None;
                        if let Ok(idx) = usize::try_from(*pidx) {
                            if idx < tp.dense.len() {
                                if let Some(p) = tp.dense[idx].take() {
                                    tp.count = tp.count.saturating_sub(1);
                                    removed = Some(p);
                                }
                            }
                        }
                        if let Some(p) = tp.sparse.remove(pidx) {
                            tp.count = tp.count.saturating_sub(1);
                            removed = Some(p);
                        }
                        if tp.is_empty() {
                            parts.remove(topic);
                        }
                        if let Some(p) = removed {
                            evicted_parts.push((p, *sid));
                        }
                    }
                }
            }
            for (part, sid) in evicted_parts {
                part.stream.wake_waiters();
                self.log_cache.trim(sid, i64::MAX);
                let _ = self.wal.trim(sid, i64::MAX);
            }
        }

        // Step 2: Provision & recover newly acquired leader partitions from S3 BEFORE
        // publishing leadership in `topology_view` (eliminates offset-0 overwrite TOCTOU!).
        let mut failed_recoveries: std::collections::HashSet<(String, i32)> =
            std::collections::HashSet::new();
        for pa in &newly_owned {
            // Drop any stale handle from an earlier epoch and wake its waiters.
            let stale = {
                let mut parts = self.partitions.write();
                let mut removed = None;
                if let Some(tp) = parts.get_mut(&pa.topic) {
                    if let Ok(idx) = usize::try_from(pa.partition) {
                        if idx < tp.dense.len() {
                            if let Some(p) = tp.dense[idx].take() {
                                tp.count = tp.count.saturating_sub(1);
                                removed = Some(p);
                            }
                        }
                    }
                    if let Some(p) = tp.sparse.remove(&pa.partition) {
                        tp.count = tp.count.saturating_sub(1);
                        removed = Some(p);
                    }
                }
                removed
            };
            if let Some(old_part) = stale {
                old_part.stream.wake_waiters();
                self.log_cache.trim(old_part.stream.stream_id(), i64::MAX);
            }

            let stream = Arc::new(S3Stream::new(
                pa.stream_id,
                pa.log_start_offset,
                Arc::clone(&self.wal),
                Arc::clone(&self.storage),
                Arc::clone(&self.log_cache),
                Arc::clone(&self.block_cache),
            ));
            stream.set_leader_epoch(pa.leader_epoch);
            let tp = TopicPartition::new(&pa.topic, pa.partition);
            let part = Arc::new(Partition::new(tp, stream));

            let is_brand_new = brand_new_stream_ids.is_some_and(|set| set.contains(&pa.stream_id));
            let recovery_ok = if !is_brand_new {
                match part.stream.recover_from_s3() {
                    Ok(obj_count) => {
                        info!(
                            "Node {} acquired leadership of {}:{} (stream={}, epoch={}, recovered_s3_objects={}, hwm={}, lso={})",
                            self.node_id,
                            pa.topic,
                            pa.partition,
                            pa.stream_id,
                            pa.leader_epoch,
                            obj_count,
                            part.high_watermark(),
                            part.log_start_offset()
                        );
                        true
                    }
                    Err(e) => {
                        warn!(
                            "Node {} failed S3 recovery on leadership takeover of {}:{} (stream={}, epoch={}); will retry on next heartbeat: {}",
                            self.node_id, pa.topic, pa.partition, pa.stream_id, pa.leader_epoch, e
                        );
                        false
                    }
                }
            } else {
                true
            };

            if recovery_ok {
                let mut parts = self.partitions.write();
                if let Some(topic_parts) = parts.get_mut(&pa.topic) {
                    topic_parts.insert(pa.partition, Arc::clone(&part));
                } else {
                    let mut topic_parts = TopicPartitions::default();
                    topic_parts.insert(pa.partition, Arc::clone(&part));
                    parts.insert(pa.topic.clone(), topic_parts);
                }
                self.owned_epochs.write().insert(
                    (pa.topic.clone(), pa.partition),
                    (pa.leader_epoch, pa.stream_id),
                );
            } else {
                // Do not publish local leadership for an unrecovered partition!
                failed_recoveries.insert((pa.topic.clone(), pa.partition));
            }
        }

        // If any newly acquired partition failed S3 recovery, mark its leader_node_id = -1
        // locally so `is_partition_leader` refuses writes/reads until the next heartbeat recovers it.
        if !failed_recoveries.is_empty() {
            for (t, p) in &failed_recoveries {
                if let Some(tmap) = new_parts_by_topic.get_mut(t) {
                    if let Some(pa) = tmap.get_mut(p) {
                        pa.leader_node_id = -1;
                    }
                }
            }
        }

        // Step 3: Atomically publish the new TopologyView and sync topic registrations.
        {
            let mut topics = self.topics.write();
            *topics = new_topics.clone();
        }
        *self.topology_view.write() = Arc::new(TopologyView {
            controller_id: topo.controller_id,
            brokers: new_brokers,
            partitions_by_topic: new_parts_by_topic,
            topics: new_topics,
        });

        self.has_failed_recoveries
            .store(!failed_recoveries.is_empty(), Ordering::Release);
        self.applied_topology_epoch
            .fetch_max(topo.epoch, Ordering::AcqRel);

        // Step 4: Only bump metadata_version when topology actually changed.
        if brokers_changed || topology_changed || !lost_keys.is_empty() || !newly_owned.is_empty() {
            self.bump_metadata_version();
        }

        brokers_changed
    }

    /// Returns partitions currently owned by this broker (identical to `all_partitions()` in single-node mode).
    pub fn owned_partitions(&self) -> Vec<Arc<Partition>> {
        if !self.multi_broker.load(Ordering::Relaxed) {
            return self.all_partitions();
        }
        let view = Arc::clone(&*self.topology_view.read());
        let guard = self.partitions.read();
        let mut out = Vec::new();
        for (topic, tp) in guard.iter() {
            if let Some(tmap) = view.partitions_by_topic.get(topic) {
                for (pidx, p) in tp.iter_partitions() {
                    if tmap
                        .get(&pidx)
                        .is_some_and(|pa| pa.leader_node_id == self.node_id)
                    {
                        out.push(Arc::clone(p));
                    }
                }
            }
        }
        out
    }

    /// Monotonic counter incremented whenever cluster topology (topics/partitions) changes.
    #[inline]
    pub fn metadata_version(&self) -> u64 {
        self.metadata_version.load(Ordering::Relaxed)
    }

    #[inline]
    pub fn bump_metadata_version(&self) {
        self.metadata_version.fetch_add(1, Ordering::Relaxed);
    }

    /// Retrieves an existing partition or automatically provisions one backed by a new S3Stream.
    ///
    /// Uses zero-allocation `(&str, i32)` lookup on the steady-state read fast path.
    #[inline]
    #[optimize(speed)]
    pub fn get_or_create_partition_by_name(&self, topic: &str, partition: i32) -> Arc<Partition> {
        {
            let read_guard = self.partitions.read();
            if let Some(topic_parts) = read_guard.get(topic) {
                if let Some(p) = topic_parts.get(partition) {
                    return Arc::clone(p);
                }
            }
        }

        let mut write_guard = self.partitions.write();
        if let Some(topic_parts) = write_guard.get(topic) {
            if let Some(p) = topic_parts.get(partition) {
                return Arc::clone(p);
            }
        }

        let stream_id = self.next_stream_id.fetch_add(1, Ordering::SeqCst);
        let stream = Arc::new(S3Stream::new(
            stream_id,
            0,
            Arc::clone(&self.wal),
            Arc::clone(&self.storage),
            Arc::clone(&self.log_cache),
            Arc::clone(&self.block_cache),
        ));

        let tp = TopicPartition::new(topic, partition);
        let part = Arc::new(Partition::new(tp, stream));
        if let Some(topic_parts) = write_guard.get_mut(topic) {
            topic_parts.insert(partition, Arc::clone(&part));
        } else {
            let mut topic_parts = TopicPartitions::default();
            topic_parts.insert(partition, Arc::clone(&part));
            write_guard.insert(topic.to_string(), topic_parts);
        }
        self.bump_metadata_version();
        part
    }

    /// Restores a partition during startup recovery using its exact previously assigned
    /// `stream_id` and `log_start_offset`, ensuring `next_stream_id` never collides.
    pub fn restore_partition(
        &self,
        topic: &str,
        partition: i32,
        stream_id: u64,
        log_start_offset: i64,
    ) -> Arc<Partition> {
        self.set_next_stream_id_at_least(stream_id.saturating_add(1));
        let mut write_guard = self.partitions.write();
        if let Some(topic_parts) = write_guard.get(topic) {
            if let Some(existing) = topic_parts.get(partition) {
                return Arc::clone(existing);
            }
        }

        let stream = Arc::new(S3Stream::new(
            stream_id,
            log_start_offset,
            Arc::clone(&self.wal),
            Arc::clone(&self.storage),
            Arc::clone(&self.log_cache),
            Arc::clone(&self.block_cache),
        ));
        let tp = TopicPartition::new(topic, partition);
        let part = Arc::new(Partition::new(tp, stream));
        if let Some(topic_parts) = write_guard.get_mut(topic) {
            topic_parts.insert(partition, Arc::clone(&part));
        } else {
            let mut topic_parts = TopicPartitions::default();
            topic_parts.insert(partition, Arc::clone(&part));
            write_guard.insert(topic.to_string(), topic_parts);
        }
        part
    }

    /// Advances `next_stream_id` to at least `min_next` so newly provisioned partitions
    /// never reuse a recovered stream ID.
    pub fn set_next_stream_id_at_least(&self, min_next: u64) {
        self.next_stream_id.fetch_max(min_next, Ordering::SeqCst);
    }

    /// Returns the current `next_stream_id` watermark.
    pub fn next_stream_id(&self) -> u64 {
        self.next_stream_id.load(Ordering::SeqCst)
    }

    /// Returns a snapshot of all explicit topic registrations.
    pub fn dump_topic_registrations(&self) -> Vec<TopicRegistration> {
        self.topics.read().values().cloned().collect()
    }

    /// Restores an explicit topic registration during startup recovery.
    pub fn restore_topic_registration(&self, reg: TopicRegistration) {
        self.topics.write().insert(reg.name.clone(), reg);
    }

    /// Resolves a batch of partitions for a single topic under **one** read-lock
    /// acquisition and **one** topic hash lookup on the steady-state hot path,
    /// falling back to auto-creation only for any missing partitions.
    #[inline]
    #[optimize(speed)]
    pub fn resolve_topic_partitions_iter<I>(
        &self,
        topic: &str,
        partition_ids: I,
    ) -> Vec<Arc<Partition>>
    where
        I: ExactSizeIterator<Item = i32> + Clone,
    {
        let mut resolved = Vec::with_capacity(partition_ids.len());
        let mut all_found = true;

        {
            let read_guard = self.partitions.read();
            if let Some(topic_parts) = read_guard.get(topic) {
                for pid in partition_ids.clone() {
                    if let Some(p) = topic_parts.get(pid) {
                        resolved.push(Arc::clone(p));
                    } else {
                        all_found = false;
                        break;
                    }
                }
            } else {
                all_found = false;
            }
        }

        if all_found {
            return resolved;
        }

        let already = resolved.len();
        for pid in partition_ids.skip(already) {
            resolved.push(self.get_or_create_partition_by_name(topic, pid));
        }
        resolved
    }

    /// Retrieves an existing partition or automatically provisions one backed by a new S3Stream.
    #[inline]
    #[optimize(speed)]
    pub fn get_or_create_partition(&self, tp: &TopicPartition) -> Arc<Partition> {
        self.get_or_create_partition_by_name(&tp.topic, tp.partition)
    }

    /// Zero-allocation lookup of an existing partition by `(&str, i32)`.
    #[inline]
    #[optimize(speed)]
    pub fn get_partition_by_name(&self, topic: &str, partition: i32) -> Option<Arc<Partition>> {
        self.partitions
            .read()
            .get(topic)
            .and_then(|tp| tp.get(partition))
            .cloned()
    }

    #[inline]
    #[optimize(speed)]
    pub fn get_partition(&self, tp: &TopicPartition) -> Option<Arc<Partition>> {
        self.get_partition_by_name(&tp.topic, tp.partition)
    }

    /// Dynamically provisions a new topic with the specified partition count, replication factor, and configs.
    pub fn create_topic(
        &self,
        name: &str,
        num_partitions: i32,
        replication_factor: i16,
        configs: HashMap<String, String>,
    ) -> std::result::Result<(), KafkaErrorCode> {
        // 1. Topic name validation
        if name.is_empty() || name == "." || name == ".." || name.len() > 249 {
            return Err(KafkaErrorCode::InvalidTopicException);
        }
        if !name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '.' || c == '_' || c == '-')
        {
            return Err(KafkaErrorCode::InvalidTopicException);
        }

        // 2. Partition count validation
        let parts = if num_partitions == -1 {
            1
        } else {
            num_partitions
        };
        if parts <= 0 || parts > 10000 {
            return Err(KafkaErrorCode::InvalidPartitions);
        }

        // 3. Replication factor validation
        let rf = if replication_factor == -1 {
            1
        } else {
            replication_factor
        };
        if rf <= 0 {
            return Err(KafkaErrorCode::InvalidReplicationFactor);
        }

        // 4. Duplicate topic check
        {
            let t_guard = self.topics.read();
            if t_guard.contains_key(name) {
                return Err(KafkaErrorCode::TopicAlreadyExists);
            }
            let p_guard = self.partitions.read();
            if p_guard.get(name).is_some_and(|tp| !tp.is_empty()) {
                return Err(KafkaErrorCode::TopicAlreadyExists);
            }
        }

        // 5. Pre-provision requested partitions
        for p in 0..parts {
            let _ = self.get_or_create_partition_by_name(name, p);
        }

        // 6. Record topic registration
        self.topics.write().insert(
            name.to_string(),
            TopicRegistration {
                name: name.to_string(),
                num_partitions: parts,
                replication_factor: rf,
                configs,
            },
        );

        Ok(())
    }

    /// Deletes a topic and removes all associated partitions.
    pub fn delete_topic(&self, name: &str) -> std::result::Result<(), KafkaErrorCode> {
        let mut topics_guard = self.topics.write();
        let mut partitions_guard = self.partitions.write();

        let existed_in_topics = topics_guard.remove(name).is_some();
        let removed_partitions = partitions_guard
            .remove(name)
            .is_some_and(|tp| !tp.is_empty());

        if !existed_in_topics && !removed_partitions {
            return Err(KafkaErrorCode::UnknownTopicOrPartition);
        }

        self.bump_metadata_version();
        Ok(())
    }

    /// Checks if a topic currently exists in the cluster state.
    pub fn has_topic(&self, name: &str) -> bool {
        if self.multi_broker.load(Ordering::Relaxed) {
            let view = self.topology_view.read();
            return view.topics.contains_key(name) || view.partitions_by_topic.contains_key(name);
        }
        self.topics.read().contains_key(name)
            || self
                .partitions
                .read()
                .get(name)
                .is_some_and(|tp| !tp.is_empty())
    }

    /// Retrieves registered topic metadata if present.
    pub fn get_topic(&self, name: &str) -> Option<TopicRegistration> {
        self.topics.read().get(name).cloned()
    }

    /// Resolves effective `(retention_ms, retention_bytes)` for a topic by checking per-topic
    /// `CreateTopics`/`AlterConfigs` overrides (`retention.ms`, `retention.bytes`) and falling
    /// back to broker-level defaults. A value `<= 0` (e.g. `-1`) disables that limit.
    pub fn topic_retention(
        &self,
        topic: &str,
        default_retention_ms: Option<i64>,
        default_retention_bytes: Option<i64>,
    ) -> (Option<i64>, Option<i64>) {
        let topics = self.topics.read();
        let Some(reg) = topics.get(topic) else {
            return (
                default_retention_ms.filter(|&v| v > 0),
                default_retention_bytes.filter(|&v| v > 0),
            );
        };

        let ms = match reg
            .configs
            .get("retention.ms")
            .and_then(|s| s.parse::<i64>().ok())
        {
            Some(v) if v > 0 => Some(v),
            Some(_) => None,
            None => default_retention_ms.filter(|&v| v > 0),
        };
        let bytes = match reg
            .configs
            .get("retention.bytes")
            .and_then(|s| s.parse::<i64>().ok())
        {
            Some(v) if v > 0 => Some(v),
            Some(_) => None,
            None => default_retention_bytes.filter(|&v| v > 0),
        };
        (ms, bytes)
    }

    /// Returns a list of all active topic names.
    pub fn list_topics(&self) -> Vec<String> {
        let mut set = std::collections::BTreeSet::new();
        if self.multi_broker.load(Ordering::Relaxed) {
            let view = self.topology_view.read();
            for k in view.topics.keys() {
                set.insert(k.clone());
            }
            for k in view.partitions_by_topic.keys() {
                set.insert(k.clone());
            }
            return set.into_iter().collect();
        }
        for k in self.topics.read().keys() {
            set.insert(k.clone());
        }
        for (topic, parts) in self.partitions.read().iter() {
            if !parts.is_empty() {
                set.insert(topic.clone());
            }
        }
        set.into_iter().collect()
    }

    /// Expands the number of partitions for an existing topic.
    pub fn create_partitions(
        &self,
        name: &str,
        new_count: i32,
        assignments: Option<&[CreatePartitionsAssignment]>,
        validate_only: bool,
    ) -> std::result::Result<(), KafkaErrorCode> {
        if !self.has_topic(name) {
            return Err(KafkaErrorCode::UnknownTopicOrPartition);
        }

        let current_count = {
            if let Some(t) = self.topics.read().get(name) {
                t.num_partitions
            } else {
                self.partitions
                    .read()
                    .get(name)
                    .map(|tp| tp.max_partition_plus_one())
                    .unwrap_or(0)
            }
        };

        if new_count <= current_count {
            return Err(KafkaErrorCode::InvalidPartitions);
        }

        if new_count <= 0 || new_count > 10000 {
            return Err(KafkaErrorCode::InvalidPartitions);
        }

        if let Some(assigns) = assignments {
            let needed = (new_count - current_count) as usize;
            if assigns.len() != needed {
                return Err(KafkaErrorCode::InvalidRequest);
            }
        }

        if validate_only {
            return Ok(());
        }

        // Provision new partitions
        for p in current_count..new_count {
            let _ = self.get_or_create_partition_by_name(name, p);
        }

        // Update TopicRegistration
        let mut topics = self.topics.write();
        if let Some(reg) = topics.get_mut(name) {
            reg.num_partitions = new_count;
        } else {
            topics.insert(
                name.to_string(),
                TopicRegistration {
                    name: name.to_string(),
                    num_partitions: new_count,
                    replication_factor: 1,
                    configs: HashMap::new(),
                },
            );
        }

        Ok(())
    }

    /// Advances the partition's log_start_offset up to `before_offset`, purging older records
    /// durably (including persisting `log_start_offset` to the S3 stream manifest when epoch-fenced).
    /// If `before_offset` is -1, truncates all records up to the high watermark.
    pub fn delete_records(
        &self,
        tp: &TopicPartition,
        before_offset: i64,
    ) -> std::result::Result<i64, KafkaErrorCode> {
        let partition = self
            .get_partition(tp)
            .ok_or(KafkaErrorCode::UnknownTopicOrPartition)?;

        let hw = partition.high_watermark();
        let target_offset = if before_offset == -1 {
            hw
        } else if before_offset < 0 || before_offset > hw {
            return Err(KafkaErrorCode::OffsetOutOfRange);
        } else {
            before_offset
        };

        let current_start = partition.log_start_offset();
        if target_offset <= current_start {
            Ok(current_start)
        } else {
            partition
                .stream
                .truncate_durable(target_offset)
                .map_err(|e| {
                    let msg = e.to_string();
                    if msg.contains("fenced") {
                        KafkaErrorCode::NotLeaderOrFollower
                    } else {
                        KafkaErrorCode::UnknownServer
                    }
                })
        }
    }

    /// Updates topic configurations in the cluster state.
    pub fn update_topic_configs(
        &self,
        name: &str,
        configs: &[(String, Option<String>)],
    ) -> std::result::Result<(), KafkaErrorCode> {
        if !self.has_topic(name) {
            return Err(KafkaErrorCode::UnknownTopicOrPartition);
        }
        let mut topics_guard = self.topics.write();
        if let Some(topic) = topics_guard.get_mut(name) {
            for (k, v) in configs {
                match v {
                    Some(val) => {
                        topic.configs.insert(k.clone(), val.clone());
                    }
                    None => {
                        topic.configs.remove(k);
                    }
                }
            }
        } else {
            let mut configs_map = HashMap::new();
            for (k, v) in configs {
                if let Some(val) = v {
                    configs_map.insert(k.clone(), val.clone());
                }
            }
            let parts = self
                .partitions
                .read()
                .get(name)
                .map(|tp| tp.len() as i32)
                .unwrap_or(0);
            topics_guard.insert(
                name.to_string(),
                TopicRegistration {
                    name: name.to_string(),
                    num_partitions: parts.max(1),
                    replication_factor: 1,
                    configs: configs_map,
                },
            );
        }
        Ok(())
    }

    /// Describes configurations for a specific topic.
    pub fn describe_topic_configs(
        &self,
        name: &str,
        keys: Option<&[String]>,
    ) -> std::result::Result<Vec<DescribeConfigsResourceResult>, KafkaErrorCode> {
        if !self.has_topic(name) {
            return Err(KafkaErrorCode::UnknownTopicOrPartition);
        }

        let topic_configs = self
            .topics
            .read()
            .get(name)
            .map(|t| t.configs.clone())
            .unwrap_or_default();

        let default_configs: &[(&str, &str, bool, bool)] = &[
            ("cleanup.policy", "delete", false, false),
            ("retention.ms", "604800000", false, false),
            ("retention.bytes", "-1", false, false),
            ("max.message.bytes", "1048576", false, false),
            ("min.insync.replicas", "1", false, false),
            ("segment.bytes", "1073741824", false, false),
        ];

        let mut results = Vec::new();

        match keys {
            Some(requested_keys) if !requested_keys.is_empty() => {
                for key in requested_keys {
                    if let Some(val) = topic_configs.get(key) {
                        results.push(DescribeConfigsResourceResult {
                            name: key.clone(),
                            value: Some(val.clone()),
                            read_only: false,
                            is_default: false,
                            config_source: 1, // DynamicTopicConfig
                            is_sensitive: false,
                            synonyms: vec![DescribeConfigsSynonym {
                                name: key.clone(),
                                value: Some(val.clone()),
                                source: 1,
                            }],
                        });
                    } else if let Some((_, def_val, ro, sens)) = default_configs
                        .iter()
                        .find(|(k, _, _, _)| *k == key.as_str())
                    {
                        results.push(DescribeConfigsResourceResult {
                            name: key.clone(),
                            value: Some((*def_val).to_string()),
                            read_only: *ro,
                            is_default: true,
                            config_source: 5, // DefaultConfig
                            is_sensitive: *sens,
                            synonyms: vec![DescribeConfigsSynonym {
                                name: key.clone(),
                                value: Some((*def_val).to_string()),
                                source: 5,
                            }],
                        });
                    } else {
                        results.push(DescribeConfigsResourceResult {
                            name: key.clone(),
                            value: None,
                            read_only: false,
                            is_default: true,
                            config_source: 0,
                            is_sensitive: false,
                            synonyms: Vec::new(),
                        });
                    }
                }
            }
            _ => {
                let mut seen = std::collections::HashSet::new();
                for (key, def_val, ro, sens) in default_configs {
                    seen.insert(key.to_string());
                    if let Some(val) = topic_configs.get(*key) {
                        results.push(DescribeConfigsResourceResult {
                            name: (*key).to_string(),
                            value: Some(val.clone()),
                            read_only: *ro,
                            is_default: false,
                            config_source: 1,
                            is_sensitive: *sens,
                            synonyms: vec![DescribeConfigsSynonym {
                                name: (*key).to_string(),
                                value: Some(val.clone()),
                                source: 1,
                            }],
                        });
                    } else {
                        results.push(DescribeConfigsResourceResult {
                            name: (*key).to_string(),
                            value: Some((*def_val).to_string()),
                            read_only: *ro,
                            is_default: true,
                            config_source: 5,
                            is_sensitive: *sens,
                            synonyms: vec![DescribeConfigsSynonym {
                                name: (*key).to_string(),
                                value: Some((*def_val).to_string()),
                                source: 5,
                            }],
                        });
                    }
                }
                for (k, v) in &topic_configs {
                    if !seen.contains(k) {
                        results.push(DescribeConfigsResourceResult {
                            name: k.clone(),
                            value: Some(v.clone()),
                            read_only: false,
                            is_default: false,
                            config_source: 1,
                            is_sensitive: false,
                            synonyms: vec![DescribeConfigsSynonym {
                                name: k.clone(),
                                value: Some(v.clone()),
                                source: 1,
                            }],
                        });
                    }
                }
            }
        }

        Ok(results)
    }

    /// Describes broker-level configurations.
    pub fn describe_broker_configs(
        &self,
        keys: Option<&[String]>,
    ) -> Vec<DescribeConfigsResourceResult> {
        let broker_configs: &[(&str, String, bool, i8)] = &[
            ("log.retention.ms", "604800000".into(), false, 4),
            ("auto.create.topics.enable", "true".into(), true, 4),
            ("num.partitions", "1".into(), false, 4),
            ("default.replication.factor", "1".into(), false, 4),
            (
                "listeners",
                format!("PLAINTEXT://{}:{}", self.host(), self.port()),
                true,
                4,
            ),
        ];

        let mut results = Vec::new();
        match keys {
            Some(requested_keys) if !requested_keys.is_empty() => {
                for key in requested_keys {
                    if let Some((_, val, ro, src)) = broker_configs
                        .iter()
                        .find(|(k, _, _, _)| *k == key.as_str())
                    {
                        results.push(DescribeConfigsResourceResult {
                            name: key.clone(),
                            value: Some(val.clone()),
                            read_only: *ro,
                            is_default: false,
                            config_source: *src,
                            is_sensitive: false,
                            synonyms: vec![DescribeConfigsSynonym {
                                name: key.clone(),
                                value: Some(val.clone()),
                                source: *src,
                            }],
                        });
                    } else {
                        results.push(DescribeConfigsResourceResult {
                            name: key.clone(),
                            value: None,
                            read_only: false,
                            is_default: true,
                            config_source: 0,
                            is_sensitive: false,
                            synonyms: Vec::new(),
                        });
                    }
                }
            }
            _ => {
                for (key, val, ro, src) in broker_configs {
                    results.push(DescribeConfigsResourceResult {
                        name: (*key).to_string(),
                        value: Some(val.clone()),
                        read_only: *ro,
                        is_default: false,
                        config_source: *src,
                        is_sensitive: false,
                        synonyms: vec![DescribeConfigsSynonym {
                            name: (*key).to_string(),
                            value: Some(val.clone()),
                            source: *src,
                        }],
                    });
                }
            }
        }
        results
    }

    pub fn node_id(&self) -> i32 {
        self.node_id
    }

    pub fn host(&self) -> String {
        self.host.read().clone()
    }

    pub fn port(&self) -> i32 {
        self.port.load(Ordering::Relaxed)
    }

    pub fn set_advertised_host(&self, host: impl Into<String>) {
        *self.host.write() = host.into();
    }

    pub fn set_advertised_port(&self, port: i32) {
        self.port.store(port, Ordering::SeqCst);
    }

    pub fn cluster_id(&self) -> &str {
        &self.cluster_id
    }

    pub fn partition_count(&self) -> usize {
        self.partitions.read().values().map(|tp| tp.len()).sum()
    }

    /// Returns the number of currently active topics without allocating a topic list.
    pub fn topic_count(&self) -> usize {
        if self.multi_broker.load(Ordering::Relaxed) {
            let view = self.topology_view.read();
            let mut count = view.topics.len();
            for name in view.partitions_by_topic.keys() {
                if !view.topics.contains_key(name) {
                    count += 1;
                }
            }
            return count;
        }
        let topics = self.topics.read();
        let partitions = self.partitions.read();
        let mut count = topics.len();
        for (name, parts) in partitions.iter() {
            if !parts.is_empty() && !topics.contains_key(name) {
                count += 1;
            }
        }
        count
    }

    /// Returns a reference to the Tier 1 `LogCache` backing all streams.
    #[inline]
    pub fn log_cache(&self) -> &Arc<LogCache> {
        &self.log_cache
    }

    /// Returns a reference to the Tier 2 `BlockCache` backing cold S3 object reads.
    #[inline]
    pub fn block_cache(&self) -> &Arc<BlockCache> {
        &self.block_cache
    }

    /// Returns a snapshot of all currently provisioned partitions.
    pub fn all_partitions(&self) -> Vec<Arc<Partition>> {
        let guard = self.partitions.read();
        let total: usize = guard.values().map(|tp| tp.len()).sum();
        let mut out = Vec::with_capacity(total);
        for tp in guard.values() {
            for (_, p) in tp.iter_partitions() {
                out.push(Arc::clone(p));
            }
        }
        out
    }

    /// Returns a reference to the shared WAL engine backing all partitions.
    #[inline]
    pub fn wal(&self) -> &Arc<dyn WalEngine> {
        &self.wal
    }

    /// Returns a reference to the shared object storage backend (S3 / memory).
    #[inline]
    pub fn storage(&self) -> &Arc<dyn ObjectStorage> {
        &self.storage
    }

    pub fn reset(&self) {
        self.topics.write().clear();
        self.partitions.write().clear();
        self.next_stream_id.store(100, Ordering::SeqCst);
        self.bump_metadata_version();
    }

    pub fn dump_partition_snapshots(&self) -> Vec<crate::state::PartitionSnapshot> {
        let partitions = self.partitions.read();
        let total: usize = partitions.values().map(|tp| tp.len()).sum();
        let mut snapshots = Vec::with_capacity(total);
        for (topic, topic_parts) in partitions.iter() {
            for (partition_idx, part) in topic_parts.iter_partitions() {
                snapshots.push(crate::state::PartitionSnapshot {
                    topic: topic.clone(),
                    partition: partition_idx,
                    stream_id: part.stream.stream_id(),
                    high_watermark: part.high_watermark(),
                    log_start_offset: part.log_start_offset(),
                });
            }
        }
        snapshots
    }

    /// Deterministic RFC 4122 v5-shaped non-zero 16-byte Topic UUID for `topic`.
    /// Stable across broker restarts and stateless S3 recovery.
    pub fn topic_id_for_name(&self, topic: &str) -> [u8; 16] {
        // Two independent 64-bit FNV-1a + SplitMix64 rounds over cluster_id + NUL + topic.
        let mut h1: u64 = 0xcbf2_9ce4_8422_2325;
        let mut h2: u64 = 0x8422_2325_cbf2_9ce4;
        for &b in self
            .cluster_id
            .as_bytes()
            .iter()
            .chain(std::iter::once(&0u8))
            .chain(topic.as_bytes().iter())
        {
            h1 ^= b as u64;
            h1 = h1.wrapping_mul(0x0000_0100_0000_01b3);
            h2 = h2.wrapping_mul(0x9e37_79b9_7f4a_7c15) ^ (b as u64).wrapping_add(0x517c_c1b7);
        }
        let mix = |mut z: u64| -> u64 {
            z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
            z ^ (z >> 31)
        };
        let hi = mix(h1);
        let lo = mix(h2 ^ hi.rotate_left(17));
        let mut out = [0u8; 16];
        out[..8].copy_from_slice(&hi.to_be_bytes());
        out[8..].copy_from_slice(&lo.to_be_bytes());
        // Set RFC 4122 version (5) and variant (10xx) bits -> guaranteed non-zero.
        out[6] = (out[6] & 0x0f) | 0x50;
        out[8] = (out[8] & 0x3f) | 0x80;
        out
    }

    /// Resolves a 16-byte Topic UUID back to its topic name if known to this broker.
    pub fn topic_name_for_id(&self, topic_id: &[u8; 16]) -> Option<String> {
        if *topic_id == [0u8; 16] {
            return None;
        }
        if self.multi_broker.load(Ordering::Relaxed) {
            let view = self.topology_view.read();
            for name in view.topics.keys() {
                if self.topic_id_for_name(name) == *topic_id {
                    return Some(name.clone());
                }
            }
            for name in view.partitions_by_topic.keys() {
                if self.topic_id_for_name(name) == *topic_id {
                    return Some(name.clone());
                }
            }
            return None;
        }
        {
            let topics = self.topics.read();
            for name in topics.keys() {
                if self.topic_id_for_name(name) == *topic_id {
                    return Some(name.clone());
                }
            }
        }
        let partitions = self.partitions.read();
        for name in partitions.keys() {
            if self.topic_id_for_name(name) == *topic_id {
                return Some(name.clone());
            }
        }
        None
    }

    /// Returns the sorted list of provisioned partition indices for `topic` (if it exists).
    pub fn topic_partition_indices(&self, topic: &str) -> Option<Vec<i32>> {
        if self.multi_broker.load(Ordering::Relaxed) {
            let view = self.topology_view.read();
            let mut indices: Vec<i32> = view
                .partitions_by_topic
                .get(topic)?
                .keys()
                .copied()
                .collect();
            if indices.is_empty() {
                return None;
            }
            indices.sort_unstable();
            return Some(indices);
        }
        let partitions = self.partitions.read();
        let topic_parts = partitions.get(topic)?;
        let mut indices: Vec<i32> = topic_parts.iter_partitions().map(|(idx, _)| idx).collect();
        if indices.is_empty() {
            return None;
        }
        indices.sort_unstable();
        Some(indices)
    }

    /// Constructs standard Kafka `MetadataResponse` with default auto-creation enabled.
    pub fn build_metadata(&self, requested_topics: Option<&[String]>) -> MetadataResponse {
        self.build_metadata_with_auto_create(requested_topics, true)
    }

    /// Constructs standard Kafka `MetadataResponse` allowing fine-grained control over auto-creation.
    pub fn build_metadata_with_auto_create(
        &self,
        requested_topics: Option<&[String]>,
        allow_auto_create: bool,
    ) -> MetadataResponse {
        self.build_metadata_for_request(requested_topics, &[], allow_auto_create)
    }

    /// Constructs a `MetadataResponse` supporting both topic names and v10+ Topic UUID lookups.
    /// In multi-broker mode, reads from a single immutable `Arc<TopologyView>` snapshot so
    /// brokers, controller_id, topics, and partition leaders are guaranteed consistent.
    pub fn build_metadata_for_request(
        &self,
        requested_topics: Option<&[String]>,
        requested_topic_ids: &[[u8; 16]],
        allow_auto_create: bool,
    ) -> MetadataResponse {
        let is_multi = self.multi_broker.load(Ordering::Relaxed);
        let multi_view = if is_multi {
            Some(Arc::clone(&*self.topology_view.read()))
        } else {
            None
        };

        let brokers = if let Some(ref view) = multi_view {
            if view.brokers.is_empty() {
                vec![BrokerMetadata {
                    node_id: self.node_id,
                    host: self.host(),
                    port: self.port(),
                    rack: self.rack.read().clone(),
                }]
            } else {
                view.brokers
                    .iter()
                    .map(|b| BrokerMetadata {
                        node_id: b.node_id,
                        host: b.host.clone(),
                        port: b.port,
                        rack: b.rack.clone(),
                    })
                    .collect()
            }
        } else {
            vec![BrokerMetadata {
                node_id: self.node_id,
                host: self.host(),
                port: self.port(),
                rack: self.rack.read().clone(),
            }]
        };
        let controller_id = if let Some(ref view) = multi_view {
            if view.controller_id >= 0 {
                view.controller_id
            } else {
                self.node_id
            }
        } else {
            self.node_id
        };

        let mut topic_map: HashMap<String, Vec<(i32, i32, i32)>> = HashMap::new();

        if let Some(ref view) = multi_view {
            match requested_topics {
                Some(req_t) => {
                    for t in req_t {
                        if let Some(pmap) = view.partitions_by_topic.get(t) {
                            let entries: Vec<(i32, i32, i32)> = pmap
                                .values()
                                .map(|pa| (pa.partition, pa.leader_node_id, pa.leader_epoch))
                                .collect();
                            if !entries.is_empty() {
                                topic_map.insert(t.clone(), entries);
                            }
                        }
                    }
                }
                None => {
                    for (t_name, pmap) in &view.partitions_by_topic {
                        let entries: Vec<(i32, i32, i32)> = pmap
                            .values()
                            .map(|pa| (pa.partition, pa.leader_node_id, pa.leader_epoch))
                            .collect();
                        if !entries.is_empty() {
                            topic_map.insert(t_name.clone(), entries);
                        }
                    }
                }
            }
        } else {
            let partitions = self.partitions.read();
            match requested_topics {
                Some(req_t) => {
                    for t in req_t {
                        if let Some(topic_parts) = partitions.get(t) {
                            let indices: Vec<(i32, i32, i32)> = topic_parts
                                .iter_partitions()
                                .map(|(idx, _)| (idx, self.node_id, 0))
                                .collect();
                            if !indices.is_empty() {
                                topic_map.insert(t.clone(), indices);
                            }
                        }
                    }
                }
                None => {
                    for (topic_name, topic_parts) in partitions.iter() {
                        let indices: Vec<(i32, i32, i32)> = topic_parts
                            .iter_partitions()
                            .map(|(idx, _)| (idx, self.node_id, 0))
                            .collect();
                        if !indices.is_empty() {
                            topic_map.insert(topic_name.clone(), indices);
                        }
                    }
                }
            }
        }

        let mut unknown_topic_ids: Vec<[u8; 16]> = Vec::new();
        for tid in requested_topic_ids {
            if let Some(ref view) = multi_view {
                let resolved_name = view
                    .topics
                    .keys()
                    .chain(view.partitions_by_topic.keys())
                    .find(|name| self.topic_id_for_name(name) == *tid)
                    .cloned();
                if let Some(name) = resolved_name {
                    if let Some(pmap) = view.partitions_by_topic.get(&name) {
                        let entries: Vec<(i32, i32, i32)> = pmap
                            .values()
                            .map(|pa| (pa.partition, pa.leader_node_id, pa.leader_epoch))
                            .collect();
                        if !entries.is_empty() {
                            topic_map.insert(name, entries);
                            continue;
                        }
                    }
                }
                unknown_topic_ids.push(*tid);
            } else if let Some(name) = self.topic_name_for_id(tid) {
                if let Some(indices) = self.topic_partition_indices(&name) {
                    topic_map.insert(
                        name,
                        indices
                            .into_iter()
                            .map(|idx| (idx, self.node_id, 0))
                            .collect(),
                    );
                } else {
                    unknown_topic_ids.push(*tid);
                }
            } else {
                unknown_topic_ids.push(*tid);
            }
        }

        let mut not_found_topics = Vec::new();
        if let Some(req_t) = requested_topics {
            for t in req_t {
                if !topic_map.contains_key(t) {
                    if allow_auto_create && !is_multi {
                        let _ = self.get_or_create_partition_by_name(t, 0);
                        topic_map.insert(t.clone(), vec![(0, self.node_id, 0)]);
                    } else {
                        not_found_topics.push(t.clone());
                    }
                }
            }
        }

        let mut topics = Vec::new();
        for (topic_name, mut p_entries) in topic_map {
            p_entries.sort_unstable_by_key(|&(p_idx, _, _)| p_idx);
            let mut part_metas = Vec::with_capacity(p_entries.len());
            for (p_idx, leader_id, leader_epoch) in p_entries {
                part_metas.push(PartitionMetadata {
                    error_code: KafkaErrorCode::None,
                    partition_index: p_idx,
                    leader_id,
                    leader_epoch,
                    replica_nodes: vec![leader_id],
                    isr_nodes: vec![leader_id],
                });
            }

            let topic_id = self.topic_id_for_name(&topic_name);
            topics.push(TopicMetadata {
                error_code: KafkaErrorCode::None,
                name: topic_name,
                topic_id,
                is_internal: false,
                partitions: part_metas,
            });
        }

        for nf_topic in not_found_topics {
            topics.push(TopicMetadata {
                error_code: KafkaErrorCode::UnknownTopicOrPartition,
                name: nf_topic,
                topic_id: [0u8; 16],
                is_internal: false,
                partitions: Vec::new(),
            });
        }

        for unknown_tid in unknown_topic_ids {
            topics.push(TopicMetadata {
                error_code: KafkaErrorCode::UnknownTopicId,
                name: String::new(),
                topic_id: unknown_tid,
                is_internal: false,
                partitions: Vec::new(),
            });
        }

        MetadataResponse {
            throttle_time_ms: 0,
            brokers,
            cluster_id: Some(self.cluster_id.clone()),
            controller_id,
            topics,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use oxidemq_s3stream::client::MemoryObjectStorage;
    use oxidemq_wal::memory::MemoryWal;

    #[test]
    fn test_cluster_state_auto_create_partition() {
        let wal = Arc::new(MemoryWal::new());
        let storage = Arc::new(MemoryObjectStorage::new());
        let log_cache = Arc::new(LogCache::new(1024 * 1024));
        let block_cache = Arc::new(BlockCache::new(1024 * 1024));

        let state = ClusterState::new(
            1,
            "127.0.0.1",
            9092,
            "test-cluster",
            wal,
            storage,
            log_cache,
            block_cache,
        );

        let tp = TopicPartition::new("telemetry", 0);
        let p1 = state.get_or_create_partition(&tp);
        let p2 = state.get_or_create_partition(&tp);

        assert_eq!(p1.topic_partition, tp);
        assert_eq!(p1.stream.stream_id(), p2.stream.stream_id());

        let meta = state.build_metadata(Some(&["telemetry".to_string()]));
        assert_eq!(meta.brokers.len(), 1);
        assert_eq!(meta.topics.len(), 1);
        assert_eq!(meta.topics[0].name, "telemetry");
        assert_eq!(meta.topics[0].partitions.len(), 1);

        assert!(state.get_partition(&tp).is_some());
        assert!(state
            .get_partition(&TopicPartition::new("non-existent", 0))
            .is_none());

        assert_eq!(state.node_id(), 1);
        assert_eq!(state.host(), "127.0.0.1");
        assert_eq!(state.port(), 9092);
        assert_eq!(state.cluster_id(), "test-cluster");
        assert_eq!(state.partition_count(), 1);

        state.set_advertised_host("broker-new.com");
        state.set_advertised_port(9095);
        assert_eq!(state.host(), "broker-new.com");
        assert_eq!(state.port(), 9095);

        let snapshots = state.dump_partition_snapshots();
        assert_eq!(snapshots.len(), 1);
        assert_eq!(snapshots[0].topic, "telemetry");

        let all_meta = state.build_metadata(None);
        assert_eq!(all_meta.topics.len(), 1);

        state.reset();
        assert_eq!(state.partition_count(), 0);
    }

    #[test]
    fn test_dynamic_topic_create_delete_and_metadata() {
        let wal = Arc::new(MemoryWal::new());
        let storage = Arc::new(MemoryObjectStorage::new());
        let log_cache = Arc::new(LogCache::new(1024 * 1024));
        let block_cache = Arc::new(BlockCache::new(1024 * 1024));

        let state = ClusterState::new(
            1,
            "127.0.0.1",
            9092,
            "test-cluster",
            wal,
            storage,
            log_cache,
            block_cache,
        );

        // 1. Create topic with 3 partitions and configs
        let mut configs = HashMap::new();
        configs.insert("retention.ms".into(), "60000".into());
        let res = state.create_topic("orders", 3, 1, configs);
        assert_eq!(res, Ok(()));
        assert!(state.has_topic("orders"));
        assert_eq!(state.partition_count(), 3);

        let topic_meta = state.get_topic("orders").unwrap();
        assert_eq!(topic_meta.num_partitions, 3);
        assert_eq!(topic_meta.replication_factor, 1);
        assert_eq!(
            topic_meta.configs.get("retention.ms").map(String::as_str),
            Some("60000")
        );

        // 2. Query metadata for "orders"
        let meta = state.build_metadata(Some(&["orders".to_string()]));
        assert_eq!(meta.topics.len(), 1);
        assert_eq!(meta.topics[0].name, "orders");
        assert_eq!(meta.topics[0].error_code, KafkaErrorCode::None);
        assert_eq!(meta.topics[0].partitions.len(), 3);
        assert_eq!(meta.topics[0].partitions[0].partition_index, 0);
        assert_eq!(meta.topics[0].partitions[1].partition_index, 1);
        assert_eq!(meta.topics[0].partitions[2].partition_index, 2);

        // 3. Validation errors
        assert_eq!(
            state.create_topic("", 1, 1, HashMap::new()),
            Err(KafkaErrorCode::InvalidTopicException)
        );
        assert_eq!(
            state.create_topic(".", 1, 1, HashMap::new()),
            Err(KafkaErrorCode::InvalidTopicException)
        );
        assert_eq!(
            state.create_topic("invalid topic spaces!", 1, 1, HashMap::new()),
            Err(KafkaErrorCode::InvalidTopicException)
        );
        assert_eq!(
            state.create_topic("orders", 1, 1, HashMap::new()),
            Err(KafkaErrorCode::TopicAlreadyExists)
        );
        assert_eq!(
            state.create_topic("new-topic", 0, 1, HashMap::new()),
            Err(KafkaErrorCode::InvalidPartitions)
        );
        assert_eq!(
            state.create_topic("new-topic", 1, 0, HashMap::new()),
            Err(KafkaErrorCode::InvalidReplicationFactor)
        );

        // 4. Query metadata without auto-create for non-existent topic
        let non_existent_meta =
            state.build_metadata_with_auto_create(Some(&["nonexistent".to_string()]), false);
        assert_eq!(non_existent_meta.topics.len(), 1);
        assert_eq!(non_existent_meta.topics[0].name, "nonexistent");
        assert_eq!(
            non_existent_meta.topics[0].error_code,
            KafkaErrorCode::UnknownTopicOrPartition
        );
        assert_eq!(non_existent_meta.topics[0].partitions.len(), 0);

        // 5. Delete topic
        let del_res = state.delete_topic("orders");
        assert_eq!(del_res, Ok(()));
        assert!(!state.has_topic("orders"));
        assert_eq!(state.partition_count(), 0);

        // 6. Second delete should fail with UnknownTopicOrPartition
        let del_res2 = state.delete_topic("orders");
        assert_eq!(del_res2, Err(KafkaErrorCode::UnknownTopicOrPartition));
    }

    #[test]
    fn test_zero_alloc_dense_sparse_and_batch_partition_resolution() {
        let wal = Arc::new(MemoryWal::new());
        let storage = Arc::new(MemoryObjectStorage::new());
        let log_cache = Arc::new(LogCache::new(1024 * 1024));
        let block_cache = Arc::new(BlockCache::new(1024 * 1024));

        let state = ClusterState::new(
            1,
            "127.0.0.1",
            9092,
            "test-cluster",
            wal,
            storage,
            log_cache,
            block_cache,
        );

        state
            .create_topic("events", 16, 1, HashMap::new())
            .expect("create_topic should succeed");
        assert_eq!(state.partition_count(), 16);

        // Hot-path single-lock batch resolution preserves exact order
        let order = [15, 0, 7, 3, 12];
        let resolved = state.resolve_topic_partitions_iter("events", order.iter().copied());
        assert_eq!(resolved.len(), order.len());
        for (part, expected_pid) in resolved.iter().zip(order.iter()) {
            assert_eq!(part.topic_partition.topic, "events");
            assert_eq!(part.topic_partition.partition, *expected_pid);
            let direct = state
                .get_partition_by_name("events", *expected_pid)
                .expect("partition must exist");
            assert_eq!(part.stream.stream_id(), direct.stream.stream_id());
        }

        // Cold-path mixed existing + missing partitions auto-creates in exact order
        let mixed = [0, 1, 20, 21];
        let mixed_parts = state.resolve_topic_partitions_iter("events", mixed.iter().copied());
        assert_eq!(mixed_parts.len(), 4);
        assert_eq!(mixed_parts[2].topic_partition.partition, 20);
        assert_eq!(mixed_parts[3].topic_partition.partition, 21);
        assert_eq!(state.partition_count(), 18);

        // Sparse/out-of-range partition IDs fall back cleanly without huge Vec allocation
        let sparse_hi = state.get_or_create_partition_by_name("events", 15_000);
        let sparse_neg = state.get_or_create_partition_by_name("events", -1);
        assert_eq!(sparse_hi.topic_partition.partition, 15_000);
        assert_eq!(sparse_neg.topic_partition.partition, -1);
        assert_eq!(state.partition_count(), 20);
        assert_eq!(state.all_partitions().len(), 20);
        assert!(state.get_partition_by_name("events", 15_000).is_some());
        assert!(state.get_partition_by_name("events", -1).is_some());

        // Delete removes both dense and sparse partitions
        assert_eq!(state.delete_topic("events"), Ok(()));
        assert_eq!(state.partition_count(), 0);
        assert!(state.get_partition_by_name("events", 0).is_none());
        assert!(state.get_partition_by_name("events", 15_000).is_none());
    }
}
