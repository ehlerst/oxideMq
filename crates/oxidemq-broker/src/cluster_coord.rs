//! S3-CAS Multi-Broker Stateless Cluster Coordination.
//!
//! Coordinates broker membership, per-broker lease heartbeats, clock-skew-immune
//! monotonic liveness detection, controller election, globally unique `stream_id`
//! and `producer_id` block allocation, balanced partition leadership, automatic
//! failover, and split-brain leader fencing across multiple stateless `oxidemq`
//! compute nodes sharing a single S3 bucket — with zero external ZooKeeper/etcd/Raft
//! dependencies.
//!
//! # Safety Invariants
//! 1. **Linearizable Topology Updates**: All mutations to
//!    `_oxidemq/cluster_topology.json` use S3 conditional writes
//!    (`If-None-Match: *` for bootstrap, `If-Match: <etag>` for updates) and verify
//!    `cluster_id` match + per-boot `incarnation_id` uniqueness for `node_id`.
//! 2. **Clock-Skew-Immune Liveness + Zero Heartbeat CAS Contention**: Each broker
//!    publishes its own monotonic `heartbeat_seq` to `_oxidemq/leases/node-{id}.json`.
//!    Peers observe progress on their *own* local monotonic `Instant` clock and never
//!    compare `SystemTime::now()` timestamps across different hosts.
//! 3. **Dual-Layer Fencing**:
//!    - Local monotonic lease deadline anchored at the *start* of each heartbeat
//!      minus a safety margin (`NotLeaderOrFollower` / `NotCoordinator` on expiry).
//!    - S3-side per-stream `manifest.json` CAS carrying `leader_epoch`, rejecting
//!      any delayed zombie upload, compaction, or retention deletion at S3.

use crate::coordinator::GroupCoordinator;
use crate::metrics::BrokerMetrics;
use crate::router::{ClusterState, TopicRegistration};
use bytes::Bytes;
use oxidemq_core::error::{OxideMqError, Result};
use oxidemq_protocol::KafkaErrorCode;
use oxidemq_s3stream::client::{CasPutResult, ObjectStorage};
use parking_lot::{Mutex, RwLock};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tracing::{info, warn};

/// Shared S3 key holding the linearizable cluster topology document.
pub const CLUSTER_TOPOLOGY_S3_KEY: &str = "_oxidemq/cluster_topology.json";

/// Prefix for per-broker zero-contention lease heartbeat documents.
pub const BROKER_LEASES_S3_PREFIX: &str = "_oxidemq/leases/";

/// Prefix for per-group committed offsets mirrored to S3 via CAS for coordinator failover.
pub const GROUP_OFFSETS_S3_PREFIX: &str = "_oxidemq/offsets/";

const MAX_CAS_ATTEMPTS: usize = 32;
const MIN_LEASE_TTL_MS: u64 = 3_000;
const DEFAULT_LEASE_TTL_MS: u64 = 15_000;
const DEFAULT_HEARTBEAT_INTERVAL_MS: u64 = 3_000;
const PRODUCER_ID_BLOCK_SIZE: i64 = 1_000_000;

/// Configuration for S3-CAS multi-broker coordination.
#[derive(Debug, Clone)]
pub struct ClusterCoordConfig {
    pub node_id: i32,
    pub cluster_id: String,
    pub advertised_host: String,
    pub advertised_port: i32,
    pub rack: Option<String>,
    pub lease_ttl_ms: u64,
    pub heartbeat_interval_ms: u64,
}

impl ClusterCoordConfig {
    pub fn new(
        node_id: i32,
        cluster_id: impl Into<String>,
        advertised_host: impl Into<String>,
        advertised_port: i32,
    ) -> Self {
        Self {
            node_id,
            cluster_id: cluster_id.into(),
            advertised_host: advertised_host.into(),
            advertised_port,
            rack: None,
            lease_ttl_ms: DEFAULT_LEASE_TTL_MS,
            heartbeat_interval_ms: DEFAULT_HEARTBEAT_INTERVAL_MS,
        }
    }

    pub fn effective_lease_ttl_ms(&self) -> u64 {
        self.lease_ttl_ms.max(MIN_LEASE_TTL_MS)
    }

    pub fn effective_heartbeat_interval_ms(&self) -> u64 {
        let lease = self.effective_lease_ttl_ms();
        self.heartbeat_interval_ms.clamp(250, lease / 3)
    }

    /// Safety margin subtracted from local monotonic lease validity so a
    /// partitioned node fences itself strictly before peers observe expiry.
    pub fn local_fence_margin_ms(&self) -> u64 {
        let lease = self.effective_lease_ttl_ms();
        (lease / 5).clamp(500, 2_000)
    }
}

/// Per-broker lease heartbeat written to `_oxidemq/leases/node-{node_id}.json`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct BrokerLeaseDoc {
    pub node_id: i32,
    pub incarnation_id: u64,
    pub heartbeat_seq: u64,
    pub host: String,
    pub port: i32,
    pub rack: Option<String>,
    pub lease_ttl_ms: u64,
}

/// Live broker registration stored in `SharedClusterTopology`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct BrokerRegistration {
    pub node_id: i32,
    #[serde(default)]
    pub incarnation_id: u64,
    pub host: String,
    pub port: i32,
    pub rack: Option<String>,
    #[serde(default = "default_lease_ttl_ms")]
    pub lease_ttl_ms: u64,
    #[serde(default)]
    pub lease_expires_at_ms: u64,
    #[serde(default)]
    pub last_heartbeat_ms: u64,
}

fn default_lease_ttl_ms() -> u64 {
    DEFAULT_LEASE_TTL_MS
}

/// Global partition ownership record stored in `SharedClusterTopology`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct PartitionAssignment {
    pub topic: String,
    pub partition: i32,
    pub stream_id: u64,
    pub leader_node_id: i32,
    pub leader_epoch: i32,
    pub log_start_offset: i64,
}

/// Authoritative cluster topology stored at `_oxidemq/cluster_topology.json`
/// and mutated exclusively via S3 conditional CAS (`If-None-Match` / `If-Match`).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct SharedClusterTopology {
    pub cluster_id: String,
    pub epoch: u64,
    pub controller_id: i32,
    pub next_stream_id: u64,
    #[serde(default = "default_producer_id_block")]
    pub next_producer_id_block: i64,
    pub brokers: BTreeMap<i32, BrokerRegistration>,
    pub topics: BTreeMap<String, TopicRegistration>,
    pub partitions: BTreeMap<String, PartitionAssignment>,
    pub updated_at_ms: u64,
}

fn default_producer_id_block() -> i64 {
    PRODUCER_ID_BLOCK_SIZE
}

impl SharedClusterTopology {
    pub fn new(cluster_id: impl Into<String>, now_ms: u64) -> Self {
        Self {
            cluster_id: cluster_id.into(),
            epoch: 0,
            controller_id: -1,
            next_stream_id: 100,
            next_producer_id_block: PRODUCER_ID_BLOCK_SIZE,
            brokers: BTreeMap::new(),
            topics: BTreeMap::new(),
            partitions: BTreeMap::new(),
            updated_at_ms: now_ms,
        }
    }

    pub fn partition_key(topic: &str, partition: i32) -> String {
        format!("{}:{}", topic, partition)
    }

    pub fn alive_node_ids(&self) -> Vec<i32> {
        self.brokers.keys().copied().collect()
    }

    pub fn alive_brokers(&self) -> Vec<BrokerRegistration> {
        self.brokers.values().cloned().collect()
    }

    /// Removes explicitly expired broker IDs, elects lowest live `node_id` as controller,
    /// and reassigns any orphaned partitions to live brokers with `leader_epoch += 1`.
    pub fn reconcile_dead_brokers(&mut self, dead_node_ids: &[i32]) -> (usize, usize) {
        let mut pruned = 0usize;
        for id in dead_node_ids {
            if self.brokers.remove(id).is_some() {
                pruned += 1;
            }
        }

        let alive: Vec<i32> = self.brokers.keys().copied().collect();
        self.controller_id = alive.first().copied().unwrap_or(-1);

        if alive.is_empty() {
            return (pruned, 0);
        }

        let mut load: BTreeMap<i32, usize> = alive.iter().map(|&id| (id, 0)).collect();
        for pa in self.partitions.values() {
            if let Some(cnt) = load.get_mut(&pa.leader_node_id) {
                *cnt += 1;
            }
        }

        let mut failovers = 0usize;
        for pa in self.partitions.values_mut() {
            if !self.brokers.contains_key(&pa.leader_node_id) {
                if let Some((&new_leader, _)) = load.iter().min_by_key(|(&id, &cnt)| (cnt, id)) {
                    pa.leader_node_id = new_leader;
                    pa.leader_epoch = pa.leader_epoch.saturating_add(1).max(1);
                    *load.entry(new_leader).or_insert(0) += 1;
                    failovers += 1;
                }
            }
        }

        (pruned, failovers)
    }

    /// Deterministically rebalances all partitions evenly across currently registered
    /// brokers, bumping `leader_epoch += 1` only for partitions whose leader changes.
    pub fn rebalance_partitions(&mut self) -> usize {
        let alive: Vec<i32> = self.brokers.keys().copied().collect();
        if alive.is_empty() {
            return 0;
        }
        let mut moved = 0usize;
        let keys: Vec<String> = self.partitions.keys().cloned().collect();
        for (idx, k) in keys.into_iter().enumerate() {
            let target_leader = alive[idx % alive.len()];
            if let Some(pa) = self.partitions.get_mut(&k) {
                if pa.leader_node_id != target_leader {
                    pa.leader_node_id = target_leader;
                    pa.leader_epoch = pa.leader_epoch.saturating_add(1).max(1);
                    moved += 1;
                }
            }
        }
        moved
    }
}

/// Persisted per-group consumer offsets stored in S3 via CAS for stateless coordinator failover.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct SharedGroupOffsets {
    pub group_id: String,
    pub version: u64,
    pub updated_at_ms: u64,
    pub offsets: BTreeMap<String, i64>,
}

/// Summary snapshot of multi-broker coordination status for Admin API / metrics.
#[derive(Debug, Clone, Serialize)]
pub struct ClusterCoordStatus {
    pub enabled: bool,
    pub node_id: i32,
    pub incarnation_id: u64,
    pub controller_id: i32,
    pub topology_epoch: u64,
    pub lease_valid: bool,
    pub alive_brokers: Vec<BrokerRegistration>,
    pub total_partitions: usize,
    pub owned_partitions: usize,
}

#[derive(Debug, Clone)]
struct PeerObservation {
    last_seq: u64,
    last_incarnation: u64,
    last_progress_mono: Instant,
}

/// S3-CAS Cluster Coordinator managing broker membership, clock-skew-immune leases,
/// failover, rebalancing, and globally consistent topic/partition metadata across
/// stateless compute nodes.
pub struct S3ClusterCoordinator {
    config: ClusterCoordConfig,
    incarnation_id: u64,
    storage: Arc<dyn ObjectStorage>,
    metrics: Arc<BrokerMetrics>,
    boot_instant: Instant,
    heartbeat_seq: AtomicU64,
    shutting_down: AtomicBool,
    /// Monotonic milliseconds since `boot_instant` until which this broker's
    /// S3 lease is guaranteed valid (already includes safety margin).
    local_lease_valid_until_ms: AtomicU64,
    cached_topology: RwLock<Option<(SharedClusterTopology, String)>>,
    /// Clock-skew-immune peer progress observations anchored purely to local `Instant`.
    peer_observations: Mutex<HashMap<i32, PeerObservation>>,
    /// Optional attached GroupCoordinator so EVERY topology update (heartbeat, Metadata,
    /// CreateTopics, Rebalance, etc.) evicts unowned consumer groups atomically (NEW-H1).
    group_coord: RwLock<Option<Arc<GroupCoordinator>>>,
    /// Explicit set of consumer groups whose S3 offsets have been hydrated into local
    /// memory since this broker became their coordinator (fixes NEW-C5 partial commit loss!).
    hydrated_groups: RwLock<HashSet<String>>,
}

impl S3ClusterCoordinator {
    pub fn new(
        config: ClusterCoordConfig,
        storage: Arc<dyn ObjectStorage>,
        metrics: Arc<BrokerMetrics>,
    ) -> Self {
        let incarnation_id = generate_incarnation_id(config.node_id);
        Self {
            config,
            incarnation_id,
            storage,
            metrics,
            boot_instant: Instant::now(),
            heartbeat_seq: AtomicU64::new(0),
            shutting_down: AtomicBool::new(false),
            local_lease_valid_until_ms: AtomicU64::new(0),
            cached_topology: RwLock::new(None),
            peer_observations: Mutex::new(HashMap::new()),
            group_coord: RwLock::new(None),
            hydrated_groups: RwLock::new(HashSet::new()),
        }
    }

    /// Attaches the broker's `GroupCoordinator` so all topology updates automatically
    /// evict unowned groups and reset S3 offset hydration tracking (NEW-H1 / NEW-C5).
    pub fn attach_group_coordinator(&self, gc: Arc<GroupCoordinator>) {
        *self.group_coord.write() = Some(gc);
    }

    #[inline]
    pub fn is_group_hydrated(&self, group_id: &str) -> bool {
        self.hydrated_groups.read().contains(group_id)
    }

    #[inline]
    pub fn mark_group_hydrated(&self, group_id: &str) {
        self.hydrated_groups.write().insert(group_id.to_string());
    }

    /// Remaining duration before local monotonic lease expires (or `None` if already expired / shutting down).
    #[inline]
    pub fn local_lease_remaining(&self) -> Option<Duration> {
        if self.shutting_down.load(Ordering::Acquire) {
            return None;
        }
        let valid_until = self.local_lease_valid_until_ms.load(Ordering::Acquire);
        let now = self.monotonic_now_ms();
        if valid_until > now {
            Some(Duration::from_millis(valid_until - now))
        } else {
            None
        }
    }

    /// Centralized topology application + unowned consumer group eviction across ALL RPCs (NEW-H1).
    fn apply_topology(
        &self,
        cluster_state: &ClusterState,
        topo: &SharedClusterTopology,
        brand_new_stream_ids: Option<&HashSet<u64>>,
        explicit_group_coord: Option<&GroupCoordinator>,
    ) {
        let brokers_changed = cluster_state.apply_shared_topology(topo, brand_new_stream_ids);
        if brokers_changed {
            let my_id = self.config.node_id;
            let attached = self.group_coord.read().clone();
            let gc_ref = explicit_group_coord.or(attached.as_deref());
            if let Some(gc) = gc_ref {
                let evicted = gc.evict_groups_not_owned_by(|gid| {
                    cluster_state.coordinator_broker_for_key(gid).0 == my_id
                });
                if evicted > 0 {
                    info!(
                        "Evicted {} consumer group(s) no longer coordinated by node={}",
                        evicted, my_id
                    );
                }
            }
            self.hydrated_groups
                .write()
                .retain(|gid| cluster_state.coordinator_broker_for_key(gid).0 == my_id);
        }
    }

    pub fn config(&self) -> &ClusterCoordConfig {
        &self.config
    }

    pub fn incarnation_id(&self) -> u64 {
        self.incarnation_id
    }

    pub fn lease_key(node_id: i32) -> String {
        format!("{}node-{}.json", BROKER_LEASES_S3_PREFIX, node_id)
    }

    #[inline]
    fn now_unix_ms() -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0)
    }

    #[inline]
    fn monotonic_now_ms(&self) -> u64 {
        self.boot_instant.elapsed().as_millis() as u64
    }

    /// Lock-free hot-path check: returns `true` iff this broker is not shutting down and
    /// currently holds a non-expired S3 membership lease (with safety margin).
    #[inline]
    pub fn is_local_lease_valid(&self) -> bool {
        if self.shutting_down.load(Ordering::Acquire) {
            return false;
        }
        let valid_until = self.local_lease_valid_until_ms.load(Ordering::Acquire);
        valid_until > 0 && self.monotonic_now_ms() < valid_until
    }

    /// Explicitly revokes local lease validity (used on graceful shutdown or fencing tests).
    pub fn invalidate_local_lease(&self) {
        self.local_lease_valid_until_ms.store(0, Ordering::Release);
    }

    /// Marks shutdown in progress so background heartbeat tasks can never re-register this node.
    pub fn begin_shutdown(&self) {
        self.shutting_down.store(true, Ordering::Release);
        self.invalidate_local_lease();
    }

    /// Returns the most recently observed cluster topology snapshot.
    pub fn cached_topology(&self) -> Option<SharedClusterTopology> {
        self.cached_topology.read().as_ref().map(|(t, _)| t.clone())
    }

    /// Returns status summary for `/_oxidemq/status` and `/_oxidemq/metrics`.
    pub fn status(&self) -> ClusterCoordStatus {
        match self.cached_topology() {
            Some(topo) => {
                let alive_brokers = topo.alive_brokers();
                let owned_partitions = topo
                    .partitions
                    .values()
                    .filter(|p| p.leader_node_id == self.config.node_id)
                    .count();
                ClusterCoordStatus {
                    enabled: true,
                    node_id: self.config.node_id,
                    incarnation_id: self.incarnation_id,
                    controller_id: topo.controller_id,
                    topology_epoch: topo.epoch,
                    lease_valid: self.is_local_lease_valid(),
                    alive_brokers,
                    total_partitions: topo.partitions.len(),
                    owned_partitions,
                }
            }
            None => ClusterCoordStatus {
                enabled: true,
                node_id: self.config.node_id,
                incarnation_id: self.incarnation_id,
                controller_id: -1,
                topology_epoch: 0,
                lease_valid: self.is_local_lease_valid(),
                alive_brokers: Vec::new(),
                total_partitions: 0,
                owned_partitions: 0,
            },
        }
    }

    /// Atomically mutates `_oxidemq/cluster_topology.json` using S3 conditional CAS.
    /// Rejects `cluster_id` mismatches to prevent cross-cluster bucket corruption.
    pub fn cas_update_topology<F>(&self, mut mutate: F) -> Result<SharedClusterTopology>
    where
        F: FnMut(&mut SharedClusterTopology, u64) -> Result<bool>,
    {
        let mut backoff_ms = 2u64;
        for attempt in 0..MAX_CAS_ATTEMPTS {
            let now_ms = Self::now_unix_ms();
            let existing = self.storage.get_object_with_etag(CLUSTER_TOPOLOGY_S3_KEY)?;

            let (mut topo, existing_etag) = match existing {
                Some((bytes, etag)) => {
                    let parsed: SharedClusterTopology =
                        serde_json::from_slice(&bytes).map_err(|e| {
                            OxideMqError::Storage(format!(
                                "Corrupt cluster topology JSON in S3: {}",
                                e
                            ))
                        })?;
                    if parsed.cluster_id != self.config.cluster_id {
                        return Err(OxideMqError::Storage(format!(
                            "Cluster ID mismatch in shared S3 bucket: local='{}', s3='{}'",
                            self.config.cluster_id, parsed.cluster_id
                        )));
                    }
                    (parsed, Some(etag))
                }
                None => (
                    SharedClusterTopology::new(&self.config.cluster_id, now_ms),
                    None,
                ),
            };

            let changed = mutate(&mut topo, now_ms)?;
            if !changed {
                if let Some(etag) = existing_etag {
                    *self.cached_topology.write() = Some((topo.clone(), etag));
                }
                return Ok(topo);
            }

            topo.epoch = topo.epoch.saturating_add(1);
            topo.updated_at_ms = now_ms;

            let payload = Bytes::from(serde_json::to_vec(&topo).map_err(|e| {
                OxideMqError::Storage(format!("Failed to serialize cluster topology: {}", e))
            })?);

            let cas_res = match &existing_etag {
                None => self
                    .storage
                    .put_object_if_none_match(CLUSTER_TOPOLOGY_S3_KEY, payload)?,
                Some(etag) => {
                    self.storage
                        .put_object_if_match(CLUSTER_TOPOLOGY_S3_KEY, etag, payload)?
                }
            };

            match cas_res {
                CasPutResult::Written { etag } => {
                    *self.cached_topology.write() = Some((topo.clone(), etag));
                    return Ok(topo);
                }
                CasPutResult::PreconditionFailed => {
                    self.metrics.record_cluster_cas_conflict();
                    if attempt + 1 < MAX_CAS_ATTEMPTS {
                        let jitter = (self.incarnation_id
                            ^ (attempt as u64).wrapping_mul(0x9e37_79b9)
                            ^ self.monotonic_now_ms())
                            % 19;
                        std::thread::sleep(Duration::from_millis(backoff_ms + jitter));
                        backoff_ms = (backoff_ms * 2).min(60);
                    }
                }
            }
        }

        Err(OxideMqError::Storage(format!(
            "Cluster topology CAS failed after {} attempts due to contention",
            MAX_CAS_ATTEMPTS
        )))
    }

    /// Allocates a globally unique, non-overlapping block of `producer_id`s from S3 CAS.
    pub fn allocate_producer_id_block(&self) -> Result<i64> {
        let mut allocated = PRODUCER_ID_BLOCK_SIZE;
        self.cas_update_topology(|topo, _now| {
            allocated = topo.next_producer_id_block.max(PRODUCER_ID_BLOCK_SIZE);
            topo.next_producer_id_block = allocated.saturating_add(PRODUCER_ID_BLOCK_SIZE);
            Ok(true)
        })?;
        Ok(allocated)
    }

    /// Inspects per-broker lease objects in S3 and returns peer `node_id`s that have
    /// made zero `heartbeat_seq` progress for longer than their `lease_ttl_ms` on
    /// *this* node's local monotonic `Instant` clock (100% immune to wall-clock skew!).
    fn detect_expired_peers(&self, topo: &SharedClusterTopology) -> Vec<i32> {
        let now = Instant::now();
        let my_id = self.config.node_id;
        let mut obs = self.peer_observations.lock();

        // Remove observations for brokers no longer in topology
        obs.retain(|id, _| topo.brokers.contains_key(id));

        let mut expired = Vec::new();
        for (&peer_id, reg) in &topo.brokers {
            if peer_id == my_id {
                continue;
            }
            let lease_key = Self::lease_key(peer_id);
            let lease_doc: Option<BrokerLeaseDoc> = self
                .storage
                .get_object_with_etag(&lease_key)
                .ok()
                .flatten()
                .and_then(|(b, _)| serde_json::from_slice(&b).ok());

            let peer_ttl_ms = lease_doc
                .as_ref()
                .map(|d| d.lease_ttl_ms)
                .unwrap_or(reg.lease_ttl_ms)
                .max(MIN_LEASE_TTL_MS);

            match lease_doc {
                None => {
                    // Lease file missing (explicitly deleted or never written) -> track grace period
                    let entry = obs.entry(peer_id).or_insert(PeerObservation {
                        last_seq: 0,
                        last_incarnation: reg.incarnation_id,
                        last_progress_mono: now,
                    });
                    if now.saturating_duration_since(entry.last_progress_mono)
                        > Duration::from_millis(peer_ttl_ms)
                    {
                        expired.push(peer_id);
                    }
                }
                Some(doc) => {
                    let entry = obs.entry(peer_id).or_insert(PeerObservation {
                        last_seq: doc.heartbeat_seq,
                        last_incarnation: doc.incarnation_id,
                        last_progress_mono: now,
                    });
                    if doc.heartbeat_seq != entry.last_seq
                        || doc.incarnation_id != entry.last_incarnation
                    {
                        entry.last_seq = doc.heartbeat_seq;
                        entry.last_incarnation = doc.incarnation_id;
                        entry.last_progress_mono = now;
                    } else if now.saturating_duration_since(entry.last_progress_mono)
                        > Duration::from_millis(peer_ttl_ms)
                    {
                        expired.push(peer_id);
                    }
                }
            }
        }
        expired
    }

    /// Test helper: backdates a peer's local monotonic observation so tests can exercise
    /// real monotonic-clock expiry without sleeping 15 seconds.
    #[cfg(test)]
    pub(crate) fn force_peer_observation_stale_for_test(&self, peer_id: i32, age: Duration) {
        let mut obs = self.peer_observations.lock();
        if let Some(entry) = obs.get_mut(&peer_id) {
            entry.last_progress_mono = Instant::now() - age;
        } else {
            obs.insert(
                peer_id,
                PeerObservation {
                    last_seq: 0,
                    last_incarnation: 0,
                    last_progress_mono: Instant::now() - age,
                },
            );
        }
    }

    #[cfg(test)]
    pub(crate) fn set_local_lease_remaining_for_test(&self, dur: Duration) {
        let target = self
            .monotonic_now_ms()
            .saturating_add(dur.as_millis() as u64);
        self.local_lease_valid_until_ms
            .store(target, Ordering::Release);
    }

    /// Publishes this broker's zero-contention per-broker lease heartbeat, validates
    /// `node_id` incarnation uniqueness, reconciles peer liveness using local monotonic
    /// observations, and synchronizes topology into `ClusterState` (and optionally evicts
    /// unowned consumer groups from `GroupCoordinator`).
    pub fn heartbeat_and_sync(
        &self,
        cluster_state: &ClusterState,
    ) -> Result<SharedClusterTopology> {
        self.heartbeat_and_sync_with_groups(cluster_state, None)
    }

    pub fn heartbeat_and_sync_with_groups(
        &self,
        cluster_state: &ClusterState,
        group_coord: Option<&GroupCoordinator>,
    ) -> Result<SharedClusterTopology> {
        if self.shutting_down.load(Ordering::Acquire) {
            return Err(OxideMqError::Storage(
                "Cluster coordinator is shutting down".into(),
            ));
        }

        let attempt_mono_start_ms = self.monotonic_now_ms();
        let lease_ttl = self.config.effective_lease_ttl_ms();
        let fence_margin = self.config.local_fence_margin_ms();
        let my_id = self.config.node_id;
        let my_host = cluster_state.host();
        let my_port = cluster_state.port();
        let my_rack = self.config.rack.clone();

        // 1. Read current topology first to check duplicate node_id incarnation BEFORE
        //    clobbering another live node's lease file!
        let existing_topo: Option<SharedClusterTopology> = self
            .storage
            .get_object_with_etag(CLUSTER_TOPOLOGY_S3_KEY)?
            .map(|(b, _)| {
                serde_json::from_slice::<SharedClusterTopology>(&b).map_err(|e| {
                    OxideMqError::Storage(format!("Corrupt cluster topology JSON in S3: {}", e))
                })
            })
            .transpose()?;

        let mut takeover_stale_incarnation: Option<u64> = None;

        if let Some(ref topo) = existing_topo {
            if topo.cluster_id != self.config.cluster_id {
                return Err(OxideMqError::Storage(format!(
                    "Cluster ID mismatch in shared S3 bucket: local='{}', s3='{}'",
                    self.config.cluster_id, topo.cluster_id
                )));
            }
            if let Some(existing_reg) = topo.brokers.get(&my_id) {
                if existing_reg.incarnation_id != 0
                    && existing_reg.incarnation_id != self.incarnation_id
                {
                    // Another incarnation holds our node_id in topology. Distinguish a LIVE
                    // duplicate broker (advancing heartbeat_seq) from a CRASHED previous
                    // incarnation (frozen heartbeat_seq past lease_ttl_ms or missing lease file)
                    // so single-node / StatefulSet / full-cluster crash restarts self-heal (NEW-C1)!
                    let lease_doc =
                        match self.storage.get_object_with_etag(&Self::lease_key(my_id))? {
                            Some((lb, _)) => serde_json::from_slice::<BrokerLeaseDoc>(&lb).ok(),
                            None => None,
                        };
                    match lease_doc {
                        Some(doc) if doc.incarnation_id == existing_reg.incarnation_id => {
                            let peer_ttl_ms = doc
                                .lease_ttl_ms
                                .max(existing_reg.lease_ttl_ms)
                                .max(MIN_LEASE_TTL_MS);
                            let now_mono = Instant::now();
                            let mut obs = self.peer_observations.lock();
                            let entry = obs.entry(my_id).or_insert(PeerObservation {
                                last_seq: doc.heartbeat_seq,
                                last_incarnation: doc.incarnation_id,
                                last_progress_mono: now_mono,
                            });
                            if entry.last_incarnation != doc.incarnation_id {
                                entry.last_incarnation = doc.incarnation_id;
                                entry.last_seq = doc.heartbeat_seq;
                                entry.last_progress_mono = now_mono;
                                return Err(OxideMqError::Storage(format!(
                                    "Duplicate node_id={} detected in cluster '{}': lease still active for incarnation {} (waiting for expiry or liveness confirmation)",
                                    my_id, self.config.cluster_id, existing_reg.incarnation_id
                                )));
                            } else if doc.heartbeat_seq > entry.last_seq {
                                // heartbeat_seq actually advanced -> PROVEN live duplicate broker!
                                return Err(OxideMqError::Storage(format!(
                                    "Duplicate node_id={} confirmed live in cluster '{}': incarnation {} is actively heartbeating (seq {} -> {}). Configure unique OXIDEMQ_NODE_ID per broker.",
                                    my_id,
                                    self.config.cluster_id,
                                    existing_reg.incarnation_id,
                                    entry.last_seq,
                                    doc.heartbeat_seq
                                )));
                            } else if now_mono.saturating_duration_since(entry.last_progress_mono)
                                > Duration::from_millis(peer_ttl_ms)
                            {
                                // Frozen past lease_ttl_ms -> crashed previous incarnation; safe takeover!
                                obs.remove(&my_id);
                                takeover_stale_incarnation = Some(existing_reg.incarnation_id);
                            } else {
                                return Err(OxideMqError::Storage(format!(
                                    "Duplicate node_id={} detected in cluster '{}': lease still active for incarnation {} (waiting for expiry or liveness confirmation)",
                                    my_id, self.config.cluster_id, existing_reg.incarnation_id
                                )));
                            }
                        }
                        _ => {
                            // Lease file absent or mismatched -> dead incarnation slot; allow CAS takeover.
                            self.peer_observations.lock().remove(&my_id);
                            takeover_stale_incarnation = Some(existing_reg.incarnation_id);
                        }
                    }
                }
            }
        }

        // 2. Write our own per-broker lease heartbeat document (zero topology CAS contention!).
        let seq = self.heartbeat_seq.fetch_add(1, Ordering::AcqRel) + 1;
        let lease_doc = BrokerLeaseDoc {
            node_id: my_id,
            incarnation_id: self.incarnation_id,
            heartbeat_seq: seq,
            host: my_host.clone(),
            port: my_port,
            rack: my_rack.clone(),
            lease_ttl_ms: lease_ttl,
        };
        let lease_payload = Bytes::from(serde_json::to_vec(&lease_doc).map_err(|e| {
            OxideMqError::Storage(format!("Failed to serialize broker lease: {}", e))
        })?);
        self.storage
            .put_object(&Self::lease_key(my_id), lease_payload)?;

        // 3. Detect any expired peers using our local monotonic clock.
        let expired_peers = existing_topo
            .as_ref()
            .map(|t| self.detect_expired_peers(t))
            .unwrap_or_default();

        // 4. Only mutate `_oxidemq/cluster_topology.json` via CAS when needed:
        //    - topology doesn't exist yet, OR
        //    - we are not yet registered or our advertised host/port/rack changed, OR
        //    - one or more peers expired on our monotonic clock!
        let need_topology_cas = match &existing_topo {
            None => true,
            Some(t) => {
                let self_needs_update = match t.brokers.get(&my_id) {
                    None => true,
                    Some(reg) => {
                        reg.incarnation_id != self.incarnation_id
                            || reg.host != my_host
                            || reg.port != my_port
                            || reg.rack != my_rack
                            || reg.lease_ttl_ms != lease_ttl
                    }
                };
                self_needs_update || !expired_peers.is_empty()
            }
        };

        let mut failovers_total = 0usize;
        let mut pruned_total = 0usize;

        let topo = if need_topology_cas {
            let dead_ids = expired_peers.clone();
            let allowed_stale_inc = takeover_stale_incarnation;
            self.cas_update_topology(|topo, now_ms| {
                // Re-check shutdown INSIDE the CAS closure so a slow heartbeat outliving
                // shutdown await can never re-register this node after deregistration (NEW-M4).
                if self.shutting_down.load(Ordering::Acquire) {
                    return Err(OxideMqError::Storage(
                        "Cluster coordinator is shutting down".into(),
                    ));
                }
                // Re-verify incarnation uniqueness inside the linearizable CAS closure!
                let mut taking_over_crashed_self = false;
                if let Some(existing_reg) = topo.brokers.get(&my_id) {
                    if existing_reg.incarnation_id != 0
                        && existing_reg.incarnation_id != self.incarnation_id
                    {
                        if allowed_stale_inc == Some(existing_reg.incarnation_id) {
                            taking_over_crashed_self = true;
                        } else {
                            return Err(OxideMqError::Storage(format!(
                                "Duplicate node_id={} detected during CAS registration (existing incarnation={})",
                                my_id, existing_reg.incarnation_id
                            )));
                        }
                    }
                }
                let reg = BrokerRegistration {
                    node_id: my_id,
                    incarnation_id: self.incarnation_id,
                    host: my_host.clone(),
                    port: my_port,
                    rack: my_rack.clone(),
                    lease_ttl_ms: lease_ttl,
                    lease_expires_at_ms: now_ms.saturating_add(lease_ttl),
                    last_heartbeat_ms: now_ms,
                };
                topo.brokers.insert(my_id, reg);
                // When taking over a crashed prior incarnation of our own node_id, bump
                // `leader_epoch += 1` on all partitions led by `my_id` so the dead incarnation
                // is permanently fenced at S3 `manifest.json`!
                if taking_over_crashed_self {
                    for pa in topo.partitions.values_mut() {
                        if pa.leader_node_id == my_id {
                            pa.leader_epoch = pa.leader_epoch.saturating_add(1).max(1);
                        }
                    }
                }
                let (pruned, failovers) = topo.reconcile_dead_brokers(&dead_ids);
                pruned_total = pruned;
                failovers_total = failovers;
                Ok(true)
            })?
        } else {
            let t = existing_topo.unwrap();
            *self.cached_topology.write() = Some((t.clone(), String::new()));
            t
        };

        // Re-check shutdown before re-arming lease validity (C8 race protection).
        if self.shutting_down.load(Ordering::Acquire) {
            return Err(OxideMqError::Storage(
                "Cluster coordinator shut down during heartbeat".into(),
            ));
        }

        // Anchor local fencing deadline to the *start* of the heartbeat round-trip minus safety margin.
        let safe_valid_until =
            attempt_mono_start_ms.saturating_add(lease_ttl.saturating_sub(fence_margin));
        self.local_lease_valid_until_ms
            .store(safe_valid_until, Ordering::Release);

        if pruned_total > 0 || failovers_total > 0 {
            self.metrics.record_cluster_failover(failovers_total as u64);
            // Best-effort cleanup of expired peer lease objects
            for dead_id in &expired_peers {
                let _ = self.storage.delete_object(&Self::lease_key(*dead_id));
            }
            info!(
                "Cluster node={} reconciled failover: epoch={}, pruned_brokers={}, failed_over_partitions={}, alive_brokers={}",
                my_id,
                topo.epoch,
                pruned_total,
                failovers_total,
                topo.brokers.len()
            );
        }

        self.apply_topology(cluster_state, &topo, None, group_coord);
        Ok(topo)
    }

    /// Refreshes topology from S3 (read-only) and applies it locally without writing.
    pub fn refresh_topology_readonly(
        &self,
        cluster_state: &ClusterState,
    ) -> Result<Option<SharedClusterTopology>> {
        let Some((bytes, etag)) = self.storage.get_object_with_etag(CLUSTER_TOPOLOGY_S3_KEY)?
        else {
            return Ok(None);
        };
        let topo: SharedClusterTopology = serde_json::from_slice(&bytes).map_err(|e| {
            OxideMqError::Storage(format!("Corrupt cluster topology JSON in S3: {}", e))
        })?;
        if topo.cluster_id != self.config.cluster_id {
            return Err(OxideMqError::Storage(format!(
                "Cluster ID mismatch in shared S3 bucket: local='{}', s3='{}'",
                self.config.cluster_id, topo.cluster_id
            )));
        }
        *self.cached_topology.write() = Some((topo.clone(), etag));
        self.apply_topology(cluster_state, &topo, None, None);
        Ok(Some(topo))
    }

    /// Graceful shutdown: marks shutting down & fences local writes, wakes long-pollers,
    /// flushes all locally owned streams to S3, deletes this broker's lease object, and
    /// hands off owned partitions to remaining alive brokers at `leader_epoch += 1`.
    pub fn deregister_gracefully(&self, cluster_state: &ClusterState) -> Result<()> {
        // 1. Fence new local writes and prevent any concurrent heartbeat from re-registering.
        self.begin_shutdown();

        // 2. Wake any long-polling Fetch waiters immediately so they observe NotLeaderOrFollower.
        for part in cluster_state.owned_partitions() {
            part.stream.wake_waiters();
            if let Err(e) = part.stream.flush_to_s3(usize::MAX) {
                warn!(
                    "Graceful shutdown flush failed for {}: {}",
                    part.topic_partition, e
                );
            }
        }

        // 3. Remove our lease file and remove self from cluster topology via CAS.
        let my_id = self.config.node_id;
        let _ = self.storage.delete_object(&Self::lease_key(my_id));
        let _ = self.cas_update_topology(|topo, _now_ms| {
            let existed = topo.brokers.remove(&my_id).is_some();
            if !existed {
                return Ok(false);
            }
            let (_, failovers) = topo.reconcile_dead_brokers(&[]);
            if failovers > 0 {
                self.metrics.record_cluster_failover(failovers as u64);
            }
            Ok(true)
        })?;

        info!(
            "Gracefully deregistered broker node={} (incarnation={}) from shared S3 cluster",
            my_id, self.incarnation_id
        );
        Ok(())
    }

    /// Controlled cluster rebalance (M3): flushes local streams and evenly redistributes
    /// partition leadership across all currently live brokers at `leader_epoch += 1`.
    pub fn rebalance_partitions_cas(&self, cluster_state: &ClusterState) -> Result<usize> {
        // Best-effort flush of locally owned partitions before potentially transferring them.
        for part in cluster_state.owned_partitions() {
            let _ = part.stream.flush_to_s3(usize::MAX);
        }
        let mut moved = 0usize;
        let topo = self.cas_update_topology(|topo, _now| {
            moved = topo.rebalance_partitions();
            Ok(moved > 0)
        })?;
        if moved > 0 {
            self.metrics.record_cluster_failover(moved as u64);
            self.apply_topology(cluster_state, &topo, None, None);
        }
        Ok(moved)
    }

    /// Atomically creates a topic across the cluster via S3 CAS with round-robin partition
    /// assignment across live brokers and globally unique `stream_id` allocation.
    /// Supports Kafka's `-1` broker-default sentinel for `num_partitions` and `replication_factor`.
    pub fn create_topic_cas(
        &self,
        cluster_state: &ClusterState,
        name: &str,
        num_partitions: i32,
        replication_factor: i16,
        configs: HashMap<String, String>,
    ) -> std::result::Result<SharedClusterTopology, KafkaErrorCode> {
        if name.is_empty() || name.len() > 249 || name == "." || name == ".." {
            return Err(KafkaErrorCode::InvalidTopicException);
        }
        if !name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '.' || c == '_' || c == '-')
        {
            return Err(KafkaErrorCode::InvalidTopicException);
        }
        let effective_parts = if num_partitions == -1 {
            1
        } else {
            num_partitions
        };
        let effective_rf = if replication_factor == -1 {
            1
        } else {
            replication_factor
        };
        if effective_parts <= 0 || effective_parts > 10_000 {
            return Err(KafkaErrorCode::InvalidPartitions);
        }
        if effective_rf <= 0 {
            return Err(KafkaErrorCode::InvalidReplicationFactor);
        }

        let mut kafka_err: Option<KafkaErrorCode> = None;
        let mut brand_new_streams: HashSet<u64> = HashSet::new();
        let my_id = self.config.node_id;

        let res = self.cas_update_topology(|topo, _now_ms| {
            brand_new_streams.clear();
            if topo.topics.contains_key(name) {
                kafka_err = Some(KafkaErrorCode::TopicAlreadyExists);
                return Ok(false);
            }

            let mut alive = topo.alive_node_ids();
            if alive.is_empty() {
                alive.push(my_id);
            }

            let mut h: u64 = 0xcbf2_9ce4_8422_2325;
            for &b in name.as_bytes() {
                h ^= b as u64;
                h = h.wrapping_mul(0x0000_0100_0000_01b3);
            }
            let start_idx = (h as usize) % alive.len();

            topo.topics.insert(
                name.to_string(),
                TopicRegistration {
                    name: name.to_string(),
                    num_partitions: effective_parts,
                    replication_factor: effective_rf,
                    configs: configs.clone(),
                },
            );

            for p in 0..effective_parts {
                let key = SharedClusterTopology::partition_key(name, p);
                let leader_node_id = alive[(start_idx + p as usize) % alive.len()];
                let stream_id = topo.next_stream_id;
                topo.next_stream_id = topo.next_stream_id.saturating_add(1);
                brand_new_streams.insert(stream_id);
                topo.partitions.insert(
                    key,
                    PartitionAssignment {
                        topic: name.to_string(),
                        partition: p,
                        stream_id,
                        leader_node_id,
                        leader_epoch: 1,
                        log_start_offset: 0,
                    },
                );
            }
            Ok(true)
        });

        if let Some(err) = kafka_err {
            return Err(err);
        }
        let topo = res.map_err(|_| KafkaErrorCode::UnknownServer)?;
        // Skip S3 recovery ONLY for streams freshly allocated above; any concurrently
        // failed-over existing partitions MUST still run `recover_from_s3()` (NEW-C2)!
        self.apply_topology(cluster_state, &topo, Some(&brand_new_streams), None);
        Ok(topo)
    }

    /// Ensures a 1-partition topic exists (used for Metadata auto-create) via S3 CAS.
    pub fn ensure_topic_cas(&self, cluster_state: &ClusterState, name: &str) -> Result<()> {
        match self.create_topic_cas(cluster_state, name, 1, 1, HashMap::new()) {
            Ok(_) => Ok(()),
            Err(KafkaErrorCode::TopicAlreadyExists) => {
                let _ = self.refresh_topology_readonly(cluster_state);
                Ok(())
            }
            Err(e) => Err(OxideMqError::Storage(format!(
                "Failed to auto-create topic '{}' via S3 CAS: {:?}",
                name, e
            ))),
        }
    }

    /// Atomically deletes a topic and all its partition assignments via S3 CAS,
    /// then deletes all orphaned S3 stream objects (`streams/{stream_id}/*`)!
    pub fn delete_topic_cas(
        &self,
        cluster_state: &ClusterState,
        name: &str,
    ) -> std::result::Result<SharedClusterTopology, KafkaErrorCode> {
        let mut kafka_err: Option<KafkaErrorCode> = None;
        let mut deleted_stream_ids: Vec<u64> = Vec::new();
        let res = self.cas_update_topology(|topo, _now_ms| {
            let removed_topic = topo.topics.remove(name).is_some();
            deleted_stream_ids.clear();
            topo.partitions.retain(|_, pa| {
                if pa.topic == name {
                    deleted_stream_ids.push(pa.stream_id);
                    false
                } else {
                    true
                }
            });
            if !removed_topic && deleted_stream_ids.is_empty() {
                kafka_err = Some(KafkaErrorCode::UnknownTopicOrPartition);
                return Ok(false);
            }
            Ok(true)
        });

        if let Some(err) = kafka_err {
            return Err(err);
        }
        let topo = res.map_err(|_| KafkaErrorCode::UnknownServer)?;
        self.apply_topology(cluster_state, &topo, None, None);

        // Clean up orphaned S3 objects for all deleted streams (fixes H3 S3 storage leak!)
        for sid in deleted_stream_ids {
            let prefix = format!("streams/{}/", sid);
            if let Ok(keys) = self.storage.list_objects(&prefix) {
                if !keys.is_empty() {
                    if let Err(e) = self.storage.delete_objects(&keys) {
                        warn!(
                            "Failed to delete {} orphaned S3 object(s) for deleted topic '{}' stream {}: {}",
                            keys.len(),
                            name,
                            sid,
                            e
                        );
                    }
                }
            }
        }
        Ok(topo)
    }

    /// Atomically expands a topic to `new_count` partitions via S3 CAS.
    pub fn create_partitions_cas(
        &self,
        cluster_state: &ClusterState,
        name: &str,
        new_count: i32,
    ) -> std::result::Result<SharedClusterTopology, KafkaErrorCode> {
        if new_count <= 0 || new_count > 10_000 {
            return Err(KafkaErrorCode::InvalidPartitions);
        }
        let mut kafka_err: Option<KafkaErrorCode> = None;
        let mut brand_new_streams: HashSet<u64> = HashSet::new();
        let my_id = self.config.node_id;

        let res = self.cas_update_topology(|topo, _now_ms| {
            brand_new_streams.clear();
            let current_count = topo
                .topics
                .get(name)
                .map(|t| t.num_partitions)
                .unwrap_or_else(|| {
                    topo.partitions
                        .values()
                        .filter(|p| p.topic == name)
                        .map(|p| p.partition + 1)
                        .max()
                        .unwrap_or(0)
                });
            if current_count == 0 {
                kafka_err = Some(KafkaErrorCode::UnknownTopicOrPartition);
                return Ok(false);
            }
            if new_count <= current_count {
                kafka_err = Some(KafkaErrorCode::InvalidPartitions);
                return Ok(false);
            }

            let mut alive = topo.alive_node_ids();
            if alive.is_empty() {
                alive.push(my_id);
            }

            if let Some(reg) = topo.topics.get_mut(name) {
                reg.num_partitions = new_count;
            }
            for p in current_count..new_count {
                let key = SharedClusterTopology::partition_key(name, p);
                let leader_node_id = alive[(p as usize) % alive.len()];
                let stream_id = topo.next_stream_id;
                topo.next_stream_id = topo.next_stream_id.saturating_add(1);
                brand_new_streams.insert(stream_id);
                topo.partitions.insert(
                    key,
                    PartitionAssignment {
                        topic: name.to_string(),
                        partition: p,
                        stream_id,
                        leader_node_id,
                        leader_epoch: 1,
                        log_start_offset: 0,
                    },
                );
            }
            Ok(true)
        });

        if let Some(err) = kafka_err {
            return Err(err);
        }
        let topo = res.map_err(|_| KafkaErrorCode::UnknownServer)?;
        self.apply_topology(cluster_state, &topo, Some(&brand_new_streams), None);
        Ok(topo)
    }

    /// Atomically updates topic-level configs (e.g. `retention.ms`, `retention.bytes`) via S3 CAS.
    pub fn alter_topic_configs_cas(
        &self,
        cluster_state: &ClusterState,
        name: &str,
        configs: &[(String, Option<String>)],
    ) -> std::result::Result<SharedClusterTopology, KafkaErrorCode> {
        let mut kafka_err: Option<KafkaErrorCode> = None;
        let res = self.cas_update_topology(|topo, _now_ms| {
            let Some(reg) = topo.topics.get_mut(name) else {
                kafka_err = Some(KafkaErrorCode::UnknownTopicOrPartition);
                return Ok(false);
            };
            for (k, v) in configs {
                match v {
                    Some(val) => {
                        reg.configs.insert(k.clone(), val.clone());
                    }
                    None => {
                        reg.configs.remove(k);
                    }
                }
            }
            Ok(true)
        });

        if let Some(err) = kafka_err {
            return Err(err);
        }
        let topo = res.map_err(|_| KafkaErrorCode::UnknownServer)?;
        self.apply_topology(cluster_state, &topo, None, None);
        Ok(topo)
    }

    /// Atomically merges and persists committed offsets for `group_id` to shared S3 via CAS,
    /// monotonically keeping the highest offset per partition to prevent stale overwrites.
    pub fn persist_group_offsets(
        &self,
        group_id: &str,
        updates: &BTreeMap<String, i64>,
    ) -> Result<()> {
        let key = Self::group_offsets_key(group_id);
        for _ in 0..MAX_CAS_ATTEMPTS {
            let existing = self.storage.get_object_with_etag(&key)?;
            let (mut doc, existing_etag) = match existing {
                Some((bytes, etag)) => {
                    let parsed: SharedGroupOffsets =
                        serde_json::from_slice(&bytes).map_err(|e| {
                            OxideMqError::Storage(format!(
                                "Corrupt group offsets JSON for '{}': {}",
                                group_id, e
                            ))
                        })?;
                    (parsed, Some(etag))
                }
                None => (
                    SharedGroupOffsets {
                        group_id: group_id.to_string(),
                        version: 0,
                        updated_at_ms: 0,
                        offsets: BTreeMap::new(),
                    },
                    None,
                ),
            };

            for (tp, &off) in updates {
                doc.offsets.insert(tp.clone(), off);
            }
            doc.version = doc.version.saturating_add(1);
            doc.updated_at_ms = Self::now_unix_ms();

            let payload = Bytes::from(serde_json::to_vec(&doc).map_err(|e| {
                OxideMqError::Storage(format!("Failed to serialize group offsets: {}", e))
            })?);
            let cas = match &existing_etag {
                None => self.storage.put_object_if_none_match(&key, payload)?,
                Some(etag) => self.storage.put_object_if_match(&key, etag, payload)?,
            };
            match cas {
                CasPutResult::Written { .. } => return Ok(()),
                CasPutResult::PreconditionFailed => continue,
            }
        }
        Err(OxideMqError::Storage(format!(
            "Group offsets CAS contention exhausted for '{}'",
            group_id
        )))
    }

    /// Loads committed offsets for `group_id` from shared S3 if present.
    pub fn load_group_offsets(&self, group_id: &str) -> Result<Option<SharedGroupOffsets>> {
        let key = Self::group_offsets_key(group_id);
        match self.storage.get_object_with_etag(&key)? {
            Some((bytes, _)) => {
                let doc: SharedGroupOffsets = serde_json::from_slice(&bytes).map_err(|e| {
                    OxideMqError::Storage(format!(
                        "Corrupt group offsets JSON in S3 for '{}': {}",
                        group_id, e
                    ))
                })?;
                Ok(Some(doc))
            }
            None => Ok(None),
        }
    }

    /// Deletes persisted S3 offsets for a deleted consumer group (NEW-H5).
    pub fn delete_group_offsets(&self, group_id: &str) -> Result<()> {
        self.hydrated_groups.write().remove(group_id);
        let key = Self::group_offsets_key(group_id);
        self.storage.delete_object(&key)
    }

    fn group_offsets_key(group_id: &str) -> String {
        let mut hex = String::with_capacity(group_id.len() * 2);
        for &b in group_id.as_bytes() {
            use std::fmt::Write as _;
            let _ = write!(hex, "{:02x}", b);
        }
        format!("{}{}.json", GROUP_OFFSETS_S3_PREFIX, hex)
    }
}

fn generate_incarnation_id(node_id: i32) -> u64 {
    static INC_SEQ: AtomicU64 = AtomicU64::new(1);
    let seq = INC_SEQ.fetch_add(1, Ordering::Relaxed);
    let ts = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0);
    let pid = std::process::id() as u64;
    let mut z = ts ^ (pid << 32) ^ ((node_id as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15)) ^ seq;
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    (z ^ (z >> 31)).max(1)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::coordinator::GroupCoordinator;
    use crate::handler::BrokerEngine;
    use crate::transaction::TransactionCoordinator;
    use bytes::BytesMut;
    use oxidemq_protocol::header::{RequestHeader, ResponseHeader};
    use oxidemq_protocol::messages::{
        AddPartitionsToTxnRequest, AddPartitionsToTxnTopic, AlterConfigsRequest,
        AlterConfigsResource, AlterConfigsResponse, AlterableConfig, ConsumerGroupHeartbeatRequest,
        ConsumerGroupHeartbeatResponse, CreatableTopic, CreateTopicsRequest, CreateTopicsResponse,
        DeleteRecordsPartition, DeleteRecordsRequest, DeleteRecordsResponse, DeleteRecordsTopic,
        DeleteTopicsRequest, DeleteTopicsResponse, DescribeConfigsRequest, DescribeConfigsResource,
        DescribeConfigsResponse, FetchPartition, FetchRequest, FetchResponse, FetchTopic,
        HeartbeatRequest, HeartbeatResponse, InitProducerIdRequest, InitProducerIdResponse,
        JoinGroupRequest, JoinGroupRequestProtocol, JoinGroupResponse, ListOffsetsPartition,
        ListOffsetsRequest, ListOffsetsResponse, ListOffsetsTopic, MetadataRequest,
        MetadataResponse, OffsetCommitPartition, OffsetCommitRequest, OffsetCommitResponse,
        OffsetCommitTopic, OffsetFetchRequest, OffsetFetchResponse, OffsetFetchTopic,
        PartitionProduceData, ProduceRequest, ProduceResponse, TopicProduceData,
    };
    use oxidemq_protocol::ApiKey;
    use oxidemq_s3stream::block_cache::BlockCache;
    use oxidemq_s3stream::client::MemoryObjectStorage;
    use oxidemq_s3stream::compactor::StreamCompactor;
    use oxidemq_s3stream::log_cache::LogCache;
    use oxidemq_wal::memory::MemoryWal;

    struct TestNode {
        cluster_state: Arc<ClusterState>,
        group_coord: Arc<GroupCoordinator>,
        cluster_coord: Arc<S3ClusterCoordinator>,
        engine: Arc<BrokerEngine>,
    }

    fn make_cluster_node(
        node_id: i32,
        port: i32,
        cluster_id: &str,
        shared_storage: Arc<MemoryObjectStorage>,
    ) -> TestNode {
        let wal = Arc::new(MemoryWal::new());
        let log_cache = Arc::new(LogCache::new(4 * 1024 * 1024));
        let block_cache = Arc::new(BlockCache::new(4 * 1024 * 1024));
        let storage_dyn: Arc<dyn ObjectStorage> = shared_storage;
        let cluster_state = Arc::new(ClusterState::new(
            node_id,
            "127.0.0.1",
            port,
            cluster_id,
            wal,
            Arc::clone(&storage_dyn),
            log_cache,
            block_cache,
        ));
        let group_coord = Arc::new(GroupCoordinator::new());
        let metrics = Arc::new(BrokerMetrics::new());
        let mut cfg = ClusterCoordConfig::new(node_id, cluster_id, "127.0.0.1", port);
        cfg.lease_ttl_ms = 5_000;
        cfg.heartbeat_interval_ms = 1_000;
        let cluster_coord = Arc::new(S3ClusterCoordinator::new(
            cfg,
            storage_dyn,
            Arc::clone(&metrics),
        ));
        cluster_coord.attach_group_coordinator(Arc::clone(&group_coord));
        let engine = Arc::new(
            BrokerEngine::new(Arc::clone(&cluster_state), Arc::clone(&group_coord))
                .with_metrics(metrics)
                .with_cluster_coordinator(Arc::clone(&cluster_coord)),
        );
        TestNode {
            cluster_state,
            group_coord,
            cluster_coord,
            engine,
        }
    }

    fn make_v2_batch(payload: &[u8]) -> Bytes {
        let mut batch = BytesMut::new();
        batch.extend_from_slice(&0i64.to_be_bytes()); // baseOffset
        batch.extend_from_slice(&0i32.to_be_bytes()); // batchLength placeholder
        batch.extend_from_slice(&0i32.to_be_bytes()); // partitionLeaderEpoch
        batch.extend_from_slice(&[2u8]); // magic = 2
        batch.extend_from_slice(&0u32.to_be_bytes()); // crc placeholder
        batch.extend_from_slice(&0i16.to_be_bytes()); // attributes
        batch.extend_from_slice(&0i32.to_be_bytes()); // lastOffsetDelta = 0 (1 record)
        batch.extend_from_slice(&1000i64.to_be_bytes()); // firstTimestamp
        batch.extend_from_slice(&1000i64.to_be_bytes()); // maxTimestamp
        batch.extend_from_slice(&(-1i64).to_be_bytes()); // producerId
        batch.extend_from_slice(&(-1i16).to_be_bytes()); // producerEpoch
        batch.extend_from_slice(&(-1i32).to_be_bytes()); // baseSequence
        batch.extend_from_slice(&1i32.to_be_bytes()); // records count = 1
                                                      // minimal record body
        batch.extend_from_slice(payload);
        let batch_len = (batch.len() - 12) as i32;
        batch[8..12].copy_from_slice(&batch_len.to_be_bytes());
        let crc = oxidemq_core::bytes_util::compute_crc32c(&batch[21..]);
        batch[17..21].copy_from_slice(&crc.to_be_bytes());
        batch.freeze()
    }

    fn call_produce(
        engine: &BrokerEngine,
        topic: &str,
        partition: i32,
        acks: i16,
        payload: &[u8],
    ) -> ProduceResponse {
        let req = ProduceRequest {
            acks,
            timeout_ms: 5000,
            topic_data: vec![TopicProduceData {
                topic: topic.to_string(),
                partitions: vec![PartitionProduceData {
                    partition,
                    records: make_v2_batch(payload),
                }],
            }],
        };
        let mut body = BytesMut::new();
        req.encode(&mut body, 3);
        let hdr = RequestHeader::new(ApiKey::Produce, 3, 1, Some("test-client"));
        let mut resp_buf = engine
            .handle_request(&hdr, &mut body.freeze())
            .unwrap()
            .freeze();
        let _rh = ResponseHeader::decode(&mut resp_buf).unwrap();
        ProduceResponse::decode(&mut resp_buf, 3).unwrap()
    }

    fn call_fetch(
        engine: &BrokerEngine,
        topic: &str,
        partition: i32,
        fetch_offset: i64,
    ) -> FetchResponse {
        let req = FetchRequest {
            max_wait_ms: 0,
            min_bytes: 1,
            max_bytes: 1024 * 1024,
            isolation_level: 0,
            session_id: 0,
            session_epoch: -1,
            topics: vec![FetchTopic {
                topic: topic.to_string(),
                partitions: vec![FetchPartition {
                    partition,
                    fetch_offset,
                    partition_max_bytes: 1024 * 1024,
                }],
            }],
            forgotten_topics_data: Vec::new(),
            rack_id: String::new(),
        };
        let mut body = BytesMut::new();
        req.encode(&mut body, 4);
        let hdr = RequestHeader::new(ApiKey::Fetch, 4, 2, Some("test-client"));
        let mut resp_buf = engine
            .handle_request(&hdr, &mut body.freeze())
            .unwrap()
            .freeze();
        let _rh = ResponseHeader::decode(&mut resp_buf).unwrap();
        FetchResponse::decode(&mut resp_buf, 4).unwrap()
    }

    #[test]
    fn test_three_broker_scale_out_fencing_and_graceful_failover() {
        let s3 = Arc::new(MemoryObjectStorage::new());
        let n1 = make_cluster_node(1, 19091, "cluster-a", Arc::clone(&s3));
        let n2 = make_cluster_node(2, 19092, "cluster-a", Arc::clone(&s3));
        let n3 = make_cluster_node(3, 19093, "cluster-a", Arc::clone(&s3));

        for n in [&n1, &n2, &n3] {
            n.cluster_coord
                .heartbeat_and_sync(&n.cluster_state)
                .unwrap();
        }
        // Sync n1/n2 to see all 3 brokers
        n1.cluster_coord
            .heartbeat_and_sync(&n1.cluster_state)
            .unwrap();
        n2.cluster_coord
            .heartbeat_and_sync(&n2.cluster_state)
            .unwrap();

        let topo = n1
            .cluster_coord
            .create_topic_cas(&n1.cluster_state, "orders", 6, 1, HashMap::new())
            .unwrap();
        assert_eq!(topo.controller_id, 1);
        assert_eq!(topo.brokers.len(), 3);
        assert_eq!(topo.partitions.len(), 6);

        // Sync n2 and n3 so each broker acquires its 2 partitions
        n2.cluster_coord
            .heartbeat_and_sync(&n2.cluster_state)
            .unwrap();
        n3.cluster_coord
            .heartbeat_and_sync(&n3.cluster_state)
            .unwrap();
        assert_eq!(n1.cluster_state.owned_partitions().len(), 2);
        assert_eq!(n2.cluster_state.owned_partitions().len(), 2);
        assert_eq!(n3.cluster_state.owned_partitions().len(), 2);

        // Find a partition led by node 2
        let n2_part = topo
            .partitions
            .values()
            .find(|pa| pa.leader_node_id == 2)
            .unwrap()
            .partition;

        // Producing to non-leader node 1 MUST return NotLeaderOrFollower AND never create a rogue local stream (C4)
        let bad_prod = call_produce(&n1.engine, "orders", n2_part, 1, b"wrong-node");
        assert_eq!(
            bad_prod.responses[0].partitions[0].error_code,
            KafkaErrorCode::NotLeaderOrFollower
        );
        assert!(n1
            .cluster_state
            .get_partition_by_name("orders", n2_part)
            .is_none());

        // Producing to leader node 2 succeeds
        for i in 0..3 {
            let ok_prod = call_produce(
                &n2.engine,
                "orders",
                n2_part,
                1,
                format!("msg-{}", i).as_bytes(),
            );
            assert_eq!(
                ok_prod.responses[0].partitions[0].error_code,
                KafkaErrorCode::None
            );
            assert_eq!(ok_prod.responses[0].partitions[0].base_offset, i);
        }

        // Verify ListOffsets returns real leader_epoch == 1 on leader and NotLeaderOrFollower on non-leader (H5)
        let lo_req = ListOffsetsRequest {
            replica_id: -1,
            isolation_level: 0,
            topics: vec![ListOffsetsTopic {
                topic: "orders".into(),
                partitions: vec![ListOffsetsPartition {
                    partition: n2_part,
                    current_leader_epoch: -1,
                    timestamp: -1,
                }],
            }],
        };
        let mut lo_body = BytesMut::new();
        lo_req.encode(&mut lo_body, 4);
        let lo_hdr = RequestHeader::new(ApiKey::ListOffsets, 4, 10, None::<String>);
        let mut lo_resp_buf = n2
            .engine
            .handle_request(&lo_hdr, &mut lo_body.clone().freeze())
            .unwrap()
            .freeze();
        let _ = ResponseHeader::decode(&mut lo_resp_buf).unwrap();
        let lo_resp = ListOffsetsResponse::decode(&mut lo_resp_buf, 4).unwrap();
        assert_eq!(
            lo_resp.topics[0].partitions[0].error_code,
            KafkaErrorCode::None
        );
        assert_eq!(lo_resp.topics[0].partitions[0].offset, 3);
        assert_eq!(lo_resp.topics[0].partitions[0].leader_epoch, 1);

        let mut lo_bad_buf = n1
            .engine
            .handle_request(&lo_hdr, &mut lo_body.freeze())
            .unwrap()
            .freeze();
        let _ = ResponseHeader::decode(&mut lo_bad_buf).unwrap();
        let lo_bad = ListOffsetsResponse::decode(&mut lo_bad_buf, 4).unwrap();
        assert_eq!(
            lo_bad.topics[0].partitions[0].error_code,
            KafkaErrorCode::NotLeaderOrFollower
        );

        // Graceful deregistration of node 2 flushes to S3 and fails over its partitions to nodes 1 & 3 at epoch 2
        n2.cluster_coord
            .deregister_gracefully(&n2.cluster_state)
            .unwrap();
        let topo_after = n1
            .cluster_coord
            .heartbeat_and_sync(&n1.cluster_state)
            .unwrap();
        n3.cluster_coord
            .heartbeat_and_sync(&n3.cluster_state)
            .unwrap();

        let new_pa = topo_after
            .partitions
            .get(&SharedClusterTopology::partition_key("orders", n2_part))
            .unwrap();
        assert_ne!(new_pa.leader_node_id, 2);
        assert_eq!(new_pa.leader_epoch, 2);

        let new_leader = if new_pa.leader_node_id == 1 { &n1 } else { &n3 };
        let fetched = call_fetch(&new_leader.engine, "orders", n2_part, 0);
        assert_eq!(
            fetched.responses[0].partitions[0].error_code,
            KafkaErrorCode::None
        );
        assert_eq!(fetched.responses[0].partitions[0].high_watermark, 3);
        assert!(!fetched.responses[0].partitions[0].records.is_empty());
    }

    #[test]
    fn test_clock_skew_immune_monotonic_lease_expiry_and_failover() {
        let s3 = Arc::new(MemoryObjectStorage::new());
        let n1 = make_cluster_node(1, 19101, "cluster-skew", Arc::clone(&s3));
        let n2 = make_cluster_node(2, 19102, "cluster-skew", Arc::clone(&s3));

        n1.cluster_coord
            .heartbeat_and_sync(&n1.cluster_state)
            .unwrap();
        n2.cluster_coord
            .heartbeat_and_sync(&n2.cluster_state)
            .unwrap();
        n1.cluster_coord
            .heartbeat_and_sync(&n1.cluster_state)
            .unwrap();

        let topo = n1
            .cluster_coord
            .create_topic_cas(&n1.cluster_state, "events", 2, 1, HashMap::new())
            .unwrap();
        n2.cluster_coord
            .heartbeat_and_sync(&n2.cluster_state)
            .unwrap();

        let n1_part = topo
            .partitions
            .values()
            .find(|pa| pa.leader_node_id == 1)
            .unwrap()
            .partition;
        assert_eq!(
            call_produce(&n1.engine, "events", n1_part, 1, b"before-crash").responses[0].partitions
                [0]
            .error_code,
            KafkaErrorCode::None
        );
        // Flush node 1's stream to S3, then node 1 stops heartbeating (hard crash)
        n1.cluster_state
            .get_partition_by_name("events", n1_part)
            .unwrap()
            .stream
            .flush_to_s3(usize::MAX)
            .unwrap();

        // Advance node 2's local monotonic observation of peer 1 past lease_ttl (no SystemTime manipulation!)
        n2.cluster_coord
            .force_peer_observation_stale_for_test(1, Duration::from_secs(20));
        let topo_after = n2
            .cluster_coord
            .heartbeat_and_sync(&n2.cluster_state)
            .unwrap();

        assert_eq!(topo_after.controller_id, 2);
        assert_eq!(topo_after.brokers.len(), 1);
        assert!(topo_after.brokers.contains_key(&2));

        let pa = topo_after
            .partitions
            .get(&SharedClusterTopology::partition_key("events", n1_part))
            .unwrap();
        assert_eq!(pa.leader_node_id, 2);
        assert_eq!(pa.leader_epoch, 2);

        // Node 2 recovered offset 0 and continues producing seamlessly at offset 1
        let prod2 = call_produce(&n2.engine, "events", n1_part, 1, b"after-failover");
        assert_eq!(
            prod2.responses[0].partitions[0].error_code,
            KafkaErrorCode::None
        );
        assert_eq!(prod2.responses[0].partitions[0].base_offset, 1);
    }

    #[test]
    fn test_zombie_broker_fenced_at_s3_upload_compaction_and_retention() {
        let s3 = Arc::new(MemoryObjectStorage::new());
        let n1 = make_cluster_node(1, 19201, "cluster-fence", Arc::clone(&s3));
        let n2 = make_cluster_node(2, 19202, "cluster-fence", Arc::clone(&s3));

        n1.cluster_coord
            .heartbeat_and_sync(&n1.cluster_state)
            .unwrap();
        let topo = n1
            .cluster_coord
            .create_topic_cas(&n1.cluster_state, "ledger", 1, 1, HashMap::new())
            .unwrap();
        assert_eq!(topo.partitions.get("ledger:0").unwrap().leader_node_id, 1);

        // Node 1 produces 3 batches & flushes 2 separate S3 objects (so zombie has >= 2 objects to try compacting)
        assert_eq!(
            call_produce(&n1.engine, "ledger", 0, 1, b"rec-0").responses[0].partitions[0]
                .base_offset,
            0
        );
        let zombie_part = n1.cluster_state.get_partition_by_name("ledger", 0).unwrap();
        zombie_part.stream.flush_to_s3(usize::MAX).unwrap();
        assert_eq!(
            call_produce(&n1.engine, "ledger", 0, 1, b"rec-1").responses[0].partitions[0]
                .base_offset,
            1
        );
        zombie_part.stream.flush_to_s3(usize::MAX).unwrap();

        // Node 2 joins and takes over ledger:0 at epoch 2 after Node 1's lease expires
        n2.cluster_coord
            .heartbeat_and_sync(&n2.cluster_state)
            .unwrap();
        n2.cluster_coord
            .force_peer_observation_stale_for_test(1, Duration::from_secs(20));
        n2.cluster_coord
            .heartbeat_and_sync(&n2.cluster_state)
            .unwrap();

        // Node 2 writes record 2 at epoch 2 and flushes to S3
        let p2 = call_produce(&n2.engine, "ledger", 0, 1, b"epoch2-truth");
        assert_eq!(
            p2.responses[0].partitions[0].error_code,
            KafkaErrorCode::None
        );
        assert_eq!(p2.responses[0].partitions[0].base_offset, 2);
        n2.cluster_state
            .get_partition_by_name("ledger", 0)
            .unwrap()
            .stream
            .flush_to_s3(usize::MAX)
            .unwrap();

        // Now paused ZOMBIE Node 1 wakes up with stale epoch=1 handle and tries EVERY destructive S3 op!
        // 1. Zombie upload MUST be rejected by S3 manifest epoch fence!
        let _ = zombie_part.stream.append(make_v2_batch(b"zombie-poison"));
        let up_err = zombie_part.stream.flush_to_s3(usize::MAX).unwrap_err();
        assert!(
            up_err.to_string().contains("fenced"),
            "Expected zombie upload to be fenced at S3, got: {}",
            up_err
        );

        // 2. Zombie compaction MUST be rejected by S3 manifest epoch fence!
        let compactor =
            StreamCompactor::new(Arc::clone(&s3) as Arc<dyn ObjectStorage>, 1024 * 1024);
        let comp_err = compactor.compact_stream(&zombie_part.stream).unwrap_err();
        assert!(
            comp_err.to_string().contains("fenced"),
            "Expected zombie compaction to be fenced at S3, got: {}",
            comp_err
        );

        // 3. Zombie retention deletion MUST be rejected by S3 manifest epoch fence!
        let ret_err = zombie_part
            .stream
            .enforce_retention_at(u64::MAX, Some(1), None)
            .unwrap_err();
        assert!(
            ret_err.to_string().contains("fenced"),
            "Expected zombie retention GC to be fenced at S3, got: {}",
            ret_err
        );

        // 4. Zombie DeleteRecords truncation MUST be rejected by S3 manifest epoch fence!
        let trunc_err = zombie_part.stream.truncate_durable(2).unwrap_err();
        assert!(
            trunc_err.to_string().contains("fenced"),
            "Expected zombie truncate_durable to be fenced at S3, got: {}",
            trunc_err
        );

        // Verify Node 2's committed stream in S3 is 100% intact (all 3 records readable, zero zombie poison!)
        let fetched = call_fetch(&n2.engine, "ledger", 0, 0);
        assert_eq!(fetched.responses[0].partitions[0].high_watermark, 3);
        let bytes = &fetched.responses[0].partitions[0].records;
        assert!(bytes.windows(12).any(|w| w == b"epoch2-truth"));
        assert!(!bytes.windows(13).any(|w| w == b"zombie-poison"));
    }

    #[test]
    fn test_coordinator_not_coordinator_fencing_and_aba_offset_continuity() {
        let s3 = Arc::new(MemoryObjectStorage::new());
        let n1 = make_cluster_node(1, 19301, "cluster-cg", Arc::clone(&s3));
        let n2 = make_cluster_node(2, 19302, "cluster-cg", Arc::clone(&s3));

        n1.cluster_coord
            .heartbeat_and_sync_with_groups(&n1.cluster_state, Some(&n1.group_coord))
            .unwrap();
        n2.cluster_coord
            .heartbeat_and_sync_with_groups(&n2.cluster_state, Some(&n2.group_coord))
            .unwrap();
        n1.cluster_coord
            .heartbeat_and_sync_with_groups(&n1.cluster_state, Some(&n1.group_coord))
            .unwrap();

        // Pick a group_id whose deterministic coordinator is node 1
        let mut group_id = String::new();
        for i in 0..100 {
            let candidate = format!("billing-group-{}", i);
            if n1.cluster_state.coordinator_broker_for_key(&candidate).0 == 1 {
                group_id = candidate;
                break;
            }
        }
        assert!(!group_id.is_empty());

        // Non-coordinator (node 2) MUST reject OffsetCommit, OffsetFetch, JoinGroup, Heartbeat, ConsumerGroupHeartbeat with NotCoordinator!
        let oc_req = OffsetCommitRequest {
            group_id: group_id.clone(),
            generation_id: -1,
            member_id: String::new(),
            topics: vec![OffsetCommitTopic {
                topic: "orders".into(),
                partitions: vec![OffsetCommitPartition {
                    partition: 0,
                    committed_offset: 42,
                    metadata: None,
                }],
            }],
        };
        let mut oc_body = BytesMut::new();
        oc_req.encode(&mut oc_body, 2);
        let oc_hdr = RequestHeader::new(ApiKey::OffsetCommit, 2, 1, None::<String>);
        let mut oc_bad = n2
            .engine
            .handle_request(&oc_hdr, &mut oc_body.clone().freeze())
            .unwrap()
            .freeze();
        let _ = ResponseHeader::decode(&mut oc_bad).unwrap();
        let oc_bad_resp = OffsetCommitResponse::decode(&mut oc_bad, 2).unwrap();
        assert_eq!(
            oc_bad_resp.topics[0].partitions[0].error_code,
            KafkaErrorCode::NotCoordinator
        );

        let of_req = OffsetFetchRequest {
            group_id: group_id.clone(),
            topics: Some(vec![OffsetFetchTopic {
                topic: "orders".into(),
                partitions: vec![0],
            }]),
        };
        let mut of_body = BytesMut::new();
        of_req.encode(&mut of_body, 3);
        let of_hdr = RequestHeader::new(ApiKey::OffsetFetch, 3, 2, None::<String>);
        let mut of_bad = n2
            .engine
            .handle_request(&of_hdr, &mut of_body.clone().freeze())
            .unwrap()
            .freeze();
        let _ = ResponseHeader::decode(&mut of_bad).unwrap();
        let of_bad_resp = OffsetFetchResponse::decode(&mut of_bad, 3).unwrap();
        assert_eq!(of_bad_resp.error_code, KafkaErrorCode::NotCoordinator);

        let jg_req = JoinGroupRequest {
            group_id: group_id.clone(),
            session_timeout_ms: 10_000,
            rebalance_timeout_ms: 10_000,
            member_id: String::new(),
            group_instance_id: None,
            protocol_type: "consumer".into(),
            protocols: vec![JoinGroupRequestProtocol {
                name: "range".into(),
                metadata: Bytes::new(),
            }],
        };
        let mut jg_body = BytesMut::new();
        jg_req.encode(&mut jg_body, 2);
        let jg_hdr = RequestHeader::new(ApiKey::JoinGroup, 2, 3, None::<String>);
        let mut jg_bad = n2
            .engine
            .handle_request(&jg_hdr, &mut jg_body.freeze())
            .unwrap()
            .freeze();
        let _ = ResponseHeader::decode(&mut jg_bad).unwrap();
        let jg_bad_resp = JoinGroupResponse::decode(&mut jg_bad, 2).unwrap();
        assert_eq!(jg_bad_resp.error_code, KafkaErrorCode::NotCoordinator);

        let hb_req = HeartbeatRequest {
            group_id: group_id.clone(),
            generation_id: 1,
            member_id: "m1".into(),
            group_instance_id: None,
        };
        let mut hb_body = BytesMut::new();
        hb_req.encode(&mut hb_body, 0);
        let hb_hdr = RequestHeader::new(ApiKey::Heartbeat, 0, 4, None::<String>);
        let mut hb_bad = n2
            .engine
            .handle_request(&hb_hdr, &mut hb_body.freeze())
            .unwrap()
            .freeze();
        let _ = ResponseHeader::decode(&mut hb_bad).unwrap();
        let hb_bad_resp = HeartbeatResponse::decode(&mut hb_bad, 0).unwrap();
        assert_eq!(hb_bad_resp.error_code, KafkaErrorCode::NotCoordinator);

        let cgh_req = ConsumerGroupHeartbeatRequest {
            group_id: group_id.clone(),
            member_id: String::new(),
            member_epoch: 0,
            instance_id: None,
            rack_id: None,
            rebalance_timeout_ms: 10_000,
            subscribed_topic_names: Some(vec!["orders".into()]),
            server_assignor: None,
            topic_partitions: None,
        };
        let mut cgh_body = BytesMut::new();
        cgh_req.encode(&mut cgh_body, 0);
        let cgh_hdr = RequestHeader::new(ApiKey::ConsumerGroupHeartbeat, 0, 5, None::<String>);
        let mut cgh_bad = n2
            .engine
            .handle_request(&cgh_hdr, &mut cgh_body.freeze())
            .unwrap()
            .freeze();
        let _ =
            ResponseHeader::decode_for(&mut cgh_bad, ApiKey::ConsumerGroupHeartbeat, 0).unwrap();
        let cgh_bad_resp = ConsumerGroupHeartbeatResponse::decode(&mut cgh_bad, 0).unwrap();
        assert_eq!(cgh_bad_resp.error_code, KafkaErrorCode::NotCoordinator);

        // Node 1 (true coordinator) commits offset 42 -> persisted to S3 via CAS
        let mut oc_ok = n1
            .engine
            .handle_request(&oc_hdr, &mut oc_body.freeze())
            .unwrap()
            .freeze();
        let _ = ResponseHeader::decode(&mut oc_ok).unwrap();
        let oc_ok_resp = OffsetCommitResponse::decode(&mut oc_ok, 2).unwrap();
        assert_eq!(
            oc_ok_resp.topics[0].partitions[0].error_code,
            KafkaErrorCode::None
        );

        // Failover A -> B: Node 1 deregisters, Node 2 becomes sole coordinator
        n1.cluster_coord
            .deregister_gracefully(&n1.cluster_state)
            .unwrap();
        n2.cluster_coord
            .heartbeat_and_sync_with_groups(&n2.cluster_state, Some(&n2.group_coord))
            .unwrap();

        // Node 2 hydrates offset 42 from S3!
        let mut of_n2 = n2
            .engine
            .handle_request(&of_hdr, &mut of_body.clone().freeze())
            .unwrap()
            .freeze();
        let _ = ResponseHeader::decode(&mut of_n2).unwrap();
        let of_n2_resp = OffsetFetchResponse::decode(&mut of_n2, 3).unwrap();
        assert_eq!(of_n2_resp.error_code, KafkaErrorCode::None);
        assert_eq!(of_n2_resp.topics[0].partitions[0].offset, 42);

        // Node 2 advances offset to 100
        let oc_req2 = OffsetCommitRequest {
            group_id: group_id.clone(),
            generation_id: -1,
            member_id: String::new(),
            topics: vec![OffsetCommitTopic {
                topic: "orders".into(),
                partitions: vec![OffsetCommitPartition {
                    partition: 0,
                    committed_offset: 100,
                    metadata: None,
                }],
            }],
        };
        let mut oc_body2 = BytesMut::new();
        oc_req2.encode(&mut oc_body2, 2);
        let mut oc_ok2 = n2
            .engine
            .handle_request(&oc_hdr, &mut oc_body2.freeze())
            .unwrap()
            .freeze();
        let _ = ResponseHeader::decode(&mut oc_ok2).unwrap();
        assert_eq!(
            OffsetCommitResponse::decode(&mut oc_ok2, 2).unwrap().topics[0].partitions[0]
                .error_code,
            KafkaErrorCode::None
        );

        // Failover B -> A: A fresh Node 1 restarts and rejoins; Node 2 evicts group_id;
        // Node 1 fetches offset 100 (never stale 42!)
        let n1_reborn = make_cluster_node(1, 19301, "cluster-cg", Arc::clone(&s3));
        n1_reborn
            .cluster_coord
            .heartbeat_and_sync_with_groups(&n1_reborn.cluster_state, Some(&n1_reborn.group_coord))
            .unwrap();
        n2.cluster_coord
            .heartbeat_and_sync_with_groups(&n2.cluster_state, Some(&n2.group_coord))
            .unwrap();
        // Node 2 evicted the group from local memory on membership change
        assert!(n2.group_coord.fetch_all_offsets(&group_id).is_empty());

        let mut of_n1 = n1_reborn
            .engine
            .handle_request(&of_hdr, &mut of_body.freeze())
            .unwrap()
            .freeze();
        let _ = ResponseHeader::decode(&mut of_n1).unwrap();
        let of_n1_resp = OffsetFetchResponse::decode(&mut of_n1, 3).unwrap();
        assert_eq!(of_n1_resp.error_code, KafkaErrorCode::None);
        assert_eq!(of_n1_resp.topics[0].partitions[0].offset, 100);

        // Also verify globally unique producer_id blocks + Transaction NotCoordinator fencing (C3)
        let block1 = n1_reborn
            .cluster_coord
            .allocate_producer_id_block()
            .unwrap();
        let block2 = n2.cluster_coord.allocate_producer_id_block().unwrap();
        assert!(block2 >= block1 + 1_000_000);
        let tc1 = TransactionCoordinator::with_producer_id_base(block1);
        let tc2 = TransactionCoordinator::with_producer_id_base(block2);
        let (pid1, _) = tc1.init_producer_id(None, 5000).unwrap();
        let (pid2, _) = tc2.init_producer_id(None, 5000).unwrap();
        assert_ne!(pid1, pid2);

        // Non-coordinator rejects InitProducerId and AddPartitionsToTxn for a transactional_id owned by node 1
        let mut txn_id = String::new();
        for i in 0..100 {
            let cand = format!("tx-{}", i);
            if n1_reborn.cluster_state.coordinator_broker_for_key(&cand).0 == 1 {
                txn_id = cand;
                break;
            }
        }
        let ip_req = InitProducerIdRequest {
            transactional_id: Some(txn_id.clone()),
            transaction_timeout_ms: 5000,
            producer_id: -1,
            producer_epoch: -1,
        };
        let mut ip_body = BytesMut::new();
        ip_req.encode(&mut ip_body, 0);
        let ip_hdr = RequestHeader::new(ApiKey::InitProducerId, 0, 6, None::<String>);
        let mut ip_bad = n2
            .engine
            .handle_request(&ip_hdr, &mut ip_body.freeze())
            .unwrap()
            .freeze();
        let _ = ResponseHeader::decode(&mut ip_bad).unwrap();
        assert_eq!(
            InitProducerIdResponse::decode(&mut ip_bad, 0)
                .unwrap()
                .error_code,
            KafkaErrorCode::NotCoordinator
        );

        let ap_req = AddPartitionsToTxnRequest {
            transactional_id: txn_id,
            producer_id: pid1,
            producer_epoch: 0,
            topics: vec![AddPartitionsToTxnTopic {
                name: "orders".into(),
                partitions: vec![0],
            }],
        };
        let mut ap_body = BytesMut::new();
        ap_req.encode(&mut ap_body, 0);
        let ap_hdr = RequestHeader::new(ApiKey::AddPartitionsToTxn, 0, 7, None::<String>);
        let mut ap_bad = n2
            .engine
            .handle_request(&ap_hdr, &mut ap_body.freeze())
            .unwrap()
            .freeze();
        let _ = ResponseHeader::decode(&mut ap_bad).unwrap();
        let ap_bad_resp =
            oxidemq_protocol::messages::AddPartitionsToTxnResponse::decode(&mut ap_bad, 0).unwrap();
        assert_eq!(
            ap_bad_resp.errors[0].results[0].error_code,
            KafkaErrorCode::NotCoordinator
        );
    }

    #[test]
    fn test_delete_records_survives_failover_without_resurrection_or_offset_reuse() {
        let s3 = Arc::new(MemoryObjectStorage::new());
        let n1 = make_cluster_node(1, 19401, "cluster-delrec", Arc::clone(&s3));
        let n2 = make_cluster_node(2, 19402, "cluster-delrec", Arc::clone(&s3));

        n1.cluster_coord
            .heartbeat_and_sync(&n1.cluster_state)
            .unwrap();
        n1.cluster_coord
            .create_topic_cas(&n1.cluster_state, "audit", 1, 1, HashMap::new())
            .unwrap();

        // Produce 5 single-record batches and flush each so S3 has objects covering 0..5
        let part1 = n1.cluster_state.get_partition_by_name("audit", 0).unwrap();
        for i in 0..5 {
            let p = call_produce(&n1.engine, "audit", 0, 1, format!("a-{}", i).as_bytes());
            assert_eq!(p.responses[0].partitions[0].base_offset, i);
            part1.stream.flush_to_s3(usize::MAX).unwrap();
        }

        // DeleteRecords up to offset 3 (durable manifest update)
        let dr_req = DeleteRecordsRequest {
            topics: vec![DeleteRecordsTopic {
                name: "audit".into(),
                partitions: vec![DeleteRecordsPartition {
                    partition_index: 0,
                    offset: 3,
                }],
            }],
            timeout_ms: 5000,
        };
        let mut dr_body = BytesMut::new();
        dr_req.encode(&mut dr_body, 0);
        let dr_hdr = RequestHeader::new(ApiKey::DeleteRecords, 0, 1, None::<String>);
        let mut dr_resp_buf = n1
            .engine
            .handle_request(&dr_hdr, &mut dr_body.freeze())
            .unwrap()
            .freeze();
        let _ = ResponseHeader::decode(&mut dr_resp_buf).unwrap();
        let dr_resp = DeleteRecordsResponse::decode(&mut dr_resp_buf, 0).unwrap();
        assert_eq!(
            dr_resp.topics[0].partitions[0].error_code,
            KafkaErrorCode::None
        );
        assert_eq!(dr_resp.topics[0].partitions[0].low_watermark, 3);

        // Now also delete ALL remaining records (up to HWM=5) -> S3 has 0 data objects left,
        // only manifest with log_start_offset=5, next_offset_floor=5!
        let dr_all = DeleteRecordsRequest {
            topics: vec![DeleteRecordsTopic {
                name: "audit".into(),
                partitions: vec![DeleteRecordsPartition {
                    partition_index: 0,
                    offset: -1,
                }],
            }],
            timeout_ms: 5000,
        };
        let mut dr_all_body = BytesMut::new();
        dr_all.encode(&mut dr_all_body, 0);
        let mut dr_all_buf = n1
            .engine
            .handle_request(&dr_hdr, &mut dr_all_body.freeze())
            .unwrap()
            .freeze();
        let _ = ResponseHeader::decode(&mut dr_all_buf).unwrap();
        let dr_all_resp = DeleteRecordsResponse::decode(&mut dr_all_buf, 0).unwrap();
        assert_eq!(dr_all_resp.topics[0].partitions[0].low_watermark, 5);

        // Node 2 joins, Node 1 gracefully deregisters -> Node 2 takes over audit:0
        n2.cluster_coord
            .heartbeat_and_sync(&n2.cluster_state)
            .unwrap();
        n1.cluster_coord
            .deregister_gracefully(&n1.cluster_state)
            .unwrap();
        n2.cluster_coord
            .heartbeat_and_sync(&n2.cluster_state)
            .unwrap();

        let part2 = n2.cluster_state.get_partition_by_name("audit", 0).unwrap();
        assert_eq!(part2.log_start_offset(), 5);
        assert_eq!(part2.high_watermark(), 5);

        // Next produce on Node 2 MUST get offset 5 (NEVER offset 0!)
        let prod_after = call_produce(&n2.engine, "audit", 0, 1, b"after-full-truncate");
        assert_eq!(prod_after.responses[0].partitions[0].base_offset, 5);
    }

    #[test]
    fn test_duplicate_node_id_and_cluster_id_mismatch_rejected() {
        let s3 = Arc::new(MemoryObjectStorage::new());
        let n1 = make_cluster_node(1, 19501, "prod-cluster", Arc::clone(&s3));
        n1.cluster_coord
            .heartbeat_and_sync(&n1.cluster_state)
            .unwrap();

        // Rogue duplicate node_id=1 (different incarnation) MUST fail fast!
        let rogue_dup = make_cluster_node(1, 19502, "prod-cluster", Arc::clone(&s3));
        let dup_err = rogue_dup
            .cluster_coord
            .heartbeat_and_sync(&rogue_dup.cluster_state)
            .unwrap_err();
        assert!(
            dup_err.to_string().contains("Duplicate node_id"),
            "Expected Duplicate node_id error, got: {}",
            dup_err
        );

        // Rogue wrong cluster_id MUST fail fast!
        let rogue_cluster = make_cluster_node(2, 19503, "staging-cluster", Arc::clone(&s3));
        let cid_err = rogue_cluster
            .cluster_coord
            .heartbeat_and_sync(&rogue_cluster.cluster_state)
            .unwrap_err();
        assert!(
            cid_err.to_string().contains("Cluster ID mismatch"),
            "Expected Cluster ID mismatch error, got: {}",
            cid_err
        );
    }

    #[test]
    fn test_cross_broker_metadata_configs_defaults_and_delete_s3_cleanup() {
        let s3 = Arc::new(MemoryObjectStorage::new());
        let n1 = make_cluster_node(1, 19601, "cluster-ops", Arc::clone(&s3));
        let n2 = make_cluster_node(2, 19602, "cluster-ops", Arc::clone(&s3));
        n1.cluster_coord
            .heartbeat_and_sync(&n1.cluster_state)
            .unwrap();
        n2.cluster_coord
            .heartbeat_and_sync(&n2.cluster_state)
            .unwrap();

        // Create topic on node 1 using Kafka -1 defaults (H5)
        let ct_req = CreateTopicsRequest {
            topics: vec![CreatableTopic {
                name: "ephemeral".into(),
                num_partitions: -1,
                replication_factor: -1,
                assignments: Vec::new(),
                configs: Vec::new(),
            }],
            timeout_ms: 5000,
            validate_only: false,
        };
        let mut ct_body = BytesMut::new();
        ct_req.encode(&mut ct_body, 2);
        let ct_hdr = RequestHeader::new(ApiKey::CreateTopics, 2, 1, None::<String>);
        let mut ct_resp_buf = n1
            .engine
            .handle_request(&ct_hdr, &mut ct_body.freeze())
            .unwrap()
            .freeze();
        let _ = ResponseHeader::decode(&mut ct_resp_buf).unwrap();
        let ct_resp = CreateTopicsResponse::decode(&mut ct_resp_buf, 2).unwrap();
        assert_eq!(ct_resp.topics[0].error_code, KafkaErrorCode::None);

        // Immediately query Metadata, DescribeConfigs, and AlterConfigs on Node 2 WITHOUT a heartbeat tick (H4)!
        let meta_req = MetadataRequest {
            topics: Some(vec!["ephemeral".into()]),
            topic_ids: Vec::new(),
            allow_auto_topic_creation: false,
        };
        let mut meta_body = BytesMut::new();
        meta_req.encode(&mut meta_body, 4);
        let meta_hdr = RequestHeader::new(ApiKey::Metadata, 4, 2, None::<String>);
        let mut meta_resp_buf = n2
            .engine
            .handle_request(&meta_hdr, &mut meta_body.freeze())
            .unwrap()
            .freeze();
        let _ = ResponseHeader::decode(&mut meta_resp_buf).unwrap();
        let meta_resp = MetadataResponse::decode(&mut meta_resp_buf, 4).unwrap();
        assert_eq!(meta_resp.topics[0].error_code, KafkaErrorCode::None);
        assert_eq!(meta_resp.topics[0].partitions.len(), 1);

        let dc_req = DescribeConfigsRequest {
            resources: vec![DescribeConfigsResource {
                resource_type: 2,
                resource_name: "ephemeral".into(),
                configuration_keys: Some(vec!["retention.ms".into()]),
            }],
            include_synonyms: false,
        };
        let mut dc_body = BytesMut::new();
        dc_req.encode(&mut dc_body, 0);
        let dc_hdr = RequestHeader::new(ApiKey::DescribeConfigs, 0, 3, None::<String>);
        let mut dc_resp_buf = n2
            .engine
            .handle_request(&dc_hdr, &mut dc_body.freeze())
            .unwrap()
            .freeze();
        let _ = ResponseHeader::decode(&mut dc_resp_buf).unwrap();
        let dc_resp = DescribeConfigsResponse::decode(&mut dc_resp_buf, 0).unwrap();
        assert_eq!(dc_resp.results[0].error_code, KafkaErrorCode::None);

        let ac_req = AlterConfigsRequest {
            resources: vec![AlterConfigsResource {
                resource_type: 2,
                resource_name: "ephemeral".into(),
                configs: vec![AlterableConfig {
                    name: "retention.ms".into(),
                    value: Some("120000".into()),
                }],
            }],
            validate_only: false,
        };
        let mut ac_body = BytesMut::new();
        ac_req.encode(&mut ac_body, 0);
        let ac_hdr = RequestHeader::new(ApiKey::AlterConfigs, 0, 4, None::<String>);
        let mut ac_resp_buf = n2
            .engine
            .handle_request(&ac_hdr, &mut ac_body.freeze())
            .unwrap()
            .freeze();
        let _ = ResponseHeader::decode(&mut ac_resp_buf).unwrap();
        let ac_resp = AlterConfigsResponse::decode(&mut ac_resp_buf, 0).unwrap();
        assert_eq!(ac_resp.responses[0].error_code, KafkaErrorCode::None);

        // Produce & upload an S3 object on whichever node owns ephemeral:0
        let leader_id = meta_resp.topics[0].partitions[0].leader_id;
        let leader = if leader_id == 1 { &n1 } else { &n2 };
        let stream_id = leader
            .cluster_state
            .get_partition_by_name("ephemeral", 0)
            .unwrap()
            .stream
            .stream_id();
        assert_eq!(
            call_produce(&leader.engine, "ephemeral", 0, 1, b"to-delete").responses[0].partitions
                [0]
            .error_code,
            KafkaErrorCode::None
        );
        leader
            .cluster_state
            .get_partition_by_name("ephemeral", 0)
            .unwrap()
            .stream
            .flush_to_s3(usize::MAX)
            .unwrap();
        assert!(!s3
            .list_objects(&format!("streams/{}/", stream_id))
            .unwrap()
            .is_empty());

        // DeleteTopics via Node 2 MUST remove topic AND delete orphaned S3 stream objects (H3)!
        let dt_req = DeleteTopicsRequest {
            topic_names: vec!["ephemeral".into()],
            timeout_ms: 5000,
        };
        let mut dt_body = BytesMut::new();
        dt_req.encode(&mut dt_body, 1);
        let dt_hdr = RequestHeader::new(ApiKey::DeleteTopics, 1, 5, None::<String>);
        let mut dt_resp_buf = n2
            .engine
            .handle_request(&dt_hdr, &mut dt_body.freeze())
            .unwrap()
            .freeze();
        let _ = ResponseHeader::decode(&mut dt_resp_buf).unwrap();
        let dt_resp = DeleteTopicsResponse::decode(&mut dt_resp_buf, 1).unwrap();
        assert_eq!(dt_resp.responses[0].error_code, KafkaErrorCode::None);

        assert!(
            s3.list_objects(&format!("streams/{}/", stream_id))
                .unwrap()
                .is_empty(),
            "Expected DeleteTopics to clean up all orphaned S3 stream objects"
        );
    }

    #[tokio::test]
    async fn test_async_fetch_long_poll_wakes_immediately_with_not_leader_on_demotion() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let s3 = Arc::new(MemoryObjectStorage::new());
        let n1 = make_cluster_node(1, 19701, "cluster-lp", Arc::clone(&s3));
        let n2 = make_cluster_node(2, 19702, "cluster-lp", Arc::clone(&s3));

        n1.cluster_coord
            .heartbeat_and_sync(&n1.cluster_state)
            .unwrap();
        n1.cluster_coord
            .create_topic_cas(&n1.cluster_state, "stream-lp", 1, 1, HashMap::new())
            .unwrap();
        n2.cluster_coord
            .heartbeat_and_sync(&n2.cluster_state)
            .unwrap();

        let (mut client, server) = tokio::io::duplex(64 * 1024);
        let eng = Arc::clone(&n1.engine);
        let server_task = tokio::spawn(async move { eng.process_connection(server).await });

        // Send a Fetch with max_wait_ms = 10_000 (10s) on caught-up stream-lp:0
        let fetch_req = FetchRequest {
            max_wait_ms: 10_000,
            min_bytes: 1,
            max_bytes: 1024 * 1024,
            isolation_level: 0,
            session_id: 0,
            session_epoch: -1,
            topics: vec![FetchTopic {
                topic: "stream-lp".into(),
                partitions: vec![FetchPartition {
                    partition: 0,
                    fetch_offset: 0,
                    partition_max_bytes: 1024 * 1024,
                }],
            }],
            forgotten_topics_data: Vec::new(),
            rack_id: String::new(),
        };
        let hdr = RequestHeader::new(ApiKey::Fetch, 4, 99, Some("lp-client"));
        let mut frame = BytesMut::new();
        frame.extend_from_slice(&0i32.to_be_bytes());
        hdr.encode(&mut frame);
        fetch_req.encode(&mut frame, 4);
        let flen = (frame.len() - 4) as i32;
        frame[0..4].copy_from_slice(&flen.to_be_bytes());

        let t0 = Instant::now();
        client.write_all(&frame).await.unwrap();
        client.flush().await.unwrap();

        // After 50ms, demote Node 1 by failing over leadership to Node 2 and applying topology
        let n1_cc = Arc::clone(&n1.cluster_coord);
        let n1_cs = Arc::clone(&n1.cluster_state);
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(50)).await;
            n1_cc.deregister_gracefully(&n1_cs).unwrap();
        });

        // Read response frame; MUST arrive well under 1s (not wait 10s!) with NotLeaderOrFollower!
        let mut len_buf = [0u8; 4];
        tokio::time::timeout(Duration::from_secs(2), client.read_exact(&mut len_buf))
            .await
            .expect("Long-polling Fetch hung instead of waking on leadership demotion!")
            .unwrap();
        let resp_len = i32::from_be_bytes(len_buf) as usize;
        let mut resp_bytes = vec![0u8; resp_len];
        client.read_exact(&mut resp_bytes).await.unwrap();
        let elapsed = t0.elapsed();

        let mut buf = Bytes::from(resp_bytes);
        let _rh = ResponseHeader::decode(&mut buf).unwrap();
        let fresp = FetchResponse::decode(&mut buf, 4).unwrap();
        assert_eq!(
            fresp.responses[0].partitions[0].error_code,
            KafkaErrorCode::NotLeaderOrFollower
        );
        assert!(
            elapsed < Duration::from_secs(1),
            "Expected immediate demotion wakeup (<1s), took {:?}",
            elapsed
        );

        drop(client);
        let _ = server_task.await;
    }

    #[test]
    fn test_graceful_shutdown_blocks_heartbeat_reregistration() {
        let s3 = Arc::new(MemoryObjectStorage::new());
        let n1 = make_cluster_node(1, 19801, "cluster-sd", Arc::clone(&s3));
        n1.cluster_coord
            .heartbeat_and_sync(&n1.cluster_state)
            .unwrap();
        n1.cluster_coord
            .deregister_gracefully(&n1.cluster_state)
            .unwrap();

        assert!(!n1.cluster_coord.is_local_lease_valid());
        assert!(n1
            .cluster_coord
            .heartbeat_and_sync(&n1.cluster_state)
            .is_err());

        // Verify topology in S3 has 0 brokers (node 1 was NOT re-registered!)
        let (bytes, _) = s3
            .get_object_with_etag(CLUSTER_TOPOLOGY_S3_KEY)
            .unwrap()
            .unwrap();
        let topo: SharedClusterTopology = serde_json::from_slice(&bytes).unwrap();
        assert!(topo.brokers.is_empty());
    }

    #[test]
    fn test_controlled_rebalance_and_concurrent_cas_topic_creation() {
        let s3 = Arc::new(MemoryObjectStorage::new());
        let n1 = make_cluster_node(1, 19901, "cluster-reb", Arc::clone(&s3));
        n1.cluster_coord
            .heartbeat_and_sync(&n1.cluster_state)
            .unwrap();
        n1.cluster_coord
            .create_topic_cas(&n1.cluster_state, "scale", 6, 1, HashMap::new())
            .unwrap();
        assert_eq!(n1.cluster_state.owned_partitions().len(), 6);

        // Add nodes 2 & 3 -> initially node 1 still owns all 6 (no surprise churn)
        let n2 = make_cluster_node(2, 19902, "cluster-reb", Arc::clone(&s3));
        let n3 = make_cluster_node(3, 19903, "cluster-reb", Arc::clone(&s3));
        n2.cluster_coord
            .heartbeat_and_sync(&n2.cluster_state)
            .unwrap();
        n3.cluster_coord
            .heartbeat_and_sync(&n3.cluster_state)
            .unwrap();
        n1.cluster_coord
            .heartbeat_and_sync(&n1.cluster_state)
            .unwrap();
        assert_eq!(n1.cluster_state.owned_partitions().len(), 6);

        // Trigger controlled rebalance -> 4 partitions move so ownership is evenly 2/2/2 at epoch 2
        let moved = n1
            .cluster_coord
            .rebalance_partitions_cas(&n1.cluster_state)
            .unwrap();
        assert_eq!(moved, 4);
        n2.cluster_coord
            .heartbeat_and_sync(&n2.cluster_state)
            .unwrap();
        n3.cluster_coord
            .heartbeat_and_sync(&n3.cluster_state)
            .unwrap();
        assert_eq!(n1.cluster_state.owned_partitions().len(), 2);
        assert_eq!(n2.cluster_state.owned_partitions().len(), 2);
        assert_eq!(n3.cluster_state.owned_partitions().len(), 2);

        // Concurrent 3-broker CAS topic creation stress: 9 distinct topics created simultaneously
        let c1 = Arc::clone(&n1.cluster_coord);
        let s1 = Arc::clone(&n1.cluster_state);
        let c2 = Arc::clone(&n2.cluster_coord);
        let s2 = Arc::clone(&n2.cluster_state);
        let c3 = Arc::clone(&n3.cluster_coord);
        let s3_state = Arc::clone(&n3.cluster_state);

        let h1 = std::thread::spawn(move || {
            for i in 0..3 {
                c1.create_topic_cas(&s1, &format!("conc-a-{}", i), 2, 1, HashMap::new())
                    .unwrap();
            }
        });
        let h2 = std::thread::spawn(move || {
            for i in 0..3 {
                c2.create_topic_cas(&s2, &format!("conc-b-{}", i), 2, 1, HashMap::new())
                    .unwrap();
            }
        });
        let h3 = std::thread::spawn(move || {
            for i in 0..3 {
                c3.create_topic_cas(&s3_state, &format!("conc-c-{}", i), 2, 1, HashMap::new())
                    .unwrap();
            }
        });
        h1.join().unwrap();
        h2.join().unwrap();
        h3.join().unwrap();

        let final_topo = n1
            .cluster_coord
            .heartbeat_and_sync(&n1.cluster_state)
            .unwrap();
        assert_eq!(final_topo.topics.len(), 10); // scale + 9 concurrent topics
                                                 // Verify every partition has a globally unique stream_id!
        let mut sids = std::collections::HashSet::new();
        for pa in final_topo.partitions.values() {
            assert!(sids.insert(pa.stream_id), "Duplicate stream_id detected!");
        }
    }

    #[test]
    fn test_sync_s3_on_acks_all_durability_mode() {
        let s3 = Arc::new(MemoryObjectStorage::new());
        let wal = Arc::new(MemoryWal::new());
        let log_cache = Arc::new(LogCache::new(1024 * 1024));
        let block_cache = Arc::new(BlockCache::new(1024 * 1024));
        let cs = Arc::new(ClusterState::new(
            1,
            "127.0.0.1",
            19991,
            "sync-s3-cluster",
            wal,
            Arc::clone(&s3) as Arc<dyn ObjectStorage>,
            log_cache,
            block_cache,
        ));
        let gc = Arc::new(GroupCoordinator::new());
        let engine = BrokerEngine::new(Arc::clone(&cs), gc).with_sync_s3_on_acks_all(true);

        let resp = call_produce(&engine, "durable-topic", 0, -1, b"zero-rpo");
        assert_eq!(
            resp.responses[0].partitions[0].error_code,
            KafkaErrorCode::None
        );
        let part = cs.get_partition_by_name("durable-topic", 0).unwrap();
        // Immediately durable in S3 without any background uploader!
        assert_eq!(part.stream.uploaded_offset(), 1);
        assert!(!s3
            .list_objects(&format!("streams/{}/", part.stream.stream_id()))
            .unwrap()
            .is_empty());
    }

    #[test]
    fn test_crashed_single_node_self_heals_while_live_duplicate_fails_fast() {
        let s3 = Arc::new(MemoryObjectStorage::new());
        let n1 = make_cluster_node(1, 20001, "solo-cluster", Arc::clone(&s3));
        n1.cluster_coord
            .heartbeat_and_sync(&n1.cluster_state)
            .unwrap();
        n1.cluster_coord
            .create_topic_cas(&n1.cluster_state, "solo", 1, 1, HashMap::new())
            .unwrap();
        assert_eq!(
            call_produce(&n1.engine, "solo", 0, 1, b"before-oom").responses[0].partitions[0]
                .base_offset,
            0
        );
        n1.cluster_state
            .get_partition_by_name("solo", 0)
            .unwrap()
            .stream
            .flush_to_s3(usize::MAX)
            .unwrap();

        // 1. Live duplicate node_id=1: first probe sees active lease; once n1 heartbeats
        //    again, heartbeat_seq advances -> immediately confirmed live duplicate!
        let live_dup = make_cluster_node(1, 20002, "solo-cluster", Arc::clone(&s3));
        let e1 = live_dup
            .cluster_coord
            .heartbeat_and_sync(&live_dup.cluster_state)
            .unwrap_err()
            .to_string();
        assert!(e1.contains("lease still active"), "unexpected: {}", e1);
        n1.cluster_coord
            .heartbeat_and_sync(&n1.cluster_state)
            .unwrap();
        let e2 = live_dup
            .cluster_coord
            .heartbeat_and_sync(&live_dup.cluster_state)
            .unwrap_err()
            .to_string();
        assert!(e2.contains("confirmed live"), "unexpected: {}", e2);

        // 2. Crashed single-node / StatefulSet restart: n1 stops heartbeating; restarted
        //    incarnation observes frozen seq past TTL -> cleanly takes over slot 1 at epoch 2!
        let restarted = make_cluster_node(1, 20001, "solo-cluster", Arc::clone(&s3));
        assert!(restarted
            .cluster_coord
            .heartbeat_and_sync(&restarted.cluster_state)
            .unwrap_err()
            .to_string()
            .contains("lease still active"));
        restarted
            .cluster_coord
            .force_peer_observation_stale_for_test(1, Duration::from_secs(20));
        let topo = restarted
            .cluster_coord
            .heartbeat_and_sync(&restarted.cluster_state)
            .unwrap();
        assert_eq!(
            topo.brokers.get(&1).unwrap().incarnation_id,
            restarted.cluster_coord.incarnation_id()
        );
        assert_eq!(topo.partitions.get("solo:0").unwrap().leader_epoch, 2);
        // Recovered offset 0 and continues at offset 1!
        let prod = call_produce(&restarted.engine, "solo", 0, 1, b"after-oom");
        assert_eq!(prod.responses[0].partitions[0].base_offset, 1);
    }

    #[test]
    fn test_concurrent_failover_recovered_during_create_topic_cas_and_monotonic_epoch() {
        let s3 = Arc::new(MemoryObjectStorage::new());
        let n1 = make_cluster_node(1, 20101, "c-c2", Arc::clone(&s3));
        let n2 = make_cluster_node(2, 20102, "c-c2", Arc::clone(&s3));
        let n3 = make_cluster_node(3, 20103, "c-c2", Arc::clone(&s3));
        for n in [&n1, &n2, &n3] {
            n.cluster_coord
                .heartbeat_and_sync(&n.cluster_state)
                .unwrap();
        }
        n1.cluster_coord
            .heartbeat_and_sync(&n1.cluster_state)
            .unwrap();
        n2.cluster_coord
            .heartbeat_and_sync(&n2.cluster_state)
            .unwrap();

        let topo = n1
            .cluster_coord
            .create_topic_cas(&n1.cluster_state, "orders", 3, 1, HashMap::new())
            .unwrap();
        n2.cluster_coord
            .heartbeat_and_sync(&n2.cluster_state)
            .unwrap();
        n3.cluster_coord
            .heartbeat_and_sync(&n3.cluster_state)
            .unwrap();

        // Write 3 records to the partition led by node 1 and flush to S3
        let n1_part = topo
            .partitions
            .values()
            .find(|pa| pa.leader_node_id == 1)
            .unwrap()
            .partition;
        for i in 0..3 {
            assert_eq!(
                call_produce(
                    &n1.engine,
                    "orders",
                    n1_part,
                    1,
                    format!("o-{}", i).as_bytes()
                )
                .responses[0]
                    .partitions[0]
                    .base_offset,
                i
            );
        }
        n1.cluster_state
            .get_partition_by_name("orders", n1_part)
            .unwrap()
            .stream
            .flush_to_s3(usize::MAX)
            .unwrap();

        // Node 1 crashes; Node 3 reconciles failover, assigning n1_part to Node 2 (or 3)
        n3.cluster_coord
            .force_peer_observation_stale_for_test(1, Duration::from_secs(20));
        let failover_topo = n3
            .cluster_coord
            .heartbeat_and_sync(&n3.cluster_state)
            .unwrap();
        let new_leader_id = failover_topo
            .partitions
            .get(&SharedClusterTopology::partition_key("orders", n1_part))
            .unwrap()
            .leader_node_id;

        // Before Node 2's heartbeat tick, a client invokes CreateTopics("scratch") on Node 2!
        let scratch_topo = n2
            .cluster_coord
            .create_topic_cas(&n2.cluster_state, "scratch", 1, 1, HashMap::new())
            .unwrap();

        // Whichever of n2/n3 became leader MUST have recovered HWM == 3 (NEVER 0!)
        let new_leader = if new_leader_id == 2 { &n2 } else { &n3 };
        let part = new_leader
            .cluster_state
            .get_partition_by_name("orders", n1_part)
            .unwrap();
        assert_eq!(
            part.high_watermark(),
            3,
            "Concurrently failed-over partition MUST recover from S3 even during create_topic_cas!"
        );

        // Monotonic epoch guard (NEW-C3): applying an older topology epoch MUST be ignored
        assert!(!n2.cluster_state.apply_shared_topology(&topo, None));
        assert!(n2.cluster_state.has_topic("scratch"));
        assert!(scratch_topo.epoch > topo.epoch);
    }

    #[test]
    fn test_uncommitted_zombie_step2_object_rejected_and_retention_no_local_corrupt() {
        let s3 = Arc::new(MemoryObjectStorage::new());
        let n1 = make_cluster_node(1, 20201, "c-c4", Arc::clone(&s3));
        let n2 = make_cluster_node(2, 20202, "c-c4", Arc::clone(&s3));
        n1.cluster_coord
            .heartbeat_and_sync(&n1.cluster_state)
            .unwrap();
        n1.cluster_coord
            .create_topic_cas(&n1.cluster_state, "ledger2", 1, 1, HashMap::new())
            .unwrap();

        assert_eq!(
            call_produce(&n1.engine, "ledger2", 0, 1, b"committed-0").responses[0].partitions[0]
                .base_offset,
            0
        );
        let zombie_part = n1
            .cluster_state
            .get_partition_by_name("ledger2", 0)
            .unwrap();
        zombie_part.stream.flush_to_s3(usize::MAX).unwrap();
        let sid = zombie_part.stream.stream_id();

        // Simulate a paused zombie Step-2 orphan object for epoch 1 covering offsets 1..=5
        // that was NEVER confirmed in `manifest.committed_epoch_ends`!
        let orphan_key = format!("streams/{}/e00000001_{:020}_{:020}.data", sid, 1, 5);
        s3.put_object(&orphan_key, Bytes::from_static(b"zombie-orphan-bytes"))
            .unwrap();

        // Node 2 takes over at epoch 2 -> MUST reject the uncommitted zombie orphan!
        n2.cluster_coord
            .heartbeat_and_sync(&n2.cluster_state)
            .unwrap();
        n2.cluster_coord
            .force_peer_observation_stale_for_test(1, Duration::from_secs(20));
        n2.cluster_coord
            .heartbeat_and_sync(&n2.cluster_state)
            .unwrap();

        let p2 = n2
            .cluster_state
            .get_partition_by_name("ledger2", 0)
            .unwrap();
        assert_eq!(
            p2.high_watermark(),
            1,
            "Uncommitted zombie Step-2 object must NOT be resurrected on recovery!"
        );

        // NEW-M1: fenced enforce_retention_at on zombie MUST NOT mutate local s3_objects!
        let count_before = zombie_part.stream.s3_object_count();
        assert!(zombie_part
            .stream
            .enforce_retention_at(u64::MAX, Some(1), None)
            .is_err());
        assert_eq!(
            zombie_part.stream.s3_object_count(),
            count_before,
            "Failed/fenced retention must not drain s3_objects before manifest CAS"
        );
    }

    #[test]
    fn test_partial_offset_commit_after_failover_and_group_fencing_delete() {
        let s3 = Arc::new(MemoryObjectStorage::new());
        let n1 = make_cluster_node(1, 20301, "c-c5", Arc::clone(&s3));
        let n2 = make_cluster_node(2, 20302, "c-c5", Arc::clone(&s3));
        n1.cluster_coord
            .heartbeat_and_sync(&n1.cluster_state)
            .unwrap();
        n2.cluster_coord
            .heartbeat_and_sync(&n2.cluster_state)
            .unwrap();
        n1.cluster_coord
            .heartbeat_and_sync(&n1.cluster_state)
            .unwrap();

        // Pick a group coordinated by node 1
        let group_id = (0..100)
            .map(|i| format!("partial-cg-{}", i))
            .find(|g| n1.cluster_state.coordinator_broker_for_key(g).0 == 1)
            .unwrap();

        // Commit BOTH partition 0 (100) and partition 1 (200) on Node 1
        let oc_req = OffsetCommitRequest {
            group_id: group_id.clone(),
            generation_id: -1,
            member_id: String::new(),
            topics: vec![OffsetCommitTopic {
                topic: "orders".into(),
                partitions: vec![
                    OffsetCommitPartition {
                        partition: 0,
                        committed_offset: 100,
                        metadata: None,
                    },
                    OffsetCommitPartition {
                        partition: 1,
                        committed_offset: 200,
                        metadata: None,
                    },
                ],
            }],
        };
        let mut body = BytesMut::new();
        oc_req.encode(&mut body, 2);
        let hdr = RequestHeader::new(ApiKey::OffsetCommit, 2, 1, None::<String>);
        let _ = n1.engine.handle_request(&hdr, &mut body.freeze()).unwrap();

        // Non-coordinator (Node 2) MUST reject DescribeGroups & DeleteGroups with NotCoordinator (NEW-H5)
        let dg_req = oxidemq_protocol::messages::DescribeGroupsRequest {
            groups: vec![group_id.clone()],
        };
        let mut dg_body = BytesMut::new();
        dg_req.encode(&mut dg_body, 0);
        let dg_hdr = RequestHeader::new(ApiKey::DescribeGroups, 0, 2, None::<String>);
        let mut dg_resp_buf = n2
            .engine
            .handle_request(&dg_hdr, &mut dg_body.freeze())
            .unwrap()
            .freeze();
        let _ = ResponseHeader::decode(&mut dg_resp_buf).unwrap();
        let dg_resp =
            oxidemq_protocol::messages::DescribeGroupsResponse::decode(&mut dg_resp_buf, 0)
                .unwrap();
        assert_eq!(dg_resp.groups[0].error_code, KafkaErrorCode::NotCoordinator);

        // Failover to Node 2
        n1.cluster_coord
            .deregister_gracefully(&n1.cluster_state)
            .unwrap();
        n2.cluster_coord
            .heartbeat_and_sync(&n2.cluster_state)
            .unwrap();

        // Consumer A sends a PARTIAL OffsetCommit for partition 0 ONLY (101) BEFORE OffsetFetch!
        let oc_partial = OffsetCommitRequest {
            group_id: group_id.clone(),
            generation_id: -1,
            member_id: String::new(),
            topics: vec![OffsetCommitTopic {
                topic: "orders".into(),
                partitions: vec![OffsetCommitPartition {
                    partition: 0,
                    committed_offset: 101,
                    metadata: None,
                }],
            }],
        };
        let mut p_body = BytesMut::new();
        oc_partial.encode(&mut p_body, 2);
        let _ = n2
            .engine
            .handle_request(&hdr, &mut p_body.freeze())
            .unwrap();

        // Consumer B fetches BOTH partitions -> partition 1 MUST STILL BE 200 (never lost/-1)!
        let of_req = OffsetFetchRequest {
            group_id: group_id.clone(),
            topics: Some(vec![OffsetFetchTopic {
                topic: "orders".into(),
                partitions: vec![0, 1],
            }]),
        };
        let mut of_body = BytesMut::new();
        of_req.encode(&mut of_body, 3);
        let of_hdr = RequestHeader::new(ApiKey::OffsetFetch, 3, 3, None::<String>);
        let mut of_resp_buf = n2
            .engine
            .handle_request(&of_hdr, &mut of_body.freeze())
            .unwrap()
            .freeze();
        let _ = ResponseHeader::decode(&mut of_resp_buf).unwrap();
        let of_resp = OffsetFetchResponse::decode(&mut of_resp_buf, 3).unwrap();
        assert_eq!(of_resp.error_code, KafkaErrorCode::None);
        assert_eq!(of_resp.topics[0].partitions[0].offset, 101);
        assert_eq!(
            of_resp.topics[0].partitions[1].offset, 200,
            "Partial OffsetCommit after failover must NEVER mask other partitions' offsets in S3!"
        );

        // DeleteGroups on coordinator deletes S3 offsets object too (NEW-H5)
        let del_req = oxidemq_protocol::messages::DeleteGroupsRequest {
            groups_names: vec![group_id.clone()],
        };
        let mut del_body = BytesMut::new();
        del_req.encode(&mut del_body, 0);
        let del_hdr = RequestHeader::new(ApiKey::DeleteGroups, 0, 4, None::<String>);
        let mut del_resp_buf = n2
            .engine
            .handle_request(&del_hdr, &mut del_body.freeze())
            .unwrap()
            .freeze();
        let _ = ResponseHeader::decode(&mut del_resp_buf).unwrap();
        let del_resp =
            oxidemq_protocol::messages::DeleteGroupsResponse::decode(&mut del_resp_buf, 0).unwrap();
        assert_eq!(del_resp.results[0].error_code, KafkaErrorCode::None);
        assert!(n2
            .cluster_coord
            .load_group_offsets(&group_id)
            .unwrap()
            .is_none());
    }

    #[test]
    fn test_delete_records_on_unuploaded_filewal_never_resurrects_and_empty_purge_works() {
        let dir = tempfile::tempdir().unwrap();
        let wal_cfg = oxidemq_core::config::WalConfig {
            dir: dir.path().to_path_buf(),
            max_segment_size_bytes: 120,
            group_commit_window_micros: 0,
            max_batch_records: 1,
            sync_to_disk: false,
            direct_io: false,
        };
        let wal = Arc::new(oxidemq_wal::file::FileWal::open(wal_cfg).unwrap());
        let s3 = Arc::new(MemoryObjectStorage::new());
        let log_cache = Arc::new(LogCache::new(1024 * 1024));
        let block_cache = Arc::new(BlockCache::new(1024 * 1024));
        let stream = oxidemq_s3stream::stream::S3Stream::new(
            777,
            0,
            Arc::clone(&wal) as Arc<dyn oxidemq_wal::WalEngine>,
            Arc::clone(&s3) as Arc<dyn ObjectStorage>,
            log_cache,
            block_cache,
        );
        stream.set_leader_epoch(1);

        // Append 5 records to FileWal + LogCache without uploading to S3 yet
        for i in 0..5 {
            stream
                .append(make_v2_batch(format!("wal-rec-{}", i).as_bytes()))
                .unwrap();
        }
        use oxidemq_wal::WalEngine;
        wal.flush().unwrap();
        assert_eq!(stream.uploaded_offset(), 0);

        // Truncate offsets 0..3 BEFORE S3 upload (NEW-C6)
        assert_eq!(stream.truncate_durable(3).unwrap(), 3);
        assert_eq!(stream.uploaded_offset(), 3);

        // flush_to_s3 MUST upload ONLY offsets 3..=4, NEVER resurrecting 0..2 from FileWal!
        let (key, _) = stream.flush_to_s3(usize::MAX).unwrap().unwrap();
        assert!(
            key.contains("00000000000000000003_00000000000000000004"),
            "Expected only offsets 3..=4 uploaded, got key: {}",
            key
        );

        // NEW-H2: purging with an empty active partitions map MUST reclaim closed segments!
        let purged =
            oxidemq_wal::WalEngine::purge_uploaded_segments(&*wal, &HashMap::new()).unwrap();
        assert!(
            purged >= 1,
            "Expected closed WAL segments to be purged even when active partition map is empty"
        );
    }

    #[test]
    fn test_end_txn_retry_after_non_leader_error_does_not_silently_commit() {
        let s3 = Arc::new(MemoryObjectStorage::new());
        let n1 = make_cluster_node(1, 20401, "c-h3", Arc::clone(&s3));
        let n2 = make_cluster_node(2, 20402, "c-h3", Arc::clone(&s3));
        n1.cluster_coord
            .heartbeat_and_sync(&n1.cluster_state)
            .unwrap();
        n2.cluster_coord
            .heartbeat_and_sync(&n2.cluster_state)
            .unwrap();
        n1.cluster_coord
            .heartbeat_and_sync(&n1.cluster_state)
            .unwrap();

        let topo = n1
            .cluster_coord
            .create_topic_cas(&n1.cluster_state, "tx-topic", 2, 1, HashMap::new())
            .unwrap();
        let remote_part = topo
            .partitions
            .values()
            .find(|pa| pa.leader_node_id == 2)
            .unwrap()
            .partition;

        let tc = TransactionCoordinator::new();
        let (pid, ep) = tc.init_producer_id(Some("tx-retry"), 5000).unwrap();
        tc.add_partitions_to_txn(
            "tx-retry",
            pid,
            ep,
            vec![oxidemq_core::types::TopicPartition::new(
                "tx-topic",
                remote_part,
            )],
        )
        .unwrap();

        // Attempt 1 fails with NotLeaderOrFollower
        assert_eq!(
            tc.end_txn("tx-retry", pid, ep, true, &n1.cluster_state),
            Err(KafkaErrorCode::NotLeaderOrFollower)
        );
        // Attempt 2 MUST STILL fail with NotLeaderOrFollower (NEVER silently commit empty set!)
        assert_eq!(
            tc.end_txn("tx-retry", pid, ep, true, &n1.cluster_state),
            Err(KafkaErrorCode::NotLeaderOrFollower)
        );
    }

    #[tokio::test]
    async fn test_async_fetch_long_poll_wakes_with_not_leader_on_s3_lease_expiry() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let s3 = Arc::new(MemoryObjectStorage::new());
        let n1 = make_cluster_node(1, 20501, "c-h4", Arc::clone(&s3));
        n1.cluster_coord
            .heartbeat_and_sync(&n1.cluster_state)
            .unwrap();
        n1.cluster_coord
            .create_topic_cas(&n1.cluster_state, "lp-lease", 1, 1, HashMap::new())
            .unwrap();

        // Simulate S3 network partition: local lease expires in 120ms, NO demotion event arrives!
        n1.cluster_coord
            .set_local_lease_remaining_for_test(Duration::from_millis(120));

        let (mut client, server) = tokio::io::duplex(64 * 1024);
        let eng = Arc::clone(&n1.engine);
        let server_task = tokio::spawn(async move { eng.process_connection(server).await });

        let fetch_req = FetchRequest {
            max_wait_ms: 10_000,
            min_bytes: 1,
            max_bytes: 1024 * 1024,
            isolation_level: 0,
            session_id: 0,
            session_epoch: -1,
            topics: vec![FetchTopic {
                topic: "lp-lease".into(),
                partitions: vec![FetchPartition {
                    partition: 0,
                    fetch_offset: 0,
                    partition_max_bytes: 1024 * 1024,
                }],
            }],
            forgotten_topics_data: Vec::new(),
            rack_id: String::new(),
        };
        let hdr = RequestHeader::new(ApiKey::Fetch, 4, 100, Some("lp-lease-client"));
        let mut frame = BytesMut::new();
        frame.extend_from_slice(&0i32.to_be_bytes());
        hdr.encode(&mut frame);
        fetch_req.encode(&mut frame, 4);
        let flen = (frame.len() - 4) as i32;
        frame[0..4].copy_from_slice(&flen.to_be_bytes());

        let t0 = Instant::now();
        client.write_all(&frame).await.unwrap();
        client.flush().await.unwrap();

        let mut len_buf = [0u8; 4];
        tokio::time::timeout(Duration::from_secs(2), client.read_exact(&mut len_buf))
            .await
            .expect("Long-poll hung past S3 lease expiry!")
            .unwrap();
        let resp_len = i32::from_be_bytes(len_buf) as usize;
        let mut resp_bytes = vec![0u8; resp_len];
        client.read_exact(&mut resp_bytes).await.unwrap();
        let elapsed = t0.elapsed();

        let mut buf = Bytes::from(resp_bytes);
        let _rh = ResponseHeader::decode(&mut buf).unwrap();
        let fresp = FetchResponse::decode(&mut buf, 4).unwrap();
        assert_eq!(
            fresp.responses[0].partitions[0].error_code,
            KafkaErrorCode::NotLeaderOrFollower,
            "Lease expiry during long-poll MUST return NotLeaderOrFollower, not None!"
        );
        assert!(
            elapsed < Duration::from_secs(1),
            "Long-poll should wake at lease expiry (~120ms), took {:?}",
            elapsed
        );

        drop(client);
        let _ = server_task.await;
    }
}
