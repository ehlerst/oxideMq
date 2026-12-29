use crate::router::ClusterState;
use bytes::Bytes;
use oxidemq_core::types::TopicPartition;
use oxidemq_protocol::{
    ConsumerGroupHeartbeatAssignment, ConsumerGroupHeartbeatRequest,
    ConsumerGroupHeartbeatResponse, ConsumerGroupHeartbeatTopicPartitions, DescribedGroup,
    DescribedGroupMember, JoinGroupRequest, JoinGroupResponse, JoinGroupResponseMember,
    KafkaErrorCode, LeaveGroupMember, LeaveGroupMemberResponse, SyncGroupRequest,
    SyncGroupResponse,
};
use parking_lot::RwLock;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::atomic::{AtomicI32, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::watch;

const MIN_SESSION_TIMEOUT_MS: u64 = 1_000;
const MIN_REBALANCE_WAIT_MS: u64 = 250;
const MAX_REBALANCE_WAIT_MS: u64 = 10_000;
const MAX_SYNC_WAIT_MS: u64 = 10_000;
const KIP848_HEARTBEAT_INTERVAL_MS: i32 = 1_000;
const KIP848_DEFAULT_SESSION_TIMEOUT_MS: u64 = 45_000;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GroupState {
    Empty,
    PreparingRebalance,
    CompletingRebalance,
    Stable,
    Dead,
}

#[derive(Debug, Clone)]
pub struct GroupMember {
    pub member_id: String,
    pub group_instance_id: Option<String>,
    pub client_id: String,
    pub client_host: String,
    pub session_timeout_ms: i32,
    pub rebalance_timeout_ms: i32,
    pub last_heartbeat: Instant,
    pub protocols: Vec<(String, Vec<u8>)>,
    pub protocol_metadata: Vec<u8>,
    pub assignment: Vec<u8>,
}

pub struct ConsumerGroup {
    pub group_id: String,
    pub state: GroupState,
    pub generation_id: i32,
    pub leader_id: Option<String>,
    pub protocol_type: String,
    pub protocol_name: Option<String>,
    pub members: HashMap<String, GroupMember>,
    pub offsets: HashMap<TopicPartition, i64>,
    rebalance_round: u64,
    completed_round: u64,
    awaiting_join: HashSet<String>,
    join_tx: watch::Sender<u64>,
    sync_tx: watch::Sender<u64>,
}

impl ConsumerGroup {
    pub fn new(group_id: impl Into<String>) -> Self {
        let (join_tx, _) = watch::channel(0u64);
        let (sync_tx, _) = watch::channel(0u64);
        Self {
            group_id: group_id.into(),
            state: GroupState::Empty,
            generation_id: 0,
            leader_id: None,
            protocol_type: String::new(),
            protocol_name: None,
            members: HashMap::new(),
            offsets: HashMap::new(),
            rebalance_round: 0,
            completed_round: 0,
            awaiting_join: HashSet::new(),
            join_tx,
            sync_tx,
        }
    }

    fn evict_expired_members(&mut self) {
        let now = Instant::now();
        let mut removed_any = false;
        let awaiting = &self.awaiting_join;
        let preparing = self.state == GroupState::PreparingRebalance;
        self.members.retain(|id, m| {
            if preparing && awaiting.contains(id) {
                return true;
            }
            let timeout = Duration::from_millis(
                (m.session_timeout_ms.max(0) as u64).max(MIN_SESSION_TIMEOUT_MS),
            );
            let alive = now.saturating_duration_since(m.last_heartbeat) <= timeout;
            if !alive {
                removed_any = true;
            }
            alive
        });

        if !removed_any {
            return;
        }

        if self.members.is_empty() {
            self.state = GroupState::Empty;
            self.leader_id = None;
            self.protocol_name = None;
            self.awaiting_join.clear();
        } else if self
            .leader_id
            .as_ref()
            .is_none_or(|l| !self.members.contains_key(l))
        {
            self.leader_id = self.members.keys().min().cloned();
        }
    }

    fn supports_protocols(
        &self,
        offered: &[(String, Vec<u8>)],
        replacing_member: Option<&str>,
    ) -> bool {
        if offered.is_empty() {
            return false;
        }
        let offered_names: HashSet<&str> = offered.iter().map(|(n, _)| n.as_str()).collect();
        let mut common: Option<HashSet<&str>> = None;
        for (id, member) in &self.members {
            if replacing_member == Some(id.as_str()) {
                continue;
            }
            if member.protocols.is_empty() {
                continue;
            }
            let names: HashSet<&str> = member.protocols.iter().map(|(n, _)| n.as_str()).collect();
            common = Some(match common {
                Some(acc) => acc.intersection(&names).copied().collect(),
                None => names,
            });
        }
        match common {
            None => true,
            Some(existing) => existing.iter().any(|n| offered_names.contains(n)),
        }
    }

    fn select_protocol(&self) -> Option<String> {
        let mut common: Option<HashSet<&str>> = None;
        for member in self.members.values() {
            if member.protocols.is_empty() {
                continue;
            }
            let names: HashSet<&str> = member.protocols.iter().map(|(n, _)| n.as_str()).collect();
            common = Some(match common {
                Some(acc) => acc.intersection(&names).copied().collect(),
                None => names,
            });
        }
        let candidates = common?;
        if candidates.is_empty() {
            return None;
        }

        // Count votes for each member's first-preference protocol among candidates.
        let mut votes: HashMap<&str, usize> = HashMap::new();
        for member in self.members.values() {
            if let Some((first, _)) = member
                .protocols
                .iter()
                .find(|(name, _)| candidates.contains(name.as_str()))
            {
                *votes.entry(first.as_str()).or_insert(0) += 1;
            }
        }

        // Tie-break deterministically by leader preference, then lexicographically.
        let leader_pref: Option<&str> = self
            .leader_id
            .as_deref()
            .and_then(|lid| self.members.get(lid))
            .and_then(|m| {
                m.protocols
                    .iter()
                    .find(|(name, _)| candidates.contains(name.as_str()))
                    .map(|(n, _)| n.as_str())
            });

        candidates
            .into_iter()
            .max_by(|a, b| {
                let va = votes.get(a).copied().unwrap_or(0);
                let vb = votes.get(b).copied().unwrap_or(0);
                va.cmp(&vb)
                    .then_with(|| (leader_pref == Some(*a)).cmp(&(leader_pref == Some(*b))))
                    .then_with(|| b.cmp(a))
            })
            .map(str::to_string)
    }

    fn complete_rebalance(&mut self) {
        if self.members.is_empty() {
            self.state = GroupState::Empty;
            self.leader_id = None;
            self.protocol_name = None;
            self.awaiting_join.clear();
            self.completed_round = self.rebalance_round;
            self.join_tx.send_modify(|v| *v = v.wrapping_add(1));
            return;
        }

        if self
            .leader_id
            .as_ref()
            .is_none_or(|l| !self.members.contains_key(l))
        {
            self.leader_id = self.members.keys().min().cloned();
        }

        let selected = self
            .select_protocol()
            .or_else(|| self.protocol_name.clone())
            .unwrap_or_default();
        self.protocol_name = Some(selected.clone());

        for member in self.members.values_mut() {
            if let Some((_, meta)) = member.protocols.iter().find(|(n, _)| n == &selected) {
                member.protocol_metadata = meta.clone();
            }
            member.assignment.clear();
            member.last_heartbeat = Instant::now();
        }

        self.generation_id += 1;
        self.state = GroupState::CompletingRebalance;
        self.completed_round = self.rebalance_round;
        self.awaiting_join.clear();
        self.join_tx.send_modify(|v| *v = v.wrapping_add(1));
    }

    fn build_join_response(&self, member_id: &str) -> JoinGroupResponse {
        let leader = self.leader_id.clone().unwrap_or_default();
        let is_leader = !leader.is_empty() && leader == member_id;
        let members = if is_leader {
            let mut list: Vec<JoinGroupResponseMember> = self
                .members
                .values()
                .map(|m| JoinGroupResponseMember {
                    member_id: m.member_id.clone(),
                    group_instance_id: m.group_instance_id.clone(),
                    metadata: Bytes::copy_from_slice(&m.protocol_metadata),
                })
                .collect();
            list.sort_by(|a, b| a.member_id.cmp(&b.member_id));
            list
        } else {
            Vec::new()
        };

        JoinGroupResponse {
            throttle_time_ms: 0,
            error_code: KafkaErrorCode::None,
            generation_id: self.generation_id,
            protocol_name: self.protocol_name.clone().unwrap_or_default(),
            leader,
            member_id: member_id.to_string(),
            members,
        }
    }
}

fn error_join_response(error_code: KafkaErrorCode, member_id: String) -> JoinGroupResponse {
    JoinGroupResponse {
        throttle_time_ms: 0,
        error_code,
        generation_id: -1,
        protocol_name: String::new(),
        leader: String::new(),
        member_id,
        members: Vec::new(),
    }
}

/// Member state for a KIP-848 next-generation consumer group.
#[derive(Debug, Clone)]
struct Kip848Member {
    member_id: String,
    instance_id: Option<String>,
    client_id: String,
    client_host: String,
    member_epoch: i32,
    rebalance_timeout_ms: i32,
    server_assignor: String,
    subscribed_topics: BTreeSet<String>,
    /// Partitions currently reported as owned by this member.
    owned_partitions: BTreeMap<[u8; 16], BTreeSet<i32>>,
    /// Server-computed target assignment for the current `group_epoch`.
    target_assignment: BTreeMap<[u8; 16], BTreeSet<i32>>,
    /// Last assignment delivered to this member in a `ConsumerGroupHeartbeatResponse`.
    last_sent_assignment: Option<BTreeMap<[u8; 16], BTreeSet<i32>>>,
    last_heartbeat: Instant,
}

/// Group state for a KIP-848 next-generation consumer group (server-side cooperative assignment).
struct Kip848Group {
    group_epoch: i32,
    assignor_name: String,
    last_metadata_version: u64,
    members: BTreeMap<String, Kip848Member>,
    offsets: HashMap<TopicPartition, i64>,
}

impl Kip848Group {
    fn new() -> Self {
        Self {
            group_epoch: 0,
            assignor_name: "uniform".to_string(),
            last_metadata_version: 0,
            members: BTreeMap::new(),
            offsets: HashMap::new(),
        }
    }

    fn state_str(&self) -> &'static str {
        if self.members.is_empty() {
            return "Empty";
        }
        let all_stable = self.members.values().all(|m| {
            m.member_epoch == self.group_epoch && m.owned_partitions == m.target_assignment
        });
        if all_stable {
            "Stable"
        } else {
            "Reconciling"
        }
    }

    fn evict_expired_members(&mut self) -> bool {
        let now = Instant::now();
        let before = self.members.len();
        self.members.retain(|_, m| {
            let timeout_ms = if m.rebalance_timeout_ms > 0 {
                (m.rebalance_timeout_ms as u64).max(KIP848_DEFAULT_SESSION_TIMEOUT_MS)
            } else {
                KIP848_DEFAULT_SESSION_TIMEOUT_MS
            };
            now.saturating_duration_since(m.last_heartbeat) <= Duration::from_millis(timeout_ms)
        });
        self.members.len() != before
    }

    /// Recomputes `target_assignment` for every live member using server-side `uniform` or `range` assignment.
    /// Returns `true` if `group_epoch` was incremented.
    fn recompute_target_assignments(&mut self, cluster: &ClusterState, force_bump: bool) -> bool {
        self.last_metadata_version = cluster.metadata_version();

        if self.members.is_empty() {
            if force_bump {
                self.group_epoch += 1;
                return true;
            }
            return false;
        }

        // Determine group assignor (use "range" if any member explicitly asks for it, else "uniform").
        let use_range = self.members.values().any(|m| m.server_assignor == "range");
        self.assignor_name = if use_range {
            "range".to_string()
        } else {
            "uniform".to_string()
        };

        // Collect all subscribed topics -> (topic_id, sorted partition indices, sorted subscribing member_ids).
        let mut topic_subscribers: BTreeMap<String, Vec<String>> = BTreeMap::new();
        for (mid, m) in &self.members {
            for t in &m.subscribed_topics {
                topic_subscribers
                    .entry(t.clone())
                    .or_default()
                    .push(mid.clone());
            }
        }

        let mut new_targets: BTreeMap<String, BTreeMap<[u8; 16], BTreeSet<i32>>> = self
            .members
            .keys()
            .map(|mid| (mid.clone(), BTreeMap::new()))
            .collect();

        if use_range {
            for (topic_name, mut subs) in topic_subscribers {
                let Some(part_indices) = cluster.topic_partition_indices(&topic_name) else {
                    continue;
                };
                subs.sort();
                let topic_id = cluster.topic_id_for_name(&topic_name);
                let n_parts = part_indices.len();
                let n_subs = subs.len();
                let base = n_parts / n_subs;
                let extra = n_parts % n_subs;
                let mut cursor = 0usize;
                for (i, mid) in subs.into_iter().enumerate() {
                    let count = base + usize::from(i < extra);
                    if count > 0 {
                        let entry = new_targets
                            .entry(mid)
                            .or_default()
                            .entry(topic_id)
                            .or_default();
                        for &p in &part_indices[cursor..cursor + count] {
                            entry.insert(p);
                        }
                    }
                    cursor += count;
                }
            }
        } else {
            // KIP-848 Uniform assignor: sticky-aware balanced distribution across all subscribed partitions.
            let mut all_partitions: Vec<([u8; 16], i32, Vec<String>)> = Vec::new();
            for (topic_name, mut subs) in topic_subscribers {
                let Some(part_indices) = cluster.topic_partition_indices(&topic_name) else {
                    continue;
                };
                subs.sort();
                let topic_id = cluster.topic_id_for_name(&topic_name);
                for p in part_indices {
                    all_partitions.push((topic_id, p, subs.clone()));
                }
            }

            let total_members = self.members.len();
            let max_per_member = all_partitions.len().div_ceil(total_members).max(1);
            let mut counts: HashMap<String, usize> =
                self.members.keys().map(|mid| (mid.clone(), 0)).collect();
            let mut unassigned: Vec<([u8; 16], i32, Vec<String>)> = Vec::new();

            // Pass 1 (Sticky): keep currently owned partitions if the member still subscribes and is under cap.
            for (tid, p, subs) in all_partitions {
                let sticky_owner = subs.iter().find(|mid| {
                    let under_cap = counts.get(*mid).copied().unwrap_or(0) < max_per_member;
                    under_cap
                        && self
                            .members
                            .get(*mid)
                            .and_then(|m| m.owned_partitions.get(&tid))
                            .is_some_and(|ps| ps.contains(&p))
                });
                if let Some(owner) = sticky_owner {
                    new_targets
                        .entry(owner.clone())
                        .or_default()
                        .entry(tid)
                        .or_default()
                        .insert(p);
                    *counts.entry(owner.clone()).or_insert(0) += 1;
                } else {
                    unassigned.push((tid, p, subs));
                }
            }

            // Pass 2 (Balance): assign remaining partitions to the least-loaded eligible subscriber.
            for (tid, p, subs) in unassigned {
                if let Some(best) = subs
                    .iter()
                    .min_by_key(|mid| (counts.get(*mid).copied().unwrap_or(0), (*mid).as_str()))
                {
                    new_targets
                        .entry(best.clone())
                        .or_default()
                        .entry(tid)
                        .or_default()
                        .insert(p);
                    *counts.entry(best.clone()).or_insert(0) += 1;
                }
            }
        }

        let mut any_changed = false;
        for (mid, m) in &mut self.members {
            let target = new_targets.remove(mid).unwrap_or_default();
            if m.target_assignment != target {
                m.target_assignment = target;
                any_changed = true;
            }
        }

        if any_changed || force_bump {
            self.group_epoch += 1;
            true
        } else {
            false
        }
    }

    /// Computes the cooperative reconciled assignment for `member_id`, excluding any partition
    /// still reported as owned by another live member (KIP-848 zero-overlap invariant).
    fn reconciled_assignment_for(&self, member_id: &str) -> BTreeMap<[u8; 16], BTreeSet<i32>> {
        let Some(member) = self.members.get(member_id) else {
            return BTreeMap::new();
        };

        let mut claimed_by_others: HashSet<([u8; 16], i32)> = HashSet::new();
        for (other_id, other) in &self.members {
            if other_id == member_id {
                continue;
            }
            for (&tid, parts) in &other.owned_partitions {
                for &p in parts {
                    claimed_by_others.insert((tid, p));
                }
            }
        }

        let mut out = BTreeMap::new();
        for (&tid, parts) in &member.target_assignment {
            let mut allowed = BTreeSet::new();
            for &p in parts {
                if !claimed_by_others.contains(&(tid, p)) {
                    allowed.insert(p);
                }
            }
            if !allowed.is_empty() {
                out.insert(tid, allowed);
            }
        }
        out
    }
}

fn map_to_wire_assignment(
    map: &BTreeMap<[u8; 16], BTreeSet<i32>>,
) -> ConsumerGroupHeartbeatAssignment {
    let topic_partitions = map
        .iter()
        .map(|(&topic_id, parts)| ConsumerGroupHeartbeatTopicPartitions {
            topic_id,
            partitions: parts.iter().copied().collect(),
        })
        .collect();
    ConsumerGroupHeartbeatAssignment { topic_partitions }
}

fn wire_tps_to_map(
    tps: &[ConsumerGroupHeartbeatTopicPartitions],
) -> BTreeMap<[u8; 16], BTreeSet<i32>> {
    let mut map: BTreeMap<[u8; 16], BTreeSet<i32>> = BTreeMap::new();
    for tp in tps {
        if !tp.partitions.is_empty() {
            let entry = map.entry(tp.topic_id).or_default();
            for &p in &tp.partitions {
                entry.insert(p);
            }
        }
    }
    map
}

/// Pure-Rust consumer group coordinator handling Classic (`JoinGroup`/`SyncGroup`) and
/// KIP-848 (`ConsumerGroupHeartbeat`) rebalances, heartbeats, and committed offsets.
#[derive(Default)]
pub struct GroupCoordinator {
    groups: Arc<RwLock<HashMap<String, ConsumerGroup>>>,
    kip848_groups: Arc<RwLock<HashMap<String, Kip848Group>>>,
    next_member_counter: AtomicI32,
    version: AtomicU64,
}

impl GroupCoordinator {
    pub fn new() -> Self {
        Self {
            groups: Arc::new(RwLock::new(HashMap::new())),
            kip848_groups: Arc::new(RwLock::new(HashMap::new())),
            next_member_counter: AtomicI32::new(1),
            version: AtomicU64::new(0),
        }
    }

    fn generate_uuid_member_id(&self) -> String {
        let seq = self.next_member_counter.fetch_add(1, Ordering::Relaxed) as u64;
        let ts = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos() as u64)
            .unwrap_or(0);
        let a = ((ts >> 32) ^ seq.wrapping_mul(0x9e37_79b9)) as u32;
        let b = (ts >> 16) as u16;
        let c = (ts as u16) & 0x0fff;
        let d = ((seq ^ (ts >> 48)) as u16) & 0x0fff;
        let e = (ts.wrapping_mul(0x517c_c1b7_2722_0a95) ^ seq) & 0x0000_ffff_ffff_ffff;
        format!("{:08x}-{:04x}-4{:03x}-a{:03x}-{:012x}", a, b, c, d, e)
    }

    /// Handles KIP-848 `ConsumerGroupHeartbeat` (API Key 68, v0) with server-side cooperative assignment.
    pub fn handle_consumer_group_heartbeat(
        &self,
        req: &ConsumerGroupHeartbeatRequest,
        cluster: &ClusterState,
        client_id: &str,
        client_host: &str,
    ) -> ConsumerGroupHeartbeatResponse {
        if req.group_id.is_empty() {
            return ConsumerGroupHeartbeatResponse {
                throttle_time_ms: 0,
                error_code: KafkaErrorCode::InvalidGroupId,
                error_message: Some("Group ID must not be empty".into()),
                member_id: None,
                member_epoch: 0,
                heartbeat_interval_ms: KIP848_HEARTBEAT_INTERVAL_MS,
                assignment: None,
            };
        }

        if let Some(ref assignor) = req.server_assignor {
            if !assignor.is_empty() && assignor != "uniform" && assignor != "range" {
                return ConsumerGroupHeartbeatResponse {
                    throttle_time_ms: 0,
                    error_code: KafkaErrorCode::UnsupportedAssignor,
                    error_message: Some(format!(
                        "Unsupported server assignor '{}'; supported: uniform, range",
                        assignor
                    )),
                    member_id: if req.member_id.is_empty() {
                        None
                    } else {
                        Some(req.member_id.clone())
                    },
                    member_epoch: req.member_epoch,
                    heartbeat_interval_ms: KIP848_HEARTBEAT_INTERVAL_MS,
                    assignment: None,
                };
            }
        }

        let mut k_groups = self.kip848_groups.write();

        // Leave group (-1 = full leave, -2 = static member temporary leave)
        if req.member_epoch == -1 || req.member_epoch == -2 {
            if let Some(group) = k_groups.get_mut(&req.group_id) {
                let removed = group.members.remove(&req.member_id).is_some();
                if removed {
                    group.recompute_target_assignments(cluster, true);
                    self.bump_version();
                }
            }
            return ConsumerGroupHeartbeatResponse {
                throttle_time_ms: 0,
                error_code: KafkaErrorCode::None,
                error_message: None,
                member_id: Some(req.member_id.clone()),
                member_epoch: req.member_epoch,
                heartbeat_interval_ms: KIP848_HEARTBEAT_INTERVAL_MS,
                assignment: None,
            };
        }

        if req.member_epoch < -2 {
            return ConsumerGroupHeartbeatResponse {
                throttle_time_ms: 0,
                error_code: KafkaErrorCode::InvalidRequest,
                error_message: Some(format!("Invalid member_epoch {}", req.member_epoch)),
                member_id: Some(req.member_id.clone()),
                member_epoch: req.member_epoch,
                heartbeat_interval_ms: KIP848_HEARTBEAT_INTERVAL_MS,
                assignment: None,
            };
        }

        // Migrate any pre-existing committed offsets from restored Classic snapshot on first access.
        let group = k_groups.entry(req.group_id.clone()).or_insert_with(|| {
            let mut g = Kip848Group::new();
            if let Some(classic) = self.groups.write().remove(&req.group_id) {
                g.offsets = classic.offsets;
            }
            g
        });

        let expired_any = group.evict_expired_members();
        let mut need_recompute =
            expired_any || group.last_metadata_version != cluster.metadata_version();
        let mut force_bump = expired_any;
        let is_joining = req.member_epoch == 0;

        let member_id = if is_joining {
            let assigned_id = if req.member_id.is_empty() {
                if let Some(ref inst) = req.instance_id {
                    group
                        .members
                        .values()
                        .find(|m| m.instance_id.as_deref() == Some(inst.as_str()))
                        .map(|m| m.member_id.clone())
                        .unwrap_or_else(|| self.generate_uuid_member_id())
                } else {
                    self.generate_uuid_member_id()
                }
            } else {
                req.member_id.clone()
            };

            // Static instance replacement
            if let Some(ref inst) = req.instance_id {
                let stale: Vec<String> = group
                    .members
                    .values()
                    .filter(|m| {
                        m.instance_id.as_deref() == Some(inst.as_str())
                            && m.member_id != assigned_id
                    })
                    .map(|m| m.member_id.clone())
                    .collect();
                for sid in stale {
                    group.members.remove(&sid);
                }
            }

            let subscribed_topics: BTreeSet<String> = req
                .subscribed_topic_names
                .clone()
                .unwrap_or_default()
                .into_iter()
                .collect();
            let owned_partitions = req
                .topic_partitions
                .as_deref()
                .map(wire_tps_to_map)
                .unwrap_or_default();
            let server_assignor = req
                .server_assignor
                .clone()
                .filter(|s| !s.is_empty())
                .unwrap_or_else(|| "uniform".to_string());

            group.members.insert(
                assigned_id.clone(),
                Kip848Member {
                    member_id: assigned_id.clone(),
                    instance_id: req.instance_id.clone(),
                    client_id: client_id.to_string(),
                    client_host: client_host.to_string(),
                    member_epoch: 0,
                    rebalance_timeout_ms: req.rebalance_timeout_ms,
                    server_assignor,
                    subscribed_topics,
                    owned_partitions,
                    target_assignment: BTreeMap::new(),
                    last_sent_assignment: None,
                    last_heartbeat: Instant::now(),
                },
            );
            need_recompute = true;
            force_bump = true;
            assigned_id
        } else {
            let Some(member) = group.members.get_mut(&req.member_id) else {
                return ConsumerGroupHeartbeatResponse {
                    throttle_time_ms: 0,
                    error_code: KafkaErrorCode::UnknownMemberId,
                    error_message: Some(format!("Unknown member '{}'", req.member_id)),
                    member_id: Some(req.member_id.clone()),
                    member_epoch: 0,
                    heartbeat_interval_ms: KIP848_HEARTBEAT_INTERVAL_MS,
                    assignment: None,
                };
            };

            if req.member_epoch != member.member_epoch {
                return ConsumerGroupHeartbeatResponse {
                    throttle_time_ms: 0,
                    error_code: KafkaErrorCode::FencedMemberEpoch,
                    error_message: Some(format!(
                        "Member '{}' sent epoch {}, expected {}",
                        req.member_id, req.member_epoch, member.member_epoch
                    )),
                    member_id: Some(req.member_id.clone()),
                    member_epoch: member.member_epoch,
                    heartbeat_interval_ms: KIP848_HEARTBEAT_INTERVAL_MS,
                    assignment: None,
                };
            }

            member.last_heartbeat = Instant::now();
            if req.rebalance_timeout_ms >= 0 {
                member.rebalance_timeout_ms = req.rebalance_timeout_ms;
            }
            if let Some(ref assignor) = req.server_assignor {
                let normalized = if assignor.is_empty() {
                    "uniform".to_string()
                } else {
                    assignor.clone()
                };
                if member.server_assignor != normalized {
                    member.server_assignor = normalized;
                    need_recompute = true;
                }
            }
            if let Some(ref topics) = req.subscribed_topic_names {
                let new_subs: BTreeSet<String> = topics.iter().cloned().collect();
                if member.subscribed_topics != new_subs {
                    member.subscribed_topics = new_subs;
                    need_recompute = true;
                }
            }
            if let Some(ref tps) = req.topic_partitions {
                member.owned_partitions = wire_tps_to_map(tps);
            }
            req.member_id.clone()
        };

        if need_recompute && group.recompute_target_assignments(cluster, force_bump) {
            self.bump_version();
        }

        let reconciled = group.reconciled_assignment_for(&member_id);
        let group_epoch = group.group_epoch.max(1);

        let member = group.members.get_mut(&member_id).unwrap();
        let reached_target = reconciled == member.target_assignment;
        let new_epoch = if reached_target {
            group_epoch
        } else {
            member.member_epoch.max(1)
        };
        let epoch_changed = new_epoch != member.member_epoch;
        member.member_epoch = new_epoch;

        let assignment_changed =
            is_joining || member.last_sent_assignment.as_ref() != Some(&reconciled);
        let wire_assignment = if assignment_changed {
            member.last_sent_assignment = Some(reconciled.clone());
            Some(map_to_wire_assignment(&reconciled))
        } else {
            None
        };

        if is_joining || epoch_changed {
            self.bump_version();
        }

        ConsumerGroupHeartbeatResponse {
            throttle_time_ms: 0,
            error_code: KafkaErrorCode::None,
            error_message: None,
            member_id: Some(member_id),
            member_epoch: new_epoch,
            heartbeat_interval_ms: KIP848_HEARTBEAT_INTERVAL_MS,
            assignment: wire_assignment,
        }
    }

    /// Monotonic version counter bumped whenever persistent consumer group state
    /// (membership/generation transitions, committed offsets, or group deletions) changes.
    /// Steady-state heartbeats do not bump this counter so idle metadata checkpoints can skip.
    pub fn version(&self) -> u64 {
        self.version.load(Ordering::Relaxed)
    }

    #[inline]
    fn bump_version(&self) {
        self.version.fetch_add(1, Ordering::Relaxed);
    }

    fn generate_member_id(&self, client_id: &str) -> String {
        let id_num = self.next_member_counter.fetch_add(1, Ordering::Relaxed);
        let prefix = if client_id.is_empty() {
            "consumer"
        } else {
            client_id
        };
        format!("{}-{:08}", prefix, id_num)
    }

    /// Synchronous JoinGroup for direct request/unit-test invocation (completes immediately).
    pub fn join_group_sync(
        &self,
        req: &JoinGroupRequest,
        api_version: i16,
        client_id: &str,
        client_host: &str,
    ) -> JoinGroupResponse {
        match self.begin_join_group(req, api_version, client_id, client_host, true) {
            JoinOutcome::Immediate(resp) => resp,
            JoinOutcome::Wait { member_id, .. } => {
                // Synchronous callers never wait; complete immediately if ever reached.
                let mut groups = self.groups.write();
                if let Some(group) = groups.get_mut(&req.group_id) {
                    group.complete_rebalance();
                    self.bump_version();
                    group.build_join_response(&member_id)
                } else {
                    error_join_response(KafkaErrorCode::InvalidGroupId, member_id)
                }
            }
        }
    }

    /// Async JoinGroup for real TCP connections with full multi-member rebalance coordination.
    pub async fn join_group_async(
        &self,
        req: &JoinGroupRequest,
        api_version: i16,
        client_id: &str,
        client_host: &str,
    ) -> JoinGroupResponse {
        let (member_id, mut my_round, mut join_rx, wait_dur) =
            match self.begin_join_group(req, api_version, client_id, client_host, false) {
                JoinOutcome::Immediate(resp) => return resp,
                JoinOutcome::Wait {
                    member_id,
                    round,
                    rx,
                    wait_duration,
                } => (member_id, round, rx, wait_duration),
            };

        let deadline = tokio::time::Instant::now() + wait_dur;
        loop {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                let mut groups = self.groups.write();
                let Some(group) = groups.get_mut(&req.group_id) else {
                    return error_join_response(KafkaErrorCode::InvalidGroupId, member_id);
                };
                if group.state == GroupState::PreparingRebalance
                    && group.rebalance_round == my_round
                {
                    let joined = group.awaiting_join.clone();
                    group.members.retain(|id, _| joined.contains(id));
                    group.complete_rebalance();
                    self.bump_version();
                }
                if !group.members.contains_key(&member_id) {
                    return error_join_response(KafkaErrorCode::UnknownMemberId, member_id);
                }
                return group.build_join_response(&member_id);
            }

            let changed = tokio::time::timeout(remaining, join_rx.changed()).await;
            let mut groups = self.groups.write();
            let Some(group) = groups.get_mut(&req.group_id) else {
                return error_join_response(KafkaErrorCode::InvalidGroupId, member_id);
            };

            if !group.members.contains_key(&member_id) {
                return error_join_response(KafkaErrorCode::UnknownMemberId, member_id);
            }

            if group.state != GroupState::PreparingRebalance && group.completed_round >= my_round {
                return group.build_join_response(&member_id);
            }

            // If a newer rebalance round started while we were waiting, register for it too.
            if group.state == GroupState::PreparingRebalance && group.rebalance_round > my_round {
                my_round = group.rebalance_round;
                group.awaiting_join.insert(member_id.clone());
                if group
                    .members
                    .keys()
                    .all(|id| group.awaiting_join.contains(id))
                {
                    group.complete_rebalance();
                    self.bump_version();
                    return group.build_join_response(&member_id);
                }
                join_rx = group.join_tx.subscribe();
                continue;
            }

            if changed.is_err() {
                // Timeout reached: evict stragglers and complete rebalance for joined members.
                if group.state == GroupState::PreparingRebalance
                    && group.rebalance_round == my_round
                {
                    let joined = group.awaiting_join.clone();
                    group.members.retain(|id, _| joined.contains(id));
                    group.complete_rebalance();
                    self.bump_version();
                }
                return group.build_join_response(&member_id);
            }
        }
    }

    fn begin_join_group(
        &self,
        req: &JoinGroupRequest,
        api_version: i16,
        client_id: &str,
        client_host: &str,
        complete_immediately: bool,
    ) -> JoinOutcome {
        if req.group_id.is_empty() {
            return JoinOutcome::Immediate(error_join_response(
                KafkaErrorCode::InvalidGroupId,
                req.member_id.clone(),
            ));
        }
        if req.protocols.is_empty() {
            return JoinOutcome::Immediate(error_join_response(
                KafkaErrorCode::InconsistentGroupProtocol,
                req.member_id.clone(),
            ));
        }

        // KIP-394 (JoinGroup v4+): require dynamic members to first obtain a broker-assigned
        // member_id before joining the group.
        if api_version >= 4 && req.member_id.is_empty() && req.group_instance_id.is_none() {
            let assigned = self.generate_member_id(client_id);
            return JoinOutcome::Immediate(error_join_response(
                KafkaErrorCode::MemberIdRequired,
                assigned,
            ));
        }

        let offered_protocols: Vec<(String, Vec<u8>)> = req
            .protocols
            .iter()
            .map(|p| (p.name.clone(), p.metadata.to_vec()))
            .collect();

        let mut groups = self.groups.write();
        let group = groups
            .entry(req.group_id.clone())
            .or_insert_with(|| ConsumerGroup::new(&req.group_id));

        group.evict_expired_members();

        // Resolve static member replacement if group_instance_id is provided.
        let mut actual_member_id = if req.member_id.is_empty() {
            if let Some(ref inst_id) = req.group_instance_id {
                group
                    .members
                    .values()
                    .find(|m| m.group_instance_id.as_deref() == Some(inst_id.as_str()))
                    .map(|m| m.member_id.clone())
                    .unwrap_or_else(|| self.generate_member_id(client_id))
            } else {
                self.generate_member_id(client_id)
            }
        } else {
            req.member_id.clone()
        };

        // If a static member reconnects with a new member_id, replace its previous entry.
        if let Some(ref inst_id) = req.group_instance_id {
            let stale_id = group
                .members
                .values()
                .find(|m| {
                    m.group_instance_id.as_deref() == Some(inst_id.as_str())
                        && m.member_id != actual_member_id
                })
                .map(|m| m.member_id.clone());
            if let Some(old_id) = stale_id {
                group.members.remove(&old_id);
                group.awaiting_join.remove(&old_id);
                if group.leader_id.as_deref() == Some(old_id.as_str()) {
                    group.leader_id = Some(actual_member_id.clone());
                }
            }
        }

        if actual_member_id.is_empty() {
            actual_member_id = self.generate_member_id(client_id);
        }

        // Validate protocol type & protocol intersection against other existing members.
        let has_other_members = group
            .members
            .keys()
            .any(|id| id.as_str() != actual_member_id.as_str());
        if has_other_members {
            if !group.protocol_type.is_empty() && group.protocol_type != req.protocol_type {
                return JoinOutcome::Immediate(error_join_response(
                    KafkaErrorCode::InconsistentGroupProtocol,
                    actual_member_id,
                ));
            }
            if !group.supports_protocols(&offered_protocols, Some(&actual_member_id)) {
                return JoinOutcome::Immediate(error_join_response(
                    KafkaErrorCode::InconsistentGroupProtocol,
                    actual_member_id,
                ));
            }
        } else {
            group.protocol_type = req.protocol_type.clone();
        }

        let was_empty = group.members.is_empty();
        let initial_meta = offered_protocols
            .first()
            .map(|(_, m)| m.clone())
            .unwrap_or_default();

        group.members.insert(
            actual_member_id.clone(),
            GroupMember {
                member_id: actual_member_id.clone(),
                group_instance_id: req.group_instance_id.clone(),
                client_id: client_id.to_string(),
                client_host: client_host.to_string(),
                session_timeout_ms: req.session_timeout_ms,
                rebalance_timeout_ms: req.rebalance_timeout_ms,
                last_heartbeat: Instant::now(),
                protocols: offered_protocols,
                protocol_metadata: initial_meta,
                assignment: Vec::new(),
            },
        );

        // Fast path: single member or synchronous mode -> complete immediately with 0 ms delay.
        if complete_immediately || was_empty || group.members.len() == 1 {
            group.rebalance_round += 1;
            group.complete_rebalance();
            self.bump_version();
            return JoinOutcome::Immediate(group.build_join_response(&actual_member_id));
        }

        // Multi-member rebalance coordination.
        if group.state != GroupState::PreparingRebalance {
            group.state = GroupState::PreparingRebalance;
            group.rebalance_round += 1;
            group.awaiting_join.clear();
            // Wake any followers currently waiting in SyncGroup for the previous generation.
            group.sync_tx.send_modify(|v| *v = v.wrapping_add(1));
            self.bump_version();
        }

        group.awaiting_join.insert(actual_member_id.clone());

        if group
            .members
            .keys()
            .all(|id| group.awaiting_join.contains(id))
        {
            group.complete_rebalance();
            self.bump_version();
            return JoinOutcome::Immediate(group.build_join_response(&actual_member_id));
        }

        let max_rebalance_ms = group
            .members
            .values()
            .map(|m| m.rebalance_timeout_ms.max(0) as u64)
            .max()
            .unwrap_or(MAX_REBALANCE_WAIT_MS)
            .clamp(MIN_REBALANCE_WAIT_MS, MAX_REBALANCE_WAIT_MS);

        let rx = group.join_tx.subscribe();
        let round = group.rebalance_round;
        JoinOutcome::Wait {
            member_id: actual_member_id,
            round,
            rx,
            wait_duration: Duration::from_millis(max_rebalance_ms),
        }
    }

    /// Synchronous SyncGroup for direct request/unit-test invocation.
    pub fn sync_group_sync(&self, req: &SyncGroupRequest) -> SyncGroupResponse {
        match self.try_sync_group(req, true) {
            SyncOutcome::Immediate(resp) => resp,
            SyncOutcome::Wait { .. } => SyncGroupResponse {
                throttle_time_ms: 0,
                error_code: KafkaErrorCode::RebalanceInProgress,
                assignment: Bytes::new(),
            },
        }
    }

    /// Async SyncGroup: leader submits assignments and wakes followers; followers wait until Stable.
    pub async fn sync_group_async(&self, req: &SyncGroupRequest) -> SyncGroupResponse {
        let mut sync_rx = match self.try_sync_group(req, false) {
            SyncOutcome::Immediate(resp) => return resp,
            SyncOutcome::Wait { rx } => rx,
        };

        let deadline = tokio::time::Instant::now() + Duration::from_millis(MAX_SYNC_WAIT_MS);
        loop {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                return SyncGroupResponse {
                    throttle_time_ms: 0,
                    error_code: KafkaErrorCode::RebalanceInProgress,
                    assignment: Bytes::new(),
                };
            }

            if tokio::time::timeout(remaining, sync_rx.changed())
                .await
                .is_err()
            {
                return SyncGroupResponse {
                    throttle_time_ms: 0,
                    error_code: KafkaErrorCode::RebalanceInProgress,
                    assignment: Bytes::new(),
                };
            }

            match self.try_sync_group(req, false) {
                SyncOutcome::Immediate(resp) => return resp,
                SyncOutcome::Wait { rx } => sync_rx = rx,
            }
        }
    }

    fn try_sync_group(&self, req: &SyncGroupRequest, immediate_if_waiting: bool) -> SyncOutcome {
        let mut groups = self.groups.write();
        let Some(group) = groups.get_mut(&req.group_id) else {
            return SyncOutcome::Immediate(SyncGroupResponse {
                throttle_time_ms: 0,
                error_code: KafkaErrorCode::InvalidGroupId,
                assignment: Bytes::new(),
            });
        };

        if !group.members.contains_key(&req.member_id) {
            return SyncOutcome::Immediate(SyncGroupResponse {
                throttle_time_ms: 0,
                error_code: KafkaErrorCode::UnknownMemberId,
                assignment: Bytes::new(),
            });
        }

        if group.state == GroupState::PreparingRebalance {
            return SyncOutcome::Immediate(SyncGroupResponse {
                throttle_time_ms: 0,
                error_code: KafkaErrorCode::RebalanceInProgress,
                assignment: Bytes::new(),
            });
        }

        if group.generation_id != req.generation_id {
            return SyncOutcome::Immediate(SyncGroupResponse {
                throttle_time_ms: 0,
                error_code: KafkaErrorCode::IllegalGeneration,
                assignment: Bytes::new(),
            });
        }

        if let Some(m) = group.members.get_mut(&req.member_id) {
            m.last_heartbeat = Instant::now();
        }

        let is_leader = group.leader_id.as_deref() == Some(req.member_id.as_str());
        if is_leader || !req.assignments.is_empty() {
            for a in &req.assignments {
                if let Some(m) = group.members.get_mut(&a.member_id) {
                    m.assignment = a.assignment.to_vec();
                }
            }
            group.state = GroupState::Stable;
            group.sync_tx.send_modify(|v| *v = v.wrapping_add(1));
            self.bump_version();
        } else if group.state == GroupState::CompletingRebalance && !immediate_if_waiting {
            let rx = group.sync_tx.subscribe();
            return SyncOutcome::Wait { rx };
        }

        let assignment = group
            .members
            .get(&req.member_id)
            .map(|m| Bytes::copy_from_slice(&m.assignment))
            .unwrap_or_default();

        SyncOutcome::Immediate(SyncGroupResponse {
            throttle_time_ms: 0,
            error_code: KafkaErrorCode::None,
            assignment,
        })
    }

    /// Legacy helper: Handles JoinGroup requests. Assigns member ID, determines group leader, and transitions state.
    pub fn handle_join_group(
        &self,
        group_id: &str,
        member_id: &str,
        client_id: &str,
        protocol_type: &str,
    ) -> (KafkaErrorCode, i32, String, String) {
        let mut groups = self.groups.write();
        let group = groups
            .entry(group_id.to_string())
            .or_insert_with(|| ConsumerGroup::new(group_id));

        let actual_member_id = if member_id.is_empty() {
            self.generate_member_id(client_id)
        } else {
            member_id.to_string()
        };

        if group.members.is_empty() {
            group.leader_id = Some(actual_member_id.clone());
            group.protocol_type = protocol_type.to_string();
        }

        group.members.insert(
            actual_member_id.clone(),
            GroupMember {
                member_id: actual_member_id.clone(),
                group_instance_id: None,
                client_id: client_id.to_string(),
                client_host: "127.0.0.1".to_string(),
                session_timeout_ms: 30_000,
                rebalance_timeout_ms: 30_000,
                last_heartbeat: Instant::now(),
                protocols: Vec::new(),
                protocol_metadata: Vec::new(),
                assignment: Vec::new(),
            },
        );

        group.generation_id += 1;
        group.state = GroupState::CompletingRebalance;
        self.bump_version();

        let leader_id = group.leader_id.clone().unwrap_or_default();
        let gen_id = group.generation_id;

        (KafkaErrorCode::None, gen_id, actual_member_id, leader_id)
    }

    /// Legacy helper: Handles SyncGroup requests. Distributes partition assignments computed by group leader.
    pub fn handle_sync_group(
        &self,
        group_id: &str,
        generation_id: i32,
        member_id: &str,
        assignments: HashMap<String, Vec<u8>>,
    ) -> (KafkaErrorCode, Vec<u8>) {
        let mut groups = self.groups.write();
        let group = match groups.get_mut(group_id) {
            Some(g) => g,
            None => return (KafkaErrorCode::InvalidGroupId, Vec::new()),
        };

        if group.generation_id != generation_id {
            return (KafkaErrorCode::IllegalGeneration, Vec::new());
        }

        if !assignments.is_empty() {
            for (m_id, assign) in assignments {
                if let Some(m) = group.members.get_mut(&m_id) {
                    m.assignment = assign;
                }
            }
            group.state = GroupState::Stable;
            group.sync_tx.send_modify(|v| *v = v.wrapping_add(1));
            self.bump_version();
        }

        let member_assign = group
            .members
            .get(member_id)
            .map(|m| m.assignment.clone())
            .unwrap_or_default();

        (KafkaErrorCode::None, member_assign)
    }

    /// Handles Heartbeat requests.
    pub fn handle_heartbeat(
        &self,
        group_id: &str,
        generation_id: i32,
        member_id: &str,
    ) -> KafkaErrorCode {
        let mut groups = self.groups.write();
        let group = match groups.get_mut(group_id) {
            Some(g) => g,
            None => return KafkaErrorCode::InvalidGroupId,
        };

        if group.state == GroupState::PreparingRebalance {
            if group.members.contains_key(member_id) {
                return KafkaErrorCode::RebalanceInProgress;
            }
            return KafkaErrorCode::UnknownMemberId;
        }

        if group.generation_id != generation_id {
            return KafkaErrorCode::IllegalGeneration;
        }

        let Some(member) = group.members.get_mut(member_id) else {
            return KafkaErrorCode::UnknownMemberId;
        };

        member.last_heartbeat = Instant::now();
        KafkaErrorCode::None
    }

    /// Handles LeaveGroup requests for a single member (v0..=v2).
    pub fn handle_leave_group(&self, group_id: &str, member_id: &str) -> KafkaErrorCode {
        let mut groups = self.groups.write();
        let Some(group) = groups.get_mut(group_id) else {
            return KafkaErrorCode::InvalidGroupId;
        };
        if Self::remove_member_locked(group, member_id) {
            self.bump_version();
        }
        KafkaErrorCode::None
    }

    /// Handles batched LeaveGroup requests (v3+).
    pub fn handle_leave_group_members(
        &self,
        group_id: &str,
        members: &[LeaveGroupMember],
    ) -> (KafkaErrorCode, Vec<LeaveGroupMemberResponse>) {
        let mut groups = self.groups.write();
        let Some(group) = groups.get_mut(group_id) else {
            let responses = members
                .iter()
                .map(|m| LeaveGroupMemberResponse {
                    member_id: m.member_id.clone(),
                    group_instance_id: m.group_instance_id.clone(),
                    error_code: KafkaErrorCode::InvalidGroupId,
                })
                .collect();
            return (KafkaErrorCode::InvalidGroupId, responses);
        };

        let mut responses = Vec::with_capacity(members.len());
        for m in members {
            let target_id = if !m.member_id.is_empty() && group.members.contains_key(&m.member_id) {
                Some(m.member_id.clone())
            } else if let Some(ref inst) = m.group_instance_id {
                group
                    .members
                    .values()
                    .find(|gm| gm.group_instance_id.as_deref() == Some(inst.as_str()))
                    .map(|gm| gm.member_id.clone())
            } else {
                None
            };

            let err = if let Some(id) = target_id {
                if Self::remove_member_locked(group, &id) {
                    self.bump_version();
                }
                KafkaErrorCode::None
            } else {
                KafkaErrorCode::UnknownMemberId
            };

            responses.push(LeaveGroupMemberResponse {
                member_id: m.member_id.clone(),
                group_instance_id: m.group_instance_id.clone(),
                error_code: err,
            });
        }

        (KafkaErrorCode::None, responses)
    }

    fn remove_member_locked(group: &mut ConsumerGroup, member_id: &str) -> bool {
        let existed = group.members.remove(member_id).is_some();
        group.awaiting_join.remove(member_id);

        if group.members.is_empty() {
            group.state = GroupState::Empty;
            group.leader_id = None;
            group.protocol_name = None;
            group.awaiting_join.clear();
            group.join_tx.send_modify(|v| *v = v.wrapping_add(1));
            group.sync_tx.send_modify(|v| *v = v.wrapping_add(1));
            return existed;
        }

        if group.leader_id.as_deref() == Some(member_id) {
            group.leader_id = group.members.keys().min().cloned();
        }

        if existed {
            if group.state == GroupState::PreparingRebalance {
                if !group.awaiting_join.is_empty()
                    && group
                        .members
                        .keys()
                        .all(|id| group.awaiting_join.contains(id))
                {
                    group.complete_rebalance();
                }
            } else {
                group.state = GroupState::PreparingRebalance;
                group.rebalance_round += 1;
                group.awaiting_join.clear();
                group.sync_tx.send_modify(|v| *v = v.wrapping_add(1));
            }
        }
        existed
    }

    /// Commits consumer offset for a topic partition.
    pub fn commit_offset(&self, group_id: &str, tp: TopicPartition, offset: i64) {
        {
            let mut k_groups = self.kip848_groups.write();
            if let Some(kg) = k_groups.get_mut(group_id) {
                let changed = kg.offsets.insert(tp, offset) != Some(offset);
                if changed {
                    self.bump_version();
                }
                return;
            }
        }
        let mut groups = self.groups.write();
        let existed = groups.contains_key(group_id);
        let group = groups
            .entry(group_id.to_string())
            .or_insert_with(|| ConsumerGroup::new(group_id));
        let changed = group.offsets.insert(tp, offset) != Some(offset);
        if !existed || changed {
            self.bump_version();
        }
    }

    /// Retrieves committed consumer offset for a topic partition.
    pub fn fetch_offset(&self, group_id: &str, tp: &TopicPartition) -> Option<i64> {
        {
            let k_groups = self.kip848_groups.read();
            if let Some(kg) = k_groups.get(group_id) {
                return kg.offsets.get(tp).copied();
            }
        }
        let groups = self.groups.read();
        groups
            .get(group_id)
            .and_then(|g| g.offsets.get(tp).copied())
    }

    /// Retrieves all committed offsets for a group, grouped by topic name.
    pub fn fetch_all_offsets(&self, group_id: &str) -> Vec<(String, Vec<(i32, i64)>)> {
        let mut by_topic: BTreeMap<String, Vec<(i32, i64)>> = BTreeMap::new();
        {
            let k_groups = self.kip848_groups.read();
            if let Some(kg) = k_groups.get(group_id) {
                for (tp, &offset) in &kg.offsets {
                    by_topic
                        .entry(tp.topic.clone())
                        .or_default()
                        .push((tp.partition, offset));
                }
                for parts in by_topic.values_mut() {
                    parts.sort_by_key(|(p, _)| *p);
                }
                return by_topic.into_iter().collect();
            }
        }
        let groups = self.groups.read();
        let Some(group) = groups.get(group_id) else {
            return Vec::new();
        };
        for (tp, &offset) in &group.offsets {
            by_topic
                .entry(tp.topic.clone())
                .or_default()
                .push((tp.partition, offset));
        }
        for parts in by_topic.values_mut() {
            parts.sort_by_key(|(p, _)| *p);
        }
        by_topic.into_iter().collect()
    }

    pub fn reset(&self) {
        let mut groups = self.groups.write();
        let mut k_groups = self.kip848_groups.write();
        if !groups.is_empty() || !k_groups.is_empty() {
            groups.clear();
            k_groups.clear();
            self.bump_version();
        }
    }

    /// Evicts in-memory Classic & KIP-848 consumer group state (including cached offsets)
    /// for any `group_id` for which `is_owned(group_id)` returns `false`.
    /// Prevents stale offset resurrection when group coordination moves A -> B -> A.
    pub fn evict_groups_not_owned_by<F: Fn(&str) -> bool>(&self, is_owned: F) -> usize {
        let mut evicted = 0usize;
        {
            let mut groups = self.groups.write();
            let before = groups.len();
            groups.retain(|gid, _| is_owned(gid));
            evicted += before.saturating_sub(groups.len());
        }
        {
            let mut k_groups = self.kip848_groups.write();
            let before = k_groups.len();
            k_groups.retain(|gid, _| is_owned(gid));
            evicted += before.saturating_sub(k_groups.len());
        }
        evicted
    }

    pub fn group_count(&self) -> usize {
        self.groups.read().len() + self.kip848_groups.read().len()
    }

    pub fn dump_group_snapshots(&self) -> Vec<crate::state::ConsumerGroupSnapshot> {
        let groups = self.groups.read();
        let k_groups = self.kip848_groups.read();
        let mut snapshots = Vec::with_capacity(groups.len() + k_groups.len());
        for (gid, g) in groups.iter() {
            if k_groups.contains_key(gid) {
                continue;
            }
            let mut offsets = HashMap::new();
            for (tp, off) in &g.offsets {
                offsets.insert(format!("{}:{}", tp.topic, tp.partition), *off);
            }
            snapshots.push(crate::state::ConsumerGroupSnapshot {
                group_id: gid.clone(),
                state: format!("{:?}", g.state),
                generation_id: g.generation_id,
                leader_id: g.leader_id.clone(),
                offsets,
            });
        }
        for (gid, kg) in k_groups.iter() {
            let mut offsets = HashMap::new();
            for (tp, off) in &kg.offsets {
                offsets.insert(format!("{}:{}", tp.topic, tp.partition), *off);
            }
            snapshots.push(crate::state::ConsumerGroupSnapshot {
                group_id: gid.clone(),
                state: kg.state_str().to_string(),
                generation_id: kg.group_epoch,
                leader_id: None,
                offsets,
            });
        }
        snapshots
    }

    /// Lists all active consumer groups and their protocol types.
    pub fn list_groups(&self) -> Vec<(String, String)> {
        let groups = self.groups.read();
        let k_groups = self.kip848_groups.read();
        let mut list = Vec::with_capacity(groups.len() + k_groups.len());
        for (gid, g) in groups.iter() {
            if !k_groups.contains_key(gid) {
                list.push((gid.clone(), g.protocol_type.clone()));
            }
        }
        for gid in k_groups.keys() {
            list.push((gid.clone(), "consumer".to_string()));
        }
        list
    }

    /// Describes metadata, state, and members for the requested groups.
    pub fn describe_groups(&self, group_ids: &[String]) -> Vec<DescribedGroup> {
        let groups = self.groups.read();
        let k_groups = self.kip848_groups.read();
        let mut result = Vec::with_capacity(group_ids.len());

        for gid in group_ids {
            if let Some(kg) = k_groups.get(gid) {
                let members = kg
                    .members
                    .values()
                    .map(|m| DescribedGroupMember {
                        member_id: m.member_id.clone(),
                        client_id: m.client_id.clone(),
                        client_host: m.client_host.clone(),
                        member_metadata: Bytes::new(),
                        member_assignment: Bytes::new(),
                    })
                    .collect();
                result.push(DescribedGroup {
                    error_code: KafkaErrorCode::None,
                    group_id: gid.clone(),
                    group_state: kg.state_str().to_string(),
                    protocol_type: "consumer".to_string(),
                    protocol_data: kg.assignor_name.clone(),
                    members,
                });
            } else if let Some(g) = groups.get(gid) {
                let state_str = match g.state {
                    GroupState::Empty => "Empty",
                    GroupState::PreparingRebalance => "PreparingRebalance",
                    GroupState::CompletingRebalance => "CompletingRebalance",
                    GroupState::Stable => "Stable",
                    GroupState::Dead => "Dead",
                };
                let members = g
                    .members
                    .values()
                    .map(|m| DescribedGroupMember {
                        member_id: m.member_id.clone(),
                        client_id: m.client_id.clone(),
                        client_host: m.client_host.clone(),
                        member_metadata: Bytes::copy_from_slice(&m.protocol_metadata),
                        member_assignment: Bytes::copy_from_slice(&m.assignment),
                    })
                    .collect();

                result.push(DescribedGroup {
                    error_code: KafkaErrorCode::None,
                    group_id: gid.clone(),
                    group_state: state_str.to_string(),
                    protocol_type: g.protocol_type.clone(),
                    protocol_data: g.protocol_name.clone().unwrap_or_default(),
                    members,
                });
            } else {
                result.push(DescribedGroup {
                    error_code: KafkaErrorCode::None,
                    group_id: gid.clone(),
                    group_state: "Dead".to_string(),
                    protocol_type: String::new(),
                    protocol_data: String::new(),
                    members: Vec::new(),
                });
            }
        }
        result
    }

    /// Deletes consumer groups. Only groups in Empty or Dead state can be deleted.
    pub fn delete_groups(&self, group_ids: &[String]) -> Vec<(String, KafkaErrorCode)> {
        let mut groups = self.groups.write();
        let mut k_groups = self.kip848_groups.write();
        let mut results = Vec::with_capacity(group_ids.len());

        for gid in group_ids {
            if let Some(kg) = k_groups.get(gid) {
                if !kg.members.is_empty() {
                    results.push((gid.clone(), KafkaErrorCode::NonEmptyGroup));
                } else {
                    k_groups.remove(gid);
                    self.bump_version();
                    results.push((gid.clone(), KafkaErrorCode::None));
                }
                continue;
            }
            match groups.get(gid) {
                None => {
                    results.push((gid.clone(), KafkaErrorCode::GroupIdNotFound));
                }
                Some(group) => {
                    if !group.members.is_empty()
                        && group.state != GroupState::Empty
                        && group.state != GroupState::Dead
                    {
                        results.push((gid.clone(), KafkaErrorCode::NonEmptyGroup));
                    } else {
                        groups.remove(gid);
                        self.bump_version();
                        results.push((gid.clone(), KafkaErrorCode::None));
                    }
                }
            }
        }
        results
    }
}

enum JoinOutcome {
    Immediate(JoinGroupResponse),
    Wait {
        member_id: String,
        round: u64,
        rx: watch::Receiver<u64>,
        wait_duration: Duration,
    },
}

enum SyncOutcome {
    Immediate(SyncGroupResponse),
    Wait { rx: watch::Receiver<u64> },
}

#[cfg(test)]
mod tests {
    use super::*;
    use oxidemq_protocol::{JoinGroupRequestProtocol, SyncGroupRequestAssignment};

    #[test]
    fn test_coordinator_lifecycle() {
        let coord = GroupCoordinator::new();

        // 1. JoinGroup
        let (err, gen, member_id, leader_id) =
            coord.handle_join_group("analytics-group", "", "client-1", "consumer");
        assert_eq!(err, KafkaErrorCode::None);
        assert_eq!(gen, 1);
        assert_eq!(member_id, leader_id);

        // 2. SyncGroup with assignment
        let mut assignments = HashMap::new();
        assignments.insert(member_id.clone(), vec![0x10, 0x20]);
        let (s_err, assign) =
            coord.handle_sync_group("analytics-group", gen, &member_id, assignments);
        assert_eq!(s_err, KafkaErrorCode::None);
        assert_eq!(assign, vec![0x10, 0x20]);

        // 3. Heartbeat
        let hb_err = coord.handle_heartbeat("analytics-group", gen, &member_id);
        assert_eq!(hb_err, KafkaErrorCode::None);

        // 4. Commit & Fetch offset
        let tp = TopicPartition::new("events", 0);
        coord.commit_offset("analytics-group", tp.clone(), 150);
        assert_eq!(coord.fetch_offset("analytics-group", &tp), Some(150));

        // 5. Leave group
        let leave_err = coord.handle_leave_group("analytics-group", &member_id);
        assert_eq!(leave_err, KafkaErrorCode::None);

        // Error code checks
        assert_eq!(
            coord.handle_heartbeat("unknown-group", gen, &member_id),
            KafkaErrorCode::InvalidGroupId
        );
        assert_eq!(
            coord.handle_heartbeat("analytics-group", 999, &member_id),
            KafkaErrorCode::IllegalGeneration
        );
        assert_eq!(
            coord.handle_heartbeat("analytics-group", gen, "non-member"),
            KafkaErrorCode::UnknownMemberId
        );
        assert_eq!(
            coord.handle_leave_group("unknown-group", &member_id),
            KafkaErrorCode::InvalidGroupId
        );
        let (sync_err, _) =
            coord.handle_sync_group("unknown-group", gen, &member_id, HashMap::new());
        assert_eq!(sync_err, KafkaErrorCode::InvalidGroupId);
        assert_eq!(coord.fetch_offset("unknown-group", &tp), None);

        // Group snapshots and count
        assert_eq!(coord.group_count(), 1);
        let snaps = coord.dump_group_snapshots();
        assert_eq!(snaps.len(), 1);
        assert_eq!(snaps[0].group_id, "analytics-group");

        coord.reset();
        assert_eq!(coord.group_count(), 0);
    }

    #[test]
    fn test_groups_admin_coordinator() {
        let coord = GroupCoordinator::new();

        // Initially no groups
        assert_eq!(coord.list_groups().len(), 0);

        // Describe non-existent group returns Dead
        let desc_non = coord.describe_groups(&["ghost-group".to_string()]);
        assert_eq!(desc_non.len(), 1);
        assert_eq!(desc_non[0].group_id, "ghost-group");
        assert_eq!(desc_non[0].group_state, "Dead");
        assert_eq!(desc_non[0].members.len(), 0);

        // Join group
        let (_, gen, member_id, _) =
            coord.handle_join_group("admin-test-group", "", "client-x", "consumer");
        let mut assignments = HashMap::new();
        assignments.insert(member_id.clone(), vec![1, 2, 3]);
        let _ = coord.handle_sync_group("admin-test-group", gen, &member_id, assignments);

        // List groups contains admin-test-group
        let list = coord.list_groups();
        assert_eq!(list.len(), 1);
        assert_eq!(list[0].0, "admin-test-group");
        assert_eq!(list[0].1, "consumer");

        // Describe groups
        let desc = coord.describe_groups(&["admin-test-group".to_string()]);
        assert_eq!(desc.len(), 1);
        assert_eq!(desc[0].group_id, "admin-test-group");
        assert_eq!(desc[0].group_state, "Stable");
        assert_eq!(desc[0].members.len(), 1);
        assert_eq!(desc[0].members[0].member_id, member_id);
        assert_eq!(desc[0].members[0].member_assignment, vec![1, 2, 3]);

        // Attempt delete while group has active members -> NonEmptyGroup
        let del_res = coord.delete_groups(&["admin-test-group".to_string()]);
        assert_eq!(del_res.len(), 1);
        assert_eq!(del_res[0].1, KafkaErrorCode::NonEmptyGroup);

        // Member leaves group -> becomes Empty
        let _ = coord.handle_leave_group("admin-test-group", &member_id);
        let desc_empty = coord.describe_groups(&["admin-test-group".to_string()]);
        assert_eq!(desc_empty[0].group_state, "Empty");

        // Delete empty group -> None (success)
        let del_res2 = coord.delete_groups(&["admin-test-group".to_string()]);
        assert_eq!(del_res2.len(), 1);
        assert_eq!(del_res2[0].1, KafkaErrorCode::None);

        // Subsequent delete -> GroupIdNotFound
        let del_res3 = coord.delete_groups(&["admin-test-group".to_string()]);
        assert_eq!(del_res3.len(), 1);
        assert_eq!(del_res3[0].1, KafkaErrorCode::GroupIdNotFound);
    }

    #[tokio::test]
    async fn test_multi_member_rebalance_and_sync_barrier() {
        let coord = Arc::new(GroupCoordinator::new());

        let make_join = |member_id: &str, meta: &'static [u8]| JoinGroupRequest {
            group_id: "rebal-group".into(),
            session_timeout_ms: 10_000,
            rebalance_timeout_ms: 5_000,
            member_id: member_id.into(),
            group_instance_id: None,
            protocol_type: "consumer".into(),
            protocols: vec![
                JoinGroupRequestProtocol {
                    name: "range".into(),
                    metadata: Bytes::from_static(meta),
                },
                JoinGroupRequestProtocol {
                    name: "cooperative-sticky".into(),
                    metadata: Bytes::from_static(meta),
                },
            ],
        };

        // 1. Member A gets MEMBER_ID_REQUIRED on v5 with empty member_id.
        let r0 = coord
            .join_group_async(&make_join("", b"metaA"), 5, "client-a", "127.0.0.1")
            .await;
        assert_eq!(r0.error_code, KafkaErrorCode::MemberIdRequired);
        assert!(!r0.member_id.is_empty());
        let id_a = r0.member_id;

        // 2. Member A rejoins with assigned member_id -> completes immediately as leader (gen 1).
        let r1 = coord
            .join_group_async(&make_join(&id_a, b"metaA"), 5, "client-a", "127.0.0.1")
            .await;
        assert_eq!(r1.error_code, KafkaErrorCode::None);
        assert_eq!(r1.generation_id, 1);
        assert_eq!(r1.leader, id_a);
        assert_eq!(r1.members.len(), 1);

        // Member A syncs gen 1.
        let s1 = coord
            .sync_group_async(&SyncGroupRequest {
                group_id: "rebal-group".into(),
                generation_id: 1,
                member_id: id_a.clone(),
                group_instance_id: None,
                assignments: vec![SyncGroupRequestAssignment {
                    member_id: id_a.clone(),
                    assignment: Bytes::from_static(b"p0-p1-p2-p3"),
                }],
            })
            .await;
        assert_eq!(s1.error_code, KafkaErrorCode::None);
        assert_eq!(s1.assignment, Bytes::from_static(b"p0-p1-p2-p3"));

        // 3. Member B requests a member_id, then initiates JoinGroup (triggers rebalance).
        let rb0 = coord
            .join_group_async(&make_join("", b"metaB"), 5, "client-b", "127.0.0.1")
            .await;
        assert_eq!(rb0.error_code, KafkaErrorCode::MemberIdRequired);
        let id_b = rb0.member_id;

        let coord_b = coord.clone();
        let req_b = make_join(&id_b, b"metaB");
        let join_b_task = tokio::spawn(async move {
            coord_b
                .join_group_async(&req_b, 5, "client-b", "127.0.0.1")
                .await
        });

        // Wait briefly until B transitions group to PreparingRebalance.
        tokio::time::sleep(Duration::from_millis(20)).await;

        // Member A heartbeats -> immediately told RebalanceInProgress!
        assert_eq!(
            coord.handle_heartbeat("rebal-group", 1, &id_a),
            KafkaErrorCode::RebalanceInProgress
        );

        // Member A rejoins -> both A and B complete together in gen 2!
        let ra2 = coord
            .join_group_async(&make_join(&id_a, b"metaA"), 5, "client-a", "127.0.0.1")
            .await;
        let rb2 = join_b_task.await.unwrap();

        assert_eq!(ra2.error_code, KafkaErrorCode::None);
        assert_eq!(rb2.error_code, KafkaErrorCode::None);
        assert_eq!(ra2.generation_id, 2);
        assert_eq!(rb2.generation_id, 2);
        assert_eq!(ra2.leader, id_a);
        assert_eq!(rb2.leader, id_a);
        assert_eq!(ra2.members.len(), 2); // Leader receives full member list
        assert_eq!(rb2.members.len(), 0); // Follower receives empty member list

        // 4. Follower B calls SyncGroup BEFORE Leader A -> waits on sync barrier until A syncs!
        let coord_b2 = coord.clone();
        let id_b_clone = id_b.clone();
        let sync_b_task = tokio::spawn(async move {
            coord_b2
                .sync_group_async(&SyncGroupRequest {
                    group_id: "rebal-group".into(),
                    generation_id: 2,
                    member_id: id_b_clone,
                    group_instance_id: None,
                    assignments: Vec::new(),
                })
                .await
        });

        tokio::time::sleep(Duration::from_millis(20)).await;

        // Leader A submits assignments for both A and B.
        let sa2 = coord
            .sync_group_async(&SyncGroupRequest {
                group_id: "rebal-group".into(),
                generation_id: 2,
                member_id: id_a.clone(),
                group_instance_id: None,
                assignments: vec![
                    SyncGroupRequestAssignment {
                        member_id: id_a.clone(),
                        assignment: Bytes::from_static(b"p0-p1"),
                    },
                    SyncGroupRequestAssignment {
                        member_id: id_b.clone(),
                        assignment: Bytes::from_static(b"p2-p3"),
                    },
                ],
            })
            .await;
        let sb2 = sync_b_task.await.unwrap();

        assert_eq!(sa2.error_code, KafkaErrorCode::None);
        assert_eq!(sb2.error_code, KafkaErrorCode::None);
        assert_eq!(sa2.assignment, Bytes::from_static(b"p0-p1"));
        assert_eq!(sb2.assignment, Bytes::from_static(b"p2-p3"));

        // 5. Both heartbeats succeed in gen 2!
        assert_eq!(
            coord.handle_heartbeat("rebal-group", 2, &id_a),
            KafkaErrorCode::None
        );
        assert_eq!(
            coord.handle_heartbeat("rebal-group", 2, &id_b),
            KafkaErrorCode::None
        );
    }

    #[test]
    fn test_coordinator_version_tracking() {
        let coord = GroupCoordinator::new();
        assert_eq!(coord.version(), 0);

        let (err, gen, member_id, _) = coord.handle_join_group("ver-group", "", "cli", "consumer");
        assert_eq!(err, KafkaErrorCode::None);
        let v_after_join = coord.version();
        assert!(v_after_join > 0);

        // Heartbeats must not bump persistent version (prevents idle S3 checkpoint churn)
        assert_eq!(
            coord.handle_heartbeat("ver-group", gen, &member_id),
            KafkaErrorCode::None
        );
        assert_eq!(coord.version(), v_after_join);

        // Committing a new offset bumps version; repeating the same offset does not
        let tp = TopicPartition::new("orders", 0);
        coord.commit_offset("ver-group", tp.clone(), 42);
        let v_after_commit = coord.version();
        assert_eq!(v_after_commit, v_after_join + 1);

        coord.commit_offset("ver-group", tp.clone(), 42);
        assert_eq!(coord.version(), v_after_commit);

        coord.commit_offset("ver-group", tp, 43);
        let v_after_advance = coord.version();
        assert_eq!(v_after_advance, v_after_commit + 1);

        // Leaving and deleting the group bumps version
        assert_eq!(
            coord.handle_leave_group("ver-group", &member_id),
            KafkaErrorCode::None
        );
        let v_after_leave = coord.version();
        assert_eq!(v_after_leave, v_after_advance + 1);

        let del = coord.delete_groups(&["ver-group".to_string()]);
        assert_eq!(del[0].1, KafkaErrorCode::None);
        assert_eq!(coord.version(), v_after_leave + 1);
    }
}
