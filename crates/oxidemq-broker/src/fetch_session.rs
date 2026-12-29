//! KIP-227 Incremental Fetch Session Cache (`Fetch` v7–v11).
//!
//! Tracks per-session subscribed partitions and last-reported watermarks so
//! consumers only send partition deltas on subsequent `Fetch` requests and the
//! broker omits unchanged empty partitions from incremental `FetchResponse`s.

use oxidemq_protocol::{FetchPartition, FetchRequest, FetchTopic, KafkaErrorCode};
use parking_lot::RwLock;
use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicI32, Ordering};
use std::time::{Duration, Instant};

const MAX_FETCH_SESSIONS: usize = 1024;
const SESSION_IDLE_TTL: Duration = Duration::from_secs(120);

#[derive(Debug, Clone)]
struct CachedPartitionState {
    fetch_offset: i64,
    partition_max_bytes: i32,
    last_hwm: i64,
    last_lso: i64,
    last_log_start: i64,
    last_error: KafkaErrorCode,
    has_reported: bool,
}

#[derive(Debug)]
struct FetchSession {
    expected_epoch: i32,
    last_used: Instant,
    partitions: BTreeMap<(String, i32), CachedPartitionState>,
}

/// Outcome of resolving a `FetchRequest` against the KIP-227 session cache.
#[derive(Debug)]
pub enum PreparedFetchSession {
    /// Session lookup or epoch validation failed; respond immediately with this top-level error.
    Error(KafkaErrorCode),
    /// Execute fetch across `topics` and return `session_id` in the response.
    Execute {
        session_id: i32,
        is_incremental: bool,
        topics: Vec<FetchTopic>,
    },
}

/// Result metadata for a single fetched partition used to update session state
/// and decide whether to include it in an incremental `FetchResponse`.
#[derive(Debug, Clone, Copy)]
pub struct FetchPartitionOutcome {
    pub has_records: bool,
    pub high_watermark: i64,
    pub last_stable_offset: i64,
    pub log_start_offset: i64,
    pub error_code: KafkaErrorCode,
}

/// Thread-safe cache of active KIP-227 incremental Fetch sessions.
#[derive(Debug)]
pub struct FetchSessionCache {
    sessions: RwLock<HashMap<i32, FetchSession>>,
    next_id: AtomicI32,
}

impl Default for FetchSessionCache {
    fn default() -> Self {
        Self::new()
    }
}

impl FetchSessionCache {
    pub fn new() -> Self {
        Self {
            sessions: RwLock::new(HashMap::new()),
            next_id: AtomicI32::new(1),
        }
    }

    fn allocate_session_id(&self) -> i32 {
        loop {
            let id = self.next_id.fetch_add(1, Ordering::Relaxed);
            if id > 0 {
                return id;
            }
            // Wrap safely past non-positive values without ever returning 0.
            let _ = self.next_id.compare_exchange(
                id.wrapping_add(1),
                1,
                Ordering::Relaxed,
                Ordering::Relaxed,
            );
        }
    }

    pub fn active_session_count(&self) -> usize {
        self.sessions.read().len()
    }

    /// Resolves a `FetchRequest` into its effective partition list and session metadata.
    pub fn prepare(&self, api_version: i16, req: &FetchRequest) -> PreparedFetchSession {
        // Fetch v0..=v6 are stateless / sessionless.
        if api_version < 7 {
            return PreparedFetchSession::Execute {
                session_id: 0,
                is_incremental: false,
                topics: req.topics.clone(),
            };
        }

        let now = Instant::now();

        // Session epoch < 0: sessionless request; if session_id != 0, close that session.
        if req.session_epoch < 0 {
            if req.session_id != 0 {
                self.sessions.write().remove(&req.session_id);
            }
            return PreparedFetchSession::Execute {
                session_id: 0,
                is_incremental: false,
                topics: req.topics.clone(),
            };
        }

        // Session epoch == 0: Full Fetch Request (replaces any prior session_id and opens a new session).
        if req.session_epoch == 0 {
            let mut guard = self.sessions.write();
            if req.session_id != 0 {
                guard.remove(&req.session_id);
            }

            if req.topics.is_empty() {
                return PreparedFetchSession::Execute {
                    session_id: 0,
                    is_incremental: false,
                    topics: Vec::new(),
                };
            }

            // Evict expired sessions and enforce capacity cap.
            if guard.len() >= MAX_FETCH_SESSIONS {
                guard.retain(|_, s| now.saturating_duration_since(s.last_used) < SESSION_IDLE_TTL);
                if guard.len() >= MAX_FETCH_SESSIONS {
                    if let Some((&oldest_id, _)) = guard.iter().min_by_key(|(_, s)| s.last_used) {
                        guard.remove(&oldest_id);
                    }
                }
            }

            let mut partitions = BTreeMap::new();
            for t in &req.topics {
                for p in &t.partitions {
                    partitions.insert(
                        (t.topic.clone(), p.partition),
                        CachedPartitionState {
                            fetch_offset: p.fetch_offset,
                            partition_max_bytes: p.partition_max_bytes,
                            last_hwm: -1,
                            last_lso: -1,
                            last_log_start: -1,
                            last_error: KafkaErrorCode::None,
                            has_reported: false,
                        },
                    );
                }
            }

            let session_id = self.allocate_session_id();
            guard.insert(
                session_id,
                FetchSession {
                    expected_epoch: 1,
                    last_used: now,
                    partitions,
                },
            );

            return PreparedFetchSession::Execute {
                session_id,
                is_incremental: false,
                topics: req.topics.clone(),
            };
        }

        // Session epoch > 0: Incremental Fetch Request.
        let mut guard = self.sessions.write();
        let Some(session) = guard.get_mut(&req.session_id) else {
            return PreparedFetchSession::Error(KafkaErrorCode::FetchSessionIdNotFound);
        };

        if session.expected_epoch != req.session_epoch {
            return PreparedFetchSession::Error(KafkaErrorCode::InvalidFetchSessionEpoch);
        }

        session.expected_epoch = if req.session_epoch == i32::MAX {
            1
        } else {
            req.session_epoch + 1
        };
        session.last_used = now;

        // 1. Apply forgotten partitions.
        for ft in &req.forgotten_topics_data {
            for &p in &ft.partitions {
                session.partitions.remove(&(ft.topic.clone(), p));
            }
        }

        // 2. Apply updated / added partitions from request delta.
        for t in &req.topics {
            for p in &t.partitions {
                match session.partitions.get_mut(&(t.topic.clone(), p.partition)) {
                    Some(existing) => {
                        existing.fetch_offset = p.fetch_offset;
                        existing.partition_max_bytes = p.partition_max_bytes;
                    }
                    None => {
                        session.partitions.insert(
                            (t.topic.clone(), p.partition),
                            CachedPartitionState {
                                fetch_offset: p.fetch_offset,
                                partition_max_bytes: p.partition_max_bytes,
                                last_hwm: -1,
                                last_lso: -1,
                                last_log_start: -1,
                                last_error: KafkaErrorCode::None,
                                has_reported: false,
                            },
                        );
                    }
                }
            }
        }

        // 3. Expand full effective topic/partition set for execution.
        let mut topics: Vec<FetchTopic> = Vec::new();
        for ((topic, partition), state) in &session.partitions {
            let fp = FetchPartition {
                partition: *partition,
                fetch_offset: state.fetch_offset,
                partition_max_bytes: state.partition_max_bytes,
            };
            if let Some(last) = topics.last_mut().filter(|t| t.topic == *topic) {
                last.partitions.push(fp);
            } else {
                topics.push(FetchTopic {
                    topic: topic.clone(),
                    partitions: vec![fp],
                });
            }
        }

        PreparedFetchSession::Execute {
            session_id: req.session_id,
            is_incremental: true,
            topics,
        }
    }

    /// Updates cached partition metadata after a Fetch completes and returns a boolean
    /// mask indicating which partitions should be included in the wire `FetchResponse`.
    ///
    /// For full fetches (`is_incremental == false`), every partition is included.
    /// For incremental fetches (`is_incremental == true`), unchanged empty partitions are
    /// omitted per KIP-227.
    pub fn record_and_filter(
        &self,
        session_id: i32,
        is_incremental: bool,
        outcomes: &[(&str, i32, FetchPartitionOutcome)],
    ) -> Vec<bool> {
        if session_id <= 0 {
            return vec![true; outcomes.len()];
        }

        let mut guard = self.sessions.write();
        let Some(session) = guard.get_mut(&session_id) else {
            return vec![true; outcomes.len()];
        };

        let mut include = Vec::with_capacity(outcomes.len());
        for &(topic, partition, outcome) in outcomes {
            let should_emit = match session.partitions.get_mut(&(topic.to_string(), partition)) {
                Some(entry) => {
                    let changed = !entry.has_reported
                        || outcome.has_records
                        || outcome.error_code != KafkaErrorCode::None
                        || outcome.error_code != entry.last_error
                        || outcome.high_watermark != entry.last_hwm
                        || outcome.last_stable_offset != entry.last_lso
                        || outcome.log_start_offset != entry.last_log_start;

                    entry.last_hwm = outcome.high_watermark;
                    entry.last_lso = outcome.last_stable_offset;
                    entry.last_log_start = outcome.log_start_offset;
                    entry.last_error = outcome.error_code;
                    entry.has_reported = true;

                    !is_incremental || changed
                }
                None => true,
            };
            include.push(should_emit);
        }
        include
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use oxidemq_protocol::ForgottenTopic;

    #[test]
    fn test_fetch_session_lifecycle_and_delta_filtering() {
        let cache = FetchSessionCache::new();

        // 1. Full fetch (epoch=0) opens a session with 2 partitions
        let full_req = FetchRequest {
            max_wait_ms: 100,
            min_bytes: 1,
            max_bytes: 1024 * 1024,
            isolation_level: 0,
            session_id: 0,
            session_epoch: 0,
            topics: vec![FetchTopic {
                topic: "orders".into(),
                partitions: vec![
                    FetchPartition {
                        partition: 0,
                        fetch_offset: 0,
                        partition_max_bytes: 65536,
                    },
                    FetchPartition {
                        partition: 1,
                        fetch_offset: 0,
                        partition_max_bytes: 65536,
                    },
                ],
            }],
            forgotten_topics_data: vec![],
            rack_id: String::new(),
        };

        let (sid, is_inc, topics) = match cache.prepare(11, &full_req) {
            PreparedFetchSession::Execute {
                session_id,
                is_incremental,
                topics,
            } => (session_id, is_incremental, topics),
            PreparedFetchSession::Error(e) => panic!("unexpected error: {:?}", e),
        };
        assert!(sid > 0);
        assert!(!is_inc);
        assert_eq!(topics[0].partitions.len(), 2);
        assert_eq!(cache.active_session_count(), 1);

        // Full fetch records baseline metadata and includes all partitions
        let mask = cache.record_and_filter(
            sid,
            false,
            &[
                (
                    "orders",
                    0,
                    FetchPartitionOutcome {
                        has_records: false,
                        high_watermark: 10,
                        last_stable_offset: 10,
                        log_start_offset: 0,
                        error_code: KafkaErrorCode::None,
                    },
                ),
                (
                    "orders",
                    1,
                    FetchPartitionOutcome {
                        has_records: false,
                        high_watermark: 5,
                        last_stable_offset: 5,
                        log_start_offset: 0,
                        error_code: KafkaErrorCode::None,
                    },
                ),
            ],
        );
        assert_eq!(mask, vec![true, true]);

        // 2. Incremental fetch (epoch=1) with EMPTY topics list still polls both cached partitions!
        let inc_req = FetchRequest {
            session_id: sid,
            session_epoch: 1,
            topics: vec![],
            ..full_req.clone()
        };
        let (sid2, is_inc2, topics2) = match cache.prepare(11, &inc_req) {
            PreparedFetchSession::Execute {
                session_id,
                is_incremental,
                topics,
            } => (session_id, is_incremental, topics),
            PreparedFetchSession::Error(e) => panic!("unexpected error: {:?}", e),
        };
        assert_eq!(sid2, sid);
        assert!(is_inc2);
        assert_eq!(topics2[0].partitions.len(), 2);

        // Partition 0 unchanged & empty -> omitted; Partition 1 got new records -> included!
        let mask2 = cache.record_and_filter(
            sid,
            true,
            &[
                (
                    "orders",
                    0,
                    FetchPartitionOutcome {
                        has_records: false,
                        high_watermark: 10,
                        last_stable_offset: 10,
                        log_start_offset: 0,
                        error_code: KafkaErrorCode::None,
                    },
                ),
                (
                    "orders",
                    1,
                    FetchPartitionOutcome {
                        has_records: true,
                        high_watermark: 8,
                        last_stable_offset: 8,
                        log_start_offset: 0,
                        error_code: KafkaErrorCode::None,
                    },
                ),
            ],
        );
        assert_eq!(mask2, vec![false, true]);

        // 3. Stale epoch rejected with InvalidFetchSessionEpoch
        let bad_epoch = FetchRequest {
            session_id: sid,
            session_epoch: 1,
            topics: vec![],
            ..full_req.clone()
        };
        assert!(matches!(
            cache.prepare(11, &bad_epoch),
            PreparedFetchSession::Error(KafkaErrorCode::InvalidFetchSessionEpoch)
        ));

        // 4. Incremental fetch (epoch=2) forgets partition 0
        let forget_req = FetchRequest {
            session_id: sid,
            session_epoch: 2,
            topics: vec![],
            forgotten_topics_data: vec![ForgottenTopic {
                topic: "orders".into(),
                partitions: vec![0],
            }],
            ..full_req.clone()
        };
        let (_, _, topics3) = match cache.prepare(11, &forget_req) {
            PreparedFetchSession::Execute {
                session_id,
                is_incremental,
                topics,
            } => (session_id, is_incremental, topics),
            PreparedFetchSession::Error(e) => panic!("unexpected error: {:?}", e),
        };
        assert_eq!(topics3[0].partitions.len(), 1);
        assert_eq!(topics3[0].partitions[0].partition, 1);

        // 5. Closing session (epoch = -1) evicts it; subsequent incremental returns FetchSessionIdNotFound
        let close_req = FetchRequest {
            session_id: sid,
            session_epoch: -1,
            topics: vec![],
            ..full_req
        };
        assert!(matches!(
            cache.prepare(11, &close_req),
            PreparedFetchSession::Execute {
                session_id: 0,
                is_incremental: false,
                ..
            }
        ));
        assert_eq!(cache.active_session_count(), 0);
        assert!(matches!(
            cache.prepare(11, &inc_req),
            PreparedFetchSession::Error(KafkaErrorCode::FetchSessionIdNotFound)
        ));
    }
}
