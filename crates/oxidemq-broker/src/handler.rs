use crate::acl::AclAuthorizer;
use crate::chaos::{ChaosEngine, FaultTarget};
use crate::cluster_coord::S3ClusterCoordinator;
use crate::coordinator::GroupCoordinator;
use crate::fetch_session::{FetchPartitionOutcome, FetchSessionCache, PreparedFetchSession};
use crate::metrics::BrokerMetrics;
use crate::router::ClusterState;
use crate::sasl::{ConnectionAuthState, SaslAuthenticator, SaslMechanism, ScramServerSession};
use crate::schema_registry::SchemaRegistry;
use crate::transaction::TransactionCoordinator;
use bytes::{Buf, BufMut, Bytes, BytesMut};
use oxidemq_core::error::{OxideMqError, Result};
use oxidemq_core::types::{CompressionCodec, TopicPartition};
use oxidemq_protocol::header::{RequestHeader, ResponseHeader};
use oxidemq_protocol::messages::{
    AclCreationResult, AddOffsetsToTxnRequest, AddOffsetsToTxnResponse,
    AddPartitionsToTxnPartitionResult, AddPartitionsToTxnRequest, AddPartitionsToTxnResponse,
    AddPartitionsToTxnTopicResult, AlterConfigsRequest, AlterConfigsResourceResponse,
    AlterConfigsResponse, ApiVersionsRequest, ApiVersionsResponse, ConsumerGroupHeartbeatRequest,
    ConsumerGroupHeartbeatResponse, ControlledShutdownRequest, ControlledShutdownResponse,
    CreatableTopicResult, CreateAclsRequest, CreateAclsResponse, CreatePartitionsRequest,
    CreatePartitionsResponse, CreatePartitionsTopicResult, CreateTopicsRequest,
    CreateTopicsResponse, DeletableGroupResult, DeletableTopicResult, DeleteAclsFilterResult,
    DeleteAclsRequest, DeleteAclsResponse, DeleteGroupsRequest, DeleteGroupsResponse,
    DeleteRecordsPartitionResult, DeleteRecordsRequest, DeleteRecordsResponse,
    DeleteRecordsTopicResult, DeleteTopicsRequest, DeleteTopicsResponse, DescribeAclsRequest,
    DescribeAclsResponse, DescribeConfigsRequest, DescribeConfigsResponse, DescribeConfigsResult,
    DescribeGroupsRequest, DescribeGroupsResponse, EndTxnRequest, EndTxnResponse,
    FetchPartitionResponse, FetchRequest, FetchResponse, FetchTopicResponse,
    FindCoordinatorRequest, FindCoordinatorResponse, HeartbeatRequest, HeartbeatResponse,
    InitProducerIdRequest, InitProducerIdResponse, JoinGroupRequest, JoinGroupResponse,
    LeaderAndIsrRequest, LeaderAndIsrResponse, LeaveGroupMemberResponse, LeaveGroupRequest,
    LeaveGroupResponse, ListGroupsRequest, ListGroupsResponse, ListOffsetsPartitionResponse,
    ListOffsetsRequest, ListOffsetsResponse, ListOffsetsTopicResponse, MetadataRequest,
    OffsetCommitPartitionResponse, OffsetCommitRequest, OffsetCommitResponse,
    OffsetCommitTopicResponse, OffsetFetchPartitionResponse, OffsetFetchRequest,
    OffsetFetchResponse, OffsetFetchTopicResponse, PartitionProduceResponse, ProduceRequest,
    ProduceResponse, SaslAuthenticateRequest, SaslAuthenticateResponse, SaslHandshakeRequest,
    SaslHandshakeResponse, StopReplicaRequest, StopReplicaResponse, SyncGroupRequest,
    SyncGroupResponse, TopicProduceResponse, UpdateMetadataRequest, UpdateMetadataResponse,
};
use oxidemq_protocol::parser::KafkaEncoder;
use oxidemq_protocol::{AclOperation, AclResourceType, ApiKey, KafkaErrorCode};
use std::collections::HashMap;
use std::sync::{Arc, OnceLock};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tracing::{debug, error, trace};

fn configured_fetch_compression() -> Option<CompressionCodec> {
    static CODEC: OnceLock<Option<CompressionCodec>> = OnceLock::new();
    *CODEC.get_or_init(|| {
        let comp_str = std::env::var("OXIDEMQ_FETCH_COMPRESSION").ok()?;
        let codec = match comp_str.to_lowercase().as_str() {
            "gzip" => CompressionCodec::Gzip,
            "snappy" => CompressionCodec::Snappy,
            "lz4" => CompressionCodec::Lz4,
            "zstd" => CompressionCodec::Zstd,
            _ => CompressionCodec::None,
        };
        if codec == CompressionCodec::None {
            None
        } else {
            Some(codec)
        }
    })
}

enum WriteSegment {
    Header(std::ops::Range<usize>),
    Payload(Bytes),
}

impl WriteSegment {
    #[inline]
    fn as_slice<'a>(&'a self, headers: &'a [u8]) -> &'a [u8] {
        match self {
            WriteSegment::Header(r) => &headers[r.clone()],
            WriteSegment::Payload(b) => b.as_ref(),
        }
    }
}

#[optimize(speed)]
async fn write_all_vectored<S: AsyncWrite + Unpin>(
    stream: &mut S,
    headers: &[u8],
    segments: &[WriteSegment],
) -> std::io::Result<()> {
    const MAX_IOV: usize = 64;
    let mut seg_idx = 0usize;
    let mut seg_off = 0usize;

    while seg_idx < segments.len() {
        let mut iovs = [std::io::IoSlice::new(&[]); MAX_IOV];
        let mut iov_count = 0usize;
        let mut idx = seg_idx;
        let mut off = seg_off;

        while idx < segments.len() && iov_count < MAX_IOV {
            let slice = segments[idx].as_slice(headers);
            if off < slice.len() {
                iovs[iov_count] = std::io::IoSlice::new(&slice[off..]);
                iov_count += 1;
            }
            idx += 1;
            off = 0;
        }

        if iov_count == 0 {
            break;
        }

        let mut written = stream.write_vectored(&iovs[..iov_count]).await?;
        if written == 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::WriteZero,
                "failed to write whole vectored fetch response",
            ));
        }

        while written > 0 && seg_idx < segments.len() {
            let rem = segments[seg_idx].as_slice(headers).len() - seg_off;
            if written >= rem {
                written -= rem;
                seg_idx += 1;
                seg_off = 0;
            } else {
                seg_off += written;
                written = 0;
            }
        }
    }
    Ok(())
}

/// Filters Kafka RecordBatch v2 control batches and ReadCommitted uncommitted/aborted batches
/// without copying payload bytes.
#[inline]
#[optimize(speed)]
fn filter_fetch_batches(
    batches: Vec<(i64, Bytes)>,
    isolation_level: i8,
    partition: &crate::partition::Partition,
) -> Vec<Bytes> {
    let aborted = if isolation_level == 1 {
        partition.aborted_transactions()
    } else {
        Vec::new()
    };
    let lso = if isolation_level == 1 {
        partition.last_stable_offset()
    } else {
        i64::MAX
    };

    let mut out = Vec::with_capacity(batches.len());
    for (off, batch_bytes) in batches {
        if batch_bytes.len() >= 61 && batch_bytes[16] == 2 {
            let attr = i16::from_be_bytes([batch_bytes[21], batch_bytes[22]]);
            let is_ctrl = (attr & 0x0020) != 0;
            if is_ctrl {
                continue;
            }
            if isolation_level == 1 {
                if off >= lso {
                    continue;
                }
                let is_tx = (attr & 0x0010) != 0;
                if is_tx {
                    let pid = i64::from_be_bytes(batch_bytes[39..47].try_into().unwrap());
                    if aborted.iter().any(|&(apid, _)| apid == pid) {
                        continue;
                    }
                }
            }
        }
        out.push(batch_bytes);
    }
    out
}

/// Central broker request execution engine.
#[derive(Clone)]
pub struct BrokerEngine {
    cluster_state: Arc<ClusterState>,
    coordinator: Arc<GroupCoordinator>,
    txn_coordinator: Arc<TransactionCoordinator>,
    schema_registry: Arc<SchemaRegistry>,
    authenticator: Arc<SaslAuthenticator>,
    authorizer: Arc<AclAuthorizer>,
    chaos: Arc<ChaosEngine>,
    metrics: Arc<BrokerMetrics>,
    fetch_sessions: Arc<FetchSessionCache>,
    cluster_coord: Option<Arc<S3ClusterCoordinator>>,
    enable_schema_validation: bool,
    sync_s3_on_acks_all: bool,
}

impl BrokerEngine {
    pub fn new(cluster_state: Arc<ClusterState>, coordinator: Arc<GroupCoordinator>) -> Self {
        Self {
            cluster_state,
            coordinator,
            txn_coordinator: Arc::new(TransactionCoordinator::new()),
            schema_registry: Arc::new(SchemaRegistry::new()),
            authenticator: Arc::new(SaslAuthenticator::default()),
            authorizer: Arc::new(AclAuthorizer::default()),
            chaos: Arc::new(ChaosEngine::new()),
            metrics: Arc::new(BrokerMetrics::new()),
            fetch_sessions: Arc::new(FetchSessionCache::new()),
            cluster_coord: None,
            enable_schema_validation: false,
            sync_s3_on_acks_all: false,
        }
    }

    pub fn with_cluster_coordinator(mut self, cluster_coord: Arc<S3ClusterCoordinator>) -> Self {
        self.cluster_coord = Some(cluster_coord);
        self
    }

    /// When enabled, `Produce` requests with `acks == -1` synchronously flush the
    /// partition stream to shared S3 before acknowledging (zero-RPO durability mode).
    pub fn with_sync_s3_on_acks_all(mut self, enabled: bool) -> Self {
        self.sync_s3_on_acks_all = enabled;
        self
    }

    pub fn cluster_coordinator(&self) -> Option<&Arc<S3ClusterCoordinator>> {
        self.cluster_coord.as_ref()
    }

    /// Hot-path leader & lease fencing guard.
    /// In single-node mode (`cluster_coord.is_none()`), returns `true` with zero locks.
    /// In multi-broker mode, returns `true` iff this broker holds a valid monotonic S3 lease
    /// AND is the authoritative leader for `(topic, partition)`.
    #[inline]
    #[optimize(speed)]
    fn is_leader_with_valid_lease(&self, topic: &str, partition: i32) -> bool {
        let Some(ref cc) = self.cluster_coord else {
            return true;
        };
        cc.is_local_lease_valid() && self.cluster_state.is_partition_leader(topic, partition)
    }

    /// Coordinator fencing guard for Consumer Groups & Transactions.
    /// In single-node mode, returns `true`. In multi-broker mode, requires both a valid
    /// local S3 lease AND matching coordinator ownership for `key`.
    #[inline]
    #[optimize(speed)]
    fn is_coordinator_with_valid_lease(&self, key: &str) -> bool {
        let Some(ref cc) = self.cluster_coord else {
            return true;
        };
        cc.is_local_lease_valid()
            && self.cluster_state.coordinator_broker_for_key(key).0 == self.cluster_state.node_id()
    }

    fn hydrate_group_offsets_from_s3(&self, group_id: &str) {
        let Some(ref cc) = self.cluster_coord else {
            return;
        };
        // Explicit per-group hydration tracking prevents a partial `OffsetCommit` after
        // failover from masking all other partitions' committed offsets in S3 (NEW-C5)!
        if cc.is_group_hydrated(group_id) {
            return;
        }
        if let Ok(opt) = cc.load_group_offsets(group_id) {
            if let Some(doc) = opt {
                for (tp_key, off) in doc.offsets {
                    if let Some((topic, part_str)) = tp_key.rsplit_once(':') {
                        if let Ok(p) = part_str.parse::<i32>() {
                            self.coordinator.commit_offset(
                                group_id,
                                TopicPartition::new(topic, p),
                                off,
                            );
                        }
                    }
                }
            }
            cc.mark_group_hydrated(group_id);
        }
    }

    fn persist_group_offsets_to_s3(
        &self,
        group_id: &str,
        updates: &std::collections::BTreeMap<String, i64>,
    ) -> Result<()> {
        let Some(ref cc) = self.cluster_coord else {
            return Ok(());
        };
        if updates.is_empty() {
            return Ok(());
        }
        cc.persist_group_offsets(group_id, updates)
    }

    pub fn fetch_sessions(&self) -> &Arc<FetchSessionCache> {
        &self.fetch_sessions
    }

    pub fn with_metrics(mut self, metrics: Arc<BrokerMetrics>) -> Self {
        self.metrics = metrics;
        self
    }

    pub fn with_chaos(mut self, chaos: Arc<ChaosEngine>) -> Self {
        self.chaos = chaos;
        self
    }

    pub fn with_txn_coordinator(mut self, txn_coordinator: Arc<TransactionCoordinator>) -> Self {
        self.txn_coordinator = txn_coordinator;
        self
    }

    pub fn with_schema_registry(mut self, schema_registry: Arc<SchemaRegistry>) -> Self {
        self.schema_registry = schema_registry;
        self
    }

    pub fn with_authenticator(mut self, authenticator: Arc<SaslAuthenticator>) -> Self {
        self.authenticator = authenticator;
        self
    }

    pub fn with_authorizer(mut self, authorizer: Arc<AclAuthorizer>) -> Self {
        self.authorizer = authorizer;
        self
    }

    pub fn with_schema_validation(mut self, enabled: bool) -> Self {
        self.enable_schema_validation = enabled;
        self
    }

    pub fn authorizer(&self) -> &Arc<AclAuthorizer> {
        &self.authorizer
    }

    pub fn authenticator(&self) -> &Arc<SaslAuthenticator> {
        &self.authenticator
    }

    pub fn cluster_state(&self) -> &Arc<ClusterState> {
        &self.cluster_state
    }

    pub fn coordinator(&self) -> &Arc<GroupCoordinator> {
        &self.coordinator
    }

    pub fn txn_coordinator(&self) -> &Arc<TransactionCoordinator> {
        &self.txn_coordinator
    }

    pub fn schema_registry(&self) -> &Arc<SchemaRegistry> {
        &self.schema_registry
    }

    pub fn is_schema_validation_enabled(&self) -> bool {
        self.enable_schema_validation
    }

    pub fn chaos(&self) -> &Arc<ChaosEngine> {
        &self.chaos
    }

    pub fn metrics(&self) -> &Arc<BrokerMetrics> {
        &self.metrics
    }

    /// Dispatches and processes an individual Kafka request given its header and body payload.
    /// Returns the serialized ResponseHeader + ResponsePayload (unframed).
    #[optimize(speed)]
    pub fn handle_request(&self, header: &RequestHeader, body: &mut Bytes) -> Result<BytesMut> {
        let mut session = ConnectionAuthState::Authenticated {
            principal: "ANONYMOUS".to_string(),
        };
        self.handle_connection_request(&mut session, header, body)
    }

    /// Dispatches and processes a Kafka request within an active connection session.
    #[optimize(speed)]
    pub fn handle_connection_request(
        &self,
        session: &mut ConnectionAuthState,
        header: &RequestHeader,
        body: &mut Bytes,
    ) -> Result<BytesMut> {
        let mut out = BytesMut::with_capacity(1024);
        self.handle_connection_request_into(session, header, body, &mut out)?;
        Ok(out)
    }

    #[optimize(speed)]
    fn handle_connection_request_into(
        &self,
        session: &mut ConnectionAuthState,
        header: &RequestHeader,
        body: &mut Bytes,
        out: &mut BytesMut,
    ) -> Result<()> {
        self.metrics.record_request();
        let resp_header = ResponseHeader::new(header.correlation_id);
        resp_header.encode_for(out, header.api_key, header.api_version);

        // Security check: if SASL is required and connection is not authenticated, reject non-auth requests
        if self.authenticator.is_sasl_required()
            && !session.is_authenticated()
            && header.api_key != ApiKey::ApiVersions
            && header.api_key != ApiKey::SaslHandshake
            && header.api_key != ApiKey::SaslAuthenticate
        {
            return Err(OxideMqError::Protocol(format!(
                "Rejected unauthenticated request {:?}: SASL authentication required on this broker",
                header.api_key
            )));
        }

        let principal = session.principal().unwrap_or("ANONYMOUS");
        let client_host = "*";

        match header.api_key {
            ApiKey::ApiVersions => {
                let _req = ApiVersionsRequest::decode(body, header.api_version)?;
                let resp = ApiVersionsResponse::default_supported();
                resp.encode(out, header.api_version);
            }
            ApiKey::SaslHandshake => {
                let req = SaslHandshakeRequest::decode(body, header.api_version)?;
                let mech = SaslMechanism::from_str_case_insensitive(&req.mechanism);
                let (error_code, enabled_mechanisms) = match mech {
                    Some(m) if self.authenticator.is_mechanism_enabled(m) => {
                        *session = ConnectionAuthState::HandshakeReceived { mechanism: m };
                        (
                            KafkaErrorCode::None,
                            self.authenticator.enabled_mechanism_names(),
                        )
                    }
                    _ => (
                        KafkaErrorCode::UnsupportedSaslMechanism,
                        self.authenticator.enabled_mechanism_names(),
                    ),
                };
                let resp = SaslHandshakeResponse {
                    error_code,
                    enabled_mechanisms,
                };
                resp.encode(out, header.api_version);
            }
            ApiKey::SaslAuthenticate => {
                let req = SaslAuthenticateRequest::decode(body, header.api_version)?;
                match session {
                    ConnectionAuthState::HandshakeReceived {
                        mechanism: SaslMechanism::Plain,
                    } => match self.authenticator.authenticate_plain(&req.auth_bytes) {
                        Ok(user) => {
                            *session = ConnectionAuthState::Authenticated { principal: user };
                            let resp = SaslAuthenticateResponse {
                                error_code: KafkaErrorCode::None,
                                error_message: None,
                                auth_bytes: Bytes::new(),
                                session_lifetime_ms: 0,
                            };
                            resp.encode(out, header.api_version);
                        }
                        Err(err) => {
                            *session = ConnectionAuthState::Failed;
                            let resp = SaslAuthenticateResponse {
                                error_code: err,
                                error_message: Some("SASL PLAIN authentication failed".into()),
                                auth_bytes: Bytes::new(),
                                session_lifetime_ms: 0,
                            };
                            resp.encode(out, header.api_version);
                        }
                    },
                    ConnectionAuthState::HandshakeReceived {
                        mechanism: m @ (SaslMechanism::ScramSha256 | SaslMechanism::ScramSha512),
                    } => {
                        let mut scram_session = ScramServerSession::new(*m);
                        match scram_session.process_client_first(&req.auth_bytes, None, None) {
                            Ok(server_first) => {
                                *session = ConnectionAuthState::ScramChallengeSent {
                                    session: scram_session,
                                };
                                let resp = SaslAuthenticateResponse {
                                    error_code: KafkaErrorCode::None,
                                    error_message: None,
                                    auth_bytes: Bytes::from(server_first),
                                    session_lifetime_ms: 0,
                                };
                                resp.encode(out, header.api_version);
                            }
                            Err(err) => {
                                *session = ConnectionAuthState::Failed;
                                let resp = SaslAuthenticateResponse {
                                    error_code: err,
                                    error_message: Some(
                                        "SCRAM client-first message validation failed".into(),
                                    ),
                                    auth_bytes: Bytes::new(),
                                    session_lifetime_ms: 0,
                                };
                                resp.encode(out, header.api_version);
                            }
                        }
                    }
                    ConnectionAuthState::ScramChallengeSent {
                        session: scram_session,
                    } => {
                        let password = self.authenticator.get_password(&scram_session.username);
                        match password {
                            Some(pass) => {
                                match scram_session.process_client_final(&req.auth_bytes, &pass) {
                                    Ok((user, server_final)) => {
                                        *session =
                                            ConnectionAuthState::Authenticated { principal: user };
                                        let resp = SaslAuthenticateResponse {
                                            error_code: KafkaErrorCode::None,
                                            error_message: None,
                                            auth_bytes: Bytes::from(server_final),
                                            session_lifetime_ms: 0,
                                        };
                                        resp.encode(out, header.api_version);
                                    }
                                    Err(err) => {
                                        *session = ConnectionAuthState::Failed;
                                        let resp = SaslAuthenticateResponse {
                                            error_code: err,
                                            error_message: Some(
                                                "SCRAM proof verification failed".into(),
                                            ),
                                            auth_bytes: Bytes::new(),
                                            session_lifetime_ms: 0,
                                        };
                                        resp.encode(out, header.api_version);
                                    }
                                }
                            }
                            None => {
                                *session = ConnectionAuthState::Failed;
                                let resp = SaslAuthenticateResponse {
                                    error_code: KafkaErrorCode::SaslAuthenticationFailed,
                                    error_message: Some("Unknown user".into()),
                                    auth_bytes: Bytes::new(),
                                    session_lifetime_ms: 0,
                                };
                                resp.encode(out, header.api_version);
                            }
                        }
                    }
                    _ => {
                        let resp = SaslAuthenticateResponse {
                            error_code: KafkaErrorCode::IllegalSaslState,
                            error_message: Some(
                                "SaslAuthenticate request received in unexpected state".into(),
                            ),
                            auth_bytes: Bytes::new(),
                            session_lifetime_ms: 0,
                        };
                        resp.encode(out, header.api_version);
                    }
                }
            }
            ApiKey::Metadata => {
                let req = MetadataRequest::decode(body, header.api_version)?;
                if let Some(ref cc) = self.cluster_coord {
                    // Always refresh read-only topology from S3 (already offloaded to spawn_blocking)
                    // so failovers, CreatePartitions, and DeleteTopics are immediately visible (NEW-M2).
                    let _ = cc.refresh_topology_readonly(&self.cluster_state);
                    if req.allow_auto_topic_creation {
                        if let Some(ref req_topics) = req.topics {
                            for t in req_topics {
                                if !self.cluster_state.has_topic(t) {
                                    let _ = cc.ensure_topic_cas(&self.cluster_state, t);
                                }
                            }
                        }
                    }
                }
                let mut resp = self.cluster_state.build_metadata_for_request(
                    req.topics.as_deref(),
                    &req.topic_ids,
                    req.allow_auto_topic_creation,
                );
                for topic in &mut resp.topics {
                    if !topic.name.is_empty()
                        && !self.authorizer.authorize(
                            principal,
                            client_host,
                            AclResourceType::Topic,
                            &topic.name,
                            AclOperation::Describe,
                        )
                    {
                        topic.error_code = KafkaErrorCode::TopicAuthorizationFailed;
                        topic.partitions.clear();
                    }
                }
                resp.encode(out, header.api_version);
            }
            ApiKey::LeaderAndIsr => {
                // Legacy ZooKeeper-era inter-broker controller RPC: decode and acknowledge
                // as a wire-compatible no-op in single-node S3Stream mode.
                let _req = LeaderAndIsrRequest::decode(body, header.api_version)?;
                let resp = LeaderAndIsrResponse::new(KafkaErrorCode::None);
                resp.encode(out, header.api_version);
            }
            ApiKey::StopReplica => {
                // Legacy ZooKeeper-era inter-broker controller RPC: decode and acknowledge
                // as a wire-compatible no-op in single-node S3Stream mode.
                let _req = StopReplicaRequest::decode(body, header.api_version)?;
                let resp = StopReplicaResponse::new(KafkaErrorCode::None, Vec::new());
                resp.encode(out, header.api_version);
            }
            ApiKey::UpdateMetadata => {
                // Legacy ZooKeeper-era inter-broker controller RPC: decode and acknowledge
                // as a wire-compatible no-op in single-node S3Stream mode.
                let _req = UpdateMetadataRequest::decode(body, header.api_version)?;
                let resp = UpdateMetadataResponse::new(KafkaErrorCode::None);
                resp.encode(out, header.api_version);
            }
            ApiKey::ControlledShutdown => {
                // Legacy ZooKeeper-era inter-broker controller RPC: decode and acknowledge
                // immediate shutdown completion with no remaining leader partitions.
                let _req = ControlledShutdownRequest::decode(body, header.api_version)?;
                let resp = ControlledShutdownResponse::new(KafkaErrorCode::None, Vec::new());
                resp.encode(out, header.api_version);
            }
            ApiKey::Produce => {
                let req = ProduceRequest::decode(body, header.api_version)?;
                let mut topic_responses = Vec::with_capacity(req.topic_data.len());
                let fault = self.chaos.check_fault(FaultTarget::Produce);
                let total_partitions: usize =
                    req.topic_data.iter().map(|t| t.partitions.len()).sum();
                let mut prod_batches: u64 = 0;
                let mut prod_bytes: u64 = 0;
                let mut prod_errors: u64 = 0;

                if total_partitions <= 1 {
                    for t in req.topic_data {
                        let is_authorized = self.authorizer.authorize(
                            principal,
                            client_host,
                            AclResourceType::Topic,
                            &t.topic,
                            AclOperation::Write,
                        );
                        let mut part_responses = Vec::with_capacity(t.partitions.len());
                        for p in t.partitions {
                            if !is_authorized {
                                prod_errors += 1;
                                part_responses.push(PartitionProduceResponse {
                                    partition: p.partition,
                                    error_code: KafkaErrorCode::TopicAuthorizationFailed,
                                    base_offset: -1,
                                    log_append_time_ms: -1,
                                    log_start_offset: 0,
                                });
                                continue;
                            }
                            if !self.is_leader_with_valid_lease(&t.topic, p.partition) {
                                prod_errors += 1;
                                part_responses.push(PartitionProduceResponse {
                                    partition: p.partition,
                                    error_code: KafkaErrorCode::NotLeaderOrFollower,
                                    base_offset: -1,
                                    log_append_time_ms: -1,
                                    log_start_offset: 0,
                                });
                                continue;
                            }
                            let record_len = p.records.len() as u64;
                            let partition = if self.cluster_coord.is_some() {
                                match self
                                    .cluster_state
                                    .get_partition_by_name(&t.topic, p.partition)
                                {
                                    Some(part) => part,
                                    None => {
                                        prod_errors += 1;
                                        part_responses.push(PartitionProduceResponse {
                                            partition: p.partition,
                                            error_code: KafkaErrorCode::NotLeaderOrFollower,
                                            base_offset: -1,
                                            log_append_time_ms: -1,
                                            log_start_offset: 0,
                                        });
                                        continue;
                                    }
                                }
                            } else {
                                self.cluster_state
                                    .get_or_create_partition_by_name(&t.topic, p.partition)
                            };

                            let (err, base_off, append_time, start_off) = if let Err(e) = &fault {
                                error!(
                                    "Chaos fault injected on Produce for {}-{}: {}",
                                    t.topic, p.partition, e
                                );
                                prod_errors += 1;
                                (KafkaErrorCode::UnknownServer, -1, -1, 0)
                            } else if !self.enable_schema_validation && !p.has_compressed_records()
                            {
                                match partition.append_records(p.records) {
                                    Ok((b_off, a_time)) => {
                                        if self.sync_s3_on_acks_all && req.acks == -1 {
                                            match partition.stream.flush_to_s3(usize::MAX) {
                                                Ok(Some((_key, uploaded_bytes))) => {
                                                    self.metrics
                                                        .record_s3_upload(uploaded_bytes as u64);
                                                    prod_batches += 1;
                                                    prod_bytes += record_len;
                                                    (
                                                        KafkaErrorCode::None,
                                                        b_off,
                                                        a_time,
                                                        partition.log_start_offset(),
                                                    )
                                                }
                                                Ok(None) => {
                                                    prod_batches += 1;
                                                    prod_bytes += record_len;
                                                    (
                                                        KafkaErrorCode::None,
                                                        b_off,
                                                        a_time,
                                                        partition.log_start_offset(),
                                                    )
                                                }
                                                Err(e) => {
                                                    error!(
                                                        "Sync S3 flush failed on acks=-1 Produce for {}-{}: {}",
                                                        t.topic, p.partition, e
                                                    );
                                                    self.metrics.record_s3_upload_error();
                                                    prod_errors += 1;
                                                    let code = if e.to_string().contains("fenced") {
                                                        KafkaErrorCode::NotLeaderOrFollower
                                                    } else {
                                                        KafkaErrorCode::UnknownServer
                                                    };
                                                    (code, -1, -1, 0)
                                                }
                                            }
                                        } else {
                                            prod_batches += 1;
                                            prod_bytes += record_len;
                                            (
                                                KafkaErrorCode::None,
                                                b_off,
                                                a_time,
                                                partition.log_start_offset(),
                                            )
                                        }
                                    }
                                    Err(e) => {
                                        error!(
                                            "Failed to append records to {}-{}: {}",
                                            t.topic, p.partition, e
                                        );
                                        prod_errors += 1;
                                        (KafkaErrorCode::UnknownServer, -1, -1, 0)
                                    }
                                }
                            } else {
                                // Validate and decompress if compressed, ensuring payload integrity
                                match p.decompressed_records() {
                                    Err(e) => {
                                        error!(
                                            "Corrupted compressed record batch produced to {}-{}: {}",
                                            t.topic, p.partition, e
                                        );
                                        prod_errors += 1;
                                        (KafkaErrorCode::CorruptMessage, -1, -1, 0)
                                    }
                                    Ok(decompressed) => {
                                        let schema_valid = !self.enable_schema_validation
                                            || self.validate_record_payloads(&decompressed);
                                        drop(decompressed);
                                        if !schema_valid {
                                            error!(
                                                "Schema validation failed for record produced to {}-{}",
                                                t.topic, p.partition
                                            );
                                            prod_errors += 1;
                                            (KafkaErrorCode::InvalidRecord, -1, -1, 0)
                                        } else {
                                            match partition.append_records(p.records) {
                                                Ok((b_off, a_time)) => {
                                                    if self.sync_s3_on_acks_all && req.acks == -1 {
                                                        match partition
                                                            .stream
                                                            .flush_to_s3(usize::MAX)
                                                        {
                                                            Ok(Some((_key, uploaded_bytes))) => {
                                                                self.metrics.record_s3_upload(
                                                                    uploaded_bytes as u64,
                                                                );
                                                                prod_batches += 1;
                                                                prod_bytes += record_len;
                                                                (
                                                                    KafkaErrorCode::None,
                                                                    b_off,
                                                                    a_time,
                                                                    partition.log_start_offset(),
                                                                )
                                                            }
                                                            Ok(None) => {
                                                                prod_batches += 1;
                                                                prod_bytes += record_len;
                                                                (
                                                                    KafkaErrorCode::None,
                                                                    b_off,
                                                                    a_time,
                                                                    partition.log_start_offset(),
                                                                )
                                                            }
                                                            Err(e) => {
                                                                error!(
                                                                    "Sync S3 flush failed on acks=-1 Produce for {}-{}: {}",
                                                                    t.topic, p.partition, e
                                                                );
                                                                self.metrics
                                                                    .record_s3_upload_error();
                                                                prod_errors += 1;
                                                                let code = if e
                                                                    .to_string()
                                                                    .contains("fenced")
                                                                {
                                                                    KafkaErrorCode::NotLeaderOrFollower
                                                                } else {
                                                                    KafkaErrorCode::UnknownServer
                                                                };
                                                                (code, -1, -1, 0)
                                                            }
                                                        }
                                                    } else {
                                                        prod_batches += 1;
                                                        prod_bytes += record_len;
                                                        (
                                                            KafkaErrorCode::None,
                                                            b_off,
                                                            a_time,
                                                            partition.log_start_offset(),
                                                        )
                                                    }
                                                }
                                                Err(e) => {
                                                    error!(
                                                        "Failed to append records to {}-{}: {}",
                                                        t.topic, p.partition, e
                                                    );
                                                    prod_errors += 1;
                                                    (KafkaErrorCode::UnknownServer, -1, -1, 0)
                                                }
                                            }
                                        }
                                    }
                                }
                            };

                            part_responses.push(PartitionProduceResponse {
                                partition: p.partition,
                                error_code: err,
                                base_offset: base_off,
                                log_append_time_ms: append_time,
                                log_start_offset: start_off,
                            });
                        }

                        topic_responses.push(TopicProduceResponse {
                            topic: t.topic,
                            partitions: part_responses,
                        });
                    }
                } else {
                    // Multi-partition ProduceRequest: stage all valid partitions and submit
                    // one single zero-copy WAL batch commit across all partitions.
                    let mut wal_entries: Vec<(u64, i64, Bytes)> =
                        Vec::with_capacity(total_partitions);
                    let mut staged_caches: Vec<(
                        usize,
                        usize,
                        Arc<crate::partition::Partition>,
                        i64,
                        Bytes,
                    )> = Vec::with_capacity(total_partitions);

                    for (topic_idx, t) in req.topic_data.into_iter().enumerate() {
                        let is_authorized = self.authorizer.authorize(
                            principal,
                            client_host,
                            AclResourceType::Topic,
                            &t.topic,
                            AclOperation::Write,
                        );
                        let mut part_responses = Vec::with_capacity(t.partitions.len());
                        if !is_authorized {
                            prod_errors += t.partitions.len() as u64;
                            for p in t.partitions {
                                part_responses.push(PartitionProduceResponse {
                                    partition: p.partition,
                                    error_code: KafkaErrorCode::TopicAuthorizationFailed,
                                    base_offset: -1,
                                    log_append_time_ms: -1,
                                    log_start_offset: 0,
                                });
                            }
                            topic_responses.push(TopicProduceResponse {
                                topic: t.topic,
                                partitions: part_responses,
                            });
                            continue;
                        }

                        // In multi-broker mode, verify lease & partition leadership before
                        // resolving partitions so non-leader nodes never auto-create local streams.
                        let is_multi = self.cluster_coord.is_some();
                        let resolved_parts = if !is_multi {
                            self.cluster_state
                                .resolve_topic_partitions_iter(
                                    &t.topic,
                                    t.partitions.iter().map(|p| p.partition),
                                )
                                .into_iter()
                                .map(Some)
                                .collect::<Vec<_>>()
                        } else {
                            t.partitions
                                .iter()
                                .map(|p| {
                                    if self.is_leader_with_valid_lease(&t.topic, p.partition) {
                                        self.cluster_state
                                            .get_partition_by_name(&t.topic, p.partition)
                                    } else {
                                        None
                                    }
                                })
                                .collect::<Vec<_>>()
                        };

                        for (part_idx, (p, maybe_partition)) in
                            t.partitions.into_iter().zip(resolved_parts).enumerate()
                        {
                            let Some(partition) = maybe_partition else {
                                prod_errors += 1;
                                part_responses.push(PartitionProduceResponse {
                                    partition: p.partition,
                                    error_code: KafkaErrorCode::NotLeaderOrFollower,
                                    base_offset: -1,
                                    log_append_time_ms: -1,
                                    log_start_offset: 0,
                                });
                                continue;
                            };
                            if let Err(e) = &fault {
                                error!(
                                    "Chaos fault injected on Produce for {}-{}: {}",
                                    t.topic, p.partition, e
                                );
                                prod_errors += 1;
                                part_responses.push(PartitionProduceResponse {
                                    partition: p.partition,
                                    error_code: KafkaErrorCode::UnknownServer,
                                    base_offset: -1,
                                    log_append_time_ms: -1,
                                    log_start_offset: 0,
                                });
                                continue;
                            }

                            if self.enable_schema_validation || p.has_compressed_records() {
                                match p.decompressed_records() {
                                    Err(e) => {
                                        error!(
                                            "Corrupted compressed record batch produced to {}-{}: {}",
                                            t.topic, p.partition, e
                                        );
                                        prod_errors += 1;
                                        part_responses.push(PartitionProduceResponse {
                                            partition: p.partition,
                                            error_code: KafkaErrorCode::CorruptMessage,
                                            base_offset: -1,
                                            log_append_time_ms: -1,
                                            log_start_offset: 0,
                                        });
                                        continue;
                                    }
                                    Ok(decompressed) => {
                                        let schema_valid = !self.enable_schema_validation
                                            || self.validate_record_payloads(&decompressed);
                                        drop(decompressed);
                                        if !schema_valid {
                                            error!(
                                                "Schema validation failed for record produced to {}-{}",
                                                t.topic, p.partition
                                            );
                                            prod_errors += 1;
                                            part_responses.push(PartitionProduceResponse {
                                                partition: p.partition,
                                                error_code: KafkaErrorCode::InvalidRecord,
                                                base_offset: -1,
                                                log_append_time_ms: -1,
                                                log_start_offset: 0,
                                            });
                                            continue;
                                        }
                                    }
                                }
                            }

                            let (base_off, patched, append_time) =
                                partition.reserve_and_patch(p.records);
                            let stream_id = partition.stream.stream_id();
                            let start_off = partition.log_start_offset();
                            wal_entries.push((stream_id, base_off, patched.clone()));
                            staged_caches.push((topic_idx, part_idx, partition, base_off, patched));
                            part_responses.push(PartitionProduceResponse {
                                partition: p.partition,
                                error_code: KafkaErrorCode::None,
                                base_offset: base_off,
                                log_append_time_ms: append_time,
                                log_start_offset: start_off,
                            });
                        }

                        topic_responses.push(TopicProduceResponse {
                            topic: t.topic,
                            partitions: part_responses,
                        });
                    }

                    if !wal_entries.is_empty() {
                        match self.cluster_state.wal().append_batch(wal_entries) {
                            Ok(_) => {
                                let sync_s3 = self.sync_s3_on_acks_all && req.acks == -1;
                                for (topic_idx, part_idx, partition, base_off, patched) in
                                    staged_caches
                                {
                                    let rec_len = patched.len() as u64;
                                    partition.stream.cache_record(base_off, patched);
                                    if sync_s3 {
                                        match partition.stream.flush_to_s3(usize::MAX) {
                                            Ok(Some((_key, uploaded_bytes))) => {
                                                self.metrics
                                                    .record_s3_upload(uploaded_bytes as u64);
                                            }
                                            Ok(None) => {}
                                            Err(e) => {
                                                error!(
                                                    "Sync S3 flush failed on acks=-1 Produce for {}: {}",
                                                    partition.topic_partition, e
                                                );
                                                self.metrics.record_s3_upload_error();
                                                prod_errors += 1;
                                                let pr = &mut topic_responses[topic_idx].partitions
                                                    [part_idx];
                                                pr.error_code = if e.to_string().contains("fenced")
                                                {
                                                    KafkaErrorCode::NotLeaderOrFollower
                                                } else {
                                                    KafkaErrorCode::UnknownServer
                                                };
                                                pr.base_offset = -1;
                                                pr.log_append_time_ms = -1;
                                                pr.log_start_offset = 0;
                                                continue;
                                            }
                                        }
                                    }
                                    prod_batches += 1;
                                    prod_bytes += rec_len;
                                }
                            }
                            Err(e) => {
                                error!("Failed batched WAL append on Produce: {}", e);
                                prod_errors += staged_caches.len() as u64;
                                for (topic_idx, part_idx, _, _, _) in staged_caches {
                                    let pr = &mut topic_responses[topic_idx].partitions[part_idx];
                                    pr.error_code = KafkaErrorCode::UnknownServer;
                                    pr.base_offset = -1;
                                    pr.log_append_time_ms = -1;
                                    pr.log_start_offset = 0;
                                }
                            }
                        }
                    }
                }

                self.metrics
                    .record_produce(prod_batches, prod_bytes, prod_errors);

                let resp = ProduceResponse {
                    responses: topic_responses,
                    throttle_time_ms: 0,
                };
                resp.encode(out, header.api_version);
            }
            ApiKey::Fetch => {
                let req = FetchRequest::decode(body, header.api_version)?;
                let (session_id, is_incremental, effective_topics) =
                    match self.fetch_sessions.prepare(header.api_version, &req) {
                        PreparedFetchSession::Error(err_code) => {
                            self.metrics.record_fetch(0, 1);
                            let resp = FetchResponse {
                                throttle_time_ms: 0,
                                error_code: err_code,
                                session_id: 0,
                                responses: Vec::new(),
                            };
                            resp.encode(out, header.api_version);
                            return Ok(());
                        }
                        PreparedFetchSession::Execute {
                            session_id,
                            is_incremental,
                            topics,
                        } => (session_id, is_incremental, topics),
                    };
                if is_incremental {
                    self.metrics.record_fetch_incremental();
                }

                let mut topic_responses = Vec::with_capacity(effective_topics.len());
                let mut log_starts: Vec<Vec<i64>> = Vec::with_capacity(effective_topics.len());
                let fault = self.chaos.check_fault(FaultTarget::Fetch);
                let mut fetch_bytes: u64 = 0;
                let mut fetch_errors: u64 = 0;

                for t in effective_topics {
                    let is_topic_authorized = self.authorizer.authorize(
                        principal,
                        client_host,
                        AclResourceType::Topic,
                        &t.topic,
                        AclOperation::Read,
                    );
                    let mut part_responses = Vec::with_capacity(t.partitions.len());
                    let mut part_log_starts = Vec::with_capacity(t.partitions.len());
                    for p in t.partitions {
                        if !is_topic_authorized {
                            fetch_errors += 1;
                            part_log_starts.push(-1);
                            part_responses.push(FetchPartitionResponse {
                                partition_index: p.partition,
                                error_code: KafkaErrorCode::TopicAuthorizationFailed,
                                high_watermark: -1,
                                last_stable_offset: -1,
                                records: Bytes::new(),
                            });
                            continue;
                        }
                        if !self.is_leader_with_valid_lease(&t.topic, p.partition) {
                            fetch_errors += 1;
                            part_log_starts.push(-1);
                            part_responses.push(FetchPartitionResponse {
                                partition_index: p.partition,
                                error_code: KafkaErrorCode::NotLeaderOrFollower,
                                high_watermark: -1,
                                last_stable_offset: -1,
                                records: Bytes::new(),
                            });
                            continue;
                        }

                        let partition = if self.cluster_coord.is_some() {
                            match self
                                .cluster_state
                                .get_partition_by_name(&t.topic, p.partition)
                            {
                                Some(part) => part,
                                None => {
                                    fetch_errors += 1;
                                    part_log_starts.push(-1);
                                    part_responses.push(FetchPartitionResponse {
                                        partition_index: p.partition,
                                        error_code: KafkaErrorCode::NotLeaderOrFollower,
                                        high_watermark: -1,
                                        last_stable_offset: -1,
                                        records: Bytes::new(),
                                    });
                                    continue;
                                }
                            }
                        } else {
                            self.cluster_state
                                .get_or_create_partition_by_name(&t.topic, p.partition)
                        };

                        let (err, records_bytes) = if let Err(e) = &fault {
                            error!(
                                "Chaos fault injected on Fetch for {}-{}: {}",
                                t.topic, p.partition, e
                            );
                            fetch_errors += 1;
                            (KafkaErrorCode::UnknownServer, Bytes::new())
                        } else {
                            match partition
                                .read_records(p.fetch_offset, p.partition_max_bytes as usize)
                            {
                                Ok(batches) => {
                                    let aborted = if req.isolation_level == 1 {
                                        partition.aborted_transactions()
                                    } else {
                                        Vec::new()
                                    };
                                    let lso = if req.isolation_level == 1 {
                                        partition.last_stable_offset()
                                    } else {
                                        i64::MAX
                                    };

                                    let mut single: Option<Bytes> = None;
                                    let mut multi: Option<BytesMut> = None;
                                    let total_hint: usize =
                                        batches.iter().map(|(_, b)| b.len()).sum();

                                    for (off, batch_bytes) in batches {
                                        if batch_bytes.len() >= 61 && batch_bytes[16] == 2 {
                                            let attr = i16::from_be_bytes(
                                                batch_bytes[21..23].try_into().unwrap(),
                                            );
                                            let is_ctrl = (attr & 0x0020) != 0;
                                            let is_tx = (attr & 0x0010) != 0;
                                            let pid = i64::from_be_bytes(
                                                batch_bytes[39..47].try_into().unwrap(),
                                            );

                                            // 1. Never expose control batches to consumer applications
                                            if is_ctrl {
                                                continue;
                                            }

                                            // 2. ReadCommitted isolation level:
                                            if req.isolation_level == 1 {
                                                // Do not expose uncommitted batches at or beyond LSO
                                                if off >= lso {
                                                    continue;
                                                }
                                                // Do not expose messages from aborted transactions
                                                if is_tx
                                                    && aborted.iter().any(|&(apid, _)| apid == pid)
                                                {
                                                    continue;
                                                }
                                            }
                                        }
                                        if let Some(ref mut buf) = multi {
                                            buf.extend_from_slice(&batch_bytes);
                                        } else if let Some(first) = single.take() {
                                            let mut buf = BytesMut::with_capacity(
                                                total_hint.max(first.len() + batch_bytes.len()),
                                            );
                                            buf.extend_from_slice(&first);
                                            buf.extend_from_slice(&batch_bytes);
                                            multi = Some(buf);
                                        } else {
                                            single = Some(batch_bytes);
                                        }
                                    }
                                    let out_bytes = match (multi, single) {
                                        (Some(buf), _) => buf.freeze(),
                                        (None, Some(b)) => b,
                                        (None, None) => Bytes::new(),
                                    };
                                    (KafkaErrorCode::None, out_bytes)
                                }
                                Err(e) => {
                                    error!(
                                        "Failed to fetch records from {}-{}: {}",
                                        t.topic, p.partition, e
                                    );
                                    fetch_errors += 1;
                                    (KafkaErrorCode::UnknownServer, Bytes::new())
                                }
                            }
                        };

                        fetch_bytes += records_bytes.len() as u64;
                        let hw = partition.high_watermark();
                        let lso = partition.last_stable_offset();
                        let start_off = partition.log_start_offset();
                        part_log_starts.push(start_off);
                        let mut resp_part = FetchPartitionResponse {
                            partition_index: p.partition,
                            error_code: err,
                            high_watermark: hw,
                            last_stable_offset: lso,
                            records: records_bytes,
                        };
                        if let Some(codec) = configured_fetch_compression() {
                            let _ = resp_part.compress_with(codec);
                        }
                        part_responses.push(resp_part);
                    }

                    log_starts.push(part_log_starts);
                    topic_responses.push(FetchTopicResponse {
                        topic: t.topic,
                        partitions: part_responses,
                    });
                }

                if session_id > 0 {
                    let mut outcomes: Vec<(&str, i32, FetchPartitionOutcome)> = Vec::new();
                    for (t_idx, tr) in topic_responses.iter().enumerate() {
                        for (p_idx, pr) in tr.partitions.iter().enumerate() {
                            outcomes.push((
                                tr.topic.as_str(),
                                pr.partition_index,
                                FetchPartitionOutcome {
                                    has_records: !pr.records.is_empty(),
                                    high_watermark: pr.high_watermark,
                                    last_stable_offset: pr.last_stable_offset,
                                    log_start_offset: log_starts[t_idx][p_idx],
                                    error_code: pr.error_code,
                                },
                            ));
                        }
                    }
                    let mask = self.fetch_sessions.record_and_filter(
                        session_id,
                        is_incremental,
                        &outcomes,
                    );
                    if is_incremental {
                        let mut m_idx = 0usize;
                        for tr in &mut topic_responses {
                            let mut kept = Vec::with_capacity(tr.partitions.len());
                            for pr in tr.partitions.drain(..) {
                                if mask[m_idx] {
                                    kept.push(pr);
                                }
                                m_idx += 1;
                            }
                            tr.partitions = kept;
                        }
                        topic_responses.retain(|tr| !tr.partitions.is_empty());
                    }
                }

                self.metrics.record_fetch(fetch_bytes, fetch_errors);

                let resp = FetchResponse {
                    responses: topic_responses,
                    error_code: KafkaErrorCode::None,
                    session_id,
                    throttle_time_ms: 0,
                };
                resp.encode(out, header.api_version);
            }
            ApiKey::FindCoordinator => {
                let req = FindCoordinatorRequest::decode(body, header.api_version)?;
                let is_authorized = match req.key_type {
                    0 => self.authorizer.authorize(
                        principal,
                        client_host,
                        AclResourceType::Group,
                        &req.key,
                        AclOperation::Describe,
                    ),
                    1 => self.authorizer.authorize(
                        principal,
                        client_host,
                        AclResourceType::TransactionalId,
                        &req.key,
                        AclOperation::Describe,
                    ),
                    _ => true,
                };

                let (error_code, node_id, host, port) = if !is_authorized {
                    let err = match req.key_type {
                        0 => KafkaErrorCode::GroupAuthorizationFailed,
                        1 => KafkaErrorCode::TransactionalIdAuthorizationFailed,
                        _ => KafkaErrorCode::ClusterAuthorizationFailed,
                    };
                    (err, -1, String::new(), -1)
                } else if self
                    .cluster_coord
                    .as_ref()
                    .is_some_and(|cc| !cc.is_local_lease_valid())
                {
                    (
                        KafkaErrorCode::CoordinatorNotAvailable,
                        -1,
                        String::new(),
                        -1,
                    )
                } else {
                    let (cid, chost, cport) =
                        self.cluster_state.coordinator_broker_for_key(&req.key);
                    (KafkaErrorCode::None, cid, chost, cport)
                };

                let resp = FindCoordinatorResponse {
                    throttle_time_ms: 0,
                    error_code,
                    error_message: None,
                    node_id,
                    host,
                    port,
                };
                resp.encode(out, header.api_version);
            }
            ApiKey::ListOffsets => {
                let req = ListOffsetsRequest::decode(body, header.api_version)?;
                let mut topic_responses = Vec::with_capacity(req.topics.len());

                for t in req.topics {
                    let is_authorized = self.authorizer.authorize(
                        principal,
                        client_host,
                        AclResourceType::Topic,
                        &t.topic,
                        AclOperation::Describe,
                    );
                    let mut part_responses = Vec::with_capacity(t.partitions.len());
                    for p in t.partitions {
                        if !is_authorized {
                            part_responses.push(ListOffsetsPartitionResponse {
                                partition: p.partition,
                                error_code: KafkaErrorCode::TopicAuthorizationFailed,
                                timestamp: -1,
                                offset: -1,
                                leader_epoch: 0,
                            });
                            continue;
                        }
                        if !self.is_leader_with_valid_lease(&t.topic, p.partition) {
                            part_responses.push(ListOffsetsPartitionResponse {
                                partition: p.partition,
                                error_code: KafkaErrorCode::NotLeaderOrFollower,
                                timestamp: -1,
                                offset: -1,
                                leader_epoch: 0,
                            });
                            continue;
                        }

                        let partition = if self.cluster_coord.is_some() {
                            match self
                                .cluster_state
                                .get_partition_by_name(&t.topic, p.partition)
                            {
                                Some(part) => part,
                                None => {
                                    part_responses.push(ListOffsetsPartitionResponse {
                                        partition: p.partition,
                                        error_code: KafkaErrorCode::NotLeaderOrFollower,
                                        timestamp: -1,
                                        offset: -1,
                                        leader_epoch: 0,
                                    });
                                    continue;
                                }
                            }
                        } else {
                            self.cluster_state
                                .get_or_create_partition_by_name(&t.topic, p.partition)
                        };
                        let offset = if p.timestamp == -2 {
                            partition.log_start_offset()
                        } else {
                            partition.high_watermark()
                        };
                        let leader_epoch = self
                            .cluster_state
                            .partition_leader_epoch(&t.topic, p.partition);

                        part_responses.push(ListOffsetsPartitionResponse {
                            partition: p.partition,
                            error_code: KafkaErrorCode::None,
                            timestamp: -1,
                            offset,
                            leader_epoch,
                        });
                    }
                    topic_responses.push(ListOffsetsTopicResponse {
                        topic: t.topic,
                        partitions: part_responses,
                    });
                }

                let resp = ListOffsetsResponse {
                    throttle_time_ms: 0,
                    topics: topic_responses,
                };
                resp.encode(out, header.api_version);
            }
            ApiKey::OffsetCommit => {
                let req = OffsetCommitRequest::decode(body, header.api_version)?;
                let is_authorized = self.authorizer.authorize(
                    principal,
                    client_host,
                    AclResourceType::Group,
                    &req.group_id,
                    AclOperation::Read,
                );
                let is_coord = self.is_coordinator_with_valid_lease(&req.group_id);
                let mut topic_responses = Vec::with_capacity(req.topics.len());

                if !is_authorized || !is_coord {
                    let err_code = if !is_authorized {
                        KafkaErrorCode::GroupAuthorizationFailed
                    } else {
                        KafkaErrorCode::NotCoordinator
                    };
                    for t in req.topics {
                        let part_responses = t
                            .partitions
                            .into_iter()
                            .map(|p| OffsetCommitPartitionResponse {
                                partition: p.partition,
                                error_code: err_code,
                            })
                            .collect();
                        topic_responses.push(OffsetCommitTopicResponse {
                            topic: t.topic,
                            partitions: part_responses,
                        });
                    }
                } else {
                    // Hydrate existing S3 offsets before committing so local group state stays
                    // complete even if a partial commit arrives before OffsetFetch (NEW-C5).
                    self.hydrate_group_offsets_from_s3(&req.group_id);
                    // Persist committed offsets to S3 via CAS BEFORE updating local memory
                    // so failed S3 durability never silently acknowledges lost offsets.
                    let mut updates = std::collections::BTreeMap::new();
                    for t in &req.topics {
                        for p in &t.partitions {
                            updates
                                .insert(format!("{}:{}", t.topic, p.partition), p.committed_offset);
                        }
                    }
                    let s3_ok = match self.persist_group_offsets_to_s3(&req.group_id, &updates) {
                        Ok(()) => true,
                        Err(e) => {
                            error!(
                                "Failed to durably persist committed offsets for group '{}' to S3: {}",
                                req.group_id, e
                            );
                            false
                        }
                    };
                    for t in req.topics {
                        let mut part_responses = Vec::with_capacity(t.partitions.len());
                        for p in t.partitions {
                            if !s3_ok {
                                part_responses.push(OffsetCommitPartitionResponse {
                                    partition: p.partition,
                                    error_code: KafkaErrorCode::CoordinatorNotAvailable,
                                });
                                continue;
                            }
                            let tp = TopicPartition::new(&t.topic, p.partition);
                            self.coordinator
                                .commit_offset(&req.group_id, tp, p.committed_offset);

                            part_responses.push(OffsetCommitPartitionResponse {
                                partition: p.partition,
                                error_code: KafkaErrorCode::None,
                            });
                        }
                        topic_responses.push(OffsetCommitTopicResponse {
                            topic: t.topic,
                            partitions: part_responses,
                        });
                    }
                }

                let resp = OffsetCommitResponse {
                    throttle_time_ms: 0,
                    topics: topic_responses,
                };
                resp.encode(out, header.api_version);
            }
            ApiKey::OffsetFetch => {
                let req = OffsetFetchRequest::decode(body, header.api_version)?;
                let is_authorized = self.authorizer.authorize(
                    principal,
                    client_host,
                    AclResourceType::Group,
                    &req.group_id,
                    AclOperation::Describe,
                );
                if !is_authorized {
                    let resp = OffsetFetchResponse {
                        throttle_time_ms: 0,
                        topics: Vec::new(),
                        error_code: KafkaErrorCode::GroupAuthorizationFailed,
                    };
                    resp.encode(out, header.api_version);
                } else if !self.is_coordinator_with_valid_lease(&req.group_id) {
                    let resp = OffsetFetchResponse {
                        throttle_time_ms: 0,
                        topics: Vec::new(),
                        error_code: KafkaErrorCode::NotCoordinator,
                    };
                    resp.encode(out, header.api_version);
                } else {
                    self.hydrate_group_offsets_from_s3(&req.group_id);
                    let mut topic_responses = Vec::new();

                    if let Some(topics) = req.topics {
                        for t in topics {
                            let mut part_responses = Vec::with_capacity(t.partitions.len());
                            for p in t.partitions {
                                let tp = TopicPartition::new(&t.topic, p);
                                let off = self
                                    .coordinator
                                    .fetch_offset(&req.group_id, &tp)
                                    .unwrap_or(-1);

                                part_responses.push(OffsetFetchPartitionResponse {
                                    partition: p,
                                    offset: off,
                                    metadata: None,
                                    error_code: KafkaErrorCode::None,
                                });
                            }
                            topic_responses.push(OffsetFetchTopicResponse {
                                topic: t.topic,
                                partitions: part_responses,
                            });
                        }
                    } else {
                        for (topic, parts) in self.coordinator.fetch_all_offsets(&req.group_id) {
                            let part_responses = parts
                                .into_iter()
                                .map(|(partition, offset)| OffsetFetchPartitionResponse {
                                    partition,
                                    offset,
                                    metadata: None,
                                    error_code: KafkaErrorCode::None,
                                })
                                .collect();
                            topic_responses.push(OffsetFetchTopicResponse {
                                topic,
                                partitions: part_responses,
                            });
                        }
                    }

                    let resp = OffsetFetchResponse {
                        throttle_time_ms: 0,
                        topics: topic_responses,
                        error_code: KafkaErrorCode::None,
                    };
                    resp.encode(out, header.api_version);
                }
            }
            ApiKey::JoinGroup => {
                let req = JoinGroupRequest::decode(body, header.api_version)?;
                let is_authorized = self.authorizer.authorize(
                    principal,
                    client_host,
                    AclResourceType::Group,
                    &req.group_id,
                    AclOperation::Read,
                );
                let resp = if !is_authorized {
                    JoinGroupResponse {
                        throttle_time_ms: 0,
                        error_code: KafkaErrorCode::GroupAuthorizationFailed,
                        generation_id: -1,
                        protocol_name: String::new(),
                        leader: String::new(),
                        member_id: req.member_id,
                        members: Vec::new(),
                    }
                } else if !self.is_coordinator_with_valid_lease(&req.group_id) {
                    JoinGroupResponse {
                        throttle_time_ms: 0,
                        error_code: KafkaErrorCode::NotCoordinator,
                        generation_id: -1,
                        protocol_name: String::new(),
                        leader: String::new(),
                        member_id: req.member_id,
                        members: Vec::new(),
                    }
                } else {
                    let client_id = header.client_id.as_deref().unwrap_or("");
                    self.coordinator.join_group_sync(
                        &req,
                        header.api_version,
                        client_id,
                        client_host,
                    )
                };
                resp.encode(out, header.api_version);
            }
            ApiKey::SyncGroup => {
                let req = SyncGroupRequest::decode(body, header.api_version)?;
                let is_authorized = self.authorizer.authorize(
                    principal,
                    client_host,
                    AclResourceType::Group,
                    &req.group_id,
                    AclOperation::Read,
                );
                let resp = if !is_authorized {
                    SyncGroupResponse {
                        throttle_time_ms: 0,
                        error_code: KafkaErrorCode::GroupAuthorizationFailed,
                        assignment: Bytes::new(),
                    }
                } else if !self.is_coordinator_with_valid_lease(&req.group_id) {
                    SyncGroupResponse {
                        throttle_time_ms: 0,
                        error_code: KafkaErrorCode::NotCoordinator,
                        assignment: Bytes::new(),
                    }
                } else {
                    self.coordinator.sync_group_sync(&req)
                };
                resp.encode(out, header.api_version);
            }
            ApiKey::Heartbeat => {
                let req = HeartbeatRequest::decode(body, header.api_version)?;
                let is_authorized = self.authorizer.authorize(
                    principal,
                    client_host,
                    AclResourceType::Group,
                    &req.group_id,
                    AclOperation::Read,
                );
                let err = if !is_authorized {
                    KafkaErrorCode::GroupAuthorizationFailed
                } else if !self.is_coordinator_with_valid_lease(&req.group_id) {
                    KafkaErrorCode::NotCoordinator
                } else {
                    self.coordinator.handle_heartbeat(
                        &req.group_id,
                        req.generation_id,
                        &req.member_id,
                    )
                };
                let resp = HeartbeatResponse {
                    throttle_time_ms: 0,
                    error_code: err,
                };
                resp.encode(out, header.api_version);
            }
            ApiKey::LeaveGroup => {
                let req = LeaveGroupRequest::decode(body, header.api_version)?;
                let is_authorized = self.authorizer.authorize(
                    principal,
                    client_host,
                    AclResourceType::Group,
                    &req.group_id,
                    AclOperation::Read,
                );
                let resp = if !is_authorized || !self.is_coordinator_with_valid_lease(&req.group_id)
                {
                    let err_code = if !is_authorized {
                        KafkaErrorCode::GroupAuthorizationFailed
                    } else {
                        KafkaErrorCode::NotCoordinator
                    };
                    let members = req
                        .members
                        .into_iter()
                        .map(|m| LeaveGroupMemberResponse {
                            member_id: m.member_id,
                            group_instance_id: m.group_instance_id,
                            error_code: err_code,
                        })
                        .collect();
                    LeaveGroupResponse {
                        throttle_time_ms: 0,
                        error_code: err_code,
                        members,
                    }
                } else if header.api_version >= 3 {
                    let (error_code, members) = self
                        .coordinator
                        .handle_leave_group_members(&req.group_id, &req.members);
                    LeaveGroupResponse {
                        throttle_time_ms: 0,
                        error_code,
                        members,
                    }
                } else {
                    let err = self
                        .coordinator
                        .handle_leave_group(&req.group_id, &req.member_id);
                    LeaveGroupResponse {
                        throttle_time_ms: 0,
                        error_code: err,
                        members: Vec::new(),
                    }
                };
                resp.encode(out, header.api_version);
            }
            ApiKey::InitProducerId => {
                let req = InitProducerIdRequest::decode(body, header.api_version)?;
                let is_authorized = if let Some(ref txn_id) = req.transactional_id {
                    self.authorizer.authorize(
                        principal,
                        client_host,
                        AclResourceType::TransactionalId,
                        txn_id,
                        AclOperation::Write,
                    )
                } else {
                    true
                };
                let is_coord = match &req.transactional_id {
                    Some(tid) => self.is_coordinator_with_valid_lease(tid),
                    None => self
                        .cluster_coord
                        .as_ref()
                        .is_none_or(|cc| cc.is_local_lease_valid()),
                };

                let (error_code, producer_id, producer_epoch) = if !is_authorized {
                    (KafkaErrorCode::TransactionalIdAuthorizationFailed, -1, -1)
                } else if !is_coord {
                    (KafkaErrorCode::NotCoordinator, -1, -1)
                } else {
                    match self.txn_coordinator.init_producer_id(
                        req.transactional_id.as_deref(),
                        req.transaction_timeout_ms,
                    ) {
                        Ok((pid, ep)) => (KafkaErrorCode::None, pid, ep),
                        Err(code) => (code, -1, -1),
                    }
                };

                let resp = InitProducerIdResponse {
                    throttle_time_ms: 0,
                    error_code,
                    producer_id,
                    producer_epoch,
                };
                resp.encode(out, header.api_version);
            }
            ApiKey::AddPartitionsToTxn => {
                let req = AddPartitionsToTxnRequest::decode(body, header.api_version)?;
                let is_authorized = self.authorizer.authorize(
                    principal,
                    client_host,
                    AclResourceType::TransactionalId,
                    &req.transactional_id,
                    AclOperation::Write,
                );

                let overall_err = if !is_authorized {
                    KafkaErrorCode::TransactionalIdAuthorizationFailed
                } else if !self.is_coordinator_with_valid_lease(&req.transactional_id) {
                    KafkaErrorCode::NotCoordinator
                } else {
                    let mut all_tps = Vec::new();
                    for t in &req.topics {
                        for &p in &t.partitions {
                            all_tps.push(TopicPartition::new(&t.name, p));
                        }
                    }

                    match self.txn_coordinator.add_partitions_to_txn(
                        &req.transactional_id,
                        req.producer_id,
                        req.producer_epoch,
                        all_tps,
                    ) {
                        Ok(()) => KafkaErrorCode::None,
                        Err(code) => code,
                    }
                };

                let mut topic_results = Vec::with_capacity(req.topics.len());
                for t in req.topics {
                    let mut part_results = Vec::with_capacity(t.partitions.len());
                    for p in t.partitions {
                        part_results.push(AddPartitionsToTxnPartitionResult {
                            partition_index: p,
                            error_code: overall_err,
                        });
                    }
                    topic_results.push(AddPartitionsToTxnTopicResult {
                        name: t.name,
                        results: part_results,
                    });
                }

                let resp = AddPartitionsToTxnResponse {
                    throttle_time_ms: 0,
                    errors: topic_results,
                };
                resp.encode(out, header.api_version);
            }
            ApiKey::AddOffsetsToTxn => {
                let req = AddOffsetsToTxnRequest::decode(body, header.api_version)?;
                let is_authorized = self.authorizer.authorize(
                    principal,
                    client_host,
                    AclResourceType::TransactionalId,
                    &req.transactional_id,
                    AclOperation::Write,
                );

                let error_code = if !is_authorized {
                    KafkaErrorCode::TransactionalIdAuthorizationFailed
                } else if !self.is_coordinator_with_valid_lease(&req.transactional_id) {
                    KafkaErrorCode::NotCoordinator
                } else {
                    match self.txn_coordinator.add_offsets_to_txn(
                        &req.transactional_id,
                        req.producer_id,
                        req.producer_epoch,
                        &req.group_id,
                    ) {
                        Ok(()) => KafkaErrorCode::None,
                        Err(code) => code,
                    }
                };
                let resp = AddOffsetsToTxnResponse {
                    throttle_time_ms: 0,
                    error_code,
                };
                resp.encode(out, header.api_version);
            }
            ApiKey::EndTxn => {
                let req = EndTxnRequest::decode(body, header.api_version)?;
                let is_authorized = self.authorizer.authorize(
                    principal,
                    client_host,
                    AclResourceType::TransactionalId,
                    &req.transactional_id,
                    AclOperation::Write,
                );

                let error_code = if !is_authorized {
                    KafkaErrorCode::TransactionalIdAuthorizationFailed
                } else if !self.is_coordinator_with_valid_lease(&req.transactional_id) {
                    KafkaErrorCode::NotCoordinator
                } else {
                    match self.txn_coordinator.end_txn(
                        &req.transactional_id,
                        req.producer_id,
                        req.producer_epoch,
                        req.committed,
                        &self.cluster_state,
                    ) {
                        Ok(()) => KafkaErrorCode::None,
                        Err(code) => code,
                    }
                };
                let resp = EndTxnResponse {
                    throttle_time_ms: 0,
                    error_code,
                };
                resp.encode(out, header.api_version);
            }
            ApiKey::DescribeAcls => {
                let req = DescribeAclsRequest::decode(body, header.api_version)?;
                let is_authorized = self.authorizer.authorize(
                    principal,
                    client_host,
                    AclResourceType::Cluster,
                    "kafka-cluster",
                    AclOperation::Describe,
                );
                let (error_code, error_message, resources) = if !is_authorized {
                    (
                        KafkaErrorCode::ClusterAuthorizationFailed,
                        Some("Cluster authorization failed: Describe required on Cluster:kafka-cluster".into()),
                        Vec::new(),
                    )
                } else {
                    let res = self.authorizer.describe_acls(&req);
                    (KafkaErrorCode::None, None, res)
                };
                let resp = DescribeAclsResponse {
                    throttle_time_ms: 0,
                    error_code,
                    error_message,
                    resources,
                };
                resp.encode(out, header.api_version);
            }
            ApiKey::CreateAcls => {
                let req = CreateAclsRequest::decode(body, header.api_version)?;
                let is_authorized = self.authorizer.authorize(
                    principal,
                    client_host,
                    AclResourceType::Cluster,
                    "kafka-cluster",
                    AclOperation::Alter,
                );
                let results = if !is_authorized {
                    req.creations
                        .iter()
                        .map(|_| AclCreationResult {
                            error_code: KafkaErrorCode::ClusterAuthorizationFailed,
                            error_message: Some("Cluster authorization failed: Alter required on Cluster:kafka-cluster".into()),
                        })
                        .collect()
                } else {
                    self.authorizer.create_acls(&req.creations)
                };
                let resp = CreateAclsResponse {
                    throttle_time_ms: 0,
                    results,
                };
                resp.encode(out, header.api_version);
            }
            ApiKey::DeleteAcls => {
                let req = DeleteAclsRequest::decode(body, header.api_version)?;
                let is_authorized = self.authorizer.authorize(
                    principal,
                    client_host,
                    AclResourceType::Cluster,
                    "kafka-cluster",
                    AclOperation::Alter,
                );
                let filter_results = if !is_authorized {
                    req.filters
                        .iter()
                        .map(|_| DeleteAclsFilterResult {
                            error_code: KafkaErrorCode::ClusterAuthorizationFailed,
                            error_message: Some("Cluster authorization failed: Alter required on Cluster:kafka-cluster".into()),
                            matching_acls: Vec::new(),
                        })
                        .collect()
                } else {
                    self.authorizer.delete_acls(&req.filters)
                };
                let resp = DeleteAclsResponse {
                    throttle_time_ms: 0,
                    filter_results,
                };
                resp.encode(out, header.api_version);
            }
            ApiKey::CreateTopics => {
                let req = CreateTopicsRequest::decode(body, header.api_version)?;
                let mut results = Vec::with_capacity(req.topics.len());

                for t in req.topics {
                    let is_authorized = self.authorizer.authorize(
                        principal,
                        client_host,
                        AclResourceType::Topic,
                        &t.name,
                        AclOperation::Create,
                    ) || self.authorizer.authorize(
                        principal,
                        client_host,
                        AclResourceType::Cluster,
                        "kafka-cluster",
                        AclOperation::Create,
                    );

                    if !is_authorized {
                        results.push(CreatableTopicResult {
                            name: t.name,
                            error_code: KafkaErrorCode::TopicAuthorizationFailed,
                            error_message: Some(
                                "Topic authorization failed: Create required on Topic or Cluster"
                                    .into(),
                            ),
                        });
                        continue;
                    }

                    if req.validate_only {
                        let res = if t.name.is_empty()
                            || t.name == "."
                            || t.name == ".."
                            || t.name.len() > 249
                            || !t.name.chars().all(|c| {
                                c.is_ascii_alphanumeric() || c == '.' || c == '_' || c == '-'
                            }) {
                            (
                                KafkaErrorCode::InvalidTopicException,
                                Some("Invalid topic name".into()),
                            )
                        } else if self.cluster_state.has_topic(&t.name) {
                            (
                                KafkaErrorCode::TopicAlreadyExists,
                                Some("Topic already exists".into()),
                            )
                        } else if t.num_partitions <= 0 && t.num_partitions != -1 {
                            (
                                KafkaErrorCode::InvalidPartitions,
                                Some("Number of partitions must be positive".into()),
                            )
                        } else if t.replication_factor <= 0 && t.replication_factor != -1 {
                            (
                                KafkaErrorCode::InvalidReplicationFactor,
                                Some("Replication factor must be positive".into()),
                            )
                        } else {
                            (KafkaErrorCode::None, None)
                        };

                        results.push(CreatableTopicResult {
                            name: t.name,
                            error_code: res.0,
                            error_message: res.1,
                        });
                    } else {
                        let mut configs_map = HashMap::with_capacity(t.configs.len());
                        for c in t.configs {
                            if let Some(v) = c.value {
                                configs_map.insert(c.name, v);
                            }
                        }

                        let parts = if !t.assignments.is_empty() {
                            t.assignments.len() as i32
                        } else {
                            t.num_partitions
                        };

                        let create_res = if let Some(ref cc) = self.cluster_coord {
                            cc.create_topic_cas(
                                &self.cluster_state,
                                &t.name,
                                parts,
                                t.replication_factor,
                                configs_map,
                            )
                            .map(|_| ())
                        } else {
                            self.cluster_state.create_topic(
                                &t.name,
                                parts,
                                t.replication_factor,
                                configs_map,
                            )
                        };
                        match create_res {
                            Ok(()) => {
                                results.push(CreatableTopicResult {
                                    name: t.name,
                                    error_code: KafkaErrorCode::None,
                                    error_message: None,
                                });
                            }
                            Err(code) => {
                                let msg = match code {
                                    KafkaErrorCode::TopicAlreadyExists => "Topic already exists",
                                    KafkaErrorCode::InvalidTopicException => "Invalid topic name",
                                    KafkaErrorCode::InvalidPartitions => {
                                        "Number of partitions must be positive"
                                    }
                                    KafkaErrorCode::InvalidReplicationFactor => {
                                        "Replication factor must be positive"
                                    }
                                    _ => "Topic creation failed",
                                };
                                results.push(CreatableTopicResult {
                                    name: t.name,
                                    error_code: code,
                                    error_message: Some(msg.into()),
                                });
                            }
                        }
                    }
                }

                let resp = CreateTopicsResponse {
                    throttle_time_ms: 0,
                    topics: results,
                };
                resp.encode(out, header.api_version);
            }
            ApiKey::DeleteTopics => {
                let req = DeleteTopicsRequest::decode(body, header.api_version)?;
                let mut results = Vec::with_capacity(req.topic_names.len());

                for topic_name in req.topic_names {
                    let is_authorized = self.authorizer.authorize(
                        principal,
                        client_host,
                        AclResourceType::Topic,
                        &topic_name,
                        AclOperation::Delete,
                    ) || self.authorizer.authorize(
                        principal,
                        client_host,
                        AclResourceType::Cluster,
                        "kafka-cluster",
                        AclOperation::Delete,
                    );

                    if !is_authorized {
                        results.push(DeletableTopicResult {
                            name: topic_name,
                            error_code: KafkaErrorCode::TopicAuthorizationFailed,
                        });
                        continue;
                    }

                    let del_res = if let Some(ref cc) = self.cluster_coord {
                        cc.delete_topic_cas(&self.cluster_state, &topic_name)
                            .map(|_| ())
                    } else {
                        self.cluster_state.delete_topic(&topic_name)
                    };
                    match del_res {
                        Ok(()) => {
                            results.push(DeletableTopicResult {
                                name: topic_name,
                                error_code: KafkaErrorCode::None,
                            });
                        }
                        Err(code) => {
                            results.push(DeletableTopicResult {
                                name: topic_name,
                                error_code: code,
                            });
                        }
                    }
                }

                let resp = DeleteTopicsResponse {
                    throttle_time_ms: 0,
                    responses: results,
                };
                resp.encode(out, header.api_version);
            }
            ApiKey::DescribeConfigs => {
                let req = DescribeConfigsRequest::decode(body, header.api_version)?;
                if let Some(ref cc) = self.cluster_coord {
                    if req.resources.iter().any(|r| r.resource_type == 2) {
                        // Refresh read-only topology so AlterConfigs on another broker is
                        // immediately visible on DescribeConfigs (NEW-M2).
                        let _ = cc.refresh_topology_readonly(&self.cluster_state);
                    }
                }
                let mut results = Vec::with_capacity(req.resources.len());

                for res in req.resources {
                    let (is_auth, err_code) = match res.resource_type {
                        2 => {
                            let auth = self.authorizer.authorize(
                                principal,
                                client_host,
                                AclResourceType::Topic,
                                &res.resource_name,
                                AclOperation::DescribeConfigs,
                            ) || self.authorizer.authorize(
                                principal,
                                client_host,
                                AclResourceType::Cluster,
                                "kafka-cluster",
                                AclOperation::DescribeConfigs,
                            );
                            (auth, KafkaErrorCode::TopicAuthorizationFailed)
                        }
                        4 => {
                            let auth = self.authorizer.authorize(
                                principal,
                                client_host,
                                AclResourceType::Cluster,
                                "kafka-cluster",
                                AclOperation::DescribeConfigs,
                            );
                            (auth, KafkaErrorCode::ClusterAuthorizationFailed)
                        }
                        _ => (true, KafkaErrorCode::None),
                    };

                    if !is_auth {
                        results.push(DescribeConfigsResult {
                            error_code: err_code,
                            error_message: Some("Authorization failed for DescribeConfigs".into()),
                            resource_type: res.resource_type,
                            resource_name: res.resource_name,
                            configs: Vec::new(),
                        });
                        continue;
                    }

                    match res.resource_type {
                        2 => {
                            let keys_ref = res.configuration_keys.as_deref();
                            let mut desc_res = self
                                .cluster_state
                                .describe_topic_configs(&res.resource_name, keys_ref);
                            if desc_res == Err(KafkaErrorCode::UnknownTopicOrPartition) {
                                if let Some(ref cc) = self.cluster_coord {
                                    let _ = cc.refresh_topology_readonly(&self.cluster_state);
                                    desc_res = self
                                        .cluster_state
                                        .describe_topic_configs(&res.resource_name, keys_ref);
                                }
                            }
                            match desc_res {
                                Ok(configs) => {
                                    results.push(DescribeConfigsResult {
                                        error_code: KafkaErrorCode::None,
                                        error_message: None,
                                        resource_type: res.resource_type,
                                        resource_name: res.resource_name,
                                        configs,
                                    });
                                }
                                Err(err) => {
                                    results.push(DescribeConfigsResult {
                                        error_code: err,
                                        error_message: Some("Topic does not exist".into()),
                                        resource_type: res.resource_type,
                                        resource_name: res.resource_name,
                                        configs: Vec::new(),
                                    });
                                }
                            }
                        }
                        4 => {
                            let keys_ref = res.configuration_keys.as_deref();
                            let configs = self.cluster_state.describe_broker_configs(keys_ref);
                            results.push(DescribeConfigsResult {
                                error_code: KafkaErrorCode::None,
                                error_message: None,
                                resource_type: res.resource_type,
                                resource_name: res.resource_name,
                                configs,
                            });
                        }
                        _ => {
                            results.push(DescribeConfigsResult {
                                error_code: KafkaErrorCode::InvalidRequest,
                                error_message: Some(format!(
                                    "Unsupported resource type {}",
                                    res.resource_type
                                )),
                                resource_type: res.resource_type,
                                resource_name: res.resource_name,
                                configs: Vec::new(),
                            });
                        }
                    }
                }

                let resp = DescribeConfigsResponse {
                    throttle_time_ms: 0,
                    results,
                };
                resp.encode(out, header.api_version);
            }
            ApiKey::AlterConfigs => {
                let req = AlterConfigsRequest::decode(body, header.api_version)?;
                let mut responses = Vec::with_capacity(req.resources.len());

                for res in req.resources {
                    let (is_auth, err_code) = match res.resource_type {
                        2 => {
                            let auth = self.authorizer.authorize(
                                principal,
                                client_host,
                                AclResourceType::Topic,
                                &res.resource_name,
                                AclOperation::AlterConfigs,
                            ) || self.authorizer.authorize(
                                principal,
                                client_host,
                                AclResourceType::Cluster,
                                "kafka-cluster",
                                AclOperation::AlterConfigs,
                            );
                            (auth, KafkaErrorCode::TopicAuthorizationFailed)
                        }
                        4 => {
                            let auth = self.authorizer.authorize(
                                principal,
                                client_host,
                                AclResourceType::Cluster,
                                "kafka-cluster",
                                AclOperation::AlterConfigs,
                            );
                            (auth, KafkaErrorCode::ClusterAuthorizationFailed)
                        }
                        _ => (true, KafkaErrorCode::None),
                    };

                    if !is_auth {
                        responses.push(AlterConfigsResourceResponse {
                            error_code: err_code,
                            error_message: Some("Authorization failed for AlterConfigs".into()),
                            resource_type: res.resource_type,
                            resource_name: res.resource_name,
                        });
                        continue;
                    }

                    match res.resource_type {
                        2 => {
                            if req.validate_only {
                                if !self.cluster_state.has_topic(&res.resource_name) {
                                    if let Some(ref cc) = self.cluster_coord {
                                        let _ = cc.refresh_topology_readonly(&self.cluster_state);
                                    }
                                }
                                if !self.cluster_state.has_topic(&res.resource_name) {
                                    responses.push(AlterConfigsResourceResponse {
                                        error_code: KafkaErrorCode::UnknownTopicOrPartition,
                                        error_message: Some("Topic does not exist".into()),
                                        resource_type: res.resource_type,
                                        resource_name: res.resource_name,
                                    });
                                } else {
                                    responses.push(AlterConfigsResourceResponse {
                                        error_code: KafkaErrorCode::None,
                                        error_message: None,
                                        resource_type: res.resource_type,
                                        resource_name: res.resource_name,
                                    });
                                }
                            } else {
                                let configs_to_update: Vec<(String, Option<String>)> =
                                    res.configs.into_iter().map(|c| (c.name, c.value)).collect();
                                let alter_res = if let Some(ref cc) = self.cluster_coord {
                                    // Linearizable S3-CAS path validates topic existence directly against S3.
                                    cc.alter_topic_configs_cas(
                                        &self.cluster_state,
                                        &res.resource_name,
                                        &configs_to_update,
                                    )
                                    .map(|_| ())
                                } else {
                                    self.cluster_state.update_topic_configs(
                                        &res.resource_name,
                                        &configs_to_update,
                                    )
                                };
                                match alter_res {
                                    Ok(()) => {
                                        responses.push(AlterConfigsResourceResponse {
                                            error_code: KafkaErrorCode::None,
                                            error_message: None,
                                            resource_type: res.resource_type,
                                            resource_name: res.resource_name,
                                        });
                                    }
                                    Err(code) => {
                                        let msg = if code == KafkaErrorCode::UnknownTopicOrPartition
                                        {
                                            "Topic does not exist"
                                        } else {
                                            "Failed to update topic configs"
                                        };
                                        responses.push(AlterConfigsResourceResponse {
                                            error_code: code,
                                            error_message: Some(msg.into()),
                                            resource_type: res.resource_type,
                                            resource_name: res.resource_name,
                                        });
                                    }
                                }
                            }
                        }
                        4 => {
                            responses.push(AlterConfigsResourceResponse {
                                error_code: KafkaErrorCode::None,
                                error_message: None,
                                resource_type: res.resource_type,
                                resource_name: res.resource_name,
                            });
                        }
                        _ => {
                            responses.push(AlterConfigsResourceResponse {
                                error_code: KafkaErrorCode::InvalidRequest,
                                error_message: Some(format!(
                                    "Unsupported resource type {}",
                                    res.resource_type
                                )),
                                resource_type: res.resource_type,
                                resource_name: res.resource_name,
                            });
                        }
                    }
                }

                let resp = AlterConfigsResponse {
                    throttle_time_ms: 0,
                    responses,
                };
                resp.encode(out, header.api_version);
            }
            ApiKey::ListGroups => {
                let _req = ListGroupsRequest::decode(body, header.api_version)?;
                let is_authorized = self.authorizer.authorize(
                    principal,
                    client_host,
                    AclResourceType::Cluster,
                    "kafka-cluster",
                    AclOperation::Describe,
                );

                let (error_code, groups) = if !is_authorized {
                    (KafkaErrorCode::ClusterAuthorizationFailed, Vec::new())
                } else {
                    let raw_groups = self.coordinator.list_groups();
                    let groups = raw_groups
                        .into_iter()
                        .map(|(group_id, protocol_type)| oxidemq_protocol::ListedGroup {
                            group_id,
                            protocol_type,
                        })
                        .collect();
                    (KafkaErrorCode::None, groups)
                };

                let resp = ListGroupsResponse {
                    throttle_time_ms: 0,
                    error_code,
                    groups,
                };
                resp.encode(out, header.api_version);
            }
            ApiKey::DescribeGroups => {
                let req = DescribeGroupsRequest::decode(body, header.api_version)?;
                let mut groups_to_query = Vec::new();
                let mut results = Vec::new();

                for gid in req.groups {
                    let is_authorized = self.authorizer.authorize(
                        principal,
                        client_host,
                        AclResourceType::Group,
                        &gid,
                        AclOperation::Describe,
                    ) || self.authorizer.authorize(
                        principal,
                        client_host,
                        AclResourceType::Cluster,
                        "kafka-cluster",
                        AclOperation::Describe,
                    );

                    if !is_authorized {
                        results.push(oxidemq_protocol::DescribedGroup {
                            error_code: KafkaErrorCode::GroupAuthorizationFailed,
                            group_id: gid,
                            group_state: String::new(),
                            protocol_type: String::new(),
                            protocol_data: String::new(),
                            members: Vec::new(),
                        });
                    } else if !self.is_coordinator_with_valid_lease(&gid) {
                        results.push(oxidemq_protocol::DescribedGroup {
                            error_code: KafkaErrorCode::NotCoordinator,
                            group_id: gid,
                            group_state: String::new(),
                            protocol_type: String::new(),
                            protocol_data: String::new(),
                            members: Vec::new(),
                        });
                    } else {
                        groups_to_query.push(gid);
                    }
                }

                let described = self.coordinator.describe_groups(&groups_to_query);
                results.extend(described);

                let resp = DescribeGroupsResponse {
                    throttle_time_ms: 0,
                    groups: results,
                };
                resp.encode(out, header.api_version);
            }
            ApiKey::DeleteGroups => {
                let req = DeleteGroupsRequest::decode(body, header.api_version)?;
                let mut groups_to_delete = Vec::new();
                let mut results = Vec::with_capacity(req.groups_names.len());

                for gid in req.groups_names {
                    let is_authorized = self.authorizer.authorize(
                        principal,
                        client_host,
                        AclResourceType::Group,
                        &gid,
                        AclOperation::Delete,
                    ) || self.authorizer.authorize(
                        principal,
                        client_host,
                        AclResourceType::Cluster,
                        "kafka-cluster",
                        AclOperation::Delete,
                    );

                    if !is_authorized {
                        results.push(DeletableGroupResult {
                            group_id: gid,
                            error_code: KafkaErrorCode::GroupAuthorizationFailed,
                        });
                    } else if !self.is_coordinator_with_valid_lease(&gid) {
                        results.push(DeletableGroupResult {
                            group_id: gid,
                            error_code: KafkaErrorCode::NotCoordinator,
                        });
                    } else {
                        // Hydrate from S3 first so a dormant group with offsets in S3 is known.
                        self.hydrate_group_offsets_from_s3(&gid);
                        groups_to_delete.push(gid);
                    }
                }

                let del_results = self.coordinator.delete_groups(&groups_to_delete);
                for (group_id, error_code) in del_results {
                    if error_code == KafkaErrorCode::None {
                        if let Some(ref cc) = self.cluster_coord {
                            let _ = cc.delete_group_offsets(&group_id);
                        }
                    }
                    results.push(DeletableGroupResult {
                        group_id,
                        error_code,
                    });
                }

                let resp = DeleteGroupsResponse {
                    throttle_time_ms: 0,
                    results,
                };
                resp.encode(out, header.api_version);
            }
            ApiKey::DeleteRecords => {
                let req = DeleteRecordsRequest::decode(body, header.api_version)?;
                let mut topic_results = Vec::with_capacity(req.topics.len());

                for t in req.topics {
                    let is_authorized = self.authorizer.authorize(
                        principal,
                        client_host,
                        AclResourceType::Topic,
                        &t.name,
                        AclOperation::Delete,
                    ) || self.authorizer.authorize(
                        principal,
                        client_host,
                        AclResourceType::Cluster,
                        "kafka-cluster",
                        AclOperation::Delete,
                    );

                    let mut part_results = Vec::with_capacity(t.partitions.len());
                    for p in t.partitions {
                        if !is_authorized {
                            part_results.push(DeleteRecordsPartitionResult {
                                partition_index: p.partition_index,
                                low_watermark: -1,
                                error_code: KafkaErrorCode::TopicAuthorizationFailed,
                            });
                            continue;
                        }
                        if !self.is_leader_with_valid_lease(&t.name, p.partition_index) {
                            part_results.push(DeleteRecordsPartitionResult {
                                partition_index: p.partition_index,
                                low_watermark: -1,
                                error_code: KafkaErrorCode::NotLeaderOrFollower,
                            });
                            continue;
                        }

                        let tp = TopicPartition::new(&t.name, p.partition_index);
                        match self.cluster_state.delete_records(&tp, p.offset) {
                            Ok(new_lw) => {
                                part_results.push(DeleteRecordsPartitionResult {
                                    partition_index: p.partition_index,
                                    low_watermark: new_lw,
                                    error_code: KafkaErrorCode::None,
                                });
                            }
                            Err(err) => {
                                part_results.push(DeleteRecordsPartitionResult {
                                    partition_index: p.partition_index,
                                    low_watermark: -1,
                                    error_code: err,
                                });
                            }
                        }
                    }
                    topic_results.push(DeleteRecordsTopicResult {
                        name: t.name,
                        partitions: part_results,
                    });
                }

                let resp = DeleteRecordsResponse {
                    throttle_time_ms: 0,
                    topics: topic_results,
                };
                resp.encode(out, header.api_version);
            }
            ApiKey::CreatePartitions => {
                let req = CreatePartitionsRequest::decode(body, header.api_version)?;
                let mut results = Vec::with_capacity(req.topic_partitions.len());

                for t in req.topic_partitions {
                    let is_authorized = self.authorizer.authorize(
                        principal,
                        client_host,
                        AclResourceType::Topic,
                        &t.name,
                        AclOperation::Alter,
                    ) || self.authorizer.authorize(
                        principal,
                        client_host,
                        AclResourceType::Cluster,
                        "kafka-cluster",
                        AclOperation::Alter,
                    );

                    if !is_authorized {
                        results.push(CreatePartitionsTopicResult {
                            name: t.name,
                            error_code: KafkaErrorCode::TopicAuthorizationFailed,
                            error_message: Some(
                                "Topic authorization failed: Alter required on Topic or Cluster"
                                    .into(),
                            ),
                        });
                        continue;
                    }

                    let cp_res = if let Some(ref cc) = self.cluster_coord {
                        if req.validate_only {
                            let _ = cc.refresh_topology_readonly(&self.cluster_state);
                            self.cluster_state.create_partitions(
                                &t.name,
                                t.count,
                                t.assignments.as_deref(),
                                true,
                            )
                        } else {
                            if let Some(assigns) = t.assignments.as_deref() {
                                let _ = cc.refresh_topology_readonly(&self.cluster_state);
                                if let Err(code) = self.cluster_state.create_partitions(
                                    &t.name,
                                    t.count,
                                    Some(assigns),
                                    true,
                                ) {
                                    results.push(CreatePartitionsTopicResult {
                                        name: t.name,
                                        error_code: code,
                                        error_message: Some(
                                            "Invalid partition replica assignments".into(),
                                        ),
                                    });
                                    continue;
                                }
                            }
                            cc.create_partitions_cas(&self.cluster_state, &t.name, t.count)
                                .map(|_| ())
                        }
                    } else {
                        self.cluster_state.create_partitions(
                            &t.name,
                            t.count,
                            t.assignments.as_deref(),
                            req.validate_only,
                        )
                    };
                    match cp_res {
                        Ok(()) => {
                            results.push(CreatePartitionsTopicResult {
                                name: t.name,
                                error_code: KafkaErrorCode::None,
                                error_message: None,
                            });
                        }
                        Err(err) => {
                            let msg = match err {
                                KafkaErrorCode::UnknownTopicOrPartition => "Topic does not exist",
                                KafkaErrorCode::InvalidPartitions => {
                                    "Number of partitions must be greater than existing number of partitions"
                                }
                                KafkaErrorCode::InvalidRequest => {
                                    "Invalid partition replica assignments"
                                }
                                _ => "Failed to expand partitions",
                            };
                            results.push(CreatePartitionsTopicResult {
                                name: t.name,
                                error_code: err,
                                error_message: Some(msg.into()),
                            });
                        }
                    }
                }

                let resp = CreatePartitionsResponse {
                    throttle_time_ms: 0,
                    results,
                };
                resp.encode(out, header.api_version);
            }
            ApiKey::ConsumerGroupHeartbeat => {
                let req = ConsumerGroupHeartbeatRequest::decode(body, header.api_version)?;
                let is_authorized = self.authorizer.authorize(
                    principal,
                    client_host,
                    AclResourceType::Group,
                    &req.group_id,
                    AclOperation::Read,
                );
                let resp = if !is_authorized {
                    ConsumerGroupHeartbeatResponse {
                        throttle_time_ms: 0,
                        error_code: KafkaErrorCode::GroupAuthorizationFailed,
                        error_message: Some("Group authorization failed".into()),
                        member_id: if req.member_id.is_empty() {
                            None
                        } else {
                            Some(req.member_id)
                        },
                        member_epoch: req.member_epoch,
                        heartbeat_interval_ms: 1_000,
                        assignment: None,
                    }
                } else if !self.is_coordinator_with_valid_lease(&req.group_id) {
                    ConsumerGroupHeartbeatResponse {
                        throttle_time_ms: 0,
                        error_code: KafkaErrorCode::NotCoordinator,
                        error_message: Some("Broker is not the coordinator for this group".into()),
                        member_id: if req.member_id.is_empty() {
                            None
                        } else {
                            Some(req.member_id)
                        },
                        member_epoch: req.member_epoch,
                        heartbeat_interval_ms: 1_000,
                        assignment: None,
                    }
                } else {
                    let client_id = header.client_id.as_deref().unwrap_or("");
                    self.coordinator.handle_consumer_group_heartbeat(
                        &req,
                        &self.cluster_state,
                        client_id,
                        client_host,
                    )
                };
                resp.encode(out, header.api_version);
            }
        }

        Ok(())
    }

    /// Handles a raw 4-byte length-prefixed frame.
    /// Returns the length-prefixed response frame.
    #[optimize(speed)]
    pub fn handle_frame(&self, frame: Bytes) -> Result<BytesMut> {
        let mut session = ConnectionAuthState::Authenticated {
            principal: "ANONYMOUS".to_string(),
        };
        self.handle_connection_frame(&mut session, frame)
    }

    /// Handles a raw 4-byte length-prefixed frame within an active connection session.
    #[optimize(speed)]
    pub fn handle_connection_frame(
        &self,
        session: &mut ConnectionAuthState,
        frame: Bytes,
    ) -> Result<BytesMut> {
        let mut out = BytesMut::with_capacity(1028);
        self.handle_connection_frame_into(session, frame, &mut out)?;
        Ok(out)
    }

    #[optimize(speed)]
    fn handle_connection_frame_into(
        &self,
        session: &mut ConnectionAuthState,
        mut frame: Bytes,
        out: &mut BytesMut,
    ) -> Result<()> {
        let header = RequestHeader::decode(&mut frame)?;
        trace!(
            "Received Kafka request api_key={:?} version={} corr_id={}",
            header.api_key,
            header.api_version,
            header.correlation_id
        );

        let start = out.len();
        out.put_i32(0);
        self.handle_connection_request_into(session, &header, &mut frame, out)?;
        let payload_len = (out.len() - start - 4) as i32;
        out[start..start + 4].copy_from_slice(&payload_len.to_be_bytes());
        Ok(())
    }

    /// High-throughput async Fetch handler for live TCP connections:
    /// 1. Resolves hot Tier 1 `LogCache` / Tier 2 `BlockCache` partitions synchronously (0 µs).
    /// 2. Fans out cold S3 misses concurrently via `spawn_blocking` (off Tokio worker threads).
    /// 3. Streams the `FetchResponse` directly from cached `Bytes` slices using vectored `writev`
    ///    with zero userspace payload copies and zero multi-megabyte buffer allocations.
    #[optimize(speed)]
    async fn handle_fetch_frame_async_vectored<S: AsyncWrite + Unpin>(
        &self,
        session: &mut ConnectionAuthState,
        mut frame: Bytes,
        headers: &mut BytesMut,
        stream: &mut S,
    ) -> Result<()> {
        let header = RequestHeader::decode(&mut frame)?;
        trace!(
            "Received vectored Fetch request version={} corr_id={}",
            header.api_version,
            header.correlation_id
        );

        self.metrics.record_request();

        if self.authenticator.is_sasl_required() && !session.is_authenticated() {
            return Err(OxideMqError::Protocol(format!(
                "Rejected unauthenticated request {:?}: SASL authentication required on this broker",
                header.api_key
            )));
        }

        let principal = session.principal().unwrap_or("ANONYMOUS");
        let client_host = "*";
        let req = FetchRequest::decode(&mut frame, header.api_version)?;

        let (session_id, is_incremental, effective_topics) =
            match self.fetch_sessions.prepare(header.api_version, &req) {
                PreparedFetchSession::Error(err_code) => {
                    headers.clear();
                    headers.put_i32(0);
                    ResponseHeader::new(header.correlation_id).encode(headers);
                    if header.api_version >= 1 {
                        headers.put_i32(0); // throttle_time_ms
                    }
                    if header.api_version >= 7 {
                        headers.put_i16(err_code.code());
                        headers.put_i32(0); // session_id
                    }
                    headers.put_i32(0); // empty responses
                    let frame_len = (headers.len() - 4) as i32;
                    headers[0..4].copy_from_slice(&frame_len.to_be_bytes());
                    self.metrics.record_fetch(0, 1);
                    stream.write_all(headers).await?;
                    stream.flush().await?;
                    return Ok(());
                }
                PreparedFetchSession::Execute {
                    session_id,
                    is_incremental,
                    topics,
                } => (session_id, is_incremental, topics),
            };
        if is_incremental {
            self.metrics.record_fetch_incremental();
        }

        let fault = self.chaos.check_fault(FaultTarget::Fetch);
        let compression = configured_fetch_compression();

        struct ResolvedPartition {
            partition_index: i32,
            error_code: KafkaErrorCode,
            high_watermark: i64,
            last_stable_offset: i64,
            log_start_offset: i64,
            batches: Vec<Bytes>,
            fetch_offset: i64,
            part_budget: usize,
            partition: Option<Arc<crate::partition::Partition>>,
        }

        struct ResolvedTopic {
            topic: String,
            partitions: Vec<ResolvedPartition>,
        }

        let mut resolved_topics: Vec<ResolvedTopic> = Vec::with_capacity(effective_topics.len());
        let mut cold_misses: Vec<(usize, usize, Arc<crate::partition::Partition>, i64, usize)> =
            Vec::new();
        let mut remaining_response_bytes: usize = if req.max_bytes > 0 {
            req.max_bytes as usize
        } else {
            usize::MAX
        };
        let mut accumulated_bytes: usize = 0;
        let mut fetch_errors: u64 = 0;

        for (t_idx, t) in effective_topics.into_iter().enumerate() {
            let is_topic_authorized = self.authorizer.authorize(
                principal,
                client_host,
                AclResourceType::Topic,
                &t.topic,
                AclOperation::Read,
            );
            let mut parts_out = Vec::with_capacity(t.partitions.len());
            for (p_idx, p) in t.partitions.into_iter().enumerate() {
                if !is_topic_authorized {
                    fetch_errors += 1;
                    parts_out.push(ResolvedPartition {
                        partition_index: p.partition,
                        error_code: KafkaErrorCode::TopicAuthorizationFailed,
                        high_watermark: -1,
                        last_stable_offset: -1,
                        log_start_offset: -1,
                        batches: Vec::new(),
                        fetch_offset: p.fetch_offset,
                        part_budget: 0,
                        partition: None,
                    });
                    continue;
                }
                if !self.is_leader_with_valid_lease(&t.topic, p.partition) {
                    fetch_errors += 1;
                    parts_out.push(ResolvedPartition {
                        partition_index: p.partition,
                        error_code: KafkaErrorCode::NotLeaderOrFollower,
                        high_watermark: -1,
                        last_stable_offset: -1,
                        log_start_offset: -1,
                        batches: Vec::new(),
                        fetch_offset: p.fetch_offset,
                        part_budget: 0,
                        partition: None,
                    });
                    continue;
                }

                let partition = if self.cluster_coord.is_some() {
                    match self
                        .cluster_state
                        .get_partition_by_name(&t.topic, p.partition)
                    {
                        Some(part) => part,
                        None => {
                            fetch_errors += 1;
                            parts_out.push(ResolvedPartition {
                                partition_index: p.partition,
                                error_code: KafkaErrorCode::NotLeaderOrFollower,
                                high_watermark: -1,
                                last_stable_offset: -1,
                                log_start_offset: -1,
                                batches: Vec::new(),
                                fetch_offset: p.fetch_offset,
                                part_budget: 0,
                                partition: None,
                            });
                            continue;
                        }
                    }
                } else {
                    self.cluster_state
                        .get_or_create_partition_by_name(&t.topic, p.partition)
                };

                if let Err(e) = &fault {
                    error!(
                        "Chaos fault injected on Fetch for {}-{}: {}",
                        t.topic, p.partition, e
                    );
                    fetch_errors += 1;
                    parts_out.push(ResolvedPartition {
                        partition_index: p.partition,
                        error_code: KafkaErrorCode::UnknownServer,
                        high_watermark: partition.high_watermark(),
                        last_stable_offset: partition.last_stable_offset(),
                        log_start_offset: partition.log_start_offset(),
                        batches: Vec::new(),
                        fetch_offset: p.fetch_offset,
                        part_budget: 0,
                        partition: None,
                    });
                    continue;
                }

                let start_off = partition.log_start_offset();
                let hw = partition.high_watermark();
                if p.fetch_offset < start_off || p.fetch_offset > hw {
                    parts_out.push(ResolvedPartition {
                        partition_index: p.partition,
                        error_code: KafkaErrorCode::OffsetOutOfRange,
                        high_watermark: hw,
                        last_stable_offset: partition.last_stable_offset(),
                        log_start_offset: start_off,
                        batches: Vec::new(),
                        fetch_offset: p.fetch_offset,
                        part_budget: 0,
                        partition: None,
                    });
                    continue;
                }

                let part_budget = if accumulated_bytes > 0 {
                    (p.partition_max_bytes.max(0) as usize).min(remaining_response_bytes)
                } else {
                    p.partition_max_bytes.max(0) as usize
                };

                if accumulated_bytes > 0 && part_budget == 0 {
                    parts_out.push(ResolvedPartition {
                        partition_index: p.partition,
                        error_code: KafkaErrorCode::None,
                        high_watermark: hw,
                        last_stable_offset: partition.last_stable_offset(),
                        log_start_offset: start_off,
                        batches: Vec::new(),
                        fetch_offset: p.fetch_offset,
                        part_budget: 0,
                        partition: Some(partition),
                    });
                    continue;
                }

                if let Some(cached) = partition.try_read_records_cached(p.fetch_offset, part_budget)
                {
                    let batches = filter_fetch_batches(cached, req.isolation_level, &partition);
                    let bytes_len: usize = batches.iter().map(|b| b.len()).sum();
                    if bytes_len > 0 {
                        accumulated_bytes = accumulated_bytes.saturating_add(bytes_len);
                        remaining_response_bytes =
                            remaining_response_bytes.saturating_sub(bytes_len);
                    }
                    parts_out.push(ResolvedPartition {
                        partition_index: p.partition,
                        error_code: KafkaErrorCode::None,
                        high_watermark: partition.high_watermark(),
                        last_stable_offset: partition.last_stable_offset(),
                        log_start_offset: partition.log_start_offset(),
                        batches,
                        fetch_offset: p.fetch_offset,
                        part_budget,
                        partition: Some(partition),
                    });
                } else {
                    // Cold S3 miss: defer to concurrent `spawn_blocking` fan-out.
                    parts_out.push(ResolvedPartition {
                        partition_index: p.partition,
                        error_code: KafkaErrorCode::None,
                        high_watermark: hw,
                        last_stable_offset: partition.last_stable_offset(),
                        log_start_offset: start_off,
                        batches: Vec::new(),
                        fetch_offset: p.fetch_offset,
                        part_budget,
                        partition: Some(Arc::clone(&partition)),
                    });
                    cold_misses.push((t_idx, p_idx, partition, p.fetch_offset, part_budget));
                }
            }
            resolved_topics.push(ResolvedTopic {
                topic: t.topic,
                partitions: parts_out,
            });
        }

        // Fan out all cold S3 partition reads concurrently off Tokio worker threads.
        if cold_misses.len() == 1 {
            let (t_idx, p_idx, partition, fetch_offset, part_budget) =
                cold_misses.into_iter().next().unwrap();
            let part_clone = Arc::clone(&partition);
            let res = tokio::task::spawn_blocking(move || {
                part_clone.read_records(fetch_offset, part_budget)
            })
            .await
            .map_err(|e| OxideMqError::Storage(format!("Cold fetch join error: {}", e)))?;
            let rt = &mut resolved_topics[t_idx];
            let rp = &mut rt.partitions[p_idx];
            match res {
                Ok(raw_batches) => {
                    rp.batches = filter_fetch_batches(raw_batches, req.isolation_level, &partition);
                    let bytes_len: usize = rp.batches.iter().map(|b| b.len()).sum();
                    accumulated_bytes = accumulated_bytes.saturating_add(bytes_len);
                    rp.high_watermark = partition.high_watermark();
                    rp.last_stable_offset = partition.last_stable_offset();
                    rp.log_start_offset = partition.log_start_offset();
                }
                Err(e) => {
                    error!(
                        "Failed to fetch records from {}-{}: {}",
                        rt.topic, rp.partition_index, e
                    );
                    fetch_errors += 1;
                    rp.error_code = KafkaErrorCode::UnknownServer;
                }
            }
        } else if cold_misses.len() > 1 {
            let mut join_set = tokio::task::JoinSet::new();
            for (t_idx, p_idx, partition, fetch_offset, part_budget) in cold_misses {
                let part_clone = Arc::clone(&partition);
                join_set.spawn_blocking(move || {
                    let res = part_clone.read_records(fetch_offset, part_budget);
                    (t_idx, p_idx, part_clone, res)
                });
            }
            while let Some(joined) = join_set.join_next().await {
                let (t_idx, p_idx, partition, res) = joined
                    .map_err(|e| OxideMqError::Storage(format!("Cold fetch join error: {}", e)))?;
                let rt = &mut resolved_topics[t_idx];
                let rp = &mut rt.partitions[p_idx];
                match res {
                    Ok(raw_batches) => {
                        rp.batches =
                            filter_fetch_batches(raw_batches, req.isolation_level, &partition);
                        let bytes_len: usize = rp.batches.iter().map(|b| b.len()).sum();
                        accumulated_bytes = accumulated_bytes.saturating_add(bytes_len);
                        rp.high_watermark = partition.high_watermark();
                        rp.last_stable_offset = partition.last_stable_offset();
                        rp.log_start_offset = partition.log_start_offset();
                    }
                    Err(e) => {
                        error!(
                            "Failed to fetch records from {}-{}: {}",
                            rt.topic, rp.partition_index, e
                        );
                        fetch_errors += 1;
                        rp.error_code = KafkaErrorCode::UnknownServer;
                    }
                }
            }
        }

        // Async Fetch long-polling (`max_wait_ms` / `min_bytes`):
        // When caught up and `accumulated_bytes < min_bytes`, sleep until any requested
        // partition receives a new batch (sub-millisecond wakeup via S3Stream::hw_notify)
        // or `max_wait_ms` expires. Zero overhead when data is already ready.
        let min_bytes = req.min_bytes.max(1) as usize;
        let max_wait_ms = req.max_wait_ms.clamp(0, 30_000) as u64;
        if accumulated_bytes < min_bytes && max_wait_ms > 0 && fetch_errors == 0 {
            let mut wait_targets: Vec<(usize, usize, Arc<crate::partition::Partition>, i64)> =
                Vec::new();
            for (t_idx, rt) in resolved_topics.iter().enumerate() {
                for (p_idx, rp) in rt.partitions.iter().enumerate() {
                    if rp.error_code == KafkaErrorCode::None && rp.part_budget > 0 {
                        if let Some(ref part) = rp.partition {
                            let seen_hw = part.cached_high_watermark().max(rp.fetch_offset);
                            wait_targets.push((t_idx, p_idx, Arc::clone(part), seen_hw));
                        }
                    }
                }
            }

            if !wait_targets.is_empty() {
                self.metrics.record_fetch_long_poll();
                let deadline =
                    tokio::time::Instant::now() + std::time::Duration::from_millis(max_wait_ms);

                while accumulated_bytes < min_bytes {
                    // Fail fast if this broker lost leadership or lease expired while waiting (H1).
                    let mut demoted_any = false;
                    for &(t_idx, p_idx, _, _) in &wait_targets {
                        let topic_name = resolved_topics[t_idx].topic.as_str();
                        let part_id = resolved_topics[t_idx].partitions[p_idx].partition_index;
                        if !self.is_leader_with_valid_lease(topic_name, part_id) {
                            let rp = &mut resolved_topics[t_idx].partitions[p_idx];
                            rp.error_code = KafkaErrorCode::NotLeaderOrFollower;
                            rp.high_watermark = -1;
                            rp.last_stable_offset = -1;
                            rp.log_start_offset = -1;
                            rp.batches.clear();
                            fetch_errors += 1;
                            demoted_any = true;
                        }
                    }
                    if demoted_any {
                        break;
                    }

                    let has_immediate = wait_targets
                        .iter()
                        .any(|(_, _, part, seen_hw)| part.cached_high_watermark() > *seen_hw);

                    if !has_immediate {
                        let guards: Vec<_> = wait_targets
                            .iter()
                            .map(|(_, _, part, _)| part.register_hw_waiter())
                            .collect();
                        let mut futures: Vec<_> =
                            guards.iter().map(|g| Box::pin(g.notified())).collect();
                        for f in &mut futures {
                            f.as_mut().enable();
                        }

                        // Dekker re-check after enabling all Notified waiters (zero lost wakeups
                        // for both newly appended records AND leadership demotion!).
                        let woke_during_register =
                            wait_targets.iter().any(|(t_idx, p_idx, part, seen_hw)| {
                                part.cached_high_watermark() > *seen_hw
                                    || !self.is_leader_with_valid_lease(
                                        &resolved_topics[*t_idx].topic,
                                        resolved_topics[*t_idx].partitions[*p_idx].partition_index,
                                    )
                            });

                        let mut timed_out = false;
                        if !woke_during_register {
                            // Bound long-poll wait by local S3 lease expiry so an S3 network
                            // partition immediately surfaces NotLeaderOrFollower instead of
                            // sleeping up to 30s and returning ErrorCode::None (NEW-H4)!
                            let wait_deadline = match &self.cluster_coord {
                                Some(cc) => match cc.local_lease_remaining() {
                                    Some(rem) => deadline.min(tokio::time::Instant::now() + rem),
                                    None => tokio::time::Instant::now(),
                                },
                                None => deadline,
                            };
                            let wait_res = tokio::time::timeout_at(
                                wait_deadline,
                                std::future::poll_fn(|cx| {
                                    use std::future::Future;
                                    for f in &mut futures {
                                        if f.as_mut().poll(cx).is_ready() {
                                            return std::task::Poll::Ready(());
                                        }
                                    }
                                    std::task::Poll::Pending
                                }),
                            )
                            .await;

                            if wait_res.is_err() {
                                timed_out = true;
                            }
                        }

                        // Re-check leadership & lease BEFORE breaking on timeout!
                        let mut demoted_after_wake = false;
                        for &(t_idx, p_idx, _, _) in &wait_targets {
                            let topic_name = resolved_topics[t_idx].topic.as_str();
                            let part_id = resolved_topics[t_idx].partitions[p_idx].partition_index;
                            if !self.is_leader_with_valid_lease(topic_name, part_id) {
                                let rp = &mut resolved_topics[t_idx].partitions[p_idx];
                                rp.error_code = KafkaErrorCode::NotLeaderOrFollower;
                                rp.high_watermark = -1;
                                rp.last_stable_offset = -1;
                                rp.log_start_offset = -1;
                                rp.batches.clear();
                                fetch_errors += 1;
                                demoted_after_wake = true;
                            }
                        }
                        if demoted_after_wake || timed_out {
                            break;
                        }
                    } else {
                        // Re-check leadership immediately on fast wakeup before reading records.
                        let mut demoted_after_wake = false;
                        for &(t_idx, p_idx, _, _) in &wait_targets {
                            let topic_name = resolved_topics[t_idx].topic.as_str();
                            let part_id = resolved_topics[t_idx].partitions[p_idx].partition_index;
                            if !self.is_leader_with_valid_lease(topic_name, part_id) {
                                let rp = &mut resolved_topics[t_idx].partitions[p_idx];
                                rp.error_code = KafkaErrorCode::NotLeaderOrFollower;
                                rp.high_watermark = -1;
                                rp.last_stable_offset = -1;
                                rp.log_start_offset = -1;
                                rp.batches.clear();
                                fetch_errors += 1;
                                demoted_after_wake = true;
                            }
                        }
                        if demoted_after_wake {
                            break;
                        }
                    }

                    // Re-read partitions that received newly appended batches.
                    let mut new_total_bytes = 0usize;
                    let max_total = if req.max_bytes > 0 {
                        req.max_bytes as usize
                    } else {
                        usize::MAX
                    };

                    for (t_idx, p_idx, part, seen_hw) in &mut wait_targets {
                        let cur_hw = part.cached_high_watermark();
                        let rp = &mut resolved_topics[*t_idx].partitions[*p_idx];
                        if cur_hw > *seen_hw {
                            let budget = if new_total_bytes > 0 {
                                rp.part_budget
                                    .min(max_total.saturating_sub(new_total_bytes))
                            } else {
                                rp.part_budget
                            };
                            if budget > 0 {
                                if let Some(cached) =
                                    part.try_read_records_cached(rp.fetch_offset, budget)
                                {
                                    rp.batches =
                                        filter_fetch_batches(cached, req.isolation_level, part);
                                }
                            }
                            rp.high_watermark = part.high_watermark();
                            rp.last_stable_offset = part.last_stable_offset();
                            rp.log_start_offset = part.log_start_offset();
                            *seen_hw = cur_hw;
                        }
                        let part_bytes: usize = rp.batches.iter().map(|b| b.len()).sum();
                        new_total_bytes = new_total_bytes.saturating_add(part_bytes);
                    }

                    accumulated_bytes = new_total_bytes;
                    if accumulated_bytes >= min_bytes || tokio::time::Instant::now() >= deadline {
                        break;
                    }
                }
            }
        }

        // Optional fetch-time recompression (only if OXIDEMQ_FETCH_COMPRESSION is configured).
        if let Some(codec) = compression {
            for rt in &mut resolved_topics {
                for rp in &mut rt.partitions {
                    if rp.batches.is_empty() {
                        continue;
                    }
                    let combined = if rp.batches.len() == 1 {
                        rp.batches[0].clone()
                    } else {
                        let total: usize = rp.batches.iter().map(|b| b.len()).sum();
                        let mut buf = BytesMut::with_capacity(total);
                        for b in &rp.batches {
                            buf.extend_from_slice(b);
                        }
                        buf.freeze()
                    };
                    let mut tmp = FetchPartitionResponse {
                        partition_index: rp.partition_index,
                        error_code: rp.error_code,
                        high_watermark: rp.high_watermark,
                        last_stable_offset: rp.last_stable_offset,
                        records: combined,
                    };
                    let _ = tmp.compress_with(codec);
                    rp.batches = vec![tmp.records];
                }
            }
        }

        // Update KIP-227 fetch session cache and delta-filter unchanged empty partitions.
        if session_id > 0 {
            let mut outcomes: Vec<(&str, i32, FetchPartitionOutcome)> = Vec::new();
            for rt in &resolved_topics {
                for rp in &rt.partitions {
                    let has_records = rp.batches.iter().any(|b| !b.is_empty());
                    outcomes.push((
                        rt.topic.as_str(),
                        rp.partition_index,
                        FetchPartitionOutcome {
                            has_records,
                            high_watermark: rp.high_watermark,
                            last_stable_offset: rp.last_stable_offset,
                            log_start_offset: rp.log_start_offset,
                            error_code: rp.error_code,
                        },
                    ));
                }
            }
            let mask = self
                .fetch_sessions
                .record_and_filter(session_id, is_incremental, &outcomes);
            if is_incremental {
                let mut m_idx = 0usize;
                for rt in &mut resolved_topics {
                    let mut kept = Vec::with_capacity(rt.partitions.len());
                    for rp in rt.partitions.drain(..) {
                        if mask[m_idx] {
                            kept.push(rp);
                        }
                        m_idx += 1;
                    }
                    rt.partitions = kept;
                }
                resolved_topics.retain(|rt| !rt.partitions.is_empty());
            }
        }

        // Encode response framing into `headers` while referencing payload `Bytes` zero-copy.
        headers.clear();
        let mut segments: Vec<WriteSegment> = Vec::with_capacity(resolved_topics.len() * 16 + 4);
        let mut total_payload_bytes: usize = 0;

        let mut hdr_start = headers.len();
        headers.put_i32(0); // Placeholder for 4-byte TCP frame length
        ResponseHeader::new(header.correlation_id).encode(headers);
        if header.api_version >= 1 {
            headers.put_i32(0); // throttle_time_ms
        }
        if header.api_version >= 7 {
            headers.put_i16(KafkaErrorCode::None.code());
            headers.put_i32(session_id);
        }
        headers.put_i32(resolved_topics.len() as i32);

        for rt in resolved_topics {
            KafkaEncoder::write_string(headers, Some(&rt.topic));
            headers.put_i32(rt.partitions.len() as i32);
            for rp in rt.partitions {
                headers.put_i32(rp.partition_index);
                headers.put_i16(rp.error_code.code());
                headers.put_i64(rp.high_watermark);
                if header.api_version >= 4 {
                    headers.put_i64(rp.last_stable_offset);
                }
                if header.api_version >= 5 {
                    headers.put_i64(rp.log_start_offset);
                }
                if header.api_version >= 4 {
                    headers.put_i32(-1); // aborted_transactions
                }
                if header.api_version >= 11 {
                    headers.put_i32(-1); // preferred_read_replica (-1 = none)
                }
                let rec_len: usize = rp.batches.iter().map(|b| b.len()).sum();
                headers.put_i32(rec_len as i32);

                if rec_len > 0 {
                    let hdr_end = headers.len();
                    if hdr_end > hdr_start {
                        segments.push(WriteSegment::Header(hdr_start..hdr_end));
                    }
                    for b in rp.batches {
                        if !b.is_empty() {
                            total_payload_bytes += b.len();
                            segments.push(WriteSegment::Payload(b));
                        }
                    }
                    hdr_start = headers.len();
                }
            }
        }

        if headers.len() > hdr_start {
            segments.push(WriteSegment::Header(hdr_start..headers.len()));
        }

        let frame_len = (headers.len() - 4 + total_payload_bytes) as i32;
        headers[0..4].copy_from_slice(&frame_len.to_be_bytes());

        self.metrics
            .record_fetch(total_payload_bytes as u64, fetch_errors);

        write_all_vectored(stream, headers, &segments).await?;
        stream.flush().await?;
        Ok(())
    }

    /// Async dispatch for JoinGroup (11) and SyncGroup (14) over live TCP connections so
    /// multi-member consumer groups can synchronize rebalances without blocking Tokio workers.
    async fn handle_group_coord_frame_async(
        &self,
        session: &mut ConnectionAuthState,
        mut frame: Bytes,
        out: &mut BytesMut,
    ) -> Result<()> {
        let header = RequestHeader::decode(&mut frame)?;
        trace!(
            "Received async Kafka group request api_key={:?} version={} corr_id={}",
            header.api_key,
            header.api_version,
            header.correlation_id
        );

        let start = out.len();
        out.put_i32(0);

        self.metrics.record_request();
        let resp_header = ResponseHeader::new(header.correlation_id);
        resp_header.encode_for(out, header.api_key, header.api_version);

        if self.authenticator.is_sasl_required() && !session.is_authenticated() {
            return Err(OxideMqError::Protocol(format!(
                "Rejected unauthenticated request {:?}: SASL authentication required on this broker",
                header.api_key
            )));
        }

        let principal = session.principal().unwrap_or("ANONYMOUS");
        let client_host = "*";

        match header.api_key {
            ApiKey::JoinGroup => {
                let req = JoinGroupRequest::decode(&mut frame, header.api_version)?;
                let is_authorized = self.authorizer.authorize(
                    principal,
                    client_host,
                    AclResourceType::Group,
                    &req.group_id,
                    AclOperation::Read,
                );
                let resp = if !is_authorized {
                    JoinGroupResponse {
                        throttle_time_ms: 0,
                        error_code: KafkaErrorCode::GroupAuthorizationFailed,
                        generation_id: -1,
                        protocol_name: String::new(),
                        leader: String::new(),
                        member_id: req.member_id,
                        members: Vec::new(),
                    }
                } else if !self.is_coordinator_with_valid_lease(&req.group_id) {
                    JoinGroupResponse {
                        throttle_time_ms: 0,
                        error_code: KafkaErrorCode::NotCoordinator,
                        generation_id: -1,
                        protocol_name: String::new(),
                        leader: String::new(),
                        member_id: req.member_id,
                        members: Vec::new(),
                    }
                } else {
                    let client_id = header.client_id.as_deref().unwrap_or("");
                    let mut jresp = self
                        .coordinator
                        .join_group_async(&req, header.api_version, client_id, client_host)
                        .await;
                    // If the group was evicted mid-rebalance due to broker membership change,
                    // surface retriable NotCoordinator instead of fatal InvalidGroupId (NEW-H5).
                    if jresp.error_code == KafkaErrorCode::InvalidGroupId
                        && !self.is_coordinator_with_valid_lease(&req.group_id)
                    {
                        jresp.error_code = KafkaErrorCode::NotCoordinator;
                    }
                    jresp
                };
                resp.encode(out, header.api_version);
            }
            ApiKey::SyncGroup => {
                let req = SyncGroupRequest::decode(&mut frame, header.api_version)?;
                let is_authorized = self.authorizer.authorize(
                    principal,
                    client_host,
                    AclResourceType::Group,
                    &req.group_id,
                    AclOperation::Read,
                );
                let resp = if !is_authorized {
                    SyncGroupResponse {
                        throttle_time_ms: 0,
                        error_code: KafkaErrorCode::GroupAuthorizationFailed,
                        assignment: Bytes::new(),
                    }
                } else if !self.is_coordinator_with_valid_lease(&req.group_id) {
                    SyncGroupResponse {
                        throttle_time_ms: 0,
                        error_code: KafkaErrorCode::NotCoordinator,
                        assignment: Bytes::new(),
                    }
                } else {
                    let mut sresp = self.coordinator.sync_group_async(&req).await;
                    if sresp.error_code == KafkaErrorCode::InvalidGroupId
                        && !self.is_coordinator_with_valid_lease(&req.group_id)
                    {
                        sresp.error_code = KafkaErrorCode::NotCoordinator;
                    }
                    sresp
                };
                resp.encode(out, header.api_version);
            }
            _ => unreachable!("handle_group_coord_frame_async called for non-group API key"),
        }

        let payload_len = (out.len() - start - 4) as i32;
        out[start..start + 4].copy_from_slice(&payload_len.to_be_bytes());
        Ok(())
    }

    /// Processes an incoming TCP client connection stream until EOF or error.
    #[inline]
    #[optimize(speed)]
    pub async fn process_connection<S>(&self, mut stream: S) -> Result<()>
    where
        S: AsyncRead + AsyncWrite + Unpin,
    {
        const INITIAL_READ_BUF_CAP: usize = 64 * 1024;
        const MAX_RETAINED_READ_BUF_CAP: usize = 2 * 1024 * 1024;
        const INITIAL_WRITE_BUF_CAP: usize = 8 * 1024;
        const MAX_RETAINED_WRITE_BUF_CAP: usize = 256 * 1024;

        let _conn_guard = self.metrics.track_connection();
        let mut session = ConnectionAuthState::Unauthenticated;
        let mut read_buf = BytesMut::with_capacity(INITIAL_READ_BUF_CAP);
        let mut write_buf = BytesMut::with_capacity(INITIAL_WRITE_BUF_CAP);
        loop {
            while read_buf.len() < 4 {
                let n = stream.read_buf(&mut read_buf).await?;
                if n == 0 {
                    if read_buf.is_empty() {
                        debug!("Client disconnected");
                        return Ok(());
                    }
                    return Err(OxideMqError::Io(std::io::Error::new(
                        std::io::ErrorKind::UnexpectedEof,
                        "Unexpected EOF while reading frame length",
                    )));
                }
            }

            let raw_len = i32::from_be_bytes([read_buf[0], read_buf[1], read_buf[2], read_buf[3]]);
            if raw_len <= 0 || (raw_len as usize) > 64 * 1024 * 1024 {
                return Err(OxideMqError::Protocol(format!(
                    "Invalid frame length: {}",
                    raw_len
                )));
            }
            let frame_len = raw_len as usize;
            read_buf.advance(4);

            if read_buf.len() < frame_len {
                read_buf.reserve(frame_len - read_buf.len());
                while read_buf.len() < frame_len {
                    let n = stream.read_buf(&mut read_buf).await?;
                    if n == 0 {
                        return Err(OxideMqError::Io(std::io::Error::new(
                            std::io::ErrorKind::UnexpectedEof,
                            "Unexpected EOF while reading Kafka frame",
                        )));
                    }
                }
            }

            let frame = read_buf.split_to(frame_len).freeze();

            write_buf.clear();
            let api_key_raw = if frame.len() >= 2 {
                i16::from_be_bytes([frame[0], frame[1]])
            } else {
                -1
            };
            if api_key_raw == 1 {
                if let Err(e) = self
                    .handle_fetch_frame_async_vectored(
                        &mut session,
                        frame,
                        &mut write_buf,
                        &mut stream,
                    )
                    .await
                {
                    error!("Error handling Fetch frame: {:?}", e);
                    return Err(e);
                }
            } else {
                let needs_blocking_s3 = (self.cluster_coord.is_some()
                    && matches!(api_key_raw, 3 | 8 | 9 | 19 | 20 | 21 | 32 | 33 | 37 | 42))
                    || (api_key_raw == 0 && self.sync_s3_on_acks_all);

                let res = if matches!(api_key_raw, 11 | 14) {
                    self.handle_group_coord_frame_async(&mut session, frame, &mut write_buf)
                        .await
                } else if needs_blocking_s3 {
                    // Offload S3-CAS / sync-S3 RPCs to Tokio's blocking pool so worker threads
                    // never stall on synchronous S3 HTTP calls or CAS backoff sleep (C5).
                    let engine = self.clone();
                    let mut moved_session =
                        std::mem::replace(&mut session, ConnectionAuthState::Unauthenticated);
                    let mut moved_buf = std::mem::take(&mut write_buf);
                    let (returned_session, returned_buf, res) =
                        tokio::task::spawn_blocking(move || {
                            let r = engine.handle_connection_frame_into(
                                &mut moved_session,
                                frame,
                                &mut moved_buf,
                            );
                            (moved_session, moved_buf, r)
                        })
                        .await
                        .map_err(|e| {
                            OxideMqError::Storage(format!("Blocking S3 RPC join error: {}", e))
                        })?;
                    session = returned_session;
                    write_buf = returned_buf;
                    res
                } else {
                    self.handle_connection_frame_into(&mut session, frame, &mut write_buf)
                };
                if let Err(e) = res {
                    error!("Error handling Kafka frame: {:?}", e);
                    return Err(e);
                }
                stream.write_all(&write_buf).await?;
                stream.flush().await?;
            }

            // Drop oversized one-off slabs once drained so idle connections never hoard megabytes.
            if read_buf.is_empty() && read_buf.capacity() > MAX_RETAINED_READ_BUF_CAP {
                read_buf = BytesMut::with_capacity(INITIAL_READ_BUF_CAP);
            }
            if write_buf.capacity() > MAX_RETAINED_WRITE_BUF_CAP {
                write_buf = BytesMut::with_capacity(INITIAL_WRITE_BUF_CAP);
            }

            if matches!(session, ConnectionAuthState::Failed) {
                debug!("Closing connection following SASL authentication failure");
                break;
            }
        }

        Ok(())
    }

    /// Validates record payloads against the Schema Registry catalog if schema validation is enabled.
    pub fn validate_record_payloads(&self, records_bytes: &[u8]) -> bool {
        if records_bytes.is_empty() {
            return true;
        }

        // Direct Confluent magic byte payload (0x00 + 4-byte BE schema_id)
        if records_bytes.len() >= 5 && records_bytes[0] == 0x00 {
            return self
                .schema_registry
                .validate_magic_byte_payload(records_bytes)
                .map(|opt| opt.is_some())
                .unwrap_or(false);
        }

        // Check if it's a RecordBatch v2 (magic byte at offset 16 is 2)
        if records_bytes.len() >= 61 && records_bytes[16] == 2 {
            let mut buf = bytes::Bytes::copy_from_slice(records_bytes);
            buf.advance(61); // Advance past batch header to records

            while buf.has_remaining() {
                // Record length (varint)
                let rec_len = match oxidemq_protocol::parser::KafkaDecoder::read_varint(&mut buf) {
                    Ok(l) if l > 0 => l as usize,
                    _ => break,
                };
                if buf.remaining() < rec_len {
                    break;
                }
                let mut rec_buf = buf.copy_to_bytes(rec_len);
                // attributes (1 byte)
                if rec_buf.is_empty() {
                    break;
                }
                rec_buf.advance(1);
                // timestamp delta (varint)
                if oxidemq_protocol::parser::KafkaDecoder::read_varint(&mut rec_buf).is_err() {
                    break;
                }
                // offset delta (varint)
                if oxidemq_protocol::parser::KafkaDecoder::read_varint(&mut rec_buf).is_err() {
                    break;
                }
                // key length (varint)
                let key_len =
                    match oxidemq_protocol::parser::KafkaDecoder::read_varint(&mut rec_buf) {
                        Ok(l) => l,
                        Err(_) => break,
                    };
                if key_len > 0 {
                    if rec_buf.remaining() < key_len as usize {
                        break;
                    }
                    rec_buf.advance(key_len as usize);
                }
                // value length (varint)
                let val_len =
                    match oxidemq_protocol::parser::KafkaDecoder::read_varint(&mut rec_buf) {
                        Ok(l) => l,
                        Err(_) => break,
                    };
                if val_len > 0 {
                    if rec_buf.remaining() < val_len as usize {
                        break;
                    }
                    let val_bytes = rec_buf.copy_to_bytes(val_len as usize);
                    match self.schema_registry.validate_record(&val_bytes, true) {
                        Ok(Some(_)) => {}
                        _ => return false,
                    }
                }
            }
            return true;
        }

        false
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use oxidemq_protocol::messages::{
        AddPartitionsToTxnTopic, AlterConfigsResource, AlterableConfig, CreatableTopic,
        CreatePartitionsTopic, CreateTopicsConfig, DeleteRecordsPartition, DeleteRecordsTopic,
        DescribeConfigsResource, MetadataResponse, PartitionProduceData, TopicProduceData,
    };
    use oxidemq_s3stream::block_cache::BlockCache;
    use oxidemq_s3stream::client::MemoryObjectStorage;
    use oxidemq_s3stream::log_cache::LogCache;
    use oxidemq_wal::memory::MemoryWal;

    fn create_test_engine() -> BrokerEngine {
        let wal = Arc::new(MemoryWal::new());
        let storage = Arc::new(MemoryObjectStorage::new());
        let log_cache = Arc::new(LogCache::new(1024 * 1024));
        let block_cache = Arc::new(BlockCache::new(1024 * 1024));
        let state = Arc::new(ClusterState::new(
            1,
            "127.0.0.1",
            9092,
            "test-cluster",
            wal,
            storage,
            log_cache,
            block_cache,
        ));
        let coord = Arc::new(GroupCoordinator::new());
        BrokerEngine::new(state, coord)
    }

    #[test]
    fn test_engine_api_versions() {
        let engine = create_test_engine();

        let req_header = RequestHeader::new(ApiKey::ApiVersions, 0, 101, Some("test-client"));
        let mut body = Bytes::new();

        let resp_buf = engine.handle_request(&req_header, &mut body).unwrap();
        let mut resp_bytes = resp_buf.freeze();

        let resp_header = ResponseHeader::decode(&mut resp_bytes).unwrap();
        assert_eq!(resp_header.correlation_id, 101);

        let api_versions = ApiVersionsResponse::decode(&mut resp_bytes, 0).unwrap();
        assert_eq!(api_versions.error_code, KafkaErrorCode::None);
        assert!(!api_versions.api_keys.is_empty());
    }

    #[test]
    fn test_engine_produce_fetch_pipeline() {
        let engine = create_test_engine();

        // 1. Produce request
        let req_header = RequestHeader::new(ApiKey::Produce, 0, 201, Some("test-producer"));
        let produce_req = ProduceRequest {
            acks: 1,
            timeout_ms: 1000,
            topic_data: vec![oxidemq_protocol::TopicProduceData {
                topic: "orders".to_string(),
                partitions: vec![oxidemq_protocol::PartitionProduceData {
                    partition: 0,
                    records: Bytes::from_static(b"payload-12345"),
                }],
            }],
        };

        let mut body = BytesMut::new();
        produce_req.encode(&mut body, 0);
        let mut body_bytes = body.freeze();

        let resp_buf = engine.handle_request(&req_header, &mut body_bytes).unwrap();
        let mut resp_bytes = resp_buf.freeze();

        let _ = ResponseHeader::decode(&mut resp_bytes).unwrap();
        let produce_resp = ProduceResponse::decode(&mut resp_bytes, 0).unwrap();
        assert_eq!(produce_resp.responses.len(), 1);
        assert_eq!(produce_resp.responses[0].partitions[0].base_offset, 0);

        // 2. Fetch request
        let fetch_header = RequestHeader::new(ApiKey::Fetch, 0, 202, Some("test-consumer"));
        let fetch_req = FetchRequest {
            max_wait_ms: 500,
            min_bytes: 1,
            max_bytes: 1024 * 1024,
            isolation_level: 0,
            topics: vec![oxidemq_protocol::FetchTopic {
                topic: "orders".to_string(),
                partitions: vec![oxidemq_protocol::FetchPartition {
                    partition: 0,
                    fetch_offset: 0,
                    partition_max_bytes: 65536,
                }],
            }],
            ..Default::default()
        };

        let mut fetch_body = BytesMut::new();
        fetch_req.encode(&mut fetch_body, 0);
        let mut fetch_bytes = fetch_body.freeze();

        let f_resp_buf = engine
            .handle_request(&fetch_header, &mut fetch_bytes)
            .unwrap();
        let mut f_resp_bytes = f_resp_buf.freeze();

        let _ = ResponseHeader::decode(&mut f_resp_bytes).unwrap();
        let fetch_resp = FetchResponse::decode(&mut f_resp_bytes, 0).unwrap();
        assert_eq!(fetch_resp.responses.len(), 1);
        assert_eq!(fetch_resp.responses[0].partitions.len(), 1);
        assert_eq!(
            fetch_resp.responses[0].partitions[0].records.as_ref(),
            b"payload-12345"
        );
    }

    #[tokio::test]
    async fn test_engine_all_requests_and_duplex_connection() {
        let engine = create_test_engine();
        assert_eq!(engine.cluster_state().node_id(), 1);
        assert_eq!(engine.coordinator().group_count(), 0);
        assert!(engine.chaos().is_enabled());

        // Metadata request
        let meta_header = RequestHeader::new(ApiKey::Metadata, 1, 301, Some("test"));
        let meta_req = MetadataRequest {
            topics: Some(vec!["orders".into()]),
            allow_auto_topic_creation: true,
            ..Default::default()
        };
        let mut b = BytesMut::new();
        meta_req.encode(&mut b, 1);
        let resp = engine
            .handle_request(&meta_header, &mut b.freeze())
            .unwrap();
        assert!(!resp.is_empty());

        // ListOffsets request
        let lo_header = RequestHeader::new(ApiKey::ListOffsets, 1, 302, Some("test"));
        let lo_req = ListOffsetsRequest {
            replica_id: -1,
            isolation_level: 0,
            topics: vec![oxidemq_protocol::ListOffsetsTopic {
                topic: "orders".into(),
                partitions: vec![oxidemq_protocol::ListOffsetsPartition {
                    partition: 0,
                    current_leader_epoch: 0,
                    timestamp: -1,
                }],
            }],
        };
        let mut b = BytesMut::new();
        lo_req.encode(&mut b, 1);
        let resp = engine.handle_request(&lo_header, &mut b.freeze()).unwrap();
        assert!(!resp.is_empty());

        // FindCoordinator request
        let fc_header = RequestHeader::new(ApiKey::FindCoordinator, 1, 303, Some("test"));
        let fc_req = FindCoordinatorRequest {
            key: "test-group".into(),
            key_type: 0,
        };
        let mut b = BytesMut::new();
        fc_req.encode(&mut b, 1);
        let resp = engine.handle_request(&fc_header, &mut b.freeze()).unwrap();
        assert!(!resp.is_empty());

        // OffsetCommit request
        let oc_header = RequestHeader::new(ApiKey::OffsetCommit, 1, 304, Some("test"));
        let oc_req = OffsetCommitRequest {
            group_id: "test-group".into(),
            generation_id: 1,
            member_id: "m-1".into(),
            topics: vec![oxidemq_protocol::OffsetCommitTopic {
                topic: "orders".into(),
                partitions: vec![oxidemq_protocol::OffsetCommitPartition {
                    partition: 0,
                    committed_offset: 5,
                    metadata: None,
                }],
            }],
        };
        let mut b = BytesMut::new();
        oc_req.encode(&mut b, 1);
        let resp = engine.handle_request(&oc_header, &mut b.freeze()).unwrap();
        assert!(!resp.is_empty());

        // OffsetFetch request
        let of_header = RequestHeader::new(ApiKey::OffsetFetch, 1, 305, Some("test"));
        let of_req = OffsetFetchRequest {
            group_id: "test-group".into(),
            topics: Some(vec![oxidemq_protocol::OffsetFetchTopic {
                topic: "orders".into(),
                partitions: vec![0],
            }]),
        };
        let mut b = BytesMut::new();
        of_req.encode(&mut b, 1);
        let resp = engine.handle_request(&of_header, &mut b.freeze()).unwrap();
        assert!(!resp.is_empty());

        // Heartbeat request
        let hb_header = RequestHeader::new(ApiKey::Heartbeat, 1, 306, Some("test"));
        let hb_req = HeartbeatRequest {
            group_id: "test-group".into(),
            generation_id: 1,
            member_id: "m-1".into(),
            group_instance_id: None,
        };
        let mut b = BytesMut::new();
        hb_req.encode(&mut b, 1);
        let resp = engine.handle_request(&hb_header, &mut b.freeze()).unwrap();
        assert!(!resp.is_empty());

        // LeaveGroup request
        let lg_header = RequestHeader::new(ApiKey::LeaveGroup, 1, 307, Some("test"));
        let lg_req = LeaveGroupRequest {
            group_id: "test-group".into(),
            member_id: "m-1".into(),
            members: Vec::new(),
        };
        let mut b = BytesMut::new();
        lg_req.encode(&mut b, 1);
        let resp = engine.handle_request(&lg_header, &mut b.freeze()).unwrap();
        assert!(!resp.is_empty());

        // Unsupported key
        let bad_header = RequestHeader::new(ApiKey::AlterConfigs, 1, 999, Some("test"));
        let mut empty = Bytes::new();
        assert!(engine.handle_request(&bad_header, &mut empty).is_err());

        // Full duplex connection test
        let (mut client, server) = tokio::io::duplex(4096);
        let engine_clone = engine.clone();
        tokio::spawn(async move {
            let _ = engine_clone.process_connection(server).await;
        });

        // Build framed ApiVersions request
        let av_hdr = RequestHeader::new(ApiKey::ApiVersions, 0, 777, Some("duplex-client"));
        let mut req_body = BytesMut::new();
        av_hdr.encode(&mut req_body);
        let mut frame = BytesMut::new();
        frame.put_i32(req_body.len() as i32);
        frame.put_slice(&req_body);

        client.write_all(&frame).await.unwrap();
        client.flush().await.unwrap();

        let resp_len = client.read_i32().await.unwrap() as usize;
        assert!(resp_len > 0);
        let mut resp_buf = vec![0u8; resp_len];
        client.read_exact(&mut resp_buf).await.unwrap();
        let mut resp_bytes = Bytes::from(resp_buf);
        let hdr = ResponseHeader::decode(&mut resp_bytes).unwrap();
        assert_eq!(hdr.correlation_id, 777);

        drop(client);
    }

    #[tokio::test]
    async fn test_transactional_pipeline_commit_and_abort() {
        use oxidemq_core::types::Record;
        use oxidemq_protocol::messages::encode_record_batch_v2;

        let wal = Arc::new(MemoryWal::new());
        let storage = Arc::new(MemoryObjectStorage::new());
        let log_cache = Arc::new(LogCache::new(1024 * 1024));
        let block_cache = Arc::new(BlockCache::new(1024 * 1024));
        let cluster_state = Arc::new(ClusterState::new(
            0,
            "127.0.0.1",
            9092,
            "test-cluster".to_string(),
            wal,
            storage,
            log_cache,
            block_cache,
        ));
        let coordinator = Arc::new(GroupCoordinator::new());
        let engine = BrokerEngine::new(cluster_state, coordinator);

        // 1. InitProducerId
        let init_hdr = RequestHeader::new(ApiKey::InitProducerId, 0, 1001, Some("txn-client"));
        let init_req = InitProducerIdRequest {
            transactional_id: Some("orders-tx".into()),
            transaction_timeout_ms: 60000,
            producer_id: -1,
            producer_epoch: -1,
        };
        let mut init_buf = BytesMut::new();
        init_req.encode(&mut init_buf, 0);
        let mut resp_bytes = engine
            .handle_request(&init_hdr, &mut init_buf.freeze())
            .unwrap()
            .freeze();
        let _ = ResponseHeader::decode(&mut resp_bytes).unwrap();
        let init_resp = InitProducerIdResponse::decode(&mut resp_bytes, 0).unwrap();
        assert_eq!(init_resp.error_code, KafkaErrorCode::None);
        let pid = init_resp.producer_id;
        let epoch = init_resp.producer_epoch;

        // 2. AddPartitionsToTxn
        let add_p_hdr = RequestHeader::new(ApiKey::AddPartitionsToTxn, 0, 1002, Some("txn-client"));
        let add_p_req = AddPartitionsToTxnRequest {
            transactional_id: "orders-tx".into(),
            producer_id: pid,
            producer_epoch: epoch,
            topics: vec![AddPartitionsToTxnTopic {
                name: "txn-orders".into(),
                partitions: vec![0],
            }],
        };
        let mut add_p_buf = BytesMut::new();
        add_p_req.encode(&mut add_p_buf, 0);
        let mut resp_bytes = engine
            .handle_request(&add_p_hdr, &mut add_p_buf.freeze())
            .unwrap()
            .freeze();
        let _ = ResponseHeader::decode(&mut resp_bytes).unwrap();
        let add_p_resp = AddPartitionsToTxnResponse::decode(&mut resp_bytes, 0).unwrap();
        assert_eq!(
            add_p_resp.errors[0].results[0].error_code,
            KafkaErrorCode::None
        );

        // 3. Produce a transactional record
        let record = Record::new(
            0,
            1000,
            Some(Bytes::from("tx-key-1")),
            Some(Bytes::from("tx-val-1")),
        );
        let mut raw_batch = BytesMut::from(
            encode_record_batch_v2(0, &[record], CompressionCodec::None)
                .unwrap()
                .as_ref(),
        );
        let orig_attr = i16::from_be_bytes(raw_batch[21..23].try_into().unwrap());
        raw_batch[21..23].copy_from_slice(&(orig_attr | 0x0010).to_be_bytes());
        raw_batch[39..47].copy_from_slice(&pid.to_be_bytes());
        raw_batch[47..49].copy_from_slice(&epoch.to_be_bytes());
        let crc = oxidemq_core::compute_crc32c(&raw_batch[21..]);
        raw_batch[17..21].copy_from_slice(&crc.to_be_bytes());

        let prod_hdr = RequestHeader::new(ApiKey::Produce, 0, 1003, Some("txn-client"));
        let prod_req = ProduceRequest {
            acks: -1,
            timeout_ms: 5000,
            topic_data: vec![TopicProduceData {
                topic: "txn-orders".into(),
                partitions: vec![PartitionProduceData {
                    partition: 0,
                    records: raw_batch.freeze(),
                }],
            }],
        };
        let mut prod_buf = BytesMut::new();
        prod_req.encode(&mut prod_buf, 0);
        let _ = engine
            .handle_request(&prod_hdr, &mut prod_buf.freeze())
            .unwrap();

        // 4. Fetch with ReadCommitted before EndTxn: should receive NOTHING (uncommitted!)
        let fetch_committed_hdr =
            RequestHeader::new(ApiKey::Fetch, 4, 1004, Some("read-committed-consumer"));
        let fetch_committed_req = FetchRequest {
            max_wait_ms: 500,
            min_bytes: 1,
            max_bytes: 1048576,
            isolation_level: 1, // READ_COMMITTED
            topics: vec![oxidemq_protocol::FetchTopic {
                topic: "txn-orders".into(),
                partitions: vec![oxidemq_protocol::FetchPartition {
                    partition: 0,
                    fetch_offset: 0,
                    partition_max_bytes: 65536,
                }],
            }],
            ..Default::default()
        };
        let mut f_buf = BytesMut::new();
        fetch_committed_req.encode(&mut f_buf, 4);
        let mut resp_bytes = engine
            .handle_request(&fetch_committed_hdr, &mut f_buf.freeze())
            .unwrap()
            .freeze();
        let _ = ResponseHeader::decode(&mut resp_bytes).unwrap();
        let fetch_resp = FetchResponse::decode(&mut resp_bytes, 4).unwrap();
        assert_eq!(fetch_resp.responses[0].partitions[0].records.len(), 0);

        // 5. Fetch with ReadUncommitted before EndTxn: should receive the message!
        let fetch_uncommitted_hdr =
            RequestHeader::new(ApiKey::Fetch, 4, 1005, Some("read-uncommitted-consumer"));
        let mut fetch_uncommitted_req = fetch_committed_req.clone();
        fetch_uncommitted_req.isolation_level = 0; // READ_UNCOMMITTED
        let mut f_buf2 = BytesMut::new();
        fetch_uncommitted_req.encode(&mut f_buf2, 4);
        let mut resp_bytes2 = engine
            .handle_request(&fetch_uncommitted_hdr, &mut f_buf2.freeze())
            .unwrap()
            .freeze();
        let _ = ResponseHeader::decode(&mut resp_bytes2).unwrap();
        let fetch_resp2 = FetchResponse::decode(&mut resp_bytes2, 4).unwrap();
        assert!(!fetch_resp2.responses[0].partitions[0].records.is_empty());

        // 6. Commit transaction via EndTxn
        let end_hdr = RequestHeader::new(ApiKey::EndTxn, 0, 1006, Some("txn-client"));
        let end_req = EndTxnRequest {
            transactional_id: "orders-tx".into(),
            producer_id: pid,
            producer_epoch: epoch,
            committed: true,
        };
        let mut end_buf = BytesMut::new();
        end_req.encode(&mut end_buf, 0);
        let mut resp_bytes = engine
            .handle_request(&end_hdr, &mut end_buf.freeze())
            .unwrap()
            .freeze();
        let _ = ResponseHeader::decode(&mut resp_bytes).unwrap();
        let end_resp = EndTxnResponse::decode(&mut resp_bytes, 0).unwrap();
        assert_eq!(end_resp.error_code, KafkaErrorCode::None);

        // 7. Fetch with ReadCommitted AFTER Commit: now returns the message!
        let mut f_buf3 = BytesMut::new();
        fetch_committed_req.encode(&mut f_buf3, 4);
        let mut resp_bytes3 = engine
            .handle_request(&fetch_committed_hdr, &mut f_buf3.freeze())
            .unwrap()
            .freeze();
        let _ = ResponseHeader::decode(&mut resp_bytes3).unwrap();
        let fetch_resp3 = FetchResponse::decode(&mut resp_bytes3, 4).unwrap();
        assert!(!fetch_resp3.responses[0].partitions[0].records.is_empty());
    }

    #[tokio::test]
    async fn test_producer_epoch_fencing() {
        let wal = Arc::new(MemoryWal::new());
        let storage = Arc::new(MemoryObjectStorage::new());
        let log_cache = Arc::new(LogCache::new(1024 * 1024));
        let block_cache = Arc::new(BlockCache::new(1024 * 1024));
        let cluster_state = Arc::new(ClusterState::new(
            0,
            "127.0.0.1",
            9092,
            "test-cluster".to_string(),
            wal,
            storage,
            log_cache,
            block_cache,
        ));
        let coordinator = Arc::new(GroupCoordinator::new());
        let engine = BrokerEngine::new(cluster_state, coordinator);

        // First producer initializes "my-tx"
        let init_hdr = RequestHeader::new(ApiKey::InitProducerId, 0, 1, Some("p1"));
        let init_req = InitProducerIdRequest {
            transactional_id: Some("my-tx".into()),
            transaction_timeout_ms: 60000,
            producer_id: -1,
            producer_epoch: -1,
        };
        let mut buf = BytesMut::new();
        init_req.encode(&mut buf, 0);
        let mut resp_bytes = engine
            .handle_request(&init_hdr, &mut buf.freeze())
            .unwrap()
            .freeze();
        let _ = ResponseHeader::decode(&mut resp_bytes).unwrap();
        let p1_resp = InitProducerIdResponse::decode(&mut resp_bytes, 0).unwrap();
        assert_eq!(p1_resp.producer_epoch, 0);

        // Second producer (or rebooted producer) initializes "my-tx" -> epoch bumped to 1
        let mut buf2 = BytesMut::new();
        init_req.encode(&mut buf2, 0);
        let mut resp_bytes2 = engine
            .handle_request(&init_hdr, &mut buf2.freeze())
            .unwrap()
            .freeze();
        let _ = ResponseHeader::decode(&mut resp_bytes2).unwrap();
        let p2_resp = InitProducerIdResponse::decode(&mut resp_bytes2, 0).unwrap();
        assert_eq!(p2_resp.producer_epoch, 1);

        // Old producer with epoch 0 attempts AddPartitionsToTxn -> Must be FENCED!
        let add_p_hdr = RequestHeader::new(ApiKey::AddPartitionsToTxn, 0, 2, Some("p1"));
        let add_p_req = AddPartitionsToTxnRequest {
            transactional_id: "my-tx".into(),
            producer_id: p1_resp.producer_id,
            producer_epoch: 0,
            topics: vec![AddPartitionsToTxnTopic {
                name: "topic-fence".into(),
                partitions: vec![0],
            }],
        };
        let mut add_buf = BytesMut::new();
        add_p_req.encode(&mut add_buf, 0);
        let mut resp_bytes = engine
            .handle_request(&add_p_hdr, &mut add_buf.freeze())
            .unwrap()
            .freeze();
        let _ = ResponseHeader::decode(&mut resp_bytes).unwrap();
        let add_resp = AddPartitionsToTxnResponse::decode(&mut resp_bytes, 0).unwrap();
        assert_eq!(
            add_resp.errors[0].results[0].error_code,
            KafkaErrorCode::ProducerFenced
        );
    }

    #[tokio::test]
    async fn test_produce_schema_validation() {
        let registry = Arc::new(SchemaRegistry::new());
        let schema_id = registry
            .register_schema(
                "test-schema-topic-value",
                r#"{"type":"record","name":"User","fields":[]}"#,
                None,
                vec![],
            )
            .unwrap();

        let engine = create_test_engine()
            .with_schema_registry(registry)
            .with_schema_validation(true);

        // 1. Produce with valid Confluent magic byte payload -> should succeed
        let mut valid_payload = Vec::new();
        valid_payload.push(0x00);
        valid_payload.extend_from_slice(&schema_id.to_be_bytes());
        valid_payload.extend_from_slice(b"payload content");

        let prod_hdr = RequestHeader::new(ApiKey::Produce, 0, 999, Some("schema-client"));
        let prod_req = ProduceRequest {
            acks: 1,
            timeout_ms: 1000,
            topic_data: vec![TopicProduceData {
                topic: "test-schema-topic".into(),
                partitions: vec![PartitionProduceData {
                    partition: 0,
                    records: Bytes::from(valid_payload),
                }],
            }],
        };
        let mut buf = BytesMut::new();
        prod_req.encode(&mut buf, 0);
        let mut resp_bytes = engine
            .handle_request(&prod_hdr, &mut buf.freeze())
            .unwrap()
            .freeze();
        let _ = ResponseHeader::decode(&mut resp_bytes).unwrap();
        let resp = ProduceResponse::decode(&mut resp_bytes, 0).unwrap();
        assert_eq!(
            resp.responses[0].partitions[0].error_code,
            KafkaErrorCode::None
        );

        // 2. Produce with invalid schema ID -> should return InvalidRecord
        let mut invalid_payload = Vec::new();
        invalid_payload.push(0x00);
        invalid_payload.extend_from_slice(&9999_i32.to_be_bytes());
        invalid_payload.extend_from_slice(b"payload content");

        let prod_req_invalid = ProduceRequest {
            acks: 1,
            timeout_ms: 1000,
            topic_data: vec![TopicProduceData {
                topic: "test-schema-topic".into(),
                partitions: vec![PartitionProduceData {
                    partition: 0,
                    records: Bytes::from(invalid_payload),
                }],
            }],
        };
        let mut buf_inv = BytesMut::new();
        prod_req_invalid.encode(&mut buf_inv, 0);
        let mut resp_bytes_inv = engine
            .handle_request(&prod_hdr, &mut buf_inv.freeze())
            .unwrap()
            .freeze();
        let _ = ResponseHeader::decode(&mut resp_bytes_inv).unwrap();
        let resp_inv = ProduceResponse::decode(&mut resp_bytes_inv, 0).unwrap();
        assert_eq!(
            resp_inv.responses[0].partitions[0].error_code,
            KafkaErrorCode::InvalidRecord
        );
    }

    #[test]
    fn test_sasl_plain_connection_flow() {
        let wal = Arc::new(MemoryWal::new());
        let storage = Arc::new(MemoryObjectStorage::new());
        let log_cache = Arc::new(LogCache::new(1024 * 1024));
        let block_cache = Arc::new(BlockCache::new(1024 * 1024));
        let cs = Arc::new(ClusterState::new(
            1,
            "127.0.0.1",
            9092,
            "test-cluster",
            wal,
            storage,
            log_cache,
            block_cache,
        ));
        let coord = Arc::new(GroupCoordinator::new());
        let auth = Arc::new(SaslAuthenticator::new(
            vec![SaslMechanism::Plain, SaslMechanism::ScramSha256],
            true, // require SASL
        ));
        auth.add_user("admin", "admin-secret");

        let engine = BrokerEngine::new(cs, coord).with_authenticator(auth);
        let mut session = ConnectionAuthState::Unauthenticated;

        // 1. ApiVersions is allowed before authentication
        let api_ver_hdr = RequestHeader::new(ApiKey::ApiVersions, 0, 1, Some("client"));
        let empty_req = BytesMut::new();
        let api_ver_resp = engine
            .handle_connection_request(&mut session, &api_ver_hdr, &mut empty_req.freeze())
            .unwrap();
        assert!(!api_ver_resp.is_empty());

        // 2. Metadata without authentication should be rejected
        let meta_hdr = RequestHeader::new(ApiKey::Metadata, 0, 2, Some("client"));
        let mut meta_body = BytesMut::new();
        let meta_req = MetadataRequest {
            topics: None,
            allow_auto_topic_creation: true,
            ..Default::default()
        };
        meta_req.encode(&mut meta_body, 0);
        assert!(engine
            .handle_connection_request(&mut session, &meta_hdr, &mut meta_body.freeze())
            .is_err());

        // 3. SaslHandshake with PLAIN
        let hs_hdr = RequestHeader::new(ApiKey::SaslHandshake, 0, 3, Some("client"));
        let mut hs_body = BytesMut::new();
        let hs_req = SaslHandshakeRequest {
            mechanism: "PLAIN".into(),
        };
        hs_req.encode(&mut hs_body, 0);
        let mut hs_resp_bytes = engine
            .handle_connection_request(&mut session, &hs_hdr, &mut hs_body.freeze())
            .unwrap()
            .freeze();
        let _ = ResponseHeader::decode(&mut hs_resp_bytes).unwrap();
        let hs_resp = SaslHandshakeResponse::decode(&mut hs_resp_bytes, 0).unwrap();
        assert_eq!(hs_resp.error_code, KafkaErrorCode::None);
        assert!(hs_resp.enabled_mechanisms.contains(&"PLAIN".to_string()));
        assert!(matches!(
            session,
            ConnectionAuthState::HandshakeReceived {
                mechanism: SaslMechanism::Plain
            }
        ));

        // 4. SaslAuthenticate with PLAIN (valid credentials)
        let auth_hdr = RequestHeader::new(ApiKey::SaslAuthenticate, 0, 4, Some("client"));
        let mut auth_body = BytesMut::new();
        let auth_req = SaslAuthenticateRequest {
            auth_bytes: Bytes::from_static(b"\0admin\0admin-secret"),
        };
        auth_req.encode(&mut auth_body, 0);
        let mut auth_resp_bytes = engine
            .handle_connection_request(&mut session, &auth_hdr, &mut auth_body.freeze())
            .unwrap()
            .freeze();
        let _ = ResponseHeader::decode(&mut auth_resp_bytes).unwrap();
        let auth_resp = SaslAuthenticateResponse::decode(&mut auth_resp_bytes, 0).unwrap();
        assert_eq!(auth_resp.error_code, KafkaErrorCode::None);
        assert!(session.is_authenticated());
        assert_eq!(session.principal(), Some("admin"));

        // 5. Metadata now succeeds because connection is authenticated
        let mut meta_body2 = BytesMut::new();
        meta_req.encode(&mut meta_body2, 0);
        let meta_resp = engine
            .handle_connection_request(&mut session, &meta_hdr, &mut meta_body2.freeze())
            .unwrap();
        assert!(!meta_resp.is_empty());
    }

    #[test]
    fn test_sasl_scram_sha256_connection_flow() {
        use base64::prelude::*;
        use ring::digest;
        use ring::hmac;
        use ring::pbkdf2;
        use std::num::NonZeroU32;

        let wal = Arc::new(MemoryWal::new());
        let storage = Arc::new(MemoryObjectStorage::new());
        let log_cache = Arc::new(LogCache::new(1024 * 1024));
        let block_cache = Arc::new(BlockCache::new(1024 * 1024));
        let cs = Arc::new(ClusterState::new(
            1,
            "127.0.0.1",
            9092,
            "test-cluster",
            wal,
            storage,
            log_cache,
            block_cache,
        ));
        let coord = Arc::new(GroupCoordinator::new());
        let auth = Arc::new(SaslAuthenticator::new(
            vec![SaslMechanism::ScramSha256],
            false,
        ));
        auth.add_user("scram-user", "topsecret");

        let engine = BrokerEngine::new(cs, coord).with_authenticator(auth);
        let mut session = ConnectionAuthState::Unauthenticated;

        // 1. SaslHandshake with SCRAM-SHA-256
        let hs_hdr = RequestHeader::new(ApiKey::SaslHandshake, 0, 1, Some("client"));
        let mut hs_body = BytesMut::new();
        let hs_req = SaslHandshakeRequest {
            mechanism: "SCRAM-SHA-256".into(),
        };
        hs_req.encode(&mut hs_body, 0);
        let _ = engine
            .handle_connection_request(&mut session, &hs_hdr, &mut hs_body.freeze())
            .unwrap();
        assert!(matches!(
            session,
            ConnectionAuthState::HandshakeReceived {
                mechanism: SaslMechanism::ScramSha256
            }
        ));

        // 2. SaslAuthenticate Round 1 (client-first-message)
        let client_nonce = "clientNonce12345";
        let client_first = format!("n,,n=scram-user,r={}", client_nonce);
        let auth_hdr1 = RequestHeader::new(ApiKey::SaslAuthenticate, 0, 2, Some("client"));
        let mut auth_body1 = BytesMut::new();
        let auth_req1 = SaslAuthenticateRequest {
            auth_bytes: Bytes::from(client_first),
        };
        auth_req1.encode(&mut auth_body1, 0);
        let mut resp1_bytes = engine
            .handle_connection_request(&mut session, &auth_hdr1, &mut auth_body1.freeze())
            .unwrap()
            .freeze();
        let _ = ResponseHeader::decode(&mut resp1_bytes).unwrap();
        let auth_resp1 = SaslAuthenticateResponse::decode(&mut resp1_bytes, 0).unwrap();
        assert_eq!(auth_resp1.error_code, KafkaErrorCode::None);

        let server_first_str = std::str::from_utf8(&auth_resp1.auth_bytes).unwrap();
        let mut full_nonce = "";
        let mut salt_b64 = "";
        for part in server_first_str.split(',') {
            if let Some(val) = part.strip_prefix("r=") {
                full_nonce = val;
            } else if let Some(val) = part.strip_prefix("s=") {
                salt_b64 = val;
            }
        }
        let salt = BASE64_STANDARD.decode(salt_b64).unwrap();

        // 3. Client computes proof
        let client_final_without_proof = format!("c=biws,r={}", full_nonce);
        let auth_message = format!(
            "n=scram-user,r={},{},{}",
            client_nonce, server_first_str, client_final_without_proof
        );

        let mut salted_password = [0u8; 32];
        pbkdf2::derive(
            pbkdf2::PBKDF2_HMAC_SHA256,
            NonZeroU32::new(4096).unwrap(),
            &salt,
            b"topsecret",
            &mut salted_password,
        );

        let s_key = hmac::Key::new(hmac::HMAC_SHA256, &salted_password);
        let client_key = hmac::sign(&s_key, b"Client Key");
        let stored_key = digest::digest(&digest::SHA256, client_key.as_ref());
        let stored_key_hmac = hmac::Key::new(hmac::HMAC_SHA256, stored_key.as_ref());
        let client_sig = hmac::sign(&stored_key_hmac, auth_message.as_bytes());

        let client_proof: Vec<u8> = client_key
            .as_ref()
            .iter()
            .zip(client_sig.as_ref().iter())
            .map(|(k, s)| k ^ s)
            .collect();

        let client_final = format!(
            "{},p={}",
            client_final_without_proof,
            BASE64_STANDARD.encode(&client_proof)
        );

        // 4. SaslAuthenticate Round 2 (client-final-message)
        let auth_hdr2 = RequestHeader::new(ApiKey::SaslAuthenticate, 0, 3, Some("client"));
        let mut auth_body2 = BytesMut::new();
        let auth_req2 = SaslAuthenticateRequest {
            auth_bytes: Bytes::from(client_final),
        };
        auth_req2.encode(&mut auth_body2, 0);
        let mut resp2_bytes = engine
            .handle_connection_request(&mut session, &auth_hdr2, &mut auth_body2.freeze())
            .unwrap()
            .freeze();
        let _ = ResponseHeader::decode(&mut resp2_bytes).unwrap();
        let auth_resp2 = SaslAuthenticateResponse::decode(&mut resp2_bytes, 0).unwrap();
        assert_eq!(auth_resp2.error_code, KafkaErrorCode::None);
        assert!(session.is_authenticated());
        assert_eq!(session.principal(), Some("scram-user"));
        let server_final_str = std::str::from_utf8(&auth_resp2.auth_bytes).unwrap();
        assert!(server_final_str.starts_with("v="));
    }

    #[test]
    fn test_engine_acl_authorization_flow() {
        let mut super_users = std::collections::HashSet::new();
        super_users.insert("User:admin".to_string());
        let authorizer = Arc::new(AclAuthorizer::new(true, super_users, false));

        let engine = create_test_engine().with_authorizer(authorizer);

        let mut alice_session = ConnectionAuthState::Authenticated {
            principal: "alice".to_string(),
        };
        let mut admin_session = ConnectionAuthState::Authenticated {
            principal: "admin".to_string(),
        };
        let mut bob_session = ConnectionAuthState::Authenticated {
            principal: "bob".to_string(),
        };

        // 1. Alice attempts to produce to "secure-topic" -> rejected (TopicAuthorizationFailed)
        let produce_req = ProduceRequest {
            acks: 1,
            timeout_ms: 1000,
            topic_data: vec![oxidemq_protocol::TopicProduceData {
                topic: "secure-topic".to_string(),
                partitions: vec![oxidemq_protocol::PartitionProduceData {
                    partition: 0,
                    records: Bytes::from_static(b"secret payload"),
                }],
            }],
        };
        let produce_hdr = RequestHeader::new(ApiKey::Produce, 0, 10, Some("alice"));
        let mut p_buf = BytesMut::new();
        produce_req.encode(&mut p_buf, 0);
        let mut p_resp = engine
            .handle_connection_request(&mut alice_session, &produce_hdr, &mut p_buf.freeze())
            .unwrap()
            .freeze();
        let _ = ResponseHeader::decode(&mut p_resp).unwrap();
        let produce_resp = ProduceResponse::decode(&mut p_resp, 0).unwrap();
        assert_eq!(
            produce_resp.responses[0].partitions[0].error_code,
            KafkaErrorCode::TopicAuthorizationFailed
        );

        // 2. Bob attempts to call CreateAcls -> rejected (ClusterAuthorizationFailed)
        let create_acls_req = CreateAclsRequest {
            creations: vec![oxidemq_protocol::AclCreation {
                resource_type: AclResourceType::Topic as i8,
                resource_name: "secure-topic".to_string(),
                resource_pattern_type: oxidemq_protocol::AclResourcePatternType::Literal as i8,
                principal: "User:alice".to_string(),
                host: "*".to_string(),
                operation: AclOperation::Write as i8,
                permission_type: oxidemq_protocol::AclPermissionType::Allow as i8,
            }],
        };
        let create_hdr = RequestHeader::new(ApiKey::CreateAcls, 0, 11, Some("bob"));
        let mut c_buf = BytesMut::new();
        create_acls_req.encode(&mut c_buf, 0);
        let mut c_resp = engine
            .handle_connection_request(&mut bob_session, &create_hdr, &mut c_buf.freeze())
            .unwrap()
            .freeze();
        let _ = ResponseHeader::decode(&mut c_resp).unwrap();
        let create_resp = CreateAclsResponse::decode(&mut c_resp, 0).unwrap();
        assert_eq!(
            create_resp.results[0].error_code,
            KafkaErrorCode::ClusterAuthorizationFailed
        );

        // 3. Admin calls CreateAcls granting Write to Alice on "secure-topic" -> succeeds
        let mut c_buf_admin = BytesMut::new();
        create_acls_req.encode(&mut c_buf_admin, 0);
        let mut c_resp_admin = engine
            .handle_connection_request(&mut admin_session, &create_hdr, &mut c_buf_admin.freeze())
            .unwrap()
            .freeze();
        let _ = ResponseHeader::decode(&mut c_resp_admin).unwrap();
        let create_resp_admin = CreateAclsResponse::decode(&mut c_resp_admin, 0).unwrap();
        assert_eq!(
            create_resp_admin.results[0].error_code,
            KafkaErrorCode::None
        );

        // 4. Alice produces again -> succeeds!
        let mut p_buf2 = BytesMut::new();
        produce_req.encode(&mut p_buf2, 0);
        let mut p_resp2 = engine
            .handle_connection_request(&mut alice_session, &produce_hdr, &mut p_buf2.freeze())
            .unwrap()
            .freeze();
        let _ = ResponseHeader::decode(&mut p_resp2).unwrap();
        let produce_resp2 = ProduceResponse::decode(&mut p_resp2, 0).unwrap();
        assert_eq!(
            produce_resp2.responses[0].partitions[0].error_code,
            KafkaErrorCode::None
        );

        // 5. Alice attempts to Fetch -> fails with TopicAuthorizationFailed (she has Write, not Read)
        let fetch_req = FetchRequest {
            max_wait_ms: 100,
            min_bytes: 1,
            max_bytes: 1024,
            isolation_level: 0,
            topics: vec![oxidemq_protocol::FetchTopic {
                topic: "secure-topic".to_string(),
                partitions: vec![oxidemq_protocol::FetchPartition {
                    partition: 0,
                    fetch_offset: 0,
                    partition_max_bytes: 1024,
                }],
            }],
            ..Default::default()
        };
        let fetch_hdr = RequestHeader::new(ApiKey::Fetch, 0, 12, Some("alice"));
        let mut f_buf = BytesMut::new();
        fetch_req.encode(&mut f_buf, 0);
        let mut f_resp = engine
            .handle_connection_request(&mut alice_session, &fetch_hdr, &mut f_buf.freeze())
            .unwrap()
            .freeze();
        let _ = ResponseHeader::decode(&mut f_resp).unwrap();
        let fetch_resp = FetchResponse::decode(&mut f_resp, 0).unwrap();
        assert_eq!(
            fetch_resp.responses[0].partitions[0].error_code,
            KafkaErrorCode::TopicAuthorizationFailed
        );

        // 6. Admin calls DescribeAcls -> returns Alice's ACL
        let describe_req = DescribeAclsRequest {
            resource_type_filter: 1, // Any
            resource_name_filter: None,
            resource_pattern_type_filter: 1, // Any
            principal_filter: None,
            host_filter: None,
            operation: 1,       // Any
            permission_type: 1, // Any
        };
        let desc_hdr = RequestHeader::new(ApiKey::DescribeAcls, 0, 13, Some("admin"));
        let mut d_buf = BytesMut::new();
        describe_req.encode(&mut d_buf, 0);
        let mut d_resp = engine
            .handle_connection_request(&mut admin_session, &desc_hdr, &mut d_buf.freeze())
            .unwrap()
            .freeze();
        let _ = ResponseHeader::decode(&mut d_resp).unwrap();
        let desc_resp = DescribeAclsResponse::decode(&mut d_resp, 0).unwrap();
        assert_eq!(desc_resp.error_code, KafkaErrorCode::None);
        assert_eq!(desc_resp.resources.len(), 1);
        assert_eq!(desc_resp.resources[0].resource_name, "secure-topic");

        // 7. Admin calls DeleteAcls -> deletes Alice's ACL
        let delete_req = DeleteAclsRequest {
            filters: vec![oxidemq_protocol::DeleteAclsFilter {
                resource_type_filter: 1,
                resource_name_filter: Some("secure-topic".to_string()),
                resource_pattern_type_filter: 1,
                principal_filter: None,
                host_filter: None,
                operation: 1,
                permission_type: 1,
            }],
        };
        let del_hdr = RequestHeader::new(ApiKey::DeleteAcls, 0, 14, Some("admin"));
        let mut del_buf = BytesMut::new();
        delete_req.encode(&mut del_buf, 0);
        let mut del_resp = engine
            .handle_connection_request(&mut admin_session, &del_hdr, &mut del_buf.freeze())
            .unwrap()
            .freeze();
        let _ = ResponseHeader::decode(&mut del_resp).unwrap();
        let del_resp_decoded = DeleteAclsResponse::decode(&mut del_resp, 0).unwrap();
        assert_eq!(del_resp_decoded.filter_results.len(), 1);
        assert_eq!(
            del_resp_decoded.filter_results[0].error_code,
            KafkaErrorCode::None
        );
        assert_eq!(del_resp_decoded.filter_results[0].matching_acls.len(), 1);

        // 8. Alice produces again -> fails (ACL was deleted)
        let mut p_buf3 = BytesMut::new();
        produce_req.encode(&mut p_buf3, 0);
        let mut p_resp3 = engine
            .handle_connection_request(&mut alice_session, &produce_hdr, &mut p_buf3.freeze())
            .unwrap()
            .freeze();
        let _ = ResponseHeader::decode(&mut p_resp3).unwrap();
        let produce_resp3 = ProduceResponse::decode(&mut p_resp3, 0).unwrap();
        assert_eq!(
            produce_resp3.responses[0].partitions[0].error_code,
            KafkaErrorCode::TopicAuthorizationFailed
        );
    }

    #[test]
    fn test_engine_create_and_delete_topics_lifecycle() {
        let wal = Arc::new(MemoryWal::new());
        let storage = Arc::new(MemoryObjectStorage::new());
        let log_cache = Arc::new(LogCache::new(1024 * 1024));
        let block_cache = Arc::new(BlockCache::new(1024 * 1024));
        let cluster = Arc::new(ClusterState::new(
            1,
            "127.0.0.1",
            9092,
            "test-cluster",
            wal,
            storage,
            log_cache,
            block_cache,
        ));
        let coordinator = Arc::new(GroupCoordinator::new());
        let engine = BrokerEngine::new(cluster.clone(), coordinator);

        let mut session = ConnectionAuthState::Authenticated {
            principal: "admin".to_string(),
        };

        // 1. CreateTopics with validate_only = true
        let req_validate = CreateTopicsRequest {
            topics: vec![CreatableTopic {
                name: "app-events".into(),
                num_partitions: 3,
                replication_factor: 1,
                assignments: Vec::new(),
                configs: vec![CreateTopicsConfig {
                    name: "cleanup.policy".into(),
                    value: Some("compact".into()),
                }],
            }],
            timeout_ms: 5000,
            validate_only: true,
        };
        let hdr1 = RequestHeader::new(ApiKey::CreateTopics, 1, 100, Some("test-admin"));
        let mut buf1 = BytesMut::new();
        req_validate.encode(&mut buf1, 1);
        let mut resp1 = engine
            .handle_connection_request(&mut session, &hdr1, &mut buf1.freeze())
            .unwrap()
            .freeze();
        let _ = ResponseHeader::decode(&mut resp1).unwrap();
        let create_resp1 = CreateTopicsResponse::decode(&mut resp1, 1).unwrap();
        assert_eq!(create_resp1.topics.len(), 1);
        assert_eq!(create_resp1.topics[0].name, "app-events");
        assert_eq!(create_resp1.topics[0].error_code, KafkaErrorCode::None);
        // Ensure validate_only didn't create partitions
        assert!(!cluster.has_topic("app-events"));

        // 2. CreateTopics with validate_only = false (actual creation)
        let req_create = CreateTopicsRequest {
            topics: vec![CreatableTopic {
                name: "app-events".into(),
                num_partitions: 3,
                replication_factor: 1,
                assignments: Vec::new(),
                configs: vec![CreateTopicsConfig {
                    name: "cleanup.policy".into(),
                    value: Some("compact".into()),
                }],
            }],
            timeout_ms: 5000,
            validate_only: false,
        };
        let hdr2 = RequestHeader::new(ApiKey::CreateTopics, 2, 101, Some("test-admin"));
        let mut buf2 = BytesMut::new();
        req_create.encode(&mut buf2, 2);
        let mut resp2 = engine
            .handle_connection_request(&mut session, &hdr2, &mut buf2.freeze())
            .unwrap()
            .freeze();
        let _ = ResponseHeader::decode(&mut resp2).unwrap();
        let create_resp2 = CreateTopicsResponse::decode(&mut resp2, 2).unwrap();
        assert_eq!(create_resp2.topics.len(), 1);
        assert_eq!(create_resp2.topics[0].name, "app-events");
        assert_eq!(create_resp2.topics[0].error_code, KafkaErrorCode::None);
        assert!(cluster.has_topic("app-events"));
        assert_eq!(cluster.partition_count(), 3);

        // 3. Duplicate creation attempt returns TopicAlreadyExists
        let mut buf3 = BytesMut::new();
        req_create.encode(&mut buf3, 2);
        let mut resp3 = engine
            .handle_connection_request(&mut session, &hdr2, &mut buf3.freeze())
            .unwrap()
            .freeze();
        let _ = ResponseHeader::decode(&mut resp3).unwrap();
        let create_resp3 = CreateTopicsResponse::decode(&mut resp3, 2).unwrap();
        assert_eq!(
            create_resp3.topics[0].error_code,
            KafkaErrorCode::TopicAlreadyExists
        );

        // 4. Invalid topic requests
        let req_invalid = CreateTopicsRequest {
            topics: vec![
                CreatableTopic {
                    name: "invalid/topic/slash".into(),
                    num_partitions: 1,
                    replication_factor: 1,
                    assignments: Vec::new(),
                    configs: Vec::new(),
                },
                CreatableTopic {
                    name: "zero-partitions".into(),
                    num_partitions: 0,
                    replication_factor: 1,
                    assignments: Vec::new(),
                    configs: Vec::new(),
                },
            ],
            timeout_ms: 5000,
            validate_only: false,
        };
        let mut buf4 = BytesMut::new();
        req_invalid.encode(&mut buf4, 2);
        let mut resp4 = engine
            .handle_connection_request(&mut session, &hdr2, &mut buf4.freeze())
            .unwrap()
            .freeze();
        let _ = ResponseHeader::decode(&mut resp4).unwrap();
        let create_resp4 = CreateTopicsResponse::decode(&mut resp4, 2).unwrap();
        assert_eq!(
            create_resp4.topics[0].error_code,
            KafkaErrorCode::InvalidTopicException
        );
        assert_eq!(
            create_resp4.topics[1].error_code,
            KafkaErrorCode::InvalidPartitions
        );

        // 5. Metadata verification (v4+ carries allow_auto_topic_creation)
        let meta_req = MetadataRequest {
            topics: Some(vec!["app-events".into(), "nonexistent".into()]),
            allow_auto_topic_creation: false,
            ..Default::default()
        };
        let meta_hdr = RequestHeader::new(ApiKey::Metadata, 4, 102, Some("client"));
        let mut meta_buf = BytesMut::new();
        meta_req.encode(&mut meta_buf, 4);
        let mut meta_resp = engine
            .handle_connection_request(&mut session, &meta_hdr, &mut meta_buf.freeze())
            .unwrap()
            .freeze();
        let _ = ResponseHeader::decode(&mut meta_resp).unwrap();
        let decoded_meta = MetadataResponse::decode(&mut meta_resp, 4).unwrap();
        let app_events_meta = decoded_meta
            .topics
            .iter()
            .find(|t| t.name == "app-events")
            .unwrap();
        assert_eq!(app_events_meta.error_code, KafkaErrorCode::None);
        assert_eq!(app_events_meta.partitions.len(), 3);
        let non_meta = decoded_meta
            .topics
            .iter()
            .find(|t| t.name == "nonexistent")
            .unwrap();
        assert_eq!(non_meta.error_code, KafkaErrorCode::UnknownTopicOrPartition);

        // 6. DeleteTopics
        let del_req = DeleteTopicsRequest {
            topic_names: vec!["app-events".into(), "ghost-topic".into()],
            timeout_ms: 5000,
        };
        let del_hdr = RequestHeader::new(ApiKey::DeleteTopics, 1, 103, Some("admin"));
        let mut del_buf = BytesMut::new();
        del_req.encode(&mut del_buf, 1);
        let mut del_resp = engine
            .handle_connection_request(&mut session, &del_hdr, &mut del_buf.freeze())
            .unwrap()
            .freeze();
        let _ = ResponseHeader::decode(&mut del_resp).unwrap();
        let decoded_del = DeleteTopicsResponse::decode(&mut del_resp, 1).unwrap();
        assert_eq!(decoded_del.responses.len(), 2);
        assert_eq!(decoded_del.responses[0].name, "app-events");
        assert_eq!(decoded_del.responses[0].error_code, KafkaErrorCode::None);
        assert_eq!(decoded_del.responses[1].name, "ghost-topic");
        assert_eq!(
            decoded_del.responses[1].error_code,
            KafkaErrorCode::UnknownTopicOrPartition
        );

        // Verify topic is gone from cluster
        assert!(!cluster.has_topic("app-events"));
        assert_eq!(cluster.partition_count(), 0);
    }

    #[test]
    fn test_describe_and_alter_configs_handler() {
        let engine = create_test_engine();
        let cluster = engine.cluster_state.clone();
        let mut session = ConnectionAuthState::Authenticated {
            principal: "admin".into(),
        };

        // Create a topic "orders"
        cluster
            .create_topic("orders", 2, 1, HashMap::new())
            .unwrap();

        // 1. DescribeConfigs for "orders" (Topic) and "1" (Broker)
        let desc_req = DescribeConfigsRequest {
            resources: vec![
                DescribeConfigsResource {
                    resource_type: 2, // Topic
                    resource_name: "orders".into(),
                    configuration_keys: Some(vec!["cleanup.policy".into(), "retention.ms".into()]),
                },
                DescribeConfigsResource {
                    resource_type: 4, // Broker
                    resource_name: "1".into(),
                    configuration_keys: None,
                },
            ],
            include_synonyms: true,
        };
        let desc_hdr = RequestHeader::new(ApiKey::DescribeConfigs, 1, 501, Some("admin"));
        let mut buf = BytesMut::new();
        desc_req.encode(&mut buf, 1);
        let mut resp = engine
            .handle_connection_request(&mut session, &desc_hdr, &mut buf.freeze())
            .unwrap()
            .freeze();
        let _ = ResponseHeader::decode(&mut resp).unwrap();
        let desc_resp = DescribeConfigsResponse::decode(&mut resp, 1).unwrap();
        assert_eq!(desc_resp.results.len(), 2);
        assert_eq!(desc_resp.results[0].resource_name, "orders");
        assert_eq!(desc_resp.results[0].error_code, KafkaErrorCode::None);
        let retention = desc_resp.results[0]
            .configs
            .iter()
            .find(|c| c.name == "retention.ms")
            .unwrap();
        assert_eq!(retention.value.as_deref(), Some("604800000"));
        assert_eq!(retention.config_source, 5); // DefaultConfig

        // 2. AlterConfigs with validate_only = true
        let alter_val_req = AlterConfigsRequest {
            resources: vec![AlterConfigsResource {
                resource_type: 2,
                resource_name: "orders".into(),
                configs: vec![AlterableConfig {
                    name: "retention.ms".into(),
                    value: Some("86400000".into()),
                }],
            }],
            validate_only: true,
        };
        let alter_val_hdr = RequestHeader::new(ApiKey::AlterConfigs, 1, 502, Some("admin"));
        let mut buf2 = BytesMut::new();
        alter_val_req.encode(&mut buf2, 1);
        let mut resp2 = engine
            .handle_connection_request(&mut session, &alter_val_hdr, &mut buf2.freeze())
            .unwrap()
            .freeze();
        let _ = ResponseHeader::decode(&mut resp2).unwrap();
        let alter_val_resp = AlterConfigsResponse::decode(&mut resp2, 1).unwrap();
        assert_eq!(alter_val_resp.responses[0].error_code, KafkaErrorCode::None);

        // Verify config was NOT altered
        let desc_res_check = cluster
            .describe_topic_configs("orders", Some(&["retention.ms".into()]))
            .unwrap();
        assert_eq!(desc_res_check[0].value.as_deref(), Some("604800000"));

        // 3. AlterConfigs with validate_only = false (commit changes)
        let alter_commit_req = AlterConfigsRequest {
            resources: vec![AlterConfigsResource {
                resource_type: 2,
                resource_name: "orders".into(),
                configs: vec![AlterableConfig {
                    name: "retention.ms".into(),
                    value: Some("86400000".into()),
                }],
            }],
            validate_only: false,
        };
        let alter_commit_hdr = RequestHeader::new(ApiKey::AlterConfigs, 1, 503, Some("admin"));
        let mut buf3 = BytesMut::new();
        alter_commit_req.encode(&mut buf3, 1);
        let mut resp3 = engine
            .handle_connection_request(&mut session, &alter_commit_hdr, &mut buf3.freeze())
            .unwrap()
            .freeze();
        let _ = ResponseHeader::decode(&mut resp3).unwrap();
        let alter_commit_resp = AlterConfigsResponse::decode(&mut resp3, 1).unwrap();
        assert_eq!(
            alter_commit_resp.responses[0].error_code,
            KafkaErrorCode::None
        );

        // 4. DescribeConfigs confirms retention.ms is now 86400000
        let mut buf4 = BytesMut::new();
        desc_req.encode(&mut buf4, 1);
        let mut resp4 = engine
            .handle_connection_request(&mut session, &desc_hdr, &mut buf4.freeze())
            .unwrap()
            .freeze();
        let _ = ResponseHeader::decode(&mut resp4).unwrap();
        let desc_resp4 = DescribeConfigsResponse::decode(&mut resp4, 1).unwrap();
        let updated_retention = desc_resp4.results[0]
            .configs
            .iter()
            .find(|c| c.name == "retention.ms")
            .unwrap();
        assert_eq!(updated_retention.value.as_deref(), Some("86400000"));
        assert_eq!(updated_retention.config_source, 1); // DynamicTopicConfig

        // 5. DescribeConfigs & AlterConfigs for non-existent topic
        let non_desc_req = DescribeConfigsRequest {
            resources: vec![DescribeConfigsResource {
                resource_type: 2,
                resource_name: "ghost-topic".into(),
                configuration_keys: None,
            }],
            include_synonyms: false,
        };
        let mut buf5 = BytesMut::new();
        non_desc_req.encode(&mut buf5, 1);
        let mut resp5 = engine
            .handle_connection_request(&mut session, &desc_hdr, &mut buf5.freeze())
            .unwrap()
            .freeze();
        let _ = ResponseHeader::decode(&mut resp5).unwrap();
        let desc_resp5 = DescribeConfigsResponse::decode(&mut resp5, 1).unwrap();
        assert_eq!(
            desc_resp5.results[0].error_code,
            KafkaErrorCode::UnknownTopicOrPartition
        );
    }

    #[test]
    fn test_consumer_groups_admin_handler() {
        let engine = create_test_engine();
        let coord = engine.coordinator.clone();
        let mut session = ConnectionAuthState::Authenticated {
            principal: "admin".into(),
        };

        // 1. ListGroups initially empty
        let list_hdr = RequestHeader::new(ApiKey::ListGroups, 1, 601, Some("admin"));
        let mut list_buf = BytesMut::new();
        ListGroupsRequest {}.encode(&mut list_buf, 1);
        let mut list_resp_bytes = engine
            .handle_connection_request(&mut session, &list_hdr, &mut list_buf.freeze())
            .unwrap()
            .freeze();
        let _ = ResponseHeader::decode(&mut list_resp_bytes).unwrap();
        let list_resp = ListGroupsResponse::decode(&mut list_resp_bytes, 1).unwrap();
        assert_eq!(list_resp.error_code, KafkaErrorCode::None);
        assert_eq!(list_resp.groups.len(), 0);

        // 2. Add member via coordinator
        let (_, gen, member_id, _) =
            coord.handle_join_group("billing-workers", "", "client-billing", "consumer");
        let mut assignments = HashMap::new();
        assignments.insert(member_id.clone(), vec![0xAA, 0xBB]);
        let _ = coord.handle_sync_group("billing-workers", gen, &member_id, assignments);

        // 3. ListGroups now contains billing-workers
        let mut list_buf2 = BytesMut::new();
        ListGroupsRequest {}.encode(&mut list_buf2, 1);
        let mut list_resp_bytes2 = engine
            .handle_connection_request(&mut session, &list_hdr, &mut list_buf2.freeze())
            .unwrap()
            .freeze();
        let _ = ResponseHeader::decode(&mut list_resp_bytes2).unwrap();
        let list_resp2 = ListGroupsResponse::decode(&mut list_resp_bytes2, 1).unwrap();
        assert_eq!(list_resp2.groups.len(), 1);
        assert_eq!(list_resp2.groups[0].group_id, "billing-workers");
        assert_eq!(list_resp2.groups[0].protocol_type, "consumer");

        // 4. DescribeGroups returns group details
        let desc_req = DescribeGroupsRequest {
            groups: vec!["billing-workers".into(), "phantom".into()],
        };
        let desc_hdr = RequestHeader::new(ApiKey::DescribeGroups, 1, 602, Some("admin"));
        let mut desc_buf = BytesMut::new();
        desc_req.encode(&mut desc_buf, 1);
        let mut desc_resp_bytes = engine
            .handle_connection_request(&mut session, &desc_hdr, &mut desc_buf.freeze())
            .unwrap()
            .freeze();
        let _ = ResponseHeader::decode(&mut desc_resp_bytes).unwrap();
        let desc_resp = DescribeGroupsResponse::decode(&mut desc_resp_bytes, 1).unwrap();
        assert_eq!(desc_resp.groups.len(), 2);
        let billing = desc_resp
            .groups
            .iter()
            .find(|g| g.group_id == "billing-workers")
            .unwrap();
        assert_eq!(billing.group_state, "Stable");
        assert_eq!(billing.members.len(), 1);
        assert_eq!(billing.members[0].member_id, member_id);
        let phantom = desc_resp
            .groups
            .iter()
            .find(|g| g.group_id == "phantom")
            .unwrap();
        assert_eq!(phantom.group_state, "Dead");

        // 5. DeleteGroups on active group -> NonEmptyGroup
        let del_req = DeleteGroupsRequest {
            groups_names: vec!["billing-workers".into()],
        };
        let del_hdr = RequestHeader::new(ApiKey::DeleteGroups, 1, 603, Some("admin"));
        let mut del_buf = BytesMut::new();
        del_req.encode(&mut del_buf, 1);
        let mut del_resp_bytes = engine
            .handle_connection_request(&mut session, &del_hdr, &mut del_buf.freeze())
            .unwrap()
            .freeze();
        let _ = ResponseHeader::decode(&mut del_resp_bytes).unwrap();
        let del_resp = DeleteGroupsResponse::decode(&mut del_resp_bytes, 1).unwrap();
        assert_eq!(del_resp.results.len(), 1);
        assert_eq!(
            del_resp.results[0].error_code,
            KafkaErrorCode::NonEmptyGroup
        );

        // 6. LeaveGroup -> member departs, group becomes empty
        let leave_req = LeaveGroupRequest {
            group_id: "billing-workers".into(),
            member_id: member_id.clone(),
            members: Vec::new(),
        };
        let leave_hdr = RequestHeader::new(ApiKey::LeaveGroup, 1, 604, Some("client"));
        let mut leave_buf = BytesMut::new();
        leave_req.encode(&mut leave_buf, 1);
        let _ = engine
            .handle_connection_request(&mut session, &leave_hdr, &mut leave_buf.freeze())
            .unwrap();

        // 7. DeleteGroups on empty group -> None (success)
        let mut del_buf2 = BytesMut::new();
        del_req.encode(&mut del_buf2, 1);
        let mut del_resp_bytes2 = engine
            .handle_connection_request(&mut session, &del_hdr, &mut del_buf2.freeze())
            .unwrap()
            .freeze();
        let _ = ResponseHeader::decode(&mut del_resp_bytes2).unwrap();
        let del_resp2 = DeleteGroupsResponse::decode(&mut del_resp_bytes2, 1).unwrap();
        assert_eq!(del_resp2.results[0].error_code, KafkaErrorCode::None);

        // 8. DeleteGroups on already deleted group -> GroupIdNotFound
        let mut del_buf3 = BytesMut::new();
        del_req.encode(&mut del_buf3, 1);
        let mut del_resp_bytes3 = engine
            .handle_connection_request(&mut session, &del_hdr, &mut del_buf3.freeze())
            .unwrap()
            .freeze();
        let _ = ResponseHeader::decode(&mut del_resp_bytes3).unwrap();
        let del_resp3 = DeleteGroupsResponse::decode(&mut del_resp_bytes3, 1).unwrap();
        assert_eq!(
            del_resp3.results[0].error_code,
            KafkaErrorCode::GroupIdNotFound
        );
    }

    #[test]
    fn test_delete_records_and_create_partitions_handler() {
        let engine = create_test_engine();
        let mut session = ConnectionAuthState::Authenticated {
            principal: "admin".to_string(),
        };

        // 1. Create topic 'scale-topic' with 2 partitions
        let create_topic_req = CreateTopicsRequest {
            topics: vec![CreatableTopic {
                name: "scale-topic".into(),
                num_partitions: 2,
                replication_factor: 1,
                assignments: vec![],
                configs: vec![],
            }],
            timeout_ms: 1000,
            validate_only: false,
        };
        let mut ct_buf = BytesMut::new();
        create_topic_req.encode(&mut ct_buf, 0);
        let ct_hdr = RequestHeader::new(ApiKey::CreateTopics, 0, 700, Some("client"));
        let mut ct_resp_bytes = engine
            .handle_connection_request(&mut session, &ct_hdr, &mut ct_buf.freeze())
            .unwrap()
            .freeze();
        let _ = ResponseHeader::decode(&mut ct_resp_bytes).unwrap();
        let ct_resp = CreateTopicsResponse::decode(&mut ct_resp_bytes, 0).unwrap();
        assert_eq!(ct_resp.topics[0].error_code, KafkaErrorCode::None);

        // 2. CreatePartitions: expand to 1 (less than current 2) -> InvalidPartitions
        let cp_req_invalid = CreatePartitionsRequest {
            topic_partitions: vec![CreatePartitionsTopic {
                name: "scale-topic".into(),
                count: 1,
                assignments: None,
            }],
            timeout_ms: 1000,
            validate_only: false,
        };
        let mut cp_buf1 = BytesMut::new();
        cp_req_invalid.encode(&mut cp_buf1, 0);
        let cp_hdr = RequestHeader::new(ApiKey::CreatePartitions, 0, 701, Some("client"));
        let mut cp_resp_bytes1 = engine
            .handle_connection_request(&mut session, &cp_hdr, &mut cp_buf1.freeze())
            .unwrap()
            .freeze();
        let _ = ResponseHeader::decode(&mut cp_resp_bytes1).unwrap();
        let cp_resp1 = CreatePartitionsResponse::decode(&mut cp_resp_bytes1, 0).unwrap();
        assert_eq!(
            cp_resp1.results[0].error_code,
            KafkaErrorCode::InvalidPartitions
        );

        // 3. CreatePartitions: nonexistent topic -> UnknownTopicOrPartition
        let cp_req_unknown = CreatePartitionsRequest {
            topic_partitions: vec![CreatePartitionsTopic {
                name: "nonexistent-topic".into(),
                count: 5,
                assignments: None,
            }],
            timeout_ms: 1000,
            validate_only: false,
        };
        let mut cp_buf2 = BytesMut::new();
        cp_req_unknown.encode(&mut cp_buf2, 0);
        let mut cp_resp_bytes2 = engine
            .handle_connection_request(&mut session, &cp_hdr, &mut cp_buf2.freeze())
            .unwrap()
            .freeze();
        let _ = ResponseHeader::decode(&mut cp_resp_bytes2).unwrap();
        let cp_resp2 = CreatePartitionsResponse::decode(&mut cp_resp_bytes2, 0).unwrap();
        assert_eq!(
            cp_resp2.results[0].error_code,
            KafkaErrorCode::UnknownTopicOrPartition
        );

        // 4. CreatePartitions: expand to 4 with validate_only = true -> success, but partition count unchanged
        let cp_req_val = CreatePartitionsRequest {
            topic_partitions: vec![CreatePartitionsTopic {
                name: "scale-topic".into(),
                count: 4,
                assignments: None,
            }],
            timeout_ms: 1000,
            validate_only: true,
        };
        let mut cp_buf3 = BytesMut::new();
        cp_req_val.encode(&mut cp_buf3, 0);
        let mut cp_resp_bytes3 = engine
            .handle_connection_request(&mut session, &cp_hdr, &mut cp_buf3.freeze())
            .unwrap()
            .freeze();
        let _ = ResponseHeader::decode(&mut cp_resp_bytes3).unwrap();
        let cp_resp3 = CreatePartitionsResponse::decode(&mut cp_resp_bytes3, 0).unwrap();
        assert_eq!(cp_resp3.results[0].error_code, KafkaErrorCode::None);
        assert_eq!(
            engine
                .cluster_state
                .get_topic("scale-topic")
                .unwrap()
                .num_partitions,
            2
        );

        // 5. CreatePartitions: expand to 4 with validate_only = false -> success, partition count updated to 4
        let cp_req_apply = CreatePartitionsRequest {
            topic_partitions: vec![CreatePartitionsTopic {
                name: "scale-topic".into(),
                count: 4,
                assignments: None,
            }],
            timeout_ms: 1000,
            validate_only: false,
        };
        let mut cp_buf4 = BytesMut::new();
        cp_req_apply.encode(&mut cp_buf4, 0);
        let mut cp_resp_bytes4 = engine
            .handle_connection_request(&mut session, &cp_hdr, &mut cp_buf4.freeze())
            .unwrap()
            .freeze();
        let _ = ResponseHeader::decode(&mut cp_resp_bytes4).unwrap();
        let cp_resp4 = CreatePartitionsResponse::decode(&mut cp_resp_bytes4, 0).unwrap();
        assert_eq!(cp_resp4.results[0].error_code, KafkaErrorCode::None);
        assert_eq!(
            engine
                .cluster_state
                .get_topic("scale-topic")
                .unwrap()
                .num_partitions,
            4
        );
        // Verify newly created partition 3 is accessible
        assert!(engine
            .cluster_state
            .get_partition(&TopicPartition::new("scale-topic", 3))
            .is_some());

        // 6. Produce 5 records to partition 0 (offsets 0..5)
        let tp0 = TopicPartition::new("scale-topic", 0);
        let p0 = engine.cluster_state.get_or_create_partition(&tp0);
        for i in 0..5 {
            let _ = p0
                .append_records(Bytes::from(format!("record-{}", i)))
                .unwrap();
        }
        assert_eq!(p0.high_watermark(), 5);
        assert_eq!(p0.log_start_offset(), 0);

        // 7. DeleteRecords: offset 10 (> HW 5) -> OffsetOutOfRange, low_watermark: -1
        let del_rec_req1 = DeleteRecordsRequest {
            topics: vec![DeleteRecordsTopic {
                name: "scale-topic".into(),
                partitions: vec![DeleteRecordsPartition {
                    partition_index: 0,
                    offset: 10,
                }],
            }],
            timeout_ms: 1000,
        };
        let del_rec_hdr = RequestHeader::new(ApiKey::DeleteRecords, 0, 702, Some("client"));
        let mut dr_buf1 = BytesMut::new();
        del_rec_req1.encode(&mut dr_buf1, 0);
        let mut dr_resp_bytes1 = engine
            .handle_connection_request(&mut session, &del_rec_hdr, &mut dr_buf1.freeze())
            .unwrap()
            .freeze();
        let _ = ResponseHeader::decode(&mut dr_resp_bytes1).unwrap();
        let dr_resp1 = DeleteRecordsResponse::decode(&mut dr_resp_bytes1, 0).unwrap();
        assert_eq!(
            dr_resp1.topics[0].partitions[0].error_code,
            KafkaErrorCode::OffsetOutOfRange
        );
        assert_eq!(dr_resp1.topics[0].partitions[0].low_watermark, -1);

        // 8. DeleteRecords: offset 3 -> None, low_watermark: 3
        let del_rec_req2 = DeleteRecordsRequest {
            topics: vec![DeleteRecordsTopic {
                name: "scale-topic".into(),
                partitions: vec![DeleteRecordsPartition {
                    partition_index: 0,
                    offset: 3,
                }],
            }],
            timeout_ms: 1000,
        };
        let mut dr_buf2 = BytesMut::new();
        del_rec_req2.encode(&mut dr_buf2, 0);
        let mut dr_resp_bytes2 = engine
            .handle_connection_request(&mut session, &del_rec_hdr, &mut dr_buf2.freeze())
            .unwrap()
            .freeze();
        let _ = ResponseHeader::decode(&mut dr_resp_bytes2).unwrap();
        let dr_resp2 = DeleteRecordsResponse::decode(&mut dr_resp_bytes2, 0).unwrap();
        assert_eq!(
            dr_resp2.topics[0].partitions[0].error_code,
            KafkaErrorCode::None
        );
        assert_eq!(dr_resp2.topics[0].partitions[0].low_watermark, 3);
        assert_eq!(p0.log_start_offset(), 3);

        // 9. DeleteRecords: offset -1 (delete up to HW) -> None, low_watermark: 5
        let del_rec_req3 = DeleteRecordsRequest {
            topics: vec![DeleteRecordsTopic {
                name: "scale-topic".into(),
                partitions: vec![DeleteRecordsPartition {
                    partition_index: 0,
                    offset: -1,
                }],
            }],
            timeout_ms: 1000,
        };
        let mut dr_buf3 = BytesMut::new();
        del_rec_req3.encode(&mut dr_buf3, 0);
        let mut dr_resp_bytes3 = engine
            .handle_connection_request(&mut session, &del_rec_hdr, &mut dr_buf3.freeze())
            .unwrap()
            .freeze();
        let _ = ResponseHeader::decode(&mut dr_resp_bytes3).unwrap();
        let dr_resp3 = DeleteRecordsResponse::decode(&mut dr_resp_bytes3, 0).unwrap();
        assert_eq!(
            dr_resp3.topics[0].partitions[0].error_code,
            KafkaErrorCode::None
        );
        assert_eq!(dr_resp3.topics[0].partitions[0].low_watermark, 5);
        assert_eq!(p0.log_start_offset(), 5);
    }

    #[tokio::test]
    async fn test_process_connection_pipelined_and_large_frame_detach() {
        let engine = Arc::new(create_test_engine());
        let (mut client, server) = tokio::io::duplex(256 * 1024);

        let engine_task = Arc::clone(&engine);
        let server_handle =
            tokio::spawn(async move { engine_task.process_connection(server).await });

        let make_produce_frame = |corr_id: i32, payload_len: usize| -> BytesMut {
            let hdr = RequestHeader {
                api_key: ApiKey::Produce,
                api_version: 3,
                correlation_id: corr_id,
                client_id: Some("framing-test".into()),
            };
            let req = ProduceRequest {
                acks: 1,
                timeout_ms: 1000,
                topic_data: vec![TopicProduceData {
                    topic: "framing-topic".into(),
                    partitions: vec![PartitionProduceData {
                        partition: 0,
                        records: Bytes::from(vec![b'x'; payload_len]),
                    }],
                }],
            };
            let mut body = BytesMut::with_capacity(payload_len + 128);
            hdr.encode(&mut body);
            req.encode(&mut body, 3);
            let mut framed = BytesMut::with_capacity(4 + body.len());
            framed.put_i32(body.len() as i32);
            framed.extend_from_slice(&body);
            framed
        };

        // 1. Send 3 pipelined small frames in a single write (exercises `split_to` slab reuse)
        let mut burst = BytesMut::new();
        burst.extend_from_slice(&make_produce_frame(101, 256));
        burst.extend_from_slice(&make_produce_frame(102, 512));
        burst.extend_from_slice(&make_produce_frame(103, 1024));
        client.write_all(&burst).await.unwrap();

        for expected_corr in [101, 102, 103] {
            let mut len_buf = [0u8; 4];
            client.read_exact(&mut len_buf).await.unwrap();
            let resp_len = i32::from_be_bytes(len_buf) as usize;
            let mut resp_buf = vec![0u8; resp_len];
            client.read_exact(&mut resp_buf).await.unwrap();
            let mut resp_bytes = Bytes::from(resp_buf);
            let rh = ResponseHeader::decode(&mut resp_bytes).unwrap();
            assert_eq!(rh.correlation_id, expected_corr);
            let pr = ProduceResponse::decode(&mut resp_bytes, 3).unwrap();
            assert_eq!(
                pr.responses[0].partitions[0].error_code,
                KafkaErrorCode::None
            );
        }

        // 2. Send a large (>64 KiB) exact-boundary frame (exercises `std::mem::take` detach)
        let large_frame = make_produce_frame(201, 96 * 1024);
        client.write_all(&large_frame).await.unwrap();
        let mut len_buf = [0u8; 4];
        client.read_exact(&mut len_buf).await.unwrap();
        let resp_len = i32::from_be_bytes(len_buf) as usize;
        let mut resp_buf = vec![0u8; resp_len];
        client.read_exact(&mut resp_buf).await.unwrap();
        let mut resp_bytes = Bytes::from(resp_buf);
        let rh = ResponseHeader::decode(&mut resp_bytes).unwrap();
        assert_eq!(rh.correlation_id, 201);
        let pr = ProduceResponse::decode(&mut resp_bytes, 3).unwrap();
        assert_eq!(
            pr.responses[0].partitions[0].error_code,
            KafkaErrorCode::None
        );

        // 3. Follow immediately with a small frame (exercises fresh 64 KiB refill after detach)
        let trailing = make_produce_frame(301, 128);
        client.write_all(&trailing).await.unwrap();
        client.read_exact(&mut len_buf).await.unwrap();
        let resp_len = i32::from_be_bytes(len_buf) as usize;
        let mut resp_buf = vec![0u8; resp_len];
        client.read_exact(&mut resp_buf).await.unwrap();
        let mut resp_bytes = Bytes::from(resp_buf);
        let rh = ResponseHeader::decode(&mut resp_bytes).unwrap();
        assert_eq!(rh.correlation_id, 301);
        let pr = ProduceResponse::decode(&mut resp_bytes, 3).unwrap();
        assert_eq!(
            pr.responses[0].partitions[0].error_code,
            KafkaErrorCode::None
        );

        // Clean EOF shutdown
        drop(client);
        server_handle.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn test_consumer_group_join_sync_rebalance_over_duplex_connections() {
        use oxidemq_protocol::messages::{
            JoinGroupRequestProtocol, LeaveGroupMember, SyncGroupRequestAssignment,
        };

        let engine = Arc::new(create_test_engine());

        async fn send_frame<S: AsyncRead + AsyncWrite + Unpin>(
            stream: &mut S,
            header: &RequestHeader,
            payload: &[u8],
        ) -> Bytes {
            let mut body = BytesMut::new();
            header.encode(&mut body);
            body.extend_from_slice(payload);
            let mut framed = BytesMut::with_capacity(4 + body.len());
            framed.put_i32(body.len() as i32);
            framed.extend_from_slice(&body);
            stream.write_all(&framed).await.unwrap();
            stream.flush().await.unwrap();

            let mut len_buf = [0u8; 4];
            stream.read_exact(&mut len_buf).await.unwrap();
            let resp_len = i32::from_be_bytes(len_buf) as usize;
            let mut resp_buf = vec![0u8; resp_len];
            stream.read_exact(&mut resp_buf).await.unwrap();
            let mut resp = Bytes::from(resp_buf);
            let rh = ResponseHeader::decode(&mut resp).unwrap();
            assert_eq!(rh.correlation_id, header.correlation_id);
            resp
        }

        let (mut c1, s1) = tokio::io::duplex(64 * 1024);
        let (mut c2, s2) = tokio::io::duplex(64 * 1024);
        let e1 = engine.clone();
        let e2 = engine.clone();
        let h1 = tokio::spawn(async move { e1.process_connection(s1).await });
        let h2 = tokio::spawn(async move { e2.process_connection(s2).await });

        let encode_join = |member_id: &str, meta: &'static [u8]| {
            let req = JoinGroupRequest {
                group_id: "duplex-cg".into(),
                session_timeout_ms: 10_000,
                rebalance_timeout_ms: 5_000,
                member_id: member_id.into(),
                group_instance_id: None,
                protocol_type: "consumer".into(),
                protocols: vec![JoinGroupRequestProtocol {
                    name: "range".into(),
                    metadata: Bytes::from_static(meta),
                }],
            };
            let mut buf = BytesMut::new();
            req.encode(&mut buf, 5);
            buf.freeze()
        };

        // 1. Consumer 1 JoinGroup v5 with empty member_id -> MemberIdRequired
        let hdr = RequestHeader::new(ApiKey::JoinGroup, 5, 1, Some("c1"));
        let mut resp = send_frame(&mut c1, &hdr, &encode_join("", b"sub-c1")).await;
        let jg0 = JoinGroupResponse::decode(&mut resp, 5).unwrap();
        assert_eq!(jg0.error_code, KafkaErrorCode::MemberIdRequired);
        let m1 = jg0.member_id;

        // 2. Consumer 1 rejoins -> immediate leader in gen 1
        let hdr = RequestHeader::new(ApiKey::JoinGroup, 5, 2, Some("c1"));
        let mut resp = send_frame(&mut c1, &hdr, &encode_join(&m1, b"sub-c1")).await;
        let jg1 = JoinGroupResponse::decode(&mut resp, 5).unwrap();
        assert_eq!(jg1.error_code, KafkaErrorCode::None);
        assert_eq!(jg1.generation_id, 1);
        assert_eq!(jg1.leader, m1);
        assert_eq!(jg1.members.len(), 1);
        assert_eq!(jg1.members[0].metadata, Bytes::from_static(b"sub-c1"));

        // 3. Consumer 1 SyncGroup v3
        let mut sg_buf = BytesMut::new();
        SyncGroupRequest {
            group_id: "duplex-cg".into(),
            generation_id: 1,
            member_id: m1.clone(),
            group_instance_id: None,
            assignments: vec![SyncGroupRequestAssignment {
                member_id: m1.clone(),
                assignment: Bytes::from_static(b"all-parts"),
            }],
        }
        .encode(&mut sg_buf, 3);
        let hdr = RequestHeader::new(ApiKey::SyncGroup, 3, 3, Some("c1"));
        let mut resp = send_frame(&mut c1, &hdr, &sg_buf).await;
        let sg1 = SyncGroupResponse::decode(&mut resp, 3).unwrap();
        assert_eq!(sg1.error_code, KafkaErrorCode::None);
        assert_eq!(sg1.assignment, Bytes::from_static(b"all-parts"));

        // 4. Consumer 2 obtains member_id and initiates rebalance on its connection
        let hdr = RequestHeader::new(ApiKey::JoinGroup, 5, 10, Some("c2"));
        let mut resp = send_frame(&mut c2, &hdr, &encode_join("", b"sub-c2")).await;
        let jg_c2_0 = JoinGroupResponse::decode(&mut resp, 5).unwrap();
        assert_eq!(jg_c2_0.error_code, KafkaErrorCode::MemberIdRequired);
        let m2 = jg_c2_0.member_id;

        let m2_for_task = m2.clone();
        let c2_join_payload = encode_join(&m2, b"sub-c2");
        let c2_task = tokio::spawn(async move {
            let hdr = RequestHeader::new(ApiKey::JoinGroup, 5, 11, Some("c2"));
            let mut resp = send_frame(&mut c2, &hdr, &c2_join_payload).await;
            let jg = JoinGroupResponse::decode(&mut resp, 5).unwrap();
            assert_eq!(jg.error_code, KafkaErrorCode::None);
            assert_eq!(jg.generation_id, 2);
            assert!(jg.members.is_empty()); // follower

            // Follower sends SyncGroup immediately (waits on sync barrier for leader)
            let mut sg_buf = BytesMut::new();
            SyncGroupRequest {
                group_id: "duplex-cg".into(),
                generation_id: 2,
                member_id: m2_for_task.clone(),
                group_instance_id: None,
                assignments: Vec::new(),
            }
            .encode(&mut sg_buf, 3);
            let hdr = RequestHeader::new(ApiKey::SyncGroup, 3, 12, Some("c2"));
            let mut resp = send_frame(&mut c2, &hdr, &sg_buf).await;
            let sg = SyncGroupResponse::decode(&mut resp, 3).unwrap();
            assert_eq!(sg.error_code, KafkaErrorCode::None);
            assert_eq!(sg.assignment, Bytes::from_static(b"p2-p3"));

            // LeaveGroup v3 cleanly
            let mut lg_buf = BytesMut::new();
            LeaveGroupRequest {
                group_id: "duplex-cg".into(),
                member_id: m2_for_task.clone(),
                members: vec![LeaveGroupMember {
                    member_id: m2_for_task.clone(),
                    group_instance_id: None,
                }],
            }
            .encode(&mut lg_buf, 3);
            let hdr = RequestHeader::new(ApiKey::LeaveGroup, 3, 13, Some("c2"));
            let mut resp = send_frame(&mut c2, &hdr, &lg_buf).await;
            let lg = LeaveGroupResponse::decode(&mut resp, 3).unwrap();
            assert_eq!(lg.error_code, KafkaErrorCode::None);
            assert_eq!(lg.members.len(), 1);
            assert_eq!(lg.members[0].error_code, KafkaErrorCode::None);
            drop(c2);
        });

        tokio::time::sleep(std::time::Duration::from_millis(30)).await;

        // 5. Consumer 1 heartbeats -> gets RebalanceInProgress, rejoins gen 2 as leader
        let mut hb_buf = BytesMut::new();
        HeartbeatRequest {
            group_id: "duplex-cg".into(),
            generation_id: 1,
            member_id: m1.clone(),
            group_instance_id: None,
        }
        .encode(&mut hb_buf, 3);
        let hdr = RequestHeader::new(ApiKey::Heartbeat, 3, 4, Some("c1"));
        let mut resp = send_frame(&mut c1, &hdr, &hb_buf).await;
        let hb = HeartbeatResponse::decode(&mut resp, 3).unwrap();
        assert_eq!(hb.error_code, KafkaErrorCode::RebalanceInProgress);

        let hdr = RequestHeader::new(ApiKey::JoinGroup, 5, 5, Some("c1"));
        let mut resp = send_frame(&mut c1, &hdr, &encode_join(&m1, b"sub-c1")).await;
        let jg2 = JoinGroupResponse::decode(&mut resp, 5).unwrap();
        assert_eq!(jg2.error_code, KafkaErrorCode::None);
        assert_eq!(jg2.generation_id, 2);
        assert_eq!(jg2.leader, m1);
        assert_eq!(jg2.members.len(), 2);

        // 6. Leader submits assignments for both members, waking follower c2
        let mut sg2_buf = BytesMut::new();
        SyncGroupRequest {
            group_id: "duplex-cg".into(),
            generation_id: 2,
            member_id: m1.clone(),
            group_instance_id: None,
            assignments: vec![
                SyncGroupRequestAssignment {
                    member_id: m1.clone(),
                    assignment: Bytes::from_static(b"p0-p1"),
                },
                SyncGroupRequestAssignment {
                    member_id: m2.clone(),
                    assignment: Bytes::from_static(b"p2-p3"),
                },
            ],
        }
        .encode(&mut sg2_buf, 3);
        let hdr = RequestHeader::new(ApiKey::SyncGroup, 3, 6, Some("c1"));
        let mut resp = send_frame(&mut c1, &hdr, &sg2_buf).await;
        let sg2 = SyncGroupResponse::decode(&mut resp, 3).unwrap();
        assert_eq!(sg2.error_code, KafkaErrorCode::None);
        assert_eq!(sg2.assignment, Bytes::from_static(b"p0-p1"));

        // Wait for c2 to finish SyncGroup + LeaveGroup v3
        c2_task.await.unwrap();

        // 7. OffsetFetch with topics=None returns all committed offsets for group
        engine
            .coordinator
            .commit_offset("duplex-cg", TopicPartition::new("orders", 0), 42);
        let mut of_buf = BytesMut::new();
        OffsetFetchRequest {
            group_id: "duplex-cg".into(),
            topics: None,
        }
        .encode(&mut of_buf, 5);
        let hdr = RequestHeader::new(ApiKey::OffsetFetch, 5, 7, Some("c1"));
        let mut resp = send_frame(&mut c1, &hdr, &of_buf).await;
        let of_resp = OffsetFetchResponse::decode(&mut resp, 5).unwrap();
        assert_eq!(of_resp.error_code, KafkaErrorCode::None);
        assert_eq!(of_resp.topics.len(), 1);
        assert_eq!(of_resp.topics[0].topic, "orders");
        assert_eq!(of_resp.topics[0].partitions[0].offset, 42);

        drop(c1);
        h1.await.unwrap().unwrap();
        h2.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn test_fetch_long_polling_max_wait_wakeup_and_retention_out_of_range() {
        use oxidemq_protocol::messages::{FetchPartition, FetchTopic};

        let engine = Arc::new(create_test_engine());
        let (mut client, server) = tokio::io::duplex(64 * 1024);
        let server_engine = Arc::clone(&engine);
        let server_handle =
            tokio::spawn(async move { server_engine.process_connection(server).await });

        async fn send_fetch<S: AsyncRead + AsyncWrite + Unpin>(
            stream: &mut S,
            corr_id: i32,
            topic: &str,
            fetch_offset: i64,
            max_wait_ms: i32,
            min_bytes: i32,
        ) -> FetchResponse {
            let hdr = RequestHeader::new(ApiKey::Fetch, 6, corr_id, Some("lp-consumer"));
            let req = FetchRequest {
                max_wait_ms,
                min_bytes,
                max_bytes: 1024 * 1024,
                isolation_level: 0,
                topics: vec![FetchTopic {
                    topic: topic.into(),
                    partitions: vec![FetchPartition {
                        partition: 0,
                        fetch_offset,
                        partition_max_bytes: 1024 * 1024,
                    }],
                }],
                ..Default::default()
            };
            let mut body = BytesMut::new();
            hdr.encode(&mut body);
            req.encode(&mut body, 6);
            let mut frame = BytesMut::with_capacity(4 + body.len());
            frame.put_i32(body.len() as i32);
            frame.extend_from_slice(&body);
            stream.write_all(&frame).await.unwrap();
            stream.flush().await.unwrap();

            let mut len_buf = [0u8; 4];
            stream.read_exact(&mut len_buf).await.unwrap();
            let resp_len = i32::from_be_bytes(len_buf) as usize;
            let mut resp_buf = vec![0u8; resp_len];
            stream.read_exact(&mut resp_buf).await.unwrap();
            let mut resp_bytes = Bytes::from(resp_buf);
            let rh = ResponseHeader::decode(&mut resp_bytes).unwrap();
            assert_eq!(rh.correlation_id, corr_id);
            FetchResponse::decode(&mut resp_bytes, 6).unwrap()
        }

        // 1. Idle Fetch with max_wait_ms=120 sleeps instead of returning in 0 ms.
        let t0 = std::time::Instant::now();
        let idle_resp = send_fetch(&mut client, 1, "lp-topic", 0, 120, 1).await;
        let idle_elapsed = t0.elapsed();
        assert!(
            idle_elapsed >= std::time::Duration::from_millis(90),
            "Expected long-poll to wait ~120ms, elapsed={:?}",
            idle_elapsed
        );
        assert_eq!(
            idle_resp.responses[0].partitions[0].error_code,
            KafkaErrorCode::None
        );
        assert!(idle_resp.responses[0].partitions[0].records.is_empty());
        assert!(engine.metrics().snapshot().fetch_long_polls_total >= 1);

        // 2. Fetch with max_wait_ms=5000 wakes immediately (< 250ms) when a producer appends!
        let prod_engine = Arc::clone(&engine);
        let producer_task = tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_millis(30)).await;
            let part = prod_engine
                .cluster_state()
                .get_or_create_partition_by_name("lp-topic", 0);
            part.append_records(Bytes::from_static(b"hello-long-poll"))
                .unwrap();
        });

        let t1 = std::time::Instant::now();
        let wake_resp = send_fetch(&mut client, 2, "lp-topic", 0, 5000, 1).await;
        let wake_elapsed = t1.elapsed();
        producer_task.await.unwrap();
        assert!(
            wake_elapsed < std::time::Duration::from_millis(500),
            "Expected instant wakeup on append, elapsed={:?}",
            wake_elapsed
        );
        assert_eq!(
            wake_resp.responses[0].partitions[0].error_code,
            KafkaErrorCode::None
        );
        assert_eq!(
            wake_resp.responses[0].partitions[0].records.as_ref(),
            b"hello-long-poll"
        );
        assert_eq!(wake_resp.responses[0].partitions[0].high_watermark, 1);

        // 3. After retention advances log_start_offset to 1, fetching offset 0 returns OffsetOutOfRange!
        let part = engine
            .cluster_state()
            .get_or_create_partition_by_name("lp-topic", 0);
        part.advance_log_start_offset(1);
        let oor_resp = send_fetch(&mut client, 3, "lp-topic", 0, 100, 1).await;
        assert_eq!(
            oor_resp.responses[0].partitions[0].error_code,
            KafkaErrorCode::OffsetOutOfRange
        );

        drop(client);
        server_handle.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn test_kip227_incremental_fetch_sessions_over_tcp() {
        use oxidemq_protocol::messages::{FetchPartition, FetchTopic, ForgottenTopic};

        let engine = Arc::new(create_test_engine());
        let p0 = engine
            .cluster_state()
            .get_or_create_partition_by_name("inc-topic", 0);
        let p1 = engine
            .cluster_state()
            .get_or_create_partition_by_name("inc-topic", 1);
        p0.append_records(Bytes::from_static(b"p0-msg-0")).unwrap();
        p1.append_records(Bytes::from_static(b"p1-msg-0")).unwrap();

        let (mut client, server) = tokio::io::duplex(256 * 1024);
        let srv_engine = Arc::clone(&engine);
        let server_handle =
            tokio::spawn(async move { srv_engine.process_connection(server).await });

        async fn send_fetch_v11<S: AsyncRead + AsyncWrite + Unpin>(
            stream: &mut S,
            corr_id: i32,
            req: &FetchRequest,
        ) -> FetchResponse {
            let hdr = RequestHeader::new(ApiKey::Fetch, 11, corr_id, Some("kip227-client"));
            let mut body = BytesMut::new();
            hdr.encode(&mut body);
            req.encode(&mut body, 11);
            let mut frame = BytesMut::with_capacity(4 + body.len());
            frame.put_i32(body.len() as i32);
            frame.extend_from_slice(&body);
            stream.write_all(&frame).await.unwrap();
            stream.flush().await.unwrap();

            let mut len_buf = [0u8; 4];
            stream.read_exact(&mut len_buf).await.unwrap();
            let resp_len = i32::from_be_bytes(len_buf) as usize;
            let mut resp_buf = vec![0u8; resp_len];
            stream.read_exact(&mut resp_buf).await.unwrap();
            let mut resp_bytes = Bytes::from(resp_buf);
            let rh = ResponseHeader::decode(&mut resp_bytes).unwrap();
            assert_eq!(rh.correlation_id, corr_id);
            FetchResponse::decode(&mut resp_bytes, 11).unwrap()
        }

        // 1. Full Fetch (epoch=0) across 2 partitions opens a new session
        let full_req = FetchRequest {
            max_wait_ms: 50,
            min_bytes: 1,
            max_bytes: 1024 * 1024,
            isolation_level: 0,
            session_id: 0,
            session_epoch: 0,
            topics: vec![FetchTopic {
                topic: "inc-topic".into(),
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
            rack_id: "rack-1".into(),
        };
        let r0 = send_fetch_v11(&mut client, 1, &full_req).await;
        assert_eq!(r0.error_code, KafkaErrorCode::None);
        assert!(r0.session_id > 0);
        assert_eq!(r0.responses.len(), 1);
        assert_eq!(r0.responses[0].partitions.len(), 2);
        let sid = r0.session_id;

        // 2. Incremental Fetch (epoch=1) advancing both offsets to 1 (caught up)
        //    -> no new records and watermarks unchanged -> empty delta response!
        let inc1 = FetchRequest {
            max_wait_ms: 20,
            min_bytes: 1,
            max_bytes: 1024 * 1024,
            isolation_level: 0,
            session_id: sid,
            session_epoch: 1,
            topics: vec![FetchTopic {
                topic: "inc-topic".into(),
                partitions: vec![
                    FetchPartition {
                        partition: 0,
                        fetch_offset: 1,
                        partition_max_bytes: 65536,
                    },
                    FetchPartition {
                        partition: 1,
                        fetch_offset: 1,
                        partition_max_bytes: 65536,
                    },
                ],
            }],
            forgotten_topics_data: vec![],
            rack_id: "rack-1".into(),
        };
        let r1 = send_fetch_v11(&mut client, 2, &inc1).await;
        assert_eq!(r1.error_code, KafkaErrorCode::None);
        assert_eq!(r1.session_id, sid);
        assert!(
            r1.responses.is_empty(),
            "Unchanged caught-up partitions should be omitted in incremental FetchResponse"
        );

        // 3. Append ONLY to partition 1, then send incremental Fetch (epoch=2) with EMPTY topics=[]!
        p1.append_records(Bytes::from_static(b"p1-msg-1")).unwrap();
        let inc2 = FetchRequest {
            max_wait_ms: 50,
            min_bytes: 1,
            max_bytes: 1024 * 1024,
            isolation_level: 0,
            session_id: sid,
            session_epoch: 2,
            topics: vec![],
            forgotten_topics_data: vec![],
            rack_id: "rack-1".into(),
        };
        let r2 = send_fetch_v11(&mut client, 3, &inc2).await;
        assert_eq!(r2.error_code, KafkaErrorCode::None);
        assert_eq!(r2.session_id, sid);
        assert_eq!(r2.responses.len(), 1);
        assert_eq!(r2.responses[0].partitions.len(), 1);
        assert_eq!(r2.responses[0].partitions[0].partition_index, 1);
        assert_eq!(r2.responses[0].partitions[0].records.as_ref(), b"p1-msg-1");
        assert!(engine.metrics().snapshot().fetch_incremental_requests_total >= 2);

        // 4. Stale epoch rejected with InvalidFetchSessionEpoch
        let stale = FetchRequest {
            session_id: sid,
            session_epoch: 2,
            topics: vec![],
            ..inc2.clone()
        };
        let r_stale = send_fetch_v11(&mut client, 4, &stale).await;
        assert_eq!(r_stale.error_code, KafkaErrorCode::InvalidFetchSessionEpoch);

        // 5. Forget partition 0 & close session (epoch=-1), then verify FetchSessionIdNotFound
        let forget = FetchRequest {
            session_id: sid,
            session_epoch: 3,
            topics: vec![],
            forgotten_topics_data: vec![ForgottenTopic {
                topic: "inc-topic".into(),
                partitions: vec![0],
            }],
            ..inc2.clone()
        };
        let r_forget = send_fetch_v11(&mut client, 5, &forget).await;
        assert_eq!(r_forget.error_code, KafkaErrorCode::None);

        let close = FetchRequest {
            session_id: sid,
            session_epoch: -1,
            topics: vec![],
            ..inc2.clone()
        };
        let r_close = send_fetch_v11(&mut client, 6, &close).await;
        assert_eq!(r_close.error_code, KafkaErrorCode::None);
        assert_eq!(r_close.session_id, 0);

        let after_close = FetchRequest {
            session_id: sid,
            session_epoch: 4,
            topics: vec![],
            ..inc2
        };
        let r_missing = send_fetch_v11(&mut client, 7, &after_close).await;
        assert_eq!(r_missing.error_code, KafkaErrorCode::FetchSessionIdNotFound);

        drop(client);
        server_handle.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn test_kip848_consumer_group_heartbeat_and_metadata_v12_over_tcp() {
        use oxidemq_protocol::messages::{ConsumerGroupHeartbeatTopicPartitions, MetadataResponse};

        let engine = Arc::new(create_test_engine());
        for p in 0..4 {
            let _ = engine
                .cluster_state()
                .get_or_create_partition_by_name("kip848-orders", p);
        }

        let (mut client, server) = tokio::io::duplex(256 * 1024);
        let srv_engine = Arc::clone(&engine);
        let server_handle =
            tokio::spawn(async move { srv_engine.process_connection(server).await });

        async fn send_meta_v12<S: AsyncRead + AsyncWrite + Unpin>(
            stream: &mut S,
            corr_id: i32,
            req: &MetadataRequest,
        ) -> MetadataResponse {
            let hdr = RequestHeader::new(ApiKey::Metadata, 12, corr_id, Some("kip848-cli"));
            let mut body = BytesMut::new();
            hdr.encode(&mut body);
            req.encode(&mut body, 12);
            let mut frame = BytesMut::with_capacity(4 + body.len());
            frame.put_i32(body.len() as i32);
            frame.extend_from_slice(&body);
            stream.write_all(&frame).await.unwrap();
            stream.flush().await.unwrap();

            let mut len_buf = [0u8; 4];
            stream.read_exact(&mut len_buf).await.unwrap();
            let resp_len = i32::from_be_bytes(len_buf) as usize;
            let mut resp_buf = vec![0u8; resp_len];
            stream.read_exact(&mut resp_buf).await.unwrap();
            let mut resp_bytes = Bytes::from(resp_buf);
            let rh = ResponseHeader::decode_for(&mut resp_bytes, ApiKey::Metadata, 12).unwrap();
            assert_eq!(rh.correlation_id, corr_id);
            MetadataResponse::decode(&mut resp_bytes, 12).unwrap()
        }

        async fn send_cgh<S: AsyncRead + AsyncWrite + Unpin>(
            stream: &mut S,
            corr_id: i32,
            req: &ConsumerGroupHeartbeatRequest,
        ) -> ConsumerGroupHeartbeatResponse {
            let hdr = RequestHeader::new(
                ApiKey::ConsumerGroupHeartbeat,
                0,
                corr_id,
                Some("kip848-cli"),
            );
            let mut body = BytesMut::new();
            hdr.encode(&mut body);
            req.encode(&mut body, 0);
            let mut frame = BytesMut::with_capacity(4 + body.len());
            frame.put_i32(body.len() as i32);
            frame.extend_from_slice(&body);
            stream.write_all(&frame).await.unwrap();
            stream.flush().await.unwrap();

            let mut len_buf = [0u8; 4];
            stream.read_exact(&mut len_buf).await.unwrap();
            let resp_len = i32::from_be_bytes(len_buf) as usize;
            let mut resp_buf = vec![0u8; resp_len];
            stream.read_exact(&mut resp_buf).await.unwrap();
            let mut resp_bytes = Bytes::from(resp_buf);
            let rh = ResponseHeader::decode_for(&mut resp_bytes, ApiKey::ConsumerGroupHeartbeat, 0)
                .unwrap();
            assert_eq!(rh.correlation_id, corr_id);
            ConsumerGroupHeartbeatResponse::decode(&mut resp_bytes, 0).unwrap()
        }

        // 1. Metadata v12 returns deterministic non-zero Topic UUID and supports lookup by UUID
        let meta = send_meta_v12(
            &mut client,
            1,
            &MetadataRequest {
                topics: Some(vec!["kip848-orders".into()]),
                topic_ids: vec![],
                allow_auto_topic_creation: false,
            },
        )
        .await;
        assert_eq!(meta.topics.len(), 1);
        let topic_id = meta.topics[0].topic_id;
        assert_ne!(topic_id, [0u8; 16]);
        assert_eq!(meta.topics[0].partitions.len(), 4);

        let meta_by_id = send_meta_v12(
            &mut client,
            2,
            &MetadataRequest {
                topics: Some(vec![]),
                topic_ids: vec![topic_id],
                allow_auto_topic_creation: false,
            },
        )
        .await;
        assert_eq!(meta_by_id.topics.len(), 1);
        assert_eq!(meta_by_id.topics[0].name, "kip848-orders");
        assert_eq!(meta_by_id.topics[0].topic_id, topic_id);

        // 2. Consumer 1 joins (member_epoch=0) -> gets all 4 partitions
        let j1 = send_cgh(
            &mut client,
            10,
            &ConsumerGroupHeartbeatRequest {
                group_id: "modern-cg".into(),
                member_id: String::new(),
                member_epoch: 0,
                rebalance_timeout_ms: 30_000,
                subscribed_topic_names: Some(vec!["kip848-orders".into()]),
                server_assignor: Some("uniform".into()),
                topic_partitions: Some(vec![]),
                ..Default::default()
            },
        )
        .await;
        assert_eq!(j1.error_code, KafkaErrorCode::None);
        let m1 = j1.member_id.clone().unwrap();
        assert!(!m1.is_empty());
        assert_eq!(j1.member_epoch, 1);
        let a1 = j1.assignment.as_ref().unwrap();
        assert_eq!(a1.topic_partitions.len(), 1);
        assert_eq!(a1.topic_partitions[0].topic_id, topic_id);
        assert_eq!(a1.topic_partitions[0].partitions, vec![0, 1, 2, 3]);

        // Consumer 1 reports owning [0,1,2,3] -> steady-state heartbeat returns assignment=None
        let ack1 = send_cgh(
            &mut client,
            11,
            &ConsumerGroupHeartbeatRequest {
                group_id: "modern-cg".into(),
                member_id: m1.clone(),
                member_epoch: 1,
                rebalance_timeout_ms: -1,
                topic_partitions: Some(vec![ConsumerGroupHeartbeatTopicPartitions {
                    topic_id,
                    partitions: vec![0, 1, 2, 3],
                }]),
                ..Default::default()
            },
        )
        .await;
        assert_eq!(ack1.error_code, KafkaErrorCode::None);
        assert_eq!(ack1.member_epoch, 1);
        assert!(ack1.assignment.is_none());

        // 3. Consumer 2 joins -> cooperative zero-overlap! Initially receives [] while C1 owns all 4.
        let j2 = send_cgh(
            &mut client,
            12,
            &ConsumerGroupHeartbeatRequest {
                group_id: "modern-cg".into(),
                member_id: String::new(),
                member_epoch: 0,
                rebalance_timeout_ms: 30_000,
                subscribed_topic_names: Some(vec!["kip848-orders".into()]),
                server_assignor: Some("uniform".into()),
                topic_partitions: Some(vec![]),
                ..Default::default()
            },
        )
        .await;
        assert_eq!(j2.error_code, KafkaErrorCode::None);
        let m2 = j2.member_id.clone().unwrap();
        assert!(j2.assignment.as_ref().unwrap().topic_partitions.is_empty());

        // 4. Consumer 1 heartbeats -> told to keep 2 partitions (revoking the other 2)
        let hb1 = send_cgh(
            &mut client,
            13,
            &ConsumerGroupHeartbeatRequest {
                group_id: "modern-cg".into(),
                member_id: m1.clone(),
                member_epoch: 1,
                rebalance_timeout_ms: -1,
                ..Default::default()
            },
        )
        .await;
        assert_eq!(hb1.error_code, KafkaErrorCode::None);
        assert_eq!(hb1.member_epoch, 2);
        let c1_kept = hb1.assignment.as_ref().unwrap().topic_partitions[0]
            .partitions
            .clone();
        assert_eq!(c1_kept.len(), 2);

        // Consumer 1 acknowledges revocation (owned = c1_kept)
        let rev1 = send_cgh(
            &mut client,
            14,
            &ConsumerGroupHeartbeatRequest {
                group_id: "modern-cg".into(),
                member_id: m1.clone(),
                member_epoch: 2,
                rebalance_timeout_ms: -1,
                topic_partitions: Some(vec![ConsumerGroupHeartbeatTopicPartitions {
                    topic_id,
                    partitions: c1_kept.clone(),
                }]),
                ..Default::default()
            },
        )
        .await;
        assert_eq!(rev1.error_code, KafkaErrorCode::None);

        // 5. Consumer 2 heartbeats -> now receives the 2 freed partitions!
        let hb2 = send_cgh(
            &mut client,
            15,
            &ConsumerGroupHeartbeatRequest {
                group_id: "modern-cg".into(),
                member_id: m2.clone(),
                member_epoch: j2.member_epoch,
                rebalance_timeout_ms: -1,
                ..Default::default()
            },
        )
        .await;
        assert_eq!(hb2.error_code, KafkaErrorCode::None);
        assert_eq!(hb2.member_epoch, 2);
        let c2_got = hb2.assignment.as_ref().unwrap().topic_partitions[0]
            .partitions
            .clone();
        assert_eq!(c2_got.len(), 2);

        // Union of C1 and C2 partitions = all 4 with zero overlap!
        let mut combined = [c1_kept.as_slice(), c2_got.as_slice()].concat();
        combined.sort_unstable();
        assert_eq!(combined, vec![0, 1, 2, 3]);

        // 6. Error checks: FencedMemberEpoch & UnsupportedAssignor
        let fenced = send_cgh(
            &mut client,
            16,
            &ConsumerGroupHeartbeatRequest {
                group_id: "modern-cg".into(),
                member_id: m1.clone(),
                member_epoch: 99,
                rebalance_timeout_ms: -1,
                ..Default::default()
            },
        )
        .await;
        assert_eq!(fenced.error_code, KafkaErrorCode::FencedMemberEpoch);

        let bad_assignor = send_cgh(
            &mut client,
            17,
            &ConsumerGroupHeartbeatRequest {
                group_id: "modern-cg".into(),
                member_id: String::new(),
                member_epoch: 0,
                rebalance_timeout_ms: 30_000,
                subscribed_topic_names: Some(vec!["kip848-orders".into()]),
                server_assignor: Some("unknown-assignor".into()),
                ..Default::default()
            },
        )
        .await;
        assert_eq!(bad_assignor.error_code, KafkaErrorCode::UnsupportedAssignor);

        // 7. Consumer 2 leaves (epoch=-1) -> Consumer 1 reclaims all 4 partitions!
        let leave2 = send_cgh(
            &mut client,
            18,
            &ConsumerGroupHeartbeatRequest {
                group_id: "modern-cg".into(),
                member_id: m2,
                member_epoch: -1,
                rebalance_timeout_ms: -1,
                ..Default::default()
            },
        )
        .await;
        assert_eq!(leave2.error_code, KafkaErrorCode::None);

        let reclaim1 = send_cgh(
            &mut client,
            19,
            &ConsumerGroupHeartbeatRequest {
                group_id: "modern-cg".into(),
                member_id: m1,
                member_epoch: 2,
                rebalance_timeout_ms: -1,
                ..Default::default()
            },
        )
        .await;
        assert_eq!(reclaim1.error_code, KafkaErrorCode::None);
        assert_eq!(reclaim1.member_epoch, 3);
        assert_eq!(
            reclaim1.assignment.as_ref().unwrap().topic_partitions[0].partitions,
            vec![0, 1, 2, 3]
        );

        drop(client);
        server_handle.await.unwrap().unwrap();
    }
}
