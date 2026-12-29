//! # oxideMq Protocol
//!
//! Pure-Rust, zero-allocation binary Kafka wire protocol parser and serializer.

pub mod codec;
pub mod error_code;
pub mod header;
pub mod messages;
pub mod parser;

pub use codec::KafkaFrameCodec;
pub use error_code::KafkaErrorCode;
pub use header::{RequestHeader, ResponseHeader};
pub use messages::{
    compress_record_batch, decompress_record_batch, encode_control_batch, encode_record_batch_v2,
    parse_record_batch_records, AclCreation, AclCreationResult, AclDescription, AclOperation,
    AclPermissionType, AclResourcePatternType, AclResourceType, AddOffsetsToTxnRequest,
    AddOffsetsToTxnResponse, AddPartitionsToTxnPartitionResult, AddPartitionsToTxnRequest,
    AddPartitionsToTxnResponse, AddPartitionsToTxnTopic, AddPartitionsToTxnTopicResult,
    AlterConfigsRequest, AlterConfigsResource, AlterConfigsResourceResponse, AlterConfigsResponse,
    AlterableConfig, ApiVersionKey, ApiVersionsRequest, ApiVersionsResponse, BrokerMetadata,
    ConsumerGroupHeartbeatAssignment, ConsumerGroupHeartbeatRequest,
    ConsumerGroupHeartbeatResponse, ConsumerGroupHeartbeatTopicPartitions, CreatableTopic,
    CreatableTopicResult, CreateAclsRequest, CreateAclsResponse, CreatePartitionsAssignment,
    CreatePartitionsRequest, CreatePartitionsResponse, CreatePartitionsTopic,
    CreatePartitionsTopicResult, CreateTopicsConfig, CreateTopicsReplicaAssignment,
    CreateTopicsRequest, CreateTopicsResponse, DeletableGroupResult, DeletableTopicResult,
    DeleteAclsFilter, DeleteAclsFilterResult, DeleteAclsMatchingAcl, DeleteAclsRequest,
    DeleteAclsResponse, DeleteGroupsRequest, DeleteGroupsResponse, DeleteRecordsPartition,
    DeleteRecordsPartitionResult, DeleteRecordsRequest, DeleteRecordsResponse, DeleteRecordsTopic,
    DeleteRecordsTopicResult, DeleteTopicsRequest, DeleteTopicsResponse, DescribeAclsRequest,
    DescribeAclsResource, DescribeAclsResponse, DescribeConfigsRequest, DescribeConfigsResource,
    DescribeConfigsResourceResult, DescribeConfigsResponse, DescribeConfigsResult,
    DescribeConfigsSynonym, DescribeGroupsRequest, DescribeGroupsResponse, DescribedGroup,
    DescribedGroupMember, EndTxnRequest, EndTxnResponse, FetchPartition, FetchPartitionResponse,
    FetchRequest, FetchResponse, FetchTopic, FetchTopicResponse, FindCoordinatorRequest,
    FindCoordinatorResponse, ForgottenTopic, HeartbeatRequest, HeartbeatResponse,
    InitProducerIdRequest, InitProducerIdResponse, JoinGroupRequest, JoinGroupRequestProtocol,
    JoinGroupResponse, JoinGroupResponseMember, LeaveGroupMember, LeaveGroupMemberResponse,
    LeaveGroupRequest, LeaveGroupResponse, ListGroupsRequest, ListGroupsResponse,
    ListOffsetsPartition, ListOffsetsPartitionResponse, ListOffsetsRequest, ListOffsetsResponse,
    ListOffsetsTopic, ListOffsetsTopicResponse, ListedGroup, MetadataRequest, MetadataResponse,
    OffsetCommitPartition, OffsetCommitPartitionResponse, OffsetCommitRequest,
    OffsetCommitResponse, OffsetCommitTopic, OffsetCommitTopicResponse,
    OffsetFetchPartitionResponse, OffsetFetchRequest, OffsetFetchResponse, OffsetFetchTopic,
    OffsetFetchTopicResponse, PartitionMetadata, PartitionProduceData, PartitionProduceResponse,
    ProduceRequest, ProduceResponse, SaslAuthenticateRequest, SaslAuthenticateResponse,
    SyncGroupRequest, SyncGroupRequestAssignment, SyncGroupResponse, TopicMetadata,
    TopicProduceData, TopicProduceResponse,
};

pub use parser::{KafkaDecoder, KafkaEncoder};

/// Kafka API Keys according to the Apache Kafka wire protocol specification.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(i16)]
pub enum ApiKey {
    Produce = 0,
    Fetch = 1,
    ListOffsets = 2,
    Metadata = 3,
    LeaderAndIsr = 4,
    StopReplica = 5,
    UpdateMetadata = 6,
    ControlledShutdown = 7,
    OffsetCommit = 8,
    OffsetFetch = 9,
    FindCoordinator = 10,
    JoinGroup = 11,
    Heartbeat = 12,
    LeaveGroup = 13,
    SyncGroup = 14,
    DescribeGroups = 15,
    ListGroups = 16,
    SaslHandshake = 17,
    ApiVersions = 18,
    CreateTopics = 19,
    DeleteTopics = 20,
    DeleteRecords = 21,
    InitProducerId = 22,
    AddPartitionsToTxn = 24,
    AddOffsetsToTxn = 25,
    EndTxn = 26,
    DescribeAcls = 29,
    CreateAcls = 30,
    DeleteAcls = 31,
    DescribeConfigs = 32,
    AlterConfigs = 33,
    SaslAuthenticate = 36,
    CreatePartitions = 37,
    DeleteGroups = 42,
    ConsumerGroupHeartbeat = 68,
}

impl ApiKey {
    pub fn from_i16(val: i16) -> Option<Self> {
        match val {
            0 => Some(Self::Produce),
            1 => Some(Self::Fetch),
            2 => Some(Self::ListOffsets),
            3 => Some(Self::Metadata),
            4 => Some(Self::LeaderAndIsr),
            5 => Some(Self::StopReplica),
            6 => Some(Self::UpdateMetadata),
            7 => Some(Self::ControlledShutdown),
            8 => Some(Self::OffsetCommit),
            9 => Some(Self::OffsetFetch),
            10 => Some(Self::FindCoordinator),
            11 => Some(Self::JoinGroup),
            12 => Some(Self::Heartbeat),
            13 => Some(Self::LeaveGroup),
            14 => Some(Self::SyncGroup),
            15 => Some(Self::DescribeGroups),
            16 => Some(Self::ListGroups),
            17 => Some(Self::SaslHandshake),
            18 => Some(Self::ApiVersions),
            19 => Some(Self::CreateTopics),
            20 => Some(Self::DeleteTopics),
            21 => Some(Self::DeleteRecords),
            22 => Some(Self::InitProducerId),
            24 => Some(Self::AddPartitionsToTxn),
            25 => Some(Self::AddOffsetsToTxn),
            26 => Some(Self::EndTxn),
            29 => Some(Self::DescribeAcls),
            30 => Some(Self::CreateAcls),
            31 => Some(Self::DeleteAcls),
            32 => Some(Self::DescribeConfigs),
            33 => Some(Self::AlterConfigs),
            36 => Some(Self::SaslAuthenticate),
            37 => Some(Self::CreatePartitions),
            42 => Some(Self::DeleteGroups),
            68 => Some(Self::ConsumerGroupHeartbeat),
            _ => None,
        }
    }

    /// Returns `true` if `(self, api_version)` uses Kafka flexible encoding (RequestHeader v2).
    #[inline]
    pub const fn is_flexible_version(self, api_version: i16) -> bool {
        match self {
            Self::Metadata => api_version >= 9,
            Self::ApiVersions => api_version >= 3,
            Self::ConsumerGroupHeartbeat => api_version >= 0,
            _ => false,
        }
    }

    /// Returns `true` if `(self, api_version)` uses ResponseHeader v1 (correlation_id + TAG_BUFFER).
    /// Per the Kafka specification, `ApiVersions` always uses ResponseHeader v0 even in v3+.
    #[inline]
    pub const fn uses_flexible_response_header(self, api_version: i16) -> bool {
        match self {
            Self::ApiVersions => false,
            _ => self.is_flexible_version(api_version),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_api_key_from_i16() {
        assert_eq!(ApiKey::from_i16(0), Some(ApiKey::Produce));
        assert_eq!(ApiKey::from_i16(1), Some(ApiKey::Fetch));
        assert_eq!(ApiKey::from_i16(2), Some(ApiKey::ListOffsets));
        assert_eq!(ApiKey::from_i16(3), Some(ApiKey::Metadata));
        assert_eq!(ApiKey::from_i16(8), Some(ApiKey::OffsetCommit));
        assert_eq!(ApiKey::from_i16(9), Some(ApiKey::OffsetFetch));
        assert_eq!(ApiKey::from_i16(10), Some(ApiKey::FindCoordinator));
        assert_eq!(ApiKey::from_i16(11), Some(ApiKey::JoinGroup));
        assert_eq!(ApiKey::from_i16(12), Some(ApiKey::Heartbeat));
        assert_eq!(ApiKey::from_i16(13), Some(ApiKey::LeaveGroup));
        assert_eq!(ApiKey::from_i16(14), Some(ApiKey::SyncGroup));
        assert_eq!(ApiKey::from_i16(15), Some(ApiKey::DescribeGroups));
        assert_eq!(ApiKey::from_i16(16), Some(ApiKey::ListGroups));
        assert_eq!(ApiKey::from_i16(17), Some(ApiKey::SaslHandshake));
        assert_eq!(ApiKey::from_i16(18), Some(ApiKey::ApiVersions));
        assert_eq!(ApiKey::from_i16(19), Some(ApiKey::CreateTopics));
        assert_eq!(ApiKey::from_i16(20), Some(ApiKey::DeleteTopics));
        assert_eq!(ApiKey::from_i16(21), Some(ApiKey::DeleteRecords));
        assert_eq!(ApiKey::from_i16(22), Some(ApiKey::InitProducerId));
        assert_eq!(ApiKey::from_i16(24), Some(ApiKey::AddPartitionsToTxn));
        assert_eq!(ApiKey::from_i16(25), Some(ApiKey::AddOffsetsToTxn));
        assert_eq!(ApiKey::from_i16(26), Some(ApiKey::EndTxn));
        assert_eq!(ApiKey::from_i16(29), Some(ApiKey::DescribeAcls));
        assert_eq!(ApiKey::from_i16(30), Some(ApiKey::CreateAcls));
        assert_eq!(ApiKey::from_i16(31), Some(ApiKey::DeleteAcls));
        assert_eq!(ApiKey::from_i16(32), Some(ApiKey::DescribeConfigs));
        assert_eq!(ApiKey::from_i16(33), Some(ApiKey::AlterConfigs));
        assert_eq!(ApiKey::from_i16(36), Some(ApiKey::SaslAuthenticate));
        assert_eq!(ApiKey::from_i16(37), Some(ApiKey::CreatePartitions));
        assert_eq!(ApiKey::from_i16(42), Some(ApiKey::DeleteGroups));
        assert_eq!(ApiKey::from_i16(68), Some(ApiKey::ConsumerGroupHeartbeat));
        assert_eq!(ApiKey::from_i16(99), None);
        assert!(ApiKey::ConsumerGroupHeartbeat.is_flexible_version(0));
        assert!(ApiKey::ConsumerGroupHeartbeat.uses_flexible_response_header(0));
        assert!(ApiKey::Metadata.is_flexible_version(9));
        assert!(!ApiKey::Metadata.is_flexible_version(8));
        assert!(ApiKey::ApiVersions.is_flexible_version(3));
        assert!(!ApiKey::ApiVersions.uses_flexible_response_header(3));
    }
}
