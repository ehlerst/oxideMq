//! # oxideMq Broker
//!
//! Stateless Kafka broker engine mapping Kafka topic partitions to underlying S3Streams
//! and managing consumer group coordination.

pub mod acl;
pub mod chaos;
pub mod cluster_coord;
pub mod coordinator;
pub mod fetch_session;
pub mod handler;
pub mod metrics;
pub mod partition;
pub mod router;
pub mod sasl;
pub mod schema_registry;
pub mod state;
pub mod transaction;

pub use acl::{AclAuthorizer, AclBinding};

pub use chaos::{ChaosEngine, ChaosRule, FaultTarget};
pub use cluster_coord::{
    BrokerRegistration, ClusterCoordConfig, ClusterCoordStatus, PartitionAssignment,
    S3ClusterCoordinator, SharedClusterTopology, SharedGroupOffsets, CLUSTER_TOPOLOGY_S3_KEY,
    GROUP_OFFSETS_S3_PREFIX,
};
pub use coordinator::{ConsumerGroup, GroupCoordinator, GroupMember, GroupState};
pub use fetch_session::{FetchPartitionOutcome, FetchSessionCache, PreparedFetchSession};
pub use handler::BrokerEngine;
pub use metrics::{BrokerMetrics, BrokerMetricsSnapshot, ConnectionGuard};
pub use partition::Partition;
pub use router::ClusterState;
pub use sasl::{ConnectionAuthState, SaslAuthenticator, SaslMechanism, ScramServerSession};
pub use schema_registry::{
    CompatibilityLevel, SchemaEntry, SchemaReference, SchemaRegistry, SchemaRegistryError,
    SchemaType,
};
pub use state::{ClusterStateSnapshot, ConsumerGroupSnapshot, PartitionSnapshot};
pub use transaction::{TransactionCoordinator, TransactionMetadata, TransactionState};
