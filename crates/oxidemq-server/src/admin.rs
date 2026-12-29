use crate::otlp::read_process_rss_bytes;
use crate::ui::UI_HTML;
use axum::extract::{Query, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::{Html, IntoResponse, Json, Response};
use axum::routing::{get, post};
use axum::Router;
use oxidemq_broker::chaos::{ChaosEngine, ChaosRule};
use oxidemq_broker::cluster_coord::{ClusterCoordStatus, S3ClusterCoordinator};
use oxidemq_broker::coordinator::GroupCoordinator;
use oxidemq_broker::router::ClusterState;
use oxidemq_broker::state::{ClusterStateSnapshot, PartitionSnapshot};
use oxidemq_broker::BrokerMetrics;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::fmt::Write as _;
use std::sync::Arc;
use std::time::Instant;

const PROMETHEUS_CONTENT_TYPE: &str = "text/plain; version=0.0.4; charset=utf-8";

/// Shared application state for HTTP admin and web console routes.
#[derive(Clone)]
pub struct AppState {
    pub cluster_state: Arc<ClusterState>,
    pub coordinator: Arc<GroupCoordinator>,
    pub chaos: Arc<ChaosEngine>,
    pub metrics: Arc<BrokerMetrics>,
    pub cluster_coord: Option<Arc<S3ClusterCoordinator>>,
    pub start_time: Instant,
}

#[derive(Debug, Deserialize, Default)]
struct MetricsQuery {
    format: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct PartitionStatusView {
    pub topic: String,
    pub partition: i32,
    pub stream_id: u64,
    pub high_watermark: i64,
    pub log_start_offset: i64,
    pub retained_records: i64,
}

#[derive(Debug, Clone, Serialize)]
pub struct ConsumerGroupMemberView {
    pub member_id: String,
    pub client_id: String,
    pub client_host: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct PartitionLagView {
    pub topic: String,
    pub partition: i32,
    pub committed_offset: i64,
    pub high_watermark: i64,
    pub log_start_offset: i64,
    pub lag: u64,
}

#[derive(Debug, Clone, Serialize)]
pub struct ConsumerGroupStatusView {
    pub group_id: String,
    pub state: String,
    pub generation_id: i32,
    pub leader_id: Option<String>,
    pub protocol_type: String,
    pub protocol_name: String,
    pub member_count: usize,
    pub members: Vec<ConsumerGroupMemberView>,
    pub offsets: HashMap<String, i64>,
    pub partition_lags: Vec<PartitionLagView>,
    pub total_lag: u64,
}

#[derive(Debug, Clone, Serialize)]
pub struct CacheMetricsView {
    pub used_bytes: usize,
    pub capacity_bytes: usize,
    pub hits: u64,
    pub misses: u64,
    pub hit_ratio: f64,
}

#[derive(Debug, Clone, Serialize)]
pub struct LiveMetricsReport {
    pub version: &'static str,
    pub cluster_id: String,
    pub node_id: i32,
    pub up: u8,
    pub uptime_secs: u64,
    pub process_rss_bytes: Option<u64>,
    pub topics: usize,
    pub partitions: usize,
    pub consumer_groups: usize,
    pub consumer_group_members: usize,
    pub consumer_total_lag: u64,
    pub active_chaos_rules: usize,
    pub connections_active: i64,
    pub connections_total: u64,
    pub requests_total: u64,
    pub produce_requests_total: u64,
    pub produce_batches_total: u64,
    pub produce_bytes_total: u64,
    pub produce_errors_total: u64,
    pub fetch_requests_total: u64,
    pub fetch_bytes_total: u64,
    pub fetch_errors_total: u64,
    pub fetch_long_polls_total: u64,
    pub fetch_incremental_requests_total: u64,
    pub s3_uploads_total: u64,
    pub s3_upload_bytes_total: u64,
    pub s3_upload_errors_total: u64,
    pub s3_compactions_total: u64,
    pub s3_objects_expired_total: u64,
    pub s3_bytes_expired_total: u64,
    pub wal_segments_purged_total: u64,
    pub cluster_cas_conflicts_total: u64,
    pub cluster_failovers_total: u64,
    pub cluster_brokers_alive: usize,
    pub cluster_topology_epoch: u64,
    pub cluster_owned_partitions: usize,
    pub log_cache: CacheMetricsView,
    pub block_cache: CacheMetricsView,
}

pub fn create_admin_router(state: AppState) -> Router {
    Router::new()
        .route("/", get(ui_handler))
        .route("/ui", get(ui_handler))
        .route("/metrics", get(prometheus_metrics_handler))
        .route("/_oxidemq/health", get(health_handler))
        .route("/_oxidemq/ready", get(health_handler))
        .route("/_oxidemq/version", get(version_handler))
        .route("/_oxidemq/status", get(status_handler))
        .route("/_oxidemq/metrics", get(metrics_handler))
        .route("/_oxidemq/state/dump", get(dump_state_handler))
        .route("/_oxidemq/state/reset", post(reset_state_handler))
        .route("/_oxidemq/state/load", post(load_state_handler))
        .route(
            "/_oxidemq/cluster/rebalance",
            post(rebalance_cluster_handler),
        )
        .route(
            "/_oxidemq/chaos/rules",
            get(list_chaos_handler).post(add_chaos_handler),
        )
        .route("/_oxidemq/chaos/clear", post(clear_chaos_handler))
        .route("/_oxidemq/advertised", post(update_advertised_handler))
        .with_state(state)
}

async fn ui_handler() -> Html<&'static str> {
    Html(UI_HTML)
}

async fn health_handler(State(state): State<AppState>) -> Response {
    if let Some(ref cc) = state.cluster_coord {
        if !cc.is_local_lease_valid() {
            return (StatusCode::SERVICE_UNAVAILABLE, "LEASE_EXPIRED").into_response();
        }
    }
    (StatusCode::OK, "OK").into_response()
}

async fn version_handler() -> &'static str {
    env!("CARGO_PKG_VERSION")
}

fn build_partition_views(mut raw: Vec<PartitionSnapshot>) -> Vec<PartitionStatusView> {
    raw.sort_by(|a, b| {
        a.topic
            .cmp(&b.topic)
            .then_with(|| a.partition.cmp(&b.partition))
    });
    raw.into_iter()
        .map(|p| PartitionStatusView {
            retained_records: (p.high_watermark - p.log_start_offset).max(0),
            topic: p.topic,
            partition: p.partition,
            stream_id: p.stream_id,
            high_watermark: p.high_watermark,
            log_start_offset: p.log_start_offset,
        })
        .collect()
}

fn build_consumer_group_views(
    coordinator: &GroupCoordinator,
    partitions: &[PartitionStatusView],
) -> Vec<ConsumerGroupStatusView> {
    let mut part_watermarks: HashMap<(&str, i32), (i64, i64)> =
        HashMap::with_capacity(partitions.len());
    for p in partitions {
        part_watermarks.insert(
            (p.topic.as_str(), p.partition),
            (p.high_watermark, p.log_start_offset),
        );
    }

    let mut snapshots = coordinator.dump_group_snapshots();
    snapshots.sort_by(|a, b| a.group_id.cmp(&b.group_id));

    let group_ids: Vec<String> = snapshots.iter().map(|g| g.group_id.clone()).collect();
    let described = coordinator.describe_groups(&group_ids);

    snapshots
        .into_iter()
        .zip(described)
        .map(|(snap, desc)| {
            let mut members: Vec<ConsumerGroupMemberView> = desc
                .members
                .into_iter()
                .map(|m| ConsumerGroupMemberView {
                    member_id: m.member_id,
                    client_id: m.client_id,
                    client_host: m.client_host,
                })
                .collect();
            members.sort_by(|a, b| a.member_id.cmp(&b.member_id));

            let mut partition_lags = Vec::with_capacity(snap.offsets.len());
            let mut total_lag: u64 = 0;

            for (tp_key, &committed) in &snap.offsets {
                if let Some((topic, part_str)) = tp_key.rsplit_once(':') {
                    if let Ok(partition) = part_str.parse::<i32>() {
                        let (hwm, lso) = part_watermarks
                            .get(&(topic, partition))
                            .copied()
                            .unwrap_or((committed, 0));
                        let lag = (hwm - committed).max(0) as u64;
                        total_lag = total_lag.saturating_add(lag);
                        partition_lags.push(PartitionLagView {
                            topic: topic.to_string(),
                            partition,
                            committed_offset: committed,
                            high_watermark: hwm,
                            log_start_offset: lso,
                            lag,
                        });
                    }
                }
            }
            partition_lags.sort_by(|a, b| {
                a.topic
                    .cmp(&b.topic)
                    .then_with(|| a.partition.cmp(&b.partition))
            });

            ConsumerGroupStatusView {
                group_id: snap.group_id,
                state: snap.state,
                generation_id: snap.generation_id,
                leader_id: snap.leader_id,
                protocol_type: desc.protocol_type,
                protocol_name: desc.protocol_data,
                member_count: members.len(),
                members,
                offsets: snap.offsets,
                partition_lags,
                total_lag,
            }
        })
        .collect()
}

fn cache_hit_ratio(hits: u64, misses: u64) -> f64 {
    let total = hits.saturating_add(misses);
    if total == 0 {
        0.0
    } else {
        hits as f64 / total as f64
    }
}

fn collect_live_metrics(
    state: &AppState,
    consumer_groups: &[ConsumerGroupStatusView],
    active_chaos_rules: usize,
) -> LiveMetricsReport {
    let snap = state.metrics.snapshot();
    let log_cache = state.cluster_state.log_cache();
    let block_cache = state.cluster_state.block_cache();
    let log_hits = log_cache.hit_count();
    let log_misses = log_cache.miss_count();
    let block_hits = block_cache.hit_count();
    let block_misses = block_cache.miss_count();

    let consumer_group_members: usize = consumer_groups.iter().map(|g| g.member_count).sum();
    let consumer_total_lag: u64 = consumer_groups
        .iter()
        .fold(0u64, |acc, g| acc.saturating_add(g.total_lag));

    let cluster_status = state.cluster_coord.as_ref().map(|cc| cc.status());
    let (cluster_brokers_alive, cluster_topology_epoch, cluster_owned_partitions) =
        match &cluster_status {
            Some(cs) => (
                cs.alive_brokers.len(),
                cs.topology_epoch,
                cs.owned_partitions,
            ),
            None => (1, 0, state.cluster_state.partition_count()),
        };

    LiveMetricsReport {
        version: env!("CARGO_PKG_VERSION"),
        cluster_id: state.cluster_state.cluster_id().to_string(),
        node_id: state.cluster_state.node_id(),
        up: 1,
        uptime_secs: state.start_time.elapsed().as_secs(),
        process_rss_bytes: read_process_rss_bytes(),
        topics: state.cluster_state.topic_count(),
        partitions: state.cluster_state.partition_count(),
        consumer_groups: consumer_groups.len(),
        consumer_group_members,
        consumer_total_lag,
        active_chaos_rules,
        connections_active: snap.connections_active,
        connections_total: snap.connections_total,
        requests_total: snap.requests_total,
        produce_requests_total: snap.produce_requests_total,
        produce_batches_total: snap.produce_batches_total,
        produce_bytes_total: snap.produce_bytes_total,
        produce_errors_total: snap.produce_errors_total,
        fetch_requests_total: snap.fetch_requests_total,
        fetch_bytes_total: snap.fetch_bytes_total,
        fetch_errors_total: snap.fetch_errors_total,
        fetch_long_polls_total: snap.fetch_long_polls_total,
        fetch_incremental_requests_total: snap.fetch_incremental_requests_total,
        s3_uploads_total: snap.s3_uploads_total,
        s3_upload_bytes_total: snap.s3_upload_bytes_total,
        s3_upload_errors_total: snap.s3_upload_errors_total,
        s3_compactions_total: snap.s3_compactions_total,
        s3_objects_expired_total: snap.s3_objects_expired_total,
        s3_bytes_expired_total: snap.s3_bytes_expired_total,
        wal_segments_purged_total: snap.wal_segments_purged_total,
        cluster_cas_conflicts_total: snap.cluster_cas_conflicts_total,
        cluster_failovers_total: snap.cluster_failovers_total,
        cluster_brokers_alive,
        cluster_topology_epoch,
        cluster_owned_partitions,
        log_cache: CacheMetricsView {
            used_bytes: log_cache.current_size_bytes(),
            capacity_bytes: log_cache.max_size_bytes(),
            hits: log_hits,
            misses: log_misses,
            hit_ratio: cache_hit_ratio(log_hits, log_misses),
        },
        block_cache: CacheMetricsView {
            used_bytes: block_cache.current_size_bytes(),
            capacity_bytes: block_cache.max_size_bytes(),
            hits: block_hits,
            misses: block_misses,
            hit_ratio: cache_hit_ratio(block_hits, block_misses),
        },
    }
}

fn escape_prom_label(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for ch in value.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            '\n' => out.push_str("\\n"),
            _ => out.push(ch),
        }
    }
    out
}

fn push_prom_metric(
    out: &mut String,
    name: &str,
    help: &str,
    metric_type: &str,
    value: impl std::fmt::Display,
) {
    let _ = writeln!(out, "# HELP {} {}", name, help);
    let _ = writeln!(out, "# TYPE {} {}", name, metric_type);
    let _ = writeln!(out, "{} {}", name, value);
}

fn render_prometheus_metrics(
    report: &LiveMetricsReport,
    groups: &[ConsumerGroupStatusView],
) -> String {
    let mut out = String::with_capacity(4096);

    let _ = writeln!(
        out,
        "# HELP oxidemq_build_info Build and identity metadata for this oxideMq broker"
    );
    let _ = writeln!(out, "# TYPE oxidemq_build_info gauge");
    let _ = writeln!(
        out,
        "oxidemq_build_info{{version=\"{}\",cluster_id=\"{}\",node_id=\"{}\"}} 1",
        escape_prom_label(report.version),
        escape_prom_label(&report.cluster_id),
        report.node_id
    );

    // Broker & process gauges
    push_prom_metric(
        &mut out,
        "oxidemq_broker_up",
        "Whether the oxideMq broker process is running (1 = up)",
        "gauge",
        report.up,
    );
    push_prom_metric(
        &mut out,
        "oxidemq_broker_uptime_seconds",
        "Broker process uptime in seconds",
        "gauge",
        report.uptime_secs,
    );
    if let Some(rss) = report.process_rss_bytes {
        push_prom_metric(
            &mut out,
            "oxidemq_process_resident_memory_bytes",
            "Broker process resident set size (VmRSS) in bytes",
            "gauge",
            rss,
        );
    }
    push_prom_metric(
        &mut out,
        "oxidemq_broker_topics",
        "Active Kafka topics on this broker",
        "gauge",
        report.topics,
    );
    push_prom_metric(
        &mut out,
        "oxidemq_broker_partitions",
        "Provisioned Kafka partitions on this broker",
        "gauge",
        report.partitions,
    );
    push_prom_metric(
        &mut out,
        "oxidemq_broker_consumer_groups",
        "Tracked consumer groups on this broker",
        "gauge",
        report.consumer_groups,
    );
    push_prom_metric(
        &mut out,
        "oxidemq_broker_consumer_group_members",
        "Active consumer group members across all groups",
        "gauge",
        report.consumer_group_members,
    );
    push_prom_metric(
        &mut out,
        "oxidemq_consumer_groups_total_lag",
        "Sum of committed-offset lag across all consumer groups and partitions",
        "gauge",
        report.consumer_total_lag,
    );
    push_prom_metric(
        &mut out,
        "oxidemq_chaos_rules_active",
        "Number of active deterministic chaos fault-injection rules",
        "gauge",
        report.active_chaos_rules,
    );
    push_prom_metric(
        &mut out,
        "oxidemq_connections_active",
        "Currently active Kafka client TCP/TLS connections",
        "gauge",
        report.connections_active,
    );

    // Dual-tier cache gauges & counters
    push_prom_metric(
        &mut out,
        "oxidemq_cache_log_bytes",
        "Current Tier 1 LogCache occupancy in bytes",
        "gauge",
        report.log_cache.used_bytes,
    );
    push_prom_metric(
        &mut out,
        "oxidemq_cache_log_capacity_bytes",
        "Configured Tier 1 LogCache capacity in bytes",
        "gauge",
        report.log_cache.capacity_bytes,
    );
    push_prom_metric(
        &mut out,
        "oxidemq_cache_log_hits_total",
        "Total Tier 1 LogCache read hits",
        "counter",
        report.log_cache.hits,
    );
    push_prom_metric(
        &mut out,
        "oxidemq_cache_log_misses_total",
        "Total Tier 1 LogCache read misses",
        "counter",
        report.log_cache.misses,
    );
    push_prom_metric(
        &mut out,
        "oxidemq_cache_block_bytes",
        "Current Tier 2 BlockCache occupancy in bytes",
        "gauge",
        report.block_cache.used_bytes,
    );
    push_prom_metric(
        &mut out,
        "oxidemq_cache_block_capacity_bytes",
        "Configured Tier 2 BlockCache capacity in bytes",
        "gauge",
        report.block_cache.capacity_bytes,
    );
    push_prom_metric(
        &mut out,
        "oxidemq_cache_block_hits_total",
        "Total Tier 2 BlockCache read hits",
        "counter",
        report.block_cache.hits,
    );
    push_prom_metric(
        &mut out,
        "oxidemq_cache_block_misses_total",
        "Total Tier 2 BlockCache read misses",
        "counter",
        report.block_cache.misses,
    );

    // Protocol & data-plane counters
    push_prom_metric(
        &mut out,
        "oxidemq_requests_total",
        "Total Kafka wire protocol requests processed",
        "counter",
        report.requests_total,
    );
    push_prom_metric(
        &mut out,
        "oxidemq_connections_accepted_total",
        "Total Kafka client connections accepted",
        "counter",
        report.connections_total,
    );
    push_prom_metric(
        &mut out,
        "oxidemq_produce_requests_total",
        "Total Kafka Produce requests processed",
        "counter",
        report.produce_requests_total,
    );
    push_prom_metric(
        &mut out,
        "oxidemq_produce_batches_total",
        "Total partition record batches successfully appended",
        "counter",
        report.produce_batches_total,
    );
    push_prom_metric(
        &mut out,
        "oxidemq_produce_bytes_total",
        "Total Produce record batch bytes appended",
        "counter",
        report.produce_bytes_total,
    );
    push_prom_metric(
        &mut out,
        "oxidemq_produce_errors_total",
        "Total Produce partition errors",
        "counter",
        report.produce_errors_total,
    );
    push_prom_metric(
        &mut out,
        "oxidemq_fetch_requests_total",
        "Total Kafka Fetch requests processed",
        "counter",
        report.fetch_requests_total,
    );
    push_prom_metric(
        &mut out,
        "oxidemq_fetch_bytes_total",
        "Total Fetch record batch bytes served",
        "counter",
        report.fetch_bytes_total,
    );
    push_prom_metric(
        &mut out,
        "oxidemq_fetch_errors_total",
        "Total Fetch partition errors",
        "counter",
        report.fetch_errors_total,
    );
    push_prom_metric(
        &mut out,
        "oxidemq_fetch_long_polls_total",
        "Total Fetch requests that entered async max_wait_ms long-polling",
        "counter",
        report.fetch_long_polls_total,
    );
    push_prom_metric(
        &mut out,
        "oxidemq_fetch_incremental_requests_total",
        "Total KIP-227 incremental Fetch session requests processed",
        "counter",
        report.fetch_incremental_requests_total,
    );

    // S3Stream & WAL lifecycle counters
    push_prom_metric(
        &mut out,
        "oxidemq_s3_uploads_total",
        "Total S3Stream objects uploaded to object storage",
        "counter",
        report.s3_uploads_total,
    );
    push_prom_metric(
        &mut out,
        "oxidemq_s3_upload_bytes_total",
        "Total bytes uploaded to S3 object storage",
        "counter",
        report.s3_upload_bytes_total,
    );
    push_prom_metric(
        &mut out,
        "oxidemq_s3_upload_errors_total",
        "Total S3Stream upload errors",
        "counter",
        report.s3_upload_errors_total,
    );
    push_prom_metric(
        &mut out,
        "oxidemq_s3_compactions_total",
        "Total S3Stream compaction merges completed",
        "counter",
        report.s3_compactions_total,
    );
    push_prom_metric(
        &mut out,
        "oxidemq_s3_objects_expired_total",
        "Total S3 objects deleted by retention policy",
        "counter",
        report.s3_objects_expired_total,
    );
    push_prom_metric(
        &mut out,
        "oxidemq_s3_bytes_expired_total",
        "Total S3 bytes reclaimed by retention policy",
        "counter",
        report.s3_bytes_expired_total,
    );
    push_prom_metric(
        &mut out,
        "oxidemq_wal_segments_purged_total",
        "Total obsolete closed WAL segment files purged from disk",
        "counter",
        report.wal_segments_purged_total,
    );
    push_prom_metric(
        &mut out,
        "oxidemq_cluster_brokers_alive",
        "Number of currently live brokers registered in the cluster",
        "gauge",
        report.cluster_brokers_alive,
    );
    push_prom_metric(
        &mut out,
        "oxidemq_cluster_topology_epoch",
        "Current monotonic S3-CAS cluster topology epoch",
        "gauge",
        report.cluster_topology_epoch,
    );
    push_prom_metric(
        &mut out,
        "oxidemq_cluster_owned_partitions",
        "Number of partitions currently led by this broker node",
        "gauge",
        report.cluster_owned_partitions,
    );
    push_prom_metric(
        &mut out,
        "oxidemq_cluster_cas_conflicts_total",
        "Total S3 conditional CAS retries encountered during cluster topology updates",
        "counter",
        report.cluster_cas_conflicts_total,
    );
    push_prom_metric(
        &mut out,
        "oxidemq_cluster_failovers_total",
        "Total partition leadership failovers reconciled across the cluster",
        "counter",
        report.cluster_failovers_total,
    );

    // Per-group consumer lag gauges
    if !groups.is_empty() {
        let _ = writeln!(
            out,
            "# HELP oxidemq_consumer_group_lag Total committed-offset lag for a consumer group"
        );
        let _ = writeln!(out, "# TYPE oxidemq_consumer_group_lag gauge");
        for g in groups {
            let _ = writeln!(
                out,
                "oxidemq_consumer_group_lag{{group=\"{}\",state=\"{}\"}} {}",
                escape_prom_label(&g.group_id),
                escape_prom_label(&g.state),
                g.total_lag
            );
        }
    }

    out
}

fn wants_json(query: &MetricsQuery, headers: &HeaderMap) -> bool {
    if let Some(ref fmt) = query.format {
        return fmt.eq_ignore_ascii_case("json");
    }
    headers
        .get(header::ACCEPT)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|accept| accept.contains("application/json") && !accept.contains("text/plain"))
}

async fn metrics_handler(
    State(state): State<AppState>,
    Query(query): Query<MetricsQuery>,
    headers: HeaderMap,
) -> Response {
    let partitions = build_partition_views(state.cluster_state.dump_partition_snapshots());
    let consumer_groups = build_consumer_group_views(&state.coordinator, &partitions);
    let active_chaos = state.chaos.list_rules().len();
    let report = collect_live_metrics(&state, &consumer_groups, active_chaos);

    if wants_json(&query, &headers) {
        Json(report).into_response()
    } else {
        let body = render_prometheus_metrics(&report, &consumer_groups);
        (
            StatusCode::OK,
            [(header::CONTENT_TYPE, PROMETHEUS_CONTENT_TYPE)],
            body,
        )
            .into_response()
    }
}

async fn prometheus_metrics_handler(State(state): State<AppState>) -> Response {
    let partitions = build_partition_views(state.cluster_state.dump_partition_snapshots());
    let consumer_groups = build_consumer_group_views(&state.coordinator, &partitions);
    let active_chaos = state.chaos.list_rules().len();
    let report = collect_live_metrics(&state, &consumer_groups, active_chaos);
    let body = render_prometheus_metrics(&report, &consumer_groups);
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, PROMETHEUS_CONTENT_TYPE)],
        body,
    )
        .into_response()
}

async fn status_handler(State(state): State<AppState>) -> Json<Value> {
    let partitions = build_partition_views(state.cluster_state.dump_partition_snapshots());
    let consumer_groups = build_consumer_group_views(&state.coordinator, &partitions);
    let chaos_rules = state.chaos.list_rules();
    let metrics = collect_live_metrics(&state, &consumer_groups, chaos_rules.len());
    let cluster: Option<ClusterCoordStatus> = state.cluster_coord.as_ref().map(|cc| cc.status());

    Json(json!({
        "cluster_id": state.cluster_state.cluster_id(),
        "node_id": state.cluster_state.node_id(),
        "controller_id": state.cluster_state.controller_id(),
        "cluster": cluster,
        "topics_count": metrics.topics,
        "partitions": partitions,
        "consumer_groups": consumer_groups,
        "active_chaos_rules": chaos_rules.len(),
        "uptime_secs": metrics.uptime_secs,
        "process_rss_bytes": metrics.process_rss_bytes,
        "metrics": metrics,
        "version": env!("CARGO_PKG_VERSION")
    }))
}

async fn dump_state_handler(State(state): State<AppState>) -> Json<ClusterStateSnapshot> {
    let snapshot = ClusterStateSnapshot::capture(&state.cluster_state, &state.coordinator);
    Json(snapshot)
}

async fn reset_state_handler(State(state): State<AppState>) -> Response {
    if state.cluster_coord.is_some() {
        return (
            StatusCode::CONFLICT,
            Json(json!({
                "status": "error",
                "message": "Local state reset is disabled in multi-broker S3-CAS cluster mode"
            })),
        )
            .into_response();
    }
    state.cluster_state.reset();
    state.coordinator.reset();
    Json(json!({ "status": "ok", "message": "Cluster state reset to clean initial state" }))
        .into_response()
}

async fn load_state_handler(
    State(state): State<AppState>,
    Json(snapshot): Json<ClusterStateSnapshot>,
) -> Response {
    if state.cluster_coord.is_some() {
        return (
            StatusCode::CONFLICT,
            Json(json!({
                "status": "error",
                "message": "Local state load is disabled in multi-broker S3-CAS cluster mode"
            })),
        )
            .into_response();
    }
    match snapshot.apply(&state.cluster_state, &state.coordinator) {
        Ok(_) => Json(json!({ "status": "ok", "message": "State restored successfully" }))
            .into_response(),
        Err(e) => Json(json!({ "status": "error", "message": e.to_string() })).into_response(),
    }
}

async fn rebalance_cluster_handler(State(state): State<AppState>) -> Response {
    let Some(ref cc) = state.cluster_coord else {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({
                "status": "error",
                "message": "Cluster rebalance requires OXIDEMQ_CLUSTER_MODE=true"
            })),
        )
            .into_response();
    };
    let cc = Arc::clone(cc);
    let cs = Arc::clone(&state.cluster_state);
    match tokio::task::spawn_blocking(move || cc.rebalance_partitions_cas(&cs)).await {
        Ok(Ok(moved)) => Json(json!({
            "status": "ok",
            "moved_partitions": moved
        }))
        .into_response(),
        Ok(Err(e)) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "status": "error", "message": e.to_string() })),
        )
            .into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "status": "error", "message": e.to_string() })),
        )
            .into_response(),
    }
}

async fn list_chaos_handler(State(state): State<AppState>) -> Json<Vec<ChaosRule>> {
    Json(state.chaos.list_rules())
}

async fn add_chaos_handler(
    State(state): State<AppState>,
    Json(rule): Json<ChaosRule>,
) -> impl IntoResponse {
    state.chaos.add_rule(rule);
    Json(json!({ "status": "ok", "message": "Chaos rule registered" }))
}

async fn clear_chaos_handler(State(state): State<AppState>) -> impl IntoResponse {
    state.chaos.clear_rules();
    Json(json!({ "status": "ok", "message": "All chaos rules cleared" }))
}

#[derive(serde::Deserialize)]
pub struct AdvertisedConfigRequest {
    pub host: Option<String>,
    pub port: Option<i32>,
}

async fn update_advertised_handler(
    State(state): State<AppState>,
    Json(payload): Json<AdvertisedConfigRequest>,
) -> impl IntoResponse {
    if let Some(h) = payload.host {
        state.cluster_state.set_advertised_host(h);
    }
    if let Some(p) = payload.port {
        state.cluster_state.set_advertised_port(p);
    }
    Json(json!({
        "status": "updated",
        "advertised_host": state.cluster_state.host(),
        "advertised_port": state.cluster_state.port(),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::{to_bytes, Body};
    use axum::http::{Request, StatusCode};
    use bytes::Bytes;
    use oxidemq_core::types::TopicPartition;
    use oxidemq_s3stream::block_cache::BlockCache;
    use oxidemq_s3stream::client::MemoryObjectStorage;
    use oxidemq_s3stream::log_cache::LogCache;
    use oxidemq_wal::memory::MemoryWal;
    use tower::ServiceExt;

    fn make_test_state() -> AppState {
        let wal = Arc::new(MemoryWal::new());
        let storage = Arc::new(MemoryObjectStorage::new());
        let log_cache = Arc::new(LogCache::new(1024 * 1024));
        let block_cache = Arc::new(BlockCache::new(2 * 1024 * 1024));
        let cluster_state = Arc::new(ClusterState::new(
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
        let chaos = Arc::new(ChaosEngine::new());
        let metrics = Arc::new(BrokerMetrics::new());
        AppState {
            cluster_state,
            coordinator,
            chaos,
            metrics,
            cluster_coord: None,
            start_time: Instant::now(),
        }
    }

    #[tokio::test]
    async fn test_admin_router_routes() {
        let app_state = make_test_state();
        let app = create_admin_router(app_state.clone());

        for uri in [
            "/",
            "/ui",
            "/metrics",
            "/_oxidemq/health",
            "/_oxidemq/version",
            "/_oxidemq/status",
            "/_oxidemq/metrics",
            "/_oxidemq/metrics?format=json",
            "/_oxidemq/state/dump",
        ] {
            let res = app
                .clone()
                .oneshot(Request::builder().uri(uri).body(Body::empty()).unwrap())
                .await
                .unwrap();
            assert_eq!(res.status(), StatusCode::OK, "GET {} failed", uri);
        }

        // POST /_oxidemq/state/reset
        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/_oxidemq/state/reset")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);

        // POST /_oxidemq/state/load
        let snapshot = ClusterStateSnapshot {
            cluster_id: "test-cluster".into(),
            node_id: 1,
            next_stream_id: 100,
            topics: vec![],
            partitions: vec![],
            consumer_groups: vec![],
            timestamp_ms: 123456789,
        };
        let snapshot_json = serde_json::to_string(&snapshot).unwrap();
        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/_oxidemq/state/load")
                    .header("content-type", "application/json")
                    .body(Body::from(snapshot_json))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);

        // POST /_oxidemq/chaos/rules
        let rule = json!({
            "id": "chaos-1",
            "target": "Produce",
            "latency_ms": 10,
            "error_probability": 0.0,
            "error_message": null
        });
        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/_oxidemq/chaos/rules")
                    .header("content-type", "application/json")
                    .body(Body::from(serde_json::to_string(&rule).unwrap()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);

        // GET /_oxidemq/chaos/rules
        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/_oxidemq/chaos/rules")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);

        // POST /_oxidemq/chaos/clear
        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/_oxidemq/chaos/clear")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);

        // POST /_oxidemq/advertised
        let adv = json!({
            "host": "broker.example.com",
            "port": 9094
        });
        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/_oxidemq/advertised")
                    .header("content-type", "application/json")
                    .body(Body::from(serde_json::to_string(&adv).unwrap()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        assert_eq!(app_state.cluster_state.host(), "broker.example.com");
        assert_eq!(app_state.cluster_state.port(), 9094);
    }

    #[tokio::test]
    async fn test_metrics_prometheus_json_and_consumer_lag() {
        let state = make_test_state();

        // Populate partition + 10 records so HWM = 10
        let tp = TopicPartition::new("orders", 0);
        let part = state.cluster_state.get_or_create_partition(&tp);
        for _ in 0..10 {
            part.stream
                .append(Bytes::from_static(b"payload-1"))
                .unwrap();
        }

        // Register consumer group member + commit offset 6 -> expected lag = 4
        let (_, _, member_id, _) =
            state
                .coordinator
                .handle_join_group("billing-cg", "", "billing-worker-1", "consumer");
        state.coordinator.commit_offset("billing-cg", tp, 6);

        // Record representative broker/S3/WAL metrics
        state.metrics.record_request();
        state.metrics.record_produce(3, 3072, 0);
        state.metrics.record_fetch(1024, 0);
        state.metrics.record_fetch_long_poll();
        state.metrics.record_s3_upload(65536);
        state.metrics.record_s3_compaction();
        state.metrics.record_s3_retention_expired(5, 32768);
        state.metrics.record_wal_segments_purged(2);

        let app = create_admin_router(state);

        // 1. Prometheus text format via /_oxidemq/metrics
        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/_oxidemq/metrics")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        assert_eq!(
            res.headers()
                .get(header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok()),
            Some(PROMETHEUS_CONTENT_TYPE)
        );
        let prom_body = String::from_utf8(
            to_bytes(res.into_body(), 1024 * 1024)
                .await
                .unwrap()
                .to_vec(),
        )
        .unwrap();
        assert!(prom_body.contains("oxidemq_broker_up 1"));
        assert!(prom_body.contains("oxidemq_produce_bytes_total 3072"));
        assert!(prom_body.contains("oxidemq_fetch_long_polls_total 1"));
        assert!(prom_body.contains("oxidemq_s3_uploads_total 1"));
        assert!(prom_body.contains("oxidemq_s3_compactions_total 1"));
        assert!(prom_body.contains("oxidemq_s3_objects_expired_total 5"));
        assert!(prom_body.contains("oxidemq_s3_bytes_expired_total 32768"));
        assert!(prom_body.contains("oxidemq_wal_segments_purged_total 2"));
        assert!(prom_body.contains("oxidemq_cache_block_capacity_bytes 2097152"));
        assert!(prom_body.contains("oxidemq_consumer_groups_total_lag 4"));
        assert!(prom_body.contains("oxidemq_consumer_group_lag{group=\"billing-cg\""));

        // 2. JSON format via Accept: application/json
        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/_oxidemq/metrics")
                    .header(header::ACCEPT, "application/json")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let json_body: Value =
            serde_json::from_slice(&to_bytes(res.into_body(), 1024 * 1024).await.unwrap()).unwrap();
        assert_eq!(json_body["produce_batches_total"], 3);
        assert_eq!(json_body["fetch_long_polls_total"], 1);
        assert_eq!(json_body["s3_objects_expired_total"], 5);
        assert_eq!(json_body["wal_segments_purged_total"], 2);
        assert_eq!(json_body["consumer_total_lag"], 4);
        assert_eq!(json_body["consumer_group_members"], 1);
        assert_eq!(json_body["block_cache"]["capacity_bytes"], 2 * 1024 * 1024);

        // 3. Enriched /_oxidemq/status includes consumer lag, member details, and live metrics
        let res = app
            .oneshot(
                Request::builder()
                    .uri("/_oxidemq/status")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let status_body: Value =
            serde_json::from_slice(&to_bytes(res.into_body(), 1024 * 1024).await.unwrap()).unwrap();
        assert_eq!(status_body["partitions"][0]["topic"], "orders");
        assert_eq!(status_body["partitions"][0]["high_watermark"], 10);
        assert_eq!(status_body["partitions"][0]["retained_records"], 10);
        assert_eq!(status_body["consumer_groups"][0]["group_id"], "billing-cg");
        assert_eq!(status_body["consumer_groups"][0]["member_count"], 1);
        assert_eq!(
            status_body["consumer_groups"][0]["members"][0]["member_id"],
            member_id
        );
        assert_eq!(status_body["consumer_groups"][0]["total_lag"], 4);
        assert_eq!(
            status_body["consumer_groups"][0]["partition_lags"][0]["lag"],
            4
        );
        assert_eq!(status_body["metrics"]["s3_uploads_total"], 1);
    }

    #[tokio::test]
    async fn test_cluster_mode_admin_safety_health_and_rebalance() {
        let mut state = make_test_state();
        let cc_cfg = oxidemq_broker::cluster_coord::ClusterCoordConfig::new(
            1,
            "test-cluster",
            "127.0.0.1",
            9092,
        );
        let cc = Arc::new(S3ClusterCoordinator::new(
            cc_cfg,
            Arc::clone(state.cluster_state.storage()),
            Arc::clone(&state.metrics),
        ));
        state.cluster_coord = Some(Arc::clone(&cc));

        let app = create_admin_router(state.clone());

        // Before heartbeat (lease not valid): /_oxidemq/health and /_oxidemq/ready return 503
        for uri in ["/_oxidemq/health", "/_oxidemq/ready"] {
            let res = app
                .clone()
                .oneshot(Request::builder().uri(uri).body(Body::empty()).unwrap())
                .await
                .unwrap();
            assert_eq!(res.status(), StatusCode::SERVICE_UNAVAILABLE);
        }

        // After heartbeat (lease valid): 200 OK
        cc.heartbeat_and_sync(&state.cluster_state).unwrap();
        for uri in ["/_oxidemq/health", "/_oxidemq/ready"] {
            let res = app
                .clone()
                .oneshot(Request::builder().uri(uri).body(Body::empty()).unwrap())
                .await
                .unwrap();
            assert_eq!(res.status(), StatusCode::OK);
        }

        // Local state reset/load MUST return 409 Conflict in multi-broker cluster mode (M1)
        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/_oxidemq/state/reset")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::CONFLICT);

        let snap = ClusterStateSnapshot {
            cluster_id: "test-cluster".into(),
            node_id: 1,
            next_stream_id: 100,
            topics: vec![],
            partitions: vec![],
            consumer_groups: vec![],
            timestamp_ms: 0,
        };
        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/_oxidemq/state/load")
                    .header("content-type", "application/json")
                    .body(Body::from(serde_json::to_string(&snap).unwrap()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::CONFLICT);

        // POST /_oxidemq/cluster/rebalance succeeds in cluster mode (M3)
        let res = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/_oxidemq/cluster/rebalance")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
    }
}
