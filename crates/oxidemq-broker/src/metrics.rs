//! Lock-free atomic broker metrics for OTLP export and observability.
//!
//! All hot-path counters use `Ordering::Relaxed` atomic increments (accumulated
//! once per request in local registers where possible) so instrumentation adds
//! negligible overhead (~1–2 ns/request) and zero lock contention.

use serde::Serialize;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::Arc;

/// Snapshot of broker-level counters and gauges for serialization or export.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct BrokerMetricsSnapshot {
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
    pub connections_active: i64,
    pub connections_total: u64,
    pub s3_uploads_total: u64,
    pub s3_upload_bytes_total: u64,
    pub s3_upload_errors_total: u64,
    pub s3_compactions_total: u64,
    pub s3_objects_expired_total: u64,
    pub s3_bytes_expired_total: u64,
    pub wal_segments_purged_total: u64,
    pub cluster_cas_conflicts_total: u64,
    pub cluster_failovers_total: u64,
}

/// Lock-free atomic metrics registry shared across `BrokerEngine` and background workers.
#[derive(Debug, Default)]
pub struct BrokerMetrics {
    requests_total: AtomicU64,
    produce_requests_total: AtomicU64,
    produce_batches_total: AtomicU64,
    produce_bytes_total: AtomicU64,
    produce_errors_total: AtomicU64,
    fetch_requests_total: AtomicU64,
    fetch_bytes_total: AtomicU64,
    fetch_errors_total: AtomicU64,
    fetch_long_polls_total: AtomicU64,
    fetch_incremental_requests_total: AtomicU64,
    connections_active: AtomicI64,
    connections_total: AtomicU64,
    s3_uploads_total: AtomicU64,
    s3_upload_bytes_total: AtomicU64,
    s3_upload_errors_total: AtomicU64,
    s3_compactions_total: AtomicU64,
    s3_objects_expired_total: AtomicU64,
    s3_bytes_expired_total: AtomicU64,
    wal_segments_purged_total: AtomicU64,
    cluster_cas_conflicts_total: AtomicU64,
    cluster_failovers_total: AtomicU64,
}

/// RAII guard that decrements `connections_active` when a client connection ends.
pub struct ConnectionGuard {
    metrics: Arc<BrokerMetrics>,
}

impl Drop for ConnectionGuard {
    #[inline]
    fn drop(&mut self) {
        self.metrics
            .connections_active
            .fetch_sub(1, Ordering::Relaxed);
    }
}

impl BrokerMetrics {
    pub fn new() -> Self {
        Self::default()
    }

    #[inline(always)]
    pub fn record_request(&self) {
        self.requests_total.fetch_add(1, Ordering::Relaxed);
    }

    #[inline(always)]
    pub fn record_produce(&self, batches: u64, bytes: u64, errors: u64) {
        self.produce_requests_total.fetch_add(1, Ordering::Relaxed);
        if batches > 0 {
            self.produce_batches_total
                .fetch_add(batches, Ordering::Relaxed);
        }
        if bytes > 0 {
            self.produce_bytes_total.fetch_add(bytes, Ordering::Relaxed);
        }
        if errors > 0 {
            self.produce_errors_total
                .fetch_add(errors, Ordering::Relaxed);
        }
    }

    #[inline(always)]
    pub fn record_fetch(&self, bytes: u64, errors: u64) {
        self.fetch_requests_total.fetch_add(1, Ordering::Relaxed);
        if bytes > 0 {
            self.fetch_bytes_total.fetch_add(bytes, Ordering::Relaxed);
        }
        if errors > 0 {
            self.fetch_errors_total.fetch_add(errors, Ordering::Relaxed);
        }
    }

    #[inline(always)]
    pub fn record_fetch_long_poll(&self) {
        self.fetch_long_polls_total.fetch_add(1, Ordering::Relaxed);
    }

    #[inline(always)]
    pub fn record_fetch_incremental(&self) {
        self.fetch_incremental_requests_total
            .fetch_add(1, Ordering::Relaxed);
    }

    #[inline(always)]
    pub fn record_s3_upload(&self, bytes: u64) {
        self.s3_uploads_total.fetch_add(1, Ordering::Relaxed);
        if bytes > 0 {
            self.s3_upload_bytes_total
                .fetch_add(bytes, Ordering::Relaxed);
        }
    }

    #[inline(always)]
    pub fn record_s3_upload_error(&self) {
        self.s3_upload_errors_total.fetch_add(1, Ordering::Relaxed);
    }

    #[inline(always)]
    pub fn record_s3_compaction(&self) {
        self.s3_compactions_total.fetch_add(1, Ordering::Relaxed);
    }

    #[inline(always)]
    pub fn record_s3_retention_expired(&self, objects: u64, bytes: u64) {
        if objects > 0 {
            self.s3_objects_expired_total
                .fetch_add(objects, Ordering::Relaxed);
        }
        if bytes > 0 {
            self.s3_bytes_expired_total
                .fetch_add(bytes, Ordering::Relaxed);
        }
    }

    #[inline(always)]
    pub fn record_wal_segments_purged(&self, count: u64) {
        if count > 0 {
            self.wal_segments_purged_total
                .fetch_add(count, Ordering::Relaxed);
        }
    }

    #[inline(always)]
    pub fn record_cluster_cas_conflict(&self) {
        self.cluster_cas_conflicts_total
            .fetch_add(1, Ordering::Relaxed);
    }

    #[inline(always)]
    pub fn record_cluster_failover(&self, count: u64) {
        if count > 0 {
            self.cluster_failovers_total
                .fetch_add(count, Ordering::Relaxed);
        }
    }

    /// Tracks an active connection and returns a guard that decrements the active
    /// connection gauge automatically on drop.
    #[inline]
    pub fn track_connection(self: &Arc<Self>) -> ConnectionGuard {
        self.connections_total.fetch_add(1, Ordering::Relaxed);
        self.connections_active.fetch_add(1, Ordering::Relaxed);
        ConnectionGuard {
            metrics: Arc::clone(self),
        }
    }

    /// Captures a point-in-time snapshot of all atomic metrics.
    pub fn snapshot(&self) -> BrokerMetricsSnapshot {
        BrokerMetricsSnapshot {
            requests_total: self.requests_total.load(Ordering::Relaxed),
            produce_requests_total: self.produce_requests_total.load(Ordering::Relaxed),
            produce_batches_total: self.produce_batches_total.load(Ordering::Relaxed),
            produce_bytes_total: self.produce_bytes_total.load(Ordering::Relaxed),
            produce_errors_total: self.produce_errors_total.load(Ordering::Relaxed),
            fetch_requests_total: self.fetch_requests_total.load(Ordering::Relaxed),
            fetch_bytes_total: self.fetch_bytes_total.load(Ordering::Relaxed),
            fetch_errors_total: self.fetch_errors_total.load(Ordering::Relaxed),
            fetch_long_polls_total: self.fetch_long_polls_total.load(Ordering::Relaxed),
            fetch_incremental_requests_total: self
                .fetch_incremental_requests_total
                .load(Ordering::Relaxed),
            connections_active: self.connections_active.load(Ordering::Relaxed),
            connections_total: self.connections_total.load(Ordering::Relaxed),
            s3_uploads_total: self.s3_uploads_total.load(Ordering::Relaxed),
            s3_upload_bytes_total: self.s3_upload_bytes_total.load(Ordering::Relaxed),
            s3_upload_errors_total: self.s3_upload_errors_total.load(Ordering::Relaxed),
            s3_compactions_total: self.s3_compactions_total.load(Ordering::Relaxed),
            s3_objects_expired_total: self.s3_objects_expired_total.load(Ordering::Relaxed),
            s3_bytes_expired_total: self.s3_bytes_expired_total.load(Ordering::Relaxed),
            wal_segments_purged_total: self.wal_segments_purged_total.load(Ordering::Relaxed),
            cluster_cas_conflicts_total: self.cluster_cas_conflicts_total.load(Ordering::Relaxed),
            cluster_failovers_total: self.cluster_failovers_total.load(Ordering::Relaxed),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_broker_metrics_counters_and_connection_guard() {
        let metrics = Arc::new(BrokerMetrics::new());
        metrics.record_request();
        metrics.record_produce(4, 4096, 1);
        metrics.record_fetch(2048, 0);
        metrics.record_s3_upload(65536);
        metrics.record_s3_upload_error();

        {
            let _g1 = metrics.track_connection();
            let _g2 = metrics.track_connection();
            let snap = metrics.snapshot();
            assert_eq!(snap.connections_active, 2);
            assert_eq!(snap.connections_total, 2);
        }

        let snap = metrics.snapshot();
        assert_eq!(snap.requests_total, 1);
        assert_eq!(snap.produce_requests_total, 1);
        assert_eq!(snap.produce_batches_total, 4);
        assert_eq!(snap.produce_bytes_total, 4096);
        assert_eq!(snap.produce_errors_total, 1);
        assert_eq!(snap.fetch_requests_total, 1);
        assert_eq!(snap.fetch_bytes_total, 2048);
        assert_eq!(snap.fetch_errors_total, 0);
        assert_eq!(snap.connections_active, 0);
        assert_eq!(snap.connections_total, 2);
        assert_eq!(snap.s3_uploads_total, 1);
        assert_eq!(snap.s3_upload_bytes_total, 65536);
        assert_eq!(snap.s3_upload_errors_total, 1);
    }
}
