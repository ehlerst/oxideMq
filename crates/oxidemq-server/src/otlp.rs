//! Lightweight, zero-dependency OTLP/HTTP JSON log exporter for `tracing`.
//!
//! Sends structured `tracing` events as standard OpenTelemetry Protocol (OTLP)
//! `ExportLogsServiceRequest` JSON payloads over HTTP/1.1 (`POST /v1/logs` or
//! `/otlp/v1/logs`, compatible with Grafana Loki's native OTLP endpoint and
//! standard OTel collectors).
//!
//! # Fault-Tolerance Guarantees
//! - **Non-blocking hot path**: `Layer::on_event` uses bounded `try_send` and
//!   never waits on network I/O.
//! - **Fail-open startup & runtime**: invalid endpoints, DNS lookup failures,
//!   connection refusals, timeouts, and non-2xx HTTP responses never prevent
//!   `oxidemq` from starting or serving Kafka traffic.
//! - **Stdout diagnostics without recursion**: delivery errors are printed
//!   directly to stdout (rate-limited) rather than routed back through
//!   `tracing`, preventing feedback loops.

use serde::Serialize;
use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;
use tracing::field::{Field, Visit};
use tracing::{Event, Level, Subscriber};
use tracing_subscriber::layer::Context;
use tracing_subscriber::Layer;

const DEFAULT_CHANNEL_CAPACITY: usize = 4096;
const MAX_BATCH_SIZE: usize = 64;
const FLUSH_INTERVAL: Duration = Duration::from_millis(500);
const HTTP_IO_TIMEOUT: Duration = Duration::from_secs(2);
const ERROR_LOG_INTERVAL: Duration = Duration::from_secs(30);
const MAX_RESPONSE_BYTES: usize = 512;

/// Parsed HTTP OTLP log export destination.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OtlpEndpoint {
    pub host: String,
    pub port: u16,
    pub path: String,
    pub host_header: String,
    pub display_url: String,
}

impl OtlpEndpoint {
    /// Parse an HTTP OTLP endpoint URL and normalize its log ingestion path.
    ///
    /// Path normalization rules:
    /// - `http://host:4318` or `http://host:4318/` -> `/v1/logs`
    /// - `http://loki:3100/otlp` or `http://loki:3100/otlp/` -> `/otlp/v1/logs`
    /// - Explicit paths (e.g. `/v1/logs`, `/otlp/v1/logs`) are preserved as-is.
    pub fn parse(raw: &str) -> Result<Self, String> {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return Err("OTLP endpoint URL is empty".to_string());
        }

        let rest = if let Some(stripped) = trimmed.strip_prefix("http://") {
            stripped
        } else if trimmed.starts_with("https://") {
            return Err(format!(
                "unsupported OTLP endpoint scheme in '{}' (only http:// is supported)",
                trimmed
            ));
        } else if trimmed.contains("://") {
            return Err(format!(
                "unsupported OTLP endpoint scheme in '{}' (expected http://host[:port][/path])",
                trimmed
            ));
        } else {
            return Err(format!(
                "invalid OTLP endpoint '{}' (missing http:// scheme)",
                trimmed
            ));
        };

        let (authority, raw_path) = match rest.find('/') {
            Some(idx) => (&rest[..idx], &rest[idx..]),
            None => (rest, ""),
        };

        if authority.is_empty() {
            return Err(format!(
                "invalid OTLP endpoint '{}' (missing host)",
                trimmed
            ));
        }

        let (host, port, host_header) = parse_authority(authority, trimmed)?;
        let path = normalize_logs_path(raw_path);
        let display_url = format!("http://{}{}", host_header, path);

        Ok(Self {
            host,
            port,
            path,
            host_header,
            display_url,
        })
    }

    pub fn socket_addr_string(&self) -> String {
        if self.host.contains(':') {
            format!("[{}]:{}", self.host, self.port)
        } else {
            format!("{}:{}", self.host, self.port)
        }
    }
}

fn parse_authority(authority: &str, raw: &str) -> Result<(String, u16, String), String> {
    if authority.starts_with('[') {
        let end_bracket = authority
            .find(']')
            .ok_or_else(|| format!("invalid IPv6 host in OTLP endpoint '{}'", raw))?;
        let host = &authority[1..end_bracket];
        if host.is_empty() {
            return Err(format!("empty IPv6 host in OTLP endpoint '{}'", raw));
        }
        let remainder = &authority[end_bracket + 1..];
        let (port, has_explicit_port) = if remainder.is_empty() {
            (80u16, false)
        } else if let Some(port_str) = remainder.strip_prefix(':') {
            let port = port_str
                .parse::<u16>()
                .map_err(|_| format!("invalid port '{}' in OTLP endpoint '{}'", port_str, raw))?;
            (port, true)
        } else {
            return Err(format!("invalid authority in OTLP endpoint '{}'", raw));
        };
        let host_header = if has_explicit_port {
            format!("[{}]:{}", host, port)
        } else {
            format!("[{}]", host)
        };
        return Ok((host.to_string(), port, host_header));
    }

    match authority.rsplit_once(':') {
        Some((host, port_str)) if !host.is_empty() => {
            let port = port_str
                .parse::<u16>()
                .map_err(|_| format!("invalid port '{}' in OTLP endpoint '{}'", port_str, raw))?;
            Ok((host.to_string(), port, format!("{}:{}", host, port)))
        }
        Some(_) => Err(format!("missing host in OTLP endpoint '{}'", raw)),
        None => Ok((authority.to_string(), 80u16, authority.to_string())),
    }
}

fn normalize_logs_path(raw_path: &str) -> String {
    // Strip query/fragment if present; keep clean path.
    let path_only = raw_path
        .split(['?', '#'])
        .next()
        .unwrap_or("")
        .trim_end_matches('/');

    if path_only.is_empty() {
        "/v1/logs".to_string()
    } else if path_only.ends_with("/otlp") {
        format!("{}/v1/logs", path_only)
    } else {
        path_only.to_string()
    }
}

/// Configuration for optional OTLP/HTTP JSON log export.
#[derive(Debug, Clone)]
pub struct OtlpConfig {
    pub endpoint: OtlpEndpoint,
    pub service_name: String,
    pub service_version: String,
    pub channel_capacity: usize,
    pub max_batch_size: usize,
    pub flush_interval: Duration,
    pub io_timeout: Duration,
}

impl OtlpConfig {
    pub fn from_endpoint(
        raw_endpoint: &str,
        service_name: impl Into<String>,
    ) -> Result<Self, String> {
        let endpoint = OtlpEndpoint::parse(raw_endpoint)?;
        Ok(Self {
            endpoint,
            service_name: service_name.into(),
            service_version: env!("CARGO_PKG_VERSION").to_string(),
            channel_capacity: DEFAULT_CHANNEL_CAPACITY,
            max_batch_size: MAX_BATCH_SIZE,
            flush_interval: FLUSH_INTERVAL,
            io_timeout: HTTP_IO_TIMEOUT,
        })
    }
}

/// Resolves an optional OTLP endpoint from CLI/env precedence:
/// 1. Explicit `--otlp-endpoint` / `OXIDEMQ_OTLP_ENDPOINT`
/// 2. `OTEL_EXPORTER_OTLP_LOGS_ENDPOINT`
/// 3. `OTEL_EXPORTER_OTLP_ENDPOINT`
pub fn resolve_otlp_endpoint(cli_endpoint: Option<String>) -> Option<String> {
    cli_endpoint
        .or_else(|| std::env::var("OTEL_EXPORTER_OTLP_LOGS_ENDPOINT").ok())
        .or_else(|| std::env::var("OTEL_EXPORTER_OTLP_ENDPOINT").ok())
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

/// Handle returned when spawning the OTLP log exporter.
///
/// Dropping or calling [`OtlpExporterGuard::shutdown`] closes the log channel
/// and attempts a final bounded flush.
pub struct OtlpExporterGuard {
    shutdown_tx: Option<oneshot::Sender<()>>,
    handle: Option<JoinHandle<()>>,
    dropped_count: Arc<AtomicU64>,
}

impl OtlpExporterGuard {
    pub fn dropped_logs(&self) -> u64 {
        self.dropped_count.load(Ordering::Relaxed)
    }

    pub async fn shutdown(mut self) {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
        if let Some(handle) = self.handle.take() {
            let _ = tokio::time::timeout(Duration::from_secs(3), handle).await;
        }
    }
}

/// Non-blocking `tracing_subscriber::Layer` that forwards log events to a
/// background OTLP/HTTP JSON exporter task.
pub struct OtlpLogLayer {
    tx: mpsc::Sender<OtlpLogRecord>,
    dropped_count: Arc<AtomicU64>,
}

/// Spawns the background OTLP exporter task on the active Tokio runtime and
/// returns the `tracing` layer + lifecycle guard.
///
/// Never blocks startup or fails if the remote collector is unreachable.
pub fn spawn_otlp_exporter(config: OtlpConfig) -> (OtlpLogLayer, OtlpExporterGuard) {
    let (tx, rx) = mpsc::channel(config.channel_capacity.max(1));
    let (shutdown_tx, shutdown_rx) = oneshot::channel();
    let dropped_count = Arc::new(AtomicU64::new(0));
    let dropped_for_task = Arc::clone(&dropped_count);
    let handle = tokio::spawn(run_exporter_loop(config, rx, shutdown_rx, dropped_for_task));

    (
        OtlpLogLayer {
            tx,
            dropped_count: Arc::clone(&dropped_count),
        },
        OtlpExporterGuard {
            shutdown_tx: Some(shutdown_tx),
            handle: Some(handle),
            dropped_count,
        },
    )
}

impl<S: Subscriber> Layer<S> for OtlpLogLayer {
    fn on_event(&self, event: &Event<'_>, _ctx: Context<'_, S>) {
        let meta = event.metadata();
        let mut visitor = FieldCollector::default();
        event.record(&mut visitor);

        let now_nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let time_unix_nano = now_nanos.to_string();

        let (severity_number, severity_text) = map_level(*meta.level());

        let mut attributes = visitor.attributes;
        attributes.push(OtlpKeyValue::string("code.namespace", meta.target()));
        if let Some(file) = meta.file() {
            attributes.push(OtlpKeyValue::string("code.filepath", file));
        }
        if let Some(line) = meta.line() {
            attributes.push(OtlpKeyValue::int("code.lineno", line as i64));
        }

        let record = OtlpLogRecord {
            time_unix_nano: time_unix_nano.clone(),
            observed_time_unix_nano: time_unix_nano,
            severity_number,
            severity_text,
            body: OtlpAnyValue::string(visitor.message.unwrap_or_default()),
            attributes,
        };

        if self.tx.try_send(record).is_err() {
            self.dropped_count.fetch_add(1, Ordering::Relaxed);
        }
    }
}

fn map_level(level: Level) -> (u8, &'static str) {
    match level {
        Level::TRACE => (1, "TRACE"),
        Level::DEBUG => (5, "DEBUG"),
        Level::INFO => (9, "INFO"),
        Level::WARN => (13, "WARN"),
        Level::ERROR => (17, "ERROR"),
    }
}

#[derive(Default)]
struct FieldCollector {
    message: Option<String>,
    attributes: Vec<OtlpKeyValue>,
}

impl Visit for FieldCollector {
    fn record_i64(&mut self, field: &Field, value: i64) {
        if field.name() == "message" {
            self.message = Some(value.to_string());
        } else {
            self.attributes.push(OtlpKeyValue::int(field.name(), value));
        }
    }

    fn record_u64(&mut self, field: &Field, value: u64) {
        if field.name() == "message" {
            self.message = Some(value.to_string());
        } else if let Ok(v) = i64::try_from(value) {
            self.attributes.push(OtlpKeyValue::int(field.name(), v));
        } else {
            self.attributes
                .push(OtlpKeyValue::string(field.name(), value.to_string()));
        }
    }

    fn record_bool(&mut self, field: &Field, value: bool) {
        if field.name() == "message" {
            self.message = Some(value.to_string());
        } else {
            self.attributes
                .push(OtlpKeyValue::bool(field.name(), value));
        }
    }

    fn record_f64(&mut self, field: &Field, value: f64) {
        if field.name() == "message" {
            self.message = Some(value.to_string());
        } else {
            self.attributes
                .push(OtlpKeyValue::double(field.name(), value));
        }
    }

    fn record_str(&mut self, field: &Field, value: &str) {
        if field.name() == "message" {
            self.message = Some(value.to_string());
        } else {
            self.attributes
                .push(OtlpKeyValue::string(field.name(), value));
        }
    }

    fn record_error(&mut self, field: &Field, value: &(dyn std::error::Error + 'static)) {
        if field.name() == "message" {
            self.message = Some(value.to_string());
        } else {
            self.attributes
                .push(OtlpKeyValue::string(field.name(), value.to_string()));
        }
    }

    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        let formatted = format!("{:?}", value);
        if field.name() == "message" {
            self.message = Some(formatted);
        } else {
            self.attributes
                .push(OtlpKeyValue::string(field.name(), formatted));
        }
    }
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct ExportLogsServiceRequest {
    resource_logs: Vec<ResourceLogs>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct ResourceLogs {
    resource: OtlpResource,
    scope_logs: Vec<ScopeLogs>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct OtlpResource {
    attributes: Vec<OtlpKeyValue>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct ScopeLogs {
    scope: OtlpScope,
    log_records: Vec<OtlpLogRecord>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct OtlpScope {
    name: String,
    version: String,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct OtlpLogRecord {
    time_unix_nano: String,
    observed_time_unix_nano: String,
    severity_number: u8,
    severity_text: &'static str,
    body: OtlpAnyValue,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    attributes: Vec<OtlpKeyValue>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct OtlpKeyValue {
    key: String,
    value: OtlpAnyValue,
}

impl OtlpKeyValue {
    fn string(key: impl Into<String>, value: impl Into<String>) -> Self {
        Self {
            key: key.into(),
            value: OtlpAnyValue::string(value),
        }
    }

    fn int(key: impl Into<String>, value: i64) -> Self {
        Self {
            key: key.into(),
            value: OtlpAnyValue {
                string_value: None,
                int_value: Some(value.to_string()),
                double_value: None,
                bool_value: None,
            },
        }
    }

    fn double(key: impl Into<String>, value: f64) -> Self {
        Self {
            key: key.into(),
            value: OtlpAnyValue {
                string_value: None,
                int_value: None,
                double_value: Some(value),
                bool_value: None,
            },
        }
    }

    fn bool(key: impl Into<String>, value: bool) -> Self {
        Self {
            key: key.into(),
            value: OtlpAnyValue {
                string_value: None,
                int_value: None,
                double_value: None,
                bool_value: Some(value),
            },
        }
    }
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct OtlpAnyValue {
    #[serde(skip_serializing_if = "Option::is_none")]
    string_value: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    int_value: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    double_value: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    bool_value: Option<bool>,
}

impl OtlpAnyValue {
    fn string(value: impl Into<String>) -> Self {
        Self {
            string_value: Some(value.into()),
            int_value: None,
            double_value: None,
            bool_value: None,
        }
    }
}

fn encode_otlp_payload(
    service_name: &str,
    service_version: &str,
    records: Vec<OtlpLogRecord>,
) -> Result<String, serde_json::Error> {
    let payload = ExportLogsServiceRequest {
        resource_logs: vec![ResourceLogs {
            resource: OtlpResource {
                attributes: vec![
                    OtlpKeyValue::string("service.name", service_name),
                    OtlpKeyValue::string("service.version", service_version),
                ],
            },
            scope_logs: vec![ScopeLogs {
                scope: OtlpScope {
                    name: "oxidemq".to_string(),
                    version: service_version.to_string(),
                },
                log_records: records,
            }],
        }],
    };
    serde_json::to_string(&payload)
}

async fn run_exporter_loop(
    config: OtlpConfig,
    mut rx: mpsc::Receiver<OtlpLogRecord>,
    mut shutdown_rx: oneshot::Receiver<()>,
    dropped_count: Arc<AtomicU64>,
) {
    let mut batch: Vec<OtlpLogRecord> = Vec::with_capacity(config.max_batch_size);
    let mut ticker = tokio::time::interval(config.flush_interval);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    let mut failing = false;
    let mut last_error_log: Option<Instant> = None;
    let mut suppressed_failures: u64 = 0;

    loop {
        tokio::select! {
            _ = &mut shutdown_rx => {
                while let Ok(rec) = rx.try_recv() {
                    batch.push(rec);
                    if batch.len() >= config.max_batch_size {
                        flush_batch(
                            &config,
                            &mut batch,
                            &dropped_count,
                            &mut failing,
                            &mut last_error_log,
                            &mut suppressed_failures,
                        ).await;
                    }
                }
                if !batch.is_empty() {
                    flush_batch(
                        &config,
                        &mut batch,
                        &dropped_count,
                        &mut failing,
                        &mut last_error_log,
                        &mut suppressed_failures,
                    ).await;
                }
                break;
            }
            maybe_rec = rx.recv() => {
                match maybe_rec {
                    Some(rec) => {
                        batch.push(rec);
                        while batch.len() < config.max_batch_size {
                            match rx.try_recv() {
                                Ok(next) => batch.push(next),
                                Err(_) => break,
                            }
                        }
                        if batch.len() >= config.max_batch_size {
                            flush_batch(
                                &config,
                                &mut batch,
                                &dropped_count,
                                &mut failing,
                                &mut last_error_log,
                                &mut suppressed_failures,
                            ).await;
                        }
                    }
                    None => {
                        if !batch.is_empty() {
                            flush_batch(
                                &config,
                                &mut batch,
                                &dropped_count,
                                &mut failing,
                                &mut last_error_log,
                                &mut suppressed_failures,
                            ).await;
                        }
                        break;
                    }
                }
            }
            _ = ticker.tick() => {
                if !batch.is_empty() {
                    flush_batch(
                        &config,
                        &mut batch,
                        &dropped_count,
                        &mut failing,
                        &mut last_error_log,
                        &mut suppressed_failures,
                    ).await;
                }
            }
        }
    }
}

async fn flush_batch(
    config: &OtlpConfig,
    batch: &mut Vec<OtlpLogRecord>,
    dropped_count: &AtomicU64,
    failing: &mut bool,
    last_error_log: &mut Option<Instant>,
    suppressed_failures: &mut u64,
) {
    let records = std::mem::take(batch);
    let count = records.len();
    let body = match encode_otlp_payload(&config.service_name, &config.service_version, records) {
        Ok(json) => json,
        Err(e) => {
            println!(
                "[oxidemq][otlp] failed to serialize {} log record(s): {}",
                count, e
            );
            return;
        }
    };

    match send_http_json(&config.endpoint, &body, config.io_timeout).await {
        Ok(()) => {
            if *failing {
                println!(
                    "[oxidemq][otlp] OTLP log export recovered for {} (previously suppressed {} failed batch(es))",
                    config.endpoint.display_url, *suppressed_failures
                );
                *failing = false;
                *last_error_log = None;
                *suppressed_failures = 0;
            }
        }
        Err(err) => {
            let now = Instant::now();
            let should_print = match *last_error_log {
                None => true,
                Some(prev) => now.duration_since(prev) >= ERROR_LOG_INTERVAL,
            };
            if should_print {
                let dropped = dropped_count.load(Ordering::Relaxed);
                if *suppressed_failures > 0 {
                    println!(
                        "[oxidemq][otlp] failed to export {} log record(s) to {}: {} (suppressed {} prior failure(s), dropped={}; continuing with stdout logging)",
                        count, config.endpoint.display_url, err, *suppressed_failures, dropped
                    );
                } else {
                    println!(
                        "[oxidemq][otlp] failed to export {} log record(s) to {}: {} (dropped={}; continuing with stdout logging)",
                        count, config.endpoint.display_url, err, dropped
                    );
                }
                *last_error_log = Some(now);
                *suppressed_failures = 0;
            } else {
                *suppressed_failures += 1;
            }
            *failing = true;
        }
    }
}

async fn send_http_json(
    endpoint: &OtlpEndpoint,
    json_body: &str,
    io_timeout: Duration,
) -> Result<(), String> {
    let addr = endpoint.socket_addr_string();
    let future = async move {
        let mut stream = TcpStream::connect(&addr)
            .await
            .map_err(|e| format!("connect/DNS error for '{}': {}", addr, e))?;

        let request = format!(
            "POST {} HTTP/1.1\r\nHost: {}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            endpoint.path,
            endpoint.host_header,
            json_body.len(),
            json_body
        );

        stream
            .write_all(request.as_bytes())
            .await
            .map_err(|e| format!("write error: {}", e))?;

        let mut buf = [0u8; MAX_RESPONSE_BYTES];
        let mut filled = 0usize;
        while filled < buf.len() {
            let n = stream
                .read(&mut buf[filled..])
                .await
                .map_err(|e| format!("read error: {}", e))?;
            if n == 0 {
                break;
            }
            filled += n;
            if buf[..filled].windows(2).any(|w| w == b"\r\n") {
                break;
            }
        }

        let header_text = String::from_utf8_lossy(&buf[..filled]);
        let status_line = header_text.lines().next().unwrap_or("").trim();
        let status_code = parse_http_status_code(status_line)
            .ok_or_else(|| format!("invalid HTTP response status line '{}'", status_line))?;

        if (200..300).contains(&status_code) {
            Ok(())
        } else {
            Err(format!("HTTP {} ({})", status_code, status_line))
        }
    };

    tokio::time::timeout(io_timeout, future)
        .await
        .map_err(|_| format!("timed out after {}ms", io_timeout.as_millis()))?
}

fn parse_http_status_code(status_line: &str) -> Option<u16> {
    let mut parts = status_line.split_whitespace();
    let proto = parts.next()?;
    if !proto.starts_with("HTTP/") {
        return None;
    }
    parts.next()?.parse::<u16>().ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::net::TcpListener;
    use tracing_subscriber::layer::SubscriberExt;

    #[test]
    fn test_endpoint_parse_and_normalization() {
        let ep1 = OtlpEndpoint::parse("http://localhost:4318").unwrap();
        assert_eq!(ep1.host, "localhost");
        assert_eq!(ep1.port, 4318);
        assert_eq!(ep1.path, "/v1/logs");
        assert_eq!(ep1.display_url, "http://localhost:4318/v1/logs");

        let ep2 = OtlpEndpoint::parse("http://loki.example:3100/otlp").unwrap();
        assert_eq!(ep2.host, "loki.example");
        assert_eq!(ep2.port, 3100);
        assert_eq!(ep2.path, "/otlp/v1/logs");
        assert_eq!(ep2.display_url, "http://loki.example:3100/otlp/v1/logs");

        let ep3 = OtlpEndpoint::parse("http://loki.example:3100/otlp/").unwrap();
        assert_eq!(ep3.path, "/otlp/v1/logs");

        let ep4 = OtlpEndpoint::parse("http://collector:4318/v1/logs").unwrap();
        assert_eq!(ep4.path, "/v1/logs");

        let ep5 = OtlpEndpoint::parse("http://collector/custom/logs").unwrap();
        assert_eq!(ep5.port, 80);
        assert_eq!(ep5.path, "/custom/logs");

        let ep6 = OtlpEndpoint::parse("http://[::1]:4318").unwrap();
        assert_eq!(ep6.host, "::1");
        assert_eq!(ep6.port, 4318);
        assert_eq!(ep6.socket_addr_string(), "[::1]:4318");

        assert!(OtlpEndpoint::parse("").is_err());
        assert!(OtlpEndpoint::parse("collector:4318").is_err());
        assert!(OtlpEndpoint::parse("https://collector:4318").is_err());
        assert!(OtlpEndpoint::parse("http://collector:notaport").is_err());
    }

    #[test]
    fn test_http_status_line_parser() {
        assert_eq!(parse_http_status_code("HTTP/1.1 204 No Content"), Some(204));
        assert_eq!(parse_http_status_code("HTTP/1.1 200 OK"), Some(200));
        assert_eq!(parse_http_status_code("HTTP/1.0 404 Not Found"), Some(404));
        assert_eq!(parse_http_status_code("garbage"), None);
    }

    #[tokio::test]
    async fn test_otlp_exporter_delivers_valid_json_batch() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let (req_tx, mut req_rx) = mpsc::channel::<String>(4);
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut raw = Vec::new();
            let mut chunk = [0u8; 4096];
            let mut content_len: Option<usize> = None;
            let mut header_end: Option<usize> = None;
            loop {
                let n = socket.read(&mut chunk).await.unwrap();
                if n == 0 {
                    break;
                }
                raw.extend_from_slice(&chunk[..n]);
                if header_end.is_none() {
                    if let Some(pos) = raw.windows(4).position(|w| w == b"\r\n\r\n") {
                        header_end = Some(pos + 4);
                        let headers = String::from_utf8_lossy(&raw[..pos]);
                        for line in headers.lines() {
                            if let Some((k, v)) = line.split_once(':') {
                                if k.eq_ignore_ascii_case("content-length") {
                                    content_len = v.trim().parse::<usize>().ok();
                                }
                            }
                        }
                    }
                }
                if let (Some(hend), Some(clen)) = (header_end, content_len) {
                    if raw.len() >= hend + clen {
                        break;
                    }
                }
            }
            socket
                .write_all(b"HTTP/1.1 204 No Content\r\nContent-Length: 0\r\n\r\n")
                .await
                .unwrap();
            let _ = req_tx.send(String::from_utf8_lossy(&raw).to_string()).await;
        });

        let mut cfg =
            OtlpConfig::from_endpoint(&format!("http://{}/otlp", addr), "oxidemq-test").unwrap();
        cfg.flush_interval = Duration::from_millis(50);

        let (layer, guard) = spawn_otlp_exporter(cfg);
        let subscriber = tracing_subscriber::registry().with(layer);
        tracing::subscriber::with_default(subscriber, || {
            tracing::info!(port = 9092u16, "broker started for otlp test");
        });

        let raw_http = tokio::time::timeout(Duration::from_secs(2), req_rx.recv())
            .await
            .expect("timed out waiting for OTLP HTTP request")
            .expect("channel closed without request");

        assert!(raw_http.starts_with("POST /otlp/v1/logs HTTP/1.1\r\n"));
        let (_, body) = raw_http.split_once("\r\n\r\n").unwrap();
        let parsed: serde_json::Value = serde_json::from_str(body).unwrap();
        let record = &parsed["resourceLogs"][0]["scopeLogs"][0]["logRecords"][0];
        assert_eq!(record["severityNumber"], 9);
        assert_eq!(record["severityText"], "INFO");
        assert_eq!(
            record["body"]["stringValue"],
            "broker started for otlp test"
        );
        assert_eq!(
            parsed["resourceLogs"][0]["resource"]["attributes"][0]["value"]["stringValue"],
            "oxidemq-test"
        );

        server.await.unwrap();
        guard.shutdown().await;
    }

    #[tokio::test]
    async fn test_otlp_exporter_survives_unreachable_and_404_endpoints() {
        // 1. Unresolvable hostname returns clean error without panicking
        let bad_dns = OtlpEndpoint::parse("http://nonexistent.invalid:4318").unwrap();
        let err = send_http_json(&bad_dns, "{}", Duration::from_millis(500))
            .await
            .unwrap_err();
        assert!(
            err.contains("connect/DNS") || err.contains("timed out"),
            "unexpected error: {}",
            err
        );

        // 2. Non-2xx HTTP status (e.g. 404 on metrics-only collector) returns clean error
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            if let Ok((mut socket, _)) = listener.accept().await {
                let mut buf = [0u8; 512];
                let _ = socket.read(&mut buf).await;
                let _ = socket
                    .write_all(b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n")
                    .await;
            }
        });
        let ep404 = OtlpEndpoint::parse(&format!("http://{}", addr)).unwrap();
        let err404 = send_http_json(&ep404, "{}", Duration::from_secs(1))
            .await
            .unwrap_err();
        assert!(err404.contains("HTTP 404"), "unexpected error: {}", err404);
        server.await.unwrap();
    }
}
