use clap::{Parser, Subcommand};
use oxidemq_broker::chaos::{ChaosEngine, ChaosRule, FaultTarget};
use oxidemq_broker::cluster_coord::{ClusterCoordConfig, S3ClusterCoordinator};
use oxidemq_broker::coordinator::GroupCoordinator;
use oxidemq_broker::handler::BrokerEngine;
use oxidemq_broker::metrics::BrokerMetrics;
use oxidemq_broker::router::ClusterState;
use oxidemq_broker::sasl::{SaslAuthenticator, SaslMechanism};
use oxidemq_broker::schema_registry::SchemaRegistry;
use oxidemq_broker::state::{ClusterStateSnapshot, CLUSTER_METADATA_FILENAME};
use oxidemq_broker::transaction::TransactionCoordinator;
use oxidemq_broker::AclAuthorizer;
use oxidemq_core::config::{OxideConfig, WalConfig};
use oxidemq_s3stream::block_cache::BlockCache;
use oxidemq_s3stream::client::{
    MemoryObjectStorage, ObjectStorage, RetryableObjectStorage, S3ClientStorage,
};
use oxidemq_s3stream::compactor::StreamCompactor;
use oxidemq_s3stream::log_cache::LogCache;
use oxidemq_server::admin::{create_admin_router, AppState};
use oxidemq_server::otlp::{
    resolve_otlp_endpoint, resolve_otlp_metrics_endpoint, spawn_otlp_exporter,
    spawn_otlp_metrics_exporter, OtlpConfig, OtlpExporterGuard, OtlpMetricsConfig,
};
use oxidemq_server::schema_registry_http::{
    create_schema_registry_router, create_schema_registry_routes,
};
use oxidemq_server::tls::{create_tls_acceptor, TlsConfig};
use oxidemq_wal::file::FileWal;
use oxidemq_wal::memory::MemoryWal;
use oxidemq_wal::WalEngine;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Semaphore;
use tracing::{error, info, warn};
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;
use tracing_subscriber::EnvFilter;

#[derive(Parser, Debug)]
#[command(
    name = "oxidemq",
    author,
    version,
    about = "Diskless Apache Kafka on S3 in Pure Rust (< 5 MiB RSS, 0 JVM Overhead)"
)]
struct Cli {
    #[command(subcommand)]
    command: Option<Commands>,

    #[arg(short, long, default_value_t = 9092)]
    kafka_port: u16,

    #[arg(long, default_value_t = 9093, env = "OXIDEMQ_SSL_PORT")]
    ssl_port: u16,

    #[arg(long, default_value_t = true, env = "OXIDEMQ_ENABLE_SSL", action = clap::ArgAction::Set)]
    enable_ssl: bool,

    #[arg(long, env = "OXIDEMQ_TLS_CERT")]
    tls_cert: Option<std::path::PathBuf>,

    #[arg(long, env = "OXIDEMQ_TLS_KEY")]
    tls_key: Option<std::path::PathBuf>,

    #[arg(short, long, default_value_t = 8082)]
    admin_port: u16,

    #[arg(long, default_value_t = 8081, env = "OXIDEMQ_SCHEMA_REGISTRY_PORT")]
    schema_registry_port: u16,

    #[arg(long, default_value_t = true, env = "OXIDEMQ_ENABLE_SCHEMA_REGISTRY", action = clap::ArgAction::Set)]
    enable_schema_registry: bool,

    #[arg(long, default_value_t = false, env = "OXIDEMQ_ENABLE_SCHEMA_VALIDATION", action = clap::ArgAction::Set)]
    enable_schema_validation: bool,

    #[arg(long, default_value_t = false, env = "OXIDEMQ_ENABLE_SASL", action = clap::ArgAction::Set)]
    enable_sasl: bool,

    #[arg(long, default_value_t = false, env = "OXIDEMQ_REQUIRE_SASL", action = clap::ArgAction::Set)]
    require_sasl: bool,

    #[arg(
        long,
        default_value = "PLAIN,SCRAM-SHA-256",
        env = "OXIDEMQ_SASL_MECHANISMS"
    )]
    sasl_mechanisms: String,

    #[arg(
        long,
        default_value = "admin=admin-secret,user=user-secret",
        env = "OXIDEMQ_SASL_USERS"
    )]
    sasl_users: String,

    #[arg(long, default_value_t = false, env = "OXIDEMQ_ENABLE_ACLS", action = clap::ArgAction::Set)]
    enable_acls: bool,

    #[arg(long, default_value = "User:admin", env = "OXIDEMQ_SUPER_USERS")]
    super_users: String,

    #[arg(long, default_value_t = false, env = "OXIDEMQ_ALLOW_EVERYONE_IF_NO_ACL_FOUND", action = clap::ArgAction::Set)]
    allow_everyone_if_no_acl_found: bool,

    #[arg(long, default_value = "0.0.0.0")]
    host: String,

    /// Optional OTLP/HTTP JSON logs endpoint (e.g. http://collector:4318 or http://loki:3100/otlp)
    #[arg(long, env = "OXIDEMQ_OTLP_ENDPOINT")]
    otlp_endpoint: Option<String>,

    /// Optional OTLP/HTTP JSON metrics endpoint (e.g. http://collector:4318)
    #[arg(long, env = "OXIDEMQ_OTLP_METRICS_ENDPOINT")]
    otlp_metrics_endpoint: Option<String>,

    /// Export interval in seconds for OTLP metrics (minimum 1s)
    #[arg(long, default_value_t = 10, env = "OXIDEMQ_OTLP_METRICS_INTERVAL_SECS")]
    otlp_metrics_interval_secs: u64,

    /// Service name reported in OTLP resource attributes (`service.name`)
    #[arg(long, default_value = "oxidemq", env = "OXIDEMQ_OTLP_SERVICE_NAME")]
    otlp_service_name: String,
}

#[derive(Subcommand, Debug)]
enum Commands {
    /// Start the oxideMq broker daemon (Kafka TCP + Admin Web Console + Schema Registry)
    Start {
        #[arg(short, long, default_value_t = 9092)]
        kafka_port: u16,
        #[arg(long, default_value_t = 9093, env = "OXIDEMQ_SSL_PORT")]
        ssl_port: u16,
        #[arg(long, default_value_t = true, env = "OXIDEMQ_ENABLE_SSL", action = clap::ArgAction::Set)]
        enable_ssl: bool,
        #[arg(long, env = "OXIDEMQ_TLS_CERT")]
        tls_cert: Option<std::path::PathBuf>,
        #[arg(long, env = "OXIDEMQ_TLS_KEY")]
        tls_key: Option<std::path::PathBuf>,
        #[arg(short, long, default_value_t = 8082)]
        admin_port: u16,
        #[arg(long, default_value_t = 8081, env = "OXIDEMQ_SCHEMA_REGISTRY_PORT")]
        schema_registry_port: u16,
        #[arg(long, default_value_t = true, env = "OXIDEMQ_ENABLE_SCHEMA_REGISTRY", action = clap::ArgAction::Set)]
        enable_schema_registry: bool,
        #[arg(long, default_value_t = false, env = "OXIDEMQ_ENABLE_SCHEMA_VALIDATION", action = clap::ArgAction::Set)]
        enable_schema_validation: bool,
        #[arg(long, default_value_t = false, env = "OXIDEMQ_ENABLE_SASL", action = clap::ArgAction::Set)]
        enable_sasl: bool,
        #[arg(long, default_value_t = false, env = "OXIDEMQ_REQUIRE_SASL", action = clap::ArgAction::Set)]
        require_sasl: bool,
        #[arg(
            long,
            default_value = "PLAIN,SCRAM-SHA-256",
            env = "OXIDEMQ_SASL_MECHANISMS"
        )]
        sasl_mechanisms: String,
        #[arg(
            long,
            default_value = "admin=admin-secret,user=user-secret",
            env = "OXIDEMQ_SASL_USERS"
        )]
        sasl_users: String,
        #[arg(long, default_value_t = false, env = "OXIDEMQ_ENABLE_ACLS", action = clap::ArgAction::Set)]
        enable_acls: bool,
        #[arg(long, default_value = "User:admin", env = "OXIDEMQ_SUPER_USERS")]
        super_users: String,
        #[arg(long, default_value_t = false, env = "OXIDEMQ_ALLOW_EVERYONE_IF_NO_ACL_FOUND", action = clap::ArgAction::Set)]
        allow_everyone_if_no_acl_found: bool,
        #[arg(long, default_value = "0.0.0.0")]
        host: String,
        /// Optional OTLP/HTTP JSON logs endpoint (e.g. http://collector:4318 or http://loki:3100/otlp)
        #[arg(long, env = "OXIDEMQ_OTLP_ENDPOINT")]
        otlp_endpoint: Option<String>,
        /// Optional OTLP/HTTP JSON metrics endpoint (e.g. http://collector:4318)
        #[arg(long, env = "OXIDEMQ_OTLP_METRICS_ENDPOINT")]
        otlp_metrics_endpoint: Option<String>,
        /// Export interval in seconds for OTLP metrics (minimum 1s)
        #[arg(long, default_value_t = 10, env = "OXIDEMQ_OTLP_METRICS_INTERVAL_SECS")]
        otlp_metrics_interval_secs: u64,
        /// Service name reported in OTLP resource attributes (`service.name`)
        #[arg(long, default_value = "oxidemq", env = "OXIDEMQ_OTLP_SERVICE_NAME")]
        otlp_service_name: String,
    },

    /// Inspect broker status and health
    Status {
        #[arg(long, default_value = "127.0.0.1:8082")]
        addr: String,
    },
    /// Export cluster state snapshot
    DumpState {
        #[arg(long, default_value = "127.0.0.1:8082")]
        addr: String,
    },
    /// Inject chaos fault rules into a running broker
    Chaos {
        #[arg(long, default_value = "127.0.0.1:8082")]
        addr: String,
        #[arg(long)]
        target: String,
        #[arg(long, default_value_t = 0)]
        latency_ms: u64,
        #[arg(long, default_value_t = 0.0)]
        error_prob: f64,
    },
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let cli = Cli::parse();
    let (enable_otlp, otlp_endpoint, otlp_service_name) = match &cli.command {
        Some(Commands::Start {
            otlp_endpoint,
            otlp_service_name,
            ..
        }) => (
            true,
            otlp_endpoint.clone().or_else(|| cli.otlp_endpoint.clone()),
            otlp_service_name.clone(),
        ),
        None => (
            true,
            cli.otlp_endpoint.clone(),
            cli.otlp_service_name.clone(),
        ),
        Some(_) => (false, None, cli.otlp_service_name.clone()),
    };

    let (otlp_guard, otlp_active_url) =
        init_tracing(enable_otlp, otlp_endpoint, &otlp_service_name);
    if let Some(url) = otlp_active_url {
        info!(
            "OTLP/HTTP JSON log export enabled -> {} (service.name={})",
            url, otlp_service_name
        );
    }

    let result = run_cli_command(cli).await;
    if let Some(guard) = otlp_guard {
        guard.shutdown().await;
    }
    result
}

fn init_tracing(
    enable_otlp: bool,
    cli_otlp_endpoint: Option<String>,
    otlp_service_name: &str,
) -> (Option<OtlpExporterGuard>, Option<String>) {
    let env_filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    let stdout_layer = tracing_subscriber::fmt::layer();

    let resolved = if enable_otlp {
        resolve_otlp_endpoint(cli_otlp_endpoint)
    } else {
        None
    };

    let (otlp_layer, guard, active_url) = match resolved {
        Some(raw) => match OtlpConfig::from_endpoint(&raw, otlp_service_name) {
            Ok(cfg) => {
                let url = cfg.endpoint.display_url.clone();
                let (layer, guard) = spawn_otlp_exporter(cfg);
                (Some(layer), Some(guard), Some(url))
            }
            Err(err) => {
                println!(
                    "[oxidemq][otlp] {}; continuing with stdout logging only",
                    err
                );
                (None, None, None)
            }
        },
        None => (None, None, None),
    };

    tracing_subscriber::registry()
        .with(env_filter)
        .with(stdout_layer)
        .with(otlp_layer)
        .init();

    (guard, active_url)
}

struct ServerOptions {
    host: String,
    kafka_port: u16,
    ssl_port: u16,
    enable_ssl: bool,
    tls_cert: Option<PathBuf>,
    tls_key: Option<PathBuf>,
    admin_port: u16,
    schema_registry_port: u16,
    enable_schema_registry: bool,
    enable_schema_validation: bool,
    enable_sasl: bool,
    require_sasl: bool,
    sasl_mechanisms: String,
    sasl_users: String,
    enable_acls: bool,
    super_users: String,
    allow_everyone_if_no_acl_found: bool,
    otlp_metrics_endpoint: Option<String>,
    otlp_metrics_interval_secs: u64,
    otlp_service_name: String,
}

impl From<&Cli> for ServerOptions {
    fn from(cli: &Cli) -> Self {
        Self {
            host: cli.host.clone(),
            kafka_port: cli.kafka_port,
            ssl_port: cli.ssl_port,
            enable_ssl: cli.enable_ssl,
            tls_cert: cli.tls_cert.clone(),
            tls_key: cli.tls_key.clone(),
            admin_port: cli.admin_port,
            schema_registry_port: cli.schema_registry_port,
            enable_schema_registry: cli.enable_schema_registry,
            enable_schema_validation: cli.enable_schema_validation,
            enable_sasl: cli.enable_sasl,
            require_sasl: cli.require_sasl,
            sasl_mechanisms: cli.sasl_mechanisms.clone(),
            sasl_users: cli.sasl_users.clone(),
            enable_acls: cli.enable_acls,
            super_users: cli.super_users.clone(),
            allow_everyone_if_no_acl_found: cli.allow_everyone_if_no_acl_found,
            otlp_metrics_endpoint: cli.otlp_metrics_endpoint.clone(),
            otlp_metrics_interval_secs: cli.otlp_metrics_interval_secs,
            otlp_service_name: cli.otlp_service_name.clone(),
        }
    }
}

async fn run_cli_command(cli: Cli) -> Result<(), Box<dyn std::error::Error>> {
    match cli.command {
        Some(Commands::Status { addr }) => {
            let res = http_get(&addr, "/_oxidemq/status").await?;
            println!("{}", res);
        }
        Some(Commands::DumpState { addr }) => {
            let res = http_get(&addr, "/_oxidemq/state/dump").await?;
            println!("{}", res);
        }
        Some(Commands::Chaos {
            addr,
            target,
            latency_ms,
            error_prob,
        }) => {
            let target_enum = match target.to_lowercase().as_str() {
                "produce" => FaultTarget::Produce,
                "fetch" => FaultTarget::Fetch,
                "wal" => FaultTarget::Wal,
                "s3" | "s3storage" => FaultTarget::S3Storage,
                other => {
                    eprintln!("Unknown fault target '{}', defaulting to Produce", other);
                    FaultTarget::Produce
                }
            };
            let rule_id = format!(
                "cli-chaos-{}",
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map(|d| d.as_millis())
                    .unwrap_or(0)
            );
            let rule = ChaosRule {
                id: rule_id,
                target: target_enum,
                latency_ms,
                error_probability: error_prob,
                error_message: None,
            };
            let json_body = serde_json::to_string(&rule)?;
            let res = http_post(&addr, "/_oxidemq/chaos/rules", &json_body).await?;
            println!("{}", res);
        }
        Some(Commands::Start {
            kafka_port,
            ssl_port,
            enable_ssl,
            tls_cert,
            tls_key,
            admin_port,
            schema_registry_port,
            enable_schema_registry,
            enable_schema_validation,
            enable_sasl,
            require_sasl,
            sasl_mechanisms,
            sasl_users,
            enable_acls,
            super_users,
            allow_everyone_if_no_acl_found,
            host,
            otlp_endpoint: _,
            otlp_metrics_endpoint,
            otlp_metrics_interval_secs,
            otlp_service_name,
        }) => {
            let opts = ServerOptions {
                host,
                kafka_port,
                ssl_port,
                enable_ssl,
                tls_cert,
                tls_key,
                admin_port,
                schema_registry_port,
                enable_schema_registry,
                enable_schema_validation,
                enable_sasl,
                require_sasl,
                sasl_mechanisms,
                sasl_users,
                enable_acls,
                super_users,
                allow_everyone_if_no_acl_found,
                otlp_metrics_endpoint: otlp_metrics_endpoint.or(cli.otlp_metrics_endpoint),
                otlp_metrics_interval_secs,
                otlp_service_name,
            };
            run_server(opts).await?;
        }
        None => {
            let opts = ServerOptions::from(&cli);
            run_server(opts).await?;
        }
    }

    Ok(())
}

async fn run_server(opts: ServerOptions) -> Result<(), Box<dyn std::error::Error>> {
    let ServerOptions {
        host,
        kafka_port,
        ssl_port,
        enable_ssl,
        tls_cert,
        tls_key,
        admin_port,
        schema_registry_port,
        enable_schema_registry,
        enable_schema_validation,
        enable_sasl,
        require_sasl,
        sasl_mechanisms,
        sasl_users,
        enable_acls,
        super_users,
        allow_everyone_if_no_acl_found,
        otlp_metrics_endpoint,
        otlp_metrics_interval_secs,
        otlp_service_name,
    } = opts;

    let config = OxideConfig::default();
    let start_time = Instant::now();

    let advertised_host = if host == "0.0.0.0" {
        std::env::var("OXIDEMQ_ADVERTISED_HOST").unwrap_or_else(|_| "127.0.0.1".to_string())
    } else {
        host.to_string()
    };
    let advertised_port = std::env::var("OXIDEMQ_ADVERTISED_PORT")
        .ok()
        .and_then(|p| p.parse::<i32>().ok())
        .unwrap_or(kafka_port as i32);

    let node_id = std::env::var("OXIDEMQ_NODE_ID")
        .ok()
        .and_then(|v| v.parse::<i32>().ok())
        .unwrap_or(config.broker.node_id);
    let cluster_id = std::env::var("OXIDEMQ_CLUSTER_ID")
        .ok()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| config.broker.cluster_id.clone());
    let rack = std::env::var("OXIDEMQ_RACK")
        .ok()
        .filter(|s| !s.trim().is_empty());
    let cluster_mode = std::env::var("OXIDEMQ_CLUSTER_MODE")
        .map(|v| matches!(v.to_lowercase().as_str(), "1" | "true" | "yes" | "on"))
        .unwrap_or(false);
    let sync_s3_on_acks_all = std::env::var("OXIDEMQ_S3_SYNC_ACKS_ALL")
        .map(|v| matches!(v.to_lowercase().as_str(), "1" | "true" | "yes" | "on"))
        .unwrap_or(false);

    info!("=== oxideMq (v{}) Starting ===", env!("CARGO_PKG_VERSION"));
    info!(
        "Node ID: {}, Cluster ID: {}, Cluster Mode: {}, Sync S3 on acks=-1: {}",
        node_id, cluster_id, cluster_mode, sync_s3_on_acks_all
    );

    // 1. Initialize Storage, Cache, and State Layers
    let storage_engine = std::env::var("OXIDEMQ_STORAGE_ENGINE")
        .unwrap_or_default()
        .to_ascii_lowercase();
    let wal_dir_env = std::env::var("OXIDEMQ_WAL_DIR").ok();
    let mut active_wal_dir: Option<PathBuf> = None;
    let wal: Arc<dyn WalEngine> = if storage_engine == "file" || wal_dir_env.is_some() {
        let dir = wal_dir_env
            .map(PathBuf::from)
            .unwrap_or_else(|| config.wal.dir.clone());
        let sync_to_disk = std::env::var("OXIDEMQ_WAL_SYNC")
            .ok()
            .map(|v| !matches!(v.to_ascii_lowercase().as_str(), "0" | "false" | "no"))
            .unwrap_or(config.wal.sync_to_disk);
        let direct_io = std::env::var("OXIDEMQ_WAL_DIRECT_IO")
            .ok()
            .map(|v| matches!(v.to_ascii_lowercase().as_str(), "1" | "true" | "yes"))
            .unwrap_or(config.wal.direct_io);
        let wal_cfg = WalConfig {
            dir: dir.clone(),
            sync_to_disk,
            direct_io,
            ..config.wal.clone()
        };
        info!(
            "Initializing FileWal at {:?} (sync_to_disk={}, direct_io={})",
            dir, sync_to_disk, direct_io
        );
        active_wal_dir = Some(dir);
        Arc::new(FileWal::open(wal_cfg).expect("Failed to initialize FileWal"))
    } else {
        Arc::new(MemoryWal::new())
    };
    let metadata_path: Option<PathBuf> = active_wal_dir
        .as_ref()
        .map(|d| d.join(CLUSTER_METADATA_FILENAME));

    let mut s3_uploader_enabled = false;
    let storage: Arc<dyn ObjectStorage> = if let Ok(bucket) = std::env::var("OXIDEMQ_S3_BUCKET") {
        let endpoint = std::env::var("OXIDEMQ_S3_ENDPOINT").ok();
        let region = std::env::var("OXIDEMQ_S3_REGION").ok();
        info!(
            "Initializing S3ClientStorage backend with bucket '{}' (endpoint: {:?})",
            bucket, endpoint
        );
        let s3 = S3ClientStorage::new(bucket, endpoint.as_deref(), region.as_deref())
            .expect("Failed to initialize S3ClientStorage");
        if let Err(e) = s3.ensure_bucket_async().await {
            warn!("S3 ensure_bucket failed (continuing): {}", e);
        }
        s3_uploader_enabled = true;
        Arc::new(RetryableObjectStorage::new(s3, 3, 25))
    } else if let Ok(endpoint) = std::env::var("OXIDEMQ_S3_ENDPOINT") {
        info!(
            "Initializing S3ClientStorage backend with endpoint '{}'",
            endpoint
        );
        let s3 = S3ClientStorage::new("oxidemq-data", Some(&endpoint), None)
            .expect("Failed to initialize S3ClientStorage");
        if let Err(e) = s3.ensure_bucket_async().await {
            warn!("S3 ensure_bucket failed (continuing): {}", e);
        }
        s3_uploader_enabled = true;
        Arc::new(RetryableObjectStorage::new(s3, 3, 25))
    } else {
        if cluster_mode {
            return Err(
                "OXIDEMQ_CLUSTER_MODE=true requires shared S3 storage (configure OXIDEMQ_S3_BUCKET or OXIDEMQ_S3_ENDPOINT)"
                    .into(),
            );
        }
        info!("Using in-memory Tier 1 storage backend (MemoryObjectStorage)");
        Arc::new(MemoryObjectStorage::new())
    };
    let log_cache = Arc::new(LogCache::new(config.cache.log_cache_size_bytes));
    let block_cache = Arc::new(BlockCache::new(config.cache.block_cache_size_bytes));

    let cluster_state = Arc::new(ClusterState::new(
        node_id,
        &advertised_host,
        advertised_port,
        cluster_id.clone(),
        Arc::clone(&wal),
        Arc::clone(&storage),
        log_cache,
        block_cache,
    ));
    cluster_state.set_rack(rack.clone());
    let coordinator = Arc::new(GroupCoordinator::new());
    let metrics = Arc::new(BrokerMetrics::new());
    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    let mut bg_handles: Vec<tokio::task::JoinHandle<()>> = Vec::new();
    let mut txn_coordinator = Arc::new(TransactionCoordinator::new());

    // 1b. Multi-broker S3-CAS cluster coordination OR single-node crash recovery
    let cluster_coord: Option<Arc<S3ClusterCoordinator>> = if cluster_mode {
        let lease_ttl_ms = std::env::var("OXIDEMQ_CLUSTER_LEASE_MS")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(15_000);
        let heartbeat_interval_ms = std::env::var("OXIDEMQ_CLUSTER_HEARTBEAT_MS")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(3_000);
        let mut cc_cfg =
            ClusterCoordConfig::new(node_id, cluster_id, &advertised_host, advertised_port);
        cc_cfg.rack = rack;
        cc_cfg.lease_ttl_ms = lease_ttl_ms;
        cc_cfg.heartbeat_interval_ms = heartbeat_interval_ms;

        let cc = Arc::new(S3ClusterCoordinator::new(
            cc_cfg,
            Arc::clone(&storage),
            Arc::clone(&metrics),
        ));
        cc.attach_group_coordinator(Arc::clone(&coordinator));

        // Initial registration with crashed-slot liveness probing (NEW-C1):
        // - If another broker with our node_id is actively heartbeating -> fail fast immediately.
        // - If our own prior crashed incarnation still holds a stale lease (e.g. 1-node crash
        //   or StatefulSet OOMKill restart) -> wait out lease_ttl_ms and cleanly take over!
        let probe_deadline =
            Instant::now() + Duration::from_millis(cc.config().effective_lease_ttl_ms() + 3_000);
        let probe_interval =
            Duration::from_millis(cc.config().effective_heartbeat_interval_ms().min(1_000));
        loop {
            let init_cc = Arc::clone(&cc);
            let init_cs = Arc::clone(&cluster_state);
            let init_gc = Arc::clone(&coordinator);
            match tokio::task::spawn_blocking(move || {
                init_cc.heartbeat_and_sync_with_groups(&init_cs, Some(&init_gc))
            })
            .await
            {
                Ok(Ok(topo)) => {
                    info!(
                        "Multi-broker S3-CAS cluster mode active: node_id={}, incarnation={}, controller_id={}, epoch={}, alive_brokers={}, lease_ms={}, heartbeat_ms={}",
                        node_id,
                        cc.incarnation_id(),
                        topo.controller_id,
                        topo.epoch,
                        topo.brokers.len(),
                        cc.config().effective_lease_ttl_ms(),
                        cc.config().effective_heartbeat_interval_ms()
                    );
                    break;
                }
                Ok(Err(e)) => {
                    let msg = e.to_string();
                    if msg.contains("confirmed live") || msg.contains("Cluster ID mismatch") {
                        error!("Fatal cluster configuration error: {}", msg);
                        return Err(msg.into());
                    }
                    if msg.contains("lease still active") && Instant::now() < probe_deadline {
                        info!(
                            "Waiting for prior incarnation of node_id={} to confirm liveness or expire...",
                            node_id
                        );
                        tokio::time::sleep(probe_interval).await;
                        continue;
                    }
                    if msg.contains("Duplicate node_id") {
                        error!("Fatal cluster configuration error: {}", msg);
                        return Err(msg.into());
                    }
                    warn!(
                        "Initial S3-CAS cluster registration failed (will retry on heartbeat): {}",
                        msg
                    );
                    break;
                }
                Err(e) => {
                    warn!("Initial S3-CAS cluster registration join error: {}", e);
                    break;
                }
            }
        }

        // Allocate globally unique producer_id block via S3 CAS to prevent cross-broker PID collisions (C3).
        let pid_cc = Arc::clone(&cc);
        match tokio::task::spawn_blocking(move || pid_cc.allocate_producer_id_block()).await {
            Ok(Ok(pid_base)) => {
                info!(
                    "Allocated globally unique producer_id block starting at {} for node_id={}",
                    pid_base, node_id
                );
                txn_coordinator = Arc::new(TransactionCoordinator::with_producer_id_base(pid_base));
            }
            Ok(Err(e)) => {
                warn!(
                    "Failed to allocate producer_id block from S3 CAS (falling back to node-spaced base): {}",
                    e
                );
                let fallback_base = ((node_id.max(1) as i64) * 1_000_000).max(1_000_000);
                txn_coordinator =
                    Arc::new(TransactionCoordinator::with_producer_id_base(fallback_base));
            }
            Err(e) => warn!("producer_id allocation task join error: {}", e),
        }

        // Replay any unuploaded local FileWal records for partitions currently led by this broker (C6).
        if active_wal_dir.is_some() {
            let replay_cs = Arc::clone(&cluster_state);
            match tokio::task::spawn_blocking(move || -> Result<usize, String> {
                let owned = replay_cs.owned_partitions();
                if owned.is_empty() {
                    return Ok(0);
                }
                let by_stream: std::collections::HashMap<
                    u64,
                    Arc<oxidemq_broker::partition::Partition>,
                > = owned
                    .into_iter()
                    .map(|p| (p.stream.stream_id(), p))
                    .collect();
                let records = replay_cs
                    .wal()
                    .read_all_records()
                    .map_err(|e| format!("Local WAL recovery failed: {}", e))?;
                let mut replayed = 0usize;
                for rec in records {
                    if let Some(part) = by_stream.get(&rec.stream_id) {
                        if rec.offset >= part.stream.uploaded_offset()
                            && rec.offset >= part.stream.start_offset()
                        {
                            let count = if rec.payload.len() >= 27 && rec.payload[16] == 2 {
                                let delta = i32::from_be_bytes([
                                    rec.payload[23],
                                    rec.payload[24],
                                    rec.payload[25],
                                    rec.payload[26],
                                ]);
                                (delta as i64).max(0) + 1
                            } else {
                                1
                            };
                            part.stream.replay_record(rec.offset, rec.payload, count);
                            replayed += 1;
                        }
                    }
                }
                Ok(replayed)
            })
            .await
            {
                Ok(Ok(n)) if n > 0 => {
                    info!(
                        "Replayed {} unuploaded local FileWal record(s) into owned cluster partitions",
                        n
                    );
                }
                Ok(Ok(_)) => {}
                Ok(Err(e)) => warn!("{}", e),
                Err(e) => warn!("Cluster local WAL replay join error: {}", e),
            }
        }

        // Background lease renewal, peer liveness reconciliation, and automatic failover loop
        let hb_cc = Arc::clone(&cc);
        let hb_cs = Arc::clone(&cluster_state);
        let hb_gc = Arc::clone(&coordinator);
        let mut hb_shutdown = shutdown_rx.clone();
        let hb_interval = Duration::from_millis(cc.config().effective_heartbeat_interval_ms());
        bg_handles.push(tokio::spawn(async move {
            let mut ticker = tokio::time::interval(hb_interval);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            ticker.tick().await;
            loop {
                tokio::select! {
                    _ = hb_shutdown.changed() => {
                        if *hb_shutdown.borrow() {
                            break;
                        }
                    }
                    _ = ticker.tick() => {
                        let c = Arc::clone(&hb_cc);
                        let s = Arc::clone(&hb_cs);
                        let g = Arc::clone(&hb_gc);
                        match tokio::task::spawn_blocking(move || {
                            c.heartbeat_and_sync_with_groups(&s, Some(&g))
                        })
                        .await
                        {
                            Ok(Ok(_)) => {}
                            Ok(Err(e)) => {
                                warn!("Cluster S3-CAS heartbeat/sync failed (local lease will fence on expiry): {}", e);
                            }
                            Err(e) => warn!("Cluster heartbeat task join error: {}", e),
                        }
                    }
                }
            }
        }));

        Some(cc)
    } else {
        if metadata_path.is_some() || s3_uploader_enabled {
            let rec_cluster = Arc::clone(&cluster_state);
            let rec_coord = Arc::clone(&coordinator);
            let rec_meta_path = metadata_path.clone();
            match tokio::task::spawn_blocking(move || {
                ClusterStateSnapshot::recover_cluster(
                    &rec_cluster,
                    &rec_coord,
                    rec_meta_path.as_deref(),
                    s3_uploader_enabled,
                )
            })
            .await
            {
                Ok(Ok(report)) => {
                    if report.metadata_source.is_some() {
                        info!(
                            "Recovered broker state: {} topic(s), {} partition(s), {} S3 object(s), {} WAL record(s) replayed, {} consumer group(s)",
                            report.topics_restored,
                            report.partitions_restored,
                            report.s3_objects_recovered,
                            report.wal_records_replayed,
                            report.consumer_groups_restored
                        );
                    }
                }
                Ok(Err(e)) => warn!("Startup recovery encountered an error (continuing): {}", e),
                Err(e) => warn!("Startup recovery task join error (continuing): {}", e),
            }
        }
        None
    };

    let otlp_metrics_guard = match resolve_otlp_metrics_endpoint(otlp_metrics_endpoint) {
        Some(raw) => {
            match OtlpMetricsConfig::from_endpoint(
                &raw,
                &otlp_service_name,
                otlp_metrics_interval_secs,
            ) {
                Ok(cfg) => {
                    info!(
                        "OTLP/HTTP JSON metrics export enabled -> {} (interval={}s, service.name={})",
                        cfg.endpoint.display_url,
                        cfg.export_interval.as_secs(),
                        otlp_service_name
                    );
                    Some(spawn_otlp_metrics_exporter(
                        cfg,
                        Arc::clone(&cluster_state),
                        Arc::clone(&metrics),
                        start_time,
                    ))
                }
                Err(err) => {
                    println!(
                        "[oxidemq][otlp-metrics] {}; continuing without OTLP metrics export",
                        err
                    );
                    None
                }
            }
        }
        None => None,
    };

    if s3_uploader_enabled {
        let upload_interval_ms = std::env::var("OXIDEMQ_S3_UPLOAD_INTERVAL_MS")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(200);
        let batch_bytes = std::env::var("OXIDEMQ_S3_BATCH_BYTES")
            .ok()
            .and_then(|v| v.parse::<usize>().ok())
            .unwrap_or(8 * 1024 * 1024);
        let max_concurrency = std::env::var("OXIDEMQ_S3_UPLOAD_CONCURRENCY")
            .ok()
            .and_then(|v| v.parse::<usize>().ok())
            .unwrap_or(4)
            .max(1);
        let uploader_state = Arc::clone(&cluster_state);
        let uploader_metrics = Arc::clone(&metrics);
        let uploader_cc = cluster_coord.clone();
        let mut uploader_shutdown = shutdown_rx.clone();
        let wal_purge_enabled = active_wal_dir.is_some();
        info!(
            "Spawning background S3Stream uploader (interval={}ms, batch_bytes={}, concurrency={}, wal_purge={})",
            upload_interval_ms, batch_bytes, max_concurrency, wal_purge_enabled
        );
        bg_handles.push(tokio::spawn(async move {
            let sem = Arc::new(Semaphore::new(max_concurrency));
            let mut in_flight: tokio::task::JoinSet<()> = tokio::task::JoinSet::new();
            let mut ticker = tokio::time::interval(Duration::from_millis(upload_interval_ms));
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            let mut last_purge = Instant::now();
            loop {
                while in_flight.try_join_next().is_some() {}
                tokio::select! {
                    _ = uploader_shutdown.changed() => {
                        if *uploader_shutdown.borrow() {
                            break;
                        }
                    }
                    _ = ticker.tick() => {}
                }
                if let Some(ref cc) = uploader_cc {
                    if !cc.is_local_lease_valid() {
                        continue;
                    }
                }
                let partitions = uploader_state.owned_partitions();
                for part in &partitions {
                    let stream = Arc::clone(&part.stream);
                    if stream.next_offset() <= stream.uploaded_offset() {
                        continue;
                    }
                    let Ok(permit) = Arc::clone(&sem).acquire_owned().await else {
                        break;
                    };
                    let task_metrics = Arc::clone(&uploader_metrics);
                    let task_cc = uploader_cc.clone();
                    let task_state = Arc::clone(&uploader_state);
                    let topic_name = part.topic_partition.topic.clone();
                    let part_idx = part.topic_partition.partition;
                    in_flight.spawn_blocking(move || {
                        let _permit = permit;
                        while stream.next_offset() > stream.uploaded_offset() {
                            // Re-verify lease & partition leadership BEFORE every upload iteration (C1).
                            if let Some(ref cc) = task_cc {
                                if !cc.is_local_lease_valid()
                                    || !task_state.is_partition_leader(&topic_name, part_idx)
                                {
                                    break;
                                }
                            }
                            match stream.flush_to_s3(batch_bytes) {
                                Ok(Some((_key, uploaded_bytes))) => {
                                    task_metrics.record_s3_upload(uploaded_bytes as u64);
                                }
                                Ok(None) => break,
                                Err(e) => {
                                    task_metrics.record_s3_upload_error();
                                    warn!(
                                        "S3Stream upload failed for stream {}: {}",
                                        stream.stream_id(),
                                        e
                                    );
                                    break;
                                }
                            }
                        }
                    });
                }

                // Safely prune closed WAL segments once all contained records are durably in S3
                // (also prunes segments for evicted partitions even when `partitions` is empty — H3).
                if wal_purge_enabled && last_purge.elapsed() >= Duration::from_secs(2) {
                    last_purge = Instant::now();
                    let uploaded_offsets: std::collections::HashMap<u64, i64> = partitions
                        .iter()
                        .map(|p| (p.stream.stream_id(), p.stream.uploaded_offset()))
                        .collect();
                    let wal_for_purge = Arc::clone(uploader_state.wal());
                    let purge_metrics = Arc::clone(&uploader_metrics);
                    in_flight.spawn_blocking(move || {
                        match wal_for_purge.purge_uploaded_segments(&uploaded_offsets) {
                            Ok(purged) if purged > 0 => {
                                purge_metrics.record_wal_segments_purged(purged as u64);
                                info!(
                                    "Purged {} obsolete uploaded WAL segment(s) from disk",
                                    purged
                                );
                            }
                            Ok(_) => {}
                            Err(e) => warn!("Failed to purge uploaded WAL segments: {}", e),
                        }
                    });
                }
            }
            // Wait for all in-flight upload/purge tasks to drain cleanly before shutdown proceeds (NEW-M4).
            while in_flight.join_next().await.is_some() {}
        }));

        // Background S3 Compactor: merges small S3 objects into target-sized compacted objects
        let compact_interval_secs = std::env::var("OXIDEMQ_S3_COMPACT_INTERVAL_SECS")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(30)
            .max(1);
        let compact_target_bytes = std::env::var("OXIDEMQ_S3_COMPACT_TARGET_BYTES")
            .ok()
            .and_then(|v| v.parse::<usize>().ok())
            .unwrap_or(32 * 1024 * 1024);
        let compactor = Arc::new(StreamCompactor::new(
            Arc::clone(&storage),
            compact_target_bytes,
        ));
        let compactor_state = Arc::clone(&cluster_state);
        let compactor_metrics = Arc::clone(&metrics);
        let compactor_cc = cluster_coord.clone();
        let mut compactor_shutdown = shutdown_rx.clone();
        info!(
            "Spawning background S3Stream compactor (interval={}s, target_bytes={})",
            compact_interval_secs, compact_target_bytes
        );
        bg_handles.push(tokio::spawn(async move {
            let mut ticker = tokio::time::interval(Duration::from_secs(compact_interval_secs));
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            ticker.tick().await; // skip immediate tick at t=0
            loop {
                tokio::select! {
                    _ = compactor_shutdown.changed() => {
                        if *compactor_shutdown.borrow() {
                            break;
                        }
                    }
                    _ = ticker.tick() => {}
                }
                if let Some(ref cc) = compactor_cc {
                    if !cc.is_local_lease_valid() {
                        continue;
                    }
                }
                let partitions = compactor_state.owned_partitions();
                for part in partitions {
                    if part.stream.s3_object_count() < 2 {
                        continue;
                    }
                    let comp = Arc::clone(&compactor);
                    let stream = Arc::clone(&part.stream);
                    let c_metrics = Arc::clone(&compactor_metrics);
                    let c_cc = compactor_cc.clone();
                    let c_state = Arc::clone(&compactor_state);
                    let topic_name = part.topic_partition.topic.clone();
                    let part_idx = part.topic_partition.partition;
                    let _ = tokio::task::spawn_blocking(move || {
                        if let Some(ref cc) = c_cc {
                            if !cc.is_local_lease_valid()
                                || !c_state.is_partition_leader(&topic_name, part_idx)
                            {
                                return;
                            }
                        }
                        match comp.compact_stream(&stream) {
                            Ok(Some(_)) => {
                                c_metrics.record_s3_compaction();
                            }
                            Ok(None) => {}
                            Err(e) => warn!(
                                "S3Stream compaction failed for stream {}: {}",
                                stream.stream_id(),
                                e
                            ),
                        }
                    })
                    .await;
                }
            }
        }));

        // Background S3 Retention Reaper: enforces per-topic and broker-default retention.ms / retention.bytes
        let retention_interval_secs = std::env::var("OXIDEMQ_RETENTION_CHECK_INTERVAL_SECS")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(15)
            .max(1);
        let default_retention_ms = std::env::var("OXIDEMQ_RETENTION_MS")
            .ok()
            .and_then(|v| v.parse::<i64>().ok())
            .filter(|&v| v > 0);
        let default_retention_bytes = std::env::var("OXIDEMQ_RETENTION_BYTES")
            .ok()
            .and_then(|v| v.parse::<i64>().ok())
            .filter(|&v| v > 0);
        let retention_state = Arc::clone(&cluster_state);
        let retention_metrics = Arc::clone(&metrics);
        let retention_cc = cluster_coord.clone();
        let mut retention_shutdown = shutdown_rx.clone();
        info!(
            "Spawning background S3Stream retention reaper (interval={}s, default_ms={:?}, default_bytes={:?})",
            retention_interval_secs, default_retention_ms, default_retention_bytes
        );
        bg_handles.push(tokio::spawn(async move {
            let mut ticker = tokio::time::interval(Duration::from_secs(retention_interval_secs));
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            ticker.tick().await; // skip immediate tick at t=0
            loop {
                tokio::select! {
                    _ = retention_shutdown.changed() => {
                        if *retention_shutdown.borrow() {
                            break;
                        }
                    }
                    _ = ticker.tick() => {}
                }
                if let Some(ref cc) = retention_cc {
                    if !cc.is_local_lease_valid() {
                        continue;
                    }
                }
                let partitions = retention_state.owned_partitions();
                let mut any_trimmed = false;
                for part in partitions {
                    let (ret_ms, ret_bytes) = retention_state.topic_retention(
                        &part.topic_partition.topic,
                        default_retention_ms,
                        default_retention_bytes,
                    );
                    if ret_ms.is_none() && ret_bytes.is_none() {
                        continue;
                    }
                    let stream = Arc::clone(&part.stream);
                    let r_metrics = Arc::clone(&retention_metrics);
                    let r_cc = retention_cc.clone();
                    let r_state = Arc::clone(&retention_state);
                    let topic_name = part.topic_partition.topic.clone();
                    let part_idx = part.topic_partition.partition;
                    let tp_label = format!("{}-{}", topic_name, part_idx);
                    let trimmed = tokio::task::spawn_blocking(move || {
                        if let Some(ref cc) = r_cc {
                            if !cc.is_local_lease_valid()
                                || !r_state.is_partition_leader(&topic_name, part_idx)
                            {
                                return false;
                            }
                        }
                        match stream.enforce_retention(ret_ms, ret_bytes) {
                            Ok((objs, bytes)) if objs > 0 => {
                                r_metrics.record_s3_retention_expired(objs as u64, bytes);
                                info!(
                                    "Retention GC expired {} S3 object(s) ({} bytes) for {} (new log_start_offset={})",
                                    objs,
                                    bytes,
                                    tp_label,
                                    stream.start_offset()
                                );
                                true
                            }
                            Ok(_) => false,
                            Err(e) => {
                                warn!("S3 retention enforcement failed for {}: {}", tp_label, e);
                                false
                            }
                        }
                    })
                    .await
                    .unwrap_or(false);
                    if trimmed {
                        any_trimmed = true;
                    }
                }
                if any_trimmed {
                    retention_state.bump_metadata_version();
                }
            }
        }));
    }

    // Periodic single-node metadata checkpointing (in multi-broker mode, S3-CAS topology is authoritative)
    if cluster_coord.is_none() && (metadata_path.is_some() || s3_uploader_enabled) {
        let ckpt_cluster = Arc::clone(&cluster_state);
        let ckpt_coord = Arc::clone(&coordinator);
        let ckpt_path = metadata_path.clone();
        let ckpt_s3 = if s3_uploader_enabled {
            Some(Arc::clone(&storage))
        } else {
            None
        };
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(Duration::from_secs(5));
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            let mut last_cluster_version = ckpt_cluster.metadata_version();
            let mut last_coord_version = ckpt_coord.version();
            loop {
                ticker.tick().await;
                let cur_cluster_version = ckpt_cluster.metadata_version();
                let cur_coord_version = ckpt_coord.version();
                if cur_cluster_version == last_cluster_version
                    && cur_coord_version == last_coord_version
                {
                    continue;
                }
                last_cluster_version = cur_cluster_version;
                last_coord_version = cur_coord_version;
                let snap = ClusterStateSnapshot::capture(&ckpt_cluster, &ckpt_coord);
                let path = ckpt_path.clone();
                let s3 = ckpt_s3.clone();
                let _ = tokio::task::spawn_blocking(move || {
                    if let Err(e) = snap.persist(path.as_deref(), s3.as_deref()) {
                        warn!("Metadata checkpoint failed: {}", e);
                    }
                })
                .await;
            }
        });
    }

    let chaos = Arc::new(ChaosEngine::new());
    let schema_registry = Arc::new(SchemaRegistry::new());

    let mut mechanisms = Vec::new();
    for m in sasl_mechanisms.split(',') {
        if let Some(mech) = SaslMechanism::from_str_case_insensitive(m) {
            mechanisms.push(mech);
        }
    }
    if mechanisms.is_empty() {
        mechanisms.push(SaslMechanism::Plain);
        mechanisms.push(SaslMechanism::ScramSha256);
    }
    let authenticator = Arc::new(SaslAuthenticator::new(mechanisms, require_sasl));
    if enable_sasl || require_sasl || !sasl_users.is_empty() {
        authenticator.load_user_list(&sasl_users);
        info!(
            "SASL Authentication active: mechanisms={:?}, require_sasl={}",
            authenticator.enabled_mechanism_names(),
            require_sasl
        );
    }

    let mut super_user_set = std::collections::HashSet::new();
    for u in super_users.split(',') {
        let trimmed = u.trim();
        if !trimmed.is_empty() {
            super_user_set.insert(trimmed.to_string());
        }
    }
    if super_user_set.is_empty() {
        super_user_set.insert("User:admin".to_string());
    }

    let authorizer = Arc::new(AclAuthorizer::new(
        enable_acls,
        super_user_set,
        allow_everyone_if_no_acl_found,
    ));
    if enable_acls {
        info!(
            "Kafka ACL Authorization active: super_users={:?}, allow_everyone_if_no_acl_found={}",
            super_users, allow_everyone_if_no_acl_found
        );
    }

    let mut engine_builder =
        BrokerEngine::new(Arc::clone(&cluster_state), Arc::clone(&coordinator))
            .with_txn_coordinator(txn_coordinator)
            .with_chaos(Arc::clone(&chaos))
            .with_metrics(Arc::clone(&metrics))
            .with_schema_registry(Arc::clone(&schema_registry))
            .with_authenticator(authenticator)
            .with_authorizer(authorizer)
            .with_schema_validation(enable_schema_validation)
            .with_sync_s3_on_acks_all(sync_s3_on_acks_all);
    if let Some(ref cc) = cluster_coord {
        engine_builder = engine_builder.with_cluster_coordinator(Arc::clone(cc));
    }
    let broker_engine = Arc::new(engine_builder);

    // 2. Start Kafka TCP Listener
    let kafka_addr: SocketAddr = format!("{}:{}", host, kafka_port).parse()?;
    let kafka_listener = TcpListener::bind(kafka_addr).await?;
    info!("Kafka Wire Protocol TCP listener ready on {}", kafka_addr);

    let engine_for_tcp = Arc::clone(&broker_engine);
    let mut tcp_shutdown = shutdown_rx.clone();
    bg_handles.push(tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = tcp_shutdown.changed() => {
                    if *tcp_shutdown.borrow() {
                        break;
                    }
                }
                accepted = kafka_listener.accept() => {
                    match accepted {
                        Ok((stream, peer_addr)) => {
                            if let Err(e) = stream.set_nodelay(true) {
                                warn!("Failed to set TCP_NODELAY for {}: {}", peer_addr, e);
                            }
                            let engine = Arc::clone(&engine_for_tcp);
                            tokio::spawn(async move {
                                if let Err(e) = engine.process_connection(stream).await {
                                    error!("Connection error from {}: {}", peer_addr, e);
                                }
                            });
                        }
                        Err(e) => {
                            error!("Kafka TCP accept error: {}", e);
                            break;
                        }
                    }
                }
            }
        }
    }));

    // 2b. Start Kafka TLS/SSL Listener (Encrypted Wire-Protocol)
    if enable_ssl {
        let tls_config = TlsConfig {
            cert_path: tls_cert,
            key_path: tls_key,
            auto_generate: true,
        };
        match create_tls_acceptor(&tls_config) {
            Ok(acceptor) => {
                let ssl_addr: SocketAddr = format!("{}:{}", host, ssl_port).parse()?;
                match TcpListener::bind(ssl_addr).await {
                    Ok(ssl_listener) => {
                        info!("Kafka Wire Protocol TLS/SSL listener ready on {}", ssl_addr);
                        let engine_for_ssl = Arc::clone(&broker_engine);
                        let mut ssl_shutdown = shutdown_rx.clone();
                        bg_handles.push(tokio::spawn(async move {
                            loop {
                                tokio::select! {
                                    _ = ssl_shutdown.changed() => {
                                        if *ssl_shutdown.borrow() {
                                            break;
                                        }
                                    }
                                    accepted = ssl_listener.accept() => {
                                        match accepted {
                                            Ok((stream, peer_addr)) => {
                                                if let Err(e) = stream.set_nodelay(true) {
                                                    warn!(
                                                        "Failed to set TCP_NODELAY for TLS peer {}: {}",
                                                        peer_addr, e
                                                    );
                                                }
                                                let engine = Arc::clone(&engine_for_ssl);
                                                let acceptor = acceptor.clone();
                                                tokio::spawn(async move {
                                                    match acceptor.accept(stream).await {
                                                        Ok(tls_stream) => {
                                                            if let Err(e) =
                                                                engine.process_connection(tls_stream).await
                                                            {
                                                                error!(
                                                                    "TLS connection error from {}: {}",
                                                                    peer_addr, e
                                                                );
                                                            }
                                                        }
                                                        Err(e) => {
                                                            error!(
                                                                "TLS handshake error from {}: {}",
                                                                peer_addr, e
                                                            );
                                                        }
                                                    }
                                                });
                                            }
                                            Err(e) => {
                                                error!("Kafka SSL TCP accept error: {}", e);
                                                break;
                                            }
                                        }
                                    }
                                }
                            }
                        }));
                    }
                    Err(e) => {
                        error!("Failed to bind Kafka SSL listener on {}: {}", ssl_addr, e);
                    }
                }
            }
            Err(e) => {
                error!("Failed to initialize TLS acceptor: {}", e);
            }
        }
    }

    // 2c. Start Confluent Schema Registry HTTP Listener (Port 8081)
    if enable_schema_registry {
        let schema_router = create_schema_registry_router(Arc::clone(&schema_registry));
        let schema_addr: SocketAddr = format!("{}:{}", host, schema_registry_port).parse()?;
        match TcpListener::bind(schema_addr).await {
            Ok(schema_listener) => {
                info!(
                    "Confluent-compatible Schema Registry v1 ready on http://{}",
                    schema_addr
                );
                tokio::spawn(async move {
                    if let Err(e) = axum::serve(schema_listener, schema_router).await {
                        error!("Schema Registry server error: {}", e);
                    }
                });
            }
            Err(e) => {
                error!(
                    "Failed to bind Schema Registry listener on {}: {}",
                    schema_addr, e
                );
            }
        }
    }

    // 3. Start Axum Admin & Web Console Server
    let admin_state = AppState {
        cluster_state: Arc::clone(&cluster_state),
        coordinator: Arc::clone(&coordinator),
        chaos,
        metrics: Arc::clone(&metrics),
        cluster_coord: cluster_coord.clone(),
        start_time,
    };
    let mut app = create_admin_router(admin_state);
    if enable_schema_registry {
        app = app.merge(create_schema_registry_routes(Arc::clone(&schema_registry)));
    }
    let admin_addr: SocketAddr = format!("{}:{}", host, admin_port).parse()?;
    let admin_listener = TcpListener::bind(admin_addr).await?;
    info!(
        "Admin API & Dark-Mode Web Console ready on http://{}",
        admin_addr
    );

    tokio::select! {
        res = axum::serve(admin_listener, app) => {
            if let Err(e) = res {
                error!("Admin server error: {}", e);
            }
        }
        _ = wait_for_shutdown_signal() => {
            info!("Shutdown signal received. Shutting down gracefully...");
        }
    }

    // Ordered graceful shutdown (C8):
    // 1. Signal all acceptors & background loops to exit, and mark cluster coordinator shutting_down
    //    so in-flight heartbeats cannot re-register this node after deregistration.
    if let Some(ref cc) = cluster_coord {
        cc.begin_shutdown();
    }
    let _ = shutdown_tx.send(true);
    let _ = tokio::time::timeout(Duration::from_secs(5), async {
        for handle in bg_handles {
            let _ = handle.await;
        }
    })
    .await;

    // 2. Final durable WAL flush & cluster deregistration / metadata checkpoint
    let _ = wal.flush();
    if let Some(cc) = cluster_coord {
        let cs = Arc::clone(&cluster_state);
        let _ = tokio::task::spawn_blocking(move || {
            if let Err(e) = cc.deregister_gracefully(&cs) {
                warn!("Graceful cluster deregistration failed on shutdown: {}", e);
            }
        })
        .await;
    } else if metadata_path.is_some() || s3_uploader_enabled {
        let snap = ClusterStateSnapshot::capture(&cluster_state, &coordinator);
        let final_path = metadata_path;
        let final_s3 = if s3_uploader_enabled {
            Some(storage)
        } else {
            None
        };
        let _ = tokio::task::spawn_blocking(move || {
            if let Err(e) = snap.persist(final_path.as_deref(), final_s3.as_deref()) {
                warn!("Final metadata checkpoint failed on shutdown: {}", e);
            }
        })
        .await;
    }

    if let Some(guard) = otlp_metrics_guard {
        guard.shutdown().await;
    }

    Ok(())
}

async fn wait_for_shutdown_signal() {
    #[cfg(unix)]
    {
        let mut sigterm = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("failed to install SIGTERM handler");
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = sigterm.recv() => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

async fn http_get(addr: &str, path: &str) -> Result<String, Box<dyn std::error::Error>> {
    let mut stream = TcpStream::connect(addr).await?;
    let req = format!(
        "GET {} HTTP/1.1\r\nHost: {}\r\nConnection: close\r\n\r\n",
        path, addr
    );
    stream.write_all(req.as_bytes()).await?;

    let mut resp = String::new();
    stream.read_to_string(&mut resp).await?;

    // Extract body after \r\n\r\n
    if let Some(pos) = resp.find("\r\n\r\n") {
        Ok(resp[pos + 4..].to_string())
    } else {
        Ok(resp)
    }
}

async fn http_post(
    addr: &str,
    path: &str,
    json_body: &str,
) -> Result<String, Box<dyn std::error::Error>> {
    let mut stream = TcpStream::connect(addr).await?;
    let req = format!(
        "POST {} HTTP/1.1\r\nHost: {}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
        path,
        addr,
        json_body.len(),
        json_body
    );
    stream.write_all(req.as_bytes()).await?;

    let mut resp = String::new();
    stream.read_to_string(&mut resp).await?;

    if let Some(pos) = resp.find("\r\n\r\n") {
        Ok(resp[pos + 4..].to_string())
    } else {
        Ok(resp)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_cli_parsing() {
        let cli_default = Cli::try_parse_from(["oxidemq"]).unwrap();
        assert_eq!(cli_default.kafka_port, 9092);
        assert_eq!(cli_default.ssl_port, 9093);
        assert!(cli_default.enable_ssl);
        assert_eq!(cli_default.admin_port, 8082);
        assert_eq!(cli_default.schema_registry_port, 8081);
        assert!(cli_default.enable_schema_registry);
        assert!(!cli_default.enable_schema_validation);
        assert!(cli_default.command.is_none());

        let cli_start = Cli::try_parse_from([
            "oxidemq",
            "start",
            "--kafka-port",
            "9095",
            "--ssl-port",
            "9097",
            "--enable-ssl",
            "false",
            "--admin-port",
            "9096",
            "--schema-registry-port",
            "8085",
            "--enable-schema-registry",
            "false",
            "--enable-schema-validation",
            "true",
            "--host",
            "127.0.0.1",
            "--otlp-endpoint",
            "http://127.0.0.1:3100/otlp",
            "--otlp-metrics-endpoint",
            "http://127.0.0.1:4318",
            "--otlp-metrics-interval-secs",
            "5",
            "--otlp-service-name",
            "oxidemq-bench",
        ])
        .unwrap();
        match cli_start.command {
            Some(Commands::Start {
                kafka_port,
                ssl_port,
                enable_ssl,
                admin_port,
                schema_registry_port,
                enable_schema_registry,
                enable_schema_validation,
                host,
                otlp_endpoint,
                otlp_metrics_endpoint,
                otlp_metrics_interval_secs,
                otlp_service_name,
                ..
            }) => {
                assert_eq!(kafka_port, 9095);
                assert_eq!(ssl_port, 9097);
                assert!(!enable_ssl);
                assert_eq!(admin_port, 9096);
                assert_eq!(schema_registry_port, 8085);
                assert!(!enable_schema_registry);
                assert!(enable_schema_validation);
                assert_eq!(host, "127.0.0.1");
                assert_eq!(otlp_endpoint.as_deref(), Some("http://127.0.0.1:3100/otlp"));
                assert_eq!(
                    otlp_metrics_endpoint.as_deref(),
                    Some("http://127.0.0.1:4318")
                );
                assert_eq!(otlp_metrics_interval_secs, 5);
                assert_eq!(otlp_service_name, "oxidemq-bench");
            }
            _ => panic!("Expected Start command"),
        }

        let cli_status =
            Cli::try_parse_from(["oxidemq", "status", "--addr", "10.0.0.1:8082"]).unwrap();
        match cli_status.command {
            Some(Commands::Status { addr }) => {
                assert_eq!(addr, "10.0.0.1:8082");
            }
            _ => panic!("Expected Status command"),
        }

        let cli_dump = Cli::try_parse_from(["oxidemq", "dump-state"]).unwrap();
        match cli_dump.command {
            Some(Commands::DumpState { addr }) => {
                assert_eq!(addr, "127.0.0.1:8082");
            }
            _ => panic!("Expected DumpState command"),
        }

        let cli_chaos = Cli::try_parse_from([
            "oxidemq",
            "chaos",
            "--target",
            "produce",
            "--latency-ms",
            "25",
            "--error-prob",
            "0.5",
        ])
        .unwrap();
        match cli_chaos.command {
            Some(Commands::Chaos {
                target,
                latency_ms,
                error_prob,
                ..
            }) => {
                assert_eq!(target, "produce");
                assert_eq!(latency_ms, 25);
                assert!((error_prob - 0.5).abs() < f64::EPSILON);
            }
            _ => panic!("Expected Chaos command"),
        }
    }

    #[tokio::test]
    async fn test_http_get_and_post() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        tokio::spawn(async move {
            for _ in 0..2 {
                if let Ok((mut socket, _)) = listener.accept().await {
                    let mut buf = [0u8; 1024];
                    let n = socket.read(&mut buf).await.unwrap();
                    let req_str = String::from_utf8_lossy(&buf[..n]);
                    let resp = if req_str.starts_with("GET") {
                        "HTTP/1.1 200 OK\r\nContent-Length: 13\r\n\r\n{\"status\":\"ok\"}"
                    } else {
                        "HTTP/1.1 200 OK\r\nContent-Length: 15\r\n\r\n{\"status\":\"done\"}"
                    };
                    socket.write_all(resp.as_bytes()).await.unwrap();
                }
            }
        });

        let get_resp = http_get(&addr.to_string(), "/_oxidemq/status")
            .await
            .unwrap();
        assert_eq!(get_resp, "{\"status\":\"ok\"}");

        let post_resp = http_post(&addr.to_string(), "/_oxidemq/chaos/rules", "{}")
            .await
            .unwrap();
        assert_eq!(post_resp, "{\"status\":\"done\"}");
    }

    #[tokio::test]
    async fn test_run_cli_commands() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        tokio::spawn(async move {
            loop {
                if let Ok((mut socket, _)) = listener.accept().await {
                    let mut buf = [0u8; 1024];
                    let _ = socket.read(&mut buf).await;
                    let resp = "HTTP/1.1 200 OK\r\nContent-Length: 13\r\n\r\n{\"status\":\"ok\"}";
                    let _ = socket.write_all(resp.as_bytes()).await;
                }
            }
        });

        let cli_status = Cli {
            command: Some(Commands::Status {
                addr: addr.to_string(),
            }),
            kafka_port: 9092,
            ssl_port: 9093,
            enable_ssl: false,
            tls_cert: None,
            tls_key: None,
            admin_port: 8082,
            schema_registry_port: 8081,
            enable_schema_registry: false,
            enable_schema_validation: false,
            enable_sasl: false,
            require_sasl: false,
            sasl_mechanisms: "PLAIN,SCRAM-SHA-256".into(),
            sasl_users: "admin=admin-secret".into(),
            enable_acls: false,
            super_users: "User:admin".into(),
            allow_everyone_if_no_acl_found: false,
            host: "127.0.0.1".into(),
            otlp_endpoint: None,
            otlp_metrics_endpoint: None,
            otlp_metrics_interval_secs: 10,
            otlp_service_name: "oxidemq".into(),
        };
        assert!(run_cli_command(cli_status).await.is_ok());

        let cli_dump = Cli {
            command: Some(Commands::DumpState {
                addr: addr.to_string(),
            }),
            kafka_port: 9092,
            ssl_port: 9093,
            enable_ssl: false,
            tls_cert: None,
            tls_key: None,
            admin_port: 8082,
            schema_registry_port: 8081,
            enable_schema_registry: false,
            enable_schema_validation: false,
            enable_sasl: false,
            require_sasl: false,
            sasl_mechanisms: "PLAIN,SCRAM-SHA-256".into(),
            sasl_users: "admin=admin-secret".into(),
            enable_acls: false,
            super_users: "User:admin".into(),
            allow_everyone_if_no_acl_found: false,
            host: "127.0.0.1".into(),
            otlp_endpoint: None,
            otlp_metrics_endpoint: None,
            otlp_metrics_interval_secs: 10,
            otlp_service_name: "oxidemq".into(),
        };
        assert!(run_cli_command(cli_dump).await.is_ok());

        for target in ["produce", "fetch", "wal", "s3", "invalid"] {
            let cli_chaos = Cli {
                command: Some(Commands::Chaos {
                    addr: addr.to_string(),
                    target: target.into(),
                    latency_ms: 10,
                    error_prob: 0.1,
                }),
                kafka_port: 9092,
                ssl_port: 9093,
                enable_ssl: false,
                tls_cert: None,
                tls_key: None,
                admin_port: 8082,
                schema_registry_port: 8081,
                enable_schema_registry: false,
                enable_schema_validation: false,
                enable_sasl: false,
                require_sasl: false,
                sasl_mechanisms: "PLAIN,SCRAM-SHA-256".into(),
                sasl_users: "admin=admin-secret".into(),
                enable_acls: false,
                super_users: "User:admin".into(),
                allow_everyone_if_no_acl_found: false,
                host: "127.0.0.1".into(),
                otlp_endpoint: None,
                otlp_metrics_endpoint: None,
                otlp_metrics_interval_secs: 10,
                otlp_service_name: "oxidemq".into(),
            };
            assert!(run_cli_command(cli_chaos).await.is_ok());
        }
    }
}
