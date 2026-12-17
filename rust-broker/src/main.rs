use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use clap::Parser;
use tracing::info;

// The produce/fetch hot paths allocate many small, short-lived buffers per message (record keys/values, response
// frames); mimalloc measurably outperforms the system allocator for that pattern under concurrency.
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

mod config;
mod cpu;
mod log;
mod metrics;
mod net;
mod grpc;
mod iceberg;
mod txn;
mod share;
pub mod topology;
pub mod kafka;
pub mod storage;
pub mod shard;

use config::BrokerConfig;

#[derive(Parser, Debug)]
#[command(author, version, about = "AeroMQ High-Performance Rust Broker")]
struct Args {
    /// Path to a TOML config file. Built-in defaults are used when omitted;
    /// any explicit CLI flag below overrides the corresponding config value.
    #[arg(long)]
    config: Option<PathBuf>,

    /// Unique Broker ID
    #[arg(long)]
    id: Option<u32>,

    /// Bind IP Address
    #[arg(long)]
    host: Option<String>,

    /// TCP port for high-throughput client data operations
    #[arg(long)]
    data_port: Option<i32>,

    /// TCP port for Kafka wire protocol compatibility
    #[arg(long)]
    kafka_port: Option<i32>,

    /// HTTP port for Prometheus /metrics, /healthz, and /readyz (0 disables)
    #[arg(long)]
    metrics_port: Option<u16>,

    /// gRPC Endpoint of the Go Control Plane
    #[arg(long)]
    controller: Option<String>,

    /// Path to store physical partition log files
    #[arg(long)]
    storage_dir: Option<PathBuf>,

    /// Number of shard threads for thread-per-core mode.
    #[arg(long)]
    shard_threads: Option<usize>,

    /// Rack / availability zone of this broker (broker.rack)
    #[arg(long)]
    rack: Option<String>,

    /// Tiered Storage Provider: s3, gcs, azure, local, disabled
    #[arg(long)]
    tiered_storage_provider: Option<String>,

    /// AWS S3 / MinIO bucket for tiered storage
    #[arg(long)]
    s3_bucket: Option<String>,

    /// Custom S3 endpoint URL (for MinIO, LocalStack, Ceph)
    #[arg(long)]
    s3_endpoint: Option<String>,

    /// AWS region for S3 tiered storage
    #[arg(long)]
    s3_region: Option<String>,

    /// Local directory path for tiered storage
    #[arg(long)]
    tiered_storage_dir: Option<PathBuf>,
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Initialize logging with RUST_LOG env filter (defaulting to info).
    let env_filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info"));
    tracing_subscriber::fmt()
        .with_env_filter(env_filter)
        .init();

    let args = Args::parse();

    // Load config file (or defaults), then apply explicit CLI overrides.
    let mut cfg = BrokerConfig::load(args.config.as_deref())?;
    if let Some(id) = args.id {
        cfg.id = id;
    }
    if let Some(host) = args.host {
        cfg.host = host;
    }
    if let Some(data_port) = args.data_port {
        cfg.data_port = data_port;
    }
    if let Some(kafka_port) = args.kafka_port {
        cfg.kafka_port = kafka_port;
    }
    if let Some(metrics_port) = args.metrics_port {
        cfg.metrics_port = metrics_port;
    }
    if let Some(controller) = args.controller {
        cfg.controller = controller;
    }
    if args.rack.is_some() {
        cfg.rack = args.rack;
    }
    if args.storage_dir.is_some() {
        cfg.storage_dir = args.storage_dir;
    }
    if let Some(t) = args.shard_threads {
        cfg.shard_threads = t;
    }
    if let Some(ref p) = args.tiered_storage_provider {
        if let Ok(ptype) = p.parse::<storage::ProviderType>() {
            cfg.tiered_storage.provider = ptype;
            cfg.tiered_storage.enabled = ptype != storage::ProviderType::Disabled;
        }
    }
    if let Some(b) = args.s3_bucket {
        cfg.tiered_storage.s3.bucket = b;
    }
    if let Some(ep) = args.s3_endpoint {
        cfg.tiered_storage.s3.endpoint_url = Some(ep);
    }
    if let Some(r) = args.s3_region {
        cfg.tiered_storage.s3.region = Some(r);
    }
    if let Some(d) = args.tiered_storage_dir {
        cfg.tiered_storage.local.root_path = d;
    }

    let storage_dir = cfg.resolved_storage_dir();

    info!("[AeroMQ Broker] Initializing Storage Broker {}...", cfg.id);
    info!("[AeroMQ Broker] Commit Log Storage: {:?}", storage_dir);
    info!(
        "[AeroMQ Broker] data_port={}, kafka_port={}, metrics_port={}, max_segment_size={} bytes, data-plane TLS={}, auth={}",
        cfg.data_port,
        cfg.kafka_port,
        cfg.metrics_port,
        cfg.storage.max_segment_size,
        cfg.tls.enabled,
        cfg.auth.token.is_some()
    );

    // Build the Tokio runtime. Worker placement uses the CPUs this process is actually allowed to run on (which honours
    // cgroup cpusets), never `thread_number % cpu_count`; only the core workers are pinned, and blocking-pool threads get
    // the full allowed set back (they would otherwise inherit the single-CPU mask of the worker that spawned them).
    let allowed_cpus = Arc::new(cpu::allowed_cpus());
    let n_workers = if cfg.shard_threads > 0 { cfg.shard_threads } else { allowed_cpus.len() }.max(1);
    let pin_order = Arc::new(cpu::spread_order(&allowed_cpus, cpu::sysfs_siblings));
    let pin_threads = cfg.pin_threads;
    info!(
        "[AeroMQ Broker] Request runtime: {} worker threads on allowed CPUs {:?} (pinning {})",
        n_workers, allowed_cpus, if pin_threads { "on" } else { "off" }
    );
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .worker_threads(n_workers)
        .on_thread_start(move || {
            static THREAD_COUNTER: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
            let tid = THREAD_COUNTER.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if tid < n_workers {
                // Tokio launches its core workers when the runtime is built, so the first `n_workers` threads are them.
                if pin_threads {
                    let cpu = pin_order[tid % pin_order.len()];
                    match cpu::pin_current_thread(cpu) {
                        Ok(()) => tracing::info!("[AeroMQ Broker] Pinned worker thread {} to CPU {}", tid, cpu),
                        Err(e) => tracing::warn!("[AeroMQ Broker] Failed to pin worker thread {} to CPU {}: {}", tid, cpu, e),
                    }
                }
            } else {
                let _ = cpu::set_current_thread_affinity(&allowed_cpus);
            }
        })
        .build()?;

    // Data-plane settings: default compression.type and local client quotas.
    match kafka::compression::CompressionType::parse(&cfg.compression_type) {
        Some(t) => kafka::compression::registry().set_default(t),
        None => tracing::warn!("[AeroMQ Broker] Unknown compression_type '{}', using 'producer'", cfg.compression_type),
    }
    kafka::quota::manager().set_entries(cfg.quotas.clone());

    let cfg = Arc::new(cfg);

    runtime.block_on(async move {
        // Initialize Tiered Storage Provider via Factory
        let tiered_provider = storage::StorageProviderFactory::create(&cfg.tiered_storage)
            .unwrap_or_else(|e| {
                tracing::warn!("[AeroMQ Broker] Failed to initialize tiered storage provider: {}, falling back to NullStorageProvider", e);
                Arc::new(storage::NullStorageProvider::new())
            });

        // Initialize channel and offloader pipeline
        let (offload_tx, offload_rx) = tokio::sync::mpsc::channel(1024);
        if cfg.tiered_storage.enabled {
            let offloader = storage::TieredStorageOffloader::new(tiered_provider.clone(), offload_rx);
            offloader.spawn();
            info!(
                "[AeroMQ Broker] Tiered Storage enabled with provider '{}'",
                tiered_provider.provider_name()
            );
        }

        log::fd_pool::FdPool::global().set_capacity(cfg.storage.max_open_segment_files);
        log::manager::set_idle_evict_secs(cfg.storage.partition_idle_secs);
        let mut log_manager_builder = log::LogManager::new(storage_dir, cfg.id)
            .with_limits(
                cfg.storage.max_segment_size,
                cfg.storage.max_retention_size,
                cfg.max_retention_age(),
            )
            .with_compaction(
                cfg.storage.compaction_enabled,
                cfg.storage.dirty_ratio_threshold,
                std::time::Duration::from_secs(cfg.storage.tombstone_retention_secs),
            )
            .with_writeback(cfg.storage.writeback_bytes, cfg.storage.drop_cache_after_writeback);

        if cfg.tiered_storage.enabled {
            log_manager_builder = log_manager_builder.with_tiered_storage(tiered_provider.clone(), offload_tx);
        }

        let log_manager = Arc::new(log_manager_builder);

        // Spawn lightweight HTTP observability server (/metrics, /healthz, /readyz) if enabled.
        if cfg.metrics_port > 0 {
            let metrics_bind_addr: SocketAddr = format!("{}:{}", cfg.host, cfg.metrics_port)
                .parse()
                .unwrap_or_else(|_| format!("0.0.0.0:{}", cfg.metrics_port).parse().unwrap());
            let obs_log_manager = log_manager.clone();
            tokio::spawn(async move {
                match metrics::ObservabilityServer::bind(
                    metrics_bind_addr,
                    obs_log_manager,
                    metrics::global().clone(),
                    log::fd_pool::FdPool::global().clone(),
                )
                .await
                {
                    Ok(obs_server) => {
                        if let Err(e) = obs_server.run().await {
                            tracing::error!("[AeroMQ Broker] Observability server error: {:?}", e);
                        }
                    }
                    Err(e) => {
                        tracing::error!(
                            "[AeroMQ Broker] Failed to bind observability server on {}: {:?}",
                            metrics_bind_addr,
                            e
                        );
                    }
                }
            });
        }

        // Note: the shard engine (`shard` module: thread-per-core actors that own their own PartitionLog instances) is not
        // started here. Neither wire server ever routed requests through it, so its threads only sat idle (pinned).
        // Requests are served by the runtime's worker threads against `log_manager`'s per-partition locks.

        // Spawn background log compaction cleaner loop (runs every 30 seconds)
        if cfg.storage.compaction_enabled {
            log_manager.clone().spawn_cleaner_loop(std::time::Duration::from_secs(30));
            info!(
                "[AeroMQ Broker] Background Log Compaction cleaner loop spawned (interval=30s, threshold={})",
                cfg.storage.dirty_ratio_threshold
            );
        }

        // Iceberg topics: tail iceberg-enabled topics into a warehouse
        #[cfg(feature = "iceberg")]
        if cfg.iceberg.enabled {
            let wh_uri = cfg.iceberg.warehouse.clone();
            let wh = if let Some(rest) = wh_uri.strip_prefix("s3://") {
                let (bucket, prefix) = rest.split_once('/').unwrap_or((rest, ""));
                let mut s3 = cfg.tiered_storage.s3.clone();
                s3.bucket = bucket.to_string();
                s3.prefix = None;
                match storage::S3StorageProvider::new(&s3) {
                    Ok(p) => Some(iceberg::table::Warehouse::Remote {
                        provider: Arc::new(p),
                        bucket: bucket.to_string(),
                        prefix: prefix.trim_matches('/').to_string(),
                    }),
                    Err(e) => {
                        tracing::error!("[AeroStream Iceberg] S3 warehouse init failed: {}", e);
                        None
                    }
                }
            } else {
                Some(iceberg::table::Warehouse::local(&wh_uri))
            };
            if let Some(wh) = wh {
                let mgr = iceberg::IcebergManager::new(cfg.iceberg.clone(), Arc::new(wh), log_manager.clone());
                mgr.spawn();
                info!("[AeroStream Iceberg] enabled: warehouse={} topics={}", wh_uri, cfg.iceberg.topics.len());
            }
        }

        // Spawn client registration & control plane heartbeat worker
        let grpc_log_manager = log_manager.clone();
        let grpc_cfg = cfg.clone();
        tokio::spawn(async move {
            grpc::run_control_plane_loop(grpc_cfg, grpc_log_manager).await;
        });

        // Spawn Kafka Wire Protocol TCP listener (bind 0.0.0.0 if host is a hostname/FQDN)
        let kafka_bind_addr: SocketAddr = format!("{}:{}", cfg.host, cfg.kafka_port)
            .parse()
            .unwrap_or_else(|_| format!("0.0.0.0:{}", cfg.kafka_port).parse().unwrap());
        // Kafka admin/group-coordinator state + controller topology refresh loop.
        kafka::admin::init(&cfg, &log_manager);
        let kafka_server = net::KafkaServer::new(kafka_bind_addr, log_manager.clone(), cfg.clone());
        tokio::spawn(async move {
            if let Err(e) = kafka_server.run().await {
                tracing::error!("[AeroMQ Broker] Kafka server error: {:?}", e);
            }
        });

        // Run TCP Data Plane server (bind 0.0.0.0 if host is a hostname/FQDN)
        let bind_addr: SocketAddr = format!("{}:{}", cfg.host, cfg.data_port)
            .parse()
            .unwrap_or_else(|_| format!("0.0.0.0:{}", cfg.data_port).parse().unwrap());
        let server = net::DataServer::new(bind_addr, log_manager, cfg.clone());

        server.run().await.map_err(|e| -> Box<dyn std::error::Error> { e.to_string().into() })?;

        Ok::<(), Box<dyn std::error::Error>>(())
    })?;

    Ok(())
}
