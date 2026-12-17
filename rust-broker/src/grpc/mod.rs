use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::watch;
use tokio::time::sleep;
use tonic::transport::{Channel, ClientTlsConfig, Certificate, Identity};
use tonic::{Request, metadata::MetadataValue};
use tracing::{info, error, warn, debug};

pub mod aeromq {
    tonic::include_proto!("aeromq");
}

use aeromq::control_service_client::ControlServiceClient;
use aeromq::discovery_service_client::DiscoveryServiceClient;
use aeromq::{RegisterBrokerRequest, HeartbeatRequest, MetadataRequest};
use crate::config::{self, BrokerConfig};
use crate::log::LogManager;

/// Wrap a message in a `tonic::Request`, attaching the `authorization` bearer
/// token metadata when one is configured.
fn authed<T>(msg: T, token: &Option<String>) -> Request<T> {
    let mut req = Request::new(msg);
    if let Some(t) = token {
        if let Ok(val) = MetadataValue::try_from(format!("Bearer {}", t)) {
            req.metadata_mut().insert("authorization", val);
        }
    }
    req
}

pub async fn run_control_plane_loop(
    cfg: Arc<BrokerConfig>,
    log_manager: Arc<LogManager>,
) {
    let broker_id = cfg.id;
    let my_host = cfg.host.clone();
    let data_port = cfg.data_port;
    let storage_dir = cfg.resolved_storage_dir();

    let controller_uri = if !cfg.controller.starts_with("http://") && !cfg.controller.starts_with("https://") {
        format!("http://{}", cfg.controller)
    } else {
        cfg.controller.clone()
    };

    info!("[AeroMQ Broker] Connecting to controller at {}...", controller_uri);

    let auth_token = cfg.auth.token.clone();

    // Retry with exponential backoff (200 ms .. 3 s) so a broker started before the controller has elected a
    // leader registers within a fraction of a second instead of waiting a fixed 3 s.
    let mut backoff = Duration::from_millis(200);
    loop {
        // Build endpoint, attaching TLS config for https:// controllers.
        let endpoint = match Channel::from_shared(controller_uri.clone()) {
            Ok(ep) => ep,
            Err(e) => {
                error!("[AeroMQ Broker] Invalid controller URI: {:?}. Retrying...", e);
                sleep(backoff).await;
                backoff = (backoff * 2).min(Duration::from_secs(3));
                continue;
            }
        };

        let endpoint = if controller_uri.starts_with("https://") {
            let mut tls = ClientTlsConfig::new();
            if let Some(ca_path) = &cfg.tls.ca_file {
                match std::fs::read(ca_path) {
                    Ok(pem) => tls = tls.ca_certificate(Certificate::from_pem(pem)),
                    Err(e) => {
                        error!("[AeroMQ Broker] Failed to read controller CA {:?}: {}. Retrying...", ca_path, e);
                        sleep(backoff).await;
                backoff = (backoff * 2).min(Duration::from_secs(3));
                        continue;
                    }
                }
            }
            // Present our own client certificate (mTLS) when configured, so a controller that
            // enforces `RequireAndVerifyClientCert` can authenticate this broker.
            if let (Some(cert_path), Some(key_path)) = (&cfg.tls.client_cert_file, &cfg.tls.client_key_file) {
                match (std::fs::read(cert_path), std::fs::read(key_path)) {
                    (Ok(cert_pem), Ok(key_pem)) => {
                        tls = tls.identity(Identity::from_pem(cert_pem, key_pem));
                    }
                    (Err(e), _) | (_, Err(e)) => {
                        error!("[AeroMQ Broker] Failed to read client cert/key ({:?}, {:?}): {}. Retrying...", cert_path, key_path, e);
                        sleep(backoff).await;
                        backoff = (backoff * 2).min(Duration::from_secs(3));
                        continue;
                    }
                }
            }
            match endpoint.tls_config(tls) {
                Ok(ep) => ep,
                Err(e) => {
                    error!("[AeroMQ Broker] Invalid TLS config: {:?}. Retrying...", e);
                    sleep(backoff).await;
                backoff = (backoff * 2).min(Duration::from_secs(3));
                    continue;
                }
            }
        } else {
            endpoint
        };

        // Connect to control plane
        let channel = match endpoint.connect().await {
            Ok(ch) => ch,
            Err(e) => {
                error!("[AeroMQ Broker] Failed to connect to controller: {:?}. Retrying...", e);
                sleep(backoff).await;
                backoff = (backoff * 2).min(Duration::from_secs(3));
                continue;
            }
        };

        let mut control_client = ControlServiceClient::new(channel.clone());
        let discovery_client = DiscoveryServiceClient::new(channel.clone());

        // 1. Register with Go controller
        let reg_req = RegisterBrokerRequest {
            broker_id,
            host: my_host.clone(),
            data_port,
            rack: cfg.rack.clone().unwrap_or_default(),
            kafka_port: cfg.kafka_port,
        };

        match control_client.register_broker(authed(reg_req, &auth_token)).await {
            Ok(resp) => {
                let resp = resp.into_inner();
                if resp.success {
                    info!("[AeroMQ Broker] Successfully registered broker {} with control plane", broker_id);
                    backoff = Duration::from_millis(200);
                } else {
                    error!("[AeroMQ Broker] Control plane rejected registration: {}", resp.message);
                    sleep(backoff).await;
                backoff = (backoff * 2).min(Duration::from_secs(3));
                    continue;
                }
            }
            Err(e) => {
                error!("[AeroMQ Broker] gRPC registration failed: {:?}. Retrying...", e);
                sleep(backoff).await;
                backoff = (backoff * 2).min(Duration::from_secs(3));
                continue;
            }
        }

        // 2. Heartbeat Loop
        let mut follower_mgr = FollowerFetcherManager::new(
            broker_id,
            log_manager.clone(),
            cfg.clone(),
            Arc::new(GrpcLeaderResolver {
                discovery_client: discovery_client.clone(),
                auth_token: auth_token.clone(),
            }),
        );

        loop {
            let offsets_raw = log_manager.get_all_offsets().await;
            let mut replica_offsets = Vec::new();
            for (topic, partition, offset) in offsets_raw {
                replica_offsets.push(aeromq::ReplicaOffset {
                    topic,
                    partition,
                    offset,
                });
            }

            let (disk_usage_bytes, disk_free_bytes) = config::disk_stats(&storage_dir);

            let hb_req = HeartbeatRequest {
                broker_id,
                disk_usage_bytes,
                disk_free_bytes,
                replica_offsets,
            };

            match control_client.heartbeat(authed(hb_req, &auth_token)).await {
                Ok(resp) => {
                    let resp = resp.into_inner();
                    debug!("[AeroMQ Broker] Heartbeat acknowledged");
                    apply_dataplane_config(&resp);

                    // Reconcile Leaders (Ensure directories/logs exist)
                    for leader in &resp.assigned_leaders {
                        match log_manager.get_partition(&leader.topic, leader.partition).await {
                            Ok(part_log) => {
                                debug!("[AeroMQ Broker] Leader partition active: {}/{}", leader.topic, leader.partition);
                                let mut guard = part_log.lock().await;
                                guard.replica_ids = leader.replica_ids.clone();
                                if let Some(info) = crate::topology::TopologyCache::global().partition(&leader.topic, leader.partition as i32) {
                                    let other_isr = info.isr.iter().any(|&r| r != broker_id as i32);
                                    if !other_isr {
                                        guard.replica_ids = vec![broker_id];
                                    }
                                }
                                guard.recompute_high_watermark();
                            }
                            Err(e) => {
                                error!("[AeroMQ Broker] Failed to init leader partition {}/{}: {:?}", leader.topic, leader.partition, e);
                            }
                        }
                    }

                    // Reconcile persistent background follower fetcher tasks (reusing TCP/TLS connections,
                    // fetching batches continuously, cancelling cleanly when unassigned or promoted to leader).
                    follower_mgr.reconcile(&resp.assigned_followers, &resp.assigned_leaders);
                }
                Err(e) => {
                    warn!("[AeroMQ Broker] Heartbeat failed: {:?}. Re-registering...", e);
                    follower_mgr.cancel_all();
                    break; // break heartbeat loop to trigger registration retry
                }
            }

            sleep(Duration::from_secs(2)).await;
        }
    }
}

/// Applies controller-pushed quotas and per-topic compression.type (full replacement).
pub fn apply_dataplane_config(resp: &aeromq::HeartbeatResponse) {
    use crate::kafka::compression::{registry, CompressionType};
    use crate::kafka::quota::{manager, QuotaEntry};
    if !resp.dataplane_config_present {
        return;
    }
    let opt = |has: bool, v: f64| if has { Some(v) } else { None };
    let nz = |s: &str| if s.is_empty() { None } else { Some(s.to_string()) };
    let entries: Vec<QuotaEntry> = resp
        .client_quotas
        .iter()
        .map(|q| QuotaEntry {
            user: nz(&q.user),
            client_id: nz(&q.client_id),
            producer_byte_rate: opt(q.has_producer_byte_rate, q.producer_byte_rate),
            consumer_byte_rate: opt(q.has_consumer_byte_rate, q.consumer_byte_rate),
            request_percentage: opt(q.has_request_percentage, q.request_percentage),
        })
        .collect();
    manager().set_entries(entries);
    let topics = resp
        .topic_compression
        .iter()
        .filter_map(|(t, c)| CompressionType::parse(c).map(|ct| (t.clone(), ct)))
        .collect();
    registry().replace_topics(topics);
}

#[cfg(test)]
mod tests {
    #[test]
    fn test_apply_dataplane_config() {
        use super::*;
        let _g = crate::kafka::quota::TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let mut resp = aeromq::HeartbeatResponse::default();
        resp.dataplane_config_present = true;
        resp.client_quotas.push(aeromq::ClientQuota {
            client_id: "grpc-client".into(),
            has_producer_byte_rate: true,
            producer_byte_rate: 123.0,
            ..Default::default()
        });
        resp.topic_compression.insert("grpc-topic".into(), "gzip".into());
        apply_dataplane_config(&resp);
        assert!(crate::kafka::quota::manager().entries().iter().any(|e| e.client_id.as_deref() == Some("grpc-client") && e.producer_byte_rate == Some(123.0)));
        assert_eq!(
            crate::kafka::compression::registry().for_topic("grpc-topic"),
            crate::kafka::compression::CompressionType::Codec(crate::kafka::compression::Codec::Gzip)
        );
        crate::kafka::quota::manager().set_entries(vec![]);
    }

    use super::*;

    #[test]
    fn test_authed_attaches_bearer_token_when_configured() {
        let token = Some("secret-token".to_string());
        let req = authed(MetadataRequest { topics: vec!["t1".into()] }, &token);

        let header = req
            .metadata()
            .get("authorization")
            .expect("expected authorization metadata to be set");
        assert_eq!(header.to_str().unwrap(), "Bearer secret-token");
    }

    #[test]
    fn test_authed_omits_metadata_when_no_token_configured() {
        let token: Option<String> = None;
        let req = authed(MetadataRequest { topics: vec![] }, &token);

        assert!(req.metadata().get("authorization").is_none());
    }

    #[test]
    fn test_authed_preserves_inner_message() {
        let token: Option<String> = None;
        let req = authed(MetadataRequest { topics: vec!["a".into(), "b".into()] }, &token);
        assert_eq!(req.get_ref().topics, vec!["a".to_string(), "b".to_string()]);
    }

    struct StaticResolver {
        addr: String,
    }

    #[async_trait::async_trait]
    impl LeaderEndpointResolver for StaticResolver {
        async fn resolve(&self, _topic: &str, _leader_id: u32) -> Result<(String, String), String> {
            Ok(("127.0.0.1".to_string(), self.addr.clone()))
        }
    }

    #[tokio::test]
    async fn test_continuous_follower_replication_and_clean_cancellation() {
        // Pick a free ephemeral port for the leader DataServer.
        let probe = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let leader_addr = probe.local_addr().unwrap();
        drop(probe);

        let leader_dir = tempfile::tempdir().unwrap();
        let follower_dir = tempfile::tempdir().unwrap();

        let leader_log = Arc::new(LogManager::new(leader_dir.path(), 1).with_limits(1 << 20, None, None));
        let follower_log = Arc::new(LogManager::new(follower_dir.path(), 2).with_limits(1 << 20, None, None));

        let mut leader_cfg = BrokerConfig::default();
        leader_cfg.id = 1;
        let leader_cfg = Arc::new(leader_cfg);

        let mut follower_cfg = BrokerConfig::default();
        follower_cfg.id = 2;
        let follower_cfg = Arc::new(follower_cfg);

        // Pre-populate leader with 25 entries of 4 KiB each (100 KiB > old 64 KiB single-entry limit).
        {
            let part = leader_log.get_partition("repl-topic", 0).await.unwrap();
            let mut guard = part.lock().await;
            guard.replica_ids = vec![1, 2];
            for i in 0..25u8 {
                guard.append(&vec![i; 4096]).unwrap();
            }
        }

        // Start leader DataServer in background.
        let server = crate::net::DataServer::new(leader_addr, leader_log.clone(), leader_cfg);
        let server_handle = tokio::spawn(async move {
            let _ = server.run().await;
        });
        tokio::time::sleep(Duration::from_millis(50)).await;

        let mut mgr = FollowerFetcherManager::new(
            2,
            follower_log.clone(),
            follower_cfg,
            Arc::new(StaticResolver { addr: leader_addr.to_string() }),
        );

        let assign = vec![aeromq::PartitionAssignment {
            topic: "repl-topic".into(),
            partition: 0,
            leader_id: 1,
            replica_ids: vec![1, 2],
        }];
        mgr.reconcile(&assign, &[]);
        assert_eq!(mgr.active_count(), 1);
        assert!(mgr.is_following("repl-topic", 0, 1));

        // Wait for follower to continuously catch up all 25 entries well under 2s.
        let follower_part = follower_log.get_partition("repl-topic", 0).await.unwrap();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        loop {
            if follower_part.lock().await.next_offset >= 25 {
                break;
            }
            assert!(tokio::time::Instant::now() < deadline, "follower did not catch up initial 25 entries");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }

        // Append 10 more entries on leader while follower is long-polling on the reused connection.
        {
            let part = leader_log.get_partition("repl-topic", 0).await.unwrap();
            let mut guard = part.lock().await;
            for i in 25..35u8 {
                guard.append(&vec![i; 4096]).unwrap();
            }
        }

        let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        loop {
            if follower_part.lock().await.next_offset >= 35 {
                break;
            }
            assert!(tokio::time::Instant::now() < deadline, "follower did not replicate incremental batch");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }

        // Leader high watermark should also have advanced as follower fetched.
        {
            let leader_part = leader_log.get_partition("repl-topic", 0).await.unwrap();
            let hw = leader_part.lock().await.high_watermark;
            assert!(hw >= 25, "leader high_watermark should advance from follower fetches, got {}", hw);
        }

        // Promote partition to leader -> follower fetcher must cancel cleanly.
        mgr.reconcile(&assign, &assign);
        assert_eq!(mgr.active_count(), 0);
        assert!(!mgr.is_following("repl-topic", 0, 1));

        // Re-assign as follower, then unassign -> must cancel cleanly.
        mgr.reconcile(&assign, &[]);
        assert_eq!(mgr.active_count(), 1);
        mgr.reconcile(&[], &[]);
        assert_eq!(mgr.active_count(), 0);

        server_handle.abort();
    }
}

/// Resolves a leader broker ID to `(host, "host:data_port")` for follower replication.
#[async_trait::async_trait]
pub trait LeaderEndpointResolver: Send + Sync {
    async fn resolve(&self, topic: &str, leader_id: u32) -> Result<(String, String), String>;
}

struct GrpcLeaderResolver {
    discovery_client: DiscoveryServiceClient<Channel>,
    auth_token: Option<String>,
}

#[async_trait::async_trait]
impl LeaderEndpointResolver for GrpcLeaderResolver {
    async fn resolve(&self, topic: &str, leader_id: u32) -> Result<(String, String), String> {
        let mut client = self.discovery_client.clone();
        let meta_resp = client
            .get_metadata(authed(
                MetadataRequest {
                    topics: vec![topic.to_string()],
                },
                &self.auth_token,
            ))
            .await
            .map_err(|e| e.to_string())?
            .into_inner();

        let leader = meta_resp
            .brokers
            .iter()
            .find(|b| b.broker_id == leader_id)
            .ok_or_else(|| format!("Leader broker {} not found in cluster metadata", leader_id))?;

        Ok((leader.host.clone(), format!("{}:{}", leader.host, leader.port)))
    }
}

struct FollowerTaskHandle {
    leader_id: u32,
    cancel_tx: watch::Sender<bool>,
    handle: tokio::task::JoinHandle<()>,
}

/// Manages persistent background follower fetcher tasks per assigned follower partition.
/// Each partition task maintains a reusable TCP/TLS connection to its leader, fetches
/// multi-entry batches continuously with long-polling, and cancels cleanly when
/// unassigned, promoted to leader, or when the leader changes.
pub struct FollowerFetcherManager {
    broker_id: u32,
    log_manager: Arc<LogManager>,
    cfg: Arc<BrokerConfig>,
    resolver: Arc<dyn LeaderEndpointResolver>,
    tasks: HashMap<(String, u32), FollowerTaskHandle>,
}

/// Max bytes requested per continuous Replica Multi Fetch (cmd=5) round-trip.
const REPLICA_FETCH_MAX_BYTES: u32 = 1024 * 1024;
/// Long-poll wait on the leader when caught up (ms).
const REPLICA_FETCH_MAX_WAIT_MS: u32 = 500;

impl FollowerFetcherManager {
    pub fn new(
        broker_id: u32,
        log_manager: Arc<LogManager>,
        cfg: Arc<BrokerConfig>,
        resolver: Arc<dyn LeaderEndpointResolver>,
    ) -> Self {
        Self {
            broker_id,
            log_manager,
            cfg,
            resolver,
            tasks: HashMap::new(),
        }
    }

    /// Number of currently active follower fetcher tasks.
    #[allow(dead_code)]
    pub fn active_count(&self) -> usize {
        self.tasks.len()
    }

    /// Returns true if a follower task is running for `(topic, partition)` targeting `leader_id`.
    #[allow(dead_code)]
    pub fn is_following(&self, topic: &str, partition: u32, leader_id: u32) -> bool {
        self.tasks
            .get(&(topic.to_string(), partition))
            .map_or(false, |t| t.leader_id == leader_id && !t.handle.is_finished())
    }

    /// Reconciles active follower tasks against the controller's latest leader/follower assignments.
    pub fn reconcile(
        &mut self,
        assigned_followers: &[aeromq::PartitionAssignment],
        assigned_leaders: &[aeromq::PartitionAssignment],
    ) {
        let leader_set: HashSet<(String, u32)> = assigned_leaders
            .iter()
            .map(|l| (l.topic.clone(), l.partition))
            .collect();

        let mut desired: HashMap<(String, u32), u32> = HashMap::new();
        for f in assigned_followers {
            let key = (f.topic.clone(), f.partition);
            // Skip self-replication and any partition promoted to leader.
            if f.leader_id == self.broker_id || leader_set.contains(&key) {
                continue;
            }
            desired.insert(key, f.leader_id);
        }

        // Cancel tasks that are unassigned, promoted to leader, or whose leader changed.
        let to_remove: Vec<(String, u32)> = self
            .tasks
            .iter()
            .filter(|(k, handle)| match desired.get(*k) {
                Some(&new_leader) => handle.leader_id != new_leader || handle.handle.is_finished(),
                None => true,
            })
            .map(|(k, _)| k.clone())
            .collect();

        for key in to_remove {
            if let Some(task) = self.tasks.remove(&key) {
                let _ = task.cancel_tx.send(true);
                info!(
                    "[AeroMQ Broker] Stopped follower fetcher for {}/{} (old leader={})",
                    key.0, key.1, task.leader_id
                );
            }
        }

        // Spawn persistent tasks for newly assigned follower partitions.
        for ((topic, partition), leader_id) in desired {
            let key = (topic.clone(), partition);
            if self.tasks.contains_key(&key) {
                continue;
            }
            let (cancel_tx, cancel_rx) = watch::channel(false);
            let broker_id = self.broker_id;
            let log_mgr = self.log_manager.clone();
            let task_cfg = self.cfg.clone();
            let resolver = self.resolver.clone();
            let t_name = topic.clone();

            info!(
                "[AeroMQ Broker] Starting persistent follower fetcher for {}/{} from leader {}",
                topic, partition, leader_id
            );

            let handle = tokio::spawn(async move {
                run_follower_fetcher(
                    broker_id,
                    t_name,
                    partition,
                    leader_id,
                    resolver,
                    log_mgr,
                    task_cfg,
                    cancel_rx,
                )
                .await;
            });

            self.tasks.insert(
                key,
                FollowerTaskHandle {
                    leader_id,
                    cancel_tx,
                    handle,
                },
            );
        }
    }

    /// Cancels all active follower fetcher tasks cleanly.
    pub fn cancel_all(&mut self) {
        for ((topic, partition), task) in self.tasks.drain() {
            let _ = task.cancel_tx.send(true);
            debug!(
                "[AeroMQ Broker] Cancelled follower fetcher for {}/{} (leader={})",
                topic, partition, task.leader_id
            );
        }
    }
}

impl Drop for FollowerFetcherManager {
    fn drop(&mut self) {
        self.cancel_all();
    }
}

/// Encodes a Command 5 (`Replica Multi Fetch`) request frame:
/// `[magic(2)][cmd=5][body_len(4)][replica_id(4)][topic_len(2)][topic][partition(4)][start_offset(8)][max_bytes(4)][max_wait_ms(4)]`
pub(crate) fn encode_replica_multi_fetch_frame(
    replica_id: u32,
    topic: &str,
    partition: u32,
    start_offset: u64,
    max_bytes: u32,
    max_wait_ms: u32,
) -> Vec<u8> {
    let topic_bytes = topic.as_bytes();
    let body_len = 4 + 2 + topic_bytes.len() + 4 + 8 + 4 + 4;
    let mut req = Vec::with_capacity(7 + body_len);
    req.extend_from_slice(&[0xAE, 0x01]);
    req.push(5); // cmd 5 = Replica Multi Fetch
    req.extend_from_slice(&(body_len as u32).to_be_bytes());
    req.extend_from_slice(&replica_id.to_be_bytes());
    req.extend_from_slice(&(topic_bytes.len() as u16).to_be_bytes());
    req.extend_from_slice(topic_bytes);
    req.extend_from_slice(&partition.to_be_bytes());
    req.extend_from_slice(&start_offset.to_be_bytes());
    req.extend_from_slice(&max_bytes.to_be_bytes());
    req.extend_from_slice(&max_wait_ms.to_be_bytes());
    req
}

async fn run_follower_fetcher(
    broker_id: u32,
    topic: String,
    partition: u32,
    leader_id: u32,
    resolver: Arc<dyn LeaderEndpointResolver>,
    log_manager: Arc<LogManager>,
    cfg: Arc<BrokerConfig>,
    mut cancel_rx: watch::Receiver<bool>,
) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let part_log = match log_manager.get_partition(&topic, partition).await {
        Ok(p) => p,
        Err(e) => {
            error!(
                "[AeroMQ Broker] Follower fetcher failed to open {}/{}: {:?}",
                topic, partition, e
            );
            return;
        }
    };

    let mut backoff = Duration::from_millis(100);
    let mut conn: Option<crate::net::client::ClientConn> = None;

    while !*cancel_rx.borrow() {
        // 1. Ensure we have a live connection to the leader (reused across fetch batches).
        if conn.is_none() {
            let resolved = tokio::select! {
                biased;
                _ = cancel_rx.changed() => break,
                r = resolver.resolve(&topic, leader_id) => r,
            };
            let (leader_host, leader_addr) = match resolved {
                Ok(v) => v,
                Err(e) => {
                    debug!("[AeroMQ Broker] Follower {}/{} resolve leader {} failed: {}", topic, partition, leader_id, e);
                    tokio::select! {
                        biased;
                        _ = cancel_rx.changed() => break,
                        _ = sleep(backoff) => {}
                    }
                    backoff = (backoff * 2).min(Duration::from_secs(2));
                    continue;
                }
            };

            let connected = tokio::select! {
                biased;
                _ = cancel_rx.changed() => break,
                c = crate::net::client::connect_data_plane(&leader_addr, &leader_host, &cfg.tls, &cfg.auth.token) => c,
            };
            match connected {
                Ok(stream) => {
                    conn = Some(stream);
                    backoff = Duration::from_millis(100);
                }
                Err(e) => {
                    debug!("[AeroMQ Broker] Follower {}/{} connect to {} failed: {:?}", topic, partition, leader_addr, e);
                    tokio::select! {
                        biased;
                        _ = cancel_rx.changed() => break,
                        _ = sleep(backoff) => {}
                    }
                    backoff = (backoff * 2).min(Duration::from_secs(2));
                    continue;
                }
            }
        }

        let stream = conn.as_mut().unwrap();
        let next_offset = {
            let guard = part_log.lock().await;
            guard.next_offset
        };

        let req = encode_replica_multi_fetch_frame(
            broker_id,
            &topic,
            partition,
            next_offset,
            REPLICA_FETCH_MAX_BYTES,
            REPLICA_FETCH_MAX_WAIT_MS,
        );

        let fetch_res: Result<Option<Vec<Vec<u8>>>, String> = tokio::select! {
            biased;
            _ = cancel_rx.changed() => break,
            res = async {
                stream.write_all(&req).await.map_err(|e| e.to_string())?;
                let mut hdr = [0u8; 3];
                stream.read_exact(&mut hdr).await.map_err(|e| e.to_string())?;
                if hdr[0] != 0xAE || hdr[1] != 0x01 {
                    return Err("Invalid protocol magic in replica response".to_string());
                }
                match hdr[2] {
                    1 => Ok(None), // Empty (caught up after long-poll)
                    2 => {
                        let mut count_buf = [0u8; 4];
                        stream.read_exact(&mut count_buf).await.map_err(|e| e.to_string())?;
                        let count = u32::from_be_bytes(count_buf) as usize;
                        let mut table = vec![0u8; count * 12];
                        stream.read_exact(&mut table).await.map_err(|e| e.to_string())?;
                        let mut lens = Vec::with_capacity(count);
                        let mut total_bytes = 0usize;
                        for chunk in table.chunks_exact(12) {
                            let len = u32::from_be_bytes(chunk[8..12].try_into().unwrap()) as usize;
                            total_bytes += len;
                            lens.push(len);
                        }
                        let mut payload = vec![0u8; total_bytes];
                        stream.read_exact(&mut payload).await.map_err(|e| e.to_string())?;
                        let mut entries = Vec::with_capacity(count);
                        let mut pos = 0;
                        for len in lens {
                            entries.push(payload[pos..pos + len].to_vec());
                            pos += len;
                        }
                        Ok(Some(entries))
                    }
                    other => Err(format!("Unexpected replica fetch status {}", other)),
                }
            } => res,
        };

        match fetch_res {
            Ok(Some(entries)) => {
                if !entries.is_empty() {
                    let count = entries.len();
                    let mut guard = part_log.lock().await;
                    if let Err(e) = guard.append_entries(&entries) {
                        error!(
                            "[AeroMQ Broker] Follower {}/{} local append failed: {:?}",
                            topic, partition, e
                        );
                        conn = None;
                    } else {
                        debug!(
                            "[AeroMQ Broker] Replicated {} entries to {}/{} from leader {} (new LEO={})",
                            count, topic, partition, leader_id, guard.next_offset
                        );
                    }
                }
            }
            Ok(None) => {
                // Caught up after long-poll; immediately issue next long-poll on same connection.
            }
            Err(e) => {
                debug!(
                    "[AeroMQ Broker] Follower {}/{} fetch error (reconnecting): {}",
                    topic, partition, e
                );
                conn = None;
                tokio::select! {
                    biased;
                    _ = cancel_rx.changed() => break,
                    _ = sleep(backoff) => {}
                }
                backoff = (backoff * 2).min(Duration::from_secs(2));
            }
        }
    }
}
