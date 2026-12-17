//! Broker metrics and lightweight HTTP observability server (`/metrics`, `/healthz`, `/readyz`).
//!
//! All hot-path counters use relaxed atomics so recording a produce/fetch or tracking a connection
//! adds negligible overhead and never contends on a mutex.

use std::fmt::Write as _;
use std::io;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tracing::{debug, info, warn};

use crate::log::fd_pool::{FdPool, FdPoolStats};
use crate::log::LogManager;

/// Lock-free runtime metrics for a broker instance.
#[derive(Debug, Default)]
pub struct BrokerMetrics {
    produce_requests_total: AtomicU64,
    produce_bytes_total: AtomicU64,
    fetch_requests_total: AtomicU64,
    fetch_bytes_total: AtomicU64,
    errors_total: AtomicU64,
    active_connections: AtomicI64,
    ready: AtomicBool,
}

impl BrokerMetrics {
    pub fn new() -> Self {
        Self::default()
    }

    /// Process-wide metrics instance used by the broker servers.
    pub fn global() -> &'static Arc<BrokerMetrics> {
        static METRICS: OnceLock<Arc<BrokerMetrics>> = OnceLock::new();
        METRICS.get_or_init(|| Arc::new(BrokerMetrics::new()))
    }

    #[inline]
    pub fn record_produce(&self, bytes: u64) {
        self.produce_requests_total.fetch_add(1, Ordering::Relaxed);
        self.produce_bytes_total.fetch_add(bytes, Ordering::Relaxed);
    }

    #[inline]
    pub fn record_produce_batch(&self, requests: u64, bytes: u64) {
        self.produce_requests_total.fetch_add(requests, Ordering::Relaxed);
        self.produce_bytes_total.fetch_add(bytes, Ordering::Relaxed);
    }

    #[inline]
    pub fn record_fetch(&self, bytes: u64) {
        self.fetch_requests_total.fetch_add(1, Ordering::Relaxed);
        self.fetch_bytes_total.fetch_add(bytes, Ordering::Relaxed);
    }

    #[inline]
    pub fn record_error(&self) {
        self.errors_total.fetch_add(1, Ordering::Relaxed);
    }

    #[inline]
    pub fn record_errors(&self, count: u64) {
        if count > 0 {
            self.errors_total.fetch_add(count, Ordering::Relaxed);
        }
    }

    #[inline]
    pub fn set_ready(&self, ready: bool) {
        self.ready.store(ready, Ordering::Release);
    }

    #[inline]
    pub fn is_ready(&self) -> bool {
        self.ready.load(Ordering::Acquire)
    }

    /// Increments `active_connections` and returns an RAII guard that decrements it on drop.
    #[inline]
    pub fn track_connection(self: &Arc<Self>) -> ConnectionGuard {
        self.active_connections.fetch_add(1, Ordering::Relaxed);
        ConnectionGuard {
            metrics: Arc::clone(self),
        }
    }

    pub fn produce_requests(&self) -> u64 {
        self.produce_requests_total.load(Ordering::Relaxed)
    }

    pub fn produce_bytes(&self) -> u64 {
        self.produce_bytes_total.load(Ordering::Relaxed)
    }

    pub fn fetch_requests(&self) -> u64 {
        self.fetch_requests_total.load(Ordering::Relaxed)
    }

    pub fn fetch_bytes(&self) -> u64 {
        self.fetch_bytes_total.load(Ordering::Relaxed)
    }

    pub fn errors(&self) -> u64 {
        self.errors_total.load(Ordering::Relaxed)
    }

    pub fn active_connections(&self) -> i64 {
        self.active_connections.load(Ordering::Relaxed)
    }

    /// Renders all broker metrics in Prometheus text exposition format (version 0.0.4).
    pub fn render_prometheus(&self, partition_count: usize, fd_stats: FdPoolStats) -> String {
        let mut out = String::with_capacity(2048);

        let _ = writeln!(out, "# HELP aerostream_broker_produce_requests_total Total number of produce requests handled.");
        let _ = writeln!(out, "# TYPE aerostream_broker_produce_requests_total counter");
        let _ = writeln!(out, "aerostream_broker_produce_requests_total {}", self.produce_requests());

        let _ = writeln!(out, "# HELP aerostream_broker_produce_bytes_total Total number of payload bytes produced.");
        let _ = writeln!(out, "# TYPE aerostream_broker_produce_bytes_total counter");
        let _ = writeln!(out, "aerostream_broker_produce_bytes_total {}", self.produce_bytes());

        let _ = writeln!(out, "# HELP aerostream_broker_fetch_requests_total Total number of fetch requests handled.");
        let _ = writeln!(out, "# TYPE aerostream_broker_fetch_requests_total counter");
        let _ = writeln!(out, "aerostream_broker_fetch_requests_total {}", self.fetch_requests());

        let _ = writeln!(out, "# HELP aerostream_broker_fetch_bytes_total Total number of payload bytes fetched.");
        let _ = writeln!(out, "# TYPE aerostream_broker_fetch_bytes_total counter");
        let _ = writeln!(out, "aerostream_broker_fetch_bytes_total {}", self.fetch_bytes());

        let _ = writeln!(out, "# HELP aerostream_broker_errors_total Total number of request and connection errors.");
        let _ = writeln!(out, "# TYPE aerostream_broker_errors_total counter");
        let _ = writeln!(out, "aerostream_broker_errors_total {}", self.errors());

        let _ = writeln!(out, "# HELP aerostream_broker_active_connections Current number of active client connections.");
        let _ = writeln!(out, "# TYPE aerostream_broker_active_connections gauge");
        let _ = writeln!(out, "aerostream_broker_active_connections {}", self.active_connections().max(0));

        let _ = writeln!(out, "# HELP aerostream_broker_partitions Current number of loaded partitions.");
        let _ = writeln!(out, "# TYPE aerostream_broker_partitions gauge");
        let _ = writeln!(out, "aerostream_broker_partitions {}", partition_count);

        let _ = writeln!(out, "# HELP aerostream_broker_fd_pool_open Current number of open file descriptors in the segment FD pool.");
        let _ = writeln!(out, "# TYPE aerostream_broker_fd_pool_open gauge");
        let _ = writeln!(out, "aerostream_broker_fd_pool_open {}", fd_stats.open);

        let _ = writeln!(out, "# HELP aerostream_broker_fd_pool_hits_total Total number of FD pool cache hits.");
        let _ = writeln!(out, "# TYPE aerostream_broker_fd_pool_hits_total counter");
        let _ = writeln!(out, "aerostream_broker_fd_pool_hits_total {}", fd_stats.hits);

        let _ = writeln!(out, "# HELP aerostream_broker_fd_pool_misses_total Total number of FD pool cache misses.");
        let _ = writeln!(out, "# TYPE aerostream_broker_fd_pool_misses_total counter");
        let _ = writeln!(out, "aerostream_broker_fd_pool_misses_total {}", fd_stats.misses);

        let _ = writeln!(out, "# HELP aerostream_broker_fd_pool_evictions_total Total number of FD pool LRU evictions.");
        let _ = writeln!(out, "# TYPE aerostream_broker_fd_pool_evictions_total counter");
        let _ = writeln!(out, "aerostream_broker_fd_pool_evictions_total {}", fd_stats.evictions);

        out
    }
}

/// Convenience accessor for the process-wide `BrokerMetrics`.
#[inline]
pub fn global() -> &'static Arc<BrokerMetrics> {
    BrokerMetrics::global()
}

/// RAII guard that decrements `active_connections` when dropped.
pub struct ConnectionGuard {
    metrics: Arc<BrokerMetrics>,
}

impl Drop for ConnectionGuard {
    fn drop(&mut self) {
        self.metrics.active_connections.fetch_sub(1, Ordering::Relaxed);
    }
}

/// Lightweight HTTP/1.1 server exposing `/metrics`, `/healthz`, and `/readyz`.
pub struct ObservabilityServer {
    listener: TcpListener,
    local_addr: SocketAddr,
    log_manager: Arc<LogManager>,
    metrics: Arc<BrokerMetrics>,
    fd_pool: Arc<FdPool>,
}

impl ObservabilityServer {
    /// Binds the observability HTTP listener on `addr`.
    pub async fn bind(
        addr: SocketAddr,
        log_manager: Arc<LogManager>,
        metrics: Arc<BrokerMetrics>,
        fd_pool: Arc<FdPool>,
    ) -> io::Result<Self> {
        let listener = TcpListener::bind(addr).await?;
        let local_addr = listener.local_addr()?;
        Ok(Self {
            listener,
            local_addr,
            log_manager,
            metrics,
            fd_pool,
        })
    }

    #[allow(dead_code)]
    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    /// Runs the accept loop until the listener fails or the task is aborted.
    pub async fn run(self) -> io::Result<()> {
        info!(
            "[AeroMQ Broker] Observability HTTP server listening on http://{} (/metrics, /healthz, /readyz)",
            self.local_addr
        );
        loop {
            let (stream, peer_addr) = self.listener.accept().await?;
            let log_manager = Arc::clone(&self.log_manager);
            let metrics = Arc::clone(&self.metrics);
            let fd_pool = Arc::clone(&self.fd_pool);
            tokio::spawn(async move {
                if let Err(e) = handle_http_request(stream, &log_manager, &metrics, &fd_pool).await {
                    debug!("[AeroMQ Broker] Observability request error from {}: {}", peer_addr, e);
                }
            });
        }
    }
}

const MAX_HTTP_REQ_BYTES: usize = 8192;
const HTTP_READ_TIMEOUT: Duration = Duration::from_secs(5);

async fn handle_http_request(
    mut stream: TcpStream,
    log_manager: &LogManager,
    metrics: &BrokerMetrics,
    fd_pool: &FdPool,
) -> io::Result<()> {
    let mut buf = [0u8; MAX_HTTP_REQ_BYTES];
    let mut total = 0usize;

    // Read until we have the request line / end of headers or hit the timeout.
    let read_res = tokio::time::timeout(HTTP_READ_TIMEOUT, async {
        while total < buf.len() {
            let n = stream.read(&mut buf[total..]).await?;
            if n == 0 {
                break;
            }
            total += n;
            if buf[..total].windows(4).any(|w| w == b"\r\n\r\n")
                || buf[..total].windows(2).any(|w| w == b"\n\n")
            {
                break;
            }
        }
        Ok::<usize, io::Error>(total)
    })
    .await;

    let n = match read_res {
        Ok(Ok(0)) => return Ok(()),
        Ok(Ok(n)) => n,
        Ok(Err(e)) => return Err(e),
        Err(_) => {
            warn!("[AeroMQ Broker] Observability HTTP read timed out");
            write_response(&mut stream, "408 Request Timeout", "text/plain; charset=utf-8", "request timeout\n", false).await?;
            return Ok(());
        }
    };

    let req = std::str::from_utf8(&buf[..n]).unwrap_or("");
    let first_line = req.lines().next().unwrap_or("");
    let mut parts = first_line.split_whitespace();
    let method = parts.next().unwrap_or("");
    let raw_target = parts.next().unwrap_or("");
    let path = raw_target.split('?').next().unwrap_or("");

    let head_only = method == "HEAD";
    if method != "GET" && !head_only {
        write_response(
            &mut stream,
            "405 Method Not Allowed",
            "text/plain; charset=utf-8",
            "method not allowed\n",
            false,
        )
        .await?;
        return Ok(());
    }

    match path {
        "/healthz" => {
            write_response(&mut stream, "200 OK", "text/plain; charset=utf-8", "ok\n", head_only).await?;
        }
        "/readyz" => {
            if metrics.is_ready() {
                write_response(&mut stream, "200 OK", "text/plain; charset=utf-8", "ready\n", head_only).await?;
            } else {
                write_response(
                    &mut stream,
                    "503 Service Unavailable",
                    "text/plain; charset=utf-8",
                    "not ready\n",
                    head_only,
                )
                .await?;
            }
        }
        "/metrics" => {
            let partitions = log_manager.partition_count().await;
            let fd_stats = fd_pool.stats();
            let body = metrics.render_prometheus(partitions, fd_stats);
            write_response(
                &mut stream,
                "200 OK",
                "text/plain; version=0.0.4; charset=utf-8",
                &body,
                head_only,
            )
            .await?;
        }
        _ => {
            write_response(
                &mut stream,
                "404 Not Found",
                "text/plain; charset=utf-8",
                "not found\n",
                head_only,
            )
            .await?;
        }
    }

    Ok(())
}

async fn write_response(
    stream: &mut TcpStream,
    status: &str,
    content_type: &str,
    body: &str,
    head_only: bool,
) -> io::Result<()> {
    let header = format!(
        "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    stream.write_all(header.as_bytes()).await?;
    if !head_only {
        stream.write_all(body.as_bytes()).await?;
    }
    stream.flush().await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::log::fd_pool::PooledFile;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    async fn http_request(addr: SocketAddr, req: &str) -> String {
        let mut s = TcpStream::connect(addr).await.unwrap();
        s.write_all(req.as_bytes()).await.unwrap();
        let mut resp = String::new();
        s.read_to_string(&mut resp).await.unwrap();
        resp
    }

    #[test]
    fn render_prometheus_includes_all_metrics() {
        let m = Arc::new(BrokerMetrics::new());
        m.record_produce(128);
        m.record_produce_batch(2, 256);
        m.record_fetch(512);
        m.record_error();
        let guard = m.track_connection();
        assert_eq!(m.active_connections(), 1);

        let fd_stats = FdPoolStats {
            open: 7,
            hits: 42,
            misses: 9,
            opens: 9,
            evictions: 2,
        };
        let text = m.render_prometheus(3, fd_stats);
        assert!(text.contains("aerostream_broker_produce_requests_total 3\n"));
        assert!(text.contains("aerostream_broker_produce_bytes_total 384\n"));
        assert!(text.contains("aerostream_broker_fetch_requests_total 1\n"));
        assert!(text.contains("aerostream_broker_fetch_bytes_total 512\n"));
        assert!(text.contains("aerostream_broker_errors_total 1\n"));
        assert!(text.contains("aerostream_broker_active_connections 1\n"));
        assert!(text.contains("aerostream_broker_partitions 3\n"));
        assert!(text.contains("aerostream_broker_fd_pool_open 7\n"));
        assert!(text.contains("aerostream_broker_fd_pool_hits_total 42\n"));
        assert!(text.contains("aerostream_broker_fd_pool_misses_total 9\n"));
        assert!(text.contains("aerostream_broker_fd_pool_evictions_total 2\n"));

        drop(guard);
        assert_eq!(m.active_connections(), 0);
    }

    #[tokio::test]
    async fn observability_http_endpoints_work() {
        let dir = tempfile::tempdir().unwrap();
        let log_manager = Arc::new(LogManager::new(dir.path(), 1));
        let _part = log_manager.get_partition("orders", 0).await.unwrap();

        let fd_pool = Arc::new(FdPool::new(64));
        let pf = PooledFile::new(Arc::clone(&fd_pool), dir.path().join("probe.log"));
        let _ = pf.get().unwrap(); // miss
        let _ = pf.get().unwrap(); // hit

        let metrics = Arc::new(BrokerMetrics::new());
        metrics.record_produce(100);
        metrics.record_fetch(64);
        metrics.record_error();
        let _conn = metrics.track_connection();

        let server = ObservabilityServer::bind(
            "127.0.0.1:0".parse().unwrap(),
            Arc::clone(&log_manager),
            Arc::clone(&metrics),
            Arc::clone(&fd_pool),
        )
        .await
        .unwrap();
        let addr = server.local_addr();
        let handle = tokio::spawn(async move {
            let _ = server.run().await;
        });

        // /healthz -> 200 OK
        let health = http_request(addr, "GET /healthz HTTP/1.1\r\nHost: localhost\r\n\r\n").await;
        assert!(health.starts_with("HTTP/1.1 200 OK\r\n"), "got: {health}");
        assert!(health.ends_with("\r\n\r\nok\n"));

        // /readyz before ready -> 503 Service Unavailable
        let not_ready = http_request(addr, "GET /readyz HTTP/1.1\r\nHost: localhost\r\n\r\n").await;
        assert!(not_ready.starts_with("HTTP/1.1 503 Service Unavailable\r\n"), "got: {not_ready}");

        // /readyz after ready -> 200 OK
        metrics.set_ready(true);
        let ready = http_request(addr, "GET /readyz HTTP/1.1\r\nHost: localhost\r\n\r\n").await;
        assert!(ready.starts_with("HTTP/1.1 200 OK\r\n"), "got: {ready}");
        assert!(ready.ends_with("\r\n\r\nready\n"));

        // /metrics -> 200 OK with Prometheus exposition format
        let prom = http_request(addr, "GET /metrics HTTP/1.1\r\nHost: localhost\r\n\r\n").await;
        assert!(prom.starts_with("HTTP/1.1 200 OK\r\n"), "got: {prom}");
        assert!(prom.contains("Content-Type: text/plain; version=0.0.4; charset=utf-8\r\n"));
        assert!(prom.contains("aerostream_broker_produce_requests_total 1\n"));
        assert!(prom.contains("aerostream_broker_produce_bytes_total 100\n"));
        assert!(prom.contains("aerostream_broker_fetch_requests_total 1\n"));
        assert!(prom.contains("aerostream_broker_fetch_bytes_total 64\n"));
        assert!(prom.contains("aerostream_broker_errors_total 1\n"));
        assert!(prom.contains("aerostream_broker_active_connections 1\n"));
        assert!(prom.contains("aerostream_broker_partitions 1\n"));
        assert!(prom.contains("aerostream_broker_fd_pool_open 1\n"));
        assert!(prom.contains("aerostream_broker_fd_pool_hits_total 1\n"));
        assert!(prom.contains("aerostream_broker_fd_pool_misses_total 1\n"));

        // Unknown path -> 404 Not Found
        let not_found = http_request(addr, "GET /unknown HTTP/1.1\r\nHost: localhost\r\n\r\n").await;
        assert!(not_found.starts_with("HTTP/1.1 404 Not Found\r\n"), "got: {not_found}");

        // Non-GET/HEAD -> 405 Method Not Allowed
        let method_not_allowed = http_request(addr, "POST /metrics HTTP/1.1\r\nHost: localhost\r\n\r\n").await;
        assert!(method_not_allowed.starts_with("HTTP/1.1 405 Method Not Allowed\r\n"), "got: {method_not_allowed}");

        handle.abort();
    }
}
