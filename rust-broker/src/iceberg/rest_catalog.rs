//! Optional Iceberg REST Catalog client (Apache Iceberg REST OpenAPI v1).
//! Supports loading table metadata (`GET /v1/namespaces/{ns}/tables/{table}`) and
//! optimistic-concurrency commits (`POST /v1/namespaces/{ns}/tables/{table}` with
//! `assert-ref-snapshot-id`) with automatic retry on HTTP 409 Conflict.

#![allow(dead_code)]

use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use super::jsonlite::Json;
use super::table::SnapshotInfo;

#[derive(Debug, Clone)]
pub struct RestCatalogConfig {
    /// Base URL, e.g. `http://127.0.0.1:8181`.
    pub base_url: String,
    /// Optional OAuth2 / Bearer token.
    pub token: Option<String>,
    /// Max retry attempts on HTTP 409 Conflict (default 3).
    pub max_retries: usize,
    /// Delay between conflict retries in milliseconds (default 50).
    pub retry_backoff_ms: u64,
}

impl RestCatalogConfig {
    pub fn new(base_url: impl Into<String>) -> Self {
        Self {
            base_url: base_url.into(),
            token: None,
            max_retries: 3,
            retry_backoff_ms: 50,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CatalogError {
    /// HTTP 409 Conflict — another writer committed concurrently.
    Conflict(String),
    /// HTTP 404 Not Found.
    NotFound(String),
    /// Any other non-2xx HTTP status.
    Http(u16, String),
    /// Network / URL / JSON parsing error.
    Transport(String),
}

impl std::fmt::Display for CatalogError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            CatalogError::Conflict(m) => write!(f, "catalog conflict (409): {}", m),
            CatalogError::NotFound(m) => write!(f, "catalog not found (404): {}", m),
            CatalogError::Http(code, m) => write!(f, "catalog HTTP {}: {}", code, m),
            CatalogError::Transport(m) => write!(f, "catalog transport error: {}", m),
        }
    }
}

impl std::error::Error for CatalogError {}

/// Builds an Iceberg REST Catalog `CommitTableRequest` JSON payload with an
/// `assert-ref-snapshot-id` optimistic-concurrency requirement and
/// `add-snapshot` + `set-snapshot-ref` updates.
pub fn build_commit_payload(
    expected_snapshot_id: Option<i64>,
    snapshot: &SnapshotInfo,
    metadata_location: Option<&str>,
) -> Json {
    let mut req_fields = vec![
        ("type", Json::s("assert-ref-snapshot-id")),
        ("ref", Json::s("main")),
        (
            "snapshot-id",
            expected_snapshot_id.map(Json::Int).unwrap_or(Json::Null),
        ),
    ];
    let _ = &mut req_fields;

    let mut snap_fields = vec![
        ("snapshot-id", Json::Int(snapshot.id)),
        ("sequence-number", Json::Int(snapshot.seq)),
        ("timestamp-ms", Json::Int(snapshot.ts_ms)),
        ("manifest-list", Json::s(&snapshot.manifest_list)),
        (
            "summary",
            Json::obj(vec![
                ("operation", Json::s("append")),
                ("added-data-files", Json::Str(snapshot.added_files.to_string())),
                ("added-records", Json::Str(snapshot.added_records.to_string())),
                ("total-records", Json::Str(snapshot.total_records.to_string())),
            ]),
        ),
        ("schema-id", Json::Int(0)),
    ];
    if let Some(p) = snapshot.parent {
        snap_fields.insert(1, ("parent-snapshot-id", Json::Int(p)));
    }

    let mut updates = vec![
        Json::obj(vec![
            ("action", Json::s("add-snapshot")),
            ("snapshot", Json::obj(snap_fields)),
        ]),
        Json::obj(vec![
            ("action", Json::s("set-snapshot-ref")),
            ("ref-name", Json::s("main")),
            ("type", Json::s("branch")),
            ("snapshot-id", Json::Int(snapshot.id)),
        ]),
    ];
    if let Some(loc) = metadata_location {
        updates.push(Json::obj(vec![
            ("action", Json::s("set-properties")),
            (
                "updates",
                Json::obj(vec![("aerostream.metadata-location", Json::s(loc))]),
            ),
        ]));
    }

    Json::obj(vec![
        ("requirements", Json::Arr(vec![Json::obj(req_fields)])),
        ("updates", Json::Arr(updates)),
    ])
}

/// Extracts `metadata.current-snapshot-id` (or top-level `current-snapshot-id`) from a
/// `LoadTableResponse` JSON object.
pub fn extract_current_snapshot_id(resp: &Json) -> Option<i64> {
    let meta = resp.get("metadata").unwrap_or(resp);
    meta.get("current-snapshot-id")
        .and_then(|v| v.as_i64())
        .filter(|&id| id >= 0)
}

pub struct RestCatalogClient {
    cfg: RestCatalogConfig,
}

impl RestCatalogClient {
    pub fn new(cfg: RestCatalogConfig) -> Self {
        Self { cfg }
    }

    /// Parses `http://host:port[/prefix]` into `(host_header, tcp_addr, base_path)`.
    fn parse_base_url(&self) -> Result<(String, String, String), CatalogError> {
        let raw = self.cfg.base_url.trim_end_matches('/');
        let rest = raw
            .strip_prefix("http://")
            .ok_or_else(|| CatalogError::Transport(format!("unsupported URL scheme in {:?}", raw)))?;
        let (host_port, base_path) = match rest.find('/') {
            Some(i) => (&rest[..i], rest[i..].to_string()),
            None => (rest, String::new()),
        };
        let tcp_addr = if host_port.contains(':') {
            host_port.to_string()
        } else {
            format!("{}:80", host_port)
        };
        Ok((host_port.to_string(), tcp_addr, base_path))
    }

    async fn request(
        &self,
        method: &str,
        path: &str,
        body: Option<&str>,
    ) -> Result<(u16, String), CatalogError> {
        let (host_header, tcp_addr, base_path) = self.parse_base_url()?;
        let full_path = format!("{}{}", base_path, path);

        let mut stream = TcpStream::connect(&tcp_addr)
            .await
            .map_err(|e| CatalogError::Transport(format!("connect {}: {}", tcp_addr, e)))?;

        let body_bytes = body.map(|s| s.as_bytes()).unwrap_or(&[]);
        let mut req = format!(
            "{} {} HTTP/1.1\r\nHost: {}\r\nConnection: close\r\nAccept: application/json\r\n",
            method, full_path, host_header
        );
        if let Some(tok) = &self.cfg.token {
            req.push_str(&format!("Authorization: Bearer {}\r\n", tok));
        }
        if body.is_some() {
            req.push_str("Content-Type: application/json\r\n");
            req.push_str(&format!("Content-Length: {}\r\n", body_bytes.len()));
        }
        req.push_str("\r\n");

        stream
            .write_all(req.as_bytes())
            .await
            .map_err(|e| CatalogError::Transport(e.to_string()))?;
        if !body_bytes.is_empty() {
            stream
                .write_all(body_bytes)
                .await
                .map_err(|e| CatalogError::Transport(e.to_string()))?;
        }
        stream
            .flush()
            .await
            .map_err(|e| CatalogError::Transport(e.to_string()))?;

        let mut raw_resp = Vec::new();
        stream
            .read_to_end(&mut raw_resp)
            .await
            .map_err(|e| CatalogError::Transport(e.to_string()))?;

        let resp_str = String::from_utf8_lossy(&raw_resp);
        let (head, resp_body) = resp_str
            .split_once("\r\n\r\n")
            .ok_or_else(|| CatalogError::Transport("malformed HTTP response".into()))?;
        let status_line = head
            .lines()
            .next()
            .ok_or_else(|| CatalogError::Transport("empty HTTP response".into()))?;
        let status: u16 = status_line
            .split_whitespace()
            .nth(1)
            .and_then(|s| s.parse().ok())
            .ok_or_else(|| CatalogError::Transport(format!("invalid status line: {}", status_line)))?;

        Ok((status, resp_body.to_string()))
    }

    /// Loads table metadata via `GET /v1/namespaces/{ns}/tables/{table}`.
    pub async fn load_table(&self, namespace: &str, table: &str) -> Result<Json, CatalogError> {
        let path = format!("/v1/namespaces/{}/tables/{}", namespace, table);
        let (status, body) = self.request("GET", &path, None).await?;
        match status {
            200 => Json::parse(&body).map_err(CatalogError::Transport),
            404 => Err(CatalogError::NotFound(body)),
            code => Err(CatalogError::Http(code, body)),
        }
    }

    /// Commits a snapshot optimistically via `POST /v1/namespaces/{ns}/tables/{table}`
    /// asserting `assert-ref-snapshot-id == expected_snapshot_id`.
    pub async fn commit_table(
        &self,
        namespace: &str,
        table: &str,
        expected_snapshot_id: Option<i64>,
        snapshot: &SnapshotInfo,
        metadata_location: Option<&str>,
    ) -> Result<Json, CatalogError> {
        let path = format!("/v1/namespaces/{}/tables/{}", namespace, table);
        let payload = build_commit_payload(expected_snapshot_id, snapshot, metadata_location).to_json_string();
        let (status, body) = self.request("POST", &path, Some(&payload)).await?;
        match status {
            200 | 204 => {
                if body.trim().is_empty() {
                    Ok(Json::obj(vec![]))
                } else {
                    Json::parse(&body).map_err(CatalogError::Transport)
                }
            }
            404 => Err(CatalogError::NotFound(body)),
            409 => Err(CatalogError::Conflict(body)),
            code => Err(CatalogError::Http(code, body)),
        }
    }

    /// Commits a snapshot with optimistic-concurrency retry: on HTTP 409 Conflict,
    /// reloads table metadata to refresh `expected_snapshot_id` (and updates `snapshot.parent`)
    /// and retries up to `cfg.max_retries` times.
    pub async fn commit_table_with_retry(
        &self,
        namespace: &str,
        table: &str,
        initial_expected_snapshot_id: Option<i64>,
        snapshot: &SnapshotInfo,
        metadata_location: Option<&str>,
    ) -> Result<Json, CatalogError> {
        let mut expected = initial_expected_snapshot_id;
        let mut snap = snapshot.clone();
        let max_attempts = self.cfg.max_retries + 1;

        for attempt in 0..max_attempts {
            match self
                .commit_table(namespace, table, expected, &snap, metadata_location)
                .await
            {
                Ok(resp) => return Ok(resp),
                Err(CatalogError::Conflict(_)) if attempt + 1 < max_attempts => {
                    if self.cfg.retry_backoff_ms > 0 {
                        tokio::time::sleep(Duration::from_millis(self.cfg.retry_backoff_ms)).await;
                    }
                    let latest = self.load_table(namespace, table).await?;
                    expected = extract_current_snapshot_id(&latest);
                    snap.parent = expected;
                }
                Err(e) => return Err(e),
            }
        }
        Err(CatalogError::Conflict("exceeded max commit retries".into()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use tokio::net::TcpListener;

    fn sample_snapshot(id: i64, parent: Option<i64>) -> SnapshotInfo {
        SnapshotInfo {
            id,
            parent,
            seq: 1,
            ts_ms: 1_700_000_000_000,
            manifest_list: "file:///wh/ns/t/metadata/snap-1.avro".into(),
            added_records: 10,
            added_files: 1,
            total_records: 10,
        }
    }

    #[test]
    fn commit_payload_contains_assert_ref_snapshot_id_and_updates() {
        let snap = sample_snapshot(200, Some(100));
        let payload = build_commit_payload(Some(100), &snap, Some("file:///wh/v2.metadata.json"));
        let reqs = payload.get("requirements").unwrap().as_arr().unwrap();
        assert_eq!(reqs.len(), 1);
        assert_eq!(reqs[0].get("type").unwrap().as_str(), Some("assert-ref-snapshot-id"));
        assert_eq!(reqs[0].get("ref").unwrap().as_str(), Some("main"));
        assert_eq!(reqs[0].get("snapshot-id").unwrap().as_i64(), Some(100));

        let updates = payload.get("updates").unwrap().as_arr().unwrap();
        assert_eq!(updates.len(), 3);
        assert_eq!(updates[0].get("action").unwrap().as_str(), Some("add-snapshot"));
        assert_eq!(updates[1].get("action").unwrap().as_str(), Some("set-snapshot-ref"));
        assert_eq!(updates[1].get("snapshot-id").unwrap().as_i64(), Some(200));
    }

    #[tokio::test]
    async fn rest_catalog_load_and_conflict_retry_succeeds() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let post_attempts = Arc::new(AtomicUsize::new(0));
        let post_attempts_srv = post_attempts.clone();

        let srv = tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else { break };
                let attempts = post_attempts_srv.clone();
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 8192];
                    let n = sock.read(&mut buf).await.unwrap_or(0);
                    let req = String::from_utf8_lossy(&buf[..n]);
                    let first_line = req.lines().next().unwrap_or("");
                    assert!(req.contains("Authorization: Bearer secret-tok"));

                    let (status, body) = if first_line.starts_with("GET /v1/namespaces/ns/tables/events ") {
                        (
                            "200 OK",
                            r#"{"metadata-location":"file:///wh/v2.metadata.json","metadata":{"current-snapshot-id":42}}"#,
                        )
                    } else if first_line.starts_with("POST /v1/namespaces/ns/tables/events ") {
                        let attempt = attempts.fetch_add(1, Ordering::SeqCst);
                        if attempt == 0 {
                            // First commit sees stale snapshot id -> 409 Conflict
                            ("409 Conflict", r#"{"error":{"message":"stale snapshot id"}}"#)
                        } else {
                            // Retry must carry refreshed snapshot-id 42
                            assert!(req.contains("\"snapshot-id\":42"), "retry body: {}", req);
                            (
                                "200 OK",
                                r#"{"metadata-location":"file:///wh/v3.metadata.json","metadata":{"current-snapshot-id":99}}"#,
                            )
                        }
                    } else {
                        ("404 Not Found", r#"{"error":{"message":"not found"}}"#)
                    };

                    let resp = format!(
                        "HTTP/1.1 {}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        status,
                        body.len(),
                        body
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                });
            }
        });

        let mut cfg = RestCatalogConfig::new(format!("http://{}", addr));
        cfg.token = Some("secret-tok".into());
        cfg.max_retries = 2;
        cfg.retry_backoff_ms = 5;
        let client = RestCatalogClient::new(cfg);

        // 1. load_table works
        let loaded = client.load_table("ns", "events").await.unwrap();
        assert_eq!(extract_current_snapshot_id(&loaded), Some(42));

        // 2. commit_table_with_retry recovers from initial 409 Conflict
        let snap = sample_snapshot(99, Some(10));
        let committed = client
            .commit_table_with_retry("ns", "events", Some(10), &snap, Some("file:///wh/v3.metadata.json"))
            .await
            .unwrap();
        assert_eq!(extract_current_snapshot_id(&committed), Some(99));
        assert_eq!(post_attempts.load(Ordering::SeqCst), 2);

        srv.abort();
    }
}
