//! Iceberg topics: tails topic partitions, converts records to Parquet,
//! and commits Iceberg v2 table metadata snapshots to object storage.

use serde::Deserialize;

#[derive(Debug, Clone, Deserialize)]
#[serde(default)]
pub struct IcebergTopicConfig {
    pub name: String,
    /// `key_value` (default) or `json` (unpack top-level fields of a JSON value
    /// into typed columns listed in `json_fields`).
    pub mode: String,
    /// For `json` mode: entries like `user_id:long`, `name:string`, `amount:double`, `ok:boolean`.
    pub json_fields: Vec<String>,
}

impl Default for IcebergTopicConfig {
    fn default() -> Self {
        Self { name: String::new(), mode: "key_value".into(), json_fields: vec![] }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default)]
pub struct IcebergConfig {
    pub enabled: bool,
    /// `file:///abs/dir`, a bare directory path, or `s3://bucket/prefix`
    /// (S3 uses the broker's `[tiered_storage.s3]` credentials/endpoint).
    pub warehouse: String,
    pub namespace: String,
    pub commit_interval_secs: u64,
    pub max_rows_per_commit: usize,
    /// Parquet compression codec: `uncompressed` (default), `snappy`, or `zstd`.
    pub compression: String,
    /// Optional snapshot retention cap (max snapshots kept per table).
    pub max_snapshots: Option<usize>,
    /// Optional snapshot retention age in milliseconds.
    pub max_snapshot_age_ms: Option<i64>,
    /// Optional Iceberg REST Catalog base URL (e.g. `http://127.0.0.1:8181`).
    pub rest_catalog_url: Option<String>,
    /// Optional Bearer token for the Iceberg REST Catalog.
    pub rest_catalog_token: Option<String>,
    pub topics: Vec<IcebergTopicConfig>,
}

impl Default for IcebergConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            warehouse: "./data/warehouse".into(),
            namespace: "aerostream".into(),
            commit_interval_secs: 60,
            max_rows_per_commit: 100_000,
            compression: "uncompressed".into(),
            max_snapshots: None,
            max_snapshot_age_ms: None,
            rest_catalog_url: None,
            rest_catalog_token: None,
            topics: vec![],
        }
    }
}

#[cfg(feature = "iceberg")]
pub mod avro;
#[cfg(feature = "iceberg")]
pub mod jsonlite;
#[cfg(feature = "iceberg")]
pub mod parquet;
#[cfg(feature = "iceberg")]
pub mod rest_catalog;
#[cfg(feature = "iceberg")]
pub mod table;

#[cfg(feature = "iceberg")]
mod manager;
#[cfg(feature = "iceberg")]
#[allow(unused_imports)]
pub use manager::{build_columns, IcebergManager, TopicStatus};
