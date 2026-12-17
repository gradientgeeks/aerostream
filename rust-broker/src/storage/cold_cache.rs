//! Bounded local LRU read-through cache for remote tiered-storage segments.
//!
//! When a read requests an offset older than local active/retained segments and not present in
//! `cold_dir`, `ColdSegmentCache` fetches the sealed `.log` and `.idx` files from the configured
//! `TieredStorageProvider`, persists them atomically into the local cache directory, and evicts
//! least-recently-used cached segments whenever total cached bytes exceed `max_bytes`.

use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::future::Future;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use tracing::{debug, warn};

use super::offloader::OffloadTask;
use super::provider::{StorageError, TieredStorageProvider};

/// Default local read-through cache cap: 512 MiB.
pub const DEFAULT_MAX_COLD_CACHE_BYTES: u64 = 512 * 1024 * 1024;

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct CacheKey {
    topic: String,
    partition: u32,
    base_offset: u64,
}

#[derive(Debug, Clone)]
struct CacheEntry {
    log_path: PathBuf,
    idx_path: PathBuf,
    size_bytes: u64,
    tick: u64,
}

#[derive(Default)]
struct CacheState {
    entries: HashMap<CacheKey, CacheEntry>,
    lru: BTreeMap<u64, CacheKey>,
    total_bytes: u64,
    tick: u64,
}

/// Snapshot of cold cache statistics (useful for tests and observability).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ColdCacheStats {
    pub entries: usize,
    pub total_bytes: u64,
    pub hits: u64,
    pub misses: u64,
    pub evictions: u64,
}

/// Thread-safe, LRU-bounded local disk cache for remote tiered-storage segments.
pub struct ColdSegmentCache {
    cache_root: PathBuf,
    max_bytes: u64,
    state: Mutex<CacheState>,
    hits: AtomicU64,
    misses: AtomicU64,
    evictions: AtomicU64,
    tmp_seq: AtomicU64,
}

impl ColdSegmentCache {
    pub fn new(cache_root: PathBuf, max_bytes: u64) -> Self {
        Self {
            cache_root,
            max_bytes,
            state: Mutex::new(CacheState::default()),
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
            evictions: AtomicU64::new(0),
            tmp_seq: AtomicU64::new(1),
        }
    }

    pub fn cache_root(&self) -> &Path {
        &self.cache_root
    }

    pub fn max_bytes(&self) -> u64 {
        self.max_bytes
    }

    pub fn stats(&self) -> ColdCacheStats {
        let st = self.state.lock().unwrap();
        ColdCacheStats {
            entries: st.entries.len(),
            total_bytes: st.total_bytes,
            hits: self.hits.load(Ordering::Relaxed),
            misses: self.misses.load(Ordering::Relaxed),
            evictions: self.evictions.load(Ordering::Relaxed),
        }
    }

    fn segment_paths(&self, topic: &str, partition: u32, base_offset: u64) -> (PathBuf, PathBuf) {
        let dir = self
            .cache_root
            .join(topic)
            .join(format!("partition_{}", partition));
        let log_path = dir.join(format!("{:020}.log", base_offset));
        let idx_path = dir.join(format!("{:020}.idx", base_offset));
        (log_path, idx_path)
    }

    /// Looks up a cached segment and marks it most-recently-used on hit.
    pub fn get(&self, topic: &str, partition: u32, base_offset: u64) -> Option<(PathBuf, PathBuf)> {
        let key = CacheKey {
            topic: topic.to_string(),
            partition,
            base_offset,
        };
        let mut st = self.state.lock().unwrap();
        let entry = st.entries.get(&key)?.clone();
        if !entry.log_path.exists() || !entry.idx_path.exists() {
            // Files were deleted externally; clean up stale metadata.
            st.lru.remove(&entry.tick);
            st.total_bytes = st.total_bytes.saturating_sub(entry.size_bytes);
            st.entries.remove(&key);
            return None;
        }
        st.lru.remove(&entry.tick);
        st.tick += 1;
        let new_tick = st.tick;
        st.lru.insert(new_tick, key.clone());
        if let Some(e) = st.entries.get_mut(&key) {
            e.tick = new_tick;
        }
        self.hits.fetch_add(1, Ordering::Relaxed);
        Some((entry.log_path, entry.idx_path))
    }

    /// Atomically writes `.log` and `.idx` bytes into the cache and evicts LRU entries
    /// until `total_bytes <= max_bytes` (preserving the newly inserted segment).
    pub fn put(
        &self,
        topic: &str,
        partition: u32,
        base_offset: u64,
        log_bytes: &[u8],
        idx_bytes: &[u8],
    ) -> io::Result<(PathBuf, PathBuf)> {
        let (log_path, idx_path) = self.segment_paths(topic, partition, base_offset);
        if let Some(parent) = log_path.parent() {
            fs::create_dir_all(parent)?;
        }

        let seq = self.tmp_seq.fetch_add(1, Ordering::Relaxed);
        let tmp_log = log_path.with_extension(format!("log.tmp.{seq}"));
        let tmp_idx = idx_path.with_extension(format!("idx.tmp.{seq}"));

        fs::write(&tmp_log, log_bytes)?;
        if let Err(e) = fs::write(&tmp_idx, idx_bytes) {
            let _ = fs::remove_file(&tmp_log);
            return Err(e);
        }
        if let Err(e) = fs::rename(&tmp_log, &log_path) {
            let _ = fs::remove_file(&tmp_log);
            let _ = fs::remove_file(&tmp_idx);
            return Err(e);
        }
        if let Err(e) = fs::rename(&tmp_idx, &idx_path) {
            let _ = fs::remove_file(&tmp_idx);
            return Err(e);
        }

        let key = CacheKey {
            topic: topic.to_string(),
            partition,
            base_offset,
        };
        let size_bytes = (log_bytes.len() + idx_bytes.len()) as u64;

        let mut to_remove: Vec<(PathBuf, PathBuf)> = Vec::new();
        {
            let mut st = self.state.lock().unwrap();
            if let Some(old) = st.entries.remove(&key) {
                st.lru.remove(&old.tick);
                st.total_bytes = st.total_bytes.saturating_sub(old.size_bytes);
            }
            st.tick += 1;
            let t = st.tick;
            st.entries.insert(
                key.clone(),
                CacheEntry {
                    log_path: log_path.clone(),
                    idx_path: idx_path.clone(),
                    size_bytes,
                    tick: t,
                },
            );
            st.lru.insert(t, key.clone());
            st.total_bytes = st.total_bytes.saturating_add(size_bytes);

            // Evict least-recently-used entries until within budget (never evict the just-inserted key).
            while st.total_bytes > self.max_bytes && st.entries.len() > 1 {
                let oldest = st
                    .lru
                    .iter()
                    .find(|(_, k)| *k != &key)
                    .map(|(&tick, k)| (tick, k.clone()));
                let Some((old_tick, old_key)) = oldest else {
                    break;
                };
                st.lru.remove(&old_tick);
                if let Some(evicted) = st.entries.remove(&old_key) {
                    st.total_bytes = st.total_bytes.saturating_sub(evicted.size_bytes);
                    to_remove.push((evicted.log_path, evicted.idx_path));
                    self.evictions.fetch_add(1, Ordering::Relaxed);
                }
            }
        }

        for (lp, ip) in to_remove {
            debug!("[AeroMQ ColdCache] Evicting cached segment {:?} / {:?}", lp, ip);
            let _ = fs::remove_file(lp);
            let _ = fs::remove_file(ip);
        }

        Ok((log_path, idx_path))
    }

    /// Async read-through lookup for the remote segment covering `start_offset`.
    pub async fn fetch_remote_segment_async(
        &self,
        provider: &dyn TieredStorageProvider,
        topic: &str,
        partition: u32,
        start_offset: u64,
    ) -> io::Result<Option<(u64, PathBuf, PathBuf)>> {
        let prefix = format!("tiered/{}/partition_{}/", topic, partition);
        let keys = match provider.list_segments(&prefix).await {
            Ok(k) => k,
            Err(StorageError::NotFound(_)) => return Ok(None),
            Err(e) => {
                warn!(
                    "[AeroMQ ColdCache] Failed to list remote segments for {}/partition_{}: {}",
                    topic, partition, e
                );
                return Err(io::Error::new(io::ErrorKind::Other, e.to_string()));
            }
        };

        let mut base_offsets: Vec<u64> = keys
            .iter()
            .filter_map(|k| parse_segment_base_offset(k))
            .collect();
        if base_offsets.is_empty() {
            return Ok(None);
        }
        base_offsets.sort_unstable();
        base_offsets.dedup();

        let idx = base_offsets.partition_point(|&b| b <= start_offset);
        if idx == 0 {
            return Ok(None);
        }
        let base_offset = base_offsets[idx - 1];

        // Cache hit: serve directly from local cold cache without downloading again.
        if let Some((log_path, idx_path)) = self.get(topic, partition, base_offset) {
            return Ok(Some((base_offset, log_path, idx_path)));
        }

        // Cache miss: download .log and .idx from remote tiered storage.
        self.misses.fetch_add(1, Ordering::Relaxed);
        let log_key = OffloadTask::segment_key(topic, partition, base_offset, "log");
        let idx_key = OffloadTask::segment_key(topic, partition, base_offset, "idx");

        let log_bytes = match provider.get_segment(&log_key).await {
            Ok(b) => b,
            Err(StorageError::NotFound(_)) => return Ok(None),
            Err(e) => return Err(io::Error::new(io::ErrorKind::Other, e.to_string())),
        };
        let idx_bytes = match provider.get_segment(&idx_key).await {
            Ok(b) => b,
            Err(StorageError::NotFound(_)) => return Ok(None),
            Err(e) => return Err(io::Error::new(io::ErrorKind::Other, e.to_string())),
        };

        let (log_path, idx_path) = self.put(topic, partition, base_offset, &log_bytes, &idx_bytes)?;
        debug!(
            "[AeroMQ ColdCache] Fetched remote segment {}/partition_{} base_offset={} ({} + {} bytes) from '{}'",
            topic,
            partition,
            base_offset,
            log_bytes.len(),
            idx_bytes.len(),
            provider.provider_name()
        );
        Ok(Some((base_offset, log_path, idx_path)))
    }

    /// Synchronous wrapper around `fetch_remote_segment_async` for use in `PartitionLog` read paths.
    pub fn fetch_remote_segment(
        self: &Arc<Self>,
        provider: Arc<dyn TieredStorageProvider>,
        topic: &str,
        partition: u32,
        start_offset: u64,
    ) -> io::Result<Option<(u64, PathBuf, PathBuf)>> {
        let cache = Arc::clone(self);
        let topic = topic.to_string();
        block_on_tiered(async move {
            cache
                .fetch_remote_segment_async(provider.as_ref(), &topic, partition, start_offset)
                .await
        })
    }
}

fn parse_segment_base_offset(key: &str) -> Option<u64> {
    let filename = key.rsplit('/').next()?;
    let stem = filename.strip_suffix(".log")?;
    if stem.len() != 20 {
        return None;
    }
    stem.parse::<u64>().ok()
}

/// Runs an async tiered-storage future from a synchronous call site without panicking on either
/// multi-thread or current-thread Tokio runtimes.
fn block_on_tiered<F, T>(fut: F) -> io::Result<T>
where
    F: Future<Output = io::Result<T>> + Send + 'static,
    T: Send + 'static,
{
    match tokio::runtime::Handle::try_current() {
        Ok(handle) if handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread => {
            tokio::task::block_in_place(|| handle.block_on(fut))
        }
        Ok(_) => {
            // Current-thread runtime (e.g. `#[tokio::test]`): run on a helper thread with its own runtime.
            std::thread::spawn(move || {
                let rt = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()?;
                rt.block_on(fut)
            })
            .join()
            .map_err(|_| io::Error::new(io::ErrorKind::Other, "tiered storage helper thread panicked"))?
        }
        Err(_) => {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()?;
            rt.block_on(fut)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn cold_cache_lru_evicts_oldest_when_exceeding_max_bytes() {
        let dir = tempdir().unwrap();
        // Each segment below is 100 + 20 = 120 bytes; cap at 250 bytes -> max 2 segments.
        let cache = ColdSegmentCache::new(dir.path().join("cache"), 250);

        let (l0, i0) = cache.put("orders", 0, 0, &[1u8; 100], &[0u8; 20]).unwrap();
        let (l1, i1) = cache.put("orders", 0, 10, &[2u8; 100], &[0u8; 20]).unwrap();
        assert_eq!(cache.stats().entries, 2);
        assert_eq!(cache.stats().total_bytes, 240);
        assert_eq!(cache.stats().evictions, 0);

        // Touch segment 0 so segment 1 becomes the LRU victim.
        assert!(cache.get("orders", 0, 0).is_some());
        assert_eq!(cache.stats().hits, 1);

        // Insert segment 20 -> total would be 360 > 250, so segment 10 must be evicted.
        let (l2, i2) = cache.put("orders", 0, 20, &[3u8; 100], &[0u8; 20]).unwrap();
        let st = cache.stats();
        assert_eq!(st.entries, 2);
        assert_eq!(st.total_bytes, 240);
        assert_eq!(st.evictions, 1);

        assert!(l0.exists() && i0.exists(), "touched segment 0 should remain");
        assert!(!l1.exists() && !i1.exists(), "LRU segment 10 should be evicted from disk");
        assert!(l2.exists() && i2.exists(), "newly inserted segment 20 should exist");
    }
}
