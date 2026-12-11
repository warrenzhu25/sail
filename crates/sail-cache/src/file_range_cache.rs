// SPDX-License-Identifier: Apache-2.0

//! Bounded LRU cache for immutable Parquet byte ranges fetched from object storage.
//!
//! Entries are keyed by `(scoped_path, file_size, last_modified_nanos, e_tag, version, start, end)`
//! so any file modification, session boundary, or vended-credential rotation automatically
//! isolates or invalidates cached ranges.

use std::ops::Range;
use std::sync::RwLock;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use bytes::Bytes;
use log::debug;
use moka::policy::EvictionPolicy;
use moka::sync::Cache;
use object_store::ObjectMeta;
use object_store::path::Path;
use sail_common_datafusion::extension::SessionExtension;

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct FileRangeCacheKey {
    scoped_path: Path,
    file_size: u64,
    last_modified_nanos: i64,
    e_tag: Option<String>,
    version: Option<String>,
    start: u64,
    end: u64,
}

impl FileRangeCacheKey {
    pub(crate) fn new(scoped_path: &Path, meta: &ObjectMeta, range: &Range<u64>) -> Self {
        Self {
            scoped_path: scoped_path.clone(),
            file_size: meta.size,
            last_modified_nanos: meta.last_modified.timestamp_nanos_opt().unwrap_or_else(|| {
                meta.last_modified
                    .timestamp_millis()
                    .saturating_mul(1_000_000)
            }),
            e_tag: meta.e_tag.clone(),
            version: meta.version.clone(),
            start: range.start,
            end: range.end,
        }
    }
}

#[derive(Debug, Clone)]
struct CachedRangeEntry {
    bytes: Bytes,
    inserted_at: Instant,
}

#[derive(Debug)]
pub struct MokaFileRangeCache {
    size_limit: AtomicUsize,
    ttl: RwLock<Option<Duration>>,
    max_entry_size: Option<usize>,
    cache: RwLock<Cache<FileRangeCacheKey, CachedRangeEntry>>,
}

impl SessionExtension for MokaFileRangeCache {
    fn name() -> &'static str {
        "file range cache"
    }
}

impl MokaFileRangeCache {
    const NAME: &'static str = "MokaFileRangeCache";

    fn entry_weight(bytes: &Bytes) -> u32 {
        u32::try_from(bytes.len()).unwrap_or(u32::MAX).max(1)
    }

    fn build_cache(size_limit: Option<u64>) -> Cache<FileRangeCacheKey, CachedRangeEntry> {
        let mut builder = Cache::builder().eviction_policy(EvictionPolicy::lru());
        if let Some(size_limit) = size_limit {
            debug!(
                "Setting size limit for {} to {size_limit} byte(s)",
                Self::NAME
            );
            builder = builder
                .weigher(|_key: &FileRangeCacheKey, entry: &CachedRangeEntry| -> u32 {
                    Self::entry_weight(&entry.bytes)
                })
                .max_capacity(size_limit);
        } else {
            debug!("No size limit set for {}", Self::NAME);
        }
        builder.build()
    }

    pub fn new(ttl: Option<u64>, size_limit: Option<u64>, max_entry_size: Option<u64>) -> Self {
        let ttl = ttl.map(Duration::from_secs);
        if let Some(ttl) = ttl {
            debug!("Setting TTL for {} to {ttl:?}", Self::NAME);
        }
        let limit = size_limit
            .map(|size| usize::try_from(size).unwrap_or(usize::MAX))
            .unwrap_or(usize::MAX);
        let max_entry_size = max_entry_size.and_then(|v| usize::try_from(v).ok());
        Self {
            size_limit: AtomicUsize::new(limit),
            ttl: RwLock::new(ttl),
            max_entry_size,
            cache: RwLock::new(Self::build_cache(size_limit)),
        }
    }

    fn current_ttl(&self) -> Option<Duration> {
        *self.ttl.read().unwrap_or_else(|e| e.into_inner())
    }

    fn is_expired(inserted_at: Instant, ttl: Option<Duration>, now: Instant) -> bool {
        ttl.is_some_and(|ttl| now.saturating_duration_since(inserted_at) >= ttl)
    }

    pub fn cache_limit(&self) -> usize {
        self.size_limit.load(Ordering::Relaxed)
    }

    pub fn cache_ttl(&self) -> Option<Duration> {
        self.current_ttl()
    }

    pub fn len(&self) -> usize {
        let cache = self.cache.read().unwrap_or_else(|e| e.into_inner());
        cache.run_pending_tasks();
        cache.entry_count() as usize
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn update_cache_limit(&self, limit: usize) {
        self.size_limit.store(limit, Ordering::Relaxed);
        let ttl = self.current_ttl();
        let now = Instant::now();
        let new_cache = Self::build_cache((limit != usize::MAX).then_some(limit as u64));
        let mut cache = self.cache.write().unwrap_or_else(|e| e.into_inner());
        if limit > 0 {
            let mut entries: Vec<(FileRangeCacheKey, CachedRangeEntry)> = cache
                .iter()
                .filter(|(_, entry)| !Self::is_expired(entry.inserted_at, ttl, now))
                .map(|(k, v)| (k.as_ref().clone(), v))
                .collect();
            // Retain the most recently inserted entries that fit within the new byte limit.
            entries.sort_by(|a, b| b.1.inserted_at.cmp(&a.1.inserted_at));
            let mut used_bytes: usize = 0;
            for (k, v) in entries {
                let entry_bytes = Self::entry_weight(&v.bytes) as usize;
                if used_bytes.saturating_add(entry_bytes) <= limit {
                    used_bytes = used_bytes.saturating_add(entry_bytes);
                    new_cache.insert(k, v);
                }
            }
        }
        new_cache.run_pending_tasks();
        *cache = new_cache;
    }

    pub fn update_cache_ttl(&self, ttl: Option<Duration>) {
        debug!("Updating TTL for {} to {ttl:?}", Self::NAME);
        {
            let mut guard = self.ttl.write().unwrap_or_else(|e| e.into_inner());
            *guard = ttl;
        }
        if let Some(ttl) = ttl {
            let now = Instant::now();
            let cache = self.cache.read().unwrap_or_else(|e| e.into_inner());
            for (key, entry) in cache.iter() {
                if Self::is_expired(entry.inserted_at, Some(ttl), now) {
                    cache.invalidate(key.as_ref());
                }
            }
            cache.run_pending_tasks();
        }
    }

    pub(crate) fn get(&self, key: &FileRangeCacheKey) -> Option<Bytes> {
        let ttl = self.current_ttl();
        let cache = self.cache.read().unwrap_or_else(|e| e.into_inner());
        let entry = cache.get(key)?;
        if Self::is_expired(entry.inserted_at, ttl, Instant::now()) {
            cache.invalidate(key);
            return None;
        }
        Some(entry.bytes)
    }

    pub(crate) fn insert(&self, key: FileRangeCacheKey, bytes: Bytes) {
        let ttl = self.current_ttl();
        if self.size_limit.load(Ordering::Relaxed) == 0 || ttl == Some(Duration::ZERO) {
            return;
        }
        if self.max_entry_size.is_none_or(|limit| bytes.len() <= limit) {
            // Copy into an independently sized buffer so coalesced/batched reads do not retain
            // a larger backing allocation beyond what the cache weigher accounts for.
            let cache = self.cache.read().unwrap_or_else(|e| e.into_inner());
            cache.insert(
                key,
                CachedRangeEntry {
                    bytes: Bytes::copy_from_slice(&bytes),
                    inserted_at: Instant::now(),
                },
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use chrono::Utc;

    use super::*;

    fn meta_with(e_tag: Option<&str>, version: Option<&str>) -> ObjectMeta {
        ObjectMeta {
            location: Path::from("warehouse/t/part-0.parquet"),
            last_modified: Utc::now(),
            size: 16,
            e_tag: e_tag.map(str::to_string),
            version: version.map(str::to_string),
        }
    }

    #[test]
    fn key_distinguishes_version_and_etag() {
        let path = Path::from("s3://bucket/warehouse/t/part-0.parquet");
        let meta_v1 = meta_with(None, Some("v1"));
        let mut meta_v2 = meta_v1.clone();
        meta_v2.version = Some("v2".to_string());
        let mut meta_etag = meta_v1.clone();
        meta_etag.e_tag = Some("e1".to_string());

        let k1 = FileRangeCacheKey::new(&path, &meta_v1, &(0..4));
        let k2 = FileRangeCacheKey::new(&path, &meta_v2, &(0..4));
        let k3 = FileRangeCacheKey::new(&path, &meta_etag, &(0..4));

        assert_ne!(k1, k2);
        assert_ne!(k1, k3);
        assert_ne!(k2, k3);
    }

    #[test]
    fn zero_byte_entries_have_positive_weight() {
        let cache = MokaFileRangeCache::new(None, Some(2), None);
        let path = Path::from("s3://bucket/warehouse/t/part-0.parquet");
        let meta = meta_with(Some("e1"), None);

        for start in 0..5u64 {
            let key = FileRangeCacheKey::new(&path, &meta, &(start..start));
            cache.insert(key, Bytes::new());
        }
        {
            let inner = cache.cache.read().unwrap_or_else(|e| e.into_inner());
            inner.run_pending_tasks();
            assert!(inner.weighted_size() <= 2);
            assert!(inner.entry_count() <= 2);
        }
    }

    #[test]
    fn dynamic_limit_and_ttl_updates_evict_immediately() {
        let cache = MokaFileRangeCache::new(None, Some(30), None);
        assert_eq!(cache.cache_limit(), 30);
        assert_eq!(cache.cache_ttl(), None);

        let path = Path::from("s3://bucket/warehouse/t/part-0.parquet");
        let meta = meta_with(Some("e1"), None);
        let k1 = FileRangeCacheKey::new(&path, &meta, &(0..10));
        let k2 = FileRangeCacheKey::new(&path, &meta, &(10..20));
        let k3 = FileRangeCacheKey::new(&path, &meta, &(20..30));

        cache.insert(k1.clone(), Bytes::from_static(b"0123456789"));
        std::thread::sleep(Duration::from_millis(2));
        cache.insert(k2.clone(), Bytes::from_static(b"abcdefghij"));
        std::thread::sleep(Duration::from_millis(2));
        cache.insert(k3.clone(), Bytes::from_static(b"klmnopqrst"));
        assert_eq!(cache.len(), 3);

        // Shrink to 20 bytes: evicts oldest (k1), keeps k2 and k3.
        cache.update_cache_limit(20);
        assert_eq!(cache.cache_limit(), 20);
        assert_eq!(cache.len(), 2);
        assert!(cache.get(&k1).is_none());
        assert!(cache.get(&k2).is_some());
        assert!(cache.get(&k3).is_some());

        // Dynamic TTL expires stale entries immediately.
        std::thread::sleep(Duration::from_millis(20));
        cache.update_cache_ttl(Some(Duration::from_millis(10)));
        assert_eq!(cache.cache_ttl(), Some(Duration::from_millis(10)));
        assert!(cache.get(&k2).is_none());
        assert!(cache.get(&k3).is_none());
        assert!(cache.is_empty());
    }
}
