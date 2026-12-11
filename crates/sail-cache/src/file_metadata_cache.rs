// SPDX-License-Identifier: Apache-2.0

use std::sync::RwLock;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use datafusion::common::{HashMap, Result, TableReference};
use datafusion::execution::cache::cache_manager::CachedFileMetadataEntry;
use datafusion::execution::cache::{Cache as DataFusionCache, CacheEntryInfo, CacheValue};
use log::debug;
use moka::policy::EvictionPolicy;
use moka::sync::Cache;
use object_store::path::Path;

#[derive(Clone)]
struct CachedEntry {
    value: CachedFileMetadataEntry,
    inserted_at: Instant,
}

pub struct MokaFileMetadataCache {
    size_limit: AtomicUsize,
    ttl: RwLock<Option<Duration>>,
    metadata: RwLock<Cache<Path, CachedEntry>>,
}

impl MokaFileMetadataCache {
    const NAME: &'static str = "MokaFileMetadataCache";

    fn build_cache(size_limit: Option<u64>) -> Cache<Path, CachedEntry> {
        let mut builder = Cache::builder().eviction_policy(EvictionPolicy::lru());
        if let Some(size_limit) = size_limit {
            debug!(
                "Setting size limit for {} to {size_limit} byte(s)",
                Self::NAME
            );
            builder = builder
                .weigher(|_key: &Path, entry: &CachedEntry| -> u32 {
                    u32::try_from(entry.value.file_metadata.memory_size()).unwrap_or(u32::MAX)
                })
                .max_capacity(size_limit);
        } else {
            debug!("No size limit set for {}", Self::NAME);
        }
        builder.build()
    }

    pub fn new(ttl: Option<u64>, size_limit: Option<u64>) -> Self {
        let ttl = ttl.map(Duration::from_secs);
        if let Some(ttl) = ttl {
            debug!("Setting TTL for {} to {ttl:?}", Self::NAME);
        }
        let limit = size_limit
            .map(|size| usize::try_from(size).unwrap_or(usize::MAX))
            .unwrap_or(usize::MAX);

        Self {
            size_limit: AtomicUsize::new(limit),
            ttl: RwLock::new(ttl),
            metadata: RwLock::new(Self::build_cache(size_limit)),
        }
    }

    fn current_ttl(&self) -> Option<Duration> {
        *self.ttl.read().unwrap_or_else(|e| e.into_inner())
    }

    fn is_expired(inserted_at: Instant, ttl: Option<Duration>, now: Instant) -> bool {
        ttl.is_some_and(|ttl| now.saturating_duration_since(inserted_at) >= ttl)
    }
}

impl DataFusionCache<Path, CachedFileMetadataEntry> for MokaFileMetadataCache {
    fn get(&self, key: &Path) -> Option<CachedFileMetadataEntry> {
        let ttl = self.current_ttl();
        let metadata = self.metadata.read().unwrap_or_else(|e| e.into_inner());
        let entry = metadata.get(key)?;
        if Self::is_expired(entry.inserted_at, ttl, Instant::now()) {
            metadata.invalidate(key);
            return None;
        }
        Some(entry.value)
    }

    fn put(&self, key: &Path, value: CachedFileMetadataEntry) -> Option<CachedFileMetadataEntry> {
        let ttl = self.current_ttl();
        let limit = self.size_limit.load(Ordering::Relaxed);
        if limit == 0 || ttl == Some(Duration::ZERO) {
            return None;
        }
        let now = Instant::now();
        let metadata = self.metadata.read().unwrap_or_else(|e| e.into_inner());
        let previous = metadata
            .get(key)
            .filter(|entry| !Self::is_expired(entry.inserted_at, ttl, now))
            .map(|entry| entry.value);
        metadata.insert(
            key.clone(),
            CachedEntry {
                value,
                inserted_at: now,
            },
        );
        previous
    }

    fn remove(&self, key: &Path) -> Option<CachedFileMetadataEntry> {
        let ttl = self.current_ttl();
        let metadata = self.metadata.read().unwrap_or_else(|e| e.into_inner());
        metadata
            .remove(key)
            .filter(|entry| !Self::is_expired(entry.inserted_at, ttl, Instant::now()))
            .map(|entry| entry.value)
    }

    fn contains_key(&self, key: &Path) -> bool {
        let ttl = self.current_ttl();
        let metadata = self.metadata.read().unwrap_or_else(|e| e.into_inner());
        match metadata.get(key) {
            Some(entry) if !Self::is_expired(entry.inserted_at, ttl, Instant::now()) => true,
            Some(_) => {
                metadata.invalidate(key);
                false
            }
            None => false,
        }
    }

    fn len(&self) -> usize {
        let metadata = self.metadata.read().unwrap_or_else(|e| e.into_inner());
        metadata.run_pending_tasks();
        metadata.entry_count() as usize
    }

    fn clear(&self) {
        let metadata = self.metadata.read().unwrap_or_else(|e| e.into_inner());
        metadata.invalidate_all();
        for (key, _) in metadata.iter() {
            metadata.invalidate(key.as_ref());
        }
        metadata.run_pending_tasks();
    }

    fn name(&self) -> String {
        Self::NAME.to_string()
    }

    fn cache_limit(&self) -> usize {
        self.size_limit.load(Ordering::Relaxed)
    }

    fn update_cache_limit(&self, limit: usize) {
        self.size_limit.store(limit, Ordering::Relaxed);
        let ttl = self.current_ttl();
        let now = Instant::now();
        let new_cache = Self::build_cache((limit != usize::MAX).then_some(limit as u64));
        let mut metadata = self.metadata.write().unwrap_or_else(|e| e.into_inner());
        if limit > 0 {
            let mut entries: Vec<(Path, CachedEntry)> = metadata
                .iter()
                .filter(|(_, entry)| !Self::is_expired(entry.inserted_at, ttl, now))
                .map(|(k, v)| (k.as_ref().clone(), v))
                .collect();
            // Retain the most recently inserted entries that fit within the new byte limit.
            entries.sort_by(|a, b| b.1.inserted_at.cmp(&a.1.inserted_at));
            let mut used_bytes: usize = 0;
            for (k, v) in entries {
                let entry_bytes = v.value.file_metadata.memory_size();
                if used_bytes.saturating_add(entry_bytes) <= limit {
                    used_bytes = used_bytes.saturating_add(entry_bytes);
                    new_cache.insert(k, v);
                }
            }
        }
        new_cache.run_pending_tasks();
        *metadata = new_cache;
    }

    fn cache_ttl(&self) -> Option<Duration> {
        self.current_ttl()
    }

    fn update_cache_ttl(&self, ttl: Option<Duration>) {
        debug!("Updating TTL for {} to {ttl:?}", Self::NAME);
        {
            let mut guard = self.ttl.write().unwrap_or_else(|e| e.into_inner());
            *guard = ttl;
        }
        if let Some(ttl) = ttl {
            let now = Instant::now();
            let metadata = self.metadata.read().unwrap_or_else(|e| e.into_inner());
            for (key, entry) in metadata.iter() {
                if Self::is_expired(entry.inserted_at, Some(ttl), now) {
                    metadata.invalidate(key.as_ref());
                }
            }
            metadata.run_pending_tasks();
        }
    }

    fn drop_table_entries(&self, _table_ref: &TableReference) -> Result<()> {
        Ok(())
    }

    fn list_entries(&self) -> HashMap<Path, CacheEntryInfo<CachedFileMetadataEntry>> {
        let ttl = self.current_ttl();
        let now = Instant::now();
        let metadata = self.metadata.read().unwrap_or_else(|e| e.into_inner());
        metadata
            .iter()
            .filter_map(|(path, entry)| {
                if Self::is_expired(entry.inserted_at, ttl, now) {
                    metadata.invalidate(path.as_ref());
                    return None;
                }
                Some((
                    path.as_ref().clone(),
                    CacheEntryInfo {
                        size_bytes: entry.value.size(),
                        value: entry.value,
                        hits: 0,
                        expires: None,
                    },
                ))
            })
            .collect()
    }
}

#[expect(clippy::unwrap_used)]
#[cfg(test)]
mod tests {
    use std::any::Any;
    use std::sync::Arc;

    use chrono::DateTime;
    use datafusion::execution::cache::cache_manager::FileMetadata;
    use object_store::ObjectMeta;
    use object_store::path::Path;

    use super::*;

    pub struct TestFileMetadata {
        metadata: String,
    }

    impl FileMetadata for TestFileMetadata {
        fn as_any(&self) -> &dyn Any {
            self
        }

        fn memory_size(&self) -> usize {
            self.metadata.len()
        }

        fn extra_info(&self) -> HashMap<String, String> {
            HashMap::new()
        }
    }

    #[test]
    fn test_file_metadata_cache() {
        let object_meta = ObjectMeta {
            location: Path::from("test"),
            last_modified: DateTime::parse_from_rfc3339("2025-07-29T12:12:12+00:00")
                .unwrap()
                .into(),
            size: 1024,
            e_tag: None,
            version: None,
        };

        let file_metadata: Arc<dyn FileMetadata> = Arc::new(TestFileMetadata {
            metadata: "retrieved_metadata".to_owned(),
        });
        let entry = CachedFileMetadataEntry::new(object_meta.clone(), Arc::clone(&file_metadata));

        let cache = MokaFileMetadataCache::new(None, None);
        assert!(cache.get(&object_meta.location).is_none());

        // put
        cache.put(&object_meta.location, entry.clone());

        // get and contains of a valid entry
        assert!(cache.contains_key(&object_meta.location));
        let value = cache.get(&object_meta.location);
        assert!(value.is_some());
        let cached_entry = value.unwrap();
        assert!(cached_entry.is_valid_for(&object_meta));
        let test_meta = Arc::downcast::<TestFileMetadata>(cached_entry.file_metadata);
        assert!(test_meta.is_ok());
        assert_eq!(test_meta.unwrap().metadata, "retrieved_metadata");

        // different file
        let mut object_meta2 = object_meta.clone();
        object_meta2.location = Path::from("test2");
        assert!(cache.get(&object_meta2.location).is_none());
        assert!(!cache.contains_key(&object_meta2.location));

        // remove
        cache.remove(&object_meta.location);
        assert!(cache.get(&object_meta.location).is_none());
        assert!(!cache.contains_key(&object_meta.location));
    }

    fn make_entry(path: &str, payload: &str) -> (Path, CachedFileMetadataEntry) {
        let object_meta = ObjectMeta {
            location: Path::from(path),
            last_modified: DateTime::parse_from_rfc3339("2025-07-29T12:12:12+00:00")
                .unwrap()
                .into(),
            size: 1024,
            e_tag: None,
            version: None,
        };
        let file_metadata: Arc<dyn FileMetadata> = Arc::new(TestFileMetadata {
            metadata: payload.to_owned(),
        });
        let entry = CachedFileMetadataEntry::new(object_meta.clone(), file_metadata);
        (object_meta.location, entry)
    }

    #[test]
    fn test_file_metadata_cache_dynamic_limit_and_ttl() {
        let cache = MokaFileMetadataCache::new(None, Some(100));
        assert_eq!(cache.cache_limit(), 100);
        assert_eq!(cache.cache_ttl(), None);

        // Each entry has memory_size() == 10 bytes.
        let (k1, e1) = make_entry("f1.parquet", "0123456789");
        let (k2, e2) = make_entry("f2.parquet", "0123456789");
        let (k3, e3) = make_entry("f3.parquet", "0123456789");

        cache.put(&k1, e1);
        std::thread::sleep(Duration::from_millis(2));
        cache.put(&k2, e2);
        std::thread::sleep(Duration::from_millis(2));
        cache.put(&k3, e3);
        assert_eq!(cache.len(), 3);

        // Shrink to 20 bytes: evicts oldest (k1), retains k2 and k3.
        cache.update_cache_limit(20);
        assert_eq!(cache.cache_limit(), 20);
        assert_eq!(cache.len(), 2);
        assert!(!cache.contains_key(&k1));
        assert!(cache.contains_key(&k2));
        assert!(cache.contains_key(&k3));

        // Tighten TTL to 0: immediately evicts all entries.
        cache.update_cache_ttl(Some(Duration::ZERO));
        assert_eq!(cache.cache_ttl(), Some(Duration::ZERO));
        assert_eq!(cache.len(), 0);
        assert!(cache.get(&k2).is_none());
        assert!(cache.get(&k3).is_none());
    }
}
