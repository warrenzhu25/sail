// SPDX-License-Identifier: Apache-2.0

use std::sync::RwLock;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use datafusion::common::{HashMap, Result, TableReference};
use datafusion::execution::cache::cache_manager::CachedFileMetadata;
use datafusion::execution::cache::{
    Cache as DataFusionCache, CacheEntryInfo, CacheValue, TableScopedPath,
};
use log::debug;
use moka::sync::Cache;

#[derive(Clone)]
struct CachedEntry {
    value: CachedFileMetadata,
    inserted_at: Instant,
}

pub struct MokaFileStatisticsCache {
    statistics: RwLock<Cache<TableScopedPath, CachedEntry>>,
    ttl: RwLock<Option<Duration>>,
    max_entries: AtomicUsize,
}

impl MokaFileStatisticsCache {
    const NAME: &'static str = "MokaFileStatisticsCache";

    fn build_cache(max_entries: Option<u64>) -> Cache<TableScopedPath, CachedEntry> {
        let mut builder = Cache::builder();
        if let Some(max_entries) = max_entries {
            debug!(
                "Setting maximum number of entries for {} to {max_entries}",
                Self::NAME
            );
            builder = builder.max_capacity(max_entries);
        }
        builder.build()
    }

    pub fn new(ttl: Option<u64>, max_entries: Option<u64>) -> Self {
        let ttl = ttl.map(Duration::from_secs);
        if let Some(ttl) = ttl {
            debug!("Setting TTL for {} to {ttl:?}", Self::NAME);
        }
        let limit = max_entries
            .map(|limit| usize::try_from(limit).unwrap_or(usize::MAX))
            .unwrap_or(usize::MAX);

        Self {
            statistics: RwLock::new(Self::build_cache(max_entries)),
            ttl: RwLock::new(ttl),
            max_entries: AtomicUsize::new(limit),
        }
    }

    fn current_ttl(&self) -> Option<Duration> {
        *self.ttl.read().unwrap_or_else(|e| e.into_inner())
    }

    fn is_expired(inserted_at: Instant, ttl: Option<Duration>, now: Instant) -> bool {
        ttl.is_some_and(|ttl| now.saturating_duration_since(inserted_at) >= ttl)
    }
}

impl DataFusionCache<TableScopedPath, CachedFileMetadata> for MokaFileStatisticsCache {
    fn get(&self, key: &TableScopedPath) -> Option<CachedFileMetadata> {
        let ttl = self.current_ttl();
        let statistics = self.statistics.read().unwrap_or_else(|e| e.into_inner());
        let entry = statistics.get(key)?;
        if Self::is_expired(entry.inserted_at, ttl, Instant::now()) {
            statistics.invalidate(key);
            return None;
        }
        Some(entry.value)
    }

    fn put(&self, key: &TableScopedPath, value: CachedFileMetadata) -> Option<CachedFileMetadata> {
        let ttl = self.current_ttl();
        if self.max_entries.load(Ordering::Relaxed) == 0 || ttl == Some(Duration::ZERO) {
            return None;
        }
        let now = Instant::now();
        let statistics = self.statistics.read().unwrap_or_else(|e| e.into_inner());
        let previous = statistics
            .get(key)
            .filter(|entry| !Self::is_expired(entry.inserted_at, ttl, now))
            .map(|entry| entry.value);
        statistics.insert(
            key.clone(),
            CachedEntry {
                value,
                inserted_at: now,
            },
        );
        previous
    }

    fn remove(&self, k: &TableScopedPath) -> Option<CachedFileMetadata> {
        let ttl = self.current_ttl();
        let statistics = self.statistics.read().unwrap_or_else(|e| e.into_inner());
        statistics
            .remove(k)
            .filter(|entry| !Self::is_expired(entry.inserted_at, ttl, Instant::now()))
            .map(|entry| entry.value)
    }

    fn contains_key(&self, k: &TableScopedPath) -> bool {
        let ttl = self.current_ttl();
        let statistics = self.statistics.read().unwrap_or_else(|e| e.into_inner());
        match statistics.get(k) {
            Some(entry) if !Self::is_expired(entry.inserted_at, ttl, Instant::now()) => true,
            Some(_) => {
                statistics.invalidate(k);
                false
            }
            None => false,
        }
    }

    fn len(&self) -> usize {
        let statistics = self.statistics.read().unwrap_or_else(|e| e.into_inner());
        statistics.run_pending_tasks();
        statistics.entry_count() as usize
    }

    fn clear(&self) {
        let statistics = self.statistics.read().unwrap_or_else(|e| e.into_inner());
        statistics.invalidate_all();
        for (key, _) in statistics.iter() {
            statistics.invalidate(key.as_ref());
        }
        statistics.run_pending_tasks();
    }

    fn name(&self) -> String {
        Self::NAME.to_string()
    }

    fn cache_limit(&self) -> usize {
        self.max_entries.load(Ordering::Relaxed)
    }

    fn update_cache_limit(&self, limit: usize) {
        self.max_entries.store(limit, Ordering::Relaxed);
        let ttl = self.current_ttl();
        let now = Instant::now();
        let new_cache = Self::build_cache((limit != usize::MAX).then_some(limit as u64));
        let mut statistics = self.statistics.write().unwrap_or_else(|e| e.into_inner());
        if limit > 0 {
            let mut entries: Vec<(TableScopedPath, CachedEntry)> = statistics
                .iter()
                .filter(|(_, entry)| !Self::is_expired(entry.inserted_at, ttl, now))
                .map(|(k, v)| (k.as_ref().clone(), v))
                .collect();
            // Retain the most recently inserted entries when shrinking.
            entries.sort_by(|a, b| b.1.inserted_at.cmp(&a.1.inserted_at));
            for (k, v) in entries.into_iter().take(limit) {
                new_cache.insert(k, v);
            }
        }
        new_cache.run_pending_tasks();
        *statistics = new_cache;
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
            let statistics = self.statistics.read().unwrap_or_else(|e| e.into_inner());
            for (key, entry) in statistics.iter() {
                if Self::is_expired(entry.inserted_at, Some(ttl), now) {
                    statistics.invalidate(key.as_ref());
                }
            }
            statistics.run_pending_tasks();
        }
    }

    fn list_entries(&self) -> HashMap<TableScopedPath, CacheEntryInfo<CachedFileMetadata>> {
        let ttl = self.current_ttl();
        let now = Instant::now();
        let statistics = self.statistics.read().unwrap_or_else(|e| e.into_inner());
        statistics
            .iter()
            .filter_map(|(path, entry)| {
                if Self::is_expired(entry.inserted_at, ttl, now) {
                    statistics.invalidate(path.as_ref());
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

    fn drop_table_entries(&self, table_ref: &TableReference) -> Result<()> {
        let statistics = self.statistics.read().unwrap_or_else(|e| e.into_inner());
        let keys_to_remove: Vec<_> = statistics
            .iter()
            .filter(|(key, _)| key.table.as_ref() == Some(table_ref))
            .map(|(key, _)| key.as_ref().clone())
            .collect();
        for key in keys_to_remove {
            statistics.remove(&key);
        }
        Ok(())
    }
}

#[expect(clippy::unwrap_used)]
#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use chrono::DateTime;
    use datafusion::arrow::datatypes::{DataType, Field, Schema, TimeUnit};
    use datafusion::common::Statistics;
    use datafusion::execution::cache::SchemaFingerprint;
    use object_store::ObjectMeta;
    use object_store::path::Path;

    use super::*;

    pub fn scoped_path(path: Path) -> TableScopedPath {
        TableScopedPath { table: None, path }
    }

    #[test]
    fn test_file_statistics_cache() {
        let meta = ObjectMeta {
            location: Path::from("test"),
            last_modified: DateTime::parse_from_rfc3339("2022-09-27T22:36:00+02:00")
                .unwrap()
                .into(),
            size: 1024,
            e_tag: None,
            version: None,
        };
        let cache = MokaFileStatisticsCache::new(None, None);
        let key = scoped_path(meta.location.clone());
        assert!(cache.get(&key).is_none());

        let schema = Schema::new(vec![Field::new(
            "test_column",
            DataType::Timestamp(TimeUnit::Second, None),
            false,
        )]);
        let schema_fingerprint = Arc::new(SchemaFingerprint::from_schema(&schema));
        let stats = Arc::new(Statistics::new_unknown(&schema));
        let cached = CachedFileMetadata::new(
            meta.clone(),
            Arc::clone(&schema_fingerprint),
            Arc::clone(&stats),
            None,
        );
        cache.put(&key, cached);
        let cached = cache.get(&key);
        assert!(cached.is_some());
        assert!(cached.unwrap().is_valid_for(&meta, &schema_fingerprint));

        // file size changed
        let mut meta2 = meta.clone();
        meta2.size = 2048;
        let key2 = scoped_path(meta2.location.clone());
        assert!(
            !cache
                .get(&key2)
                .map(|c| c.is_valid_for(&meta2, &schema_fingerprint))
                .unwrap_or(false)
        );

        // different file
        let mut meta2 = meta;
        meta2.location = Path::from("test2");
        let key3 = scoped_path(meta2.location.clone());
        assert!(cache.get(&key3).is_none());
    }

    #[test]
    fn test_file_statistics_cache_dynamic_limit_and_ttl() {
        let schema = Schema::new(vec![Field::new(
            "test_column",
            DataType::Timestamp(TimeUnit::Second, None),
            false,
        )]);
        let schema_fingerprint = Arc::new(SchemaFingerprint::from_schema(&schema));
        let stats = Arc::new(Statistics::new_unknown(&schema));

        let make_entry = |name: &str| {
            let meta = ObjectMeta {
                location: Path::from(name),
                last_modified: DateTime::parse_from_rfc3339("2022-09-27T22:36:00+02:00")
                    .unwrap()
                    .into(),
                size: 1024,
                e_tag: None,
                version: None,
            };
            let key = scoped_path(meta.location.clone());
            let val = CachedFileMetadata::new(
                meta,
                Arc::clone(&schema_fingerprint),
                Arc::clone(&stats),
                None,
            );
            (key, val)
        };

        let cache = MokaFileStatisticsCache::new(None, Some(4));
        let (k1, v1) = make_entry("p1");
        let (k2, v2) = make_entry("p2");
        let (k3, v3) = make_entry("p3");

        cache.put(&k1, v1);
        std::thread::sleep(Duration::from_millis(2));
        cache.put(&k2, v2);
        std::thread::sleep(Duration::from_millis(2));
        cache.put(&k3, v3);
        assert_eq!(cache.len(), 3);

        // Shrink to 1: retains only newest entry (k3).
        cache.update_cache_limit(1);
        assert_eq!(cache.cache_limit(), 1);
        assert_eq!(cache.len(), 1);
        assert!(!cache.contains_key(&k1));
        assert!(!cache.contains_key(&k2));
        assert!(cache.contains_key(&k3));

        // Update TTL to expire k3 immediately after sleeping past TTL.
        std::thread::sleep(Duration::from_millis(20));
        cache.update_cache_ttl(Some(Duration::from_millis(10)));
        assert_eq!(cache.cache_ttl(), Some(Duration::from_millis(10)));
        assert!(cache.get(&k3).is_none());
        assert_eq!(cache.len(), 0);
    }
}
