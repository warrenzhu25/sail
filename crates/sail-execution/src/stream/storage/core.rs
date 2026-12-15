// SPDX-License-Identifier: Apache-2.0

use std::collections::{HashMap, VecDeque};
use std::io::Cursor;
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::error::ArrowError;
use datafusion::arrow::ipc::reader::StreamReader;
use datafusion::arrow::ipc::writer::{IpcWriteOptions, StreamWriter};
use datafusion::common::{DataFusionError, Result};
use datafusion::execution::TaskContext;
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryReservation};
use futures::{StreamExt, TryStreamExt};
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt, PutPayload};
use tokio::sync::OnceCell;
use url::Url;

use crate::error::{ExecutionError, ExecutionResult};
use crate::id::{JobId, TaskStreamKey};
use crate::shuffle::ShuffleCompression;
use crate::stream::error::TaskStreamError;
use crate::stream::reader::TaskStreamSource;
use crate::stream::writer::{TaskStreamChannelSink, TaskStreamWriteState};
use crate::task::definition::FileSlice;

const STORAGE_FRAME_MAGIC: &[u8; 8] = b"SAILSHF1";
const STORAGE_FRAME_HEADER_LEN: usize = STORAGE_FRAME_MAGIC.len() + std::mem::size_of::<u32>();
const MAX_BROADCAST_CACHE_ENTRY_BYTES: usize = 64 * 1024 * 1024;
const MAX_BROADCAST_CACHE_TOTAL_BYTES: usize = 256 * 1024 * 1024;

type BroadcastCacheEntry = Arc<OnceCell<Option<Arc<Vec<RecordBatch>>>>>;

#[derive(Default)]
struct BroadcastCacheState {
    entries: HashMap<TaskStreamKey, BroadcastCacheEntry>,
    sizes: HashMap<TaskStreamKey, usize>,
    order: VecDeque<TaskStreamKey>,
    total_bytes: usize,
}

#[derive(Default)]
struct StorageBroadcastCache {
    state: Mutex<BroadcastCacheState>,
}

impl StorageBroadcastCache {
    fn get_or_create_cell(&self, key: &TaskStreamKey) -> BroadcastCacheEntry {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        Arc::clone(
            state
                .entries
                .entry(key.clone())
                .or_insert_with(|| Arc::new(OnceCell::new())),
        )
    }

    fn record_size(&self, key: TaskStreamKey, bytes: usize) {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if !state.entries.contains_key(&key) {
            return;
        }
        if let Some(prev) = state.sizes.insert(key.clone(), bytes) {
            state.total_bytes = state.total_bytes.saturating_sub(prev);
        } else {
            state.order.push_back(key.clone());
        }
        state.total_bytes = state.total_bytes.saturating_add(bytes);
        while state.total_bytes > MAX_BROADCAST_CACHE_TOTAL_BYTES {
            let Some(oldest) = state.order.pop_front() else {
                break;
            };
            if oldest == key {
                state.order.push_back(oldest);
                break;
            }
            if let Some(sz) = state.sizes.remove(&oldest) {
                state.total_bytes = state.total_bytes.saturating_sub(sz);
            }
            state.entries.remove(&oldest);
        }
    }

    fn remove_key(&self, key: &TaskStreamKey) {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        state.entries.remove(key);
        if let Some(sz) = state.sizes.remove(key) {
            state.total_bytes = state.total_bytes.saturating_sub(sz);
        }
        state.order.retain(|k| k != key);
    }

    fn close_job(&self, job_id: JobId) {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        state.entries.retain(|k, _| k.job_id != job_id);
        let mut removed_bytes = 0usize;
        state.sizes.retain(|k, sz| {
            if k.job_id == job_id {
                removed_bytes = removed_bytes.saturating_add(*sz);
                false
            } else {
                true
            }
        });
        state.order.retain(|k| k.job_id != job_id);
        state.total_bytes = state.total_bytes.saturating_sub(removed_bytes);
    }

    #[cfg(test)]
    fn entry_count(&self) -> usize {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .entries
            .len()
    }
}

/// Object-storage implementation for a blocking shuffle stream. Every task attempt owns a
/// directory, allowing retries to be selected by the task scheduler without overwriting an
/// earlier attempt.
#[derive(Clone)]
pub(crate) struct StorageStreamManager {
    path: Option<String>,
    session_id: String,
    max_file_size: usize,
    compression: ShuffleCompression,
    broadcast_cache: Arc<StorageBroadcastCache>,
}

impl StorageStreamManager {
    pub(crate) fn new(
        path: Option<String>,
        session_id: String,
        max_file_size: usize,
        compression: ShuffleCompression,
    ) -> Self {
        Self {
            path,
            session_id,
            max_file_size,
            compression,
            broadcast_cache: Arc::new(StorageBroadcastCache::default()),
        }
    }

    pub(crate) fn close_job(&self, job_id: JobId) {
        self.broadcast_cache.close_job(job_id);
    }

    pub(crate) fn create_stream(
        &self,
        key: TaskStreamKey,
        schema: SchemaRef,
        context: &TaskContext,
    ) -> ExecutionResult<Box<dyn TaskStreamChannelSink>> {
        if self.max_file_size == 0 {
            return Err(ExecutionError::InvalidArgument(
                "cluster.shuffle_backend.storage.max_file_size must be greater than zero"
                    .to_string(),
            ));
        }
        let (store, prefix) = self.store_and_prefix(&key, context)?;
        let options = self
            .compression
            .ipc_write_options()
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        let reservation = MemoryConsumer::new("StorageStreamSink").register(context.memory_pool());
        Ok(Box::new(StorageStreamSink::new(
            store,
            prefix,
            schema,
            options,
            self.max_file_size,
            reservation,
        )))
    }

    pub(crate) fn fetch_stream(
        &self,
        key: TaskStreamKey,
        slice: Option<FileSlice>,
        schema: SchemaRef,
        context: &TaskContext,
    ) -> ExecutionResult<TaskStreamSource> {
        self.fetch_stream_with_cache(key, slice, false, schema, context)
    }

    pub(crate) fn fetch_stream_with_cache(
        &self,
        key: TaskStreamKey,
        slice: Option<FileSlice>,
        replicated: bool,
        _schema: SchemaRef,
        context: &TaskContext,
    ) -> ExecutionResult<TaskStreamSource> {
        let (store, prefix) = self.store_and_prefix(&key, context)?;
        if replicated && slice.is_none() {
            return Ok(self.fetch_replicated_stream(key, store, prefix));
        }
        Ok(Self::stream_from_storage(store, prefix, slice))
    }

    fn fetch_replicated_stream(
        &self,
        key: TaskStreamKey,
        store: Arc<dyn ObjectStore>,
        prefix: Path,
    ) -> TaskStreamSource {
        let cache = Arc::clone(&self.broadcast_cache);
        let output = futures::stream::once(async move {
            let cell = cache.get_or_create_cell(&key);
            let cache_for_init = Arc::clone(&cache);
            let key_for_init = key.clone();
            let store_for_init = Arc::clone(&store);
            let prefix_for_init = prefix.clone();
            let cached = cell
                .get_or_try_init(|| async move {
                    // Run the fetch in a detached task so canceling a single consumer task
                    // (e.g. a speculative attempt) does not abort the shared fetch for sibling
                    // tasks on the same worker.
                    let join = tokio::spawn(async move {
                        let mut stream =
                            Self::stream_from_storage(store_for_init, prefix_for_init, None);
                        let mut batches = Vec::new();
                        let mut total_bytes = 0usize;
                        while let Some(batch) = stream.try_next().await? {
                            total_bytes = total_bytes.saturating_add(batch.get_array_memory_size());
                            if total_bytes > MAX_BROADCAST_CACHE_ENTRY_BYTES {
                                return Ok::<_, TaskStreamError>((None, 0));
                            }
                            batches.push(batch);
                        }
                        Ok((Some(Arc::new(batches)), total_bytes))
                    });
                    match join.await {
                        Ok(Ok((Some(batches), bytes))) => {
                            cache_for_init.record_size(key_for_init, bytes);
                            Ok(Some(batches))
                        }
                        Ok(Ok((None, _))) => Ok(None),
                        Ok(Err(err)) => {
                            cache_for_init.remove_key(&key_for_init);
                            Err(err)
                        }
                        Err(join_err) => {
                            cache_for_init.remove_key(&key_for_init);
                            Err(TaskStreamError::External(Arc::new(
                                DataFusionError::External(Box::new(join_err)),
                            )))
                        }
                    }
                })
                .await?
                .clone();
            Ok::<_, TaskStreamError>((cached, store, prefix))
        })
        .flat_map(|result| -> TaskStreamSource {
            match result {
                Ok((Some(batches), _, _)) => Box::pin(futures::stream::iter(
                    (0..batches.len()).map(move |i| Ok(batches[i].clone())),
                )),
                Ok((None, store, prefix)) => Self::stream_from_storage(store, prefix, None),
                Err(error) => Box::pin(futures::stream::iter(vec![Err(error)])),
            }
        });
        Box::pin(output)
    }

    fn stream_from_storage(
        store: Arc<dyn ObjectStore>,
        prefix: Path,
        slice: Option<FileSlice>,
    ) -> TaskStreamSource {
        let list_store = Arc::clone(&store);
        let output = futures::stream::once(async move {
            let mut locations = list_store
                .list(Some(&prefix))
                .map_err(|e| TaskStreamError::External(Arc::new(e)))
                .try_collect::<Vec<_>>()
                .await?
                .into_iter()
                .map(|meta| meta.location)
                .collect::<Vec<_>>();
            locations.sort();
            if let Some(slice) = slice {
                let range = slice.range(locations.len());
                locations = locations.drain(range).collect();
            }
            Ok::<_, TaskStreamError>(locations)
        })
        .flat_map(move |result| -> TaskStreamSource {
            match result {
                Ok(locations) => Box::pin(futures::stream::try_unfold(
                    StorageReadState {
                        store: Arc::clone(&store),
                        locations: locations.into_iter(),
                        reader: None,
                    },
                    |mut state| async move {
                        loop {
                            if let Some(reader) = state.reader.as_mut() {
                                match reader.next() {
                                    Some(Ok(batch)) => return Ok(Some((batch, state))),
                                    Some(Err(error)) => {
                                        return Err(TaskStreamError::External(Arc::new(error)));
                                    }
                                    None => state.reader = None,
                                }
                            }
                            let Some(location) = state.locations.next() else {
                                return Ok(None);
                            };
                            let bytes = state
                                .store
                                .get(&location)
                                .await
                                .map_err(|e| TaskStreamError::External(Arc::new(e)))?
                                .bytes()
                                .await
                                .map_err(|e| TaskStreamError::External(Arc::new(e)))?;
                            let payload = decode_storage_frame(bytes, &location)?;
                            let reader = StreamReader::try_new(Cursor::new(payload), None)
                                .map_err(|e| TaskStreamError::External(Arc::new(e)))?;
                            state.reader = Some(Box::new(reader));
                        }
                    },
                )),
                Err(error) => Box::pin(futures::stream::iter(vec![Err(error)])),
            }
        });
        Box::pin(output)
    }

    pub(crate) async fn remove_streams(
        &self,
        job_id: JobId,
        stage: Option<usize>,
        context: &TaskContext,
    ) -> Result<()> {
        // All shuffle data for a job is beneath this prefix, so terminal job cleanup removes
        // every attempt. Stage cleanup can safely reclaim data once all of its consumers finish.
        let Some((store, prefix)) = self
            .store_and_cleanup_prefix(job_id, stage, context)
            .map_err(|e| DataFusionError::External(Box::new(e)))?
        else {
            return Ok(());
        };
        let locations = store
            .list(Some(&prefix))
            .map_ok(|meta| meta.location)
            .boxed();
        store
            .delete_stream(locations)
            .try_collect::<Vec<_>>()
            .await
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        Ok(())
    }

    fn store_and_prefix(
        &self,
        key: &TaskStreamKey,
        context: &TaskContext,
    ) -> ExecutionResult<(Arc<dyn ObjectStore>, Path)> {
        let path = self.path.as_deref().ok_or_else(|| {
            ExecutionError::InvalidArgument("missing shuffle storage path".to_string())
        })?;
        let url = Url::parse(path).map_err(|e| ExecutionError::InvalidArgument(e.to_string()))?;
        let store = context
            .runtime_env()
            .object_store_registry
            .get_store(&url)?;
        Ok((store, stream_prefix(&url, key, &self.session_id)?))
    }

    fn store_and_cleanup_prefix(
        &self,
        job_id: JobId,
        stage: Option<usize>,
        context: &TaskContext,
    ) -> ExecutionResult<Option<(Arc<dyn ObjectStore>, Path)>> {
        let Some(path) = self.path.as_deref() else {
            return Ok(None);
        };
        let url = Url::parse(path).map_err(|e| ExecutionError::InvalidArgument(e.to_string()))?;
        let store = context
            .runtime_env()
            .object_store_registry
            .get_store(&url)?;
        Ok(Some((
            store,
            shuffle_prefix(&url, &self.session_id, job_id, stage)?,
        )))
    }
}

struct StorageReadState {
    store: Arc<dyn ObjectStore>,
    locations: std::vec::IntoIter<Path>,
    reader: Option<StorageBatchReader>,
}

type StorageBatchReader =
    Box<dyn Iterator<Item = std::result::Result<RecordBatch, ArrowError>> + Send>;

struct StorageStreamSink {
    store: Arc<dyn ObjectStore>,
    prefix: Path,
    schema: SchemaRef,
    options: IpcWriteOptions,
    max_file_size: usize,
    writer: Option<StreamWriter<Vec<u8>>>,
    file_index: usize,
    has_batches: bool,
    reservation: MemoryReservation,
}

impl StorageStreamSink {
    fn new(
        store: Arc<dyn ObjectStore>,
        prefix: Path,
        schema: SchemaRef,
        options: IpcWriteOptions,
        max_file_size: usize,
        reservation: MemoryReservation,
    ) -> Self {
        Self {
            store,
            prefix,
            schema,
            options,
            max_file_size,
            writer: None,
            file_index: 0,
            has_batches: false,
            reservation,
        }
    }

    fn new_writer(&self) -> Result<StreamWriter<Vec<u8>>> {
        let mut buffer = Vec::new();
        buffer.extend_from_slice(&[0u8; STORAGE_FRAME_HEADER_LEN]);
        StreamWriter::try_new_with_options(buffer, self.schema.as_ref(), self.options.clone())
            .map_err(|e| DataFusionError::External(Box::new(e)))
    }

    fn update_reservation(&mut self, buffer_size: usize) -> Result<()> {
        let reserved = self.reservation.size();
        if buffer_size > reserved {
            if let Err(error) = self.reservation.try_grow(buffer_size - reserved) {
                self.writer = None;
                self.has_batches = false;
                self.reservation.free();
                return Err(error);
            }
        } else if buffer_size < reserved {
            self.reservation.shrink(reserved - buffer_size);
        }
        Ok(())
    }

    async fn flush_file(&mut self) -> Result<()> {
        if !self.has_batches {
            self.writer = None;
            self.reservation.free();
            return Ok(());
        }
        let mut writer = self.writer.take().ok_or_else(|| {
            DataFusionError::Internal("storage shuffle writer is not present".to_string())
        })?;
        self.has_batches = false;
        let finish_result = writer
            .finish()
            .map_err(|e| DataFusionError::External(Box::new(e)));
        if let Err(error) = finish_result {
            self.reservation.free();
            return Err(error);
        }
        let mut bytes = match writer.into_inner() {
            Ok(bytes) => bytes,
            Err(error) => {
                self.reservation.free();
                return Err(DataFusionError::External(Box::new(error)));
            }
        };
        finalize_storage_frame(&mut bytes)?;
        let path = self
            .prefix
            .clone()
            .join(format!("part-{:020}.arrow", self.file_index));
        let put_result = self
            .store
            .put(&path, PutPayload::from(bytes))
            .await
            .map_err(|e| DataFusionError::External(Box::new(e)));
        self.reservation.free();
        put_result?;
        self.file_index += 1;
        Ok(())
    }
}

impl Drop for StorageStreamSink {
    fn drop(&mut self) {
        self.writer = None;
        self.reservation.free();
    }
}

#[tonic::async_trait]
impl TaskStreamChannelSink for StorageStreamSink {
    async fn write(&mut self, batch: RecordBatch) -> Result<TaskStreamWriteState> {
        if self.writer.is_none() {
            self.writer = Some(self.new_writer()?);
        }
        let buffer_size = {
            let writer = self.writer.as_mut().ok_or_else(|| {
                DataFusionError::Internal("storage shuffle writer is not present".to_string())
            })?;
            writer
                .write(&batch)
                .map_err(|e| DataFusionError::External(Box::new(e)))?;
            self.has_batches = true;
            writer.get_ref().len()
        };
        self.update_reservation(buffer_size)?;
        if buffer_size >= self.max_file_size {
            self.flush_file().await?;
        }
        Ok(TaskStreamWriteState::Active)
    }

    async fn commit(mut self: Box<Self>) -> Result<()> {
        self.flush_file().await
    }

    async fn abort(mut self: Box<Self>) -> Result<()> {
        self.writer = None;
        self.has_batches = false;
        self.reservation.free();
        let locations = self
            .store
            .list(Some(&self.prefix))
            .map_ok(|meta| meta.location)
            .boxed();
        self.store
            .delete_stream(locations)
            .try_collect::<Vec<_>>()
            .await
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        Ok(())
    }
}

fn finalize_storage_frame(bytes: &mut [u8]) -> Result<()> {
    if bytes.len() < STORAGE_FRAME_HEADER_LEN {
        return Err(DataFusionError::Internal(format!(
            "storage shuffle frame buffer too small: {} bytes",
            bytes.len()
        )));
    }
    let checksum = crc32fast::hash(&bytes[STORAGE_FRAME_HEADER_LEN..]);
    bytes[..STORAGE_FRAME_MAGIC.len()].copy_from_slice(STORAGE_FRAME_MAGIC);
    bytes[STORAGE_FRAME_MAGIC.len()..STORAGE_FRAME_HEADER_LEN]
        .copy_from_slice(&checksum.to_le_bytes());
    Ok(())
}

fn decode_storage_frame(
    bytes: Bytes,
    location: &Path,
) -> std::result::Result<Bytes, TaskStreamError> {
    if !bytes.starts_with(STORAGE_FRAME_MAGIC) {
        return Ok(bytes);
    }
    if bytes.len() < STORAGE_FRAME_HEADER_LEN {
        return Err(TaskStreamError::External(Arc::new(
            DataFusionError::IoError(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!(
                    "storage shuffle checksum mismatch: truncated frame header ({} bytes) for {location}",
                    bytes.len()
                ),
            )),
        )));
    }
    let expected = u32::from_le_bytes([bytes[8], bytes[9], bytes[10], bytes[11]]);
    let payload = bytes.slice(STORAGE_FRAME_HEADER_LEN..);
    let actual = crc32fast::hash(&payload);
    if actual != expected {
        return Err(TaskStreamError::External(Arc::new(
            DataFusionError::IoError(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!(
                    "storage shuffle checksum mismatch for {location}: expected {expected:08x}, actual {actual:08x}"
                ),
            )),
        )));
    }
    Ok(payload)
}

fn stream_prefix(url: &Url, key: &TaskStreamKey, session_id: &str) -> ExecutionResult<Path> {
    Ok(
        shuffle_prefix(url, session_id, key.job_id, Some(key.stage))?
            .join(format!("partition-{}", key.partition))
            .join(format!("attempt-{}", key.attempt))
            .join(format!("channel-{}", key.channel)),
    )
}

fn shuffle_prefix(
    url: &Url,
    session_id: &str,
    job_id: JobId,
    stage: Option<usize>,
) -> ExecutionResult<Path> {
    let mut prefix = Path::from_url_path(url.path())
        .map_err(|e| ExecutionError::InvalidArgument(e.to_string()))?
        .join(session_id)
        .join(format!("job-{job_id}"));
    if let Some(stage) = stage {
        prefix = prefix.join(format!("stage-{stage}"));
    }
    Ok(prefix)
}

#[expect(clippy::unwrap_used)]
#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use datafusion::arrow::array::Int32Array;
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryPool};
    use datafusion::execution::runtime_env::RuntimeEnvBuilder;
    use datafusion::prelude::SessionConfig;
    use object_store::memory::InMemory;
    use sail_common_datafusion::error::CommonErrorCause;

    use super::*;

    fn test_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]))
    }

    fn test_batch(values: Vec<i32>) -> RecordBatch {
        let schema = test_schema();
        RecordBatch::try_new(schema, vec![Arc::new(Int32Array::from(values))]).unwrap()
    }

    fn test_key(channel: usize) -> TaskStreamKey {
        TaskStreamKey {
            job_id: JobId::from(1),
            stage: 2,
            partition: 3,
            attempt: 4,
            channel,
        }
    }

    fn test_context(store: Arc<InMemory>, pool: Arc<dyn MemoryPool>) -> TaskContext {
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_pool(pool)
            .build_arc()
            .unwrap();
        let url = Url::parse("memory:///").unwrap();
        runtime.register_object_store(&url, store);
        TaskContext::new(
            None,
            "session-1".to_string(),
            SessionConfig::new(),
            HashMap::new(),
            HashMap::new(),
            HashMap::new(),
            HashMap::new(),
            runtime,
        )
    }

    #[test]
    fn shuffle_prefix_decodes_url_path() {
        let url = Url::parse("file:///tmp/sail%20shuffle").unwrap();
        assert_eq!(
            shuffle_prefix(&url, "session-1", JobId::from(1), Some(2)).unwrap(),
            Path::from("tmp/sail shuffle/session-1/job-1/stage-2")
        );
    }

    #[test]
    fn stream_prefix_includes_channel() {
        let url = Url::parse("memory:///shuffle").unwrap();
        let key = test_key(5);
        let prefix = stream_prefix(&url, &key, "session-1").unwrap();
        assert_eq!(
            prefix,
            Path::from("shuffle/session-1/job-1/stage-2/partition-3/attempt-4/channel-5")
        );
    }

    #[test]
    fn missing_storage_path_is_invalid() {
        let manager =
            StorageStreamManager::new(None, "session-1".to_string(), 1, ShuffleCompression::None);
        let key = test_key(5);
        let error = manager
            .store_and_prefix(&key, &TaskContext::default())
            .unwrap_err();
        assert_eq!(
            error.to_string(),
            "invalid argument: missing shuffle storage path"
        );
    }

    #[tokio::test]
    async fn round_trip_with_checksum_uncompressed_and_compressed() {
        for compression in [
            ShuffleCompression::None,
            ShuffleCompression::Lz4,
            ShuffleCompression::Zstd,
        ] {
            let store = Arc::new(InMemory::new());
            let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1024 * 1024));
            let context = test_context(Arc::clone(&store), Arc::clone(&pool));
            let manager = StorageStreamManager::new(
                Some("memory:///shuffle".to_string()),
                "session-1".to_string(),
                1024 * 1024,
                compression,
            );
            let key = test_key(0);
            let schema = test_schema();
            let expected = vec![
                test_batch((0..128).collect()),
                test_batch((128..256).collect()),
            ];

            let mut sink = manager
                .create_stream(key.clone(), Arc::clone(&schema), &context)
                .unwrap();
            for batch in &expected {
                sink.write(batch.clone()).await.unwrap();
            }
            sink.commit().await.unwrap();
            assert_eq!(pool.reserved(), 0);

            // Stored object starts with the integrity frame magic header.
            let (_, prefix) = manager.store_and_prefix(&key, &context).unwrap();
            let file_path = prefix.join("part-00000000000000000000.arrow");
            let stored = store.get(&file_path).await.unwrap().bytes().await.unwrap();
            assert!(stored.starts_with(STORAGE_FRAME_MAGIC));

            let actual = manager
                .fetch_stream(key, None, schema, &context)
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap();
            assert_eq!(actual, expected);
        }
    }

    #[tokio::test]
    async fn corrupted_shuffle_file_triggers_checksum_mismatch() {
        let store = Arc::new(InMemory::new());
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1024 * 1024));
        let context = test_context(Arc::clone(&store), Arc::clone(&pool));
        let manager = StorageStreamManager::new(
            Some("memory:///shuffle".to_string()),
            "session-1".to_string(),
            1024 * 1024,
            ShuffleCompression::None,
        );
        let key = test_key(1);
        let schema = test_schema();

        let mut sink = manager
            .create_stream(key.clone(), Arc::clone(&schema), &context)
            .unwrap();
        sink.write(test_batch(vec![300, 301, 302, 303]))
            .await
            .unwrap();
        sink.commit().await.unwrap();

        // Flip a bit in a data value (300 -> 301) so Arrow IPC would otherwise decode silently.
        let (_, prefix) = manager.store_and_prefix(&key, &context).unwrap();
        let file_path = prefix.join("part-00000000000000000000.arrow");
        let mut bytes = store
            .get(&file_path)
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap()
            .to_vec();
        let needle = 300i32.to_le_bytes();
        let payload = &bytes[STORAGE_FRAME_HEADER_LEN..];
        let offset = payload
            .windows(needle.len())
            .position(|w| w == needle)
            .unwrap();
        bytes[STORAGE_FRAME_HEADER_LEN + offset] ^= 0x01;
        store
            .put(&file_path, PutPayload::from(bytes))
            .await
            .unwrap();

        let error = manager
            .fetch_stream(key, None, schema, &context)
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("storage shuffle checksum mismatch"),
            "unexpected error: {error}"
        );
        assert!(CommonErrorCause::from(error).is_retryable());
    }

    #[tokio::test]
    async fn truncated_framed_header_triggers_checksum_error() {
        let store = Arc::new(InMemory::new());
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1024 * 1024));
        let context = test_context(Arc::clone(&store), Arc::clone(&pool));
        let manager = StorageStreamManager::new(
            Some("memory:///shuffle".to_string()),
            "session-1".to_string(),
            1024 * 1024,
            ShuffleCompression::None,
        );
        let key = test_key(2);
        let schema = test_schema();
        let (_, prefix) = manager.store_and_prefix(&key, &context).unwrap();
        let file_path = prefix.join("part-00000000000000000000.arrow");
        store
            .put(&file_path, PutPayload::from_static(b"SAILSHF1\x01\x02"))
            .await
            .unwrap();

        let error = manager
            .fetch_stream(key, None, schema, &context)
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("storage shuffle checksum mismatch"),
            "unexpected error: {error}"
        );
        assert!(CommonErrorCause::from(error).is_retryable());
    }

    #[tokio::test]
    async fn legacy_unframed_ipc_file_is_readable() {
        let store = Arc::new(InMemory::new());
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1024 * 1024));
        let context = test_context(Arc::clone(&store), Arc::clone(&pool));
        let manager = StorageStreamManager::new(
            Some("memory:///shuffle".to_string()),
            "session-1".to_string(),
            1024 * 1024,
            ShuffleCompression::None,
        );
        let key = test_key(3);
        let schema = test_schema();
        let batch = test_batch(vec![10, 20, 30]);

        let mut writer = StreamWriter::try_new(Vec::new(), schema.as_ref()).unwrap();
        writer.write(&batch).unwrap();
        writer.finish().unwrap();
        let raw_ipc = writer.into_inner().unwrap();

        let (_, prefix) = manager.store_and_prefix(&key, &context).unwrap();
        let file_path = prefix.join("part-00000000000000000000.arrow");
        store
            .put(&file_path, PutPayload::from(raw_ipc))
            .await
            .unwrap();

        let actual = manager
            .fetch_stream(key, None, schema, &context)
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(actual, vec![batch]);
    }

    #[tokio::test]
    async fn file_slice_reads_subset_of_framed_files() {
        let store = Arc::new(InMemory::new());
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1024 * 1024));
        let context = test_context(Arc::clone(&store), Arc::clone(&pool));
        // max_file_size = 1 forces each batch into its own framed file.
        let manager = StorageStreamManager::new(
            Some("memory:///shuffle".to_string()),
            "session-1".to_string(),
            1,
            ShuffleCompression::None,
        );
        let key = test_key(4);
        let schema = test_schema();
        let batches = vec![
            test_batch(vec![1]),
            test_batch(vec![2]),
            test_batch(vec![3]),
            test_batch(vec![4]),
        ];

        let mut sink = manager
            .create_stream(key.clone(), Arc::clone(&schema), &context)
            .unwrap();
        for batch in &batches {
            sink.write(batch.clone()).await.unwrap();
        }
        sink.commit().await.unwrap();

        let first_half = manager
            .fetch_stream(
                key.clone(),
                Some(FileSlice { index: 0, count: 2 }),
                Arc::clone(&schema),
                &context,
            )
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let second_half = manager
            .fetch_stream(
                key,
                Some(FileSlice { index: 1, count: 2 }),
                schema,
                &context,
            )
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(first_half, batches[0..2]);
        assert_eq!(second_half, batches[2..4]);
    }

    #[tokio::test]
    async fn memory_pool_reservation_tracks_buffer_and_enforces_limit() {
        let store = Arc::new(InMemory::new());
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1024 * 1024));
        let context = test_context(Arc::clone(&store), Arc::clone(&pool));
        let schema = test_schema();
        let batch = test_batch((0..256).collect());

        // Measure the buffered size of a single batch so max_file_size triggers on the 2nd batch.
        let probe_manager = StorageStreamManager::new(
            Some("memory:///shuffle".to_string()),
            "session-1".to_string(),
            1024 * 1024,
            ShuffleCompression::None,
        );
        let mut probe_sink = probe_manager
            .create_stream(test_key(10), Arc::clone(&schema), &context)
            .unwrap();
        assert_eq!(pool.reserved(), 0);
        probe_sink.write(batch.clone()).await.unwrap();
        let one_batch_reserved = pool.reserved();
        assert!(one_batch_reserved > 0);
        // Dropping the sink without commit frees the reservation.
        drop(probe_sink);
        assert_eq!(pool.reserved(), 0);

        let manager = StorageStreamManager::new(
            Some("memory:///shuffle".to_string()),
            "session-1".to_string(),
            one_batch_reserved + 1,
            ShuffleCompression::None,
        );
        let mut sink = manager
            .create_stream(test_key(11), Arc::clone(&schema), &context)
            .unwrap();
        assert_eq!(pool.reserved(), 0);

        // First write buffers without flushing.
        sink.write(batch.clone()).await.unwrap();
        assert_eq!(pool.reserved(), one_batch_reserved);

        // Second write exceeds max_file_size and flushes to ObjectStore, releasing memory.
        sink.write(batch.clone()).await.unwrap();
        assert_eq!(pool.reserved(), 0);

        // Third write buffers again, then commit flushes and releases memory.
        sink.write(batch.clone()).await.unwrap();
        assert!(pool.reserved() > 0);
        sink.commit().await.unwrap();
        assert_eq!(pool.reserved(), 0);

        // Under a tiny GreedyMemoryPool, writing fails cleanly with ResourcesExhausted.
        let tiny_pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(64));
        let tiny_context = test_context(Arc::clone(&store), Arc::clone(&tiny_pool));
        let mut tiny_sink = manager
            .create_stream(test_key(12), schema, &tiny_context)
            .unwrap();
        let error = tiny_sink.write(batch).await.unwrap_err();
        assert!(
            matches!(error, DataFusionError::ResourcesExhausted(_)),
            "expected ResourcesExhausted, got: {error:?}"
        );
        assert_eq!(tiny_pool.reserved(), 0);
    }

    #[derive(Debug)]
    struct CountingObjectStore {
        inner: Arc<InMemory>,
        list_calls: std::sync::atomic::AtomicUsize,
        get_calls: std::sync::atomic::AtomicUsize,
    }

    impl std::fmt::Display for CountingObjectStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "CountingObjectStore")
        }
    }

    #[tonic::async_trait]
    impl ObjectStore for CountingObjectStore {
        async fn put_opts(
            &self,
            location: &Path,
            payload: PutPayload,
            opts: object_store::PutOptions,
        ) -> object_store::Result<object_store::PutResult> {
            self.inner.put_opts(location, payload, opts).await
        }

        async fn put_multipart_opts(
            &self,
            location: &Path,
            opts: object_store::PutMultipartOptions,
        ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }

        async fn get_opts(
            &self,
            location: &Path,
            options: object_store::GetOptions,
        ) -> object_store::Result<object_store::GetResult> {
            self.get_calls
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            self.inner.get_opts(location, options).await
        }

        fn delete_stream(
            &self,
            locations: futures::stream::BoxStream<'static, object_store::Result<Path>>,
        ) -> futures::stream::BoxStream<'static, object_store::Result<Path>> {
            self.inner.delete_stream(locations)
        }

        fn list(
            &self,
            prefix: Option<&Path>,
        ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
        {
            self.list_calls
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            self.inner.list(prefix)
        }

        async fn list_with_delimiter(
            &self,
            prefix: Option<&Path>,
        ) -> object_store::Result<object_store::ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }

        async fn copy_opts(
            &self,
            from: &Path,
            to: &Path,
            options: object_store::CopyOptions,
        ) -> object_store::Result<()> {
            self.inner.copy_opts(from, to, options).await
        }
    }

    #[tokio::test]
    async fn broadcast_cache_coalesces_concurrent_reads_and_clears_on_close_job() {
        use std::sync::atomic::Ordering;

        let store = Arc::new(CountingObjectStore {
            inner: Arc::new(InMemory::new()),
            list_calls: std::sync::atomic::AtomicUsize::new(0),
            get_calls: std::sync::atomic::AtomicUsize::new(0),
        });
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1024 * 1024));
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_pool(pool)
            .build_arc()
            .unwrap();
        let url = Url::parse("memory:///").unwrap();
        runtime.register_object_store(&url, Arc::clone(&store) as Arc<dyn ObjectStore>);
        let context = TaskContext::new(
            None,
            "session-1".to_string(),
            SessionConfig::new(),
            HashMap::new(),
            HashMap::new(),
            HashMap::new(),
            HashMap::new(),
            runtime,
        );
        let manager = StorageStreamManager::new(
            Some("memory:///shuffle".to_string()),
            "session-1".to_string(),
            1024 * 1024,
            ShuffleCompression::Lz4,
        );
        let schema = test_schema();
        let key_job1 = test_key(0);
        let mut key_job2 = test_key(0);
        key_job2.job_id = JobId::from(2);
        let expected = vec![
            test_batch((0..64).collect()),
            test_batch((64..128).collect()),
        ];

        for key in [&key_job1, &key_job2] {
            let mut sink = manager
                .create_stream(key.clone(), Arc::clone(&schema), &context)
                .unwrap();
            for batch in &expected {
                sink.write(batch.clone()).await.unwrap();
            }
            sink.commit().await.unwrap();
        }

        // 8 concurrent replicated fetches for job 1 coalesce into a single LIST + GET.
        let mut futures = Vec::new();
        for _ in 0..8 {
            let stream = manager
                .fetch_stream_with_cache(
                    key_job1.clone(),
                    None,
                    true,
                    Arc::clone(&schema),
                    &context,
                )
                .unwrap();
            futures.push(async move { stream.try_collect::<Vec<_>>().await.unwrap() });
        }
        let results = futures::future::join_all(futures).await;
        for actual in results {
            assert_eq!(actual, expected);
        }
        assert_eq!(store.list_calls.load(Ordering::SeqCst), 1);
        assert_eq!(store.get_calls.load(Ordering::SeqCst), 1);
        assert_eq!(manager.broadcast_cache.entry_count(), 1);

        // Cache job 2 as well.
        let actual_job2 = manager
            .fetch_stream_with_cache(key_job2.clone(), None, true, Arc::clone(&schema), &context)
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(actual_job2, expected);
        assert_eq!(store.list_calls.load(Ordering::SeqCst), 2);
        assert_eq!(store.get_calls.load(Ordering::SeqCst), 2);
        assert_eq!(manager.broadcast_cache.entry_count(), 2);

        // Non-replicated fetch bypasses the cache.
        let non_rep = manager
            .fetch_stream_with_cache(key_job1.clone(), None, false, Arc::clone(&schema), &context)
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(non_rep, expected);
        assert_eq!(store.list_calls.load(Ordering::SeqCst), 3);
        assert_eq!(store.get_calls.load(Ordering::SeqCst), 3);

        // Closing job 1 evicts job 1 only, leaving job 2 cached.
        manager.close_job(JobId::from(1));
        assert_eq!(manager.broadcast_cache.entry_count(), 1);

        // Job 2 still hits cache (no extra LIST/GET).
        let _ = manager
            .fetch_stream_with_cache(key_job2, None, true, Arc::clone(&schema), &context)
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(store.list_calls.load(Ordering::SeqCst), 3);
        assert_eq!(store.get_calls.load(Ordering::SeqCst), 3);

        // Job 1 now misses cache and re-reads from object store.
        let _ = manager
            .fetch_stream_with_cache(key_job1, None, true, schema, &context)
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(store.list_calls.load(Ordering::SeqCst), 4);
        assert_eq!(store.get_calls.load(Ordering::SeqCst), 4);
    }
}
