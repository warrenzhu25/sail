// SPDX-License-Identifier: Apache-2.0

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::buffer::Buffer;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::ipc::reader::StreamDecoder;
use datafusion::arrow::ipc::writer::{IpcWriteOptions, StreamWriter};
use datafusion::common::{DataFusionError, Result};
use datafusion::execution::TaskContext;
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryReservation};
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt};
use object_store::path::Path;
use object_store::{MultipartUpload, ObjectStore, ObjectStoreExt, PutPayload};
use tokio::sync::OnceCell;
use url::Url;

use crate::error::{ExecutionError, ExecutionResult};
use crate::id::{JobId, TaskStreamKey};
use crate::shuffle::ShuffleCompression;
use crate::stream::error::TaskStreamError;
use crate::stream::reader::TaskStreamSource;
use crate::stream::writer::{TaskStreamChannelSink, TaskStreamWriteState};
use crate::task::definition::FileSlice;

/// Default multipart upload chunk threshold (5 MiB, matching S3's minimum part size).
/// Files smaller than this threshold are written with a single `put()` RPC; larger files
/// promote to `put_multipart()` and stream chunks incrementally to bound write memory.
const DEFAULT_MULTIPART_CHUNK_SIZE: usize = 5 * 1024 * 1024;
const DEFAULT_BROADCAST_CACHE_ENTRY_BYTES: usize = 64 * 1024 * 1024;
const DEFAULT_BROADCAST_CACHE_TOTAL_BYTES: usize = 256 * 1024 * 1024;

type BroadcastCacheEntry = Arc<OnceCell<Option<Arc<Vec<RecordBatch>>>>>;

#[derive(Default)]
struct BroadcastCacheState {
    entries: HashMap<TaskStreamKey, BroadcastCacheEntry>,
    sizes: HashMap<TaskStreamKey, usize>,
    order: VecDeque<TaskStreamKey>,
    total_bytes: usize,
}

struct StorageBroadcastCache {
    state: Mutex<BroadcastCacheState>,
    max_total_bytes: usize,
    max_entry_bytes: usize,
}

impl Default for StorageBroadcastCache {
    fn default() -> Self {
        Self::with_budget(
            DEFAULT_BROADCAST_CACHE_TOTAL_BYTES,
            DEFAULT_BROADCAST_CACHE_ENTRY_BYTES,
        )
    }
}

impl StorageBroadcastCache {
    fn with_budget(max_total_bytes: usize, max_entry_bytes: usize) -> Self {
        Self {
            state: Mutex::new(BroadcastCacheState::default()),
            max_total_bytes: max_total_bytes.max(1),
            max_entry_bytes: max_entry_bytes.max(1),
        }
    }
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
        while state.total_bytes > self.max_total_bytes {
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

    pub(crate) fn with_broadcast_cache_budget(
        mut self,
        max_total_bytes: usize,
        max_entry_bytes: usize,
    ) -> Self {
        self.broadcast_cache = Arc::new(StorageBroadcastCache::with_budget(
            max_total_bytes,
            max_entry_bytes,
        ));
        self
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
            let max_entry_bytes = cache.max_entry_bytes;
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
                            if total_bytes > max_entry_bytes {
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
                        byte_stream: None,
                        decoder: StreamDecoder::new(),
                        pending: Buffer::from(&[][..]),
                    },
                    |mut state| async move {
                        loop {
                            if let Some(byte_stream) = state.byte_stream.as_mut() {
                                match state.decoder.decode(&mut state.pending) {
                                    Ok(Some(batch)) => return Ok(Some((batch, state))),
                                    Ok(None) => {}
                                    Err(error) => {
                                        return Err(TaskStreamError::External(Arc::new(error)));
                                    }
                                }
                                match byte_stream.next().await {
                                    Some(Ok(chunk)) => {
                                        if !chunk.is_empty() {
                                            state.pending = Buffer::from(chunk);
                                        }
                                    }
                                    Some(Err(error)) => {
                                        return Err(TaskStreamError::External(Arc::new(error)));
                                    }
                                    None => {
                                        state
                                            .decoder
                                            .finish()
                                            .map_err(|e| TaskStreamError::External(Arc::new(e)))?;
                                        state.byte_stream = None;
                                        state.pending = Buffer::from(&[][..]);
                                    }
                                }
                                continue;
                            }
                            let Some(location) = state.locations.next() else {
                                return Ok(None);
                            };
                            let byte_stream = state
                                .store
                                .get(&location)
                                .await
                                .map_err(|e| TaskStreamError::External(Arc::new(e)))?
                                .into_stream();
                            state.byte_stream = Some(byte_stream);
                            state.decoder = StreamDecoder::new();
                            state.pending = Buffer::from(&[][..]);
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
    byte_stream: Option<BoxStream<'static, object_store::Result<Bytes>>>,
    decoder: StreamDecoder,
    pending: Buffer,
}

struct StorageStreamSink {
    store: Arc<dyn ObjectStore>,
    prefix: Path,
    schema: SchemaRef,
    options: IpcWriteOptions,
    max_file_size: usize,
    chunk_size: usize,
    writer: Option<StreamWriter<Vec<u8>>>,
    upload: Option<Box<dyn MultipartUpload>>,
    written_file_bytes: usize,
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
        Self::with_chunk_size(
            store,
            prefix,
            schema,
            options,
            max_file_size,
            DEFAULT_MULTIPART_CHUNK_SIZE,
            reservation,
        )
    }

    fn with_chunk_size(
        store: Arc<dyn ObjectStore>,
        prefix: Path,
        schema: SchemaRef,
        options: IpcWriteOptions,
        max_file_size: usize,
        chunk_size: usize,
        reservation: MemoryReservation,
    ) -> Self {
        Self {
            store,
            prefix,
            schema,
            options,
            max_file_size,
            chunk_size: chunk_size.max(1),
            writer: None,
            upload: None,
            written_file_bytes: 0,
            file_index: 0,
            has_batches: false,
            reservation,
        }
    }

    fn current_file_path(&self) -> Path {
        self.prefix
            .clone()
            .join(format!("part-{:020}.arrow", self.file_index))
    }

    fn new_writer(&self) -> Result<StreamWriter<Vec<u8>>> {
        StreamWriter::try_new_with_options(Vec::new(), self.schema.as_ref(), self.options.clone())
            .map_err(|e| DataFusionError::External(Box::new(e)))
    }

    fn clear_buffer(&mut self) {
        self.writer = None;
        self.has_batches = false;
        self.written_file_bytes = 0;
        self.reservation.free();
    }

    async fn abort_active_upload(&mut self) {
        if let Some(mut upload) = self.upload.take() {
            let _ = upload.abort().await;
        }
        self.clear_buffer();
    }

    async fn update_reservation(&mut self, buffer_bytes: usize) -> Result<()> {
        if let Err(error) = self.reservation.try_resize(buffer_bytes) {
            self.abort_active_upload().await;
            return Err(error);
        }
        Ok(())
    }

    async fn flush_multipart_chunk(&mut self) -> Result<()> {
        let chunk = {
            let Some(writer) = self.writer.as_mut() else {
                return Ok(());
            };
            std::mem::take(writer.get_mut())
        };
        if chunk.is_empty() {
            return Ok(());
        }
        let chunk_len = chunk.len();
        if self.upload.is_none() {
            let path = self.current_file_path();
            match self.store.put_multipart(&path).await {
                Ok(upload) => self.upload = Some(upload),
                Err(error) => {
                    drop(chunk);
                    self.clear_buffer();
                    return Err(DataFusionError::External(Box::new(error)));
                }
            }
        }
        let Some(upload) = self.upload.as_mut() else {
            drop(chunk);
            self.clear_buffer();
            return Err(DataFusionError::Internal(
                "storage shuffle multipart upload is not present".to_string(),
            ));
        };
        let put_result = upload
            .put_part(PutPayload::from(chunk))
            .await
            .map_err(|e| DataFusionError::External(Box::new(e)));
        self.reservation.free();
        if let Err(error) = put_result {
            self.abort_active_upload().await;
            return Err(error);
        }
        self.written_file_bytes = self.written_file_bytes.saturating_add(chunk_len);
        Ok(())
    }

    async fn flush_file(&mut self) -> Result<()> {
        if !self.has_batches {
            self.abort_active_upload().await;
            return Ok(());
        }
        let Some(mut writer) = self.writer.take() else {
            self.abort_active_upload().await;
            return Err(DataFusionError::Internal(
                "storage shuffle writer is not present".to_string(),
            ));
        };
        self.has_batches = false;
        if let Err(error) = writer.finish() {
            drop(writer);
            self.abort_active_upload().await;
            return Err(DataFusionError::External(Box::new(error)));
        }
        let bytes = match writer.into_inner() {
            Ok(bytes) => bytes,
            Err(error) => {
                self.abort_active_upload().await;
                return Err(DataFusionError::External(Box::new(error)));
            }
        };
        if let Err(error) = self.reservation.try_resize(bytes.capacity()) {
            drop(bytes);
            self.abort_active_upload().await;
            return Err(error);
        }

        let result = if let Some(mut upload) = self.upload.take() {
            let tail_res = if !bytes.is_empty() {
                upload
                    .put_part(PutPayload::from(bytes))
                    .await
                    .map_err(|e| DataFusionError::External(Box::new(e)))
            } else {
                drop(bytes);
                Ok(())
            };
            match tail_res {
                Ok(()) => match upload.complete().await {
                    Ok(_) => Ok(()),
                    Err(err) => {
                        let _ = upload.abort().await;
                        Err(DataFusionError::External(Box::new(err)))
                    }
                },
                Err(err) => {
                    let _ = upload.abort().await;
                    Err(err)
                }
            }
        } else {
            let path = self.current_file_path();
            self.store
                .put(&path, PutPayload::from(bytes))
                .await
                .map(|_| ())
                .map_err(|e| DataFusionError::External(Box::new(e)))
        };

        self.written_file_bytes = 0;
        self.reservation.free();
        result?;
        self.file_index += 1;
        Ok(())
    }
}

impl Drop for StorageStreamSink {
    fn drop(&mut self) {
        if let Some(mut upload) = self.upload.take()
            && let Ok(handle) = tokio::runtime::Handle::try_current()
        {
            handle.spawn(async move {
                let _ = upload.abort().await;
            });
        }
        self.clear_buffer();
    }
}

#[tonic::async_trait]
impl TaskStreamChannelSink for StorageStreamSink {
    async fn write(&mut self, batch: RecordBatch) -> Result<TaskStreamWriteState> {
        if self.writer.is_none() {
            self.writer = Some(self.new_writer()?);
        }
        let (buffer_len, buffer_capacity) = {
            let writer = self.writer.as_mut().ok_or_else(|| {
                DataFusionError::Internal("storage shuffle writer is not present".to_string())
            })?;
            if let Err(error) = writer.write(&batch) {
                self.abort_active_upload().await;
                return Err(DataFusionError::External(Box::new(error)));
            }
            self.has_batches = true;
            let buf = writer.get_ref();
            (buf.len(), buf.capacity())
        };
        self.update_reservation(buffer_capacity).await?;
        let total_file_bytes = self.written_file_bytes.saturating_add(buffer_len);
        if total_file_bytes >= self.max_file_size {
            self.flush_file().await?;
        } else if buffer_len >= self.chunk_size {
            self.flush_multipart_chunk().await?;
        }
        Ok(TaskStreamWriteState::Active)
    }

    async fn commit(mut self: Box<Self>) -> Result<()> {
        self.flush_file().await
    }

    async fn abort(mut self: Box<Self>) -> Result<()> {
        self.abort_active_upload().await;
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
    async fn round_trip_streaming_uncompressed_and_compressed() {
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

            // Stored object is a standard Arrow IPC stream (starts with continuation marker).
            let (_, prefix) = manager.store_and_prefix(&key, &context).unwrap();
            let file_path = prefix.join("part-00000000000000000000.arrow");
            let stored = store.get(&file_path).await.unwrap().bytes().await.unwrap();
            assert_eq!(&stored[..4], &[0xFF, 0xFF, 0xFF, 0xFF]);

            let actual = manager
                .fetch_stream(key, None, schema, &context)
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap();
            assert_eq!(actual, expected);
        }
    }

    #[derive(Debug)]
    struct CountingUpload {
        inner: Box<dyn MultipartUpload>,
        part_calls: Arc<std::sync::atomic::AtomicUsize>,
        abort_calls: Arc<std::sync::atomic::AtomicUsize>,
    }

    #[tonic::async_trait]
    impl MultipartUpload for CountingUpload {
        fn put_part(&mut self, data: PutPayload) -> object_store::UploadPart {
            self.part_calls
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            self.inner.put_part(data)
        }

        async fn complete(&mut self) -> object_store::Result<object_store::PutResult> {
            self.inner.complete().await
        }

        async fn abort(&mut self) -> object_store::Result<()> {
            self.abort_calls
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            self.inner.abort().await
        }
    }

    #[derive(Debug)]
    struct ChunkedObjectStore {
        inner: Arc<InMemory>,
        read_chunk_bytes: usize,
        multipart_calls: std::sync::atomic::AtomicUsize,
        put_calls: std::sync::atomic::AtomicUsize,
        part_calls: Arc<std::sync::atomic::AtomicUsize>,
        abort_calls: Arc<std::sync::atomic::AtomicUsize>,
    }

    impl std::fmt::Display for ChunkedObjectStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "ChunkedObjectStore")
        }
    }

    #[tonic::async_trait]
    impl ObjectStore for ChunkedObjectStore {
        async fn put_opts(
            &self,
            location: &Path,
            payload: PutPayload,
            opts: object_store::PutOptions,
        ) -> object_store::Result<object_store::PutResult> {
            self.put_calls
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            self.inner.put_opts(location, payload, opts).await
        }

        async fn put_multipart_opts(
            &self,
            location: &Path,
            opts: object_store::PutMultipartOptions,
        ) -> object_store::Result<Box<dyn MultipartUpload>> {
            self.multipart_calls
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let inner = self.inner.put_multipart_opts(location, opts).await?;
            Ok(Box::new(CountingUpload {
                inner,
                part_calls: Arc::clone(&self.part_calls),
                abort_calls: Arc::clone(&self.abort_calls),
            }))
        }

        async fn get_opts(
            &self,
            location: &Path,
            options: object_store::GetOptions,
        ) -> object_store::Result<object_store::GetResult> {
            let res = self.inner.get_opts(location, options).await?;
            let meta = res.meta.clone();
            let range = res.range.clone();
            let attributes = res.attributes.clone();
            let extensions = res.extensions.clone();
            let full = res.bytes().await?;
            let step = self.read_chunk_bytes.max(1);
            let chunks: Vec<object_store::Result<Bytes>> = (0..full.len())
                .step_by(step)
                .map(|start| Ok(full.slice(start..(start + step).min(full.len()))))
                .collect();
            Ok(object_store::GetResult {
                payload: object_store::GetResultPayload::Stream(Box::pin(futures::stream::iter(
                    chunks,
                ))),
                meta,
                range,
                attributes,
                extensions,
            })
        }

        fn delete_stream(
            &self,
            locations: BoxStream<'static, object_store::Result<Path>>,
        ) -> BoxStream<'static, object_store::Result<Path>> {
            self.inner.delete_stream(locations)
        }

        fn list(
            &self,
            prefix: Option<&Path>,
        ) -> BoxStream<'static, object_store::Result<object_store::ObjectMeta>> {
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
    async fn multipart_streaming_write_and_chunked_streaming_read() {
        use std::sync::atomic::Ordering;

        let store = Arc::new(ChunkedObjectStore {
            inner: Arc::new(InMemory::new()),
            read_chunk_bytes: 17, // intentionally unaligned tiny chunks
            multipart_calls: std::sync::atomic::AtomicUsize::new(0),
            put_calls: std::sync::atomic::AtomicUsize::new(0),
            part_calls: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            abort_calls: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        });
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1024 * 1024));
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_pool(Arc::clone(&pool))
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
        let schema = test_schema();
        let key = test_key(1);
        let manager = StorageStreamManager::new(
            Some("memory:///shuffle".to_string()),
            "session-1".to_string(),
            64 * 1024, // max_file_size = 64 KiB
            ShuffleCompression::Lz4,
        );
        let (_, prefix) = manager.store_and_prefix(&key, &context).unwrap();
        let options = ShuffleCompression::Lz4.ipc_write_options().unwrap();
        let reservation = MemoryConsumer::new("StorageStreamSink").register(&pool);
        // chunk_size = 512 bytes forces multipart streaming within a single file.
        let mut sink = Box::new(StorageStreamSink::with_chunk_size(
            Arc::clone(&store) as Arc<dyn ObjectStore>,
            prefix,
            Arc::clone(&schema),
            options,
            64 * 1024,
            512,
            reservation,
        ));
        let expected: Vec<RecordBatch> = (0..6)
            .map(|i| test_batch(((i * 200)..((i + 1) * 200)).collect()))
            .collect();
        for batch in &expected {
            sink.write(batch.clone()).await.unwrap();
            // After each chunk flush, memory reservation drops back to 0.
            assert_eq!(pool.reserved(), 0);
        }
        sink.commit().await.unwrap();
        assert_eq!(pool.reserved(), 0);
        assert_eq!(store.multipart_calls.load(Ordering::SeqCst), 1);
        assert_eq!(store.put_calls.load(Ordering::SeqCst), 0);
        assert!(store.part_calls.load(Ordering::SeqCst) >= 2);

        // Streamed read across 17-byte chunks must decode all 6 batches identically.
        let actual = manager
            .fetch_stream(key, None, schema, &context)
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(actual, expected);
    }

    #[tokio::test]
    async fn abort_and_drop_clean_up_in_flight_multipart_upload() {
        use std::sync::atomic::Ordering;

        let store = Arc::new(ChunkedObjectStore {
            inner: Arc::new(InMemory::new()),
            read_chunk_bytes: 64,
            multipart_calls: std::sync::atomic::AtomicUsize::new(0),
            put_calls: std::sync::atomic::AtomicUsize::new(0),
            part_calls: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            abort_calls: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        });
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1024 * 1024));
        let schema = test_schema();
        let options = ShuffleCompression::None.ipc_write_options().unwrap();
        let prefix = Path::from("shuffle/session-1/job-1/stage-2/partition-3/attempt-4/channel-2");

        // 1. Explicit abort() invokes upload.abort().
        let mut sink = Box::new(StorageStreamSink::with_chunk_size(
            Arc::clone(&store) as Arc<dyn ObjectStore>,
            prefix.clone(),
            Arc::clone(&schema),
            options.clone(),
            64 * 1024,
            256,
            MemoryConsumer::new("StorageStreamSink").register(&pool),
        ));
        sink.write(test_batch((0..200).collect())).await.unwrap();
        assert!(sink.upload.is_some());
        sink.abort().await.unwrap();
        assert_eq!(pool.reserved(), 0);
        assert_eq!(store.abort_calls.load(Ordering::SeqCst), 1);

        // 2. Dropping a sink with an in-flight multipart upload spawns upload.abort().
        let mut drop_sink = Box::new(StorageStreamSink::with_chunk_size(
            Arc::clone(&store) as Arc<dyn ObjectStore>,
            prefix,
            schema,
            options,
            64 * 1024,
            256,
            MemoryConsumer::new("StorageStreamSink").register(&pool),
        ));
        drop_sink
            .write(test_batch((0..200).collect()))
            .await
            .unwrap();
        assert!(drop_sink.upload.is_some());
        drop(drop_sink);
        tokio::task::yield_now().await;
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        assert_eq!(pool.reserved(), 0);
        assert_eq!(store.abort_calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn truncated_ipc_stream_returns_error() {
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
        let batch = test_batch((0..128).collect());
        let mut writer = StreamWriter::try_new(Vec::new(), schema.as_ref()).unwrap();
        writer.write(&batch).unwrap();
        writer.finish().unwrap();
        let full = writer.into_inner().unwrap();
        let truncated = full[..full.len() / 2].to_vec();

        let (_, prefix) = manager.store_and_prefix(&key, &context).unwrap();
        let file_path = prefix.join("part-00000000000000000000.arrow");
        store
            .put(&file_path, PutPayload::from(truncated))
            .await
            .unwrap();

        let result = manager
            .fetch_stream(key, None, schema, &context)
            .unwrap()
            .try_collect::<Vec<_>>()
            .await;
        assert!(result.is_err());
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
