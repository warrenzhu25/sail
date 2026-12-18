// SPDX-License-Identifier: Apache-2.0

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};

use datafusion::arrow::datatypes::DataType;
use datafusion::catalog::memory::DataSourceExec;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::common::{DataFusionError, JoinType};
use datafusion::execution::TaskContext;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode, PreparedHashJoinBuild};
use datafusion::physical_plan::{
    ChildrenPropertiesMode, ExecutionPlan, ExecutionPlanProperties, ReplaceChildrenOptions,
};
use log::debug;
use tokio::sync::OnceCell;

use crate::error::ExecutionResult;
use crate::id::{JobId, WorkerId};
use crate::plan::StageInputExec;
use crate::task::definition::{TaskInput, TaskInputKey, TaskInputLocator};

const DEFAULT_PREPARED_BUILD_ENTRY_BYTES: usize = 64 * 1024 * 1024;
const DEFAULT_PREPARED_BUILD_TOTAL_BYTES: usize = 256 * 1024 * 1024;

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum BuildLocatorIdentity {
    Driver(Vec<(usize, usize, usize)>),
    Worker(Vec<(WorkerId, usize, usize, usize)>),
    Storage(Vec<(usize, usize, usize)>),
    ShuffleService(Vec<usize>),
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct BuildInputIdentity {
    stage: usize,
    locator: BuildLocatorIdentity,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(super) struct PreparedBuildKey {
    job_id: JobId,
    stage: usize,
    join_ordinal: usize,
    inputs: Vec<BuildInputIdentity>,
}

type PreparedBuildCell = Arc<OnceCell<Option<Arc<PreparedHashJoinBuild>>>>;

#[derive(Default)]
struct PreparedBuildCacheState {
    entries: HashMap<PreparedBuildKey, PreparedBuildCell>,
    sizes: HashMap<PreparedBuildKey, usize>,
    order: VecDeque<PreparedBuildKey>,
    total_bytes: usize,
}

/// Worker-level cache of DataFusion [`PreparedHashJoinBuild`] instances shared across
/// sibling tasks of the same `(job_id, stage)` running `CollectLeft` broadcast joins.
///
/// Instead of every task on a worker independently building an identical hash table over
/// the same replicated broadcast input, the first task builds once via
/// [`HashJoinExec::prepare_build`] and all sibling tasks attach the immutable build
/// zero-copy via `HashJoinExecBuilder::with_prepared_build`.
pub(crate) struct PreparedHashBuildCache {
    state: Mutex<PreparedBuildCacheState>,
    max_total_bytes: usize,
    max_entry_bytes: usize,
}

impl Default for PreparedHashBuildCache {
    fn default() -> Self {
        Self::with_budget(
            DEFAULT_PREPARED_BUILD_TOTAL_BYTES,
            DEFAULT_PREPARED_BUILD_ENTRY_BYTES,
        )
    }
}

impl PreparedHashBuildCache {
    pub(crate) fn with_budget(max_total_bytes: usize, max_entry_bytes: usize) -> Self {
        Self {
            state: Mutex::new(PreparedBuildCacheState::default()),
            max_total_bytes: max_total_bytes.max(1),
            max_entry_bytes: max_entry_bytes.max(1),
        }
    }
    fn get_or_create_cell(&self, key: &PreparedBuildKey) -> PreparedBuildCell {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        Arc::clone(
            state
                .entries
                .entry(key.clone())
                .or_insert_with(|| Arc::new(OnceCell::new())),
        )
    }

    fn record_size(&self, key: PreparedBuildKey, bytes: usize) {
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

    fn remove_key(&self, key: &PreparedBuildKey) {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        state.entries.remove(key);
        if let Some(sz) = state.sizes.remove(key) {
            state.total_bytes = state.total_bytes.saturating_sub(sz);
        }
        state.order.retain(|k| k != key);
    }

    pub(crate) fn close_job(&self, job_id: JobId) {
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

    pub(super) async fn get_or_prepare(
        &self,
        key: PreparedBuildKey,
        join: &HashJoinExec,
        context: &Arc<TaskContext>,
    ) -> ExecutionResult<Option<Arc<PreparedHashJoinBuild>>> {
        let cell = self.get_or_create_cell(&key);
        let key_for_init = key.clone();
        let result = cell
            .get_or_try_init(|| async move {
                let input_stream = join.left().execute(0, Arc::clone(context))?;
                match join
                    .prepare_build(
                        input_stream,
                        Arc::clone(context.memory_pool()),
                        Arc::clone(context.session_config().options()),
                    )
                    .await
                {
                    Ok(prepared) => {
                        let bytes = prepared.reserved_bytes();
                        debug!(
                            "prepared shared hash join build for job {} stage {} join #{}: {} rows, {} bytes",
                            key_for_init.job_id,
                            key_for_init.stage,
                            key_for_init.join_ordinal,
                            prepared.num_rows(),
                            bytes
                        );
                        if bytes <= self.max_entry_bytes {
                            self.record_size(key_for_init, bytes);
                            Ok(Some(prepared))
                        } else {
                            // Too large to pin in the worker cache; remove the key so sibling
                            // tasks fall back cleanly without pinning unbounded memory.
                            self.remove_key(&key_for_init);
                            Ok(Some(prepared))
                        }
                    }
                    Err(DataFusionError::Plan(msg)) => {
                        debug!(
                            "skipping shared hash join build for job {} stage {} join #{}: {msg}",
                            key_for_init.job_id, key_for_init.stage, key_for_init.join_ordinal
                        );
                        Ok(None)
                    }
                    Err(err) => {
                        self.remove_key(&key_for_init);
                        Err(err)
                    }
                }
            })
            .await?;
        Ok(result.clone())
    }

    #[cfg(test)]
    pub(crate) fn entry_count(&self) -> usize {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .entries
            .len()
    }
}

fn encode_input_keys(keys: &[TaskInputKey]) -> Vec<(usize, usize, usize)> {
    keys.iter()
        .map(|k| (k.partition, k.attempt, k.channel))
        .collect()
}

fn build_input_identity(input: &TaskInput) -> Option<BuildInputIdentity> {
    if !input.replicated {
        return None;
    }
    let locator = match input.locator.as_ref() {
        TaskInputLocator::Driver { keys } => {
            if keys.len() != 1 {
                return None;
            }
            BuildLocatorIdentity::Driver(encode_input_keys(&keys[0]))
        }
        TaskInputLocator::Worker { keys } => {
            if keys.len() != 1 {
                return None;
            }
            BuildLocatorIdentity::Worker(
                keys[0]
                    .iter()
                    .map(|(w, k)| (*w, k.partition, k.attempt, k.channel))
                    .collect(),
            )
        }
        TaskInputLocator::Storage { keys, slices } => {
            if keys.len() != 1 || slices.first().is_some_and(Option::is_some) {
                return None;
            }
            BuildLocatorIdentity::Storage(encode_input_keys(&keys[0]))
        }
        TaskInputLocator::ShuffleService { channels } => {
            if channels.len() != 1 {
                return None;
            }
            BuildLocatorIdentity::ShuffleService(channels[0].clone())
        }
    };
    Some(BuildInputIdentity {
        stage: input.stage,
        locator,
    })
}

fn is_prepared_build_eligible(join: &HashJoinExec) -> bool {
    if *join.join_type() != JoinType::Inner
        || *join.partition_mode() != PartitionMode::CollectLeft
        || join.null_aware
    {
        return false;
    }
    if join.left().output_partitioning().partition_count() != 1 {
        return false;
    }
    let left_schema = join.left().schema();
    let right_schema = join.right().schema();
    if left_schema.fields().iter().any(|field| {
        let ty = field.data_type();
        ty.primitive_width().is_none()
            && !matches!(
                ty,
                DataType::Null | DataType::Boolean | DataType::FixedSizeBinary(_) | DataType::Utf8
            )
    }) {
        return false;
    }
    join.on().iter().all(|(l, r)| {
        let (Some(l), Some(r)) = (l.downcast_ref::<Column>(), r.downcast_ref::<Column>()) else {
            return false;
        };
        match (l.data_type(&left_schema), r.data_type(&right_schema)) {
            (Ok(lt), Ok(rt)) => lt == rt,
            _ => false,
        }
    })
}

fn collect_replicated_build_inputs(
    left: &Arc<dyn ExecutionPlan>,
    inputs: &[TaskInput],
) -> Option<Vec<BuildInputIdentity>> {
    let mut identities = Vec::new();
    let mut eligible = true;
    let _ = left.apply(|node| {
        if node.downcast_ref::<DataSourceExec>().is_some() {
            eligible = false;
            return Ok(TreeNodeRecursion::Stop);
        }
        if let Some(placeholder) = node.downcast_ref::<StageInputExec<usize>>() {
            let Some(input) = inputs.get(*placeholder.input()) else {
                eligible = false;
                return Ok(TreeNodeRecursion::Stop);
            };
            let Some(identity) = build_input_identity(input) else {
                eligible = false;
                return Ok(TreeNodeRecursion::Stop);
            };
            identities.push(identity);
        }
        Ok(TreeNodeRecursion::Continue)
    });
    (eligible && !identities.is_empty()).then_some(identities)
}

/// Scans `plan` BEFORE `rewrite_shuffle` (while [`StageInputExec`] placeholders are still
/// present) and records the [`PreparedBuildKey`] of every eligible `CollectLeft`
/// [`HashJoinExec`] by its deterministic pre-order `join_ordinal`.
pub(super) fn collect_eligible_prepared_builds(
    job_id: JobId,
    stage: usize,
    plan: &Arc<dyn ExecutionPlan>,
    inputs: &[TaskInput],
) -> HashMap<usize, PreparedBuildKey> {
    fn visit(
        job_id: JobId,
        stage: usize,
        node: &Arc<dyn ExecutionPlan>,
        inputs: &[TaskInput],
        next_ordinal: &mut usize,
        out: &mut HashMap<usize, PreparedBuildKey>,
    ) {
        if let Some(join) = node.downcast_ref::<HashJoinExec>() {
            let ordinal = *next_ordinal;
            *next_ordinal += 1;
            if is_prepared_build_eligible(join)
                && let Some(build_inputs) = collect_replicated_build_inputs(join.left(), inputs)
            {
                out.insert(
                    ordinal,
                    PreparedBuildKey {
                        job_id,
                        stage,
                        join_ordinal: ordinal,
                        inputs: build_inputs,
                    },
                );
                // When attached, `join.left()` will be replaced by `EmptyExec`, so only
                // recurse into the probe side (`join.right()`).
                visit(job_id, stage, join.right(), inputs, next_ordinal, out);
                return;
            }
        }
        for child in node.children() {
            visit(job_id, stage, child, inputs, next_ordinal, out);
        }
    }

    let mut out = HashMap::new();
    let mut next_ordinal = 0;
    visit(job_id, stage, plan, inputs, &mut next_ordinal, &mut out);
    out
}

/// Attaches shared [`PreparedHashJoinBuild`] instances to eligible `CollectLeft`
/// [`HashJoinExec`] nodes in `plan` (after `rewrite_shuffle` has bound `ShuffleReadExec`).
pub(super) async fn attach_prepared_hash_builds(
    plan: Arc<dyn ExecutionPlan>,
    eligible: &HashMap<usize, PreparedBuildKey>,
    cache: &PreparedHashBuildCache,
    context: &Arc<TaskContext>,
) -> ExecutionResult<Arc<dyn ExecutionPlan>> {
    if eligible.is_empty() {
        return Ok(plan);
    }

    fn visit<'a>(
        node: Arc<dyn ExecutionPlan>,
        eligible: &'a HashMap<usize, PreparedBuildKey>,
        cache: &'a PreparedHashBuildCache,
        context: &'a Arc<TaskContext>,
        next_ordinal: &'a mut usize,
    ) -> futures::future::BoxFuture<'a, ExecutionResult<Arc<dyn ExecutionPlan>>> {
        Box::pin(async move {
            if let Some(join) = node.downcast_ref::<HashJoinExec>() {
                let ordinal = *next_ordinal;
                *next_ordinal += 1;
                if let Some(key) = eligible.get(&ordinal) {
                    let prepared = cache.get_or_prepare(key.clone(), join, context).await?;
                    let left = Arc::clone(join.left());
                    let orig_right = Arc::clone(join.right());
                    let new_right = visit(
                        Arc::clone(&orig_right),
                        eligible,
                        cache,
                        context,
                        next_ordinal,
                    )
                    .await?;
                    let new_node = if let Some(prepared) = prepared {
                        join.builder()
                            .with_new_children(vec![left, new_right])?
                            .with_prepared_build(prepared)
                            .build_exec()?
                    } else if !Arc::ptr_eq(&new_right, &orig_right) {
                        node.replace_children(
                            vec![left, new_right],
                            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
                        )?
                    } else {
                        node
                    };
                    return Ok(new_node);
                }
            }
            let children = node.children();
            if children.is_empty() {
                return Ok(node);
            }
            let mut new_children = Vec::with_capacity(children.len());
            let mut changed = false;
            for child in children {
                let updated =
                    visit(Arc::clone(child), eligible, cache, context, next_ordinal).await?;
                if !Arc::ptr_eq(&updated, child) {
                    changed = true;
                }
                new_children.push(updated);
            }
            if changed {
                Ok(node.replace_children(
                    new_children,
                    ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
                )?)
            } else {
                Ok(node)
            }
        })
    }

    let mut next_ordinal = 0;
    visit(plan, eligible, cache, context, &mut next_ordinal).await
}

#[expect(clippy::unwrap_used)]
#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use datafusion::arrow::array::{Int32Array, RecordBatch};
    use datafusion::arrow::datatypes::{Field, Schema};
    use datafusion::common::NullEquality;
    use datafusion::execution::SendableRecordBatchStream;
    use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryPool};
    use datafusion::execution::runtime_env::RuntimeEnvBuilder;
    use datafusion::physical_expr::{EquivalenceProperties, Partitioning};
    use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
    use datafusion::physical_plan::memory::MemoryStream;
    use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
    use datafusion::physical_plan::{DisplayAs, DisplayFormatType, PlanProperties};
    use datafusion::prelude::SessionConfig;
    use futures::TryStreamExt;

    use super::*;

    #[derive(Debug)]
    struct CountingBuildExec {
        batches: Vec<RecordBatch>,
        properties: Arc<PlanProperties>,
        executions: Arc<AtomicUsize>,
    }

    impl DisplayAs for CountingBuildExec {
        fn fmt_as(&self, _t: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
            write!(f, "CountingBuildExec")
        }
    }

    impl ExecutionPlan for CountingBuildExec {
        fn name(&self) -> &str {
            "CountingBuildExec"
        }

        fn properties(&self) -> &Arc<PlanProperties> {
            &self.properties
        }

        fn apply_expressions(
            &self,
            _f: &mut dyn FnMut(
                &Arc<dyn datafusion::physical_expr::PhysicalExpr>,
            ) -> datafusion::common::Result<TreeNodeRecursion>,
        ) -> datafusion::common::Result<TreeNodeRecursion> {
            Ok(TreeNodeRecursion::Continue)
        }

        fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
            vec![]
        }

        fn with_new_children(
            self: Arc<Self>,
            _children: Vec<Arc<dyn ExecutionPlan>>,
        ) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
            Ok(self)
        }

        fn execute(
            &self,
            _partition: usize,
            _context: Arc<TaskContext>,
        ) -> datafusion::common::Result<SendableRecordBatchStream> {
            self.executions.fetch_add(1, Ordering::SeqCst);
            let schema = self.schema();
            let stream = MemoryStream::try_new(self.batches.clone(), Arc::clone(&schema), None)?;
            Ok(Box::pin(RecordBatchStreamAdapter::new(schema, stream)))
        }
    }

    #[tokio::test]
    async fn shared_prepared_build_executes_build_once_across_concurrent_tasks_and_clears_on_close_job()
     {
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int32, false),
            Field::new("v", DataType::Int32, false),
        ]));
        let build_batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int32Array::from(vec![1, 2, 3, 4])),
                Arc::new(Int32Array::from(vec![10, 20, 30, 40])),
            ],
        )
        .unwrap();
        let probe_batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int32Array::from(vec![2, 4, 5])),
                Arc::new(Int32Array::from(vec![200, 400, 500])),
            ],
        )
        .unwrap();

        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(16 * 1024 * 1024));
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_pool(Arc::clone(&pool))
            .build_arc()
            .unwrap();
        let context = Arc::new(TaskContext::new(
            None,
            "session-1".to_string(),
            SessionConfig::new(),
            HashMap::new(),
            HashMap::new(),
            HashMap::new(),
            HashMap::new(),
            runtime,
        ));

        let build_execs = Arc::new(AtomicUsize::new(0));
        let probe_execs = Arc::new(AtomicUsize::new(0));
        let cache = Arc::new(PreparedHashBuildCache::default());

        let key = PreparedBuildKey {
            job_id: JobId::from(1),
            stage: 5,
            join_ordinal: 0,
            inputs: vec![BuildInputIdentity {
                stage: 4,
                locator: BuildLocatorIdentity::Storage(vec![(0, 0, 0)]),
            }],
        };
        let mut eligible = HashMap::new();
        eligible.insert(0usize, key);
        let eligible = Arc::new(eligible);

        let build_props = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(Arc::clone(&schema)),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Incremental,
            Boundedness::Bounded,
        ));
        let probe_props = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(Arc::clone(&schema)),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Incremental,
            Boundedness::Bounded,
        ));

        // 8 concurrent tasks on the same worker share 1 prepared build.
        let mut futs = Vec::new();
        for _ in 0..8 {
            let left: Arc<dyn ExecutionPlan> = Arc::new(CountingBuildExec {
                batches: vec![build_batch.clone()],
                properties: Arc::clone(&build_props),
                executions: Arc::clone(&build_execs),
            });
            let right: Arc<dyn ExecutionPlan> = Arc::new(CountingBuildExec {
                batches: vec![probe_batch.clone()],
                properties: Arc::clone(&probe_props),
                executions: Arc::clone(&probe_execs),
            });
            let join: Arc<dyn ExecutionPlan> = Arc::new(
                HashJoinExec::try_new(
                    left,
                    right,
                    vec![(Arc::new(Column::new("k", 0)), Arc::new(Column::new("k", 0)))],
                    None,
                    &JoinType::Inner,
                    None,
                    PartitionMode::CollectLeft,
                    NullEquality::NullEqualsNothing,
                    false,
                )
                .unwrap(),
            );
            let eligible = Arc::clone(&eligible);
            let cache = Arc::clone(&cache);
            let context = Arc::clone(&context);
            futs.push(async move {
                let plan = attach_prepared_hash_builds(join, &eligible, &cache, &context)
                    .await
                    .unwrap();
                let batches = plan
                    .execute(0, context)
                    .unwrap()
                    .try_collect::<Vec<_>>()
                    .await
                    .unwrap();
                batches.iter().map(RecordBatch::num_rows).sum::<usize>()
            });
        }

        let row_counts = futures::future::join_all(futs).await;
        assert_eq!(row_counts, vec![2; 8]);
        assert_eq!(
            build_execs.load(Ordering::SeqCst),
            1,
            "build input must be executed only once across 8 concurrent tasks"
        );
        assert_eq!(probe_execs.load(Ordering::SeqCst), 8);
        assert_eq!(cache.entry_count(), 1);
        assert!(pool.reserved() > 0);

        // Closing the job drops the prepared build and frees its MemoryPool reservation.
        cache.close_job(JobId::from(1));
        assert_eq!(cache.entry_count(), 0);
        assert_eq!(pool.reserved(), 0);
    }

    #[tokio::test]
    async fn trace_execution_plan_before_attach_prepared_build_succeeds() {
        use sail_telemetry::telemetry::global_metrics;
        use sail_telemetry::{TracingExecOptions, trace_execution_plan};

        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int32, false),
            Field::new("v", DataType::Int32, false),
        ]));
        let build_batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int32Array::from(vec![1, 2])),
                Arc::new(Int32Array::from(vec![10, 20])),
            ],
        )
        .unwrap();
        let probe_batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int32Array::from(vec![2, 3])),
                Arc::new(Int32Array::from(vec![200, 300])),
            ],
        )
        .unwrap();
        let props = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(Arc::clone(&schema)),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Incremental,
            Boundedness::Bounded,
        ));
        let left: Arc<dyn ExecutionPlan> = Arc::new(CountingBuildExec {
            batches: vec![build_batch],
            properties: Arc::clone(&props),
            executions: Arc::new(AtomicUsize::new(0)),
        });
        let right: Arc<dyn ExecutionPlan> = Arc::new(CountingBuildExec {
            batches: vec![probe_batch],
            properties: props,
            executions: Arc::new(AtomicUsize::new(0)),
        });
        let join: Arc<dyn ExecutionPlan> = Arc::new(
            HashJoinExec::try_new(
                left,
                right,
                vec![(Arc::new(Column::new("k", 0)), Arc::new(Column::new("k", 0)))],
                None,
                &JoinType::Inner,
                None,
                PartitionMode::CollectLeft,
                NullEquality::NullEqualsNothing,
                false,
            )
            .unwrap(),
        );
        let traced = trace_execution_plan(
            join,
            TracingExecOptions {
                metrics: global_metrics(),
                session_id: Some("session-1".to_string()),
                job_id: Some(1),
                stage: Some(4),
                attempt: Some(0),
                operator_id: None,
            },
        )
        .unwrap();

        let mut eligible = HashMap::new();
        eligible.insert(
            0usize,
            PreparedBuildKey {
                job_id: JobId::from(1),
                stage: 4,
                join_ordinal: 0,
                inputs: vec![BuildInputIdentity {
                    stage: 3,
                    locator: BuildLocatorIdentity::Storage(vec![(0, 0, 0)]),
                }],
            },
        );
        let cache = PreparedHashBuildCache::default();
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(16 * 1024 * 1024));
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_pool(pool)
            .build_arc()
            .unwrap();
        let context = Arc::new(TaskContext::new(
            None,
            "session-1".to_string(),
            SessionConfig::new(),
            HashMap::new(),
            HashMap::new(),
            HashMap::new(),
            HashMap::new(),
            runtime,
        ));

        let attached = attach_prepared_hash_builds(traced, &eligible, &cache, &context)
            .await
            .unwrap();
        let batches = attached
            .execute(0, context)
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(rows, 1);
    }
}
