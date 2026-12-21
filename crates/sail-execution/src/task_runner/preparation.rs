// SPDX-License-Identifier: Apache-2.0

use std::fmt::{self, Formatter};
use std::sync::Arc;
use std::time::Instant;

use datafusion::arrow::datatypes::Schema;
use datafusion::catalog::memory::DataSourceExec;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode, TreeNodeRecursion};
use datafusion::common::{DataFusionError, internal_err};
use datafusion::datasource::physical_plan::{FileScanConfig, FileScanConfigBuilder, ParquetSource};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::{Partitioning, PhysicalExpr};
use datafusion::physical_expr_adapter::PhysicalExprAdapterFactory;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_optimizer::ensure_coop::EnsureCooperative;
use datafusion::physical_plan::display::DisplayableExecutionPlan;
use datafusion::physical_plan::joins::{
    CrossJoinExec, HashJoinExec, NestedLoopJoinExec, PartitionMode,
};
use datafusion::physical_plan::scalar_subquery::ScalarSubqueryExec;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::union::UnionExec;
use datafusion::physical_plan::{
    ChildrenPropertiesMode, DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties,
    PlanProperties, ReplaceChildrenOptions,
};
use datafusion_proto::protobuf::PhysicalPlanNode;
use futures::{StreamExt, TryStreamExt};
use log::debug;
use sail_common::actor::ActorHandle;
use sail_common::runtime::RuntimeHandle;
use sail_common_datafusion::extension::{TaskAttemptNumber, task_context_with_extension};
use sail_common_datafusion::schema_evolution::SchemaEvolutionPhysicalExprAdapterFactory;
use sail_telemetry::telemetry::global_metrics;
use sail_telemetry::{TracingExecOptions, trace_execution_plan};
use tokio_util::sync::{CancellationToken, DropGuard};

use crate::dynamic_filter::{
    DynamicFilterRegistry, extract_plan_dynamic_filters, watch_producer_dynamic_filter,
};
use crate::error::{ExecutionError, ExecutionResult};
use crate::id::{TaskKey, TaskKeyDisplay};
use crate::plan::{ShuffleReadExec, ShuffleWriteExec, StageInputExec};
use crate::proto::{RemoteExecutionCodec, proto_to_physical_plan_with_dynamic_filters};
use crate::stream::accessor::TaskStreamFactory;
use crate::task::definition::{TaskDefinition, TaskInput, TaskOutput};
use crate::task_runner::TaskRunnerActor;
use crate::task_runner::prepared_build::{
    PreparedBuildKey, PreparedHashBuildCache, attach_prepared_hash_builds,
    collect_eligible_prepared_builds,
};

pub(super) struct TaskPreparation {
    pub session_id: String,
    pub handle: ActorHandle<TaskRunnerActor>,
    pub runtime: RuntimeHandle,
    pub dynamic_filters: Arc<DynamicFilterRegistry>,
    pub prepared_builds: Arc<PreparedHashBuildCache>,
    pub celeborn: bool,
}

struct PreparedTaskPlan {
    plan: Arc<dyn ExecutionPlan>,
    eligible_builds: std::collections::HashMap<usize, PreparedBuildKey>,
    reads: Vec<ShuffleReadExec>,
    watcher_guards: Vec<DropGuard>,
    watcher_handles: Vec<tokio::task::JoinHandle<()>>,
    context: Arc<TaskContext>,
}

impl TaskPreparation {
    /// The returned schema belongs to ShuffleWriteExec's completion stream, not the stage's data.
    pub fn stream(
        self,
        key: TaskKey,
        definition: Arc<TaskDefinition>,
        proto: Arc<PhysicalPlanNode>,
        context: Arc<TaskContext>,
    ) -> SendableRecordBatchStream {
        let prepared_builds = Arc::clone(&self.prepared_builds);
        let partition = key.partition;
        preparation_stream_async(
            key.clone(),
            move |canceled| self.prepare_plan(&key, &definition, &proto, &canceled, context),
            move |prepared, canceled| async move {
                struct PendingReads(Option<Vec<ShuffleReadExec>>);
                impl Drop for PendingReads {
                    fn drop(&mut self) {
                        if let Some(reads) = self.0.take() {
                            for read in &reads {
                                read.release_unexecuted();
                            }
                        }
                    }
                }
                let mut pending_reads = PendingReads(Some(prepared.reads));
                let _watcher_guards = prepared.watcher_guards;
                let watcher_handles = prepared.watcher_handles;
                let plan = attach_prepared_hash_builds(
                    prepared.plan,
                    &prepared.eligible_builds,
                    &prepared_builds,
                    &prepared.context,
                )
                .await?;
                if canceled.is_cancelled() {
                    return Err(ExecutionError::InternalError(
                        "task canceled during preparation".into(),
                    ));
                }
                // Inject `CooperativeExec` right before execution (deferred from physical
                // optimization in cluster mode so `JobGraph`, stage reuse, dynamic filters, AQE,
                // and protobuf serialization operate on unwrapped plans). Idempotent if already
                // wrapped.
                let plan = EnsureCooperative::new()
                    .optimize(plan, prepared.context.session_config().options())?;
                let stream = plan.execute(partition, prepared.context)?;
                Ok(release_unexecuted_on_drop(
                    stream,
                    pending_reads.0.take().unwrap_or_default(),
                    _watcher_guards,
                    watcher_handles,
                ))
            },
        )
    }

    fn prepare_plan(
        &self,
        key: &TaskKey,
        definition: &TaskDefinition,
        proto: &PhysicalPlanNode,
        canceled: &CancellationToken,
        context: Arc<TaskContext>,
    ) -> ExecutionResult<PreparedTaskPlan> {
        let context =
            task_context_with_extension(&context, Arc::new(TaskAttemptNumber(key.attempt)));
        let (plan, decoded_filters) =
            proto_to_physical_plan_with_dynamic_filters(&context, &RemoteExecutionCodec, proto)?;
        let plan_filters = extract_plan_dynamic_filters(&plan, decoded_filters);
        for (filter_id, filter) in plan_filters.consumers {
            self.dynamic_filters.register_consumer(
                key.job_id,
                filter_id,
                filter,
                &context,
                &RemoteExecutionCodec,
            )?;
        }
        let plan = self.rewrite_file_scans(plan)?;
        let plan = self.rewrite_single_partition_dynamic_filter_joins(key.partition, plan)?;
        let eligible_builds =
            collect_eligible_prepared_builds(key.job_id, key.stage, &plan, &definition.inputs);
        let plan = self.rewrite_shuffle(
            key,
            &definition.inputs,
            &definition.output,
            plan,
            context.clone(),
        )?;
        let mut reads = vec![];
        plan.apply(|node| {
            if let Some(read) = node.downcast_ref::<ShuffleReadExec>() {
                reads.push(read.clone());
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        debug!(
            "{} execution plan\n{}",
            TaskKeyDisplay(key),
            DisplayableExecutionPlan::new(plan.as_ref()).indent(true)
        );
        // Trace the plan BEFORE attaching `PreparedHashJoinBuild`: DataFusion's
        // `HashJoinExec::with_new_children` rejects replacing `left` (which `trace_execution_plan`
        // does when wrapping children in `TracingExec`) after a prepared build is attached.
        let plan = trace_execution_plan(
            plan,
            TracingExecOptions {
                metrics: global_metrics(),
                session_id: Some(self.session_id.clone()),
                job_id: Some(key.job_id.into()),
                stage: Some(key.stage),
                attempt: Some(key.attempt),
                operator_id: None,
            },
        )?;
        if canceled.is_cancelled() {
            return Err(ExecutionError::InternalError(
                "task canceled during preparation".into(),
            ));
        }
        let mut watcher_guards = Vec::with_capacity(plan_filters.producers.len());
        let mut watcher_handles = Vec::with_capacity(plan_filters.producers.len());
        let has_producers = !plan_filters.producers.is_empty();
        for (filter_id, producer) in plan_filters.producers {
            let await_on_eof = producer.await_on_eof;
            let watcher_cancel = CancellationToken::new();
            watcher_guards.push(watcher_cancel.clone().drop_guard());
            let join_handle = self.runtime.primary().spawn(watch_producer_dynamic_filter(
                self.handle.clone(),
                key.clone(),
                filter_id,
                producer,
                watcher_cancel,
            ));
            if await_on_eof {
                watcher_handles.push(join_handle);
            }
        }
        let context = if has_producers
            && !context
                .session_config()
                .options()
                .optimizer
                .enable_join_dynamic_filter_pushdown
        {
            let mut config = context.session_config().clone();
            config
                .options_mut()
                .optimizer
                .enable_join_dynamic_filter_pushdown = true;
            Arc::new(TaskContext::new(
                context.task_id(),
                context.session_id(),
                config,
                context.scalar_functions().clone(),
                context.higher_order_functions().clone(),
                context.aggregate_functions().clone(),
                context.window_functions().clone(),
                context.runtime_env(),
            ))
        } else {
            context
        };
        Ok(PreparedTaskPlan {
            plan,
            eligible_builds,
            reads,
            watcher_guards,
            watcher_handles,
            context,
        })
    }

    fn rewrite_file_scans(
        &self,
        plan: Arc<dyn ExecutionPlan>,
    ) -> ExecutionResult<Arc<dyn ExecutionPlan>> {
        let result = plan.transform(|node| {
            if let Some(ds) = node.downcast_ref::<DataSourceExec>()
                && let Some(base_config) = ds.data_source().downcast_ref::<FileScanConfig>()
            {
                // DataFusion file scans can use process-local sibling state to let
                // partitions steal work from a shared queue of all file groups. In Sail
                // cluster mode each partition runs as an isolated task with its own
                // deserialized plan, so that queue would be recreated in every task and
                // every task would scan every file. Preserve-order disables sibling
                // work sharing and keeps each task on its own file group.
                let mut builder =
                    FileScanConfigBuilder::from(base_config.clone()).with_preserve_order(true);
                if ds.downcast_to_file_source::<ParquetSource>().is_some()
                    && base_config.expr_adapter_factory.is_none()
                {
                    let adapter_factory: Arc<dyn PhysicalExprAdapterFactory> =
                        Arc::new(SchemaEvolutionPhysicalExprAdapterFactory {});
                    builder = builder.with_expr_adapter(Some(adapter_factory));
                }
                return Ok(Transformed::yes(
                    DataSourceExec::from_data_source(builder.build()) as Arc<dyn ExecutionPlan>,
                ));
            }
            Ok(Transformed::no(node))
        });
        Ok(result.data()?)
    }

    /// Rewrites multi-partition `HashJoinExec` nodes that produce a dynamic filter so their
    /// local `SharedBoundsAccumulator` expects 1 partition report instead of `N`.
    ///
    /// DataFusion's `HashJoinExec` waits until all `N` partitions of the plan instance report
    /// build bounds before updating its `DynamicFilterPhysicalExpr`. In Sail cluster execution
    /// each task decodes its own plan instance and executes only `key.partition`, so without
    /// slicing the join's children to 1 partition for this task, the accumulator would wait
    /// forever at `1 / N` and never emit a dynamic filter update.
    fn rewrite_single_partition_dynamic_filter_joins(
        &self,
        partition: usize,
        plan: Arc<dyn ExecutionPlan>,
    ) -> ExecutionResult<Arc<dyn ExecutionPlan>> {
        rewrite_single_partition_dynamic_filter_joins_for_partition(partition, plan)
    }

    fn rewrite_shuffle(
        &self,
        key: &TaskKey,
        inputs: &[TaskInput],
        output: &TaskOutput,
        plan: Arc<dyn ExecutionPlan>,
        context: Arc<TaskContext>,
    ) -> ExecutionResult<Arc<dyn ExecutionPlan>> {
        let mappers = plan.output_partitioning().partition_count();
        let streams =
            TaskStreamFactory::new(self.handle.clone(), context.clone(), self.celeborn, mappers);
        let result = {
            let streams = streams.clone();
            plan.transform(move |node| {
                if let Some(placeholder) = node.downcast_ref::<StageInputExec<usize>>() {
                    let Some(input) = inputs.get(*placeholder.input()) else {
                        return internal_err!(
                            "stage input index {} out of bounds for {}",
                            placeholder.input(),
                            TaskKeyDisplay(key)
                        );
                    };
                    return Ok(Transformed::yes(Arc::new(ShuffleReadExec::new(
                        streams.reader(key.clone(), input.clone(), placeholder.schema()),
                        placeholder.properties().clone(),
                        input.replicated,
                    ))));
                }
                Ok(Transformed::no(node))
            })
        };
        let plan = result.data()?;
        let schema = plan.schema();
        let partitioning = output.shuffle_partitioning(&context, &schema, &RemoteExecutionCodec)?;
        // The writer encodes the rows as they are written, without a channel column.
        let writer = streams.writer(
            key.clone(),
            output.clone(),
            partitioning.payload_schema(&schema),
        );
        Ok(Arc::new(ShuffleWriteExec::new(plan, writer, partitioning)))
    }
}

/// Releases the inputs the task never executed and cancels producer dynamic filter watchers
/// once its stream is dropped, which happens when the task succeeds, fails, or is canceled.
/// On clean EOF, awaits producer watcher handles before yielding `None` so final dynamic filter
/// reports reach the driver strictly before `TaskStatus::Succeeded`.
fn release_unexecuted_on_drop(
    stream: SendableRecordBatchStream,
    reads: Vec<ShuffleReadExec>,
    watcher_guards: Vec<DropGuard>,
    watcher_handles: Vec<tokio::task::JoinHandle<()>>,
) -> SendableRecordBatchStream {
    struct Guard(Vec<ShuffleReadExec>, #[allow(dead_code)] Vec<DropGuard>);

    impl Drop for Guard {
        fn drop(&mut self) {
            for read in &self.0 {
                read.release_unexecuted();
            }
        }
    }

    let guard = Guard(reads, watcher_guards);
    let schema = stream.schema();
    if watcher_handles.is_empty() {
        return Box::pin(RecordBatchStreamAdapter::new(
            schema,
            stream.map(move |item| {
                let _ = &guard;
                item
            }),
        ));
    }
    let output = futures::stream::unfold(
        (stream, Some(watcher_handles), guard),
        |(mut stream, mut handles, guard)| async move {
            match stream.next().await {
                Some(item) => {
                    if item.is_err() {
                        // On stream error, do not wait for watchers; dropping `guard` cancels them.
                        handles = None;
                    }
                    Some((item, (stream, handles, guard)))
                }
                None => {
                    if let Some(handles) = handles.take() {
                        for handle in handles {
                            let _ = handle.await;
                        }
                    }
                    drop(guard);
                    None
                }
            }
        },
    );
    Box::pin(RecordBatchStreamAdapter::new(schema, output))
}

/// Dropping the pending stream cancels preparation cooperatively. The blocking task owns
/// its inputs and result, so Tokio drops an abandoned result even after the monitor exits.
#[cfg(test)]
fn preparation_stream(
    key: TaskKey,
    prepare: impl FnOnce(CancellationToken) -> ExecutionResult<SendableRecordBatchStream>
    + Send
    + 'static,
) -> SendableRecordBatchStream {
    preparation_stream_async(key, prepare, |stream, _| async move { Ok(stream) })
}

fn preparation_stream_async<T, F, Fut>(
    key: TaskKey,
    prepare: impl FnOnce(CancellationToken) -> ExecutionResult<T> + Send + 'static,
    execute: F,
) -> SendableRecordBatchStream
where
    T: Send + 'static,
    F: FnOnce(T, CancellationToken) -> Fut + Send + 'static,
    Fut: Future<Output = ExecutionResult<SendableRecordBatchStream>> + Send + 'static,
{
    let stream = futures::stream::once(async move {
        let canceled = CancellationToken::new();
        let _cancel_on_drop = canceled.clone().drop_guard();
        let queued = Instant::now();
        let span = fastrace::Span::enter_with_local_parent("TaskPreparation");
        let canceled_for_blocking = canceled.clone();
        let prepared = tokio::task::spawn_blocking(move || {
            let _parent = span.set_local_parent();
            let started = Instant::now();
            if canceled_for_blocking.is_cancelled() {
                return Err(ExecutionError::InternalError(
                    "task canceled before preparation".into(),
                ));
            }
            let result = prepare(canceled_for_blocking);
            debug!(
                "{} preparation wait={:?} duration={:?}",
                TaskKeyDisplay(&key),
                started.duration_since(queued),
                started.elapsed()
            );
            result
        })
        .await
        .map_err(|error| DataFusionError::External(Box::new(error)))?
        .map_err(|error| DataFusionError::External(Box::new(error)))?;
        execute(prepared, canceled)
            .await
            .map_err(|error| DataFusionError::External(Box::new(error)))
    })
    .try_flatten();
    Box::pin(RecordBatchStreamAdapter::new(
        Arc::new(Schema::empty()),
        stream,
    ))
}

/// Exposes a single `partition` of an underlying multi-partition plan as partition `0` of a
/// 1-partition plan so task-local `HashJoinExec` dynamic filter accumulators finalize after
/// this task's single partition builds.
#[derive(Debug)]
struct SinglePartitionSelectExec {
    input: Arc<dyn ExecutionPlan>,
    partition: usize,
    properties: Arc<PlanProperties>,
}

impl SinglePartitionSelectExec {
    fn new(input: Arc<dyn ExecutionPlan>, partition: usize) -> Self {
        let mut properties = input.properties().as_ref().clone();
        properties.partitioning = Partitioning::UnknownPartitioning(1);
        Self {
            input,
            partition,
            properties: Arc::new(properties),
        }
    }
}

impl DisplayAs for SinglePartitionSelectExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut Formatter) -> fmt::Result {
        write!(f, "SinglePartitionSelectExec: partition={}", self.partition)
    }
}

impl ExecutionPlan for SinglePartitionSelectExec {
    fn name(&self) -> &str {
        "SinglePartitionSelectExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> datafusion::common::Result<TreeNodeRecursion>,
    ) -> datafusion::common::Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    #[expect(deprecated)]
    fn replace_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
        _options: datafusion::physical_plan::ReplaceChildrenOptions,
    ) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
        self.with_new_children(children)
    }

    fn with_new_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
        if children.len() != 1 {
            return internal_err!(
                "SinglePartitionSelectExec expects 1 child, got {}",
                children.len()
            );
        }
        Ok(Arc::new(Self::new(children.remove(0), self.partition)))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> datafusion::common::Result<SendableRecordBatchStream> {
        if partition != 0 {
            return internal_err!(
                "SinglePartitionSelectExec only supports partition 0, got {partition}"
            );
        }
        self.input.execute(self.partition, context)
    }
}

/// Restores the original multi-partition `PlanProperties` above a 1-partition `HashJoinExec`
/// rewritten by [`TaskPreparation::rewrite_single_partition_dynamic_filter_joins`].
#[derive(Debug)]
struct PartitionRemapExec {
    input: Arc<dyn ExecutionPlan>,
    properties: Arc<PlanProperties>,
}

impl PartitionRemapExec {
    fn new(input: Arc<dyn ExecutionPlan>, properties: Arc<PlanProperties>) -> Self {
        Self { input, properties }
    }
}

impl DisplayAs for PartitionRemapExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut Formatter) -> fmt::Result {
        write!(
            f,
            "PartitionRemapExec: partitioning={}",
            self.properties.output_partitioning()
        )
    }
}

impl ExecutionPlan for PartitionRemapExec {
    fn name(&self) -> &str {
        "PartitionRemapExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> datafusion::common::Result<TreeNodeRecursion>,
    ) -> datafusion::common::Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    #[expect(deprecated)]
    fn replace_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
        _options: datafusion::physical_plan::ReplaceChildrenOptions,
    ) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
        self.with_new_children(children)
    }

    fn with_new_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
        if children.len() != 1 {
            return internal_err!("PartitionRemapExec expects 1 child, got {}", children.len());
        }
        Ok(Arc::new(Self::new(
            children.remove(0),
            Arc::clone(&self.properties),
        )))
    }

    fn execute(
        &self,
        _partition: usize,
        context: Arc<TaskContext>,
    ) -> datafusion::common::Result<SendableRecordBatchStream> {
        self.input.execute(0, context)
    }
}

/// Top-down partition-aware rewrite for multi-partition `HashJoinExec` nodes that
/// produce a dynamic filter.
///
/// Tracks the child-local partition index across `UnionExec` (where stage partition
/// `p` maps to `p - offset` of the single active branch) and stops descending across
/// operators that execute all child partitions locally (such as `CoalescePartitionsExec`
/// or `RepartitionExec`).
fn rewrite_single_partition_dynamic_filter_joins_for_partition(
    partition: usize,
    node: Arc<dyn ExecutionPlan>,
) -> ExecutionResult<Arc<dyn ExecutionPlan>> {
    let parent_partitions = node.output_partitioning().partition_count();

    if node.is::<UnionExec>() {
        let children = node.children();
        let mut offset = 0usize;
        let mut new_children = Vec::with_capacity(children.len());
        let mut changed = false;
        for child in children {
            let child_parts = child.output_partitioning().partition_count();
            if partition >= offset && partition < offset + child_parts {
                let local_p = partition - offset;
                let rewritten = rewrite_single_partition_dynamic_filter_joins_for_partition(
                    local_p,
                    Arc::clone(child),
                )?;
                changed = true;
                new_children.push(rewritten);
            } else {
                new_children.push(Arc::clone(child));
            }
            offset += child_parts;
        }
        if !changed {
            return Ok(node);
        }
        return Ok(node.replace_children(
            new_children,
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
        )?);
    }

    if node.is::<ScalarSubqueryExec>() {
        let children = node.children();
        if let Some((main, subqueries)) = children.split_first()
            && main.output_partitioning().partition_count() == parent_partitions
        {
            let rewritten_main = rewrite_single_partition_dynamic_filter_joins_for_partition(
                partition,
                Arc::clone(main),
            )?;
            let mut new_children = Vec::with_capacity(children.len());
            new_children.push(rewritten_main);
            new_children.extend(subqueries.iter().map(|c| Arc::clone(c)));
            return Ok(node.replace_children(
                new_children,
                ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
            )?);
        }
        return Ok(node);
    }

    if node.is::<CrossJoinExec>() || node.is::<NestedLoopJoinExec>() {
        let children = node.children();
        if children.len() == 2
            && children[1].output_partitioning().partition_count() == parent_partitions
        {
            let left = Arc::clone(children[0]);
            let right = rewrite_single_partition_dynamic_filter_joins_for_partition(
                partition,
                Arc::clone(children[1]),
            )?;
            return Ok(node.replace_children(
                vec![left, right],
                ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
            )?);
        }
        return Ok(node);
    }

    if let Some(join) = node.downcast_ref::<HashJoinExec>() {
        let rewritten_children = if parent_partitions > 1
            && !join.dynamic_expressions_produced().is_empty()
        {
            let right_parts = join.right().output_partitioning().partition_count();
            let left_parts = join.left().output_partitioning().partition_count();
            let orig_properties = Arc::clone(join.properties());
            let (new_left, new_right): (Arc<dyn ExecutionPlan>, Arc<dyn ExecutionPlan>) = match join
                .partition_mode()
            {
                PartitionMode::CollectLeft if partition < right_parts => {
                    let right = rewrite_single_partition_dynamic_filter_joins_for_partition(
                        partition,
                        Arc::clone(join.right()),
                    )?;
                    (
                        Arc::clone(join.left()),
                        Arc::new(SinglePartitionSelectExec::new(right, partition)),
                    )
                }
                PartitionMode::Partitioned if partition < left_parts && partition < right_parts => {
                    let left = rewrite_single_partition_dynamic_filter_joins_for_partition(
                        partition,
                        Arc::clone(join.left()),
                    )?;
                    let right = rewrite_single_partition_dynamic_filter_joins_for_partition(
                        partition,
                        Arc::clone(join.right()),
                    )?;
                    (
                        Arc::new(SinglePartitionSelectExec::new(left, partition)),
                        Arc::new(SinglePartitionSelectExec::new(right, partition)),
                    )
                }
                _ => return Ok(node),
            };
            let rebuilt = node.replace_children(
                vec![new_left, new_right],
                ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
            )?;
            return Ok(Arc::new(PartitionRemapExec::new(rebuilt, orig_properties))
                as Arc<dyn ExecutionPlan>);
        } else {
            let left = if join.left().output_partitioning().partition_count() == parent_partitions {
                rewrite_single_partition_dynamic_filter_joins_for_partition(
                    partition,
                    Arc::clone(join.left()),
                )?
            } else {
                Arc::clone(join.left())
            };
            let right = if join.right().output_partitioning().partition_count() == parent_partitions
            {
                rewrite_single_partition_dynamic_filter_joins_for_partition(
                    partition,
                    Arc::clone(join.right()),
                )?
            } else {
                Arc::clone(join.right())
            };
            vec![left, right]
        };
        return Ok(node.replace_children(
            rewritten_children,
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
        )?);
    }

    let children = node.children();
    if children.is_empty() {
        return Ok(node);
    }
    // Only descend through 1:1 partition-preserving operators; operators like
    // CoalescePartitionsExec or RepartitionExec execute all child partitions locally.
    if children
        .iter()
        .any(|c| c.output_partitioning().partition_count() != parent_partitions)
    {
        return Ok(node);
    }
    let mut new_children = Vec::with_capacity(children.len());
    for child in children {
        new_children.push(rewrite_single_partition_dynamic_filter_joins_for_partition(
            partition,
            Arc::clone(child),
        )?);
    }
    Ok(node.replace_children(
        new_children,
        ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
    )?)
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};

    use futures::StreamExt;
    use tokio::sync::oneshot;

    use super::*;
    use crate::id::JobId;

    fn key() -> TaskKey {
        TaskKey {
            job_id: JobId::from(1),
            stage: 0,
            partition: 0,
            attempt: 0,
        }
    }

    #[tokio::test]
    async fn dropping_an_unpolled_stream_does_not_prepare() {
        let started = Arc::new(AtomicBool::new(false));
        let flag = started.clone();
        let stream = preparation_stream(key(), move |_| {
            flag.store(true, Ordering::SeqCst);
            Err(ExecutionError::InternalError("should never start".into()))
        });
        assert!(stream.schema().fields().is_empty());
        drop(stream);
        assert!(!started.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn preparation_errors_and_panics_are_stream_errors()
    -> Result<(), Box<dyn std::error::Error>> {
        let mut stream = preparation_stream(key(), |_| {
            Err(ExecutionError::InvalidArgument("bad plan".into()))
        });
        assert!(
            stream
                .next()
                .await
                .ok_or("missing preparation error")?
                .is_err()
        );
        assert!(stream.next().await.is_none());
        let mut stream = preparation_stream(key(), |_| {
            std::panic::resume_unwind(Box::new("construction panic"))
        });
        assert!(stream.next().await.ok_or("missing panic error")?.is_err());
        Ok(())
    }

    struct DropSignal(Option<oneshot::Sender<()>>);

    impl Drop for DropSignal {
        fn drop(&mut self) {
            if let Some(sender) = self.0.take() {
                let _ = sender.send(());
            }
        }
    }

    #[tokio::test]
    async fn cancellation_during_preparation_drops_the_abandoned_result()
    -> Result<(), Box<dyn std::error::Error>> {
        let (started, ready) = oneshot::channel();
        let (release, blocked) = std::sync::mpsc::channel();
        let (observed, canceled) = oneshot::channel();
        let (dropped, result_dropped) = oneshot::channel();
        let mut stream = preparation_stream(key(), move |token| {
            let _ = started.send(());
            blocked
                .recv()
                .map_err(|e| ExecutionError::InternalError(e.to_string()))?;
            let _ = observed.send(token.is_cancelled());
            let guard = DropSignal(Some(dropped));
            let inner = futures::stream::once(async move {
                let _guard = guard;
                futures::future::pending().await
            });
            Ok(Box::pin(RecordBatchStreamAdapter::new(
                Arc::new(Schema::empty()),
                inner,
            )))
        });
        let mut next = Box::pin(stream.next());
        assert!(futures::poll!(next.as_mut()).is_pending());
        ready.await?;
        drop(next);
        drop(stream);
        release.send(())?;
        assert!(canceled.await?);
        tokio::time::timeout(std::time::Duration::from_secs(5), result_dropped).await??;
        Ok(())
    }

    #[tokio::test]
    async fn union_dynamic_filter_join_rewrites_with_branch_local_partition()
    -> Result<(), Box<dyn std::error::Error>> {
        use datafusion::arrow::datatypes::{DataType, Field};
        use datafusion::config::ConfigOptions;
        use datafusion::datasource::memory::MemorySourceConfig;
        use datafusion::logical_expr::JoinType;
        use datafusion::physical_expr::expressions::col;
        use datafusion::physical_optimizer::PhysicalOptimizerRule;
        use datafusion::physical_optimizer::filter_pushdown::FilterPushdown;
        use datafusion::prelude::SessionContext;

        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int32, false)]));
        let make_branch = || -> Result<Arc<dyn ExecutionPlan>, Box<dyn std::error::Error>> {
            let left =
                MemorySourceConfig::try_new_exec(&[vec![], vec![]], Arc::clone(&schema), None)?;
            let right =
                MemorySourceConfig::try_new_exec(&[vec![], vec![]], Arc::clone(&schema), None)?;
            let on = vec![(col("k", &schema)?, col("k", &schema)?)];
            let join: Arc<dyn ExecutionPlan> = Arc::new(HashJoinExec::try_new(
                left,
                right,
                on,
                None,
                &JoinType::Inner,
                None,
                PartitionMode::Partitioned,
                datafusion::common::NullEquality::NullEqualsNothing,
                false,
            )?);
            let mut cfg = ConfigOptions::default();
            cfg.optimizer.enable_dynamic_filter_pushdown = true;
            cfg.optimizer.enable_join_dynamic_filter_pushdown = true;
            Ok(FilterPushdown::new_post_optimization().optimize(join, &cfg)?)
        };

        let union_plan = UnionExec::try_new(vec![make_branch()?, make_branch()?])?;
        assert_eq!(union_plan.output_partitioning().partition_count(), 4);

        // Stage partition 3 belongs to branch 1, local partition 1.
        // Without UnionExec offset tracking, SinglePartitionSelectExec received partition 3
        // on a 2-partition child and failed with out-of-bounds partition index!
        let rewritten = rewrite_single_partition_dynamic_filter_joins_for_partition(3, union_plan)?;
        let ctx = SessionContext::new();
        let mut stream = rewritten.execute(3, ctx.task_ctx())?;
        while let Some(batch) = stream.next().await {
            let _ = batch?;
        }
        Ok(())
    }

    #[tokio::test]
    async fn scalar_subquery_dynamic_filter_join_rewrites_to_single_partition()
    -> Result<(), Box<dyn std::error::Error>> {
        use datafusion::arrow::array::Int32Array;
        use datafusion::arrow::datatypes::{DataType, Field};
        use datafusion::arrow::record_batch::RecordBatch;
        use datafusion::config::ConfigOptions;
        use datafusion::datasource::memory::MemorySourceConfig;
        use datafusion::logical_expr::JoinType;
        use datafusion::logical_expr::physical_planning_context::{
            ScalarSubqueryResults, SubqueryIndex,
        };
        use datafusion::physical_expr::expressions::col;
        use datafusion::physical_optimizer::PhysicalOptimizerRule;
        use datafusion::physical_optimizer::filter_pushdown::FilterPushdown;
        use datafusion::physical_plan::scalar_subquery::ScalarSubqueryLink;
        use datafusion::prelude::SessionContext;

        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int32, false)]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int32Array::from(vec![1, 2, 3]))],
        )?;
        let left = MemorySourceConfig::try_new_exec(
            &[vec![batch.clone()], vec![batch.clone()]],
            Arc::clone(&schema),
            None,
        )?;
        let right = MemorySourceConfig::try_new_exec(
            &[vec![batch.clone()], vec![batch.clone()]],
            Arc::clone(&schema),
            None,
        )?;
        let on = vec![(col("k", &schema)?, col("k", &schema)?)];
        let join: Arc<dyn ExecutionPlan> = Arc::new(HashJoinExec::try_new(
            left,
            right,
            on,
            None,
            &JoinType::Inner,
            None,
            PartitionMode::Partitioned,
            datafusion::common::NullEquality::NullEqualsNothing,
            false,
        )?);
        let mut cfg = ConfigOptions::default();
        cfg.optimizer.enable_dynamic_filter_pushdown = true;
        cfg.optimizer.enable_join_dynamic_filter_pushdown = true;
        let optimized_join = FilterPushdown::new_post_optimization().optimize(join, &cfg)?;

        // Wrap the 2-partition join in a ScalarSubqueryExec with a 1-partition broadcast subquery
        // (matching TPC-DS q14 stage 27).
        let scalar_batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int32Array::from(vec![1]))],
        )?;
        let subquery =
            MemorySourceConfig::try_new_exec(&[vec![scalar_batch]], Arc::clone(&schema), None)?;
        let wrapped: Arc<dyn ExecutionPlan> = Arc::new(ScalarSubqueryExec::new(
            optimized_join,
            vec![ScalarSubqueryLink {
                plan: subquery,
                index: SubqueryIndex::new(0),
            }],
            ScalarSubqueryResults::new(1),
        ));
        assert_eq!(wrapped.output_partitioning().partition_count(), 2);

        // Executing only partition 1 (as a cluster task does) must rewrite the inner HashJoinExec
        // to 1 partition so its SharedBoundsAccumulator completes instead of deadlocking at 1/2.
        let rewritten = rewrite_single_partition_dynamic_filter_joins_for_partition(1, wrapped)?;
        let ctx = SessionContext::new_with_config(datafusion::prelude::SessionConfig::from(cfg));
        let mut stream = rewritten.execute(1, ctx.task_ctx())?;
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while let Some(item) = stream.next().await {
                let _ = item?;
            }
            Ok::<_, DataFusionError>(())
        })
        .await??;
        Ok(())
    }
}
