// SPDX-License-Identifier: Apache-2.0

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};

use datafusion::arrow::datatypes::{Schema, SchemaRef};
use datafusion::common::ScalarValue;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::datasource::physical_plan::{FileScanConfig, FileSource, ParquetSource};
use datafusion::datasource::source::DataSourceExec;
use datafusion::execution::TaskContext;
use datafusion::logical_expr::Operator;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::{BinaryExpr, DynamicFilterPhysicalExpr, Literal, lit};
use datafusion::physical_plan::joins::HashJoinExec;
use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties};
use datafusion_proto::physical_plan::PhysicalExtensionCodec;
use log::{debug, warn};
use sail_common::actor::ActorHandle;
use tokio_util::sync::CancellationToken;

use crate::error::{ExecutionError, ExecutionResult};
use crate::id::{JobId, TaskKey, WorkerId};
use crate::job_graph::JobGraph;
use crate::proto::{
    RemoteExecutionCodec, decode_remote_physical_expr, decode_remote_schema,
    encode_remote_physical_expr, encode_remote_schema,
};
use crate::task_runner::{TaskRunnerActor, TaskRunnerMessage};

/// Target execution node for pushing dynamic filter updates from the driver.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum DynamicFilterTarget {
    Driver,
    Worker(WorkerId),
}

/// Wire payload carrying a serialized dynamic filter predicate update and completion flag.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DynamicFilterUpdatePayload {
    /// Encoded `PhysicalExprNode` representing the current predicate, or `None` for a
    /// completion-only / no-op signal.
    pub expr: Option<Vec<u8>>,
    /// Encoded Arrow `Schema` used to decode `expr`.
    pub schema: Option<Vec<u8>>,
    /// Whether the dynamic filter has completed and will receive no further updates.
    pub is_complete: bool,
}

impl DynamicFilterUpdatePayload {
    pub fn noop_complete() -> Self {
        Self {
            expr: None,
            schema: None,
            is_complete: true,
        }
    }
}

/// A producer-side dynamic filter discovered in a task's decoded plan.
pub struct ProducerDynamicFilter {
    pub filter: Arc<DynamicFilterPhysicalExpr>,
    pub schema: SchemaRef,
}

/// Dynamic filters extracted from a decoded task execution plan.
#[derive(Default)]
pub struct PlanDynamicFilters {
    pub producers: HashMap<u64, ProducerDynamicFilter>,
    pub consumers: HashMap<u64, Arc<DynamicFilterPhysicalExpr>>,
}

/// Encodes a predicate expression and its schema for transport over RPC.
pub fn encode_dynamic_filter_update(
    codec: &dyn PhysicalExtensionCodec,
    expr: &Arc<dyn PhysicalExpr>,
    schema: &Schema,
    is_complete: bool,
) -> ExecutionResult<DynamicFilterUpdatePayload> {
    let expr_bytes = encode_remote_physical_expr(codec, expr)?;
    let schema_bytes = encode_remote_schema(schema)?;
    Ok(DynamicFilterUpdatePayload {
        expr: Some(expr_bytes),
        schema: Some(schema_bytes),
        is_complete,
    })
}

/// Decodes a serialized predicate expression and its schema from an RPC payload.
pub fn decode_dynamic_filter_update(
    ctx: &TaskContext,
    codec: &dyn PhysicalExtensionCodec,
    payload: &DynamicFilterUpdatePayload,
) -> ExecutionResult<Option<(Arc<dyn PhysicalExpr>, SchemaRef)>> {
    match (&payload.expr, &payload.schema) {
        (Some(expr_bytes), Some(schema_bytes)) => {
            let schema = Arc::new(decode_remote_schema(schema_bytes)?);
            let expr = decode_remote_physical_expr(ctx, codec, expr_bytes, &schema)?;
            Ok(Some((expr, schema)))
        }
        (None, None) => Ok(None),
        _ => Err(ExecutionError::InvalidArgument(
            "dynamic filter update must provide both expr and schema or neither".to_string(),
        )),
    }
}

/// Returns `true` if `expr` is a literal boolean `true`.
fn is_literal_true(expr: &Arc<dyn PhysicalExpr>) -> bool {
    expr.downcast_ref::<Literal>()
        .is_some_and(|l| matches!(l.value(), ScalarValue::Boolean(Some(true))))
}

/// Returns `true` if `expr` is a literal boolean `false`.
fn is_literal_false(expr: &Arc<dyn PhysicalExpr>) -> bool {
    expr.downcast_ref::<Literal>()
        .is_some_and(|l| matches!(l.value(), ScalarValue::Boolean(Some(false))))
}

/// Combines multiple producer partition predicates with logical `OR`.
///
/// For a partitioned hash join, a probe row matches the join if it matches any build partition,
/// so the combined cross-partition filter is the disjunction of all partition predicates:
/// - Any `true` short-circuits to `true` (unfilterable).
/// - Any `false` (empty build partition) is dropped from the disjunction.
/// - If all partitions are `false`, the result is `false` (prunes everything).
pub fn combine_predicates_or(exprs: Vec<Arc<dyn PhysicalExpr>>) -> Arc<dyn PhysicalExpr> {
    if exprs.iter().any(is_literal_true) {
        return lit(true);
    }
    let mut non_false = exprs.into_iter().filter(|e| !is_literal_false(e));
    let Some(first) = non_false.next() else {
        return lit(false);
    };
    non_false.fold(first, |acc, next| {
        Arc::new(BinaryExpr::new(acc, Operator::Or, next)) as Arc<dyn PhysicalExpr>
    })
}

fn collect_dynamic_filter_ids_from_expr(expr: &Arc<dyn PhysicalExpr>, out: &mut HashSet<u64>) {
    let _ = expr.apply(|e| {
        if let Some(df) = e.downcast_ref::<DynamicFilterPhysicalExpr>()
            && let Some(id) = df.expression_id()
        {
            out.insert(id);
        }
        Ok(TreeNodeRecursion::Continue)
    });
}

/// Inspects a stage plan and returns `(producer_filter_ids, consumer_filter_ids)`.
#[cfg(test)]
pub fn collect_stage_dynamic_filter_roles(
    plan: &Arc<dyn ExecutionPlan>,
) -> (HashSet<u64>, HashSet<u64>) {
    let (producers, consumers) = collect_stage_dynamic_filter_roles_with_counts(plan);
    (producers.into_keys().collect(), consumers)
}

/// Collects `(producer_filter_id -> expected_partition_reports, consumer_filter_ids)`
/// for a stage plan. Uses each producer operator's own partition count bounded by the
/// stage's output partition count so a producer nested inside a `UnionExec` branch
/// (where `stage_parts > node_parts`) does not wait forever for sibling branches, and
/// a producer under `CoalescePartitionsExec` (where `stage_parts == 1`) expects 1 report.
pub fn collect_stage_dynamic_filter_roles_with_counts(
    plan: &Arc<dyn ExecutionPlan>,
) -> (HashMap<u64, usize>, HashSet<u64>) {
    let stage_parts = plan.output_partitioning().partition_count().max(1);
    let mut producers: HashMap<u64, usize> = HashMap::new();
    let mut consumers = HashSet::new();
    let _ = plan.apply(|node| {
        let mut node_produced = HashSet::new();
        for expr in node.dynamic_expressions_produced() {
            collect_dynamic_filter_ids_from_expr(&expr, &mut node_produced);
        }
        if !node_produced.is_empty() {
            let node_parts = node.output_partitioning().partition_count().max(1);
            let expected = node_parts.min(stage_parts).max(1);
            for id in &node_produced {
                *producers.entry(*id).or_insert(0) += expected;
            }
        }
        if let Some(ds) = node.downcast_ref::<DataSourceExec>()
            && let Some((_, parquet)) = ds.downcast_to_file_source::<ParquetSource>()
            && let Some(filter) = parquet.filter()
        {
            collect_dynamic_filter_ids_from_expr(&filter, &mut consumers);
        }
        let _ = node.apply_expressions(&mut |expr| {
            let mut ids = HashSet::new();
            collect_dynamic_filter_ids_from_expr(expr, &mut ids);
            for id in ids {
                if !node_produced.contains(&id) {
                    consumers.insert(id);
                }
            }
            Ok(TreeNodeRecursion::Continue)
        });
        Ok(TreeNodeRecursion::Continue)
    });
    (producers, consumers)
}

fn producer_filter_schema(node: &Arc<dyn ExecutionPlan>) -> SchemaRef {
    if let Some(join) = node.downcast_ref::<HashJoinExec>() {
        join.right().schema()
    } else if let Some(child) = node.children().first() {
        child.schema()
    } else {
        node.schema()
    }
}

/// Classifies all decoded `DynamicFilterPhysicalExpr` instances in a task plan into producers
/// and consumers.
pub fn extract_plan_dynamic_filters(
    plan: &Arc<dyn ExecutionPlan>,
    mut decoded_filters: HashMap<u64, Arc<DynamicFilterPhysicalExpr>>,
) -> PlanDynamicFilters {
    // `decoded_filters` is keyed by the driver's wire `proto.expr_id`, whereas a freshly
    // decoded `DynamicFilterPhysicalExpr` on a worker process has its own process-local
    // `expression_id()`. Match by `Arc` pointer identity to recover the wire ID.
    let mut wire_id_by_ptr: HashMap<usize, u64> = decoded_filters
        .iter()
        .map(|(&wire_id, df)| (Arc::as_ptr(df) as usize, wire_id))
        .collect();
    let mut producers = HashMap::new();
    let _ = plan.apply(|node| {
        let produced = node.dynamic_expressions_produced();
        if !produced.is_empty() {
            let schema = producer_filter_schema(node);
            for expr in produced {
                let any: Arc<dyn std::any::Any + Send + Sync> = expr;
                if let Ok(df) = any.downcast::<DynamicFilterPhysicalExpr>() {
                    let wire_id = wire_id_by_ptr
                        .remove(&(Arc::as_ptr(&df) as usize))
                        .or_else(|| df.expression_id());
                    if let Some(id) = wire_id {
                        let filter = decoded_filters.remove(&id).unwrap_or(df);
                        producers.insert(
                            id,
                            ProducerDynamicFilter {
                                filter,
                                schema: Arc::clone(&schema),
                            },
                        );
                    }
                }
            }
        }
        Ok(TreeNodeRecursion::Continue)
    });
    PlanDynamicFilters {
        producers,
        consumers: decoded_filters,
    }
}

#[derive(Debug, Clone)]
struct ProducerReport {
    attempt: usize,
    expr: Option<Arc<dyn PhysicalExpr>>,
    schema: Option<SchemaRef>,
    is_complete: bool,
}

#[derive(Debug)]
struct DynamicFilterState {
    producer_stage: Option<usize>,
    expected_producers: usize,
    consumer_stages: HashSet<usize>,
    consumer_targets: HashSet<DynamicFilterTarget>,
    producer_reports: HashMap<usize, ProducerReport>,
    latest_payload: Option<DynamicFilterUpdatePayload>,
    is_complete: bool,
}

/// Returns the total byte size of all `FileScanConfig` files in `plan`, or `None` if `plan`
/// contains no `DataSourceExec` backed by a `FileScanConfig`.
fn stage_file_scan_bytes(plan: &Arc<dyn ExecutionPlan>) -> Option<u64> {
    let mut total_bytes: u64 = 0;
    let mut found_file_scan = false;
    let _ = plan.apply(|node| {
        if let Some(ds) = node.downcast_ref::<DataSourceExec>()
            && let Some(config) = ds.data_source().downcast_ref::<FileScanConfig>()
        {
            found_file_scan = true;
            for group in &config.file_groups {
                for file in group.iter() {
                    total_bytes = total_bytes.saturating_add(file.object_meta.size);
                }
            }
        }
        Ok(TreeNodeRecursion::Continue)
    });
    found_file_scan.then_some(total_bytes)
}

/// Computes the total file scan size across all `consumer_stages` referencing a dynamic filter.
/// Returns `u64::MAX` if any consumer stage has an unknown or non-file source so gating errs on
/// the side of keeping dynamic filter pushdown enabled.
fn consumer_scan_bytes(graph: &JobGraph, consumer_stages: &HashSet<usize>) -> u64 {
    let mut total_bytes: u64 = 0;
    for &stage_idx in consumer_stages {
        let Some(stage) = graph.stages().get(stage_idx) else {
            return u64::MAX;
        };
        match stage_file_scan_bytes(&stage.plan) {
            Some(bytes) => total_bytes = total_bytes.saturating_add(bytes),
            None => return u64::MAX,
        }
    }
    total_bytes
}

fn mark_dynamic_filter_complete_in_expr(expr: &Arc<dyn PhysicalExpr>, filter_id: u64) {
    let _ = expr.apply(|e| {
        if let Some(df) = e.downcast_ref::<DynamicFilterPhysicalExpr>()
            && df.expression_id() == Some(filter_id)
            && !df.is_complete()
        {
            df.mark_complete();
        }
        Ok(TreeNodeRecursion::Continue)
    });
}

fn mark_stage_consumer_filter_complete(
    graph: &JobGraph,
    consumer_stages: &HashSet<usize>,
    filter_id: u64,
) {
    for &stage_idx in consumer_stages {
        let Some(stage) = graph.stages().get(stage_idx) else {
            continue;
        };
        let _ = stage.plan.apply(|node| {
            if let Some(ds) = node.downcast_ref::<DataSourceExec>()
                && let Some((_, parquet)) = ds.downcast_to_file_source::<ParquetSource>()
                && let Some(filter) = parquet.filter()
            {
                mark_dynamic_filter_complete_in_expr(&filter, filter_id);
            }
            let _ = node.apply_expressions(&mut |expr| {
                mark_dynamic_filter_complete_in_expr(expr, filter_id);
                Ok(TreeNodeRecursion::Continue)
            });
            Ok(TreeNodeRecursion::Continue)
        });
    }
}

/// Driver-side coordinator that tracks cross-stage dynamic filters per job, combines
/// multi-producer predicates, routes updates to consumer workers, replays updates to
/// late-starting consumers, and completes/cleans up filters on job failure or cancellation.
#[derive(Default)]
pub struct DynamicFilterCoordinator {
    min_scan_bytes: u64,
    filters: HashMap<(JobId, u64), DynamicFilterState>,
}

impl DynamicFilterCoordinator {
    /// Creates a coordinator with the given minimum consumer file scan byte threshold.
    /// When `min_scan_bytes == 0`, cross-stage dynamic filters are always registered.
    pub fn new(min_scan_bytes: u64) -> Self {
        Self {
            min_scan_bytes,
            filters: HashMap::new(),
        }
    }

    /// Scans all stages of a `JobGraph` and registers every dynamic filter that has at least
    /// one consumer stage and meets `min_scan_bytes`.
    pub fn register_job(&mut self, job_id: JobId, graph: &JobGraph) {
        let mut producers_by_id: HashMap<u64, (usize, usize)> = HashMap::new();
        let mut consumers_by_id: HashMap<u64, HashSet<usize>> = HashMap::new();

        for (stage_idx, stage) in graph.stages().iter().enumerate() {
            let (stage_producers, stage_consumers) =
                collect_stage_dynamic_filter_roles_with_counts(&stage.plan);
            for (filter_id, expected_parts) in stage_producers {
                producers_by_id.insert(filter_id, (stage_idx, expected_parts.max(1)));
            }
            for filter_id in stage_consumers {
                consumers_by_id
                    .entry(filter_id)
                    .or_default()
                    .insert(stage_idx);
            }
        }

        for (filter_id, consumer_stages) in consumers_by_id {
            let (producer_stage, expected_producers) = producers_by_id
                .get(&filter_id)
                .map(|&(stage, parts)| (Some(stage), parts))
                .unwrap_or((None, 1));
            // Only coordinate filters that cross stage boundaries or have multiple producers.
            let is_cross_stage = producer_stage
                .is_none_or(|p| consumer_stages.iter().any(|&c| c != p));
            if is_cross_stage || expected_producers > 1 {
                let scan_bytes = consumer_scan_bytes(graph, &consumer_stages);
                if self.min_scan_bytes > 0 && scan_bytes < self.min_scan_bytes {
                    debug!(
                        "skipping distributed dynamic filter {filter_id} for job {job_id}: consumer scan size {scan_bytes} bytes < min_scan_bytes {}",
                        self.min_scan_bytes
                    );
                    mark_stage_consumer_filter_complete(graph, &consumer_stages, filter_id);
                    continue;
                }
                self.register_filter(
                    job_id,
                    filter_id,
                    producer_stage,
                    expected_producers,
                    consumer_stages.clone(),
                );
                debug!(
                    "registered distributed dynamic filter {filter_id} for job {job_id}: producer_stage={producer_stage:?}, expected_producers={expected_producers}, consumer_stages={consumer_stages:?}, scan_bytes={scan_bytes}"
                );
            }
        }
    }

    /// Registers a single dynamic filter route for a job.
    pub fn register_filter(
        &mut self,
        job_id: JobId,
        filter_id: u64,
        producer_stage: Option<usize>,
        expected_producers: usize,
        consumer_stages: HashSet<usize>,
    ) {
        self.filters.insert(
            (job_id, filter_id),
            DynamicFilterState {
                producer_stage,
                expected_producers: expected_producers.max(1),
                consumer_stages,
                consumer_targets: HashSet::new(),
                producer_reports: HashMap::new(),
                latest_payload: None,
                is_complete: false,
            },
        );
    }

    /// Records that `target` is executing tasks for `(job_id, stage)` and returns any
    /// already-available dynamic filter payloads that must be replayed to it.
    pub fn register_consumer_target(
        &mut self,
        job_id: JobId,
        stage: usize,
        target: DynamicFilterTarget,
    ) -> Vec<(u64, DynamicFilterUpdatePayload)> {
        let mut replays = Vec::new();
        for (&(entry_job_id, filter_id), state) in &mut self.filters {
            if entry_job_id != job_id || !state.consumer_stages.contains(&stage) {
                continue;
            }
            state.consumer_targets.insert(target);
            if let Some(payload) = &state.latest_payload {
                replays.push((filter_id, payload.clone()));
            }
        }
        replays
    }

    /// Processes a dynamic filter update reported by a producer task attempt and returns
    /// `(target, payload)` notifications to forward to consumer nodes.
    #[allow(clippy::too_many_arguments)]
    pub fn report_update(
        &mut self,
        job_id: JobId,
        _stage: usize,
        partition: usize,
        attempt: usize,
        filter_id: u64,
        payload: DynamicFilterUpdatePayload,
        ctx: &TaskContext,
        codec: &dyn PhysicalExtensionCodec,
    ) -> ExecutionResult<Vec<(DynamicFilterTarget, DynamicFilterUpdatePayload)>> {
        let Some(state) = self.filters.get_mut(&(job_id, filter_id)) else {
            debug!(
                "ignoring dynamic filter report for unregistered (job={job_id}, filter={filter_id}, partition={partition})"
            );
            return Ok(vec![]);
        };
        if state.is_complete {
            return Ok(vec![]);
        }
        if let Some(existing) = state.producer_reports.get(&partition)
            && attempt < existing.attempt
        {
            debug!(
                "ignoring stale dynamic filter update for job {job_id} filter {filter_id} partition {partition} attempt {attempt} < {}",
                existing.attempt
            );
            return Ok(vec![]);
        }

        if state.expected_producers <= 1 {
            let decoded = decode_dynamic_filter_update(ctx, codec, &payload)?;
            let (expr, schema) = match decoded {
                Some((e, s)) => (Some(e), Some(s)),
                None => (None, None),
            };
            state.producer_reports.insert(
                partition,
                ProducerReport {
                    attempt,
                    expr,
                    schema,
                    is_complete: payload.is_complete,
                },
            );
            state.latest_payload = Some(payload.clone());
            if payload.is_complete {
                state.is_complete = true;
            }
            return Ok(state
                .consumer_targets
                .iter()
                .map(|&target| (target, payload.clone()))
                .collect());
        }

        // Multi-producer aggregation: decode and combine once all expected partitions report
        // completion, or short-circuit immediately if any producer reports `lit(true)`.
        let decoded = decode_dynamic_filter_update(ctx, codec, &payload)?;
        let (expr, schema) = match decoded {
            Some((e, s)) => (Some(e), Some(s)),
            None => (None, None),
        };
        let short_circuit_true = expr.as_ref().is_some_and(is_literal_true);
        state.producer_reports.insert(
            partition,
            ProducerReport {
                attempt,
                expr,
                schema,
                is_complete: payload.is_complete,
            },
        );

        let all_complete = state.producer_reports.len() >= state.expected_producers
            && state.producer_reports.values().all(|r| r.is_complete);
        debug!(
            "dynamic filter report job={job_id} filter={filter_id} partition={partition}: reports={}/{}, short_circuit={short_circuit_true}, all_complete={all_complete}, targets={}",
            state.producer_reports.len(),
            state.expected_producers,
            state.consumer_targets.len()
        );

        if !short_circuit_true && !all_complete {
            return Ok(vec![]);
        }

        let combined_payload = if short_circuit_true {
            DynamicFilterUpdatePayload::noop_complete()
        } else {
            let schema = state
                .producer_reports
                .values()
                .find_map(|r| r.schema.as_ref())
                .cloned();
            let exprs: Vec<Arc<dyn PhysicalExpr>> = state
                .producer_reports
                .values()
                .map(|r| r.expr.clone().unwrap_or_else(|| lit(true)))
                .collect();
            let combined = combine_predicates_or(exprs);
            if is_literal_true(&combined) {
                DynamicFilterUpdatePayload::noop_complete()
            } else if let Some(schema) = schema {
                encode_dynamic_filter_update(codec, &combined, &schema, true)?
            } else {
                DynamicFilterUpdatePayload::noop_complete()
            }
        };

        state.latest_payload = Some(combined_payload.clone());
        state.is_complete = true;
        Ok(state
            .consumer_targets
            .iter()
            .map(|&target| (target, combined_payload.clone()))
            .collect())
    }

    /// Clears a failed or canceled producer attempt's partial report so a retry attempt can
    /// cleanly replace it.
    pub fn reset_producer_attempt(
        &mut self,
        job_id: JobId,
        stage: usize,
        partition: usize,
        attempt: usize,
    ) {
        for (&(entry_job_id, _), state) in &mut self.filters {
            if entry_job_id != job_id || state.is_complete {
                continue;
            }
            if state.producer_stage == Some(stage)
                && state
                    .producer_reports
                    .get(&partition)
                    .is_some_and(|r| r.attempt == attempt)
            {
                state.producer_reports.remove(&partition);
            }
        }
    }

    /// Removes all dynamic filter state for `job_id` and returns completion notifications
    /// (with no-op `true` predicate) for any consumer targets whose filters were not yet
    /// marked complete so no consumer ever hangs waiting on a dead or canceled producer.
    pub fn clean_up_job(
        &mut self,
        job_id: JobId,
    ) -> Vec<(DynamicFilterTarget, u64, DynamicFilterUpdatePayload)> {
        let mut notifications = Vec::new();
        let keys: Vec<(JobId, u64)> = self
            .filters
            .keys()
            .copied()
            .filter(|&(entry_job_id, _)| entry_job_id == job_id)
            .collect();
        for key in keys {
            if let Some(state) = self.filters.remove(&key)
                && !state.is_complete
            {
                let payload = DynamicFilterUpdatePayload::noop_complete();
                for target in state.consumer_targets {
                    notifications.push((target, key.1, payload.clone()));
                }
            }
        }
        notifications
    }

    #[cfg(test)]
    pub fn active_filter_count(&self) -> usize {
        self.filters.len()
    }
}

#[derive(Default)]
struct RegistryState {
    consumers: HashMap<(JobId, u64), Vec<Arc<DynamicFilterPhysicalExpr>>>,
    cached_updates: HashMap<(JobId, u64), DynamicFilterUpdatePayload>,
}

/// TaskRunner-side (worker or driver) registry of consumer `DynamicFilterPhysicalExpr`
/// instances and cached remote updates.
#[derive(Default)]
pub struct DynamicFilterRegistry {
    state: Mutex<RegistryState>,
}

impl DynamicFilterRegistry {
    /// Registers a local consumer `DynamicFilterPhysicalExpr` for `(job_id, filter_id)` and
    /// immediately applies any remote update that arrived before this task decoded its plan.
    pub fn register_consumer(
        &self,
        job_id: JobId,
        filter_id: u64,
        filter: Arc<DynamicFilterPhysicalExpr>,
        ctx: &TaskContext,
        codec: &dyn PhysicalExtensionCodec,
    ) -> ExecutionResult<()> {
        let cached = {
            let mut state = self.state.lock().map_err(|_| {
                ExecutionError::InternalError("dynamic filter registry lock poisoned".to_string())
            })?;
            state
                .consumers
                .entry((job_id, filter_id))
                .or_default()
                .push(Arc::clone(&filter));
            state.cached_updates.get(&(job_id, filter_id)).cloned()
        };
        if let Some(payload) = cached {
            apply_payload_to_filter(&filter, &payload, ctx, codec)?;
        }
        Ok(())
    }

    /// Applies a remote dynamic filter update received from the driver to all currently
    /// registered local consumers for `(job_id, filter_id)` and caches it for late-starting
    /// tasks of the same job.
    pub fn apply_remote_update(
        &self,
        job_id: JobId,
        filter_id: u64,
        payload: DynamicFilterUpdatePayload,
        ctx: &TaskContext,
        codec: &dyn PhysicalExtensionCodec,
    ) -> ExecutionResult<()> {
        let targets = {
            let mut state = self.state.lock().map_err(|_| {
                ExecutionError::InternalError("dynamic filter registry lock poisoned".to_string())
            })?;
            state
                .cached_updates
                .insert((job_id, filter_id), payload.clone());
            state
                .consumers
                .get(&(job_id, filter_id))
                .cloned()
                .unwrap_or_default()
        };
        if targets.is_empty() {
            return Ok(());
        }
        let decoded = decode_dynamic_filter_update(ctx, codec, &payload)?;
        for filter in targets {
            if let Some((expr, _)) = &decoded {
                filter.update(Arc::clone(expr))?;
            }
            if payload.is_complete {
                filter.mark_complete();
            }
        }
        Ok(())
    }

    /// Marks all remaining incomplete local consumer filters for `job_id` as complete and
    /// removes all per-job state to prevent leaks and hangs.
    pub fn close_job(&self, job_id: JobId) {
        let Ok(mut state) = self.state.lock() else {
            return;
        };
        state.cached_updates.retain(|&(id, _), _| id != job_id);
        let keys: Vec<(JobId, u64)> = state
            .consumers
            .keys()
            .copied()
            .filter(|&(id, _)| id == job_id)
            .collect();
        for key in keys {
            if let Some(filters) = state.consumers.remove(&key) {
                for filter in filters {
                    if !filter.is_complete() {
                        filter.mark_complete();
                    }
                }
            }
        }
    }

    #[cfg(test)]
    pub fn tracked_entry_count(&self) -> usize {
        let state = self.state.lock().unwrap();
        state.consumers.len() + state.cached_updates.len()
    }
}

fn apply_payload_to_filter(
    filter: &DynamicFilterPhysicalExpr,
    payload: &DynamicFilterUpdatePayload,
    ctx: &TaskContext,
    codec: &dyn PhysicalExtensionCodec,
) -> ExecutionResult<()> {
    if let Some((expr, _)) = decode_dynamic_filter_update(ctx, codec, payload)? {
        filter.update(expr)?;
    }
    if payload.is_complete {
        filter.mark_complete();
    }
    Ok(())
}

/// Watches a producer `DynamicFilterPhysicalExpr` and forwards updates and completion to the
/// local `TaskRunnerActor` (which relays them to the Driver).
pub async fn watch_producer_dynamic_filter(
    handle: ActorHandle<TaskRunnerActor>,
    key: TaskKey,
    filter_id: u64,
    producer: ProducerDynamicFilter,
    cancel: CancellationToken,
) {
    let codec = RemoteExecutionCodec;
    let ProducerDynamicFilter { filter, schema } = producer;
    debug!(
        "watching producer dynamic filter {filter_id} for job {} stage {} partition {}",
        key.job_id, key.stage, key.partition
    );

    let report = |is_complete: bool| -> Option<TaskRunnerMessage> {
        let payload = if filter.snapshot_generation() > 1 {
            match filter.current() {
                Ok(expr) => {
                    match encode_dynamic_filter_update(&codec, &expr, &schema, is_complete) {
                        Ok(payload) => payload,
                        Err(e) => {
                            warn!(
                                "failed to encode dynamic filter {filter_id} update for job {}: {e}",
                                key.job_id
                            );
                            if is_complete {
                                DynamicFilterUpdatePayload::noop_complete()
                            } else {
                                return None;
                            }
                        }
                    }
                }
                Err(e) => {
                    warn!(
                        "failed to snapshot dynamic filter {filter_id} for job {}: {e}",
                        key.job_id
                    );
                    if is_complete {
                        DynamicFilterUpdatePayload::noop_complete()
                    } else {
                        return None;
                    }
                }
            }
        } else if is_complete {
            DynamicFilterUpdatePayload::noop_complete()
        } else {
            return None;
        };
        Some(TaskRunnerMessage::ReportDynamicFilterUpdate {
            key: key.clone(),
            filter_id,
            payload,
        })
    };

    // Check if an update or completion already occurred before the watcher started.
    if filter.is_complete() {
        if let Some(msg) = report(true) {
            let _ = handle.send(msg).await;
        }
        return;
    }
    if filter.snapshot_generation() > 1
        && let Some(msg) = report(false)
        && handle.send(msg).await.is_err()
    {
        return;
    }

    loop {
        tokio::select! {
            biased;
            _ = cancel.cancelled() => {
                break;
            }
            _ = filter.wait_complete() => {
                if let Some(msg) = report(true) {
                    let _ = handle.send(msg).await;
                }
                break;
            }
            _ = filter.wait_update() => {
                let complete = filter.is_complete();
                if let Some(msg) = report(complete)
                    && handle.send(msg).await.is_err()
                {
                    break;
                }
                if complete {
                    break;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use datafusion::arrow::datatypes::{DataType, Field};
    use datafusion::physical_expr::expressions::col;

    use super::*;

    fn test_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]))
    }

    fn eq_expr(schema: &Schema, value: i64) -> Arc<dyn PhysicalExpr> {
        Arc::new(BinaryExpr::new(
            col("id", schema).unwrap(),
            Operator::Eq,
            lit(value),
        ))
    }

    #[test]
    fn producer_to_driver_to_consumer_routing_updates_current_expr() -> ExecutionResult<()> {
        let schema = test_schema();
        let ctx = TaskContext::default();
        let codec = RemoteExecutionCodec;
        let job_id = JobId::from(1);
        let worker_id = WorkerId::from(10);

        // Producer and consumer hold distinct DynamicFilterPhysicalExpr instances sharing filter_id
        // (simulating independent proto decoding on separate workers).
        let producer = Arc::new(DynamicFilterPhysicalExpr::new(
            vec![col("id", &schema)?],
            lit(true),
        ));
        let filter_id = producer.expression_id().unwrap();
        let consumer = Arc::new(DynamicFilterPhysicalExpr::new(
            vec![col("id", &schema)?],
            lit(true),
        ));

        let mut coordinator = DynamicFilterCoordinator::default();
        coordinator.register_filter(job_id, filter_id, Some(0), 1, HashSet::from([1]));
        let replays =
            coordinator.register_consumer_target(job_id, 1, DynamicFilterTarget::Worker(worker_id));
        assert!(replays.is_empty());

        let registry = DynamicFilterRegistry::default();
        registry.register_consumer(job_id, filter_id, Arc::clone(&consumer), &ctx, &codec)?;

        // Producer updates its filter and reports to Driver.
        let predicate = eq_expr(&schema, 42);
        producer.update(Arc::clone(&predicate))?;
        producer.mark_complete();
        let payload =
            encode_dynamic_filter_update(&codec, &producer.current()?, &schema, true)?;

        let pushes =
            coordinator.report_update(job_id, 0, 0, 0, filter_id, payload, &ctx, &codec)?;
        assert_eq!(pushes.len(), 1);
        assert_eq!(pushes[0].0, DynamicFilterTarget::Worker(worker_id));

        // Consumer worker applies the pushed update.
        registry.apply_remote_update(job_id, filter_id, pushes[0].1.clone(), &ctx, &codec)?;

        assert!(consumer.is_complete());
        assert_eq!(
            format!("{:?}", consumer.current()?),
            format!("{:?}", predicate)
        );
        Ok(())
    }

    #[test]
    fn late_arriving_consumer_receives_replayed_filter_at_driver_and_worker() -> ExecutionResult<()>
    {
        let schema = test_schema();
        let ctx = TaskContext::default();
        let codec = RemoteExecutionCodec;
        let job_id = JobId::from(2);
        let filter_id = 777;
        let worker_id = WorkerId::from(20);

        let mut coordinator = DynamicFilterCoordinator::default();
        coordinator.register_filter(job_id, filter_id, Some(0), 1, HashSet::from([1]));

        // Producer reports BEFORE any consumer worker is scheduled.
        let predicate = eq_expr(&schema, 99);
        let payload = encode_dynamic_filter_update(&codec, &predicate, &schema, true)?;
        let pushes =
            coordinator.report_update(job_id, 0, 0, 0, filter_id, payload, &ctx, &codec)?;
        assert!(pushes.is_empty());

        // Consumer worker registers late -> Driver replays cached filter.
        let replays =
            coordinator.register_consumer_target(job_id, 1, DynamicFilterTarget::Worker(worker_id));
        assert_eq!(replays.len(), 1);
        assert_eq!(replays[0].0, filter_id);

        // Worker receives push BEFORE consumer task decodes its plan -> Registry replays on register.
        let registry = DynamicFilterRegistry::default();
        registry.apply_remote_update(job_id, filter_id, replays[0].1.clone(), &ctx, &codec)?;

        let late_consumer = Arc::new(DynamicFilterPhysicalExpr::new(
            vec![col("id", &schema)?],
            lit(true),
        ));
        assert!(!late_consumer.is_complete());
        registry.register_consumer(job_id, filter_id, Arc::clone(&late_consumer), &ctx, &codec)?;

        assert!(late_consumer.is_complete());
        assert_eq!(
            format!("{:?}", late_consumer.current()?),
            format!("{:?}", predicate)
        );
        Ok(())
    }

    #[test]
    fn multi_producer_combines_predicates_with_or_and_handles_retry() -> ExecutionResult<()> {
        let schema = test_schema();
        let ctx = TaskContext::default();
        let codec = RemoteExecutionCodec;
        let job_id = JobId::from(3);
        let filter_id = 888;
        let target = DynamicFilterTarget::Worker(WorkerId::from(30));

        let mut coordinator = DynamicFilterCoordinator::default();
        coordinator.register_filter(job_id, filter_id, Some(0), 2, HashSet::from([1]));
        coordinator.register_consumer_target(job_id, 1, target);

        // Partition 0 attempt 0 reports predicate `id = 10` (not yet enough, partition 1 missing).
        let p0_bad = eq_expr(&schema, 999);
        let payload0_bad = encode_dynamic_filter_update(&codec, &p0_bad, &schema, true)?;
        let pushes =
            coordinator.report_update(job_id, 0, 0, 0, filter_id, payload0_bad, &ctx, &codec)?;
        assert!(pushes.is_empty());

        // Partition 0 attempt 0 fails -> reset attempt 0, then attempt 1 reports `id = 10`.
        coordinator.reset_producer_attempt(job_id, 0, 0, 0);
        let p0 = eq_expr(&schema, 10);
        let payload0 = encode_dynamic_filter_update(&codec, &p0, &schema, true)?;
        let pushes =
            coordinator.report_update(job_id, 0, 0, 1, filter_id, payload0, &ctx, &codec)?;
        assert!(pushes.is_empty());

        // Stale attempt 0 report must be ignored.
        let stale = encode_dynamic_filter_update(&codec, &lit(true), &schema, true)?;
        let pushes = coordinator.report_update(job_id, 0, 0, 0, filter_id, stale, &ctx, &codec)?;
        assert!(pushes.is_empty());

        // Partition 1 attempt 0 reports `id = 20` -> both complete, combined predicate pushed!
        let p1 = eq_expr(&schema, 20);
        let payload1 = encode_dynamic_filter_update(&codec, &p1, &schema, true)?;
        let pushes =
            coordinator.report_update(job_id, 0, 1, 0, filter_id, payload1, &ctx, &codec)?;
        assert_eq!(pushes.len(), 1);
        assert!(pushes[0].1.is_complete);

        let registry = DynamicFilterRegistry::default();
        let consumer = Arc::new(DynamicFilterPhysicalExpr::new(
            vec![col("id", &schema)?],
            lit(true),
        ));
        registry.register_consumer(job_id, filter_id, Arc::clone(&consumer), &ctx, &codec)?;
        registry.apply_remote_update(job_id, filter_id, pushes[0].1.clone(), &ctx, &codec)?;

        assert!(consumer.is_complete());
        let rendered = format!("{}", consumer.current()?);
        assert!(rendered.contains("10"), "expected 10 in {rendered}");
        assert!(rendered.contains("20"), "expected 20 in {rendered}");
        assert!(rendered.contains("OR"), "expected OR in {rendered}");
        Ok(())
    }

    #[test]
    fn multi_producer_simplifies_false_and_true_predicates() -> ExecutionResult<()> {
        let schema = test_schema();
        let p = eq_expr(&schema, 7);
        assert_eq!(
            format!("{:?}", combine_predicates_or(vec![lit(false), Arc::clone(&p)])),
            format!("{:?}", p)
        );
        assert_eq!(
            format!("{:?}", combine_predicates_or(vec![lit(false), lit(false)])),
            format!("{:?}", lit(false))
        );
        assert_eq!(
            format!("{:?}", combine_predicates_or(vec![Arc::clone(&p), lit(true)])),
            format!("{:?}", lit(true))
        );
        Ok(())
    }

    #[tokio::test]
    async fn job_cancellation_and_cleanup_unblocks_waiting_consumers_without_leaks()
    -> ExecutionResult<()> {
        let schema = test_schema();
        let ctx = TaskContext::default();
        let codec = RemoteExecutionCodec;
        let job_id = JobId::from(4);
        let filter_id = 999;
        let worker_id = WorkerId::from(40);

        let mut coordinator = DynamicFilterCoordinator::default();
        coordinator.register_filter(job_id, filter_id, Some(0), 2, HashSet::from([1]));
        coordinator.register_consumer_target(job_id, 1, DynamicFilterTarget::Worker(worker_id));
        assert_eq!(coordinator.active_filter_count(), 1);

        let registry = DynamicFilterRegistry::default();
        let consumer = Arc::new(DynamicFilterPhysicalExpr::new(
            vec![col("id", &schema)?],
            lit(true),
        ));
        registry.register_consumer(job_id, filter_id, Arc::clone(&consumer), &ctx, &codec)?;
        assert!(registry.tracked_entry_count() > 0);

        // Spawn a consumer waiter (as ParquetSource would while waiting for dynamic filter).
        let waiter = tokio::spawn({
            let consumer = Arc::clone(&consumer);
            async move {
                consumer.wait_complete().await;
            }
        });

        // Job is canceled before producer completes -> Driver cleans up and emits noop_complete.
        let notifications = coordinator.clean_up_job(job_id);
        assert_eq!(coordinator.active_filter_count(), 0);
        assert_eq!(notifications.len(), 1);
        assert_eq!(notifications[0].0, DynamicFilterTarget::Worker(worker_id));
        assert_eq!(notifications[0].1, filter_id);
        assert!(notifications[0].2.is_complete);
        assert!(notifications[0].2.expr.is_none());

        // Applying the cancellation completion unblocks the consumer with `true` (no-op).
        registry.apply_remote_update(job_id, filter_id, notifications[0].2.clone(), &ctx, &codec)?;
        tokio::time::timeout(Duration::from_secs(2), waiter)
            .await
            .map_err(|_| ExecutionError::InternalError("consumer hung after cleanup".into()))?
            .map_err(|e| ExecutionError::InternalError(e.to_string()))?;

        assert!(consumer.is_complete());
        assert_eq!(
            format!("{:?}", consumer.current()?),
            format!("{:?}", lit(true))
        );

        // Worker closes job -> zero leaked entries in registry.
        registry.close_job(job_id);
        assert_eq!(registry.tracked_entry_count(), 0);
        Ok(())
    }

    #[test]
    fn round_trip_plan_discovery_extracts_consumer_dynamic_filter() -> ExecutionResult<()> {
        use datafusion::datasource::object_store::ObjectStoreUrl;
        use datafusion::datasource::physical_plan::FileScanConfigBuilder;
        use datafusion::physical_plan::filter::FilterExec;
        use datafusion_proto::protobuf::PhysicalPlanNode;
        use prost::Message;

        use crate::proto::{
            encode_remote_physical_plan, proto_to_physical_plan_with_dynamic_filters,
        };

        let schema = test_schema();
        let ctx = TaskContext::default();
        let codec = RemoteExecutionCodec;
        let dynamic_filter = Arc::new(DynamicFilterPhysicalExpr::new(
            vec![col("id", &schema)?],
            lit(true),
        ));
        let filter_id = dynamic_filter.expression_id().unwrap();

        let parquet_source = Arc::new(
            ParquetSource::new(Arc::clone(&schema))
                .with_predicate(Arc::clone(&dynamic_filter) as Arc<dyn PhysicalExpr>),
        );
        let file_scan =
            FileScanConfigBuilder::new(ObjectStoreUrl::local_filesystem(), parquet_source).build();
        let scan = DataSourceExec::from_data_source(file_scan) as Arc<dyn ExecutionPlan>;
        let plan = Arc::new(FilterExec::try_new(
            Arc::clone(&dynamic_filter) as Arc<dyn PhysicalExpr>,
            scan,
        )?) as Arc<dyn ExecutionPlan>;

        let (producers, consumers) = collect_stage_dynamic_filter_roles(&plan);
        assert!(producers.is_empty());
        assert!(consumers.contains(&filter_id));

        let bytes = encode_remote_physical_plan(&codec, plan)?;
        let proto = PhysicalPlanNode::decode(bytes.as_slice())
            .map_err(|e| ExecutionError::InvalidArgument(e.to_string()))?;
        let (decoded_plan, decoded_filters) =
            proto_to_physical_plan_with_dynamic_filters(&ctx, &codec, &proto)?;
        let extracted = extract_plan_dynamic_filters(&decoded_plan, decoded_filters);
        assert!(extracted.producers.is_empty());
        let consumer_df = extracted
            .consumers
            .get(&filter_id)
            .expect("consumer dynamic filter should be extracted");

        // Push an update via the registry and verify the decoded Parquet scan / FilterExec sees it.
        let job_id = JobId::from(5);
        let registry = DynamicFilterRegistry::default();
        registry.register_consumer(job_id, filter_id, Arc::clone(consumer_df), &ctx, &codec)?;
        let predicate = eq_expr(&schema, 123);
        let payload = encode_dynamic_filter_update(&codec, &predicate, &schema, true)?;
        registry.apply_remote_update(job_id, filter_id, payload, &ctx, &codec)?;

        assert!(consumer_df.is_complete());
        assert_eq!(
            format!("{:?}", consumer_df.current()?),
            format!("{:?}", predicate)
        );
        Ok(())
    }

    fn build_cross_stage_parquet_graph(
        file_sizes: &[u64],
    ) -> ExecutionResult<(JobGraph, Arc<DynamicFilterPhysicalExpr>, u64)> {
        use datafusion::datasource::listing::PartitionedFile;
        use datafusion::datasource::object_store::ObjectStoreUrl;
        use datafusion::datasource::physical_plan::{FileGroup, FileScanConfigBuilder};
        use datafusion::physical_expr::Partitioning;
        use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
        use datafusion::physical_plan::repartition::RepartitionExec;

        use crate::job_graph::JobGraphOptions;
        use crate::shuffle::ShuffleBackendKind;

        let schema = test_schema();
        let dynamic_filter = Arc::new(DynamicFilterPhysicalExpr::new(
            vec![col("id", &schema)?],
            lit(true),
        ));
        let filter_id = dynamic_filter.expression_id().unwrap();

        let parquet_source = Arc::new(
            ParquetSource::new(Arc::clone(&schema))
                .with_predicate(Arc::clone(&dynamic_filter) as Arc<dyn PhysicalExpr>),
        );
        let groups: Vec<FileGroup> = file_sizes
            .iter()
            .enumerate()
            .map(|(i, &size)| FileGroup::new(vec![PartitionedFile::new(format!("part-{i}.parquet"), size)]))
            .collect();
        let file_scan =
            FileScanConfigBuilder::new(ObjectStoreUrl::local_filesystem(), parquet_source)
                .with_file_groups(groups)
                .build();
        let scan = DataSourceExec::from_data_source(file_scan) as Arc<dyn ExecutionPlan>;
        let repartition = Arc::new(RepartitionExec::try_new(
            scan,
            Partitioning::Hash(vec![col("id", &schema)?], 2),
        )?) as Arc<dyn ExecutionPlan>;
        let root = Arc::new(CoalescePartitionsExec::new(repartition)) as Arc<dyn ExecutionPlan>;
        let graph = JobGraph::try_new(
            root,
            JobGraphOptions {
                shuffle_backend: ShuffleBackendKind::Flight {
                    compression: crate::shuffle::ShuffleCompression::None,
                    connection_count: std::num::NonZeroUsize::new(1).unwrap(),
                    initial_stream_window_size: None,
                    initial_connection_window_size: None,
                },
            },
        )?;
        Ok((graph, dynamic_filter, filter_id))
    }

    #[test]
    fn register_job_skips_small_consumer_scan_and_completes_local_filter() -> ExecutionResult<()> {
        let schema = test_schema();
        let ctx = TaskContext::default();
        let codec = RemoteExecutionCodec;
        let job_id = JobId::from(10);
        let (graph, dynamic_filter, filter_id) =
            build_cross_stage_parquet_graph(&[1024 * 1024, 1024 * 1024])?; // 2 MiB total

        let mut coordinator = DynamicFilterCoordinator::new(64 * 1024 * 1024); // 64 MiB threshold
        coordinator.register_job(job_id, &graph);

        assert_eq!(coordinator.active_filter_count(), 0);
        assert!(
            dynamic_filter.is_complete(),
            "local consumer filter should be marked complete when skipped"
        );

        let payload = encode_dynamic_filter_update(&codec, &eq_expr(&schema, 1), &schema, true)?;
        let pushes =
            coordinator.report_update(job_id, 1, 0, 0, filter_id, payload, &ctx, &codec)?;
        assert!(pushes.is_empty(), "skipped filter must produce 0 RPC pushes");
        Ok(())
    }

    #[test]
    fn register_job_registers_large_consumer_scan_normally() -> ExecutionResult<()> {
        let job_id = JobId::from(11);
        let (graph, dynamic_filter, _filter_id) =
            build_cross_stage_parquet_graph(&[40 * 1024 * 1024, 40 * 1024 * 1024])?; // 80 MiB

        let mut coordinator = DynamicFilterCoordinator::new(64 * 1024 * 1024); // 64 MiB threshold
        coordinator.register_job(job_id, &graph);

        assert_eq!(coordinator.active_filter_count(), 1);
        assert!(!dynamic_filter.is_complete());
        Ok(())
    }

    #[test]
    fn register_job_min_scan_bytes_zero_always_registers() -> ExecutionResult<()> {
        let job_id = JobId::from(12);
        let (graph, dynamic_filter, _filter_id) = build_cross_stage_parquet_graph(&[1024])?; // 1 KiB

        let mut coordinator = DynamicFilterCoordinator::new(0);
        coordinator.register_job(job_id, &graph);

        assert_eq!(coordinator.active_filter_count(), 1);
        assert!(!dynamic_filter.is_complete());
        Ok(())
    }

    #[test]
    fn register_job_non_file_consumer_source_always_registers() -> ExecutionResult<()> {
        use datafusion::physical_expr::Partitioning;
        use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
        use datafusion::physical_plan::empty::EmptyExec;
        use datafusion::physical_plan::filter::FilterExec;
        use datafusion::physical_plan::repartition::RepartitionExec;

        use crate::job_graph::JobGraphOptions;
        use crate::shuffle::ShuffleBackendKind;

        let schema = test_schema();
        let dynamic_filter = Arc::new(DynamicFilterPhysicalExpr::new(
            vec![col("id", &schema)?],
            lit(true),
        ));
        let empty = Arc::new(EmptyExec::new(Arc::clone(&schema))) as Arc<dyn ExecutionPlan>;
        let filter = Arc::new(FilterExec::try_new(
            Arc::clone(&dynamic_filter) as Arc<dyn PhysicalExpr>,
            empty,
        )?) as Arc<dyn ExecutionPlan>;
        let repartition = Arc::new(RepartitionExec::try_new(
            filter,
            Partitioning::Hash(vec![col("id", &schema)?], 2),
        )?) as Arc<dyn ExecutionPlan>;
        let root = Arc::new(CoalescePartitionsExec::new(repartition)) as Arc<dyn ExecutionPlan>;
        let graph = JobGraph::try_new(
            root,
            JobGraphOptions {
                shuffle_backend: ShuffleBackendKind::Flight {
                    compression: crate::shuffle::ShuffleCompression::None,
                    connection_count: std::num::NonZeroUsize::new(1).unwrap(),
                    initial_stream_window_size: None,
                    initial_connection_window_size: None,
                },
            },
        )?;

        let mut coordinator = DynamicFilterCoordinator::new(64 * 1024 * 1024);
        coordinator.register_job(JobId::from(13), &graph);

        assert_eq!(coordinator.active_filter_count(), 1);
        assert!(!dynamic_filter.is_complete());
        Ok(())
    }

    #[test]
    fn union_branch_producer_uses_operator_partition_count_not_union_total()
    -> Result<(), Box<dyn std::error::Error>> {
        use datafusion::common::Result as DFResult;
        use datafusion::physical_expr::Partitioning;
        use datafusion::physical_plan::empty::EmptyExec;
        use datafusion::physical_plan::union::UnionExec;
        use datafusion::physical_plan::{DisplayAs, DisplayFormatType, PlanProperties};

        #[derive(Debug)]
        struct MockProducerExec {
            inner: Arc<dyn ExecutionPlan>,
            props: Arc<PlanProperties>,
            filter: Arc<dyn PhysicalExpr>,
        }

        impl DisplayAs for MockProducerExec {
            fn fmt_as(&self, _t: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                write!(f, "MockProducerExec")
            }
        }

        impl ExecutionPlan for MockProducerExec {
            fn name(&self) -> &str {
                "MockProducerExec"
            }

            fn properties(&self) -> &Arc<PlanProperties> {
                &self.props
            }

            fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
                vec![&self.inner]
            }

            fn apply_expressions(
                &self,
                _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> DFResult<TreeNodeRecursion>,
            ) -> DFResult<TreeNodeRecursion> {
                Ok(TreeNodeRecursion::Continue)
            }

            fn dynamic_expressions_produced(&self) -> Vec<Arc<dyn PhysicalExpr>> {
                vec![Arc::clone(&self.filter)]
            }

            fn with_new_children(
                self: Arc<Self>,
                children: Vec<Arc<dyn ExecutionPlan>>,
            ) -> DFResult<Arc<dyn ExecutionPlan>> {
                Ok(Arc::new(Self {
                    inner: Arc::clone(&children[0]),
                    props: Arc::clone(&self.props),
                    filter: Arc::clone(&self.filter),
                }))
            }

            fn execute(
                &self,
                partition: usize,
                context: Arc<TaskContext>,
            ) -> DFResult<datafusion::physical_plan::SendableRecordBatchStream> {
                self.inner.execute(partition, context)
            }
        }

        let schema = test_schema();
        let filter = Arc::new(DynamicFilterPhysicalExpr::new(
            vec![col("id", &schema)?],
            lit(true),
        ));
        let filter_id = filter.expression_id().unwrap();
        let inner = Arc::new(EmptyExec::new(Arc::clone(&schema))) as Arc<dyn ExecutionPlan>;
        let props = Arc::new(
            PlanProperties::clone(inner.properties())
                .with_partitioning(Partitioning::UnknownPartitioning(2)),
        );
        let branch0: Arc<dyn ExecutionPlan> = Arc::new(MockProducerExec {
            inner: Arc::clone(&inner),
            props: Arc::clone(&props),
            filter: filter as Arc<dyn PhysicalExpr>,
        });
        let branch1: Arc<dyn ExecutionPlan> =
            datafusion::datasource::memory::MemorySourceConfig::try_new_exec(
                &[vec![], vec![]],
                Arc::clone(&schema),
                None,
            )?;
        let union_plan = UnionExec::try_new(vec![branch0, branch1])?;
        assert_eq!(union_plan.output_partitioning().partition_count(), 4);

        let (producers, _consumers) = collect_stage_dynamic_filter_roles_with_counts(&union_plan);
        assert_eq!(producers.get(&filter_id), Some(&2));
        Ok(())
    }
}
