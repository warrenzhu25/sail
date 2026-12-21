// SPDX-License-Identifier: Apache-2.0

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::{Arc, Mutex};

use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{JoinType, NullEquality, ScalarValue};
use datafusion::datasource::physical_plan::{FileScanConfig, FileSource, ParquetSource};
use datafusion::datasource::source::DataSourceExec;
use datafusion::execution::TaskContext;
use datafusion::logical_expr::Operator;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::{
    BinaryExpr, Column, DynamicFilterPhysicalExpr, Literal, lit,
};
use datafusion::physical_plan::aggregates::AggregateExec;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::joins::{HashJoinExec, SortMergeJoinExec};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties};
use datafusion_proto::physical_plan::PhysicalExtensionCodec;
use log::{debug, warn};
use sail_common::actor::ActorHandle;
use sail_physical_plan::spillable_hash_join::SpillableHashJoinExec;
use tokio::sync::oneshot;
use tokio_util::sync::CancellationToken;

use crate::bloom_filter::{
    BLOOM_BYTES_PER_ROW_ESTIMATE, BloomFilterPhysicalExpr, LARGE_JOIN_BLOOM_BLOCKS,
    LARGE_PROBE_SCAN_BYTES, MAX_BLOOM_BUILD_ROWS, MAX_BLOOM_BUILD_SCAN_BYTES, MAX_BLOOM_FILL_RATIO,
    MEDIUM_JOIN_BLOOM_BLOCKS, MEDIUM_PROBE_SCAN_BYTES, SMALL_JOIN_BLOOM_BLOCKS,
    SplitBlockBloomFilter, build_bounds_expr, cast_scalar_bounds, merge_scalar_bounds,
};
use crate::error::{ExecutionError, ExecutionResult};
use crate::id::{JobId, TaskKey, WorkerId};
use crate::job_graph::{JobGraph, OutputMode};
use crate::plan::{RuntimeFilterCollectExec, RuntimeFilterSpec, StageInputExec};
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
    /// Whether task completion must await the watcher's final report ACK before reporting
    /// `TaskStatus::Succeeded`. True for [`RuntimeFilterCollectExec`] (which guarantees
    /// `mark_complete()` on EOF/error/drop) and false for `HashJoinExec` (which may skip
    /// build-side completion when using a shared `PreparedHashJoinBuild`).
    pub await_on_eof: bool,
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
        if let Some(collect) = node.downcast_ref::<RuntimeFilterCollectExec>() {
            let node_parts = node.output_partitioning().partition_count().max(1);
            let expected = node_parts.min(stage_parts).max(1);
            for spec in collect.specs() {
                *producers.entry(spec.filter_id).or_insert(0) += expected;
            }
            return Ok(TreeNodeRecursion::Continue);
        }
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

fn schema_matches_columns(schema: &Schema, cols: &[(usize, String)]) -> bool {
    cols.iter()
        .all(|(idx, name)| schema.fields().get(*idx).is_some_and(|f| f.name() == name))
}

fn find_consumer_table_schema(
    node: &Arc<dyn ExecutionPlan>,
    target_df: &Arc<DynamicFilterPhysicalExpr>,
) -> Option<SchemaRef> {
    let target_ptr = Arc::as_ptr(target_df);
    let target_id = target_df.expression_id();
    let mut found = None;
    // Closures are infallible; `apply` only returns `Err` if a visitor does.
    let _ = node.apply(|n| {
        if let Some(ds) = n.downcast_ref::<DataSourceExec>()
            && let Some((_, parquet)) = ds.downcast_to_file_source::<ParquetSource>()
            && let Some(filter) = parquet.filter()
        {
            let mut matched = false;
            let _ = filter.apply(|e| {
                if let Some(df) = e.downcast_ref::<DynamicFilterPhysicalExpr>()
                    && (std::ptr::eq(df, target_ptr)
                        || (target_id.is_some() && df.expression_id() == target_id))
                {
                    matched = true;
                    return Ok(TreeNodeRecursion::Stop);
                }
                Ok(TreeNodeRecursion::Continue)
            });
            if matched {
                // `table_schema` includes both file columns and Hive partition columns.
                found = Some(Arc::clone(parquet.table_schema().table_schema()));
                return Ok(TreeNodeRecursion::Stop);
            }
        }
        Ok(TreeNodeRecursion::Continue)
    });
    found
}

/// Resolves the Arrow `SchemaRef` that matches every `Column(name, idx)` referenced in
/// `filter.children()` and `filter.current()`.
///
/// Candidate schemas are checked in priority order:
/// 1. `producer_filter_schema(node)` (e.g. `join.right().schema()` for projected coordinates).
/// 2. The consuming `ParquetSource`'s full `table_schema()` (file + Hive partition columns),
///    used when DataFusion pushes a `HashJoinExec` dynamic filter down into a projected scan so
///    the filter carries unprojected table column indices (e.g. `s_nationkey@3` while
///    `join.right().schema()` only has 2 projected columns).
/// 3. A padded schema synthesized from unambiguous column names in `producer_filter_schema(node)`.
fn resolve_producer_filter_schema(
    node: &Arc<dyn ExecutionPlan>,
    filter: &Arc<DynamicFilterPhysicalExpr>,
) -> SchemaRef {
    let base = producer_filter_schema(node);
    let mut referenced_cols: Vec<(usize, String)> = Vec::new();
    let mut collect_cols = |expr: &Arc<dyn PhysicalExpr>| {
        let _ = expr.apply(|e| {
            if let Some(col) = e.downcast_ref::<Column>() {
                referenced_cols.push((col.index(), col.name().to_string()));
            }
            Ok(TreeNodeRecursion::Continue)
        });
    };
    for child in filter.children() {
        collect_cols(child);
    }
    if let Ok(current) = filter.current() {
        collect_cols(&current);
    }

    if schema_matches_columns(&base, &referenced_cols) {
        return base;
    }
    if let Some(table_schema) = find_consumer_table_schema(node, filter)
        && schema_matches_columns(&table_schema, &referenced_cols)
    {
        return table_schema;
    }

    let max_idx = referenced_cols
        .iter()
        .map(|(idx, _)| *idx)
        .max()
        .unwrap_or(0);
    let len = base.fields().len().max(max_idx + 1);
    let mut fields: Vec<Field> = (0..len)
        .map(|i| {
            base.fields()
                .get(i)
                .map(|f| (**f).clone())
                .unwrap_or_else(|| Field::new(format!("__df_pad_{i}"), DataType::Null, true))
        })
        .collect();
    for (idx, name) in &referenced_cols {
        let matches: Vec<&Field> = base
            .fields()
            .iter()
            .filter(|f| f.name() == name)
            .map(|f| f.as_ref())
            .collect();
        match matches.as_slice() {
            [single] => {
                fields[*idx] = (*single).clone();
            }
            [] => {
                warn!(
                    "dynamic filter producer schema fallback could not resolve column '{name}'@{idx}; keeping base schema"
                );
                return base;
            }
            _ => {
                warn!(
                    "dynamic filter producer schema fallback found ambiguous column '{name}'@{idx}; keeping base schema"
                );
                return base;
            }
        }
    }
    Arc::new(Schema::new(fields))
}

fn producer_filter_schema(node: &Arc<dyn ExecutionPlan>) -> SchemaRef {
    if let Some(join) = node.downcast_ref::<HashJoinExec>().or_else(|| {
        node.downcast_ref::<SpillableHashJoinExec>()
            .map(|s| s.inner().as_ref())
    }) {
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
        if let Some(collect) = node.downcast_ref::<RuntimeFilterCollectExec>() {
            for spec in collect.specs() {
                let filter = decoded_filters
                    .remove(&spec.filter_id)
                    .unwrap_or_else(|| Arc::clone(&spec.dynamic_filter));
                producers.insert(
                    spec.filter_id,
                    ProducerDynamicFilter {
                        filter,
                        schema: Arc::clone(&spec.probe_schema),
                        await_on_eof: true,
                    },
                );
            }
            return Ok(TreeNodeRecursion::Continue);
        }
        let produced = node.dynamic_expressions_produced();
        if !produced.is_empty() {
            for expr in produced {
                let any: Arc<dyn std::any::Any + Send + Sync> = expr;
                if let Ok(df) = any.downcast::<DynamicFilterPhysicalExpr>() {
                    let wire_id = wire_id_by_ptr
                        .remove(&(Arc::as_ptr(&df) as usize))
                        .or_else(|| df.expression_id());
                    if let Some(id) = wire_id {
                        let filter = decoded_filters.remove(&id).unwrap_or(df);
                        let schema = resolve_producer_filter_schema(node, &filter);
                        producers.insert(
                            id,
                            ProducerDynamicFilter {
                                filter,
                                schema,
                                await_on_eof: false,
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
struct MergedBloomState {
    probe_expr: Arc<dyn PhysicalExpr>,
    schema: SchemaRef,
    filter: Option<SplitBlockBloomFilter>,
    bounds: Option<(ScalarValue, ScalarValue)>,
    bounds_valid: bool,
    bloom_saturated: bool,
}

type RuntimeFilterParts = (
    Arc<dyn PhysicalExpr>,
    Option<(ScalarValue, ScalarValue)>,
    Option<Arc<SplitBlockBloomFilter>>,
);

/// Extracts `(key, min, max)` from the canonical range predicate `key >= min AND key <= max`.
fn extract_bounds_expr(
    expr: &Arc<dyn PhysicalExpr>,
) -> Option<(Arc<dyn PhysicalExpr>, ScalarValue, ScalarValue)> {
    let and = expr.downcast_ref::<BinaryExpr>()?;
    if *and.op() != Operator::And {
        return None;
    }
    let ge = and.left().downcast_ref::<BinaryExpr>()?;
    let le = and.right().downcast_ref::<BinaryExpr>()?;
    if *ge.op() != Operator::GtEq || *le.op() != Operator::LtEq {
        return None;
    }
    if ge.left() != le.left() {
        return None;
    }
    let lo = ge.right().downcast_ref::<Literal>()?.value().clone();
    let hi = le.right().downcast_ref::<Literal>()?.value().clone();
    if lo.is_null() || hi.is_null() {
        return None;
    }
    Some((Arc::clone(ge.left()), lo, hi))
}

/// Decomposes a runtime filter expression produced by [`RuntimeFilterCollectExec`] into its
/// `(probe_expr, bounds, bloom)` components:
/// - `(key >= min AND key <= max) AND BloomFilter(key)`
/// - `BloomFilter(key)`
///
/// Bare range predicates (`key >= min AND key <= max` without a `BloomFilterPhysicalExpr`) are
/// intentionally NOT matched here so native DataFusion `HashJoinExec` dynamic filters continue to
/// combine per-partition ranges via `combine_predicates_or`.
fn decompose_runtime_filter_expr(expr: &Arc<dyn PhysicalExpr>) -> Option<RuntimeFilterParts> {
    if let Some(bloom) = expr.downcast_ref::<BloomFilterPhysicalExpr>() {
        return Some((
            Arc::clone(bloom.expr()),
            None,
            Some(Arc::clone(bloom.filter())),
        ));
    }
    if let Some(and) = expr.downcast_ref::<BinaryExpr>()
        && *and.op() == Operator::And
        && let Some(bloom) = and.right().downcast_ref::<BloomFilterPhysicalExpr>()
    {
        let (key, lo, hi) = extract_bounds_expr(and.left())?;
        if &key == bloom.expr() {
            return Some((
                Arc::clone(bloom.expr()),
                Some((lo, hi)),
                Some(Arc::clone(bloom.filter())),
            ));
        }
        return None;
    }
    None
}

#[derive(Debug)]
struct DynamicFilterState {
    producer_stage: Option<usize>,
    expected_producers: usize,
    consumer_stages: HashSet<usize>,
    consumer_targets: HashSet<DynamicFilterTarget>,
    producer_reports: HashMap<usize, ProducerReport>,
    merged_bloom: Option<MergedBloomState>,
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
                    // Split files share the same `object_meta.size` across many byte-range slices;
                    // summing `object_meta.size` directly inflates scan bytes by the split count.
                    let bytes = match &file.range {
                        Some(range) => range.end.saturating_sub(range.start).max(0) as u64,
                        None => file.object_meta.size,
                    };
                    total_bytes = total_bytes.saturating_add(bytes);
                }
            }
        }
        Ok(TreeNodeRecursion::Continue)
    });
    found_file_scan.then_some(total_bytes)
}

/// Minimum raw scan size (64 MiB) above which an completely unfiltered build subtree
/// (no `FilterExec`, no `ParquetSource` predicate, no Semi/Anti join, no `fetch` limit) is
/// skipped as a cross-blocking-shuffle Bloom filter producer.
///
/// Unfiltered multi-GB dimension tables (e.g. unfiltered `customer` in TPC-H Q18 or unfiltered
/// `supplier ⋈ nation` in TPC-H Q9) match ~100% of foreign keys on the probe side, so building,
/// merging, broadcasting, and probing a 32 MiB Bloom filter wastes CPU, memory, and Parquet
/// filter-column I/O for zero row reduction.
const UNFILTERED_BLOOM_BUILD_MAX_SCAN_BYTES: u64 = 64 * 1024 * 1024;
const UNFILTERED_BLOOM_BUILD_MAX_ROWS: usize = 1_000_000;

/// Returns `true` if `expr` contains any real static filter predicate rather than only
/// `DynamicFilterPhysicalExpr` placeholders (which DataFusion may push from an unfiltered
/// dimension table such as `nation -> supplier` in TPC-H Q9).
fn has_static_filter_predicate(expr: &Arc<dyn PhysicalExpr>) -> bool {
    if expr.downcast_ref::<DynamicFilterPhysicalExpr>().is_some() {
        return false;
    }
    if let Some(bin) = expr.downcast_ref::<BinaryExpr>()
        && *bin.op() == Operator::And
    {
        return has_static_filter_predicate(bin.left()) || has_static_filter_predicate(bin.right());
    }
    true
}

/// Inspects `root_stage` and all of its transitive upstream stages, returning
/// `(is_selective, total_scan_bytes)` where `is_selective` is `true` if any stage contains a
/// row-reducing operator (static `FilterExec`, static `ParquetSource` predicate, Semi/Anti join,
/// or a row `fetch` limit).
fn stage_subtree_selectivity_and_bytes(graph: &JobGraph, root_stage: usize) -> (bool, u64) {
    let mut visited = HashSet::new();
    let mut stack = vec![root_stage];
    let mut is_selective = false;
    let mut total_bytes: u64 = 0;

    while let Some(s) = stack.pop() {
        if !visited.insert(s) {
            continue;
        }
        let stage = &graph.stages()[s];
        if let Some(bytes) = stage_file_scan_bytes(&stage.plan) {
            total_bytes = total_bytes.saturating_add(bytes);
        }
        if !is_selective {
            let _ = stage.plan.apply(|node| {
                if node.fetch().is_some() {
                    is_selective = true;
                    return Ok(TreeNodeRecursion::Stop);
                }
                if let Some(filter) = node.downcast_ref::<FilterExec>()
                    && has_static_filter_predicate(filter.predicate())
                {
                    is_selective = true;
                    return Ok(TreeNodeRecursion::Stop);
                }
                if let Some(ds) = node.downcast_ref::<DataSourceExec>()
                    && let Some((_, parquet)) = ds.downcast_to_file_source::<ParquetSource>()
                    && parquet
                        .filter()
                        .as_ref()
                        .is_some_and(has_static_filter_predicate)
                {
                    is_selective = true;
                    return Ok(TreeNodeRecursion::Stop);
                }
                if let Some(hj) = node.downcast_ref::<HashJoinExec>().or_else(|| {
                    node.downcast_ref::<SpillableHashJoinExec>()
                        .map(|s| s.inner().as_ref())
                }) && matches!(
                    *hj.join_type(),
                    JoinType::LeftSemi
                        | JoinType::LeftAnti
                        | JoinType::RightSemi
                        | JoinType::RightAnti
                ) {
                    is_selective = true;
                    return Ok(TreeNodeRecursion::Stop);
                }
                if let Some(smj) = node.downcast_ref::<SortMergeJoinExec>()
                    && matches!(
                        smj.join_type,
                        JoinType::LeftSemi
                            | JoinType::LeftAnti
                            | JoinType::RightSemi
                            | JoinType::RightAnti
                    )
                {
                    is_selective = true;
                    return Ok(TreeNodeRecursion::Stop);
                }
                Ok(TreeNodeRecursion::Continue)
            });
        }
        for input in &stage.inputs {
            stack.push(input.stage);
        }
    }

    (is_selective, total_bytes)
}

/// Returns `true` when `plan` contains a selective `HAVING` (`FilterExec` above `AggregateExec`),
/// indicating a heavily reduced intermediate output (e.g. TPC-H Q18 `HAVING sum(l_quantity) > 313`
/// joined with `orders`) that is safe and high-value to push as a swapped Bloom filter build side.
fn stage_has_selective_having(plan: &Arc<dyn ExecutionPlan>) -> bool {
    let mut found = false;
    let _ = plan.apply(|node| {
        if let Some(filter) = node.downcast_ref::<FilterExec>() {
            let mut cur = filter.input();
            while let Some(proj) = cur.downcast_ref::<ProjectionExec>() {
                cur = proj.input();
            }
            if cur.is::<AggregateExec>() {
                found = true;
                return Ok(TreeNodeRecursion::Stop);
            }
        }
        Ok(TreeNodeRecursion::Continue)
    });
    found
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

/// Computes transitive blocking reachability: `blocking_depends_on[u]` contains `v` iff
/// stage `u` cannot start until stage `v` has completed (i.e. there is a path `v -> ... -> u`
/// traversing at least one blocking stage output or range split-point barrier).
///
/// Relies on `JobGraph::stages()` being in topological order (`input.stage < s`).
fn compute_blocking_dependencies(graph: &JobGraph) -> Vec<HashSet<usize>> {
    let n = graph.stages().len();
    // `all_deps[u]` = all upstream stages of `u` (blocking or pipelined).
    let mut all_deps: Vec<HashSet<usize>> = vec![HashSet::new(); n];
    // `blocking_deps[u]` = upstream stages that must finish BEFORE `u` can start.
    let mut blocking_deps: Vec<HashSet<usize>> = vec![HashSet::new(); n];
    for (s, stage) in graph.stages().iter().enumerate() {
        for input in &stage.inputs {
            let u = input.stage;
            all_deps[s].insert(u);
            let u_all: Vec<usize> = all_deps[u].iter().copied().collect();
            all_deps[s].extend(u_all.iter().copied());

            let is_blocking_edge = !matches!(graph.stages()[u].mode, OutputMode::Pipelined)
                || graph.reads_after_range_split_points(u, s);
            if is_blocking_edge {
                blocking_deps[s].insert(u);
                blocking_deps[s].extend(u_all);
            } else {
                let u_blocking: Vec<usize> = blocking_deps[u].iter().copied().collect();
                blocking_deps[s].extend(u_blocking);
            }
        }
    }
    blocking_deps
}

/// Maps an output column index of an Inner `HashJoinExec` or `SortMergeJoinExec` back to
/// `(child_plan, child_col_idx)`.
fn map_inner_join_output_column<'a>(
    left: &'a Arc<dyn ExecutionPlan>,
    right: &'a Arc<dyn ExecutionPlan>,
    projection: Option<&[usize]>,
    out_col_idx: usize,
) -> Option<(&'a Arc<dyn ExecutionPlan>, usize)> {
    let pre_proj_idx = match projection {
        Some(proj) => *proj.get(out_col_idx)?,
        None => out_col_idx,
    };
    let left_cols = left.schema().fields().len();
    if pre_proj_idx < left_cols {
        Some((left, pre_proj_idx))
    } else {
        let right_idx = pre_proj_idx - left_cols;
        if right_idx < right.schema().fields().len() {
            Some((right, right_idx))
        } else {
            None
        }
    }
}

/// Maps an output column index of a simple single-grouping-set `AggregateExec` (no `GROUPING SETS`
/// / `ROLLUP` / `CUBE` and no `limit`) back to its input column index when `out_col_idx` is a
/// direct `GROUP BY` key column.
///
/// Filtering input rows on a `GROUP BY` key drops only entire output groups that cannot match a
/// downstream equijoin (`NullEqualsNothing`) without ever altering the aggregate values of any
/// surviving group.
fn map_simple_aggregate_group_key(agg: &AggregateExec, out_col_idx: usize) -> Option<usize> {
    if agg.limit_options().is_some() || agg.fetch().is_some() {
        return None;
    }
    let group_expr = agg.group_expr();
    if group_expr.expr().is_empty() {
        return None;
    }
    let groups = group_expr.groups();
    if !groups.is_empty() && !(groups.len() == 1 && groups[0].iter().all(|&is_null| !is_null)) {
        // Multi-grouping-set (ROLLUP/CUBE/GROUPING SETS) or NULL-padded group: do not push.
        return None;
    }
    let (expr, _) = group_expr.expr().get(out_col_idx)?;
    expr.downcast_ref::<Column>().map(|c| c.index())
}

/// Traces `col_idx` down through transparent operators (including Inner/LeftSemi/LeftAnti joins
/// and simple `GROUP BY` aggregates when `allow_inner_join` is true) in a stage plan to a
/// `StageInputExec<usize>`, returning `(stage_input_index, mapped_col_idx)`.
fn trace_column_to_stage_input(
    mut plan: &Arc<dyn ExecutionPlan>,
    mut col_idx: usize,
    allow_inner_join: bool,
) -> Option<(usize, usize)> {
    loop {
        if let Some(input) = plan.downcast_ref::<StageInputExec<usize>>() {
            return Some((*input.input(), col_idx));
        }
        if let Some(proj) = plan.downcast_ref::<ProjectionExec>() {
            let expr = proj.expr().get(col_idx)?;
            let col = expr.expr.downcast_ref::<Column>()?;
            col_idx = col.index();
            plan = proj.input();
            continue;
        }
        if allow_inner_join {
            if let Some(agg) = plan.downcast_ref::<AggregateExec>()
                && let Some(input_col) = map_simple_aggregate_group_key(agg, col_idx)
            {
                col_idx = input_col;
                plan = agg.input();
                continue;
            }
            if let Some(hj) = plan.downcast_ref::<HashJoinExec>().or_else(|| {
                plan.downcast_ref::<SpillableHashJoinExec>()
                    .map(|s| s.inner().as_ref())
            }) {
                if *hj.join_type() == JoinType::Inner
                    && let Some((child, child_col)) = map_inner_join_output_column(
                        hj.left(),
                        hj.right(),
                        hj.projection.as_deref(),
                        col_idx,
                    )
                {
                    plan = child;
                    col_idx = child_col;
                    continue;
                }
                // `Left` / `LeftSemi` / `LeftAnti`: filtering the preserved `left` side before
                // the join on a column from `left` is semantically identical to filtering after.
                if matches!(
                    *hj.join_type(),
                    JoinType::Left | JoinType::LeftSemi | JoinType::LeftAnti
                ) {
                    let pre_proj = match hj.projection.as_deref() {
                        Some(proj) => *proj.get(col_idx)?,
                        None => col_idx,
                    };
                    if pre_proj < hj.left().schema().fields().len() {
                        plan = hj.left();
                        col_idx = pre_proj;
                        continue;
                    }
                }
                // `Right` / `RightSemi` / `RightAnti`: filtering the preserved `right` side
                // before the join on a column from `right` is semantically identical to filtering
                // after (e.g. TPC-DS Q78: `date_dim(2001)` prunes `store_sales`/`catalog_sales`/
                // `web_sales` BEFORE the `returns ⟖ sales` outer join and shuffle).
                if matches!(
                    *hj.join_type(),
                    JoinType::Right | JoinType::RightSemi | JoinType::RightAnti
                ) {
                    let pre_proj = match hj.projection.as_deref() {
                        Some(proj) => *proj.get(col_idx)?,
                        None => col_idx,
                    };
                    let right_idx = if *hj.join_type() == JoinType::Right {
                        let left_cols = hj.left().schema().fields().len();
                        if pre_proj < left_cols {
                            return None;
                        }
                        pre_proj - left_cols
                    } else {
                        pre_proj
                    };
                    if right_idx < hj.right().schema().fields().len() {
                        plan = hj.right();
                        col_idx = right_idx;
                        continue;
                    }
                }
            }
            if let Some(smj) = plan.downcast_ref::<SortMergeJoinExec>() {
                if smj.join_type == JoinType::Inner
                    && let Some((child, child_col)) = map_inner_join_output_column(
                        &smj.left,
                        &smj.right,
                        smj.projection.as_deref(),
                        col_idx,
                    )
                {
                    plan = child;
                    col_idx = child_col;
                    continue;
                }
                if matches!(
                    smj.join_type,
                    JoinType::Left | JoinType::LeftSemi | JoinType::LeftAnti
                ) {
                    let pre_proj = match smj.projection.as_deref() {
                        Some(proj) => *proj.get(col_idx)?,
                        None => col_idx,
                    };
                    if pre_proj < smj.left.schema().fields().len() {
                        plan = &smj.left;
                        col_idx = pre_proj;
                        continue;
                    }
                }
                if matches!(
                    smj.join_type,
                    JoinType::Right | JoinType::RightSemi | JoinType::RightAnti
                ) {
                    let pre_proj = match smj.projection.as_deref() {
                        Some(proj) => *proj.get(col_idx)?,
                        None => col_idx,
                    };
                    let right_idx = if smj.join_type == JoinType::Right {
                        let left_cols = smj.left.schema().fields().len();
                        if pre_proj < left_cols {
                            return None;
                        }
                        pre_proj - left_cols
                    } else {
                        pre_proj
                    };
                    if right_idx < smj.right.schema().fields().len() {
                        plan = &smj.right;
                        col_idx = right_idx;
                        continue;
                    }
                }
            }
        }
        if let Some(filter) = plan.downcast_ref::<FilterExec>() {
            if let Some(proj) = filter.projection() {
                col_idx = *proj.get(col_idx)?;
            }
            plan = filter.input();
            continue;
        }
        if plan.downcast_ref::<CoalescePartitionsExec>().is_some()
            || plan.downcast_ref::<RepartitionExec>().is_some()
            || plan.downcast_ref::<SortExec>().is_some()
            || plan.downcast_ref::<RuntimeFilterCollectExec>().is_some()
        {
            // On the probe path (`allow_inner_join == true`), never push a filter underneath
            // an operator with a row limit (`fetch`): filtering before TopK/Limit changes
            // which rows survive the limit.
            if allow_inner_join && plan.fetch().is_some() {
                return None;
            }
            let children = plan.children();
            if children.len() == 1 {
                plan = children[0];
                continue;
            }
        }
        return None;
    }
}

/// Traces `col_idx` from the output of a probe stage down through single-child transparent
/// operators to a leaf `DataSourceExec`, returning `(mapped_col_idx, data_source_schema)`.
fn trace_column_to_data_source(
    mut plan: &Arc<dyn ExecutionPlan>,
    mut col_idx: usize,
) -> Option<(usize, SchemaRef)> {
    loop {
        if let Some(ds) = plan.downcast_ref::<DataSourceExec>() {
            return Some((col_idx, ds.schema()));
        }
        if let Some(proj) = plan.downcast_ref::<ProjectionExec>() {
            let expr = proj.expr().get(col_idx)?;
            let col = expr.expr.downcast_ref::<Column>()?;
            col_idx = col.index();
            plan = proj.input();
            continue;
        }
        if let Some(agg) = plan.downcast_ref::<AggregateExec>()
            && let Some(input_col) = map_simple_aggregate_group_key(agg, col_idx)
        {
            col_idx = input_col;
            plan = agg.input();
            continue;
        }
        if plan.downcast_ref::<CoalescePartitionsExec>().is_some()
            || plan.downcast_ref::<FilterExec>().is_some()
            || plan.downcast_ref::<RepartitionExec>().is_some()
            || plan.downcast_ref::<SortExec>().is_some()
            || plan.downcast_ref::<RuntimeFilterCollectExec>().is_some()
        {
            // Never push a probe filter underneath an operator with a row limit (`fetch`).
            if plan.fetch().is_some() {
                return None;
            }
            let children = plan.children();
            if children.len() == 1 {
                plan = children[0];
                continue;
            }
        }
        return None;
    }
}

/// Result of pushing a dynamic filter directly into a `ParquetSource` predicate.
struct ParquetFilterPushdown {
    plan: Arc<dyn ExecutionPlan>,
    probe_key_expr: Arc<dyn PhysicalExpr>,
    probe_schema: SchemaRef,
    dynamic_filter: Arc<DynamicFilterPhysicalExpr>,
    filter_id: u64,
}

/// Attempts to push a new `DynamicFilterPhysicalExpr` directly into the leaf `ParquetSource`'s
/// predicate (conjuncted with any existing predicate) so Arrow's Parquet decoder may evaluate it
/// as a `RowFilter` with late materialization.
///
/// Maps `probe_col_idx` (an index in the `DataSourceExec`'s projected output schema) through
/// `ParquetSource::projection()` to its exact `table_schema` column index rather than matching
/// by column name, so aliasing projections or renamed columns never mis-target another column.
///
/// Returns `None` (falling back to an outer `FilterExec`) if the scan is not a `ParquetSource`,
/// `pushdown_filters` is disabled, the scan has a pushed-down `limit` (`fetch`), the projected
/// expression is not a plain `Column`, the target column is a Hive partition or virtual column,
/// or the column type does not match `probe_col_type`.
fn try_push_filter_into_parquet_source(
    plan: Arc<dyn ExecutionPlan>,
    probe_col_idx: usize,
    probe_col_type: &DataType,
) -> Option<ParquetFilterPushdown> {
    let mut pushdown_meta: Option<(
        Arc<dyn PhysicalExpr>,
        SchemaRef,
        Arc<DynamicFilterPhysicalExpr>,
        u64,
    )> = None;
    let transformed = plan
        .transform_up(|node| {
            if pushdown_meta.is_none()
                && let Some(ds) = node.downcast_ref::<DataSourceExec>()
                && ds.fetch().is_none()
                && let Some((file_scan, parquet)) = ds.downcast_to_file_source::<ParquetSource>()
                && parquet.table_parquet_options().global.pushdown_filters
                && let Some(proj_expr) = parquet
                    .projection()
                    .and_then(|proj| proj.iter().nth(probe_col_idx))
                && let Some(table_col) = proj_expr.expr.downcast_ref::<Column>()
            {
                let table_col_idx = table_col.index();
                let file_col_count = parquet.table_schema().file_schema().fields().len();
                let table_schema = Arc::clone(parquet.table_schema().table_schema());
                if table_col_idx < file_col_count
                    && let Some(table_field) = table_schema.fields().get(table_col_idx)
                    && table_field.data_type() == probe_col_type
                {
                    let key_expr: Arc<dyn PhysicalExpr> =
                        Arc::new(Column::new(table_field.name(), table_col_idx));
                    let dynamic_filter = Arc::new(DynamicFilterPhysicalExpr::new(
                        vec![Arc::clone(&key_expr)],
                        lit(true),
                    ));
                    if let Some(filter_id) = dynamic_filter.expression_id() {
                        let new_predicate: Arc<dyn PhysicalExpr> = match parquet.filter() {
                            Some(existing) => Arc::new(BinaryExpr::new(
                                existing,
                                Operator::And,
                                Arc::clone(&dynamic_filter) as Arc<dyn PhysicalExpr>,
                            )),
                            None => Arc::clone(&dynamic_filter) as Arc<dyn PhysicalExpr>,
                        };
                        let mut new_file_scan = file_scan.clone();
                        new_file_scan.file_source = Arc::new(parquet.with_predicate(new_predicate));
                        let new_ds = DataSourceExec::from_data_source(new_file_scan);
                        pushdown_meta = Some((key_expr, table_schema, dynamic_filter, filter_id));
                        return Ok(Transformed::yes(new_ds));
                    }
                }
            }
            Ok(Transformed::no(node))
        })
        .ok()?;
    let (probe_key_expr, probe_schema, dynamic_filter, filter_id) = pushdown_meta?;
    Some(ParquetFilterPushdown {
        plan: transformed.data,
        probe_key_expr,
        probe_schema,
        dynamic_filter,
        filter_id,
    })
}

/// Wraps the leaf `DataSourceExec` in `plan` with a `FilterExec` applying `dynamic_filter`.
fn wrap_data_source_with_filter(
    plan: Arc<dyn ExecutionPlan>,
    dynamic_filter: Arc<DynamicFilterPhysicalExpr>,
) -> Option<Arc<dyn ExecutionPlan>> {
    let mut wrapped = false;
    let transformed = plan
        .transform_up(|node| {
            if !wrapped
                && node.downcast_ref::<DataSourceExec>().is_some()
                && let Ok(filter_exec) = FilterExec::try_new(
                    Arc::clone(&dynamic_filter) as Arc<dyn PhysicalExpr>,
                    Arc::clone(&node),
                )
            {
                wrapped = true;
                return Ok(Transformed::yes(Arc::new(filter_exec)));
            }
            Ok(Transformed::no(node))
        })
        .ok()?;
    wrapped.then_some(transformed.data)
}

fn add_transitive_dependency(deps: &mut [HashSet<usize>], upstream: usize, downstream: usize) {
    let mut upstream_ancestors: Vec<usize> = deps[upstream].iter().copied().collect();
    upstream_ancestors.push(upstream);
    for (d, dep_set) in deps.iter_mut().enumerate() {
        if d == downstream || dep_set.contains(&downstream) {
            dep_set.extend(upstream_ancestors.iter().copied());
        }
    }
}

/// Follows `StageInputExec<usize>` across pass-through stages (and Inner join stages when
/// `allow_inner_join` is true) to reach the underlying scan stage, remapping `col_idx`
/// along the way.
///
/// When `single_consumer_counts` is `Some(counts)`, aborts and returns `None` if any visited
/// stage has more than 1 consumer so filtering a shared scan/CTE never drops rows for sibling
/// consumers.
fn resolve_through_passthrough_stages(
    graph: &JobGraph,
    mut stage_idx: usize,
    mut col_idx: usize,
    allow_inner_join: bool,
    single_consumer_counts: Option<&[usize]>,
) -> Option<(usize, usize)> {
    let mut visited = HashSet::new();
    while visited.insert(stage_idx) {
        if let Some(counts) = single_consumer_counts
            && counts.get(stage_idx).copied().unwrap_or(0) != 1
        {
            return None;
        }
        let stage = &graph.stages()[stage_idx];
        let Some((input_idx, next_col_idx)) =
            trace_column_to_stage_input(&stage.plan, col_idx, allow_inner_join)
        else {
            break;
        };
        let Some(upstream_stage) = stage.inputs.get(input_idx).map(|i| i.stage) else {
            break;
        };
        stage_idx = upstream_stage;
        col_idx = next_col_idx;
    }
    Some((stage_idx, col_idx))
}

/// Collects `(blocking_build_stage, build_col_idx)` candidates starting at `(raw_build_stage,
/// build_col_idx)` and walking upstream across pass-through stages and `Inner` equijoins
/// (`NullEqualsNothing`).
///
/// This enables transitive Bloom filter propagation in multi-way star/snowflake joins: e.g. in
/// TPC-H Q9 (`partsupp ⋈ (part ⋈ lineitem)` on `ps_partkey = l_partkey` where `p_partkey = l_partkey`),
/// `part`'s filtered blocking stage is discovered as an equijoin-equivalent build source for
/// `l_partkey`, allowing `part`'s Bloom filter to prune both `lineitem` AND `partsupp`.
fn collect_equivalent_build_sources(
    graph: &JobGraph,
    raw_build_stage: usize,
    build_col_idx: usize,
) -> Vec<(usize, usize)> {
    let mut results: Vec<(usize, usize)> = Vec::new();
    let mut visited: HashSet<(usize, usize)> = HashSet::new();
    let mut queue: VecDeque<(usize, usize)> = VecDeque::new();
    queue.push_back((raw_build_stage, build_col_idx));

    while let Some((stage_idx, col_idx)) = queue.pop_front() {
        if !visited.insert((stage_idx, col_idx)) {
            continue;
        }
        let stage = &graph.stages()[stage_idx];
        if !matches!(stage.mode, OutputMode::Pipelined) {
            results.push((stage_idx, col_idx));
        }

        // Walk down through single-child transparent operators inside this stage.
        let mut plan = &stage.plan;
        let mut cur_col = col_idx;
        loop {
            if let Some(input) = plan.downcast_ref::<StageInputExec<usize>>() {
                if let Some(up) = stage.inputs.get(*input.input()).map(|i| i.stage) {
                    queue.push_back((up, cur_col));
                }
                break;
            }
            if let Some(proj) = plan.downcast_ref::<ProjectionExec>() {
                let Some(expr) = proj.expr().get(cur_col) else {
                    break;
                };
                let Some(col) = expr.expr.downcast_ref::<Column>() else {
                    break;
                };
                cur_col = col.index();
                plan = proj.input();
                continue;
            }
            // Extract Inner join (HashJoinExec / SpillableHashJoinExec / SortMergeJoinExec)
            // with NullEqualsNothing so equijoin key columns are strictly value-equivalent.
            let inner_join = if let Some(hj) = plan.downcast_ref::<HashJoinExec>().or_else(|| {
                plan.downcast_ref::<SpillableHashJoinExec>()
                    .map(|s| s.inner().as_ref())
            }) && *hj.join_type() == JoinType::Inner
                && hj.null_equality() == NullEquality::NullEqualsNothing
            {
                Some((hj.left(), hj.right(), hj.on(), hj.projection.as_deref()))
            } else if let Some(smj) = plan.downcast_ref::<SortMergeJoinExec>()
                && smj.join_type == JoinType::Inner
                && smj.null_equality == NullEquality::NullEqualsNothing
            {
                Some((
                    &smj.left,
                    &smj.right,
                    smj.on.as_slice(),
                    smj.projection.as_deref(),
                ))
            } else {
                None
            };
            if let Some((left, right, on, projection)) = inner_join {
                let pre_proj_idx = match projection {
                    Some(proj) => match proj.get(cur_col) {
                        Some(&idx) => idx,
                        None => break,
                    },
                    None => cur_col,
                };
                let left_cols = left.schema().fields().len();
                let (from_left, child_col) = if pre_proj_idx < left_cols {
                    (true, pre_proj_idx)
                } else if pre_proj_idx - left_cols < right.schema().fields().len() {
                    (false, pre_proj_idx - left_cols)
                } else {
                    break;
                };

                // 1. Follow the direct child's input stage.
                let direct_child = if from_left { left } else { right };
                if let Some((input_idx, up_col)) =
                    trace_column_to_stage_input(direct_child, child_col, false)
                    && let Some(up_stage) = stage.inputs.get(input_idx).map(|i| i.stage)
                {
                    queue.push_back((up_stage, up_col));
                }

                // 2. Follow any equijoin-equivalent partner column on the opposite child.
                for (on_l, on_r) in on {
                    let (Some(l_col), Some(r_col)) =
                        (on_l.downcast_ref::<Column>(), on_r.downcast_ref::<Column>())
                    else {
                        continue;
                    };
                    if from_left && l_col.index() == child_col {
                        if let Some((input_idx, up_col)) =
                            trace_column_to_stage_input(right, r_col.index(), false)
                            && let Some(up_stage) = stage.inputs.get(input_idx).map(|i| i.stage)
                        {
                            queue.push_back((up_stage, up_col));
                        }
                    } else if !from_left
                        && r_col.index() == child_col
                        && let Some((input_idx, up_col)) =
                            trace_column_to_stage_input(left, l_col.index(), false)
                        && let Some(up_stage) = stage.inputs.get(input_idx).map(|i| i.stage)
                    {
                        queue.push_back((up_stage, up_col));
                    }
                }
                break;
            }
            // Note: `FilterExec` is intentionally NOT traversed here so we do not weaken a
            // selective filtered stage by replacing it with its unfiltered upstream input.
            if plan.downcast_ref::<CoalescePartitionsExec>().is_some()
                || plan.downcast_ref::<RepartitionExec>().is_some()
                || plan.downcast_ref::<SortExec>().is_some()
                || plan.downcast_ref::<RuntimeFilterCollectExec>().is_some()
            {
                let children = plan.children();
                if children.len() == 1 {
                    plan = children[0];
                    continue;
                }
            }
            break;
        }
    }

    results
}

/// Plans cross-blocking-shuffle Semi-Join Bloom Filter pushdowns on `graph`.
///
/// For each blocking join (`HashJoinExec` or `SortMergeJoinExec`) whose build stage `A` and
/// probe scan stage `B` are blocking and independent (`A` does not depend on `B`), attaches a
/// [`RuntimeFilterCollectExec`] to stage `A` and a `FilterExec(DynamicFilterPhysicalExpr)` above
/// the `DataSourceExec` in stage `B`, and returns the extra acyclic `(A, B)` scheduling edges
/// for [`crate::driver::job_scheduler::JobTopology::try_new_with_dependencies`].
pub fn plan_blocking_semi_join_filters(
    graph: &mut JobGraph,
    min_scan_bytes: u64,
) -> Vec<(usize, usize)> {
    let num_stages = graph.stages().len();
    let mut deps: Vec<HashSet<usize>> = vec![HashSet::new(); num_stages];
    let mut stage_consumer_counts: Vec<usize> = vec![0; num_stages];
    for (s, stage) in graph.stages().iter().enumerate() {
        for input in &stage.inputs {
            stage_consumer_counts[input.stage] += 1;
            deps[s].insert(input.stage);
            let anc: Vec<usize> = deps[input.stage].iter().copied().collect();
            deps[s].extend(anc);
        }
    }

    struct Candidate {
        build_stage: usize,
        probe_stage: usize,
        build_col_idx: usize,
        probe_col_idx: usize,
        probe_schema: SchemaRef,
        num_blocks: usize,
    }

    let mut candidates: Vec<Candidate> = Vec::new();
    let mut seen_keys: HashSet<(usize, usize, usize, usize)> = HashSet::new();
    let mut extra_edges: Vec<(usize, usize)> = Vec::new();

    type JoinOnPairs = Vec<(Arc<dyn PhysicalExpr>, Arc<dyn PhysicalExpr>)>;
    // `(left_child, right_child, on_pairs, is_swapped)`
    type JoinCandidate = (
        Arc<dyn ExecutionPlan>,
        Arc<dyn ExecutionPlan>,
        JoinOnPairs,
        bool,
    );

    for join_stage_idx in 0..num_stages {
        let stage = &graph.stages()[join_stage_idx];
        let mut join_candidates: Vec<JoinCandidate> = Vec::new();

        let _ = stage.plan.apply(|node| {
            if let Some(hj) = node.downcast_ref::<HashJoinExec>().or_else(|| {
                node.downcast_ref::<SpillableHashJoinExec>()
                    .map(|s| s.inner().as_ref())
            }) {
                let safe_type = matches!(
                    hj.join_type(),
                    JoinType::Inner
                        | JoinType::Left
                        | JoinType::LeftSemi
                        | JoinType::LeftAnti
                        | JoinType::RightSemi
                );
                if safe_type
                    && hj.null_equality() == NullEquality::NullEqualsNothing
                    && !hj.null_aware
                {
                    join_candidates.push((
                        Arc::clone(hj.left()),
                        Arc::clone(hj.right()),
                        hj.on().to_vec(),
                        false,
                    ));
                    if matches!(*hj.join_type(), JoinType::Inner | JoinType::RightSemi) {
                        let swapped_on = hj
                            .on()
                            .iter()
                            .map(|(l, r)| (Arc::clone(r), Arc::clone(l)))
                            .collect();
                        join_candidates.push((
                            Arc::clone(hj.right()),
                            Arc::clone(hj.left()),
                            swapped_on,
                            true,
                        ));
                    }
                }
            } else if let Some(smj) = node.downcast_ref::<SortMergeJoinExec>() {
                let safe_type = matches!(
                    smj.join_type(),
                    JoinType::Inner
                        | JoinType::Left
                        | JoinType::LeftSemi
                        | JoinType::LeftAnti
                        | JoinType::RightSemi
                );
                if safe_type && smj.null_equality == NullEquality::NullEqualsNothing {
                    join_candidates.push((
                        Arc::clone(&smj.left),
                        Arc::clone(&smj.right),
                        smj.on.clone(),
                        false,
                    ));
                    if matches!(smj.join_type, JoinType::Inner | JoinType::RightSemi) {
                        let swapped_on = smj
                            .on
                            .iter()
                            .map(|(l, r)| (Arc::clone(r), Arc::clone(l)))
                            .collect();
                        join_candidates.push((
                            Arc::clone(&smj.right),
                            Arc::clone(&smj.left),
                            swapped_on,
                            true,
                        ));
                    }
                }
            }
            Ok(TreeNodeRecursion::Continue)
        });

        for (left_child, right_child, on_pairs, is_swapped) in join_candidates {
            for (left_key, right_key) in on_pairs {
                let Some(left_col) = left_key.downcast_ref::<Column>() else {
                    continue;
                };
                let Some(right_col) = right_key.downcast_ref::<Column>() else {
                    continue;
                };
                // Trace build key through transparent operators including `LeftSemi` / `LeftAnti`
                // / `Inner` joins: any row output by those joins has a key present in the upstream
                // blocking stage (a valid superset for Bloom filtering, zero false negatives).
                // This lets chained semi/anti joins (e.g. TPC-H Q21's `LeftAnti(LeftSemi(l1, l2), l3)`)
                // push the same selective Bloom filter into `l3` as well as `l2`.
                let Some((left_input_idx, build_col_idx)) =
                    trace_column_to_stage_input(&left_child, left_col.index(), true)
                else {
                    continue;
                };
                let Some((right_input_idx, probe_out_col_idx)) =
                    trace_column_to_stage_input(&right_child, right_col.index(), true)
                else {
                    continue;
                };
                let Some(raw_build_stage) = graph.stages()[join_stage_idx]
                    .inputs
                    .get(left_input_idx)
                    .map(|i| i.stage)
                else {
                    continue;
                };
                let Some(raw_probe_stage) = graph.stages()[join_stage_idx]
                    .inputs
                    .get(right_input_idx)
                    .map(|i| i.stage)
                else {
                    continue;
                };
                // Both direct join inputs must be blocking stages (pipelined joins already use
                // DataFusion's native HashJoinExec dynamic filter pushdown).
                if matches!(graph.stages()[raw_build_stage].mode, OutputMode::Pipelined)
                    || matches!(graph.stages()[raw_probe_stage].mode, OutputMode::Pipelined)
                {
                    continue;
                }
                // Step `probe_stage` across Storage Shuffle pass-through merge stages to reach the
                // DataSourceExec scan stage. Require every stage on the probe path to have exactly
                // 1 consumer so filtering never drops rows for a shared CTE or sibling consumer.
                let Some((probe_stage, probe_out_col_idx)) = resolve_through_passthrough_stages(
                    graph,
                    raw_probe_stage,
                    probe_out_col_idx,
                    true,
                    Some(&stage_consumer_counts),
                ) else {
                    continue;
                };
                // Probe stage must meet scan byte threshold (when min_scan_bytes > 0).
                let probe_scan_bytes = stage_file_scan_bytes(&graph.stages()[probe_stage].plan);
                if min_scan_bytes > 0 && probe_scan_bytes.is_none_or(|b| b < min_scan_bytes) {
                    continue;
                }
                // Trace probe key column down to the leaf DataSourceExec in probe_stage.
                let Some((probe_col_idx, probe_schema)) = trace_column_to_data_source(
                    &graph.stages()[probe_stage].plan,
                    probe_out_col_idx,
                ) else {
                    continue;
                };
                let Some(probe_field) = probe_schema.fields().get(probe_col_idx) else {
                    continue;
                };

                // Try `raw_build_stage` FIRST (the exact, most selective key set). Only fall back
                // to upstream equijoin-equivalent blocking build stages (e.g. `part` when
                // `raw_build_stage` is `part ⋈ lineitem` and `lineitem` exceeds the size guard)
                // if earlier candidates are skipped.
                let build_sources =
                    collect_equivalent_build_sources(graph, raw_build_stage, build_col_idx);
                for (source_idx, (build_stage, build_col_idx)) in
                    build_sources.into_iter().enumerate()
                {
                    if build_stage == probe_stage {
                        continue;
                    }
                    // Acyclicity check: build_stage must not depend on probe_stage.
                    if deps[build_stage].contains(&probe_stage) {
                        continue;
                    }
                    let is_transitive_or_swapped = is_swapped || source_idx > 0;
                    // For forward direct builds (`!is_transitive_or_swapped`), preserve exact
                    // prior behavior (`allow_inner_join = false`) so multi-stage selective joins
                    // (e.g. Q18's `customer ⋈ (orders ⋉ sub)`) are judged on their own stage.
                    // For swapped / transitive candidates, resolve through Inner joins AND require
                    // a concrete bounded scan size (`build_scan_bytes.is_some()`) so an expensive
                    // opaque multi-stage join (e.g. Q21's `s ⋈ (l1 ⋉ l2)`) never serializes an
                    // independent parallel scan (`orders`) behind it.
                    let (build_origin_stage, _) = resolve_through_passthrough_stages(
                        graph,
                        build_stage,
                        build_col_idx,
                        is_transitive_or_swapped,
                        None,
                    )
                    .unwrap_or((build_stage, build_col_idx));
                    let has_selective_having =
                        stage_has_selective_having(&graph.stages()[build_origin_stage].plan);
                    let build_scan_bytes = if has_selective_having {
                        // A `HAVING` (`FilterExec` above `AggregateExec`) dramatically reduces
                        // output cardinality; using the raw pre-aggregation scan bytes (e.g. a
                        // collapsed single-stage `DataSourceExec -> SinglePartitioned -> HAVING`)
                        // would falsely reject Bloom pushdown and oversize `num_blocks`.
                        None
                    } else {
                        stage_file_scan_bytes(&graph.stages()[build_origin_stage].plan)
                    };
                    if is_transitive_or_swapped
                        && build_scan_bytes.is_none()
                        && !has_selective_having
                    {
                        continue;
                    }
                    // Guard against pushing from a larger build scan into a smaller probe scan.
                    if let (Some(build_bytes), Some(probe_bytes)) =
                        (build_scan_bytes, probe_scan_bytes)
                        && build_bytes > probe_bytes
                    {
                        continue;
                    }
                    let build_schema = graph.stages()[build_stage].plan.schema();
                    let Some(build_field) = build_schema.fields().get(build_col_idx) else {
                        continue;
                    };
                    if build_field.data_type() != probe_field.data_type()
                        || !SplitBlockBloomFilter::supports_data_type(build_field.data_type())
                    {
                        continue;
                    }

                    #[expect(deprecated)]
                    let est_rows = graph.stages()[build_origin_stage]
                        .plan
                        .partition_statistics(None)
                        .ok()
                        .and_then(|s| s.num_rows.get_value().copied());
                    if let Some(rows) = est_rows
                        && rows > MAX_BLOOM_BUILD_ROWS
                    {
                        debug!(
                            "skipping cross-blocking-shuffle Bloom filter build_stage={build_stage} (origin={build_origin_stage}) -> probe_stage={probe_stage}: estimated rows {rows} > MAX_BLOOM_BUILD_ROWS {MAX_BLOOM_BUILD_ROWS}"
                        );
                        continue;
                    }
                    if est_rows.is_none()
                        && let Some(bytes) = build_scan_bytes
                        && bytes > MAX_BLOOM_BUILD_SCAN_BYTES
                    {
                        debug!(
                            "skipping cross-blocking-shuffle Bloom filter build_stage={build_stage} (origin={build_origin_stage}) -> probe_stage={probe_stage}: build_scan_bytes {bytes} > MAX_BLOOM_BUILD_SCAN_BYTES {MAX_BLOOM_BUILD_SCAN_BYTES}"
                        );
                        continue;
                    }
                    let (build_selective, build_subtree_bytes) =
                        stage_subtree_selectivity_and_bytes(graph, build_stage);
                    if !build_selective
                        && (build_subtree_bytes > UNFILTERED_BLOOM_BUILD_MAX_SCAN_BYTES
                            || est_rows.is_some_and(|r| r > UNFILTERED_BLOOM_BUILD_MAX_ROWS))
                    {
                        debug!(
                            "skipping cross-blocking-shuffle Bloom filter build_stage={build_stage} (origin={build_origin_stage}) -> probe_stage={probe_stage}: unfiltered build subtree (subtree_bytes={build_subtree_bytes}, est_rows={est_rows:?})"
                        );
                        continue;
                    }
                    // Check `seen_keys` AFTER all guards pass, and `break` if already planned so
                    // we never fall through to a weaker upstream source.
                    if !seen_keys.insert((build_stage, probe_stage, build_col_idx, probe_col_idx)) {
                        break;
                    }
                    let num_blocks = match est_rows {
                        Some(rows) => SplitBlockBloomFilter::num_blocks_for_rows(Some(rows)),
                        None => match build_scan_bytes {
                            Some(bytes) => {
                                let approx_rows = (bytes / BLOOM_BYTES_PER_ROW_ESTIMATE)
                                    .min(MAX_BLOOM_BUILD_ROWS as u64)
                                    as usize;
                                SplitBlockBloomFilter::num_blocks_for_rows(Some(approx_rows))
                            }
                            None => match probe_scan_bytes {
                                Some(bytes) if bytes >= LARGE_PROBE_SCAN_BYTES => {
                                    LARGE_JOIN_BLOOM_BLOCKS
                                }
                                Some(bytes) if bytes >= MEDIUM_PROBE_SCAN_BYTES => {
                                    MEDIUM_JOIN_BLOOM_BLOCKS
                                }
                                _ => SMALL_JOIN_BLOOM_BLOCKS,
                            },
                        },
                    };

                    add_transitive_dependency(&mut deps, build_stage, probe_stage);
                    if !extra_edges.contains(&(build_stage, probe_stage)) {
                        extra_edges.push((build_stage, probe_stage));
                    }
                    candidates.push(Candidate {
                        build_stage,
                        probe_stage,
                        build_col_idx,
                        probe_col_idx,
                        probe_schema: Arc::clone(&probe_schema),
                        num_blocks,
                    });
                    // Stop after accepting the most selective (first passing) build source for
                    // this join key so we do not add redundant weaker upstream filters.
                    break;
                }
            }
        }
    }

    if candidates.is_empty() {
        return vec![];
    }

    let mut specs_by_build: HashMap<usize, Vec<RuntimeFilterSpec>> = HashMap::new();
    let mut active_edges: HashSet<(usize, usize)> = HashSet::new();

    for c in candidates {
        let probe_col_name = c.probe_schema.field(c.probe_col_idx).name().clone();
        let probe_col_type = c.probe_schema.field(c.probe_col_idx).data_type().clone();
        let probe_plan = Arc::clone(&graph.stages()[c.probe_stage].plan);

        let (
            probe_key_expr,
            probe_schema,
            dynamic_filter,
            filter_id,
            new_probe_plan,
            pushed_to_parquet,
        ) = if let Some(pushed) = try_push_filter_into_parquet_source(
            Arc::clone(&probe_plan),
            c.probe_col_idx,
            &probe_col_type,
        ) {
            (
                pushed.probe_key_expr,
                pushed.probe_schema,
                pushed.dynamic_filter,
                pushed.filter_id,
                pushed.plan,
                true,
            )
        } else {
            let key_expr: Arc<dyn PhysicalExpr> =
                Arc::new(Column::new(&probe_col_name, c.probe_col_idx));
            let df = Arc::new(DynamicFilterPhysicalExpr::new(
                vec![Arc::clone(&key_expr)],
                lit(true),
            ));
            let Some(filter_id) = df.expression_id() else {
                continue;
            };
            let Some(plan) = wrap_data_source_with_filter(probe_plan, Arc::clone(&df)) else {
                continue;
            };
            (key_expr, c.probe_schema, df, filter_id, plan, false)
        };
        graph.set_stage_plan(c.probe_stage, new_probe_plan);

        let build_schema = graph.stages()[c.build_stage].plan.schema();
        let build_col_name = build_schema.field(c.build_col_idx).name().clone();
        let build_key_expr: Arc<dyn PhysicalExpr> =
            Arc::new(Column::new(&build_col_name, c.build_col_idx));

        debug!(
            "planned cross-blocking-shuffle Bloom filter {filter_id}: build_stage={}({}) -> probe_stage={}({}), blocks={}, parquet_pushdown={pushed_to_parquet}",
            c.build_stage, build_col_name, c.probe_stage, probe_col_name, c.num_blocks
        );
        active_edges.insert((c.build_stage, c.probe_stage));
        specs_by_build
            .entry(c.build_stage)
            .or_default()
            .push(RuntimeFilterSpec {
                filter_id,
                dynamic_filter,
                build_key_expr,
                probe_key_expr,
                probe_schema,
                num_blocks: c.num_blocks,
            });
    }

    for (build_stage, specs) in specs_by_build {
        let plan = Arc::clone(&graph.stages()[build_stage].plan);
        let wrapped = Arc::new(RuntimeFilterCollectExec::new(plan, specs));
        graph.set_stage_plan(build_stage, wrapped);
    }

    extra_edges
        .into_iter()
        .filter(|edge| active_edges.contains(edge))
        .collect()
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
        let blocking_deps = compute_blocking_dependencies(graph);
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
            // If the producer stage has a blocking dependency on a consumer stage, the producer
            // cannot start until the consumer has already finished. Mark the filter complete
            // immediately so the consumer never stalls waiting on an unreachable update.
            if let Some(p_stage) = producer_stage
                && consumer_stages
                    .iter()
                    .any(|c_stage| blocking_deps[p_stage].contains(c_stage))
            {
                debug!(
                    "skipping blocked dynamic filter {filter_id} for job {job_id}: producer_stage={p_stage} has blocking dependency on consumer_stages={consumer_stages:?}"
                );
                mark_stage_consumer_filter_complete(graph, &consumer_stages, filter_id);
                continue;
            }
            // Only coordinate filters that cross stage boundaries or have multiple producers.
            let is_cross_stage =
                producer_stage.is_none_or(|p| consumer_stages.iter().any(|&c| c != p));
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
                merged_bloom: None,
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
            if state.consumer_targets.insert(target)
                && let Some(payload) = &state.latest_payload
            {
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
        let (mut expr, schema) = match decoded {
            Some((e, s)) => (Some(e), Some(s)),
            None => (None, None),
        };
        let short_circuit_true = expr.as_ref().is_some_and(is_literal_true);

        // Incremental O(1)-memory merge for runtime filters (`BloomFilterPhysicalExpr` and/or
        // canonical `key >= min AND key <= max` bounds) so driver memory stays O(1 * filter_size)
        // instead of O(num_partitions * filter_size).
        if let (Some(e), Some(s)) = (&expr, &schema)
            && let Some((probe_expr, part_bounds, part_bloom)) = decompose_runtime_filter_expr(e)
        {
            match &mut state.merged_bloom {
                Some(merged) => {
                    if merged.probe_expr != probe_expr {
                        merged.bloom_saturated = true;
                        merged.filter = None;
                        merged.bounds_valid = false;
                        merged.bounds = None;
                    } else {
                        if !merged.bloom_saturated {
                            match (merged.filter.as_mut(), part_bloom) {
                                (Some(dst), Some(src)) => {
                                    if dst.merge(src.as_ref()).is_err()
                                        || dst.fill_ratio() > MAX_BLOOM_FILL_RATIO
                                    {
                                        merged.bloom_saturated = true;
                                        merged.filter = None;
                                    }
                                }
                                _ => {
                                    merged.bloom_saturated = true;
                                    merged.filter = None;
                                }
                            }
                        }
                        if merged.bounds_valid {
                            if let Some((lo, hi)) = part_bounds {
                                if !merge_scalar_bounds(&mut merged.bounds, lo, hi) {
                                    merged.bounds_valid = false;
                                    merged.bounds = None;
                                }
                            } else {
                                merged.bounds_valid = false;
                                merged.bounds = None;
                            }
                        }
                    }
                }
                None => {
                    let mut filter = part_bloom.map(|b| (*b).clone());
                    let bloom_saturated = filter
                        .as_ref()
                        .is_none_or(|f| f.fill_ratio() > MAX_BLOOM_FILL_RATIO);
                    if bloom_saturated {
                        filter = None;
                    }
                    let bounds_valid = part_bounds.is_some();
                    state.merged_bloom = Some(MergedBloomState {
                        probe_expr,
                        schema: Arc::clone(s),
                        filter,
                        bounds: part_bounds,
                        bounds_valid,
                        bloom_saturated,
                    });
                }
            }
            // Drop the per-partition Bloom filter bitset now that it is merged into `merged_bloom`.
            expr = None;
        } else if let Some(merged) = &mut state.merged_bloom
            && expr.as_ref().is_some_and(|e| !is_literal_false(e))
        {
            // Defensively fall back to no-op if a partition reported a non-false, non-runtime
            // predicate alongside runtime-filter reports so we never silently over-filter.
            merged.bloom_saturated = true;
            merged.filter = None;
            merged.bounds_valid = false;
            merged.bounds = None;
        }

        // Short-circuit immediately when Bloom saturates: high-cardinality saturated builds
        // almost always span the full key domain, so emitting bounds-only would force Arrow
        // `RowFilter` evaluation over billions of rows with ~0% pruning (e.g. TPC-H Q21 `l2`).
        let bloom_saturated = state
            .merged_bloom
            .as_ref()
            .is_some_and(|m| m.bloom_saturated);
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
            "dynamic filter report job={job_id} filter={filter_id} partition={partition}: reports={}/{}, short_circuit={short_circuit_true}, bloom_saturated={bloom_saturated}, all_complete={all_complete}, targets={}",
            state.producer_reports.len(),
            state.expected_producers,
            state.consumer_targets.len()
        );

        if !short_circuit_true && !bloom_saturated && !all_complete {
            return Ok(vec![]);
        }

        let combined_payload = if short_circuit_true || bloom_saturated {
            state.merged_bloom = None;
            DynamicFilterUpdatePayload::noop_complete()
        } else if let Some(merged) = state.merged_bloom.take() {
            let bounds_expr = if merged.bounds_valid {
                merged.bounds.and_then(|(lo, hi)| {
                    let target_type = merged.probe_expr.data_type(&merged.schema).ok()?;
                    let (lo, hi) = cast_scalar_bounds(lo, hi, &target_type)?;
                    Some(build_bounds_expr(&merged.probe_expr, lo, hi))
                })
            } else {
                None
            };
            let bloom_saturated = merged.bloom_saturated
                || merged
                    .filter
                    .as_ref()
                    .is_some_and(|f| f.fill_ratio() > MAX_BLOOM_FILL_RATIO);
            let bloom_expr: Option<Arc<dyn PhysicalExpr>> = if !bloom_saturated {
                merged.filter.and_then(|mut f| {
                    if f.is_empty() {
                        None
                    } else {
                        let before_blocks = f.num_blocks();
                        f.shrink_to_fit();
                        if f.num_blocks() < before_blocks {
                            debug!(
                                "shrunk merged Bloom filter job={job_id} filter={filter_id}: blocks {before_blocks} -> {} ({} bytes)",
                                f.num_blocks(),
                                f.byte_len()
                            );
                        }
                        Some(Arc::new(BloomFilterPhysicalExpr::new(
                            Arc::clone(&merged.probe_expr),
                            Arc::new(f),
                        )) as Arc<dyn PhysicalExpr>)
                    }
                })
            } else {
                None
            };
            match (bounds_expr, bloom_expr) {
                (Some(bounds), Some(bloom)) => {
                    let combined: Arc<dyn PhysicalExpr> =
                        Arc::new(BinaryExpr::new(bounds, Operator::And, bloom));
                    encode_dynamic_filter_update(codec, &combined, &merged.schema, true)?
                }
                (Some(bounds), None) => {
                    encode_dynamic_filter_update(codec, &bounds, &merged.schema, true)?
                }
                (None, Some(bloom)) => {
                    encode_dynamic_filter_update(codec, &bloom, &merged.schema, true)?
                }
                (None, None) => {
                    if bloom_saturated {
                        DynamicFilterUpdatePayload::noop_complete()
                    } else {
                        encode_dynamic_filter_update(codec, &lit(false), &merged.schema, true)?
                    }
                }
            }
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
    let ProducerDynamicFilter { filter, schema, .. } = producer;
    debug!(
        "watching producer dynamic filter {filter_id} for job {} stage {} partition {}",
        key.job_id, key.stage, key.partition
    );

    let send_report =
        |is_complete: bool| -> Option<(TaskRunnerMessage, Option<oneshot::Receiver<()>>)> {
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
            let (ack_tx, ack_rx) = if is_complete {
                let (tx, rx) = oneshot::channel();
                (Some(tx), Some(rx))
            } else {
                (None, None)
            };
            Some((
                TaskRunnerMessage::ReportDynamicFilterUpdate {
                    key: key.clone(),
                    filter_id,
                    payload,
                    ack: ack_tx,
                },
                ack_rx,
            ))
        };

    // Check if an update or completion already occurred before the watcher started.
    if filter.is_complete() {
        if let Some((msg, ack_rx)) = send_report(true)
            && handle.send(msg).await.is_ok()
            && let Some(rx) = ack_rx
        {
            tokio::select! {
                biased;
                _ = cancel.cancelled() => {}
                _ = rx => {}
            }
        }
        return;
    }
    if filter.snapshot_generation() > 1
        && let Some((msg, _)) = send_report(false)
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
                if let Some((msg, ack_rx)) = send_report(true)
                    && handle.send(msg).await.is_ok()
                    && let Some(rx) = ack_rx
                {
                    tokio::select! {
                        biased;
                        _ = cancel.cancelled() => {}
                        _ = rx => {}
                    }
                }
                break;
            }
            _ = filter.wait_update() => {
                let complete = filter.is_complete();
                if let Some((msg, ack_rx)) = send_report(complete) {
                    if handle.send(msg).await.is_err() {
                        break;
                    }
                    if let Some(rx) = ack_rx {
                        tokio::select! {
                            biased;
                            _ = cancel.cancelled() => {
                                break;
                            }
                            _ = rx => {}
                        }
                    }
                }
                if complete {
                    break;
                }
            }
        }
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used, clippy::expect_used)]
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
        let payload = encode_dynamic_filter_update(&codec, &producer.current()?, &schema, true)?;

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
            format!(
                "{:?}",
                combine_predicates_or(vec![lit(false), Arc::clone(&p)])
            ),
            format!("{:?}", p)
        );
        assert_eq!(
            format!("{:?}", combine_predicates_or(vec![lit(false), lit(false)])),
            format!("{:?}", lit(false))
        );
        assert_eq!(
            format!(
                "{:?}",
                combine_predicates_or(vec![Arc::clone(&p), lit(true)])
            ),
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
        registry.apply_remote_update(
            job_id,
            filter_id,
            notifications[0].2.clone(),
            &ctx,
            &codec,
        )?;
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
            .map(|(i, &size)| {
                FileGroup::new(vec![PartitionedFile::new(
                    format!("part-{i}.parquet"),
                    size,
                )])
            })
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
        assert!(
            pushes.is_empty(),
            "skipped filter must produce 0 RPC pushes"
        );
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
            fn fmt_as(
                &self,
                _t: DisplayFormatType,
                f: &mut std::fmt::Formatter,
            ) -> std::fmt::Result {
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

    fn blocking_storage_graph_options() -> crate::job_graph::JobGraphOptions {
        crate::job_graph::JobGraphOptions {
            shuffle_backend: crate::shuffle::ShuffleBackendKind::Storage {
                path: None,
                max_file_size: 1024 * 1024,
                compression: crate::shuffle::ShuffleCompression::None,
            },
        }
    }

    fn make_blocking_join_plan(
        join_type: JoinType,
        null_equality: NullEquality,
        use_smj: bool,
    ) -> ExecutionResult<Arc<dyn ExecutionPlan>> {
        use datafusion::datasource::memory::MemorySourceConfig;
        use datafusion::physical_expr::Partitioning;
        use datafusion::physical_plan::joins::PartitionMode;
        use datafusion::physical_plan::repartition::RepartitionExec;

        let schema = test_schema();
        let build_src = MemorySourceConfig::try_new_exec(&[vec![]], Arc::clone(&schema), None)?;
        let probe_src = MemorySourceConfig::try_new_exec(&[vec![]], Arc::clone(&schema), None)?;
        let build = Arc::new(RepartitionExec::try_new(
            build_src,
            Partitioning::Hash(vec![col("id", &schema)?], 2),
        )?) as Arc<dyn ExecutionPlan>;
        let probe = Arc::new(RepartitionExec::try_new(
            probe_src,
            Partitioning::Hash(vec![col("id", &schema)?], 2),
        )?) as Arc<dyn ExecutionPlan>;
        let on = vec![(col("id", &schema)?, col("id", &schema)?)];
        if use_smj {
            use datafusion::arrow::compute::SortOptions;
            let smj = SortMergeJoinExec::try_new(
                build,
                probe,
                on,
                None,
                join_type,
                vec![SortOptions::default()],
                null_equality,
            )?;
            Ok(Arc::new(smj))
        } else {
            let hj = HashJoinExec::try_new(
                build,
                probe,
                on,
                None,
                &join_type,
                None,
                PartitionMode::Partitioned,
                null_equality,
                false,
            )?;
            Ok(Arc::new(hj))
        }
    }

    #[test]
    fn blocking_semi_join_filter_plans_for_hash_and_smj_with_acyclic_topology()
    -> ExecutionResult<()> {
        use crate::driver::job_scheduler::JobTopology;

        for use_smj in [false, true] {
            let plan =
                make_blocking_join_plan(JoinType::Inner, NullEquality::NullEqualsNothing, use_smj)?;
            let mut graph = JobGraph::try_new(plan, blocking_storage_graph_options())?;
            let extra_deps = plan_blocking_semi_join_filters(&mut graph, 0);
            assert_eq!(
                extra_deps.len(),
                1,
                "expected 1 cross-blocking-shuffle Bloom filter edge (use_smj={use_smj})"
            );
            let (build_stage, probe_stage) = extra_deps[0];
            assert!(
                graph.stages()[build_stage]
                    .plan
                    .downcast_ref::<RuntimeFilterCollectExec>()
                    .is_some(),
                "build stage must be wrapped with RuntimeFilterCollectExec"
            );

            // Probe stage must contain a FilterExec wrapping DataSourceExec.
            let mut has_filter = false;
            let _ = graph.stages()[probe_stage].plan.apply(|n| {
                if n.downcast_ref::<FilterExec>().is_some() {
                    has_filter = true;
                }
                Ok(TreeNodeRecursion::Continue)
            });
            assert!(has_filter, "probe stage must have FilterExec inserted");

            // Topology must make every probe region depend on every build region.
            let topology = JobTopology::try_new_with_dependencies(&graph, &extra_deps)?;
            let build_regions: HashSet<usize> = topology
                .regions
                .iter()
                .enumerate()
                .filter(|(_, r)| r.tasks.iter().any(|t| t.stage == build_stage))
                .map(|(idx, _)| idx)
                .collect();
            let probe_regions: Vec<usize> = topology
                .regions
                .iter()
                .enumerate()
                .filter(|(_, r)| r.tasks.iter().any(|t| t.stage == probe_stage))
                .map(|(idx, _)| idx)
                .collect();
            assert!(!build_regions.is_empty() && !probe_regions.is_empty());
            for pr in probe_regions {
                for &br in &build_regions {
                    assert!(
                        topology.regions[pr].dependencies.contains(&br),
                        "probe region {pr} must depend on build region {br}"
                    );
                }
            }

            // Coordinator must register the RuntimeFilterCollectExec filter cleanly.
            let mut coordinator = DynamicFilterCoordinator::new(0);
            coordinator.register_job(JobId::from(99), &graph);
            assert_eq!(coordinator.active_filter_count(), 1);
        }
        Ok(())
    }

    #[test]
    fn blocking_semi_join_skips_unsafe_join_types_and_null_equals_null() -> ExecutionResult<()> {
        for (jt, ne) in [
            (JoinType::Right, NullEquality::NullEqualsNothing),
            (JoinType::Full, NullEquality::NullEqualsNothing),
            (JoinType::RightAnti, NullEquality::NullEqualsNothing),
            (JoinType::LeftAnti, NullEquality::NullEqualsNull),
            (JoinType::Inner, NullEquality::NullEqualsNull),
        ] {
            let plan = make_blocking_join_plan(jt, ne, false)?;
            let mut graph = JobGraph::try_new(plan, blocking_storage_graph_options())?;
            let extra_deps = plan_blocking_semi_join_filters(&mut graph, 0);
            assert!(
                extra_deps.is_empty(),
                "must skip unsafe join ({jt:?}, {ne:?}), got {extra_deps:?}"
            );
        }
        Ok(())
    }

    #[test]
    fn coordinator_merges_multi_partition_bloom_filters_and_dedups_target_replay()
    -> ExecutionResult<()> {
        use datafusion::arrow::array::{BooleanArray, Int64Array};
        use datafusion::arrow::record_batch::RecordBatch;

        let ctx = TaskContext::default();
        let codec = RemoteExecutionCodec;
        let schema = test_schema();
        let key_expr = col("id", &schema)?;

        let job_id = JobId::from(101);
        let filter_id = 777;
        let mut coordinator = DynamicFilterCoordinator::new(0);
        coordinator.register_filter(job_id, filter_id, Some(0), 2, HashSet::from([1]));

        // Partition 0 inserts [10, 20], Partition 1 inserts [30, 40].
        let mut bf0 = SplitBlockBloomFilter::new(256);
        bf0.insert_array(&Int64Array::from(vec![10, 20]))?;
        let mut bf1 = SplitBlockBloomFilter::new(256);
        bf1.insert_array(&Int64Array::from(vec![30, 40]))?;

        let p0 = encode_dynamic_filter_update(
            &codec,
            &(Arc::new(BloomFilterPhysicalExpr::new(
                Arc::clone(&key_expr),
                Arc::new(bf0),
            )) as Arc<dyn PhysicalExpr>),
            &schema,
            true,
        )?;
        let p1 = encode_dynamic_filter_update(
            &codec,
            &(Arc::new(BloomFilterPhysicalExpr::new(
                Arc::clone(&key_expr),
                Arc::new(bf1),
            )) as Arc<dyn PhysicalExpr>),
            &schema,
            true,
        )?;

        assert!(
            coordinator
                .report_update(job_id, 0, 0, 0, filter_id, p0, &ctx, &codec)?
                .is_empty()
        );
        assert!(
            coordinator
                .report_update(job_id, 0, 1, 0, filter_id, p1, &ctx, &codec)?
                .is_empty()
        );

        // First registration for Worker(1) replays the single merged BloomFilterPhysicalExpr.
        let worker = DynamicFilterTarget::Worker(WorkerId::from(1));
        let replays = coordinator.register_consumer_target(job_id, 1, worker);
        assert_eq!(replays.len(), 1);
        let (replayed_id, payload) = &replays[0];
        assert_eq!(*replayed_id, filter_id);
        assert!(payload.is_complete);

        // Second registration for the SAME Worker(1) must NOT duplicate the replay.
        let replays_dup = coordinator.register_consumer_target(job_id, 1, worker);
        assert!(replays_dup.is_empty());

        // Decoded merged predicate must be a single BloomFilterPhysicalExpr matching 10,20,30,40.
        let (merged_expr, _) = decode_dynamic_filter_update(&ctx, &codec, payload)?
            .expect("expected merged bloom filter expr");
        assert!(
            merged_expr
                .downcast_ref::<BloomFilterPhysicalExpr>()
                .is_some(),
            "expected single merged BloomFilterPhysicalExpr, got {merged_expr}"
        );
        let probe = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(vec![10, 20, 30, 40, 9999]))],
        )
        .unwrap();
        let arr = merged_expr.evaluate(&probe)?.into_array(5)?;
        let mask = arr.as_any().downcast_ref::<BooleanArray>().unwrap();
        assert!(mask.value(0));
        assert!(mask.value(1));
        assert!(mask.value(2));
        assert!(mask.value(3));
        assert!(!mask.value(4));
        Ok(())
    }

    #[test]
    fn register_job_skips_blocked_producer_consumer_dynamic_filter() -> ExecutionResult<()> {
        use datafusion::datasource::memory::MemorySourceConfig;
        use datafusion::physical_expr::Partitioning;
        use datafusion::physical_plan::joins::PartitionMode;
        use datafusion::physical_plan::repartition::RepartitionExec;

        let schema = test_schema();
        let blocked_filter = Arc::new(DynamicFilterPhysicalExpr::new(
            vec![col("id", &schema)?],
            lit(true),
        ));
        let probe_scan = Arc::new(FilterExec::try_new(
            Arc::clone(&blocked_filter) as Arc<dyn PhysicalExpr>,
            MemorySourceConfig::try_new_exec(&[vec![]], Arc::clone(&schema), None)?,
        )?) as Arc<dyn ExecutionPlan>;
        let build = Arc::new(RepartitionExec::try_new(
            MemorySourceConfig::try_new_exec(&[vec![]], Arc::clone(&schema), None)?,
            Partitioning::Hash(vec![col("id", &schema)?], 2),
        )?) as Arc<dyn ExecutionPlan>;
        let probe = Arc::new(RepartitionExec::try_new(
            probe_scan,
            Partitioning::Hash(vec![col("id", &schema)?], 2),
        )?) as Arc<dyn ExecutionPlan>;

        // Construct a mock downstream stage that produces `blocked_filter` while depending on
        // the blocking upstream probe stage.
        let join = Arc::new(HashJoinExec::try_new(
            build,
            probe,
            vec![(col("id", &schema)?, col("id", &schema)?)],
            None,
            &JoinType::Inner,
            None,
            PartitionMode::Partitioned,
            NullEquality::NullEqualsNothing,
            false,
        )?) as Arc<dyn ExecutionPlan>;

        let mut graph = JobGraph::try_new(join, blocking_storage_graph_options())?;
        let final_stage = graph.stages().len() - 1;
        // Inject a producer node in final_stage that produces `blocked_filter`.
        let producer_spec = RuntimeFilterSpec {
            filter_id: blocked_filter.expression_id().unwrap(),
            dynamic_filter: Arc::clone(&blocked_filter),
            build_key_expr: col("id", &schema)?,
            probe_key_expr: col("id", &schema)?,
            probe_schema: Arc::clone(&schema),
            num_blocks: 64,
        };
        let wrapped = Arc::new(RuntimeFilterCollectExec::new(
            Arc::clone(&graph.stages()[final_stage].plan),
            vec![producer_spec],
        ));
        graph.set_stage_plan(final_stage, wrapped);

        assert!(!blocked_filter.is_complete());
        let mut coordinator = DynamicFilterCoordinator::new(0);
        coordinator.register_job(JobId::from(102), &graph);

        // Must NOT register the blocked filter, and must immediately mark consumer complete.
        assert_eq!(coordinator.active_filter_count(), 0);
        assert!(blocked_filter.is_complete());
        Ok(())
    }

    #[tokio::test]
    async fn runtime_filter_collect_exec_proto_round_trip_and_execution() -> ExecutionResult<()> {
        use datafusion::arrow::array::{BooleanArray, Int64Array};
        use datafusion::arrow::record_batch::RecordBatch;
        use datafusion::datasource::memory::MemorySourceConfig;
        use futures::TryStreamExt;

        use crate::proto::{
            encode_remote_physical_plan, proto_to_physical_plan_with_dynamic_filters,
        };

        let ctx = Arc::new(TaskContext::default());
        let codec = RemoteExecutionCodec;
        let schema = test_schema();
        let build_batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(vec![7, 42, 100]))],
        )
        .unwrap();
        let input =
            MemorySourceConfig::try_new_exec(&[vec![build_batch]], Arc::clone(&schema), None)?;
        let df = Arc::new(DynamicFilterPhysicalExpr::new(
            vec![col("id", &schema)?],
            lit(true),
        ));
        let filter_id = 5555u64;
        let collect = Arc::new(RuntimeFilterCollectExec::new(
            input,
            vec![RuntimeFilterSpec {
                filter_id,
                dynamic_filter: df,
                build_key_expr: col("id", &schema)?,
                probe_key_expr: col("id", &schema)?,
                probe_schema: Arc::clone(&schema),
                num_blocks: 128,
            }],
        )) as Arc<dyn ExecutionPlan>;

        // Protobuf round-trip.
        let bytes = encode_remote_physical_plan(&codec, collect)?;
        let proto = prost::Message::decode(bytes.as_slice())?;
        let (decoded_plan, decoded_filters) =
            proto_to_physical_plan_with_dynamic_filters(&ctx, &codec, &proto)?;
        let extracted = extract_plan_dynamic_filters(&decoded_plan, decoded_filters);
        let producer = extracted
            .producers
            .get(&filter_id)
            .expect("RuntimeFilterCollectExec producer should be extracted by wire filter_id");
        assert!(
            producer.await_on_eof,
            "RuntimeFilterCollectExec producers must set await_on_eof = true"
        );

        // Execute stream; batches pass through unmodified and producer filter completes.
        let batches: Vec<RecordBatch> = decoded_plan
            .execute(0, Arc::clone(&ctx))?
            .try_collect()
            .await?;
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].num_rows(), 3);
        assert!(producer.filter.is_complete());

        let current = producer.filter.current()?;
        let (_, bounds, bloom) = decompose_runtime_filter_expr(&current)
            .expect("expected (bounds AND BloomFilterPhysicalExpr)");
        assert_eq!(
            bounds,
            Some((ScalarValue::Int64(Some(7)), ScalarValue::Int64(Some(100))))
        );
        assert!(bloom.is_some());
        let probe = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(vec![7, 8, 42, 99, 100]))],
        )
        .unwrap();
        let out = current.evaluate(&probe)?.into_array(5)?;
        let mask = out.as_any().downcast_ref::<BooleanArray>().unwrap();
        assert!(mask.value(0));
        assert!(!mask.value(1));
        assert!(mask.value(2));
        assert!(!mask.value(3));
        assert!(mask.value(4));
        Ok(())
    }

    #[test]
    fn blocking_semi_join_pushes_bloom_filter_through_inner_join_with_projection()
    -> ExecutionResult<()> {
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::datasource::memory::MemorySourceConfig;
        use datafusion::physical_expr::Partitioning;
        use datafusion::physical_plan::joins::PartitionMode;
        use datafusion::physical_plan::repartition::RepartitionExec;

        // Star schema mirroring TPC-H q5:
        //   supplier(s_suppkey) ⋈ (orders(o_orderkey) ⋈ lineitem(l_orderkey, l_suppkey))
        let orders_schema = Arc::new(Schema::new(vec![Field::new(
            "o_orderkey",
            DataType::Int64,
            false,
        )]));
        let lineitem_schema = Arc::new(Schema::new(vec![
            Field::new("l_orderkey", DataType::Int64, false),
            Field::new("l_suppkey", DataType::Int64, false),
        ]));
        let supplier_schema = Arc::new(Schema::new(vec![Field::new(
            "s_suppkey",
            DataType::Int64,
            false,
        )]));

        let orders = Arc::new(RepartitionExec::try_new(
            MemorySourceConfig::try_new_exec(&[vec![]], Arc::clone(&orders_schema), None)?,
            Partitioning::Hash(vec![col("o_orderkey", &orders_schema)?], 2),
        )?) as Arc<dyn ExecutionPlan>;
        let lineitem = Arc::new(RepartitionExec::try_new(
            MemorySourceConfig::try_new_exec(&[vec![]], Arc::clone(&lineitem_schema), None)?,
            Partitioning::Hash(vec![col("l_orderkey", &lineitem_schema)?], 2),
        )?) as Arc<dyn ExecutionPlan>;
        // Inner join projects only [l_suppkey] (index 2 in [o_orderkey, l_orderkey, l_suppkey]).
        let inner_join = Arc::new(HashJoinExec::try_new(
            orders,
            lineitem,
            vec![(
                col("o_orderkey", &orders_schema)?,
                col("l_orderkey", &lineitem_schema)?,
            )],
            None,
            &JoinType::Inner,
            Some(vec![2]),
            PartitionMode::Partitioned,
            NullEquality::NullEqualsNothing,
            false,
        )?) as Arc<dyn ExecutionPlan>;
        let inner_schema = inner_join.schema();
        let repart_inner = Arc::new(RepartitionExec::try_new(
            inner_join,
            Partitioning::Hash(vec![col("l_suppkey", &inner_schema)?], 2),
        )?) as Arc<dyn ExecutionPlan>;
        let supplier = Arc::new(RepartitionExec::try_new(
            MemorySourceConfig::try_new_exec(&[vec![]], Arc::clone(&supplier_schema), None)?,
            Partitioning::Hash(vec![col("s_suppkey", &supplier_schema)?], 2),
        )?) as Arc<dyn ExecutionPlan>;
        let outer_join = Arc::new(HashJoinExec::try_new(
            supplier,
            repart_inner,
            vec![(
                col("s_suppkey", &supplier_schema)?,
                col("l_suppkey", &inner_schema)?,
            )],
            None,
            &JoinType::Inner,
            None,
            PartitionMode::Partitioned,
            NullEquality::NullEqualsNothing,
            false,
        )?) as Arc<dyn ExecutionPlan>;

        let mut graph = JobGraph::try_new(outer_join, blocking_storage_graph_options())?;
        let extra_deps = plan_blocking_semi_join_filters(&mut graph, 0);
        // Must plan BOTH orders -> lineitem (l_orderkey) AND supplier -> lineitem (l_suppkey).
        assert_eq!(
            extra_deps.len(),
            2,
            "expected 2 Bloom filter edges into lineitem scan, got {extra_deps:?}"
        );
        // Both edges must target the same lineitem probe scan stage.
        assert_eq!(extra_deps[0].1, extra_deps[1].1);
        assert_ne!(extra_deps[0].0, extra_deps[1].0);
        Ok(())
    }

    #[test]
    fn blocking_semi_join_skips_oversized_build_and_sizes_small_build_compactly()
    -> ExecutionResult<()> {
        use datafusion::common::{ColumnStatistics, Statistics, stats::Precision};
        use datafusion::datasource::memory::MemorySourceConfig;
        use datafusion::physical_expr::Partitioning;
        use datafusion::physical_plan::joins::PartitionMode;
        use datafusion::physical_plan::repartition::RepartitionExec;

        #[derive(Debug)]
        struct StatsMockExec {
            inner: Arc<dyn ExecutionPlan>,
            num_rows: usize,
        }
        impl datafusion::physical_plan::DisplayAs for StatsMockExec {
            fn fmt_as(
                &self,
                _t: datafusion::physical_plan::DisplayFormatType,
                f: &mut std::fmt::Formatter,
            ) -> std::fmt::Result {
                write!(f, "StatsMockExec(rows={})", self.num_rows)
            }
        }
        impl ExecutionPlan for StatsMockExec {
            fn name(&self) -> &str {
                "StatsMockExec"
            }
            fn properties(&self) -> &Arc<datafusion::physical_plan::PlanProperties> {
                self.inner.properties()
            }
            fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
                vec![&self.inner]
            }
            fn apply_expressions(
                &self,
                _f: &mut dyn FnMut(
                    &Arc<dyn PhysicalExpr>,
                )
                    -> datafusion::common::Result<TreeNodeRecursion>,
            ) -> datafusion::common::Result<TreeNodeRecursion> {
                Ok(TreeNodeRecursion::Continue)
            }
            fn with_new_children(
                self: Arc<Self>,
                children: Vec<Arc<dyn ExecutionPlan>>,
            ) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
                Ok(Arc::new(Self {
                    inner: Arc::clone(&children[0]),
                    num_rows: self.num_rows,
                }))
            }
            fn execute(
                &self,
                partition: usize,
                context: Arc<TaskContext>,
            ) -> datafusion::common::Result<datafusion::physical_plan::SendableRecordBatchStream>
            {
                self.inner.execute(partition, context)
            }
            fn partition_statistics(
                &self,
                _partition: Option<usize>,
            ) -> datafusion::common::Result<Arc<Statistics>> {
                Ok(Arc::new(Statistics {
                    num_rows: Precision::Inexact(self.num_rows),
                    total_byte_size: Precision::Absent,
                    column_statistics: vec![ColumnStatistics::new_unknown()],
                }))
            }
        }

        let schema = test_schema();
        // Case 1: Oversized build (100M rows > MAX_BLOOM_BUILD_ROWS) must be skipped.
        let huge_build = Arc::new(RepartitionExec::try_new(
            Arc::new(StatsMockExec {
                inner: MemorySourceConfig::try_new_exec(&[vec![]], Arc::clone(&schema), None)?,
                num_rows: MAX_BLOOM_BUILD_ROWS + 40_000_000,
            }),
            Partitioning::Hash(vec![col("id", &schema)?], 2),
        )?) as Arc<dyn ExecutionPlan>;
        let probe = Arc::new(RepartitionExec::try_new(
            MemorySourceConfig::try_new_exec(&[vec![]], Arc::clone(&schema), None)?,
            Partitioning::Hash(vec![col("id", &schema)?], 2),
        )?) as Arc<dyn ExecutionPlan>;
        let join_huge = Arc::new(HashJoinExec::try_new(
            huge_build,
            probe,
            vec![(col("id", &schema)?, col("id", &schema)?)],
            None,
            &JoinType::Inner,
            None,
            PartitionMode::Partitioned,
            NullEquality::NullEqualsNothing,
            false,
        )?) as Arc<dyn ExecutionPlan>;
        let mut graph_huge = JobGraph::try_new(join_huge, blocking_storage_graph_options())?;
        assert!(
            plan_blocking_semi_join_filters(&mut graph_huge, 0).is_empty(),
            "oversized build must be skipped at planning time"
        );

        // Case 2: Small build (100k rows) is planned with a compact L3-friendly block count.
        let small_build = Arc::new(RepartitionExec::try_new(
            Arc::new(StatsMockExec {
                inner: MemorySourceConfig::try_new_exec(&[vec![]], Arc::clone(&schema), None)?,
                num_rows: 100_000,
            }),
            Partitioning::Hash(vec![col("id", &schema)?], 2),
        )?) as Arc<dyn ExecutionPlan>;
        let probe2 = Arc::new(RepartitionExec::try_new(
            MemorySourceConfig::try_new_exec(&[vec![]], Arc::clone(&schema), None)?,
            Partitioning::Hash(vec![col("id", &schema)?], 2),
        )?) as Arc<dyn ExecutionPlan>;
        let join_small = Arc::new(HashJoinExec::try_new(
            small_build,
            probe2,
            vec![(col("id", &schema)?, col("id", &schema)?)],
            None,
            &JoinType::Inner,
            None,
            PartitionMode::Partitioned,
            NullEquality::NullEqualsNothing,
            false,
        )?) as Arc<dyn ExecutionPlan>;
        let mut graph_small = JobGraph::try_new(join_small, blocking_storage_graph_options())?;
        let deps = plan_blocking_semi_join_filters(&mut graph_small, 0);
        assert_eq!(deps.len(), 1);
        let collect = graph_small.stages()[deps[0].0]
            .plan
            .downcast_ref::<RuntimeFilterCollectExec>()
            .expect("build stage must have RuntimeFilterCollectExec");
        assert_eq!(
            collect.specs()[0].num_blocks,
            SplitBlockBloomFilter::num_blocks_for_rows(Some(100_000))
        );
        assert!(collect.specs()[0].num_blocks <= 4096);
        Ok(())
    }

    #[test]
    fn blocking_semi_join_skips_probe_with_fetch_limit() -> ExecutionResult<()> {
        use datafusion::datasource::memory::MemorySourceConfig;
        use datafusion::physical_expr::{LexOrdering, Partitioning, PhysicalSortExpr};
        use datafusion::physical_plan::joins::PartitionMode;
        use datafusion::physical_plan::repartition::RepartitionExec;

        let schema = test_schema();
        let build = Arc::new(RepartitionExec::try_new(
            MemorySourceConfig::try_new_exec(&[vec![]], Arc::clone(&schema), None)?,
            Partitioning::Hash(vec![col("id", &schema)?], 2),
        )?) as Arc<dyn ExecutionPlan>;
        let probe_topk = Arc::new(
            SortExec::new(
                LexOrdering::new(vec![PhysicalSortExpr::new_default(col("id", &schema)?)]).unwrap(),
                MemorySourceConfig::try_new_exec(&[vec![]], Arc::clone(&schema), None)?,
            )
            .with_fetch(Some(10)),
        ) as Arc<dyn ExecutionPlan>;
        let probe = Arc::new(RepartitionExec::try_new(
            probe_topk,
            Partitioning::Hash(vec![col("id", &schema)?], 2),
        )?) as Arc<dyn ExecutionPlan>;
        let join = Arc::new(HashJoinExec::try_new(
            build,
            probe,
            vec![(col("id", &schema)?, col("id", &schema)?)],
            None,
            &JoinType::Inner,
            None,
            PartitionMode::Partitioned,
            NullEquality::NullEqualsNothing,
            false,
        )?) as Arc<dyn ExecutionPlan>;
        let mut graph = JobGraph::try_new(join, blocking_storage_graph_options())?;
        let probe_topk_stage = graph
            .stages()
            .iter()
            .position(|s| {
                let mut has_fetch_sort = false;
                let _ = s.plan.apply(|n| {
                    if n.downcast_ref::<SortExec>()
                        .is_some_and(|sort| sort.fetch().is_some())
                    {
                        has_fetch_sort = true;
                    }
                    Ok(TreeNodeRecursion::Continue)
                });
                has_fetch_sort
            })
            .ok_or_else(|| ExecutionError::InternalError("missing probe topk stage".into()))?;
        // Collect probe_topk_stage and all its upstream ancestors to verify nothing on the
        // TopK probe path receives a Bloom filter.
        let mut topk_and_ancestors: HashSet<usize> = HashSet::from([probe_topk_stage]);
        let mut stack = vec![probe_topk_stage];
        while let Some(s) = stack.pop() {
            for input in &graph.stages()[s].inputs {
                if topk_and_ancestors.insert(input.stage) {
                    stack.push(input.stage);
                }
            }
        }
        let edges = plan_blocking_semi_join_filters(&mut graph, 0);
        assert!(
            edges
                .iter()
                .all(|(_, target)| !topk_and_ancestors.contains(target)),
            "must NOT push filter underneath SortExec(fetch=Some(10)) or its ancestors: {edges:?}"
        );
        Ok(())
    }

    #[test]
    fn coordinator_handles_mixed_bloom_and_empty_false_and_saturation() -> ExecutionResult<()> {
        use datafusion::arrow::array::{BooleanArray, Int64Array};
        use datafusion::arrow::record_batch::RecordBatch;

        let ctx = TaskContext::default();
        let codec = RemoteExecutionCodec;
        let schema = test_schema();
        let key_expr = col("id", &schema)?;

        // Case 1: Partition 0 has Bloom(10, 20), Partition 1 is empty (lit(false)).
        let job_id = JobId::from(201);
        let filter_id = 888;
        let mut coordinator = DynamicFilterCoordinator::new(0);
        coordinator.register_filter(job_id, filter_id, Some(0), 2, HashSet::from([1]));
        let mut bf0 = SplitBlockBloomFilter::new(128);
        bf0.insert_array(&Int64Array::from(vec![10, 20]))?;
        let p0 = encode_dynamic_filter_update(
            &codec,
            &(Arc::new(BloomFilterPhysicalExpr::new(
                Arc::clone(&key_expr),
                Arc::new(bf0),
            )) as Arc<dyn PhysicalExpr>),
            &schema,
            true,
        )?;
        let p1 = encode_dynamic_filter_update(&codec, &lit(false), &schema, true)?;
        coordinator.report_update(job_id, 0, 0, 0, filter_id, p0, &ctx, &codec)?;
        coordinator.report_update(job_id, 0, 1, 0, filter_id, p1, &ctx, &codec)?;
        let replays = coordinator.register_consumer_target(
            job_id,
            1,
            DynamicFilterTarget::Worker(WorkerId::from(1)),
        );
        assert_eq!(replays.len(), 1);
        let (expr, _) = decode_dynamic_filter_update(&ctx, &codec, &replays[0].1)?.unwrap();
        let probe = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(vec![10, 99]))],
        )
        .unwrap();
        let arr = expr.evaluate(&probe)?.into_array(2)?;
        let mask = arr.as_any().downcast_ref::<BooleanArray>().unwrap();
        assert!(mask.value(0));
        assert!(!mask.value(1));

        // Case 2: Saturated Bloom filter (>85% fill) short-circuits to noop_complete().
        let job_id2 = JobId::from(202);
        let filter_id2 = 889;
        coordinator.register_filter(job_id2, filter_id2, Some(0), 2, HashSet::from([1]));
        let mut sat_bf = SplitBlockBloomFilter::new(64);
        let many: Vec<i64> = (0..10_000).collect();
        sat_bf.insert_array(&Int64Array::from(many))?;
        assert!(sat_bf.fill_ratio() > MAX_BLOOM_FILL_RATIO);
        let p_sat = encode_dynamic_filter_update(
            &codec,
            &(Arc::new(BloomFilterPhysicalExpr::new(
                Arc::clone(&key_expr),
                Arc::new(sat_bf),
            )) as Arc<dyn PhysicalExpr>),
            &schema,
            true,
        )?;
        coordinator.report_update(job_id2, 0, 0, 0, filter_id2, p_sat, &ctx, &codec)?;
        let replays2 = coordinator.register_consumer_target(
            job_id2,
            1,
            DynamicFilterTarget::Worker(WorkerId::from(2)),
        );
        assert_eq!(replays2.len(), 1);
        assert!(replays2[0].1.expr.is_none());
        assert!(replays2[0].1.is_complete);
        Ok(())
    }

    #[test]
    fn resolve_producer_filter_schema_pads_unprojected_column_index() -> ExecutionResult<()> {
        use datafusion::datasource::memory::MemorySourceConfig;
        use datafusion::physical_plan::joins::PartitionMode;

        // Projected right schema has 2 columns: ["s_suppkey"@0, "s_nationkey"@1],
        // while the pushed-down DynamicFilter references unprojected "s_nationkey"@3.
        let left_schema = Arc::new(Schema::new(vec![Field::new(
            "n_nationkey",
            DataType::Int64,
            false,
        )]));
        let projected_right_schema = Arc::new(Schema::new(vec![
            Field::new("s_suppkey", DataType::Int64, false),
            Field::new("s_nationkey", DataType::Int64, false),
        ]));
        let left = MemorySourceConfig::try_new_exec(&[vec![]], Arc::clone(&left_schema), None)?;
        let right =
            MemorySourceConfig::try_new_exec(&[vec![]], Arc::clone(&projected_right_schema), None)?;
        let join: Arc<dyn ExecutionPlan> = Arc::new(HashJoinExec::try_new(
            left,
            right,
            vec![(
                col("n_nationkey", &left_schema)?,
                col("s_nationkey", &projected_right_schema)?,
            )],
            None,
            &JoinType::Inner,
            None,
            PartitionMode::Partitioned,
            NullEquality::NullEqualsNothing,
            false,
        )?);

        let unprojected_col: Arc<dyn PhysicalExpr> = Arc::new(Column::new("s_nationkey", 3));
        let pred: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            Arc::clone(&unprojected_col),
            Operator::Eq,
            lit(42i64),
        ));
        let df = Arc::new(DynamicFilterPhysicalExpr::new(
            vec![Arc::clone(&unprojected_col)],
            lit(true),
        ));
        let ctx = TaskContext::default();

        // Reproduce the original failure: old `producer_filter_schema(&join)` only has 2 columns,
        // so type-checking / simplifying the decoded predicate referencing `s_nationkey@3` against
        // `old_schema` fails with an out-of-bounds column index error.
        let old_schema = producer_filter_schema(&join);
        let old_payload =
            encode_dynamic_filter_update(&RemoteExecutionCodec, &pred, &old_schema, true)?;
        let (old_decoded_expr, old_decoded_schema) =
            decode_dynamic_filter_update(&ctx, &RemoteExecutionCodec, &old_payload)?
                .expect("old payload decodes with old schema");
        assert!(
            old_decoded_expr.data_type(&old_decoded_schema).is_err(),
            "old producer_filter_schema must fail data_type validation for unprojected column index 3"
        );

        let resolved = resolve_producer_filter_schema(&join, &df);
        assert_eq!(resolved.fields().len(), 4);
        assert_eq!(resolved.field(3).name(), "s_nationkey");
        assert_eq!(resolved.field(3).data_type(), &DataType::Int64);

        // Encoding & decoding with the resolved schema succeeds and preserves `s_nationkey@3 = 42`.
        let payload = encode_dynamic_filter_update(&RemoteExecutionCodec, &pred, &resolved, true)?;
        let (decoded_expr, decoded_schema) =
            decode_dynamic_filter_update(&ctx, &RemoteExecutionCodec, &payload)?
                .expect("decoded predicate must be Some");
        assert_eq!(decoded_schema.fields().len(), 4);
        assert_eq!(decoded_expr.to_string(), pred.to_string());
        assert_eq!(decoded_expr.data_type(&decoded_schema)?, DataType::Boolean);
        Ok(())
    }

    #[test]
    fn resolve_producer_filter_schema_parquet_projected_unprojected_and_partition()
    -> ExecutionResult<()> {
        use datafusion::datasource::listing::PartitionedFile;
        use datafusion::datasource::memory::MemorySourceConfig;
        use datafusion::datasource::object_store::ObjectStoreUrl;
        use datafusion::datasource::physical_plan::{FileGroup, FileScanConfigBuilder};
        use datafusion::datasource::table_schema::TableSchema;
        use datafusion::physical_plan::joins::PartitionMode;

        // File schema has 4 columns + 1 Hive partition column `p_region` at index 4.
        // Projection selects only [0: s_suppkey, 3: s_nationkey], so `join.right().schema()`
        // is [s_suppkey@0, s_nationkey@1].
        let file_schema = Arc::new(Schema::new(vec![
            Field::new("s_suppkey", DataType::Int64, false),
            Field::new("s_name", DataType::Utf8, false),
            Field::new("s_address", DataType::Utf8, false),
            Field::new("s_nationkey", DataType::Int64, false),
        ]));
        let partition_col = Arc::new(Field::new("p_region", DataType::Utf8, false));
        let table_schema = TableSchema::builder(Arc::clone(&file_schema))
            .with_table_partition_cols(vec![partition_col])
            .build();
        let left_schema = Arc::new(Schema::new(vec![Field::new(
            "n_nationkey",
            DataType::Int64,
            false,
        )]));

        let build_join_with_parquet_filter =
            |df: &Arc<DynamicFilterPhysicalExpr>| -> ExecutionResult<Arc<dyn ExecutionPlan>> {
                let parquet = ParquetSource::new(table_schema.clone())
                    .with_predicate(Arc::clone(df) as Arc<dyn PhysicalExpr>);
                let config = FileScanConfigBuilder::new(
                    ObjectStoreUrl::local_filesystem(),
                    Arc::new(parquet),
                )
                .with_file_group(FileGroup::new(vec![PartitionedFile::new(
                    "supplier.parquet",
                    1024,
                )]))
                .with_projection_indices(Some(vec![0, 3]))?
                .build();
                let right: Arc<dyn ExecutionPlan> = DataSourceExec::from_data_source(config);
                let left =
                    MemorySourceConfig::try_new_exec(&[vec![]], Arc::clone(&left_schema), None)?;
                let right_schema = right.schema();
                let join = HashJoinExec::try_new(
                    left,
                    right,
                    vec![(
                        col("n_nationkey", &left_schema)?,
                        col("s_nationkey", &right_schema)?,
                    )],
                    None,
                    &JoinType::Inner,
                    None,
                    PartitionMode::Partitioned,
                    NullEquality::NullEqualsNothing,
                    false,
                )?;
                Ok(Arc::new(join))
            };

        // Case A: Projected coordinates (`s_nationkey@1`). `base` MUST win over `table_schema`
        // (in `table_schema`, index 1 is `s_name: Utf8`, not `s_nationkey: Int64`).
        let df_projected = Arc::new(DynamicFilterPhysicalExpr::new(
            vec![Arc::new(Column::new("s_nationkey", 1))],
            lit(true),
        ));
        let join_a = build_join_with_parquet_filter(&df_projected)?;
        let resolved_a = resolve_producer_filter_schema(&join_a, &df_projected);
        assert_eq!(resolved_a.fields().len(), 2);
        assert_eq!(resolved_a.field(1).name(), "s_nationkey");
        assert_eq!(resolved_a.field(1).data_type(), &DataType::Int64);

        // Case B: Unprojected file column (`s_nationkey@3`). `table_schema` must be selected.
        let df_unprojected = Arc::new(DynamicFilterPhysicalExpr::new(
            vec![Arc::new(Column::new("s_nationkey", 3))],
            lit(true),
        ));
        let join_b = build_join_with_parquet_filter(&df_unprojected)?;
        let resolved_b = resolve_producer_filter_schema(&join_b, &df_unprojected);
        assert_eq!(resolved_b.fields().len(), 5);
        assert_eq!(resolved_b.field(3).name(), "s_nationkey");
        assert_eq!(resolved_b.field(3).data_type(), &DataType::Int64);

        // Case C: Hive partition column (`p_region@4`, beyond `file_schema().len() == 4`).
        let df_partition = Arc::new(DynamicFilterPhysicalExpr::new(
            vec![Arc::new(Column::new("p_region", 4))],
            lit(true),
        ));
        let join_c = build_join_with_parquet_filter(&df_partition)?;
        let resolved_c = resolve_producer_filter_schema(&join_c, &df_partition);
        assert_eq!(resolved_c.fields().len(), 5);
        assert_eq!(resolved_c.field(4).name(), "p_region");
        assert_eq!(resolved_c.field(4).data_type(), &DataType::Utf8);

        Ok(())
    }

    #[test]
    fn blocking_semi_join_skips_oversized_build_scan_bytes() -> ExecutionResult<()> {
        use datafusion::datasource::listing::PartitionedFile;
        use datafusion::datasource::object_store::ObjectStoreUrl;
        use datafusion::datasource::physical_plan::{FileGroup, FileScanConfigBuilder};
        use datafusion::datasource::table_schema::TableSchema;
        use datafusion::physical_expr::Partitioning;
        use datafusion::physical_plan::joins::PartitionMode;

        let schema = test_schema();
        let make_parquet_scan = |file_size: u64| -> Arc<dyn ExecutionPlan> {
            let parquet = ParquetSource::new(TableSchema::from(Arc::clone(&schema)));
            let config =
                FileScanConfigBuilder::new(ObjectStoreUrl::local_filesystem(), Arc::new(parquet))
                    .with_file_group(FileGroup::new(vec![PartitionedFile::new(
                        "build.parquet",
                        file_size,
                    )]))
                    .build();
            DataSourceExec::from_data_source(config)
        };

        // Probe must be larger than build so the `build_bytes > probe_bytes` guard doesn't trigger.
        let probe_size = MAX_BLOOM_BUILD_SCAN_BYTES * 2;

        // Case 1: `build_scan_bytes > MAX_BLOOM_BUILD_SCAN_BYTES` (with no row stats) -> skipped.
        let huge_build = Arc::new(RepartitionExec::try_new(
            make_parquet_scan(MAX_BLOOM_BUILD_SCAN_BYTES + 1),
            Partitioning::Hash(vec![col("id", &schema)?], 2),
        )?) as Arc<dyn ExecutionPlan>;
        let probe1 = Arc::new(RepartitionExec::try_new(
            make_parquet_scan(probe_size),
            Partitioning::Hash(vec![col("id", &schema)?], 2),
        )?) as Arc<dyn ExecutionPlan>;
        let join_huge = Arc::new(HashJoinExec::try_new(
            huge_build,
            probe1,
            vec![(col("id", &schema)?, col("id", &schema)?)],
            None,
            &JoinType::Inner,
            None,
            PartitionMode::Partitioned,
            NullEquality::NullEqualsNothing,
            false,
        )?) as Arc<dyn ExecutionPlan>;
        let mut graph_huge = JobGraph::try_new(join_huge, blocking_storage_graph_options())?;
        assert!(
            plan_blocking_semi_join_filters(&mut graph_huge, 0).is_empty(),
            "build_scan_bytes above MAX_BLOOM_BUILD_SCAN_BYTES must be skipped"
        );

        // Case 2: `build_scan_bytes == MAX_BLOOM_BUILD_SCAN_BYTES` (at threshold, filtered) -> still planned.
        let ok_build_filtered = Arc::new(FilterExec::try_new(
            Arc::new(BinaryExpr::new(
                col("id", &schema)?,
                Operator::Gt,
                lit(0i64),
            )),
            make_parquet_scan(MAX_BLOOM_BUILD_SCAN_BYTES),
        )?) as Arc<dyn ExecutionPlan>;
        let ok_build = Arc::new(RepartitionExec::try_new(
            ok_build_filtered,
            Partitioning::Hash(vec![col("id", &schema)?], 2),
        )?) as Arc<dyn ExecutionPlan>;
        let probe2 = Arc::new(RepartitionExec::try_new(
            make_parquet_scan(probe_size),
            Partitioning::Hash(vec![col("id", &schema)?], 2),
        )?) as Arc<dyn ExecutionPlan>;
        let join_ok = Arc::new(HashJoinExec::try_new(
            ok_build,
            probe2,
            vec![(col("id", &schema)?, col("id", &schema)?)],
            None,
            &JoinType::Inner,
            None,
            PartitionMode::Partitioned,
            NullEquality::NullEqualsNothing,
            false,
        )?) as Arc<dyn ExecutionPlan>;
        let mut graph_ok = JobGraph::try_new(join_ok, blocking_storage_graph_options())?;
        assert_eq!(
            plan_blocking_semi_join_filters(&mut graph_ok, 0).len(),
            1,
            "build_scan_bytes at MAX_BLOOM_BUILD_SCAN_BYTES must still be planned"
        );
        Ok(())
    }

    #[test]
    fn stage_file_scan_bytes_uses_byte_range_not_full_file_size() -> ExecutionResult<()> {
        use datafusion::datasource::listing::PartitionedFile;
        use datafusion::datasource::object_store::ObjectStoreUrl;
        use datafusion::datasource::physical_plan::{FileGroup, FileScanConfigBuilder};
        use datafusion::datasource::table_schema::TableSchema;

        let schema = test_schema();
        let parquet = ParquetSource::new(TableSchema::from(Arc::clone(&schema)));
        // A single 1 GiB file split into 4 byte-range slices of 256 MiB each must report
        // 1 GiB total, NOT 4 GiB.
        let full_size: u64 = 1024 * 1024 * 1024;
        let slice_size: i64 = 256 * 1024 * 1024;
        let slices: Vec<PartitionedFile> = (0..4)
            .map(|i| {
                PartitionedFile::new_with_range(
                    "part.parquet".to_string(),
                    full_size,
                    i * slice_size,
                    (i + 1) * slice_size,
                )
            })
            .collect();
        let config =
            FileScanConfigBuilder::new(ObjectStoreUrl::local_filesystem(), Arc::new(parquet))
                .with_file_group(FileGroup::new(slices))
                .build();
        let scan: Arc<dyn ExecutionPlan> = DataSourceExec::from_data_source(config);
        assert_eq!(stage_file_scan_bytes(&scan), Some(full_size));
        Ok(())
    }

    #[test]
    fn blocking_semi_join_propagates_bloom_filter_transitively_to_sibling_join_table()
    -> ExecutionResult<()> {
        use datafusion::datasource::listing::PartitionedFile;
        use datafusion::datasource::object_store::ObjectStoreUrl;
        use datafusion::datasource::physical_plan::{FileGroup, FileScanConfigBuilder};
        use datafusion::datasource::table_schema::TableSchema;
        use datafusion::physical_expr::Partitioning;
        use datafusion::physical_plan::joins::PartitionMode;

        // Simulates TPC-H Q9: partsupp(40 GiB) ⋈ (part(1 GiB) ⋈ lineitem(100 GiB))
        // on ps_partkey = l_partkey where p_partkey = l_partkey.
        // `part`'s blocking stage must emit Bloom filters to BOTH `lineitem` AND `partsupp`,
        // without adding a redundant serialized edge from `part ⋈ lineitem` -> `partsupp`.
        let make_scan = |col_name: &str, bytes: u64| -> (SchemaRef, Arc<dyn ExecutionPlan>) {
            let schema = Arc::new(Schema::new(vec![Field::new(
                col_name,
                DataType::Int64,
                false,
            )]));
            let parquet = ParquetSource::new(TableSchema::from(Arc::clone(&schema)));
            let file = PartitionedFile::new(format!("{col_name}.parquet"), bytes);
            let config =
                FileScanConfigBuilder::new(ObjectStoreUrl::local_filesystem(), Arc::new(parquet))
                    .with_file_group(FileGroup::new(vec![file]))
                    .build();
            (schema, DataSourceExec::from_data_source(config))
        };

        let gib = 1024_u64 * 1024 * 1024;
        let (part_schema, part_scan) = make_scan("p_partkey", gib);
        let (li_schema, li_scan) = make_scan("l_partkey", 100 * gib);
        let (ps_schema, ps_scan) = make_scan("ps_partkey", 40 * gib);

        let part_filtered = Arc::new(FilterExec::try_new(
            Arc::new(BinaryExpr::new(
                col("p_partkey", &part_schema)?,
                Operator::Gt,
                lit(0i64),
            )),
            part_scan,
        )?) as Arc<dyn ExecutionPlan>;
        let part_rep = Arc::new(RepartitionExec::try_new(
            part_filtered,
            Partitioning::Hash(vec![col("p_partkey", &part_schema)?], 2),
        )?) as Arc<dyn ExecutionPlan>;
        let li_rep = Arc::new(RepartitionExec::try_new(
            li_scan,
            Partitioning::Hash(vec![col("l_partkey", &li_schema)?], 2),
        )?) as Arc<dyn ExecutionPlan>;
        // Inner join `part ⋈ lineitem`, projecting only `l_partkey` (index 1).
        let part_li = Arc::new(HashJoinExec::try_new(
            part_rep,
            li_rep,
            vec![(
                col("p_partkey", &part_schema)?,
                col("l_partkey", &li_schema)?,
            )],
            None,
            &JoinType::Inner,
            Some(vec![1]),
            PartitionMode::Partitioned,
            NullEquality::NullEqualsNothing,
            false,
        )?) as Arc<dyn ExecutionPlan>;
        let part_li_schema = part_li.schema();
        let part_li_rep = Arc::new(RepartitionExec::try_new(
            part_li,
            Partitioning::Hash(vec![col("l_partkey", &part_li_schema)?], 2),
        )?) as Arc<dyn ExecutionPlan>;

        let ps_rep = Arc::new(RepartitionExec::try_new(
            ps_scan,
            Partitioning::Hash(vec![col("ps_partkey", &ps_schema)?], 2),
        )?) as Arc<dyn ExecutionPlan>;

        // Outer join: `partsupp` (left, 40 GiB) ⋈ `(part ⋈ lineitem)` (right).
        let top_join = Arc::new(HashJoinExec::try_new(
            ps_rep,
            part_li_rep,
            vec![(
                col("ps_partkey", &ps_schema)?,
                col("l_partkey", &part_li_schema)?,
            )],
            None,
            &JoinType::Inner,
            None,
            PartitionMode::Partitioned,
            NullEquality::NullEqualsNothing,
            false,
        )?) as Arc<dyn ExecutionPlan>;

        let mut graph = JobGraph::try_new(top_join, blocking_storage_graph_options())?;
        let extra_edges = plan_blocking_semi_join_filters(&mut graph, 0);

        // Identify the `part` blocking merge stage, `lineitem` scan stage, and `partsupp` scan stage.
        let find_scan_stage = |col_name: &str| {
            graph
                .stages()
                .iter()
                .position(|s| {
                    stage_file_scan_bytes(&s.plan).is_some()
                        && s.plan.schema().index_of(col_name).is_ok()
                })
                .ok_or_else(|| ExecutionError::InternalError(format!("missing scan {col_name}")))
        };
        let li_stage = find_scan_stage("l_partkey")?;
        let ps_stage = find_scan_stage("ps_partkey")?;
        let part_scan_stage = find_scan_stage("p_partkey")?;
        let part_blocking_stage = graph
            .stages()
            .iter()
            .position(|s| s.inputs.iter().any(|i| i.stage == part_scan_stage))
            .ok_or_else(|| ExecutionError::InternalError("missing part blocking stage".into()))?;

        assert!(
            extra_edges.contains(&(part_blocking_stage, li_stage)),
            "expected direct Bloom edge part({part_blocking_stage}) -> lineitem({li_stage}), got {extra_edges:?}"
        );
        assert!(
            extra_edges.contains(&(part_blocking_stage, ps_stage)),
            "expected transitive Bloom edge part({part_blocking_stage}) -> partsupp({ps_stage}), got {extra_edges:?}"
        );
        assert_eq!(
            extra_edges.len(),
            2,
            "must NOT add redundant serialized edge from intermediate join stage -> partsupp: {extra_edges:?}"
        );
        Ok(())
    }

    #[test]
    fn blocking_semi_join_pushes_bloom_filter_through_group_by_aggregate_and_skips_grouping_sets()
    -> ExecutionResult<()> {
        use datafusion::datasource::listing::PartitionedFile;
        use datafusion::datasource::object_store::ObjectStoreUrl;
        use datafusion::datasource::physical_plan::{FileGroup, FileScanConfigBuilder};
        use datafusion::datasource::table_schema::TableSchema;
        use datafusion::physical_expr::Partitioning;
        use datafusion::physical_plan::aggregates::{AggregateMode, PhysicalGroupBy};
        use datafusion::physical_plan::joins::PartitionMode;

        // Simulates TPC-H Q17:
        //   RightSemiJoin(
        //     left:  AggregateExec(FinalPartitioned, gby=[l_partkey])
        //              <- Repartition(Hash) <- AggregateExec(Partial, gby=[l_partkey]) <- lineitem(100 GiB)
        //     right: InnerJoin(part(1 GiB), lineitem(100 GiB))
        //   )
        // `part`'s Bloom filter must push through BOTH `AggregateExec` layers onto `lineitem` Scan #2!
        let make_scan = |col_name: &str, bytes: u64| -> (SchemaRef, Arc<dyn ExecutionPlan>) {
            let schema = Arc::new(Schema::new(vec![Field::new(
                col_name,
                DataType::Int64,
                false,
            )]));
            let parquet = ParquetSource::new(TableSchema::from(Arc::clone(&schema)));
            let file = PartitionedFile::new(format!("{col_name}.parquet"), bytes);
            let config =
                FileScanConfigBuilder::new(ObjectStoreUrl::local_filesystem(), Arc::new(parquet))
                    .with_file_group(FileGroup::new(vec![file]))
                    .build();
            (schema, DataSourceExec::from_data_source(config))
        };

        let gib = 1024_u64 * 1024 * 1024;
        let (part_schema, part_scan) = make_scan("p_partkey", gib);
        let (li1_schema, li1_scan) = make_scan("l1_partkey", 100 * gib);
        let (li2_schema, li2_scan) = make_scan("l2_partkey", 100 * gib);

        let part_filtered = Arc::new(FilterExec::try_new(
            Arc::new(BinaryExpr::new(
                col("p_partkey", &part_schema)?,
                Operator::Gt,
                lit(0i64),
            )),
            part_scan,
        )?) as Arc<dyn ExecutionPlan>;
        let part_rep = Arc::new(RepartitionExec::try_new(
            part_filtered,
            Partitioning::Hash(vec![col("p_partkey", &part_schema)?], 2),
        )?) as Arc<dyn ExecutionPlan>;
        let li1_rep = Arc::new(RepartitionExec::try_new(
            li1_scan,
            Partitioning::Hash(vec![col("l1_partkey", &li1_schema)?], 2),
        )?) as Arc<dyn ExecutionPlan>;
        let part_li1 = Arc::new(HashJoinExec::try_new(
            part_rep,
            li1_rep,
            vec![(
                col("p_partkey", &part_schema)?,
                col("l1_partkey", &li1_schema)?,
            )],
            None,
            &JoinType::Inner,
            None,
            PartitionMode::Partitioned,
            NullEquality::NullEqualsNothing,
            false,
        )?) as Arc<dyn ExecutionPlan>;

        let partial_agg = Arc::new(AggregateExec::try_new(
            AggregateMode::Partial,
            PhysicalGroupBy::new_single(vec![(
                col("l2_partkey", &li2_schema)?,
                "l2_partkey".to_string(),
            )]),
            vec![],
            vec![],
            li2_scan,
            Arc::clone(&li2_schema),
        )?) as Arc<dyn ExecutionPlan>;
        let agg_schema = partial_agg.schema();
        let agg_rep = Arc::new(RepartitionExec::try_new(
            partial_agg,
            Partitioning::Hash(vec![col("l2_partkey", &agg_schema)?], 2),
        )?) as Arc<dyn ExecutionPlan>;
        let final_agg = Arc::new(AggregateExec::try_new(
            AggregateMode::FinalPartitioned,
            PhysicalGroupBy::new_single(vec![(
                col("l2_partkey", &agg_schema)?,
                "l2_partkey".to_string(),
            )]),
            vec![],
            vec![],
            agg_rep,
            Arc::clone(&agg_schema),
        )?) as Arc<dyn ExecutionPlan>;

        let top_join = Arc::new(HashJoinExec::try_new(
            final_agg,
            part_li1,
            vec![(
                col("l2_partkey", &agg_schema)?,
                col("p_partkey", &part_schema)?,
            )],
            None,
            &JoinType::RightSemi,
            None,
            PartitionMode::Partitioned,
            NullEquality::NullEqualsNothing,
            false,
        )?) as Arc<dyn ExecutionPlan>;

        let mut graph = JobGraph::try_new(top_join, blocking_storage_graph_options())?;
        let extra_edges = plan_blocking_semi_join_filters(&mut graph, 0);

        let find_scan_stage = |col_name: &str| {
            graph
                .stages()
                .iter()
                .position(|s| {
                    stage_file_scan_bytes(&s.plan).is_some()
                        && s.plan.schema().index_of(col_name).is_ok()
                })
                .ok_or_else(|| ExecutionError::InternalError(format!("missing scan {col_name}")))
        };
        let li1_stage = find_scan_stage("l1_partkey")?;
        let li2_stage = find_scan_stage("l2_partkey")?;
        let part_scan_stage = find_scan_stage("p_partkey")?;
        let part_blocking_stage = graph
            .stages()
            .iter()
            .position(|s| s.inputs.iter().any(|i| i.stage == part_scan_stage))
            .ok_or_else(|| ExecutionError::InternalError("missing part blocking stage".into()))?;

        assert!(
            extra_edges.contains(&(part_blocking_stage, li1_stage)),
            "expected Bloom edge part -> lineitem1: {extra_edges:?}"
        );
        assert!(
            extra_edges.contains(&(part_blocking_stage, li2_stage)),
            "expected Bloom edge part -> aggregated lineitem2: {extra_edges:?}"
        );

        // Assert no reverse edge from li2 back to part or li1 (acyclic).
        assert!(
            extra_edges
                .iter()
                .all(|(_, target)| *target != part_scan_stage && *target != part_blocking_stage),
            "must NOT add reverse Bloom edge into part: {extra_edges:?}"
        );

        // Negative check 1: `map_simple_aggregate_group_key` MUST return None for GROUPING SETS
        // (e.g. ROLLUP with a NULL-padded subtotal group).
        let (gs_schema, gs_scan) = make_scan("k", gib);
        let gs_agg = AggregateExec::try_new(
            AggregateMode::Partial,
            PhysicalGroupBy::new(
                vec![(col("k", &gs_schema)?, "k".to_string())],
                vec![(lit(ScalarValue::Int64(None)), "k".to_string())],
                vec![vec![false], vec![true]],
                true,
            ),
            vec![],
            vec![],
            gs_scan,
            Arc::clone(&gs_schema),
        )?;
        assert!(
            map_simple_aggregate_group_key(&gs_agg, 0).is_none(),
            "must NOT push Bloom filter through GROUPING SETS / ROLLUP aggregate"
        );

        // Negative check 2: limited aggregate (`limit_options = Some(...)`) MUST return None.
        let (lim_schema, lim_scan) = make_scan("k", gib);
        #[expect(deprecated)]
        let lim_agg = AggregateExec::try_new(
            AggregateMode::Partial,
            PhysicalGroupBy::new_single(vec![(col("k", &lim_schema)?, "k".to_string())]),
            vec![],
            vec![],
            lim_scan,
            Arc::clone(&lim_schema),
        )?
        .with_limit_options(Some(
            datafusion::physical_plan::aggregates::LimitOptions::new(10),
        ));
        assert!(
            map_simple_aggregate_group_key(&lim_agg, 0).is_none(),
            "must NOT push Bloom filter through limited AggregateExec"
        );
        Ok(())
    }

    #[test]
    fn blocking_semi_join_pushes_bloom_filter_through_left_semi_join_for_q21() -> ExecutionResult<()>
    {
        use datafusion::datasource::listing::PartitionedFile;
        use datafusion::datasource::object_store::ObjectStoreUrl;
        use datafusion::datasource::physical_plan::{FileGroup, FileScanConfigBuilder};
        use datafusion::datasource::table_schema::TableSchema;
        use datafusion::physical_expr::Partitioning;
        use datafusion::physical_plan::joins::PartitionMode;

        // Simulates TPC-H Q21: InnerJoin(supplier(1 GiB), LeftSemiJoin(l1(100 GiB), l2(100 GiB)))
        // on s_suppkey = l1.l_suppkey. `supplier`'s Bloom filter must push through `LeftSemiJoin`
        // directly onto `l1`!
        let make_scan = |cols: &[&str], bytes: u64| -> (SchemaRef, Arc<dyn ExecutionPlan>) {
            let fields: Vec<Field> = cols
                .iter()
                .map(|c| Field::new(*c, DataType::Int64, false))
                .collect();
            let schema = Arc::new(Schema::new(fields));
            let parquet = ParquetSource::new(TableSchema::from(Arc::clone(&schema)));
            let file = PartitionedFile::new(format!("{}.parquet", cols[0]), bytes);
            let config =
                FileScanConfigBuilder::new(ObjectStoreUrl::local_filesystem(), Arc::new(parquet))
                    .with_file_group(FileGroup::new(vec![file]))
                    .build();
            (schema, DataSourceExec::from_data_source(config))
        };

        let gib = 1024_u64 * 1024 * 1024;
        let (sup_schema, sup_scan) = make_scan(&["s_suppkey"], gib);
        let (l1_schema, l1_scan) = make_scan(&["l1_orderkey", "l1_suppkey"], 100 * gib);
        let (l2_schema, l2_scan) = make_scan(&["l2_orderkey"], 100 * gib);

        let sup_filtered = Arc::new(FilterExec::try_new(
            Arc::new(BinaryExpr::new(
                col("s_suppkey", &sup_schema)?,
                Operator::Gt,
                lit(0i64),
            )),
            sup_scan,
        )?) as Arc<dyn ExecutionPlan>;
        let sup_rep = Arc::new(RepartitionExec::try_new(
            sup_filtered,
            Partitioning::Hash(vec![col("s_suppkey", &sup_schema)?], 2),
        )?) as Arc<dyn ExecutionPlan>;
        let l1_rep = Arc::new(RepartitionExec::try_new(
            l1_scan,
            Partitioning::Hash(vec![col("l1_orderkey", &l1_schema)?], 2),
        )?) as Arc<dyn ExecutionPlan>;
        let l2_rep = Arc::new(RepartitionExec::try_new(
            l2_scan,
            Partitioning::Hash(vec![col("l2_orderkey", &l2_schema)?], 2),
        )?) as Arc<dyn ExecutionPlan>;

        let semi = Arc::new(HashJoinExec::try_new(
            l1_rep,
            l2_rep,
            vec![(
                col("l1_orderkey", &l1_schema)?,
                col("l2_orderkey", &l2_schema)?,
            )],
            None,
            &JoinType::LeftSemi,
            None,
            PartitionMode::Partitioned,
            NullEquality::NullEqualsNothing,
            false,
        )?) as Arc<dyn ExecutionPlan>;
        let semi_schema = semi.schema();
        let semi_rep = Arc::new(RepartitionExec::try_new(
            semi,
            Partitioning::Hash(vec![col("l1_suppkey", &semi_schema)?], 2),
        )?) as Arc<dyn ExecutionPlan>;

        let top = Arc::new(HashJoinExec::try_new(
            sup_rep,
            semi_rep,
            vec![(
                col("s_suppkey", &sup_schema)?,
                col("l1_suppkey", &semi_schema)?,
            )],
            None,
            &JoinType::Inner,
            None,
            PartitionMode::Partitioned,
            NullEquality::NullEqualsNothing,
            false,
        )?) as Arc<dyn ExecutionPlan>;

        let mut graph = JobGraph::try_new(top, blocking_storage_graph_options())?;
        let extra_edges = plan_blocking_semi_join_filters(&mut graph, 0);

        let find_scan_stage = |col_name: &str| {
            graph
                .stages()
                .iter()
                .position(|s| {
                    stage_file_scan_bytes(&s.plan).is_some()
                        && s.plan.schema().index_of(col_name).is_ok()
                })
                .ok_or_else(|| ExecutionError::InternalError(format!("missing scan {col_name}")))
        };
        let l1_stage = find_scan_stage("l1_suppkey")?;
        let sup_scan_stage = find_scan_stage("s_suppkey")?;
        let sup_blocking_stage = graph
            .stages()
            .iter()
            .position(|s| s.inputs.iter().any(|i| i.stage == sup_scan_stage))
            .ok_or_else(|| ExecutionError::InternalError("missing sup blocking stage".into()))?;

        assert!(
            extra_edges.contains(&(sup_blocking_stage, l1_stage)),
            "expected Bloom edge supplier({sup_blocking_stage}) -> l1({l1_stage}) through LeftSemiJoin: {extra_edges:?}"
        );
        Ok(())
    }

    #[tokio::test]
    async fn bloom_filter_pushed_into_parquet_source_filters_projected_scan_end_to_end()
    -> ExecutionResult<()> {
        use datafusion::arrow::array::{Int64Array, RecordBatch, StringArray};
        use datafusion::datasource::listing::PartitionedFile;
        use datafusion::datasource::object_store::ObjectStoreUrl;
        use datafusion::datasource::physical_plan::{FileGroup, FileScanConfigBuilder};
        use datafusion::parquet::arrow::ArrowWriter;
        use datafusion::physical_plan::collect;

        struct TempFileGuard(std::path::PathBuf);
        impl Drop for TempFileGuard {
            fn drop(&mut self) {
                let _ = std::fs::remove_file(&self.0);
            }
        }

        // Table schema has 3 columns; join key `k` is at table index 2, while scan projects
        // only `[2, 1]` so `k` is at projected index 0. Static predicate filters `v >= 10`.
        let table_schema = Arc::new(Schema::new(vec![
            Field::new("pad", DataType::Utf8, false),
            Field::new("v", DataType::Int64, false),
            Field::new("k", DataType::Int64, false),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&table_schema),
            vec![
                Arc::new(StringArray::from(vec!["a", "b", "c", "d", "e"])),
                Arc::new(Int64Array::from(vec![5, 10, 20, 30, 40])),
                Arc::new(Int64Array::from(vec![100, 200, 300, 400, 500])),
            ],
        )
        .map_err(|e| ExecutionError::InternalError(e.to_string()))?;

        let guard = TempFileGuard(std::env::temp_dir().join(format!(
            "sail_bloom_parquet_pushdown_{}.parquet",
            uuid::Uuid::new_v4()
        )));
        {
            let file = std::fs::File::create(&guard.0)
                .map_err(|e| ExecutionError::InternalError(e.to_string()))?;
            let mut writer = ArrowWriter::try_new(file, Arc::clone(&table_schema), None)
                .map_err(|e| ExecutionError::InternalError(e.to_string()))?;
            writer
                .write(&batch)
                .map_err(|e| ExecutionError::InternalError(e.to_string()))?;
            writer
                .close()
                .map_err(|e| ExecutionError::InternalError(e.to_string()))?;
        }
        let file_len = std::fs::metadata(&guard.0)
            .map_err(|e| ExecutionError::InternalError(e.to_string()))?
            .len();

        let static_pred: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            col("v", &table_schema)?,
            Operator::GtEq,
            lit(10_i64),
        ));
        let parquet_source = Arc::new(
            ParquetSource::new(Arc::clone(&table_schema))
                .with_pushdown_filters(true)
                .with_reorder_filters(true)
                .with_predicate(static_pred),
        );
        let file_scan =
            FileScanConfigBuilder::new(ObjectStoreUrl::local_filesystem(), parquet_source)
                .with_file_group(FileGroup::new(vec![PartitionedFile::new(
                    guard.0.to_string_lossy().into_owned(),
                    file_len,
                )]))
                .with_projection_indices(Some(vec![2, 1]))?
                .build();
        let scan = DataSourceExec::from_data_source(file_scan) as Arc<dyn ExecutionPlan>;

        // Push a DynamicFilterPhysicalExpr for projected index 0 (`k@2` in table_schema).
        let pushed = try_push_filter_into_parquet_source(scan, 0, &DataType::Int64)
            .expect("expected filter to push into ParquetSource");
        let pushed_col = pushed
            .probe_key_expr
            .downcast_ref::<Column>()
            .expect("expected Column key expr");
        assert_eq!(pushed_col.name(), "k");
        assert_eq!(pushed_col.index(), 2);
        assert_eq!(pushed.probe_schema.fields().len(), 3);
        assert!(pushed.plan.downcast_ref::<FilterExec>().is_none());
        assert!(pushed.plan.downcast_ref::<DataSourceExec>().is_some());

        // Populate the dynamic filter with a BloomFilter containing keys {100, 300, 500}.
        // Combined with `v >= 10`, only keys {300 (v=20), 500 (v=40)} should survive.
        let mut bloom = SplitBlockBloomFilter::new(16);
        bloom.insert_array(&Int64Array::from(vec![100_i64, 300, 500]))?;
        let bloom_expr: Arc<dyn PhysicalExpr> = Arc::new(BloomFilterPhysicalExpr::new(
            Arc::clone(&pushed.probe_key_expr),
            Arc::new(bloom),
        ));
        pushed.dynamic_filter.update(bloom_expr)?;
        pushed.dynamic_filter.mark_complete();

        let ctx = Arc::new(TaskContext::default());
        let batches = collect(pushed.plan, ctx).await?;

        let mut keys: Vec<i64> = Vec::new();
        for b in &batches {
            let k_arr = b
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("expected Int64Array for projected col 0");
            keys.extend(k_arr.values().iter().copied());
        }
        keys.sort_unstable();
        assert_eq!(
            keys,
            vec![300, 500],
            "expected Parquet RowFilter to apply both static predicate and BloomFilter"
        );
        Ok(())
    }

    #[test]
    fn blocking_semi_join_parquet_pushdown_traces_aliased_column_and_round_trips_proto()
    -> ExecutionResult<()> {
        use datafusion::arrow::array::Int64Array;
        use datafusion::datasource::listing::PartitionedFile;
        use datafusion::datasource::object_store::ObjectStoreUrl;
        use datafusion::datasource::physical_plan::{FileGroup, FileScanConfigBuilder};
        use datafusion::physical_expr::Partitioning;
        use datafusion::physical_plan::joins::PartitionMode;
        use datafusion_proto::protobuf::PhysicalPlanNode;
        use prost::Message;

        use crate::proto::{
            encode_remote_physical_plan, proto_to_physical_plan_with_dynamic_filters,
        };

        // Build scan: column `k`.
        let build_schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
        let build_scan = DataSourceExec::from_data_source(
            FileScanConfigBuilder::new(
                ObjectStoreUrl::local_filesystem(),
                Arc::new(ParquetSource::new(Arc::clone(&build_schema))),
            )
            .with_file_group(FileGroup::new(vec![PartitionedFile::new(
                "build.parquet",
                1024,
            )]))
            .build(),
        ) as Arc<dyn ExecutionPlan>;
        let build_rep = Arc::new(RepartitionExec::try_new(
            build_scan,
            Partitioning::Hash(vec![col("k", &build_schema)?], 2),
        )?) as Arc<dyn ExecutionPlan>;

        // Probe Parquet table has columns `[pad, b, k]` with `pushdown_filters = true`,
        // projects `[1]` (`b`), and a ProjectionExec aliases `b@0 AS k`.
        // The Bloom filter MUST target file column `b@1`, NOT file column `k@2`!
        let probe_table_schema = Arc::new(Schema::new(vec![
            Field::new("pad", DataType::Utf8, false),
            Field::new("b", DataType::Int64, false),
            Field::new("k", DataType::Int64, false),
        ]));
        let probe_scan = DataSourceExec::from_data_source(
            FileScanConfigBuilder::new(
                ObjectStoreUrl::local_filesystem(),
                Arc::new(
                    ParquetSource::new(Arc::clone(&probe_table_schema)).with_pushdown_filters(true),
                ),
            )
            .with_file_group(FileGroup::new(vec![PartitionedFile::new(
                "probe.parquet",
                100 * 1024 * 1024,
            )]))
            .with_projection_indices(Some(vec![1]))?
            .build(),
        ) as Arc<dyn ExecutionPlan>;
        let probe_aliased = Arc::new(ProjectionExec::try_new(
            vec![(
                Arc::new(Column::new("b", 0)) as Arc<dyn PhysicalExpr>,
                "k".to_string(),
            )],
            probe_scan,
        )?) as Arc<dyn ExecutionPlan>;
        let probe_aliased_schema = probe_aliased.schema();
        let probe_rep = Arc::new(RepartitionExec::try_new(
            probe_aliased,
            Partitioning::Hash(vec![col("k", &probe_aliased_schema)?], 2),
        )?) as Arc<dyn ExecutionPlan>;

        let join = Arc::new(HashJoinExec::try_new(
            build_rep,
            probe_rep,
            vec![(col("k", &build_schema)?, col("k", &probe_aliased_schema)?)],
            None,
            &JoinType::Inner,
            None,
            PartitionMode::Partitioned,
            NullEquality::NullEqualsNothing,
            false,
        )?) as Arc<dyn ExecutionPlan>;

        let mut graph = JobGraph::try_new(join, blocking_storage_graph_options())?;
        let extra_edges = plan_blocking_semi_join_filters(&mut graph, 0);
        assert_eq!(extra_edges.len(), 1, "expected 1 Bloom filter edge");
        let (build_stage, probe_stage) = extra_edges[0];

        // Build stage must hold a RuntimeFilterCollectExec targeting `b@1` in probe_table_schema.
        let collect_exec = graph.stages()[build_stage]
            .plan
            .downcast_ref::<RuntimeFilterCollectExec>()
            .expect("expected RuntimeFilterCollectExec on build stage");
        assert_eq!(collect_exec.specs().len(), 1);
        let spec = &collect_exec.specs()[0];
        let spec_col = spec
            .probe_key_expr
            .downcast_ref::<Column>()
            .expect("expected Column probe_key_expr");
        assert_eq!(spec_col.name(), "b");
        assert_eq!(spec_col.index(), 1);
        assert_eq!(spec.probe_schema.fields().len(), 3);

        // Probe stage must have the filter inside ParquetSource (no outer FilterExec) and
        // survive remote proto round-trip + DynamicFilterRegistry BloomFilter update.
        let probe_plan = Arc::clone(&graph.stages()[probe_stage].plan);
        let mut saw_filter_exec = false;
        let _ = probe_plan.apply(|n| {
            if n.downcast_ref::<FilterExec>().is_some() {
                saw_filter_exec = true;
            }
            Ok(TreeNodeRecursion::Continue)
        });
        assert!(
            !saw_filter_exec,
            "expected Bloom filter pushed into ParquetSource rather than outer FilterExec"
        );

        let ctx = TaskContext::default();
        let codec = RemoteExecutionCodec;
        let bytes = encode_remote_physical_plan(&codec, probe_plan)?;
        let proto = PhysicalPlanNode::decode(bytes.as_slice())
            .map_err(|e| ExecutionError::InvalidArgument(e.to_string()))?;
        let (decoded_plan, decoded_filters) =
            proto_to_physical_plan_with_dynamic_filters(&ctx, &codec, &proto)?;
        let extracted = extract_plan_dynamic_filters(&decoded_plan, decoded_filters);
        let consumer_df = extracted
            .consumers
            .get(&spec.filter_id)
            .expect("decoded ParquetSource consumer dynamic filter should be extracted");

        let mut bloom = SplitBlockBloomFilter::new(16);
        bloom.insert_array(&Int64Array::from(vec![42_i64]))?;
        let bloom_expr: Arc<dyn PhysicalExpr> = Arc::new(BloomFilterPhysicalExpr::new(
            Arc::clone(&spec.probe_key_expr),
            Arc::new(bloom),
        ));
        let payload = encode_dynamic_filter_update(&codec, &bloom_expr, &spec.probe_schema, true)?;
        let registry = DynamicFilterRegistry::default();
        registry.register_consumer(
            JobId::from(99),
            spec.filter_id,
            Arc::clone(consumer_df),
            &ctx,
            &codec,
        )?;
        registry.apply_remote_update(JobId::from(99), spec.filter_id, payload, &ctx, &codec)?;

        assert!(consumer_df.is_complete());
        let current = consumer_df.current()?;
        let (_, _, bloom) = decompose_runtime_filter_expr(&current)
            .expect("expected decoded ParquetSource consumer to hold BloomFilterPhysicalExpr");
        assert!(bloom.is_some());
        Ok(())
    }

    #[test]
    fn parquet_pushdown_falls_back_when_disabled_or_partition_column_or_limited_or_type_mismatch()
    -> ExecutionResult<()> {
        use datafusion::datasource::object_store::ObjectStoreUrl;
        use datafusion::datasource::physical_plan::FileScanConfigBuilder;
        use datafusion::datasource::table_schema::TableSchema;

        let file_schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
        let part_fields = vec![Arc::new(Field::new("p", DataType::Int64, false))];
        let table_schema = TableSchema::builder(Arc::clone(&file_schema))
            .with_table_partition_cols(part_fields)
            .build();

        // 1. pushdown_filters = false -> must NOT push into ParquetSource.
        let disabled_source =
            Arc::new(ParquetSource::new(table_schema.clone()).with_pushdown_filters(false));
        let disabled_scan = DataSourceExec::from_data_source(
            FileScanConfigBuilder::new(ObjectStoreUrl::local_filesystem(), disabled_source).build(),
        ) as Arc<dyn ExecutionPlan>;
        assert!(try_push_filter_into_parquet_source(disabled_scan, 0, &DataType::Int64).is_none());

        // 2. pushdown_filters = true, but column `p` (index 1) is a Hive partition column ->
        //    must NOT push into ParquetSource, while file column `k` (index 0) succeeds.
        let enabled_source = Arc::new(ParquetSource::new(table_schema).with_pushdown_filters(true));
        let enabled_scan = DataSourceExec::from_data_source(
            FileScanConfigBuilder::new(ObjectStoreUrl::local_filesystem(), enabled_source).build(),
        ) as Arc<dyn ExecutionPlan>;
        assert!(
            try_push_filter_into_parquet_source(Arc::clone(&enabled_scan), 1, &DataType::Int64)
                .is_none()
        );
        assert!(
            try_push_filter_into_parquet_source(Arc::clone(&enabled_scan), 0, &DataType::Int32)
                .is_none(),
            "type mismatch must fall back to FilterExec"
        );
        assert!(try_push_filter_into_parquet_source(enabled_scan, 0, &DataType::Int64).is_some());

        // 3. DataSourceExec with limit -> Parquet pushdown must refuse (so it falls back to
        //    outer FilterExec after the limit), while trace_column_to_data_source still succeeds.
        let limited_source =
            Arc::new(ParquetSource::new(Arc::clone(&file_schema)).with_pushdown_filters(true));
        let limited_scan = DataSourceExec::from_data_source(
            FileScanConfigBuilder::new(ObjectStoreUrl::local_filesystem(), limited_source)
                .with_limit(Some(10))
                .build(),
        ) as Arc<dyn ExecutionPlan>;
        assert!(trace_column_to_data_source(&limited_scan, 0).is_some());
        assert!(try_push_filter_into_parquet_source(limited_scan, 0, &DataType::Int64).is_none());
        Ok(())
    }

    #[test]
    fn plan_blocking_semi_join_filters_supports_non_null_aware_left_anti_only()
    -> ExecutionResult<()> {
        use crate::job_graph::JobGraph;
        use datafusion::datasource::memory::MemorySourceConfig;
        use datafusion::physical_plan::Partitioning;
        use datafusion::physical_plan::joins::PartitionMode;
        use datafusion::physical_plan::repartition::RepartitionExec;

        let build_schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, true)]));
        let probe_schema = Arc::new(Schema::new(vec![Field::new("b", DataType::Int64, true)]));

        let make_plan =
            |mode: PartitionMode, null_aware: bool| -> ExecutionResult<Arc<dyn ExecutionPlan>> {
                let left_src =
                    MemorySourceConfig::try_new_exec(&[vec![]], Arc::clone(&build_schema), None)?;
                let right_src =
                    MemorySourceConfig::try_new_exec(&[vec![]], Arc::clone(&probe_schema), None)?;
                let (left, right): (Arc<dyn ExecutionPlan>, Arc<dyn ExecutionPlan>) = match mode {
                    PartitionMode::CollectLeft => (
                        Arc::new(CoalescePartitionsExec::new(left_src)),
                        Arc::new(RepartitionExec::try_new(
                            right_src,
                            Partitioning::RoundRobinBatch(4),
                        )?),
                    ),
                    PartitionMode::Partitioned => (
                        Arc::new(RepartitionExec::try_new(
                            left_src,
                            Partitioning::Hash(vec![Arc::new(Column::new("a", 0))], 4),
                        )?),
                        Arc::new(RepartitionExec::try_new(
                            right_src,
                            Partitioning::Hash(vec![Arc::new(Column::new("b", 0))], 4),
                        )?),
                    ),
                    PartitionMode::Auto => unreachable!(),
                };
                let join = Arc::new(HashJoinExec::try_new(
                    left,
                    right,
                    vec![(
                        Arc::new(Column::new("a", 0)) as Arc<dyn PhysicalExpr>,
                        Arc::new(Column::new("b", 0)) as Arc<dyn PhysicalExpr>,
                    )],
                    None,
                    &JoinType::LeftAnti,
                    None,
                    mode,
                    NullEquality::NullEqualsNothing,
                    null_aware,
                )?);
                Ok(join)
            };

        // 1. Non-null-aware LeftAnti (Partitioned & CollectLeft) -> must plan Bloom filter L -> R.
        for mode in [PartitionMode::Partitioned, PartitionMode::CollectLeft] {
            let mut graph =
                JobGraph::try_new(make_plan(mode, false)?, blocking_storage_graph_options())?;
            let edges = plan_blocking_semi_join_filters(&mut graph, 0);
            assert_eq!(
                edges.len(),
                1,
                "non-null-aware LeftAnti ({mode:?}) should plan a cross-blocking Bloom filter"
            );
        }

        // 2. Null-aware LeftAnti (same CollectLeft shape, differing only in `null_aware = true`)
        //    -> must NOT drop NULLs from R.
        let mut graph_na = JobGraph::try_new(
            make_plan(PartitionMode::CollectLeft, true)?,
            blocking_storage_graph_options(),
        )?;
        let edges_na = plan_blocking_semi_join_filters(&mut graph_na, 0);
        assert!(
            edges_na.is_empty(),
            "null-aware LeftAnti must skip cross-blocking Bloom filter"
        );
        Ok(())
    }

    #[test]
    fn chained_left_anti_over_left_semi_pushes_bloom_filter_to_both_right_scans()
    -> ExecutionResult<()> {
        use crate::job_graph::JobGraph;
        use datafusion::common::NullEquality;
        use datafusion::datasource::memory::MemorySourceConfig;
        use datafusion::logical_expr::JoinType;
        use datafusion::physical_expr::expressions::Column;
        use datafusion::physical_plan::Partitioning;
        use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};
        use datafusion::physical_plan::repartition::RepartitionExec;

        // Simulates TPC-H Q21 Stage 16:
        // LeftAnti(LeftSemi(l1, l2), l3)
        // `l1`'s Bloom filter must be pushed to BOTH `l2` AND `l3`!
        let make_src = |col_name: &str| -> ExecutionResult<Arc<dyn ExecutionPlan>> {
            let schema = Arc::new(Schema::new(vec![Field::new(
                col_name,
                DataType::Int64,
                true,
            )]));
            Ok(MemorySourceConfig::try_new_exec(&[vec![]], schema, None)?)
        };
        let l1 = Arc::new(RepartitionExec::try_new(
            make_src("l1_ok")?,
            Partitioning::Hash(vec![Arc::new(Column::new("l1_ok", 0))], 4),
        )?);
        let l2 = Arc::new(RepartitionExec::try_new(
            make_src("l2_ok")?,
            Partitioning::Hash(vec![Arc::new(Column::new("l2_ok", 0))], 4),
        )?);
        let l3 = Arc::new(RepartitionExec::try_new(
            make_src("l3_ok")?,
            Partitioning::Hash(vec![Arc::new(Column::new("l3_ok", 0))], 4),
        )?);
        let semi = Arc::new(HashJoinExec::try_new(
            l1,
            l2,
            vec![(
                Arc::new(Column::new("l1_ok", 0)) as Arc<dyn PhysicalExpr>,
                Arc::new(Column::new("l2_ok", 0)) as Arc<dyn PhysicalExpr>,
            )],
            None,
            &JoinType::LeftSemi,
            None,
            PartitionMode::Partitioned,
            NullEquality::NullEqualsNothing,
            false,
        )?);
        let anti = Arc::new(HashJoinExec::try_new(
            semi,
            l3,
            vec![(
                Arc::new(Column::new("l1_ok", 0)) as Arc<dyn PhysicalExpr>,
                Arc::new(Column::new("l3_ok", 0)) as Arc<dyn PhysicalExpr>,
            )],
            None,
            &JoinType::LeftAnti,
            None,
            PartitionMode::Partitioned,
            NullEquality::NullEqualsNothing,
            false,
        )?);

        let mut graph = JobGraph::try_new(anti, blocking_storage_graph_options())?;
        let edges = plan_blocking_semi_join_filters(&mut graph, 0);
        assert_eq!(
            edges.len(),
            2,
            "expected Bloom filters from l1 to BOTH l2 (LeftSemi) and l3 (LeftAnti), got {edges:?}"
        );
        assert_eq!(
            edges[0].0, edges[1].0,
            "both Bloom filters should share the same l1 build stage"
        );
        assert_ne!(
            edges[0].1, edges[1].1,
            "the two Bloom filters should target the two distinct probe stages (l2 and l3)"
        );
        Ok(())
    }

    #[test]
    fn coordinator_merges_bounds_and_bloom_and_falls_back_to_bounds_on_saturation()
    -> ExecutionResult<()> {
        use datafusion::arrow::array::Int64Array;

        let ctx = TaskContext::default();
        let codec = RemoteExecutionCodec;
        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
        let key: Arc<dyn PhysicalExpr> = Arc::new(Column::new("k", 0));

        // 1. Two partitions reporting (bounds AND bloom) -> merged global [10, 500] AND merged bloom.
        let mut b0 = SplitBlockBloomFilter::new(64);
        b0.insert_array(&Int64Array::from(vec![10, 20]))?;
        let expr0: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            build_bounds_expr(
                &key,
                ScalarValue::Int64(Some(10)),
                ScalarValue::Int64(Some(20)),
            ),
            Operator::And,
            Arc::new(BloomFilterPhysicalExpr::new(Arc::clone(&key), Arc::new(b0))),
        ));
        let mut b1 = SplitBlockBloomFilter::new(64);
        b1.insert_array(&Int64Array::from(vec![400, 500]))?;
        let expr1: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            build_bounds_expr(
                &key,
                ScalarValue::Int64(Some(400)),
                ScalarValue::Int64(Some(500)),
            ),
            Operator::And,
            Arc::new(BloomFilterPhysicalExpr::new(Arc::clone(&key), Arc::new(b1))),
        ));

        let mut coord = DynamicFilterCoordinator::new(0);
        coord.register_filter(JobId::from(1), 42, Some(0), 2, HashSet::from([1]));
        coord.register_consumer_target(
            JobId::from(1),
            1,
            DynamicFilterTarget::Worker(WorkerId::from(1)),
        );

        let p0 = encode_dynamic_filter_update(&codec, &expr0, &schema, true)?;
        let p1 = encode_dynamic_filter_update(&codec, &expr1, &schema, true)?;
        assert!(
            coord
                .report_update(JobId::from(1), 0, 0, 0, 42, p0, &ctx, &codec)?
                .is_empty()
        );
        let sent = coord.report_update(JobId::from(1), 0, 1, 0, 42, p1, &ctx, &codec)?;
        assert_eq!(sent.len(), 1);
        let (merged_expr, _) = decode_dynamic_filter_update(&ctx, &codec, &sent[0].1)?.unwrap();
        let (_, bounds, bloom) = decompose_runtime_filter_expr(&merged_expr).unwrap();
        assert_eq!(
            bounds,
            Some((ScalarValue::Int64(Some(10)), ScalarValue::Int64(Some(500))))
        );
        assert!(bloom.is_some());

        // 2. When a producer's Bloom saturates (partition 0 sends `lit(true)`), coordinator
        //    short-circuits immediately to `noop_complete()` so Parquet avoids non-selective
        //    `RowFilter` overhead on saturated high-cardinality builds (e.g. Q21).
        let mut coord2 = DynamicFilterCoordinator::new(0);
        coord2.register_filter(JobId::from(2), 43, Some(0), 2, HashSet::from([1]));
        coord2.register_consumer_target(
            JobId::from(2),
            1,
            DynamicFilterTarget::Worker(WorkerId::from(1)),
        );

        let q0 = encode_dynamic_filter_update(&codec, &lit(true), &schema, true)?;
        let sent2 = coord2.report_update(JobId::from(2), 0, 0, 0, 43, q0, &ctx, &codec)?;
        assert_eq!(sent2.len(), 1);
        assert_eq!(sent2[0].1, DynamicFilterUpdatePayload::noop_complete());
        Ok(())
    }

    #[tokio::test]
    async fn parquet_row_group_pruning_with_dynamic_min_max_and_bloom() -> ExecutionResult<()> {
        use datafusion::arrow::array::Int64Array;
        use datafusion::arrow::record_batch::RecordBatch;
        use datafusion::datasource::listing::PartitionedFile;
        use datafusion::datasource::object_store::ObjectStoreUrl;
        use datafusion::datasource::physical_plan::FileScanConfigBuilder;
        use datafusion::parquet::arrow::ArrowWriter;
        use futures::TryStreamExt;

        let file_path = std::env::temp_dir().join(format!(
            "sail_rg_prune_{}_{}.parquet",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("v", DataType::Int64, false),
        ]));
        // Write two disjoint RowGroups: RG0 has k in [1..=10], RG1 has k in [1001..=1010].
        let file = std::fs::File::create(&file_path).unwrap();
        let mut writer = ArrowWriter::try_new(file, Arc::clone(&schema), None).unwrap();
        let rg0 = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from((1..=10).collect::<Vec<i64>>())),
                Arc::new(Int64Array::from((101..=110).collect::<Vec<i64>>())),
            ],
        )
        .unwrap();
        let rg1 = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from((1001..=1010).collect::<Vec<i64>>())),
                Arc::new(Int64Array::from((2001..=2010).collect::<Vec<i64>>())),
            ],
        )
        .unwrap();
        writer.write(&rg0).unwrap();
        writer.flush().unwrap();
        writer.write(&rg1).unwrap();
        writer.close().unwrap();

        let file_size = std::fs::metadata(&file_path).unwrap().len();
        let parquet = Arc::new(ParquetSource::new(Arc::clone(&schema)).with_pushdown_filters(true));
        let scan_cfg = FileScanConfigBuilder::new(ObjectStoreUrl::local_filesystem(), parquet)
            .with_file(PartitionedFile::new(
                file_path.to_string_lossy().into_owned(),
                file_size,
            ))
            .build();
        let ds = DataSourceExec::from_data_source(scan_cfg) as Arc<dyn ExecutionPlan>;
        let pushed = try_push_filter_into_parquet_source(ds, 0, &DataType::Int64)
            .expect("ParquetSource pushdown should succeed");

        // Update dynamic filter with bounds [1003, 1007] AND Bloom({1003, 1007}).
        let mut bloom = SplitBlockBloomFilter::new(64);
        bloom.insert_array(&Int64Array::from(vec![1003, 1007]))?;
        let bounds = build_bounds_expr(
            &pushed.probe_key_expr,
            ScalarValue::Int64(Some(1003)),
            ScalarValue::Int64(Some(1007)),
        );
        let combined: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            bounds,
            Operator::And,
            Arc::new(BloomFilterPhysicalExpr::new(
                Arc::clone(&pushed.probe_key_expr),
                Arc::new(bloom),
            )),
        ));
        pushed.dynamic_filter.update(combined)?;
        pushed.dynamic_filter.mark_complete();

        let ctx = Arc::new(TaskContext::default());
        let batches: Vec<RecordBatch> = pushed.plan.execute(0, ctx)?.try_collect().await?;
        let mut keys: Vec<i64> = Vec::new();
        for b in &batches {
            let col = b.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
            keys.extend(col.values().iter().copied());
        }
        assert_eq!(keys, vec![1003, 1007]);

        // Verify RG0 was actually pruned at Parquet RowGroup metadata level!
        use datafusion::physical_plan::metrics::MetricValue;
        let metrics = pushed.plan.metrics().expect("metrics present");
        let pruned_rgs: usize = metrics
            .iter()
            .filter_map(|m| match m.value() {
                MetricValue::PruningMetrics {
                    name,
                    pruning_metrics,
                } if name == "row_groups_pruned_statistics" => Some(pruning_metrics.pruned()),
                _ => None,
            })
            .sum();
        assert!(
            pruned_rgs >= 1,
            "expected at least 1 RowGroup pruned by dynamic Min/Max statistics, got {pruned_rgs}"
        );
        let _ = std::fs::remove_file(&file_path);
        Ok(())
    }

    #[tokio::test]
    async fn runtime_filter_collect_casts_utf8_to_utf8view_and_disables_oversized_string_bounds()
    -> ExecutionResult<()> {
        use datafusion::arrow::array::{BooleanArray, StringArray, StringViewArray};
        use datafusion::arrow::record_batch::RecordBatch;
        use datafusion::datasource::memory::MemorySourceConfig;
        use futures::TryStreamExt;

        let ctx = Arc::new(TaskContext::default());
        let build_schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Utf8, false)]));
        let probe_schema = Arc::new(Schema::new(vec![Field::new(
            "k",
            DataType::Utf8View,
            false,
        )]));
        let probe_key: Arc<dyn PhysicalExpr> = Arc::new(Column::new("k", 0));

        // 1. Build Utf8 -> Probe Utf8View: bounds must cast to Utf8View and evaluate cleanly.
        let batch = RecordBatch::try_new(
            Arc::clone(&build_schema),
            vec![Arc::new(StringArray::from(vec!["beta", "delta"]))],
        )
        .unwrap();
        let src =
            MemorySourceConfig::try_new_exec(&[vec![batch]], Arc::clone(&build_schema), None)?;
        let df = Arc::new(DynamicFilterPhysicalExpr::new(
            vec![Arc::clone(&probe_key)],
            lit(true),
        ));
        let collect = Arc::new(RuntimeFilterCollectExec::new(
            src,
            vec![RuntimeFilterSpec {
                filter_id: 1,
                dynamic_filter: Arc::clone(&df),
                build_key_expr: Arc::new(Column::new("k", 0)),
                probe_key_expr: Arc::clone(&probe_key),
                probe_schema: Arc::clone(&probe_schema),
                num_blocks: 64,
            }],
        ));
        let _: Vec<RecordBatch> = collect.execute(0, Arc::clone(&ctx))?.try_collect().await?;
        let current = df.current()?;
        let (_, bounds, bloom) = decompose_runtime_filter_expr(&current).unwrap();
        assert_eq!(
            bounds,
            Some((
                ScalarValue::Utf8View(Some("beta".to_string())),
                ScalarValue::Utf8View(Some("delta".to_string())),
            ))
        );
        assert!(bloom.is_some());
        let probe_batch = RecordBatch::try_new(
            Arc::clone(&probe_schema),
            vec![Arc::new(StringViewArray::from(vec![
                "alpha", "beta", "gamma", "delta", "epsilon",
            ]))],
        )
        .unwrap();
        let mask = current.evaluate(&probe_batch)?.into_array(5)?;
        let mask = mask.as_any().downcast_ref::<BooleanArray>().unwrap();
        assert!(!mask.value(0));
        assert!(mask.value(1));
        assert!(!mask.value(2));
        assert!(mask.value(3));
        assert!(!mask.value(4));

        // 2. Oversized string (>1024B) in a second batch disables bounds completely while keeping Bloom.
        let b1 = RecordBatch::try_new(
            Arc::clone(&build_schema),
            vec![Arc::new(StringArray::from(vec!["short"]))],
        )
        .unwrap();
        let big = "z".repeat(2048);
        let b2 = RecordBatch::try_new(
            Arc::clone(&build_schema),
            vec![Arc::new(StringArray::from(vec![big.as_str()]))],
        )
        .unwrap();
        let src2 =
            MemorySourceConfig::try_new_exec(&[vec![b1, b2]], Arc::clone(&build_schema), None)?;
        let df2 = Arc::new(DynamicFilterPhysicalExpr::new(
            vec![Arc::clone(&probe_key)],
            lit(true),
        ));
        let collect2 = Arc::new(RuntimeFilterCollectExec::new(
            src2,
            vec![RuntimeFilterSpec {
                filter_id: 2,
                dynamic_filter: Arc::clone(&df2),
                build_key_expr: Arc::new(Column::new("k", 0)),
                probe_key_expr: Arc::clone(&probe_key),
                probe_schema: Arc::clone(&probe_schema),
                num_blocks: 64,
            }],
        ));
        let _: Vec<RecordBatch> = collect2.execute(0, Arc::clone(&ctx))?.try_collect().await?;
        let current2 = df2.current()?;
        let (_, bounds2, bloom2) = decompose_runtime_filter_expr(&current2).unwrap();
        assert!(bounds2.is_none(), "oversized string must disable bounds");
        assert!(bloom2.is_some(), "Bloom filter must still be emitted");
        Ok(())
    }

    #[test]
    fn coordinator_invalidates_mismatched_bound_types_and_preserves_bounds_across_empty_partition()
    -> ExecutionResult<()> {
        let ctx = TaskContext::default();
        let codec = RemoteExecutionCodec;
        let schema = Arc::new(Schema::new(vec![Field::new(
            "k",
            DataType::Utf8View,
            false,
        )]));
        let key: Arc<dyn PhysicalExpr> = Arc::new(Column::new("k", 0));

        // 1. Mismatched bound types (Utf8 vs Utf8View) -> bounds invalidated -> Bloom-only emitted.
        let mut coord = DynamicFilterCoordinator::new(0);
        coord.register_filter(JobId::from(10), 1, Some(0), 2, HashSet::from([1]));
        coord.register_consumer_target(
            JobId::from(10),
            1,
            DynamicFilterTarget::Worker(WorkerId::from(1)),
        );
        let mut bf0 = SplitBlockBloomFilter::new(64);
        bf0.insert_array(&datafusion::arrow::array::StringArray::from(vec!["a"]))?;
        let mut bf1 = SplitBlockBloomFilter::new(64);
        bf1.insert_array(&datafusion::arrow::array::StringViewArray::from(vec!["z"]))?;
        let e0: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            build_bounds_expr(
                &key,
                ScalarValue::Utf8(Some("a".to_string())),
                ScalarValue::Utf8(Some("c".to_string())),
            ),
            Operator::And,
            Arc::new(BloomFilterPhysicalExpr::new(
                Arc::clone(&key),
                Arc::new(bf0),
            )),
        ));
        let e1: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            build_bounds_expr(
                &key,
                ScalarValue::Utf8View(Some("x".to_string())),
                ScalarValue::Utf8View(Some("z".to_string())),
            ),
            Operator::And,
            Arc::new(BloomFilterPhysicalExpr::new(
                Arc::clone(&key),
                Arc::new(bf1),
            )),
        ));
        let p0 = encode_dynamic_filter_update(&codec, &e0, &schema, true)?;
        let p1 = encode_dynamic_filter_update(&codec, &e1, &schema, true)?;
        assert!(
            coord
                .report_update(JobId::from(10), 0, 0, 0, 1, p0, &ctx, &codec)?
                .is_empty()
        );
        let sent = coord.report_update(JobId::from(10), 0, 1, 0, 1, p1, &ctx, &codec)?;
        assert_eq!(sent.len(), 1);
        let (decoded0, _) = decode_dynamic_filter_update(&ctx, &codec, &sent[0].1)?.unwrap();
        let (_, bounds0, bloom0) = decompose_runtime_filter_expr(&decoded0).unwrap();
        assert!(bounds0.is_none(), "mismatched bound types must drop bounds");
        assert!(bloom0.is_some(), "Bloom filter must still be emitted");

        // 2. Empty partition (`lit(false)`) alongside a bounded+Bloom partition preserves both.
        let mut coord2 = DynamicFilterCoordinator::new(0);
        coord2.register_filter(JobId::from(11), 2, Some(0), 2, HashSet::from([1]));
        coord2.register_consumer_target(
            JobId::from(11),
            1,
            DynamicFilterTarget::Worker(WorkerId::from(1)),
        );
        let q0 = encode_dynamic_filter_update(&codec, &e1, &schema, true)?;
        let q1 = encode_dynamic_filter_update(&codec, &lit(false), &schema, true)?;
        assert!(
            coord2
                .report_update(JobId::from(11), 0, 0, 0, 2, q0, &ctx, &codec)?
                .is_empty()
        );
        let sent2 = coord2.report_update(JobId::from(11), 0, 1, 0, 2, q1, &ctx, &codec)?;
        assert_eq!(sent2.len(), 1);
        let (decoded, _) = decode_dynamic_filter_update(&ctx, &codec, &sent2[0].1)?.unwrap();
        let (_, bounds, bloom) = decompose_runtime_filter_expr(&decoded).unwrap();
        assert_eq!(
            bounds,
            Some((
                ScalarValue::Utf8View(Some("x".to_string())),
                ScalarValue::Utf8View(Some("z".to_string())),
            ))
        );
        assert!(bloom.is_some());
        Ok(())
    }

    #[test]
    fn blocking_semi_join_skips_large_unfiltered_build_and_ignores_dynamic_placeholder()
    -> ExecutionResult<()> {
        use datafusion::datasource::listing::PartitionedFile;
        use datafusion::datasource::object_store::ObjectStoreUrl;
        use datafusion::datasource::physical_plan::FileScanConfigBuilder;
        use datafusion::physical_plan::Partitioning;
        use datafusion::physical_plan::joins::PartitionMode;

        let build_schema = Arc::new(Schema::new(vec![Field::new(
            "s_suppkey",
            DataType::Int64,
            false,
        )]));
        let probe_schema = Arc::new(Schema::new(vec![Field::new(
            "l_suppkey",
            DataType::Int64,
            false,
        )]));

        let make_plan = |build_filter: Option<Arc<dyn PhysicalExpr>>|
         -> ExecutionResult<JobGraph> {
            let mut build_pq = ParquetSource::new(Arc::clone(&build_schema));
            if let Some(pred) = build_filter {
                build_pq = build_pq.with_predicate(pred);
            }
            let build_cfg = FileScanConfigBuilder::new(
                ObjectStoreUrl::local_filesystem(),
                Arc::new(build_pq),
            )
            // 256 MiB > UNFILTERED_BLOOM_BUILD_MAX_SCAN_BYTES (64 MiB)
            .with_file(PartitionedFile::new(
                "supplier.parquet".to_string(),
                256 * 1024 * 1024,
            ))
            .build();
            let build_scan: Arc<dyn ExecutionPlan> = DataSourceExec::from_data_source(build_cfg);
            let build_repart: Arc<dyn ExecutionPlan> = Arc::new(RepartitionExec::try_new(
                build_scan,
                Partitioning::Hash(vec![Arc::new(Column::new("s_suppkey", 0))], 4),
            )?);

            let probe_cfg = FileScanConfigBuilder::new(
                ObjectStoreUrl::local_filesystem(),
                Arc::new(ParquetSource::new(Arc::clone(&probe_schema))),
            )
            .with_file(PartitionedFile::new(
                "lineitem.parquet".to_string(),
                2 * 1024 * 1024 * 1024,
            ))
            .build();
            let probe_scan: Arc<dyn ExecutionPlan> = DataSourceExec::from_data_source(probe_cfg);
            let probe_repart: Arc<dyn ExecutionPlan> = Arc::new(RepartitionExec::try_new(
                probe_scan,
                Partitioning::Hash(vec![Arc::new(Column::new("l_suppkey", 0))], 4),
            )?);

            let join: Arc<dyn ExecutionPlan> = Arc::new(HashJoinExec::try_new(
                build_repart,
                probe_repart,
                vec![(
                    Arc::new(Column::new("s_suppkey", 0)),
                    Arc::new(Column::new("l_suppkey", 0)),
                )],
                None,
                &JoinType::Inner,
                None,
                PartitionMode::Partitioned,
                NullEquality::NullEqualsNothing,
                false,
            )?);
            JobGraph::try_new(join, blocking_storage_graph_options())
        };

        // 1. Large unfiltered build (256 MiB) -> skipped.
        let mut graph_unfiltered = make_plan(None)?;
        let edges_unfiltered = plan_blocking_semi_join_filters(&mut graph_unfiltered, 1024);
        assert!(
            edges_unfiltered.is_empty(),
            "large unfiltered build must not push a Bloom filter"
        );

        // 2. Large build with only a DynamicFilterPhysicalExpr placeholder -> still skipped.
        let dyn_only: Arc<dyn PhysicalExpr> = Arc::new(DynamicFilterPhysicalExpr::new(
            vec![Arc::new(Column::new("s_suppkey", 0))],
            lit(true),
        ));
        let mut graph_dyn_only = make_plan(Some(dyn_only))?;
        let edges_dyn_only = plan_blocking_semi_join_filters(&mut graph_dyn_only, 1024);
        assert!(
            edges_dyn_only.is_empty(),
            "DynamicFilterPhysicalExpr placeholder alone must not count as a static filter"
        );

        // 3. Large build with a real static predicate -> planned!
        let static_pred: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("s_suppkey", 0)),
            Operator::Lt,
            lit(1000i64),
        ));
        let mut graph_filtered = make_plan(Some(static_pred))?;
        let edges_filtered = plan_blocking_semi_join_filters(&mut graph_filtered, 1024);
        assert!(
            !edges_filtered.is_empty(),
            "filtered build must still plan cross-stage Bloom filter"
        );
        Ok(())
    }

    #[test]
    fn blocking_semi_join_pushes_bloom_filter_through_right_outer_join_and_projected_filter()
    -> ExecutionResult<()> {
        use datafusion::datasource::listing::PartitionedFile;
        use datafusion::datasource::object_store::ObjectStoreUrl;
        use datafusion::datasource::physical_plan::FileScanConfigBuilder;
        use datafusion::physical_plan::Partitioning;
        use datafusion::physical_plan::joins::PartitionMode;

        // Mirrors TPC-DS Q78: `date_dim(d_year = 2001)` ⋈ `Filter(ret_id IS NULL, projection=[...])`
        //   -> `RightOuterJoin(returns, sales)` — Bloom filter must trace through both the
        // projected `FilterExec` and the preserved `right` side of `RightOuterJoin` into `sales`.
        let date_schema = Arc::new(Schema::new(vec![Field::new(
            "d_date_sk",
            DataType::Int64,
            false,
        )]));
        let ret_schema = Arc::new(Schema::new(vec![Field::new(
            "ret_key",
            DataType::Int64,
            true,
        )]));
        let sales_schema = Arc::new(Schema::new(vec![
            Field::new("s_key", DataType::Int64, false),
            Field::new("s_date_sk", DataType::Int64, false),
        ]));

        let date_pq = ParquetSource::new(Arc::clone(&date_schema)).with_predicate(Arc::new(
            BinaryExpr::new(
                Arc::new(Column::new("d_date_sk", 0)),
                Operator::Gt,
                lit(0i64),
            ),
        ));
        let date_cfg =
            FileScanConfigBuilder::new(ObjectStoreUrl::local_filesystem(), Arc::new(date_pq))
                .with_file(PartitionedFile::new("date.parquet".to_string(), 1024))
                .build();
        let date_repart: Arc<dyn ExecutionPlan> = Arc::new(RepartitionExec::try_new(
            DataSourceExec::from_data_source(date_cfg),
            Partitioning::Hash(vec![Arc::new(Column::new("d_date_sk", 0))], 2),
        )?);

        let ret_cfg = FileScanConfigBuilder::new(
            ObjectStoreUrl::local_filesystem(),
            Arc::new(ParquetSource::new(Arc::clone(&ret_schema))),
        )
        .with_file(PartitionedFile::new("returns.parquet".to_string(), 4096))
        .build();
        let ret_repart: Arc<dyn ExecutionPlan> = Arc::new(RepartitionExec::try_new(
            DataSourceExec::from_data_source(ret_cfg),
            Partitioning::Hash(vec![Arc::new(Column::new("ret_key", 0))], 2),
        )?);

        let sales_cfg = FileScanConfigBuilder::new(
            ObjectStoreUrl::local_filesystem(),
            Arc::new(ParquetSource::new(Arc::clone(&sales_schema))),
        )
        .with_file(PartitionedFile::new(
            "sales.parquet".to_string(),
            1024 * 1024,
        ))
        .build();
        let sales_repart: Arc<dyn ExecutionPlan> = Arc::new(RepartitionExec::try_new(
            DataSourceExec::from_data_source(sales_cfg),
            Partitioning::Hash(vec![Arc::new(Column::new("s_key", 0))], 2),
        )?);

        // RightOuterJoin(returns [col 0], sales [col 1 = s_key, col 2 = s_date_sk])
        let outer: Arc<dyn ExecutionPlan> = Arc::new(HashJoinExec::try_new(
            ret_repart,
            sales_repart,
            vec![(
                Arc::new(Column::new("ret_key", 0)),
                Arc::new(Column::new("s_key", 0)),
            )],
            None,
            &JoinType::Right,
            None,
            PartitionMode::Partitioned,
            NullEquality::NullEqualsNothing,
            false,
        )?);
        // Projected FilterExec dropping `ret_key` (col 0) so `s_date_sk` shifts from col 2 -> col 1.
        let filtered_outer: Arc<dyn ExecutionPlan> = Arc::new(
            FilterExec::try_new(
                Arc::new(BinaryExpr::new(
                    Arc::new(Column::new("s_date_sk", 2)),
                    Operator::Gt,
                    lit(0i64),
                )),
                outer,
            )?
            .with_projection(Some(vec![1, 2]))?,
        );
        let top_join: Arc<dyn ExecutionPlan> = Arc::new(HashJoinExec::try_new(
            date_repart,
            filtered_outer,
            vec![(
                Arc::new(Column::new("d_date_sk", 0)),
                Arc::new(Column::new("s_date_sk", 1)),
            )],
            None,
            &JoinType::Inner,
            None,
            PartitionMode::Partitioned,
            NullEquality::NullEqualsNothing,
            false,
        )?);

        let mut graph = JobGraph::try_new(top_join, blocking_storage_graph_options())?;
        let edges = plan_blocking_semi_join_filters(&mut graph, 1024);
        assert!(
            !edges.is_empty(),
            "expected date_dim Bloom filter pushed through projected FilterExec + RightOuterJoin into sales"
        );
        Ok(())
    }
}
