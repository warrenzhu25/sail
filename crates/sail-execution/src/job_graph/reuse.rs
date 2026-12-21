// SPDX-License-Identifier: Apache-2.0

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, SchemaRef};
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::datasource::physical_plan::FileScanConfig;
use datafusion::datasource::source::DataSourceExec;
use datafusion::physical_expr::expressions::{Column, DynamicFilterPhysicalExpr};
use datafusion::physical_expr::{EquivalenceProperties, LexOrdering, Partitioning, PhysicalSortExpr};
use datafusion::physical_plan::aggregates::AggregateExec;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::display::DisplayableExecutionPlan;
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::joins::{CrossJoinExec, HashJoinExec, SortMergeJoinExec};
use datafusion::physical_plan::limit::{GlobalLimitExec, LocalLimitExec};
use datafusion::physical_plan::placeholder_row::PlaceholderRowExec;
use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
use datafusion::physical_plan::union::{InterleaveExec, UnionExec};
use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties};
use log::debug;
use sail_physical_plan::spillable_hash_join::SpillableHashJoinExec;

use crate::error::{ExecutionError, ExecutionResult};
use crate::job_graph::{InputMode, JobGraph, OutputMode, Stage, TaskPlacement};
use crate::plan::StageInputExec;
use crate::shuffle::ShuffleBackendKind;

/// Canonical structural key identifying a deterministic, side-effect-free stage modulo Sail's
/// stage-defined `#<digits>` anonymous column aliases.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct StageFingerprint {
    inputs: Vec<(usize, InputModeKey)>,
    mode: OutputModeKey,
    placement: TaskPlacement,
    group: String,
    partitions: usize,
    distribution: String,
    output_types: Vec<(DataType, bool)>,
    /// Un-normalized file scan signatures (paths, byte ranges, table schema) so file paths or
    /// physical column names containing `#<digits>` can never collide.
    file_scan_signatures: Vec<String>,
    /// Structural aggregate signatures (function names, args, distinct, filters, orderings, mode)
    /// so `sum(v) as #10` and `max(v) as #20` can never collide.
    aggregate_signatures: Vec<String>,
    plan_text: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum OutputModeKey {
    Pipelined,
    Blocking,
}

impl From<OutputMode> for OutputModeKey {
    fn from(mode: OutputMode) -> Self {
        match mode {
            OutputMode::Pipelined => Self::Pipelined,
            OutputMode::Blocking => Self::Blocking,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum InputModeKey {
    Forward,
    Merge,
    Shuffle,
    Broadcast,
    Rescale(usize),
}

impl From<InputMode> for InputModeKey {
    fn from(mode: InputMode) -> Self {
        match mode {
            InputMode::Forward => Self::Forward,
            InputMode::Merge => Self::Merge,
            InputMode::Shuffle => Self::Shuffle,
            InputMode::Broadcast => Self::Broadcast,
            InputMode::Rescale { partitions } => Self::Rescale(partitions),
        }
    }
}

impl JobGraph {
    /// Deduplicates structurally identical `Blocking` stages (e.g. repeated CTE / view scans and
    /// aggregations such as TPC-H Q15 and TPC-DS Q4/Q11/Q31/Q74) when using Storage Shuffle,
    /// where materialized stage outputs are persisted until job completion and can be safely read
    /// by multiple downstream consumers.
    ///
    /// Must run BEFORE `plan_blocking_semi_join_filters` so that:
    /// 1. Identical subplans are matched before stage-specific runtime filters are injected;
    /// 2. Downstream `stage_consumer_counts` accurately reflects shared stages so runtime filters
    ///    never over-filter a reused CTE.
    ///
    /// All stage rewrites are staged before mutating `self.stages` so any failure leaves the
    /// `JobGraph` completely unmodified.
    ///
    /// Returns the number of eliminated stages.
    pub fn deduplicate_blocking_stages(&mut self) -> ExecutionResult<usize> {
        if !matches!(
            self.options.shuffle_backend,
            ShuffleBackendKind::Storage { .. }
        ) || !self.range_shuffles.is_empty()
            || self.stages.len() < 2
        {
            return Ok(0);
        }

        let num_stages = self.stages.len();
        // `equiv_stage[s]` maps stage `s` to its earliest structurally equivalent stage `<= s`
        // (for both Pipelined and Blocking stages so Blocking wrappers over identical Pipelined
        // scan/aggregate stages also match).
        let mut equiv_stage: Vec<usize> = (0..num_stages).collect();
        // `blocking_redirect[s]` maps a deduplicated Blocking stage `s` to its canonical Blocking
        // stage `< s`. Only Blocking stages are actually redirected in the graph.
        let mut blocking_redirect: HashMap<usize, usize> = HashMap::new();
        let mut seen: HashMap<StageFingerprint, usize> = HashMap::new();

        for s in 0..num_stages {
            let stage = &self.stages[s];
            if !is_stage_reusable(stage) {
                continue;
            }
            let fp = build_stage_fingerprint(stage, &equiv_stage);
            if let Some(&canon) = seen.get(&fp) {
                equiv_stage[s] = canon;
                if matches!(stage.mode, OutputMode::Blocking) {
                    blocking_redirect.insert(s, canon);
                }
            } else {
                seen.insert(fp, s);
            }
        }

        if blocking_redirect.is_empty() {
            return Ok(0);
        }

        let stage_schemas: Vec<SchemaRef> = self.stages.iter().map(|s| s.plan.schema()).collect();

        // Stage all consumer rewrites BEFORE mutating `self.stages` so a partial error never
        // leaves the graph half-mutated.
        let mut staged_inputs: Vec<Vec<crate::job_graph::StageInput>> =
            Vec::with_capacity(num_stages);
        let mut staged_plans: Vec<Arc<dyn ExecutionPlan>> = Vec::with_capacity(num_stages);

        for s in 0..num_stages {
            let mut new_inputs = self.stages[s].inputs.clone();
            let mut input_renames: HashMap<usize, (SchemaRef, SchemaRef)> = HashMap::new();
            for (input_idx, input) in new_inputs.iter_mut().enumerate() {
                if let Some(&canon) = blocking_redirect.get(&input.stage) {
                    let old_stage = input.stage;
                    input.stage = canon;
                    if stage_schemas[canon] != stage_schemas[old_stage] {
                        input_renames.insert(
                            input_idx,
                            (
                                Arc::clone(&stage_schemas[canon]),
                                Arc::clone(&stage_schemas[old_stage]),
                            ),
                        );
                    }
                }
            }
            let new_plan = if input_renames.is_empty() {
                Arc::clone(&self.stages[s].plan)
            } else {
                Arc::clone(&self.stages[s].plan)
                    .transform_up(|node| {
                        let Some(stage_input) = node.downcast_ref::<StageInputExec<usize>>() else {
                            return Ok(Transformed::no(node));
                        };
                        let Some((canon_schema, expected_schema)) =
                            input_renames.get(stage_input.input())
                        else {
                            return Ok(Transformed::no(node));
                        };
                        let new_partitioning = remap_partitioning_column_names(
                            stage_input.properties().output_partitioning(),
                            canon_schema,
                        );
                        let new_eq = remap_equivalence_properties(
                            stage_input.properties().equivalence_properties(),
                            canon_schema,
                        );
                        let new_props = stage_input
                            .properties()
                            .as_ref()
                            .clone()
                            .with_partitioning(new_partitioning)
                            .with_eq_properties(new_eq);
                        let new_input: Arc<dyn ExecutionPlan> = Arc::new(StageInputExec::new(
                            *stage_input.input(),
                            Arc::new(new_props),
                        ));
                        let proj_exprs: Vec<ProjectionExpr> = canon_schema
                            .fields()
                            .iter()
                            .zip(expected_schema.fields().iter())
                            .enumerate()
                            .map(|(i, (src_field, dst_field))| ProjectionExpr {
                                expr: Arc::new(Column::new(src_field.name(), i)),
                                alias: dst_field.name().clone(),
                            })
                            .collect();
                        let proj = ProjectionExec::try_new(proj_exprs, new_input)?;
                        Ok(Transformed::yes(Arc::new(proj)))
                    })?
                    .data
            };
            staged_inputs.push(new_inputs);
            staged_plans.push(new_plan);
        }

        // Compute reachability from the final output stage (always the last stage in `JobGraph`).
        let mut reachable = vec![false; num_stages];
        let mut stack = vec![num_stages - 1];
        while let Some(s) = stack.pop() {
            if !reachable[s] {
                reachable[s] = true;
                for input in &staged_inputs[s] {
                    stack.push(input.stage);
                }
            }
        }

        let mut old_to_new: Vec<Option<usize>> = vec![None; num_stages];
        let mut next_idx = 0usize;
        for (old_idx, is_reach) in reachable.iter().enumerate() {
            if *is_reach {
                old_to_new[old_idx] = Some(next_idx);
                next_idx += 1;
            }
        }

        // Remap stage inputs in `staged_inputs` and validate every reachable edge before committing.
        for (old_idx, inputs) in staged_inputs.iter_mut().enumerate() {
            if !reachable[old_idx] {
                continue;
            }
            for input in inputs.iter_mut() {
                let Some(mapped) = old_to_new[input.stage] else {
                    return Err(ExecutionError::InternalError(format!(
                        "reachable stage {old_idx} references pruned stage {}",
                        input.stage
                    )));
                };
                input.stage = mapped;
            }
        }

        // Atomic commit: apply staged inputs/plans and drop pruned stages.
        let mut new_stages: Vec<Stage> = Vec::with_capacity(next_idx);
        for (old_idx, (mut stage, (inputs, plan))) in self
            .stages
            .drain(..)
            .zip(staged_inputs.into_iter().zip(staged_plans))
            .enumerate()
        {
            if reachable[old_idx] {
                stage.inputs = inputs;
                stage.plan = plan;
                new_stages.push(stage);
            }
        }

        let removed = num_stages.saturating_sub(new_stages.len());
        self.stages = new_stages;
        if removed > 0 {
            debug!(
                "deduplicated {} blocking stage(s) ({} -> {} total stages)",
                removed,
                num_stages,
                self.stages.len()
            );
        }
        Ok(removed)
    }
}

/// Returns `true` if `stage` consists strictly of allowlisted deterministic, side-effect-free
/// operators without dynamic filters, volatile expressions, or opaque file-scan extensions.
fn is_stage_reusable(stage: &Stage) -> bool {
    let mut reusable = true;
    let _ = stage.plan.apply(|node| {
        let allowed_node = if let Some(ds) = node.downcast_ref::<DataSourceExec>() {
            // Only allow `FileScanConfig` whose files carry no opaque `extensions` (e.g. Delta
            // deletion vectors or custom row filters omitted from Display).
            ds.data_source()
                .downcast_ref::<FileScanConfig>()
                .is_some_and(|cfg| {
                    cfg.file_groups
                        .iter()
                        .all(|fg| fg.files().iter().all(|f| f.extensions.is_empty()))
                })
        } else {
            node.is::<StageInputExec<usize>>()
                || node.is::<ProjectionExec>()
                || node.is::<FilterExec>()
                || node.is::<AggregateExec>()
                || node.is::<HashJoinExec>()
                || node.is::<SpillableHashJoinExec>()
                || node.is::<SortMergeJoinExec>()
                || node.is::<CrossJoinExec>()
                || node.is::<CoalescePartitionsExec>()
                || node.is::<RepartitionExec>()
                || node.is::<SortExec>()
                || node.is::<SortPreservingMergeExec>()
                || node.is::<UnionExec>()
                || node.is::<InterleaveExec>()
                || node.is::<GlobalLimitExec>()
                || node.is::<LocalLimitExec>()
                || node.is::<EmptyExec>()
                || node.is::<PlaceholderRowExec>()
        };
        if !allowed_node {
            reusable = false;
            return Ok(TreeNodeRecursion::Stop);
        }
        if !node.dynamic_expressions_produced().is_empty() {
            reusable = false;
            return Ok(TreeNodeRecursion::Stop);
        }
        let mut expr_ok = true;
        let _ = node.apply_expressions(&mut |expr| {
            let _ = expr.apply(|sub| {
                if sub.is_volatile_node()
                    || sub.downcast_ref::<DynamicFilterPhysicalExpr>().is_some()
                {
                    expr_ok = false;
                    return Ok(TreeNodeRecursion::Stop);
                }
                Ok(TreeNodeRecursion::Continue)
            });
            if !expr_ok {
                return Ok(TreeNodeRecursion::Stop);
            }
            Ok(TreeNodeRecursion::Continue)
        });
        if !expr_ok {
            reusable = false;
            return Ok(TreeNodeRecursion::Stop);
        }
        Ok(TreeNodeRecursion::Continue)
    });
    reusable
}

fn is_sail_anonymous_alias(name: &str) -> bool {
    let Some(rest) = name.strip_prefix('#') else {
        return false;
    };
    !rest.is_empty() && rest.bytes().all(|b| b.is_ascii_digit())
}

/// Collects the exact set of `#<digits>` tokens that are stage-defined anonymous column aliases
/// (from `StageInputExec`, `ProjectionExec`, and `AggregateExec`), excluding any `#<digits>` name
/// that is an actual physical column name in a `DataSourceExec` file schema.
fn collect_stage_defined_aliases(plan: &Arc<dyn ExecutionPlan>) -> HashSet<String> {
    let mut aliases = HashSet::new();
    let mut raw_source_cols = HashSet::new();
    let _ = plan.apply(|node| {
        if let Some(ds) = node.downcast_ref::<DataSourceExec>()
            && let Some(cfg) = ds.data_source().downcast_ref::<FileScanConfig>()
        {
            for field in cfg.file_schema().fields() {
                if is_sail_anonymous_alias(field.name()) {
                    raw_source_cols.insert(field.name().clone());
                }
            }
        }
        if let Some(input) = node.downcast_ref::<StageInputExec<usize>>() {
            for field in input.schema().fields() {
                if is_sail_anonymous_alias(field.name()) {
                    aliases.insert(field.name().clone());
                }
            }
        }
        if let Some(proj) = node.downcast_ref::<ProjectionExec>() {
            for expr in proj.expr() {
                if is_sail_anonymous_alias(&expr.alias) {
                    aliases.insert(expr.alias.clone());
                }
            }
        }
        if let Some(agg) = node.downcast_ref::<AggregateExec>() {
            for (_, name) in agg.group_expr().expr() {
                if is_sail_anonymous_alias(name) {
                    aliases.insert(name.clone());
                }
            }
            for aggr in agg.aggr_expr() {
                if is_sail_anonymous_alias(aggr.name()) {
                    aliases.insert(aggr.name().to_string());
                }
            }
        }
        Ok(TreeNodeRecursion::Continue)
    });
    for raw in raw_source_cols {
        aliases.remove(&raw);
    }
    aliases
}

/// Normalizes ONLY standalone `#<digits>` tokens that belong to `defined_aliases` in order of
/// first appearance, leaving file paths, string literals, and physical source column names
/// untouched.
fn normalize_defined_aliases(
    input: &str,
    defined_aliases: &HashSet<String>,
    alias_map: &mut HashMap<String, usize>,
) -> String {
    if defined_aliases.is_empty() {
        return input.to_string();
    }
    let bytes = input.as_bytes();
    let mut out = String::with_capacity(input.len());
    let mut i = 0;
    while i < bytes.len() {
        let prev_is_ident =
            i > 0 && (bytes[i - 1].is_ascii_alphanumeric() || bytes[i - 1] == b'_');
        if bytes[i] == b'#' && !prev_is_ident && i + 1 < bytes.len() && bytes[i + 1].is_ascii_digit()
        {
            let start = i;
            i += 1;
            while i < bytes.len() && bytes[i].is_ascii_digit() {
                i += 1;
            }
            let next_is_ident =
                i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_');
            let token = &input[start..i];
            if !next_is_ident && defined_aliases.contains(token) {
                let next_id = alias_map.len();
                let id = *alias_map.entry(token.to_string()).or_insert(next_id);
                out.push('$');
                out.push_str(&id.to_string());
                continue;
            }
            out.push_str(token);
            continue;
        }
        let ch = input[i..].chars().next().unwrap_or('\0');
        out.push(ch);
        i += ch.len_utf8();
    }
    out
}

fn collect_structural_signatures(
    plan: &Arc<dyn ExecutionPlan>,
    defined_aliases: &HashSet<String>,
    alias_map: &mut HashMap<String, usize>,
) -> (Vec<String>, Vec<String>) {
    let mut file_scans = Vec::new();
    let mut aggregates = Vec::new();
    let _ = plan.apply(|node| {
        if let Some(ds) = node.downcast_ref::<DataSourceExec>()
            && let Some(cfg) = ds.data_source().downcast_ref::<FileScanConfig>()
        {
            // Keep file paths, byte ranges, limit, and file schema completely UN-NORMALIZED so
            // paths like `#1.parquet` vs `#2.parquet` can never collide.
            let mut sig = format!("url={};limit={:?};files=[", cfg.object_store_url, cfg.limit);
            for fg in &cfg.file_groups {
                sig.push('[');
                for f in fg.files() {
                    sig.push_str(&format!(
                        "{}:{}:{:?};",
                        f.object_meta.location, f.object_meta.size, f.range
                    ));
                }
                sig.push(']');
            }
            sig.push_str("];schema=[");
            for field in cfg.file_schema().fields() {
                sig.push_str(&format!(
                    "{}:{}:{};",
                    field.name(),
                    field.data_type(),
                    field.is_nullable()
                ));
            }
            sig.push(']');
            file_scans.push(sig);
        }
        if let Some(agg) = node.downcast_ref::<AggregateExec>() {
            let mut sig = format!(
                "mode={:?};limit={:?};gby=[",
                agg.mode(),
                agg.limit_options()
            );
            for (expr, _) in agg.group_expr().expr() {
                sig.push_str(&normalize_defined_aliases(
                    &expr.to_string(),
                    defined_aliases,
                    alias_map,
                ));
                sig.push(',');
            }
            sig.push_str("];aggr=[");
            for (i, aggr) in agg.aggr_expr().iter().enumerate() {
                let args: Vec<String> = aggr
                    .expressions()
                    .iter()
                    .map(|e| normalize_defined_aliases(&e.to_string(), defined_aliases, alias_map))
                    .collect();
                let order_bys: Vec<String> = aggr
                    .order_bys()
                    .iter()
                    .map(|o| normalize_defined_aliases(&o.to_string(), defined_aliases, alias_map))
                    .collect();
                let filter = agg.filter_expr().get(i).and_then(|f| f.as_ref()).map(|f| {
                    normalize_defined_aliases(&f.to_string(), defined_aliases, alias_map)
                });
                sig.push_str(&format!(
                    "fn={}({}) distinct={} ignore_nulls={} order={:?} filter={:?};",
                    aggr.fun().name(),
                    args.join(","),
                    aggr.is_distinct(),
                    aggr.ignore_nulls(),
                    order_bys,
                    filter
                ));
            }
            sig.push(']');
            aggregates.push(sig);
        }
        Ok(TreeNodeRecursion::Continue)
    });
    (file_scans, aggregates)
}

fn remap_expr_column_names(
    expr: &Arc<dyn datafusion::physical_expr::PhysicalExpr>,
    schema: &SchemaRef,
) -> Arc<dyn datafusion::physical_expr::PhysicalExpr> {
    Arc::clone(expr)
        .transform_up(|e| {
            if let Some(col) = e.downcast_ref::<Column>()
                && let Some(field) = schema.fields().get(col.index())
                && field.name() != col.name()
            {
                return Ok(Transformed::yes(Arc::new(Column::new(
                    field.name(),
                    col.index(),
                ))));
            }
            Ok(Transformed::no(e))
        })
        .map(|t| t.data)
        .unwrap_or_else(|_| Arc::clone(expr))
}

fn remap_partitioning_column_names(
    partitioning: &Partitioning,
    schema: &SchemaRef,
) -> Partitioning {
    match partitioning {
        Partitioning::Hash(exprs, n) => {
            let remapped = exprs
                .iter()
                .map(|expr| remap_expr_column_names(expr, schema))
                .collect();
            Partitioning::Hash(remapped, *n)
        }
        other => other.clone(),
    }
}

fn remap_equivalence_properties(
    eq: &EquivalenceProperties,
    canon_schema: &SchemaRef,
) -> EquivalenceProperties {
    let remapped_orderings: Vec<LexOrdering> = eq
        .oeq_class()
        .iter()
        .filter_map(|ordering| {
            let exprs: Vec<PhysicalSortExpr> = ordering
                .iter()
                .map(|sort_expr| PhysicalSortExpr {
                    expr: remap_expr_column_names(&sort_expr.expr, canon_schema),
                    options: sort_expr.options,
                })
                .collect();
            LexOrdering::new(exprs)
        })
        .collect();
    EquivalenceProperties::new_with_orderings(Arc::clone(canon_schema), remapped_orderings)
}

fn build_stage_fingerprint(stage: &Stage, equiv_stage: &[usize]) -> StageFingerprint {
    let inputs: Vec<(usize, InputModeKey)> = stage
        .inputs
        .iter()
        .map(|input| (equiv_stage[input.stage], InputModeKey::from(input.mode)))
        .collect();
    let output_types: Vec<(DataType, bool)> = stage
        .plan
        .schema()
        .fields()
        .iter()
        .map(|f| (f.data_type().clone(), f.is_nullable()))
        .collect();
    let defined_aliases = collect_stage_defined_aliases(&stage.plan);
    let mut alias_map = HashMap::new();
    let raw_plan = DisplayableExecutionPlan::new(stage.plan.as_ref())
        .indent(true)
        .to_string();
    let raw_dist = stage.distribution.to_string();
    let plan_text = normalize_defined_aliases(&raw_plan, &defined_aliases, &mut alias_map);
    let distribution = normalize_defined_aliases(&raw_dist, &defined_aliases, &mut alias_map);
    let (file_scan_signatures, aggregate_signatures) =
        collect_structural_signatures(&stage.plan, &defined_aliases, &mut alias_map);
    StageFingerprint {
        inputs,
        mode: OutputModeKey::from(stage.mode),
        placement: stage.placement,
        group: stage.group.clone(),
        partitions: stage.plan.output_partitioning().partition_count(),
        distribution,
        output_types,
        file_scan_signatures,
        aggregate_signatures,
        plan_text,
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use datafusion::arrow::array::Int64Array;
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::common::{JoinType, NullEquality, ScalarValue};
    use datafusion::datasource::listing::PartitionedFile;
    use datafusion::datasource::memory::MemorySourceConfig;
    use datafusion::datasource::object_store::ObjectStoreUrl;
    use datafusion::datasource::physical_plan::{FileScanConfigBuilder, ParquetSource};
    use datafusion::functions_aggregate::min_max::max_udaf;
    use datafusion::functions_aggregate::sum::sum_udaf;
    use datafusion::physical_expr::aggregate::AggregateExprBuilder;
    use datafusion::physical_expr::{Partitioning, PhysicalSortExpr};
    use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode, PhysicalGroupBy};
    use datafusion::physical_plan::filter::FilterExec;
    use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};
    use datafusion::physical_plan::repartition::RepartitionExec;
    use datafusion::physical_plan::sorts::sort::SortExec;

    use super::*;
    use crate::job_graph::JobGraphOptions;

    fn storage_options() -> JobGraphOptions {
        JobGraphOptions {
            shuffle_backend: ShuffleBackendKind::Storage {
                path: None,
                max_file_size: 1024 * 1024,
                compression: crate::shuffle::ShuffleCompression::None,
            },
        }
    }

    fn flight_options() -> JobGraphOptions {
        JobGraphOptions {
            shuffle_backend: ShuffleBackendKind::Flight {
                compression: crate::shuffle::ShuffleCompression::None,
                connection_count: std::num::NonZeroUsize::new(1).unwrap(),
                initial_stream_window_size: None,
                initial_connection_window_size: None,
            },
        }
    }

    fn make_parquet_scan(schema: &SchemaRef, file_name: &str) -> Arc<dyn ExecutionPlan> {
        let parquet = Arc::new(ParquetSource::new(Arc::clone(schema)));
        let cfg = FileScanConfigBuilder::new(ObjectStoreUrl::local_filesystem(), parquet)
            .with_file(PartitionedFile::new(file_name.to_string(), 1024))
            .build();
        DataSourceExec::from_data_source(cfg)
    }

    fn make_cte_self_join_plan(
        rename_second_branch: bool,
    ) -> ExecutionResult<Arc<dyn ExecutionPlan>> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("v", DataType::Int64, false),
        ]));

        let make_branch =
            |alias_k: &str, alias_v: &str| -> ExecutionResult<Arc<dyn ExecutionPlan>> {
                let src = make_parquet_scan(&schema, "cte.parquet");
                let proj = Arc::new(ProjectionExec::try_new(
                    vec![
                        ProjectionExpr {
                            expr: Arc::new(Column::new("k", 0)),
                            alias: alias_k.to_string(),
                        },
                        ProjectionExpr {
                            expr: Arc::new(Column::new("v", 1)),
                            alias: alias_v.to_string(),
                        },
                    ],
                    src,
                )?);
                let repart = Arc::new(RepartitionExec::try_new(
                    proj,
                    Partitioning::Hash(vec![Arc::new(Column::new(alias_k, 0))], 4),
                )?);
                Ok(repart)
            };

        let left = make_branch("#29", "#32")?;
        let (rk, rv) = if rename_second_branch {
            ("#9", "#12")
        } else {
            ("#29", "#32")
        };
        let right = make_branch(rk, rv)?;
        let join = Arc::new(HashJoinExec::try_new(
            left,
            right,
            vec![(
                Arc::new(Column::new("#29", 0)),
                Arc::new(Column::new(rk, 0)),
            )],
            None,
            &JoinType::Inner,
            None,
            PartitionMode::Partitioned,
            NullEquality::NullEqualsNothing,
            false,
        )?);
        Ok(join)
    }

    #[test]
    fn deduplicates_identical_blocking_storage_stages_with_different_sail_aliases()
    -> ExecutionResult<()> {
        let plan = make_cte_self_join_plan(true)?;
        let expected_schema = plan.schema();
        let mut graph = JobGraph::try_new(plan, storage_options())?;
        let before = graph.stages().len();
        let removed = graph.deduplicate_blocking_stages()?;
        assert_eq!(removed, 2, "expected scan + blocking shuffle stages removed");
        assert_eq!(graph.stages().len(), before - 2);
        let final_stage = graph.stages().last().unwrap();
        assert_eq!(final_stage.plan.schema(), expected_schema);
        assert_eq!(final_stage.inputs.len(), 2);
        assert_eq!(final_stage.inputs[0].stage, final_stage.inputs[1].stage);
        // Verify dynamic filter planner does not over-filter the shared canonical stage.
        let extra = crate::dynamic_filter::plan_blocking_semi_join_filters(&mut graph, 0);
        assert!(
            extra.is_empty(),
            "shared CTE stage with 2 consumers must not receive a single-consumer runtime filter"
        );
        Ok(())
    }

    #[test]
    fn skips_deduplication_for_flight_shuffle() -> ExecutionResult<()> {
        let plan = make_cte_self_join_plan(false)?;
        let mut graph = JobGraph::try_new(plan, flight_options())?;
        let before = graph.stages().len();
        assert_eq!(graph.deduplicate_blocking_stages()?, 0);
        assert_eq!(graph.stages().len(), before);
        Ok(())
    }

    #[test]
    fn never_deduplicates_in_memory_sources_or_files_with_extensions() -> ExecutionResult<()> {
        // 1. In-memory sources with different row contents.
        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
        let b1 =
            RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(Int64Array::from(vec![1]))])
                .unwrap();
        let b2 =
            RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(Int64Array::from(vec![2]))])
                .unwrap();
        let left = Arc::new(RepartitionExec::try_new(
            MemorySourceConfig::try_new_exec(&[vec![b1]], Arc::clone(&schema), None)?,
            Partitioning::Hash(vec![Arc::new(Column::new("k", 0))], 4),
        )?);
        let right = Arc::new(RepartitionExec::try_new(
            MemorySourceConfig::try_new_exec(&[vec![b2]], Arc::clone(&schema), None)?,
            Partitioning::Hash(vec![Arc::new(Column::new("k", 0))], 4),
        )?);
        let join = Arc::new(HashJoinExec::try_new(
            left,
            right,
            vec![(
                Arc::new(Column::new("k", 0)),
                Arc::new(Column::new("k", 0)),
            )],
            None,
            &JoinType::Inner,
            None,
            PartitionMode::Partitioned,
            NullEquality::NullEqualsNothing,
            false,
        )?);
        let mut graph = JobGraph::try_new(join, storage_options())?;
        assert_eq!(graph.deduplicate_blocking_stages()?, 0);

        // 2. FileScanConfig carrying opaque `extensions` (e.g. deletion vectors).
        let make_ext_scan = || -> ExecutionResult<Arc<dyn ExecutionPlan>> {
            let parquet = Arc::new(ParquetSource::new(Arc::clone(&schema)));
            let mut pf = PartitionedFile::new("delta.parquet".to_string(), 1024);
            pf.extensions.insert(42usize);
            let cfg = FileScanConfigBuilder::new(ObjectStoreUrl::local_filesystem(), parquet)
                .with_file(pf)
                .build();
            Ok(Arc::new(RepartitionExec::try_new(
                DataSourceExec::from_data_source(cfg),
                Partitioning::Hash(vec![Arc::new(Column::new("k", 0))], 4),
            )?))
        };
        let ext_join = Arc::new(HashJoinExec::try_new(
            make_ext_scan()?,
            make_ext_scan()?,
            vec![(
                Arc::new(Column::new("k", 0)),
                Arc::new(Column::new("k", 0)),
            )],
            None,
            &JoinType::Inner,
            None,
            PartitionMode::Partitioned,
            NullEquality::NullEqualsNothing,
            false,
        )?);
        let mut ext_graph = JobGraph::try_new(ext_join, storage_options())?;
        assert_eq!(ext_graph.deduplicate_blocking_stages()?, 0);
        Ok(())
    }

    #[test]
    fn does_not_deduplicate_sum_vs_max_aggregates_with_sail_aliases() -> ExecutionResult<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("v", DataType::Int64, false),
        ]));
        let make_agg = |udaf: Arc<datafusion::logical_expr::AggregateUDF>,
                        alias: &str|
         -> ExecutionResult<Arc<dyn ExecutionPlan>> {
            let src = make_parquet_scan(&schema, "sales.parquet");
            let aggr_expr = AggregateExprBuilder::new(udaf, vec![Arc::new(Column::new("v", 1))])
                .schema(Arc::clone(&schema))
                .alias(alias)
                .build()?;
            let agg = Arc::new(AggregateExec::try_new(
                AggregateMode::Partial,
                PhysicalGroupBy::new_single(vec![(Arc::new(Column::new("k", 0)), "k".to_string())]),
                vec![Arc::new(aggr_expr)],
                vec![None],
                src,
                Arc::clone(&schema),
            )?);
            Ok(Arc::new(RepartitionExec::try_new(
                agg,
                Partitioning::Hash(vec![Arc::new(Column::new("k", 0))], 4),
            )?))
        };
        let join = Arc::new(HashJoinExec::try_new(
            make_agg(sum_udaf(), "#10")?,
            make_agg(max_udaf(), "#20")?,
            vec![(
                Arc::new(Column::new("k", 0)),
                Arc::new(Column::new("k", 0)),
            )],
            None,
            &JoinType::Inner,
            None,
            PartitionMode::Partitioned,
            NullEquality::NullEqualsNothing,
            false,
        )?);
        let mut graph = JobGraph::try_new(join, storage_options())?;
        assert_eq!(
            graph.deduplicate_blocking_stages()?,
            0,
            "sum(v) as #10 and max(v) as #20 must NOT be deduplicated"
        );
        Ok(())
    }

    #[test]
    fn does_not_deduplicate_parquet_files_differing_only_by_hash_number_in_path()
    -> ExecutionResult<()> {
        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
        let left = Arc::new(RepartitionExec::try_new(
            make_parquet_scan(&schema, "dir/#1.parquet"),
            Partitioning::Hash(vec![Arc::new(Column::new("k", 0))], 4),
        )?);
        let right = Arc::new(RepartitionExec::try_new(
            make_parquet_scan(&schema, "dir/#2.parquet"),
            Partitioning::Hash(vec![Arc::new(Column::new("k", 0))], 4),
        )?);
        let join = Arc::new(HashJoinExec::try_new(
            left,
            right,
            vec![(
                Arc::new(Column::new("k", 0)),
                Arc::new(Column::new("k", 0)),
            )],
            None,
            &JoinType::Inner,
            None,
            PartitionMode::Partitioned,
            NullEquality::NullEqualsNothing,
            false,
        )?);
        let mut graph = JobGraph::try_new(join, storage_options())?;
        assert_eq!(
            graph.deduplicate_blocking_stages()?,
            0,
            "files #1.parquet and #2.parquet must NOT be deduplicated"
        );
        Ok(())
    }

    #[test]
    fn preserves_output_ordering_when_rewriting_sorted_consumer_stage_input() -> ExecutionResult<()>
    {
        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
        let make_sorted = |alias: &str| -> ExecutionResult<Arc<dyn ExecutionPlan>> {
            let src = make_parquet_scan(&schema, "sorted.parquet");
            let proj = Arc::new(ProjectionExec::try_new(
                vec![ProjectionExpr {
                    expr: Arc::new(Column::new("k", 0)),
                    alias: alias.to_string(),
                }],
                src,
            )?);
            let sort = Arc::new(SortExec::new(
                LexOrdering::new(vec![PhysicalSortExpr {
                    expr: Arc::new(Column::new(alias, 0)),
                    options: Default::default(),
                }])
                .unwrap(),
                proj,
            ));
            Ok(Arc::new(RepartitionExec::try_new(
                sort,
                Partitioning::Hash(vec![Arc::new(Column::new(alias, 0))], 4),
            )?))
        };
        let join = Arc::new(HashJoinExec::try_new(
            make_sorted("#1")?,
            make_sorted("#2")?,
            vec![(
                Arc::new(Column::new("#1", 0)),
                Arc::new(Column::new("#2", 0)),
            )],
            None,
            &JoinType::Inner,
            None,
            PartitionMode::Partitioned,
            NullEquality::NullEqualsNothing,
            false,
        )?);
        let mut graph = JobGraph::try_new(join, storage_options())?;
        let removed = graph.deduplicate_blocking_stages()?;
        assert_eq!(removed, 2);
        // Verify renamed right child preserves non-empty schema and valid plan structure.
        let final_stage = graph.stages().last().unwrap();
        assert_eq!(final_stage.plan.schema().fields().len(), 2);
        Ok(())
    }

    #[test]
    fn does_not_deduplicate_stages_with_different_filter_predicates() -> ExecutionResult<()> {
        use datafusion::logical_expr::Operator;
        use datafusion::physical_expr::expressions::{BinaryExpr, Literal};

        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));

        let make_filtered = |val: i64| -> ExecutionResult<Arc<dyn ExecutionPlan>> {
            let src = make_parquet_scan(&schema, "cte.parquet");
            let pred = Arc::new(BinaryExpr::new(
                Arc::new(Column::new("k", 0)),
                Operator::Eq,
                Arc::new(Literal::new(ScalarValue::Int64(Some(val)))),
            ));
            let filt = Arc::new(FilterExec::try_new(pred, src)?);
            Ok(Arc::new(RepartitionExec::try_new(
                filt,
                Partitioning::Hash(vec![Arc::new(Column::new("k", 0))], 4),
            )?))
        };

        let join = Arc::new(HashJoinExec::try_new(
            make_filtered(1)?,
            make_filtered(2)?,
            vec![(
                Arc::new(Column::new("k", 0)),
                Arc::new(Column::new("k", 0)),
            )],
            None,
            &JoinType::Inner,
            None,
            PartitionMode::Partitioned,
            NullEquality::NullEqualsNothing,
            false,
        )?);
        let mut graph = JobGraph::try_new(join, storage_options())?;
        assert_eq!(graph.deduplicate_blocking_stages()?, 0);
        Ok(())
    }
}
