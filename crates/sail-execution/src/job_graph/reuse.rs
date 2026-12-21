// SPDX-License-Identifier: Apache-2.0

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, SchemaRef};
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::datasource::physical_plan::{FileScanConfig, FileSource, ParquetSource};
use datafusion::datasource::source::DataSourceExec;
use datafusion::logical_expr::Operator;
use datafusion::physical_expr::expressions::{BinaryExpr, Column, DynamicFilterPhysicalExpr};
use datafusion::physical_expr::projection::ProjectionExprs;
use datafusion::physical_expr::{
    EquivalenceProperties, LexOrdering, Partitioning, PhysicalExpr, PhysicalSortExpr,
};
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode};
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::coop::CooperativeExec;
use datafusion::physical_plan::display::DisplayableExecutionPlan;
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::physical_plan::filter::{FilterExec, FilterExecBuilder};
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
use crate::job_graph::{InputMode, JobGraph, OutputDistribution, OutputMode, Stage, TaskPlacement};
use crate::plan::{RuntimeFilterCollectExec, StageInputExec};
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

fn file_extensions_are_safe(f: &datafusion::datasource::listing::PartitionedFile) -> bool {
    f.extensions.is_empty()
        || (f.extensions.len() == 1
            && f.extensions
                .get::<sail_common_datafusion::scan::ParquetScanMetadata>()
                .is_some())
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
                        .all(|fg| fg.files().iter().all(file_extensions_are_safe))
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
            for field in ds.schema().fields() {
                if is_sail_anonymous_alias(field.name()) {
                    aliases.insert(field.name().clone());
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
        let prev_is_ident = i > 0 && (bytes[i - 1].is_ascii_alphanumeric() || bytes[i - 1] == b'_');
        if bytes[i] == b'#'
            && !prev_is_ident
            && i + 1 < bytes.len()
            && bytes[i + 1].is_ascii_digit()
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
                let filter =
                    agg.filter_expr().get(i).and_then(|f| f.as_ref()).map(|f| {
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

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct SubsumedParquetKey {
    file_sig: String,
    projected_table_cols: Vec<usize>,
    hash_key_cols: Vec<usize>,
    hash_channels: usize,
    scan_placement: TaskPlacement,
    scan_group: String,
    scan_partitions: usize,
    blocking_placement: TaskPlacement,
    blocking_group: String,
    blocking_distribution: String,
    runtime_filters: Vec<(usize, String, String)>,
}

struct SubsumedParquetCandidate {
    scan_stage: usize,
    blocking_stage: usize,
    key: SubsumedParquetKey,
    static_preds: Vec<Arc<dyn PhysicalExpr>>,
    runtime_filter_ids: Vec<u64>,
}

fn peel_cooperative(mut plan: &Arc<dyn ExecutionPlan>) -> &Arc<dyn ExecutionPlan> {
    while let Some(coop) = plan.downcast_ref::<CooperativeExec>() {
        plan = coop.input();
    }
    plan
}

fn split_and_predicates(
    expr: &Arc<dyn PhysicalExpr>,
    runtime_filter_map: &HashMap<u64, (usize, String, String)>,
    static_preds: &mut Vec<Arc<dyn PhysicalExpr>>,
    runtime_filters: &mut Vec<(usize, String, String)>,
    runtime_filter_ids: &mut Vec<u64>,
) -> bool {
    if let Some(bin) = expr.downcast_ref::<BinaryExpr>()
        && *bin.op() == Operator::And
    {
        return split_and_predicates(
            bin.left(),
            runtime_filter_map,
            static_preds,
            runtime_filters,
            runtime_filter_ids,
        ) && split_and_predicates(
            bin.right(),
            runtime_filter_map,
            static_preds,
            runtime_filters,
            runtime_filter_ids,
        );
    }
    if let Some(df) = expr.downcast_ref::<DynamicFilterPhysicalExpr>() {
        if let Some(id) = df.expression_id()
            && let Some(spec) = runtime_filter_map.get(&id)
        {
            runtime_filters.push(spec.clone());
            runtime_filter_ids.push(id);
        }
        return true;
    }
    let mut ok = true;
    let res = expr.apply(|sub| {
        if sub.is_volatile_node() || sub.downcast_ref::<DynamicFilterPhysicalExpr>().is_some() {
            ok = false;
            return Ok(TreeNodeRecursion::Stop);
        }
        Ok(TreeNodeRecursion::Continue)
    });
    if res.is_err() || !ok {
        return false;
    }
    static_preds.push(Arc::clone(expr));
    true
}

impl JobGraph {
    /// Merges filtered `Blocking` Parquet scan stages into an unfiltered twin scanning the exact
    /// same Parquet files with the same projected columns, hash distribution, and runtime Bloom
    /// filters (e.g. TPC-H Q21's `l2` and `l3` scans of `lineitem`).
    ///
    /// Runs AFTER `plan_blocking_semi_join_filters` so runtime Bloom filters are verified
    /// identical before merging. The shared scan appends one boolean flag column per merged
    /// filtered consumer (`__sail_subsumed_pred_<i>`), adding only 1 bit per surviving row to the
    /// shuffle stream while eliminating an entire duplicate scan of the Parquet dataset.
    pub fn merge_subsumed_parquet_blocking_stages(
        &mut self,
        extra_stage_deps: &mut Vec<(usize, usize)>,
    ) -> ExecutionResult<usize> {
        if !matches!(
            self.options.shuffle_backend,
            ShuffleBackendKind::Storage { .. }
        ) || !self.range_shuffles.is_empty()
            || self.stages.len() < 4
        {
            return Ok(0);
        }

        // Index all cross-blocking RuntimeFilterCollectExec specs by filter_id.
        let mut runtime_filter_map: HashMap<u64, (usize, String, String)> = HashMap::new();
        for (s, stage) in self.stages.iter().enumerate() {
            let _ = stage.plan.apply(|node| {
                if let Some(rfc) = node.downcast_ref::<RuntimeFilterCollectExec>() {
                    for spec in rfc.specs() {
                        runtime_filter_map.insert(
                            spec.filter_id,
                            (
                                s,
                                spec.build_key_expr.to_string(),
                                spec.probe_key_expr.to_string(),
                            ),
                        );
                    }
                }
                Ok(TreeNodeRecursion::Continue)
            });
        }

        // Count direct consumers of every stage so we only merge scan stages owned solely by
        // their blocking shuffle stage.
        let num_stages = self.stages.len();
        let mut direct_consumers = vec![0usize; num_stages];
        for stage in &self.stages {
            for input in &stage.inputs {
                direct_consumers[input.stage] += 1;
            }
        }

        let mut candidates: Vec<SubsumedParquetCandidate> = Vec::new();
        for b_idx in 0..num_stages {
            let b_stage = &self.stages[b_idx];
            if !matches!(b_stage.mode, OutputMode::Blocking)
                || b_stage.inputs.len() != 1
                || !matches!(b_stage.inputs[0].mode, InputMode::Shuffle)
                || !peel_cooperative(&b_stage.plan).is::<StageInputExec<usize>>()
            {
                continue;
            }
            let s_idx = b_stage.inputs[0].stage;
            if direct_consumers[s_idx] != 1 {
                continue;
            }
            let s_stage = &self.stages[s_idx];
            if !matches!(s_stage.mode, OutputMode::Pipelined) || !s_stage.inputs.is_empty() {
                continue;
            }
            let OutputDistribution::Hash { keys, channels } = &s_stage.distribution else {
                continue;
            };
            let Some(ds) = peel_cooperative(&s_stage.plan).downcast_ref::<DataSourceExec>() else {
                continue;
            };
            if ds.fetch().is_some() {
                continue;
            }
            let Some((file_scan, parquet)) = ds.downcast_to_file_source::<ParquetSource>() else {
                continue;
            };
            if file_scan.limit.is_some()
                || !file_scan
                    .file_groups
                    .iter()
                    .all(|fg| fg.files().iter().all(file_extensions_are_safe))
            {
                continue;
            }
            let Some(proj) = parquet.projection() else {
                continue;
            };
            let Some(projected_table_cols): Option<Vec<usize>> = proj
                .iter()
                .map(|pe| pe.expr.downcast_ref::<Column>().map(|c| c.index()))
                .collect()
            else {
                continue;
            };
            let Some(hash_key_cols): Option<Vec<usize>> = keys
                .iter()
                .map(|k| {
                    k.downcast_ref::<Column>()
                        .and_then(|c| projected_table_cols.get(c.index()).copied())
                })
                .collect()
            else {
                continue;
            };

            let mut static_preds = Vec::new();
            let mut runtime_filters = Vec::new();
            let mut runtime_filter_ids = Vec::new();
            if let Some(filter) = parquet.filter()
                && !split_and_predicates(
                    &filter,
                    &runtime_filter_map,
                    &mut static_preds,
                    &mut runtime_filters,
                    &mut runtime_filter_ids,
                )
            {
                continue;
            }
            runtime_filters.sort();

            let mut file_sig = format!(
                "url={};comp={:?};opts={:?};pcols={:?};files=[",
                file_scan.object_store_url,
                file_scan.file_compression_type,
                parquet.table_parquet_options(),
                file_scan.table_partition_cols(),
            );
            for fg in &file_scan.file_groups {
                file_sig.push('[');
                for f in fg.files() {
                    file_sig.push_str(&format!(
                        "{}:{}:{:?}:{:?}:{:?}:{:?};",
                        f.object_meta.location,
                        f.object_meta.size,
                        f.object_meta.e_tag,
                        f.object_meta.version,
                        f.range,
                        f.partition_values,
                    ));
                }
                file_sig.push(']');
            }
            file_sig.push_str("];schema=[");
            for field in file_scan.file_schema().fields() {
                file_sig.push_str(&format!(
                    "{}:{}:{};",
                    field.name(),
                    field.data_type(),
                    field.is_nullable()
                ));
            }
            file_sig.push(']');

            candidates.push(SubsumedParquetCandidate {
                scan_stage: s_idx,
                blocking_stage: b_idx,
                key: SubsumedParquetKey {
                    file_sig,
                    projected_table_cols,
                    hash_key_cols,
                    hash_channels: *channels,
                    scan_placement: s_stage.placement,
                    scan_group: s_stage.group.clone(),
                    scan_partitions: s_stage.plan.output_partitioning().partition_count(),
                    blocking_placement: b_stage.placement,
                    blocking_group: b_stage.group.clone(),
                    blocking_distribution: b_stage.distribution.to_string(),
                    runtime_filters,
                },
                static_preds,
                runtime_filter_ids,
            });
        }

        // Group candidates by identical key.
        let mut groups: HashMap<SubsumedParquetKey, Vec<usize>> = HashMap::new();
        for (i, c) in candidates.iter().enumerate() {
            groups.entry(c.key.clone()).or_default().push(i);
        }

        // Map: base_blocking_stage -> (base_scan_stage, Vec<(sub_scan, sub_blocking, pred_expr, dead_filter_ids)>)
        #[allow(clippy::type_complexity)]
        let mut merges: HashMap<
            usize,
            (usize, Vec<(usize, usize, Arc<dyn PhysicalExpr>, Vec<u64>)>),
        > = HashMap::new();

        for indices in groups.values() {
            if indices.len() < 2 {
                continue;
            }
            let Some(&base_i) = indices
                .iter()
                .find(|&&i| candidates[i].static_preds.is_empty())
            else {
                continue;
            };
            let base = &candidates[base_i];
            for &sub_i in indices {
                if sub_i == base_i || candidates[sub_i].static_preds.is_empty() {
                    continue;
                }
                let sub = &candidates[sub_i];
                // Ensure `base.blocking_stage` precedes every consumer of `sub.blocking_stage`
                // so topological stage order is preserved.
                let topo_ok = self.stages.iter().enumerate().all(|(cs, st)| {
                    !st.inputs.iter().any(|inp| inp.stage == sub.blocking_stage)
                        || base.blocking_stage < cs
                });
                if !topo_ok {
                    continue;
                }
                let mut pred = Arc::clone(&sub.static_preds[0]);
                for p in &sub.static_preds[1..] {
                    pred = Arc::new(BinaryExpr::new(pred, Operator::And, Arc::clone(p)));
                }
                merges
                    .entry(base.blocking_stage)
                    .or_insert_with(|| (base.scan_stage, Vec::new()))
                    .1
                    .push((
                        sub.scan_stage,
                        sub.blocking_stage,
                        pred,
                        sub.runtime_filter_ids.clone(),
                    ));
            }
        }

        if merges.is_empty() {
            return Ok(0);
        }

        // Apply merges: extend each base scan & blocking stage with boolean predicate flag(s),
        // redirect sub consumers, and drop merged sub stages + duplicate RuntimeFilterSpecs.
        let mut base_orig_col_count: HashMap<usize, usize> = HashMap::new();
        // sub_blocking -> (base_blocking, pred_col_idx, sub_expected_schema)
        let mut sub_redirect: HashMap<usize, (usize, usize, SchemaRef)> = HashMap::new();
        let mut dead_stages: HashSet<usize> = HashSet::new();
        let mut dead_filter_ids: HashSet<u64> = HashSet::new();

        for (&base_b, (base_s, subs)) in &merges {
            let s_was_coop = self.stages[*base_s].plan.is::<CooperativeExec>();
            let ds = peel_cooperative(&self.stages[*base_s].plan)
                .downcast_ref::<DataSourceExec>()
                .ok_or_else(|| {
                    ExecutionError::InternalError("expected DataSourceExec in base scan".into())
                })?;
            let (file_scan, parquet) =
                ds.downcast_to_file_source::<ParquetSource>()
                    .ok_or_else(|| {
                        ExecutionError::InternalError("expected ParquetSource in base scan".into())
                    })?;
            let orig_proj = parquet.projection().ok_or_else(|| {
                ExecutionError::InternalError("expected projection in base ParquetSource".into())
            })?;
            let orig_len = orig_proj.iter().count();
            base_orig_col_count.insert(base_b, orig_len);

            let mut new_exprs: Vec<ProjectionExpr> = orig_proj.iter().cloned().collect();
            for (k, (sub_s, sub_b, pred, fids)) in subs.iter().enumerate() {
                let pred_col_idx = orig_len + k;
                new_exprs.push(ProjectionExpr {
                    expr: Arc::clone(pred),
                    alias: format!("__sail_subsumed_pred_{k}"),
                });
                sub_redirect.insert(
                    *sub_b,
                    (base_b, pred_col_idx, self.stages[*sub_b].plan.schema()),
                );
                dead_stages.insert(*sub_s);
                dead_stages.insert(*sub_b);
                dead_filter_ids.extend(fids.iter().copied());
            }

            let mut new_pq = ParquetSource::new(parquet.table_schema().clone())
                .with_table_parquet_options(parquet.table_parquet_options().clone());
            if let Some(filter) = parquet.filter() {
                new_pq = new_pq.with_predicate(filter);
            }
            let Some(new_fs) = new_pq.try_pushdown_projection(&ProjectionExprs::new(new_exprs))?
            else {
                return Err(ExecutionError::InternalError(
                    "ParquetSource rejected subsumed projection pushdown".into(),
                ));
            };
            let mut new_file_scan = file_scan.clone();
            new_file_scan.file_source = new_fs;
            let new_ds = DataSourceExec::from_data_source(new_file_scan);
            let new_base_schema = new_ds.schema();
            self.stages[*base_s].plan = if s_was_coop {
                Arc::new(CooperativeExec::new(new_ds))
            } else {
                new_ds
            };

            // Update `base_b` StageInputExec schema to include the appended boolean column(s).
            let b_was_coop = self.stages[base_b].plan.is::<CooperativeExec>();
            let b_input = peel_cooperative(&self.stages[base_b].plan)
                .downcast_ref::<StageInputExec<usize>>()
                .ok_or_else(|| {
                    ExecutionError::InternalError("expected StageInputExec in base blocking".into())
                })?;
            let new_eq = EquivalenceProperties::new(Arc::clone(&new_base_schema));
            let new_props = b_input
                .properties()
                .as_ref()
                .clone()
                .with_eq_properties(new_eq);
            let new_b_plan: Arc<dyn ExecutionPlan> =
                Arc::new(StageInputExec::new(*b_input.input(), Arc::new(new_props)));
            self.stages[base_b].plan = if b_was_coop {
                Arc::new(CooperativeExec::new(new_b_plan))
            } else {
                new_b_plan
            };
        }

        // Rewrite consumer stages referencing either `base_b` (strip extra flag cols) or `sub_b`
        // (redirect to `base_b`, filter by flag col, rename back to `sub_b`'s expected schema).
        let base_schemas: HashMap<usize, SchemaRef> = merges
            .keys()
            .map(|&b| (b, self.stages[b].plan.schema()))
            .collect();

        for s in 0..num_stages {
            if dead_stages.contains(&s) {
                continue;
            }
            // Strip dead duplicate RuntimeFilterSpecs from build stages.
            if !dead_filter_ids.is_empty() {
                self.stages[s].plan = Arc::clone(&self.stages[s].plan)
                    .transform_up(|node| {
                        let Some(rfc) = node.downcast_ref::<RuntimeFilterCollectExec>() else {
                            return Ok(Transformed::no(node));
                        };
                        let kept: Vec<_> = rfc
                            .specs()
                            .iter()
                            .filter(|sp| !dead_filter_ids.contains(&sp.filter_id))
                            .cloned()
                            .collect();
                        if kept.len() == rfc.specs().len() {
                            return Ok(Transformed::no(node));
                        }
                        if kept.is_empty() {
                            return Ok(Transformed::yes(Arc::clone(rfc.input())));
                        }
                        Ok(Transformed::yes(Arc::new(RuntimeFilterCollectExec::new(
                            Arc::clone(rfc.input()),
                            kept,
                        ))))
                    })?
                    .data;
            }

            // Determine per-input rewrite action for this consumer stage.
            enum InputRewrite {
                StripFlags {
                    base_schema: SchemaRef,
                    orig_cols: usize,
                },
                FilterAndRename {
                    base_schema: SchemaRef,
                    pred_col_idx: usize,
                    expected_schema: SchemaRef,
                },
            }
            let mut rewrites: HashMap<usize, InputRewrite> = HashMap::new();
            for (input_idx, input) in self.stages[s].inputs.iter_mut().enumerate() {
                if let Some((base_b, pred_col_idx, expected_schema)) =
                    sub_redirect.get(&input.stage)
                {
                    input.stage = *base_b;
                    rewrites.insert(
                        input_idx,
                        InputRewrite::FilterAndRename {
                            base_schema: Arc::clone(&base_schemas[base_b]),
                            pred_col_idx: *pred_col_idx,
                            expected_schema: Arc::clone(expected_schema),
                        },
                    );
                } else if let Some(&orig_cols) = base_orig_col_count.get(&input.stage) {
                    rewrites.insert(
                        input_idx,
                        InputRewrite::StripFlags {
                            base_schema: Arc::clone(&base_schemas[&input.stage]),
                            orig_cols,
                        },
                    );
                }
            }
            if rewrites.is_empty() {
                continue;
            }
            self.stages[s].plan = Arc::clone(&self.stages[s].plan)
                .transform_up(|node| {
                    let Some(si) = node.downcast_ref::<StageInputExec<usize>>() else {
                        return Ok(Transformed::no(node));
                    };
                    let Some(action) = rewrites.get(si.input()) else {
                        return Ok(Transformed::no(node));
                    };
                    match action {
                        InputRewrite::StripFlags {
                            base_schema,
                            orig_cols,
                        } => {
                            let new_props = si.properties().as_ref().clone().with_eq_properties(
                                EquivalenceProperties::new(Arc::clone(base_schema)),
                            );
                            let new_si: Arc<dyn ExecutionPlan> =
                                Arc::new(StageInputExec::new(*si.input(), Arc::new(new_props)));
                            let proj_exprs: Vec<ProjectionExpr> = (0..*orig_cols)
                                .map(|i| {
                                    let name = base_schema.field(i).name().clone();
                                    ProjectionExpr {
                                        expr: Arc::new(Column::new(&name, i)),
                                        alias: name,
                                    }
                                })
                                .collect();
                            Ok(Transformed::yes(Arc::new(ProjectionExec::try_new(
                                proj_exprs, new_si,
                            )?)))
                        }
                        InputRewrite::FilterAndRename {
                            base_schema,
                            pred_col_idx,
                            expected_schema,
                        } => {
                            let new_part = remap_partitioning_column_names(
                                si.properties().output_partitioning(),
                                base_schema,
                            );
                            let new_props = si
                                .properties()
                                .as_ref()
                                .clone()
                                .with_partitioning(new_part)
                                .with_eq_properties(EquivalenceProperties::new(Arc::clone(
                                    base_schema,
                                )));
                            let new_si: Arc<dyn ExecutionPlan> =
                                Arc::new(StageInputExec::new(*si.input(), Arc::new(new_props)));
                            let pred_field = base_schema.field(*pred_col_idx);
                            let filter_exec: Arc<dyn ExecutionPlan> =
                                Arc::new(FilterExec::try_new(
                                    Arc::new(Column::new(pred_field.name(), *pred_col_idx)),
                                    new_si,
                                )?);
                            let proj_exprs: Vec<ProjectionExpr> = expected_schema
                                .fields()
                                .iter()
                                .enumerate()
                                .map(|(i, dst)| {
                                    let src = base_schema.field(i);
                                    ProjectionExpr {
                                        expr: Arc::new(Column::new(src.name(), i)),
                                        alias: dst.name().clone(),
                                    }
                                })
                                .collect();
                            Ok(Transformed::yes(Arc::new(ProjectionExec::try_new(
                                proj_exprs,
                                filter_exec,
                            )?)))
                        }
                    }
                })?
                .data;
        }

        // Compact stage indices and remap `extra_stage_deps`.
        let mut old_to_new: Vec<Option<usize>> = vec![None; num_stages];
        let mut next_idx = 0usize;
        for s in 0..num_stages {
            if !dead_stages.contains(&s) {
                old_to_new[s] = Some(next_idx);
                next_idx += 1;
            }
        }
        let mut new_stages = Vec::with_capacity(next_idx);
        for (old_s, mut stage) in self.stages.drain(..).enumerate() {
            if dead_stages.contains(&old_s) {
                continue;
            }
            for input in &mut stage.inputs {
                input.stage = old_to_new[input.stage].ok_or_else(|| {
                    ExecutionError::InternalError(format!(
                        "stage {old_s} references pruned stage {}",
                        input.stage
                    ))
                })?;
            }
            new_stages.push(stage);
        }
        self.stages = new_stages;

        let remapped_deps: Vec<(usize, usize)> = extra_stage_deps
            .iter()
            .filter_map(|&(b, p)| Some((old_to_new[b]?, old_to_new[p]?)))
            .collect();
        *extra_stage_deps = remapped_deps;

        let removed = dead_stages.len();
        debug!(
            "merged subsumed Parquet blocking stage(s): removed {} stage(s) ({} -> {} total stages)",
            removed,
            num_stages,
            self.stages.len()
        );
        Ok(removed)
    }

    /// Collapses `Partial Aggregate -> Blocking Shuffle -> FinalPartitioned Aggregate + HAVING`
    /// into `SinglePartitioned Aggregate + HAVING -> Blocking Shuffle` when Parquet row-group
    /// `[min, max]` statistics (with `null_count == 0`) prove that at least one integer group-by
    /// key is strictly disjoint across all scan partitions.
    ///
    /// Runs BEFORE `plan_blocking_semi_join_filters` so the tiny post-HAVING blocking stage can
    /// also push cross-stage Bloom filters into downstream large tables (e.g. TPC-H Q18 `orders`).
    pub fn collapse_disjoint_key_having_aggregates(&mut self) -> ExecutionResult<usize> {
        let num_stages = self.stages.len();
        if num_stages < 3 {
            return Ok(0);
        }

        // Count direct consumers per stage so we only rewrite exclusive Partial -> Blocking ->
        // FinalPartitioned pipelines.
        let mut direct_consumers = vec![0usize; num_stages];
        for stage in &self.stages {
            for input in &stage.inputs {
                direct_consumers[input.stage] += 1;
            }
        }

        let mut collapsed = 0usize;
        for b_idx in 0..num_stages {
            if direct_consumers[b_idx] != 1 {
                continue;
            }
            let (p_idx, b_plan_is_input) = {
                let b_stage = &self.stages[b_idx];
                if !matches!(b_stage.mode, OutputMode::Blocking)
                    || b_stage.inputs.len() != 1
                    || !matches!(b_stage.inputs[0].mode, InputMode::Shuffle)
                {
                    continue;
                }
                (
                    b_stage.inputs[0].stage,
                    peel_cooperative(&b_stage.plan).is::<StageInputExec<usize>>(),
                )
            };
            if !b_plan_is_input || direct_consumers[p_idx] != 1 {
                continue;
            }

            // Check producer stage `p_idx`: `AggregateExec(Partial)` over `DataSourceExec(ParquetSource)`
            // with Hash distribution and a partition-disjoint integer group-by key.
            let (single_agg, orig_hash_keys, hash_channels) = {
                let p_stage = &self.stages[p_idx];
                if !matches!(p_stage.mode, OutputMode::Pipelined) || !p_stage.inputs.is_empty() {
                    continue;
                }
                let OutputDistribution::Hash { keys, channels } = &p_stage.distribution else {
                    continue;
                };
                let Some(partial) = peel_cooperative(&p_stage.plan).downcast_ref::<AggregateExec>()
                else {
                    continue;
                };
                if *partial.mode() != AggregateMode::Partial
                    || partial.limit_options().is_some()
                    || partial.group_expr().groups().len() > 1
                {
                    continue;
                }
                let Some(ds) = peel_cooperative(partial.input()).downcast_ref::<DataSourceExec>()
                else {
                    continue;
                };
                if ds.fetch().is_some() {
                    continue;
                }
                let Some((file_scan, parquet)) = ds.downcast_to_file_source::<ParquetSource>()
                else {
                    continue;
                };
                if file_scan.limit.is_some() {
                    continue;
                }
                let Some(proj) = parquet.projection() else {
                    continue;
                };
                let mut found_disjoint = false;
                for (gby_expr, _) in partial.group_expr().expr() {
                    let Some(col) = gby_expr.downcast_ref::<Column>() else {
                        continue;
                    };
                    let Some(pe) = proj.iter().nth(col.index()) else {
                        continue;
                    };
                    let Some(table_col) = pe.expr.downcast_ref::<Column>() else {
                        continue;
                    };
                    if parquet_scan_is_disjoint_on_col(file_scan, table_col.index()) {
                        found_disjoint = true;
                        break;
                    }
                }
                if !found_disjoint {
                    continue;
                }
                let single = Arc::new(AggregateExec::try_new(
                    AggregateMode::SinglePartitioned,
                    partial.group_expr().clone(),
                    partial.aggr_expr().to_vec(),
                    partial.filter_expr().to_vec(),
                    Arc::clone(partial.input()),
                    partial.input_schema(),
                )?);
                (single, keys.clone(), *channels)
            };

            // Find the sole consumer stage `c_idx` reading `b_idx` via Forward and look for
            // `FilterExec(HAVING) <- AggregateExec(FinalPartitioned) <- StageInputExec(input_idx)`.
            let Some((c_idx, c_input_idx)) = self.stages.iter().enumerate().find_map(|(cs, st)| {
                st.inputs.iter().enumerate().find_map(|(ii, inp)| {
                    (inp.stage == b_idx && matches!(inp.mode, InputMode::Forward))
                        .then_some((cs, ii))
                })
            }) else {
                continue;
            };

            // Ensure `c_input_idx` is referenced by exactly one `StageInputExec` in `c_idx`
            // (after `deduplicate_blocking_stages`, a stage may reference the same input twice).
            let mut input_ref_count = 0usize;
            let _ = self.stages[c_idx].plan.apply(|node| {
                if let Some(si) = node.downcast_ref::<StageInputExec<usize>>()
                    && *si.input() == c_input_idx
                {
                    input_ref_count += 1;
                }
                Ok(TreeNodeRecursion::Continue)
            });
            if input_ref_count != 1 {
                continue;
            }

            struct MatchedHaving {
                predicate: Arc<dyn PhysicalExpr>,
                projection: Option<Vec<usize>>,
                schema: SchemaRef,
            }
            let mut matched_filter: Option<MatchedHaving> = None;
            let rewritten_c = Arc::clone(&self.stages[c_idx].plan)
                .transform_up(|node| {
                    if matched_filter.is_some() {
                        return Ok(Transformed::no(node));
                    }
                    let Some(filter) = node.downcast_ref::<FilterExec>() else {
                        return Ok(Transformed::no(node));
                    };
                    let Some(final_agg) = filter.input().downcast_ref::<AggregateExec>() else {
                        return Ok(Transformed::no(node));
                    };
                    if *final_agg.mode() != AggregateMode::FinalPartitioned
                        || final_agg.limit_options().is_some()
                        || final_agg.schema() != single_agg.schema()
                    {
                        return Ok(Transformed::no(node));
                    }
                    let Some(si) = final_agg.input().downcast_ref::<StageInputExec<usize>>() else {
                        return Ok(Transformed::no(node));
                    };
                    if *si.input() != c_input_idx {
                        return Ok(Transformed::no(node));
                    }
                    let filter_out_schema = filter.schema();
                    let remapped_keys: Option<Vec<Arc<dyn PhysicalExpr>>> = orig_hash_keys
                        .iter()
                        .map(|key| {
                            let col = key.downcast_ref::<Column>()?;
                            let out_idx = match filter.projection() {
                                None => col.index(),
                                Some(indices) => {
                                    indices.iter().position(|&src| src == col.index())?
                                }
                            };
                            let field = filter_out_schema.fields().get(out_idx)?;
                            Some(
                                Arc::new(Column::new(field.name(), out_idx))
                                    as Arc<dyn PhysicalExpr>,
                            )
                        })
                        .collect();
                    let Some(remapped_keys) = remapped_keys else {
                        return Ok(Transformed::no(node));
                    };

                    matched_filter = Some(MatchedHaving {
                        predicate: Arc::clone(filter.predicate()),
                        projection: filter.projection().as_ref().map(|p| p.to_vec()),
                        schema: Arc::clone(&filter_out_schema),
                    });
                    let new_props = si
                        .properties()
                        .as_ref()
                        .clone()
                        .with_partitioning(Partitioning::Hash(remapped_keys, hash_channels))
                        .with_eq_properties(EquivalenceProperties::new(filter_out_schema));
                    Ok(Transformed::yes(Arc::new(StageInputExec::new(
                        c_input_idx,
                        Arc::new(new_props),
                    ))))
                })?
                .data;

            let Some(MatchedHaving {
                predicate,
                projection,
                schema: filter_out_schema,
            }) = matched_filter
            else {
                continue;
            };

            // Remap producer's OutputDistribution keys through `projection`.
            let remapped_dist_keys: Vec<Arc<dyn PhysicalExpr>> = orig_hash_keys
                .iter()
                .filter_map(|key| {
                    let col = key.downcast_ref::<Column>()?;
                    let out_idx = match &projection {
                        None => col.index(),
                        Some(indices) => indices.iter().position(|&src| src == col.index())?,
                    };
                    let field = filter_out_schema.fields().get(out_idx)?;
                    Some(Arc::new(Column::new(field.name(), out_idx)) as Arc<dyn PhysicalExpr>)
                })
                .collect();
            if remapped_dist_keys.len() != orig_hash_keys.len() {
                continue;
            }

            let new_p_filter = FilterExecBuilder::new(predicate, single_agg)
                .apply_projection(projection)?
                .build()?;
            let new_p_plan: Arc<dyn ExecutionPlan> = Arc::new(new_p_filter);

            // Update blocking stage `b_idx` StageInputExec properties to match `filter_out_schema`.
            let b_si = peel_cooperative(&self.stages[b_idx].plan)
                .downcast_ref::<StageInputExec<usize>>()
                .ok_or_else(|| {
                    ExecutionError::InternalError("expected StageInputExec in blocking stage".into())
                })?;
            let new_b_props = b_si
                .properties()
                .as_ref()
                .clone()
                .with_partitioning(Partitioning::Hash(
                    remapped_dist_keys.clone(),
                    hash_channels,
                ))
                .with_eq_properties(EquivalenceProperties::new(Arc::clone(&filter_out_schema)));
            let new_b_plan: Arc<dyn ExecutionPlan> =
                Arc::new(StageInputExec::new(*b_si.input(), Arc::new(new_b_props)));

            self.stages[p_idx].plan = new_p_plan;
            self.stages[p_idx].distribution = OutputDistribution::Hash {
                keys: remapped_dist_keys,
                channels: hash_channels,
            };
            self.stages[b_idx].plan = new_b_plan;
            self.stages[c_idx].plan = rewritten_c;
            collapsed += 1;
            debug!(
                "collapse_disjoint_key_having_aggregates: collapsed producer stage {p_idx} -> blocking {b_idx} -> consumer {c_idx} into SinglePartitioned+HAVING"
            );
        }
        Ok(collapsed)
    }

    /// Eliminates a duplicate Parquet scan underneath a `Partial Aggregate -> Blocking Shuffle ->
    /// FinalPartitioned Aggregate` pipeline when an existing non-aggregated blocking Parquet scan
    /// reads the exact same files, static predicates, and cross-stage Bloom filters, is already
    /// identically `Hash`-partitioned on the same underlying key column(s), and projects a
    /// superset of the columns needed by the aggregate.
    ///
    /// For example, in TPC-H Q17 both `lineitem ⋈ part` and `SELECT l_partkey, 0.2 * avg(l_quantity)
    /// FROM lineitem GROUP BY l_partkey` scan 277 GB `lineitem` pruned by the exact same `part`
    /// Bloom filter and hash-partitioned on `l_partkey`. Reusing the already-materialized
    /// ~100 MB blocking shuffle via `SinglePartitioned Aggregate` eliminates the entire second
    /// 47.8 GB `lineitem.l_partkey` scan.
    pub fn reuse_parquet_blocking_stage_for_partial_aggregate(
        &mut self,
        extra_stage_deps: &mut Vec<(usize, usize)>,
    ) -> ExecutionResult<usize> {
        if !matches!(
            self.options.shuffle_backend,
            ShuffleBackendKind::Storage { .. }
        ) || !self.range_shuffles.is_empty()
            || self.stages.len() < 4
        {
            return Ok(0);
        }

        // Index cross-blocking RuntimeFilterCollectExec specs by filter_id.
        let mut runtime_filter_map: HashMap<u64, (usize, String, String)> = HashMap::new();
        for (s, stage) in self.stages.iter().enumerate() {
            let _ = stage.plan.apply(|node| {
                if let Some(rfc) = node.downcast_ref::<RuntimeFilterCollectExec>() {
                    for spec in rfc.specs() {
                        runtime_filter_map.insert(
                            spec.filter_id,
                            (
                                s,
                                spec.build_key_expr.to_string(),
                                spec.probe_key_expr.to_string(),
                            ),
                        );
                    }
                }
                Ok(TreeNodeRecursion::Continue)
            });
        }

        let num_stages = self.stages.len();
        let mut direct_consumers = vec![0usize; num_stages];
        for stage in &self.stages {
            for input in &stage.inputs {
                direct_consumers[input.stage] += 1;
            }
        }

        // Compute exact transitive ancestor sets over all combined edges (`stage.inputs` +
        // `extra_stage_deps`) via reverse-edge BFS so cycle checks remain exact even when stage
        // indices are not strictly ordered after earlier merge/dedupe passes.
        let mut parents: Vec<Vec<usize>> = vec![Vec::new(); num_stages];
        for (s, stage) in self.stages.iter().enumerate() {
            for input in &stage.inputs {
                parents[s].push(input.stage);
            }
        }
        for &(b, p) in extra_stage_deps.iter() {
            if b < num_stages && p < num_stages {
                parents[p].push(b);
            }
        }
        let mut ancestors: Vec<HashSet<usize>> = vec![HashSet::new(); num_stages];
        for s in 0..num_stages {
            let mut stack = parents[s].clone();
            while let Some(u) = stack.pop() {
                if ancestors[s].insert(u) {
                    stack.extend(parents[u].iter().copied());
                }
            }
        }

        #[derive(Clone, PartialEq, Eq, Hash)]
        struct ScanMatchKey {
            file_sig: String,
            static_pred_sigs: Vec<String>,
            runtime_filters: Vec<(usize, String, String)>,
            hash_key_cols: Vec<usize>,
            hash_channels: usize,
        }

        struct BaseScanCandidate {
            blocking_stage: usize,
            /// Maps underlying Parquet `file_schema` col idx -> output col idx in `blocking_stage`.
            table_col_to_out: HashMap<usize, usize>,
        }

        let extract_ds_signature =
            |ds: &DataSourceExec| -> Option<(String, Vec<usize>, Vec<String>, Vec<(usize, String, String)>, Vec<u64>)> {
                if ds.fetch().is_some() {
                    return None;
                }
                let (file_scan, parquet) = ds.downcast_to_file_source::<ParquetSource>()?;
                if file_scan.limit.is_some()
                    || !file_scan
                        .file_groups
                        .iter()
                        .all(|fg| fg.files().iter().all(file_extensions_are_safe))
                {
                    return None;
                }
                let projected_table_cols: Vec<usize> = match parquet.projection() {
                    Some(proj) => proj
                        .iter()
                        .map(|pe| pe.expr.downcast_ref::<Column>().map(|c| c.index()))
                        .collect::<Option<Vec<_>>>()?,
                    None => (0..file_scan.file_schema().fields().len()).collect(),
                };
                let mut static_preds = Vec::new();
                let mut runtime_filters = Vec::new();
                let mut runtime_filter_ids = Vec::new();
                if let Some(filter) = parquet.filter()
                    && !split_and_predicates(
                        &filter,
                        &runtime_filter_map,
                        &mut static_preds,
                        &mut runtime_filters,
                        &mut runtime_filter_ids,
                    )
                {
                    return None;
                }
                let mut static_pred_sigs: Vec<String> =
                    static_preds.iter().map(|p| p.to_string()).collect();
                static_pred_sigs.sort();
                runtime_filters.sort();

                let mut file_sig = format!(
                    "url={};comp={:?};opts={:?};pcols={:?};files=[",
                    file_scan.object_store_url,
                    file_scan.file_compression_type,
                    parquet.table_parquet_options(),
                    file_scan.table_partition_cols(),
                );
                for fg in &file_scan.file_groups {
                    file_sig.push('[');
                    for f in fg.files() {
                        file_sig.push_str(&format!(
                            "{}:{}:{:?}:{:?}:{:?}:{:?};",
                            f.object_meta.location,
                            f.object_meta.size,
                            f.object_meta.e_tag,
                            f.object_meta.version,
                            f.range,
                            f.partition_values,
                        ));
                    }
                    file_sig.push(']');
                }
                file_sig.push_str("];schema=[");
                for field in file_scan.file_schema().fields() {
                    file_sig.push_str(&format!(
                        "{}:{}:{};",
                        field.name(),
                        field.data_type(),
                        field.is_nullable()
                    ));
                }
                file_sig.push(']');
                Some((
                    file_sig,
                    projected_table_cols,
                    static_pred_sigs,
                    runtime_filters,
                    runtime_filter_ids,
                ))
            };

        // 1. Collect non-aggregated Parquet blocking stages.
        let mut bases_by_key: HashMap<ScanMatchKey, Vec<BaseScanCandidate>> = HashMap::new();
        for b_idx in 0..num_stages {
            let b_stage = &self.stages[b_idx];
            if !matches!(b_stage.mode, OutputMode::Blocking)
                || b_stage.inputs.len() != 1
                || !matches!(b_stage.inputs[0].mode, InputMode::Shuffle)
                || !peel_cooperative(&b_stage.plan).is::<StageInputExec<usize>>()
            {
                continue;
            }
            let s_idx = b_stage.inputs[0].stage;
            let s_stage = &self.stages[s_idx];
            if !matches!(s_stage.mode, OutputMode::Pipelined) || !s_stage.inputs.is_empty() {
                continue;
            }
            let OutputDistribution::Hash { keys, channels } = &s_stage.distribution else {
                continue;
            };
            let Some(ds) = peel_cooperative(&s_stage.plan).downcast_ref::<DataSourceExec>() else {
                continue;
            };
            let Some((file_sig, projected_table_cols, static_pred_sigs, runtime_filters, _)) =
                extract_ds_signature(ds)
            else {
                continue;
            };
            let Some(hash_key_cols): Option<Vec<usize>> = keys
                .iter()
                .map(|k| {
                    k.downcast_ref::<Column>()
                        .and_then(|c| projected_table_cols.get(c.index()).copied())
                })
                .collect()
            else {
                continue;
            };
            let mut table_col_to_out = HashMap::new();
            for (out_idx, &table_col) in projected_table_cols.iter().enumerate() {
                table_col_to_out.entry(table_col).or_insert(out_idx);
            }
            bases_by_key
                .entry(ScanMatchKey {
                    file_sig,
                    static_pred_sigs,
                    runtime_filters,
                    hash_key_cols,
                    hash_channels: *channels,
                })
                .or_default()
                .push(BaseScanCandidate {
                    blocking_stage: b_idx,
                    table_col_to_out,
                });
        }

        if bases_by_key.is_empty() {
            return Ok(0);
        }

        // 2. Match `Partial Aggregate -> Blocking Shuffle -> FinalPartitioned Aggregate` pipelines.
        let mut dead_stages: HashSet<usize> = HashSet::new();
        let mut dead_filter_ids: HashSet<u64> = HashSet::new();
        let mut reused = 0usize;

        for b_idx in 0..num_stages {
            if direct_consumers[b_idx] != 1 {
                continue;
            }
            let p_idx = {
                let b_stage = &self.stages[b_idx];
                if !matches!(b_stage.mode, OutputMode::Blocking)
                    || b_stage.inputs.len() != 1
                    || !matches!(b_stage.inputs[0].mode, InputMode::Shuffle)
                    || !peel_cooperative(&b_stage.plan).is::<StageInputExec<usize>>()
                {
                    continue;
                }
                b_stage.inputs[0].stage
            };
            if direct_consumers[p_idx] != 1 {
                continue;
            }

            let Some((
                match_key,
                agg_ds_schema,
                agg_projected_cols,
                partial_group,
                partial_aggrs,
                partial_filters,
                partial_schema,
                agg_filter_ids,
            )) = ({
                let p_stage = &self.stages[p_idx];
                if !matches!(p_stage.mode, OutputMode::Pipelined) || !p_stage.inputs.is_empty() {
                    None
                } else if let OutputDistribution::Hash { keys, channels } = &p_stage.distribution
                    && let Some(partial) =
                        peel_cooperative(&p_stage.plan).downcast_ref::<AggregateExec>()
                    && *partial.mode() == AggregateMode::Partial
                    && partial.limit_options().is_none()
                    && partial.group_expr().groups().len() <= 1
                    && let Some(ds) =
                        peel_cooperative(partial.input()).downcast_ref::<DataSourceExec>()
                    && let Some((
                        file_sig,
                        projected_table_cols,
                        static_pred_sigs,
                        runtime_filters,
                        runtime_filter_ids,
                    )) = extract_ds_signature(ds)
                {
                    let hash_key_cols: Option<Vec<usize>> = keys
                        .iter()
                        .map(|k| {
                            let col = k.downcast_ref::<Column>()?;
                            let (g_expr, _) = partial.group_expr().expr().get(col.index())?;
                            let in_col = g_expr.downcast_ref::<Column>()?;
                            projected_table_cols.get(in_col.index()).copied()
                        })
                        .collect();
                    hash_key_cols.map(|hash_key_cols| {
                        (
                            ScanMatchKey {
                                file_sig,
                                static_pred_sigs,
                                runtime_filters,
                                hash_key_cols,
                                hash_channels: *channels,
                            },
                            ds.schema(),
                            projected_table_cols,
                            partial.group_expr().clone(),
                            partial.aggr_expr().to_vec(),
                            partial.filter_expr().to_vec(),
                            partial.schema(),
                            runtime_filter_ids,
                        )
                    })
                } else {
                    None
                }
            }) else {
                continue;
            };

            let Some(base_candidates) = bases_by_key.get(&match_key) else {
                continue;
            };

            // Locate the single consumer stage `c_idx` of `b_idx`.
            let Some((c_idx, c_input_idx)) = self.stages.iter().enumerate().find_map(|(cs, st)| {
                st.inputs.iter().enumerate().find_map(|(ii, inp)| {
                    (inp.stage == b_idx && matches!(inp.mode, InputMode::Forward))
                        .then_some((cs, ii))
                })
            }) else {
                continue;
            };

            // Find a base candidate covering all required columns without creating a cycle.
            let Some(base) = base_candidates.iter().find(|base| {
                base.blocking_stage != b_idx
                    && base.blocking_stage != c_idx
                    && !ancestors[base.blocking_stage].contains(&c_idx)
                    && agg_projected_cols
                        .iter()
                        .all(|col| base.table_col_to_out.contains_key(col))
            }) else {
                continue;
            };

            let base_b = base.blocking_stage;
            let base_schema = self.stages[base_b].plan.schema();
            let base_part = self.stages[base_b].plan.output_partitioning().clone();

            // Rewrite `AggregateExec(FinalPartitioned)` over `StageInputExec(c_input_idx)` in
            // `c_idx` into `AggregateExec(SinglePartitioned)` over `ProjectionExec(StageInputExec)`.
            let mut matched = false;
            let rewritten_c = Arc::clone(&self.stages[c_idx].plan)
                .transform_up(|node| {
                    if matched {
                        return Ok(Transformed::no(node));
                    }
                    let Some(final_agg) = node.downcast_ref::<AggregateExec>() else {
                        return Ok(Transformed::no(node));
                    };
                    if *final_agg.mode() != AggregateMode::FinalPartitioned
                        || final_agg.limit_options().is_some()
                    {
                        return Ok(Transformed::no(node));
                    }
                    let Some(si) = final_agg.input().downcast_ref::<StageInputExec<usize>>() else {
                        return Ok(Transformed::no(node));
                    };
                    if *si.input() != c_input_idx {
                        return Ok(Transformed::no(node));
                    }
                    let new_si_props = si
                        .properties()
                        .as_ref()
                        .clone()
                        .with_partitioning(base_part.clone())
                        .with_eq_properties(EquivalenceProperties::new(Arc::clone(&base_schema)));
                    let new_si: Arc<dyn ExecutionPlan> =
                        Arc::new(StageInputExec::new(c_input_idx, Arc::new(new_si_props)));

                    let proj_exprs: Vec<ProjectionExpr> = agg_projected_cols
                        .iter()
                        .enumerate()
                        .map(|(i, table_col)| {
                            let base_out_idx = base.table_col_to_out[table_col];
                            let src_name = base_schema.field(base_out_idx).name();
                            let dst_name = agg_ds_schema.field(i).name().clone();
                            ProjectionExpr {
                                expr: Arc::new(Column::new(src_name, base_out_idx)),
                                alias: dst_name,
                            }
                        })
                        .collect();
                    let proj_exec: Arc<dyn ExecutionPlan> =
                        Arc::new(ProjectionExec::try_new(proj_exprs, new_si)?);
                    let single_agg: Arc<dyn ExecutionPlan> = Arc::new(AggregateExec::try_new(
                        AggregateMode::SinglePartitioned,
                        partial_group.clone(),
                        partial_aggrs.clone(),
                        partial_filters.clone(),
                        proj_exec,
                        Arc::clone(&agg_ds_schema),
                    )?);
                    if single_agg.schema() != final_agg.schema() {
                        return Ok(Transformed::no(node));
                    }
                    let _ = &partial_schema;
                    matched = true;
                    Ok(Transformed::yes(single_agg))
                })?
                .data;

            if !matched {
                continue;
            }

            self.stages[c_idx].inputs[c_input_idx].stage = base_b;
            self.stages[c_idx].plan = rewritten_c;
            dead_stages.insert(p_idx);
            dead_stages.insert(b_idx);
            dead_filter_ids.extend(agg_filter_ids);
            // Update `ancestors` so subsequent matches in the same loop see the new edge.
            ancestors[c_idx].insert(base_b);
            let up: Vec<usize> = ancestors[base_b].iter().copied().collect();
            ancestors[c_idx].extend(up);
            reused += 1;
            debug!(
                "reuse_parquet_blocking_stage_for_partial_aggregate: replaced agg scan {p_idx} -> blocking {b_idx} with base blocking {base_b} in consumer {c_idx}"
            );
        }

        if reused == 0 {
            return Ok(0);
        }

        // Strip dead duplicate RuntimeFilterSpecs from surviving build stages.
        if !dead_filter_ids.is_empty() {
            for (s, stage) in self.stages.iter_mut().enumerate() {
                if dead_stages.contains(&s) {
                    continue;
                }
                stage.plan = Arc::clone(&stage.plan)
                    .transform_up(|node| {
                        let Some(rfc) = node.downcast_ref::<RuntimeFilterCollectExec>() else {
                            return Ok(Transformed::no(node));
                        };
                        let kept: Vec<_> = rfc
                            .specs()
                            .iter()
                            .filter(|sp| !dead_filter_ids.contains(&sp.filter_id))
                            .cloned()
                            .collect();
                        if kept.len() == rfc.specs().len() {
                            return Ok(Transformed::no(node));
                        }
                        if kept.is_empty() {
                            return Ok(Transformed::yes(Arc::clone(rfc.input())));
                        }
                        Ok(Transformed::yes(Arc::new(RuntimeFilterCollectExec::new(
                            Arc::clone(rfc.input()),
                            kept,
                        ))))
                    })?
                    .data;
            }
        }

        // Topologically sort surviving stages (preserving both `stage.inputs` and
        // `extra_stage_deps` ordering) so `input.stage < s` holds for all stages.
        let mut in_degree: HashMap<usize, usize> = HashMap::new();
        let mut adj: HashMap<usize, Vec<usize>> = HashMap::new();
        for s in 0..num_stages {
            if !dead_stages.contains(&s) {
                in_degree.insert(s, 0);
            }
        }
        for (s, stage) in self.stages.iter().enumerate() {
            if dead_stages.contains(&s) {
                continue;
            }
            for input in &stage.inputs {
                if !dead_stages.contains(&input.stage) {
                    adj.entry(input.stage).or_default().push(s);
                    *in_degree.entry(s).or_insert(0) += 1;
                }
            }
        }
        for &(b, p) in extra_stage_deps.iter() {
            if !dead_stages.contains(&b) && !dead_stages.contains(&p) {
                adj.entry(b).or_default().push(p);
                *in_degree.entry(p).or_insert(0) += 1;
            }
        }
        let mut ready: Vec<usize> = in_degree
            .iter()
            .filter_map(|(&s, &deg)| (deg == 0).then_some(s))
            .collect();
        ready.sort_unstable();
        let mut topo_order: Vec<usize> = Vec::with_capacity(in_degree.len());
        while !ready.is_empty() {
            let u = ready.remove(0);
            topo_order.push(u);
            if let Some(neighbors) = adj.get(&u) {
                for &v in neighbors {
                    if let Some(deg) = in_degree.get_mut(&v) {
                        *deg -= 1;
                        if *deg == 0 {
                            ready.push(v);
                        }
                    }
                }
                ready.sort_unstable();
            }
        }
        if topo_order.len() != in_degree.len() {
            return Err(ExecutionError::InternalError(
                "cycle detected during reuse_parquet_blocking_stage_for_partial_aggregate"
                    .to_string(),
            ));
        }

        let mut old_to_new: HashMap<usize, usize> = HashMap::with_capacity(topo_order.len());
        for (new_idx, &old_idx) in topo_order.iter().enumerate() {
            old_to_new.insert(old_idx, new_idx);
        }

        let mut old_stages: Vec<Option<_>> = self.stages.drain(..).map(Some).collect();
        let mut new_stages = Vec::with_capacity(topo_order.len());
        for old_s in topo_order {
            let mut stage = old_stages[old_s].take().ok_or_else(|| {
                ExecutionError::InternalError(format!("duplicate stage {old_s} in topo_order"))
            })?;
            for input in &mut stage.inputs {
                input.stage = *old_to_new.get(&input.stage).ok_or_else(|| {
                    ExecutionError::InternalError(format!(
                        "stage {old_s} references pruned stage {}",
                        input.stage
                    ))
                })?;
            }
            new_stages.push(stage);
        }
        self.stages = new_stages;

        let remapped_deps: Vec<(usize, usize)> = extra_stage_deps
            .iter()
            .filter_map(|&(b, p)| Some((*old_to_new.get(&b)?, *old_to_new.get(&p)?)))
            .collect();
        *extra_stage_deps = remapped_deps;

        Ok(reused)
    }
}

fn parquet_scan_is_disjoint_on_col(file_scan: &FileScanConfig, table_col_idx: usize) -> bool {
    if file_scan.file_groups.len() < 2 {
        return false;
    }
    let Some(field) = file_scan.file_schema().fields().get(table_col_idx) else {
        return false;
    };
    let col_name = field.name().as_str();
    if file_scan
        .table_partition_cols()
        .iter()
        .any(|p| p.name() == col_name)
    {
        return false;
    }
    let mut intervals: Vec<(i64, i64, usize)> = Vec::new();
    for (part_idx, fg) in file_scan.file_groups.iter().enumerate() {
        for file in fg.files() {
            let Some(meta) = file
                .extensions
                .get::<sail_common_datafusion::scan::ParquetScanMetadata>()
            else {
                return false;
            };
            for rg in &meta.row_groups {
                let in_range = match &file.range {
                    Some(r) => rg.offset >= r.start && rg.offset < r.end,
                    None => true,
                };
                if !in_range {
                    continue;
                }
                let Some(&(_, lo, hi)) = rg
                    .col_int_bounds
                    .iter()
                    .find(|(name, _, _)| name == col_name)
                else {
                    return false;
                };
                if lo > hi {
                    return false;
                }
                intervals.push((lo, hi, part_idx));
            }
        }
    }
    if intervals.len() < 2 {
        return false;
    }
    intervals.sort_unstable_by_key(|&(lo, hi, _)| (lo, hi));
    let mut max_hi = intervals[0].1;
    let mut max_hi_part = intervals[0].2;
    let mut prev_diff_max_hi: Option<i64> = None;
    for &(lo, hi, part) in &intervals[1..] {
        if part != max_hi_part {
            if lo <= max_hi {
                return false;
            }
            if hi > max_hi {
                prev_diff_max_hi = Some(max_hi);
                max_hi = hi;
                max_hi_part = part;
            } else {
                prev_diff_max_hi = Some(prev_diff_max_hi.map_or(hi, |p| p.max(hi)));
            }
        } else {
            if let Some(other_hi) = prev_diff_max_hi
                && lo <= other_hi
            {
                return false;
            }
            if hi > max_hi {
                max_hi = hi;
            }
        }
    }
    true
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
        assert_eq!(
            removed, 2,
            "expected scan + blocking shuffle stages removed"
        );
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
        let b1 = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(vec![1]))],
        )
        .unwrap();
        let b2 = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(vec![2]))],
        )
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
            vec![(Arc::new(Column::new("k", 0)), Arc::new(Column::new("k", 0)))],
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
            vec![(Arc::new(Column::new("k", 0)), Arc::new(Column::new("k", 0)))],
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
            vec![(Arc::new(Column::new("k", 0)), Arc::new(Column::new("k", 0)))],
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
            vec![(Arc::new(Column::new("k", 0)), Arc::new(Column::new("k", 0)))],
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
            vec![(Arc::new(Column::new("k", 0)), Arc::new(Column::new("k", 0)))],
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

    #[test]
    fn merges_subsumed_parquet_blocking_stages_with_parquet_scan_metadata() -> ExecutionResult<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("l_orderkey", DataType::Int64, false),
            Field::new("l_suppkey", DataType::Int64, false),
            Field::new("l_commitdate", DataType::Int64, false),
            Field::new("l_receiptdate", DataType::Int64, false),
        ]));
        let make_scan = |alias_k: &str,
                         alias_s: &str,
                         with_late_pred: bool|
         -> ExecutionResult<Arc<dyn ExecutionPlan>> {
            let mut pq = ParquetSource::new(Arc::clone(&schema));
            if with_late_pred {
                let pred: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
                    Arc::new(Column::new("l_receiptdate", 3)),
                    Operator::Gt,
                    Arc::new(Column::new("l_commitdate", 2)),
                ));
                pq = pq.with_predicate(pred);
            }
            let proj = ProjectionExprs::new(vec![
                ProjectionExpr {
                    expr: Arc::new(Column::new("l_orderkey", 0)),
                    alias: alias_k.to_string(),
                },
                ProjectionExpr {
                    expr: Arc::new(Column::new("l_suppkey", 1)),
                    alias: alias_s.to_string(),
                },
            ]);
            let pq_fs = pq.try_pushdown_projection(&proj)?.unwrap();
            let mut pf = PartitionedFile::new("lineitem.parquet".to_string(), 1024);
            // Real Sail Parquet scans attach `ParquetScanMetadata` in `file.extensions`.
            pf.extensions
                .insert(sail_common_datafusion::scan::ParquetScanMetadata { row_groups: vec![] });
            let cfg = FileScanConfigBuilder::new(ObjectStoreUrl::local_filesystem(), pq_fs)
                .with_file(pf)
                .build();
            let ds: Arc<dyn ExecutionPlan> =
                Arc::new(CooperativeExec::new(DataSourceExec::from_data_source(cfg)));
            Ok(Arc::new(RepartitionExec::try_new(
                ds,
                Partitioning::Hash(vec![Arc::new(Column::new(alias_k, 0))], 4),
            )?))
        };

        let l2 = make_scan("#36", "#38", false)?;
        let l3 = make_scan("#68", "#70", true)?;
        let join = Arc::new(HashJoinExec::try_new(
            l2,
            l3,
            vec![(
                Arc::new(Column::new("#36", 0)),
                Arc::new(Column::new("#68", 0)),
            )],
            None,
            &JoinType::Inner,
            None,
            PartitionMode::Partitioned,
            NullEquality::NullEqualsNothing,
            false,
        )?);
        let expected_schema = join.schema();
        let mut graph = JobGraph::try_new(join, storage_options())?;
        let before = graph.stages().len();
        let mut extra_deps = vec![];
        let removed = graph.merge_subsumed_parquet_blocking_stages(&mut extra_deps)?;
        assert_eq!(
            removed, 2,
            "expected l3 scan + blocking shuffle stages merged into l2"
        );
        assert_eq!(graph.stages().len(), before - 2);
        let final_stage = graph.stages().last().unwrap();
        assert_eq!(final_stage.plan.schema(), expected_schema);
        assert_eq!(final_stage.inputs.len(), 2);
        assert_eq!(final_stage.inputs[0].stage, final_stage.inputs[1].stage);
        Ok(())
    }

    #[test]
    fn collapse_disjoint_key_having_aggregates_respects_row_group_disjointness() -> ExecutionResult<()>
    {
        use datafusion::datasource::physical_plan::FileGroup;
        use datafusion::functions_aggregate::sum::sum_udaf;
        use datafusion::physical_expr::aggregate::AggregateExprBuilder;
        use datafusion::physical_expr::expressions::lit;
        use datafusion::physical_plan::aggregates::PhysicalGroupBy;
        use sail_common_datafusion::scan::{ParquetRowGroup, ParquetScanMetadata};

        let schema = Arc::new(Schema::new(vec![
            Field::new("l_orderkey", DataType::Int64, false),
            Field::new("l_quantity", DataType::Int64, false),
        ]));

        let build_graph = |bounds_p0: Option<(i64, i64)>,
                           bounds_p1: Option<(i64, i64)>|
         -> ExecutionResult<(JobGraph, SchemaRef)> {
            let pq = Arc::new(ParquetSource::new(Arc::clone(&schema)));
            let mut f0 = PartitionedFile::new("part0.parquet".to_string(), 1024);
            f0.extensions.insert(ParquetScanMetadata {
                row_groups: vec![ParquetRowGroup {
                    num_rows: 100,
                    offset: 0,
                    compressed_size: 512,
                    col_int_bounds: bounds_p0
                        .into_iter()
                        .map(|(lo, hi)| ("l_orderkey".to_string(), lo, hi))
                        .collect(),
                }],
            });
            let mut f1 = PartitionedFile::new("part1.parquet".to_string(), 1024);
            f1.extensions.insert(ParquetScanMetadata {
                row_groups: vec![ParquetRowGroup {
                    num_rows: 100,
                    offset: 0,
                    compressed_size: 512,
                    col_int_bounds: bounds_p1
                        .into_iter()
                        .map(|(lo, hi)| ("l_orderkey".to_string(), lo, hi))
                        .collect(),
                }],
            });
            let cfg = FileScanConfigBuilder::new(ObjectStoreUrl::local_filesystem(), pq)
                .with_file_group(FileGroup::new(vec![f0]))
                .with_file_group(FileGroup::new(vec![f1]))
                .build();
            let ds: Arc<dyn ExecutionPlan> = DataSourceExec::from_data_source(cfg);

            let aggr_expr = Arc::new(
                AggregateExprBuilder::new(
                    sum_udaf(),
                    vec![Arc::new(Column::new("l_quantity", 1))],
                )
                .schema(Arc::clone(&schema))
                .alias("sum_qty")
                .build()?,
            );
            let partial_group = PhysicalGroupBy::new_single(vec![(
                Arc::new(Column::new("l_orderkey", 0)) as Arc<dyn PhysicalExpr>,
                "l_orderkey".to_string(),
            )]);
            let partial: Arc<dyn ExecutionPlan> = Arc::new(AggregateExec::try_new(
                AggregateMode::Partial,
                partial_group,
                vec![Arc::clone(&aggr_expr)],
                vec![None],
                ds,
                Arc::clone(&schema),
            )?);
            let repart: Arc<dyn ExecutionPlan> = Arc::new(RepartitionExec::try_new(
                partial,
                Partitioning::Hash(vec![Arc::new(Column::new("l_orderkey", 0))], 2),
            )?);
            let final_group = PhysicalGroupBy::new_single(vec![(
                Arc::new(Column::new("l_orderkey", 0)) as Arc<dyn PhysicalExpr>,
                "l_orderkey".to_string(),
            )]);
            let final_agg: Arc<dyn ExecutionPlan> = Arc::new(AggregateExec::try_new(
                AggregateMode::FinalPartitioned,
                final_group,
                vec![aggr_expr],
                vec![None],
                repart,
                Arc::clone(&schema),
            )?);
            let having: Arc<dyn ExecutionPlan> = Arc::new(FilterExec::try_new(
                Arc::new(BinaryExpr::new(
                    Arc::new(Column::new("sum_qty", 1)),
                    Operator::Gt,
                    lit(313i64),
                )),
                final_agg,
            )?);
            let proj: Arc<dyn ExecutionPlan> = Arc::new(ProjectionExec::try_new(
                vec![ProjectionExpr {
                    expr: Arc::new(Column::new("l_orderkey", 0)),
                    alias: "l_orderkey".to_string(),
                }],
                having,
            )?);
            let expected_schema = proj.schema();
            let graph = JobGraph::try_new(proj, storage_options())?;
            Ok((graph, expected_schema))
        };

        // 1. Disjoint partitions [1, 100] and [101, 200] -> collapses into SinglePartitioned+HAVING.
        let (mut graph, expected_schema) = build_graph(Some((1, 100)), Some((101, 200)))?;
        let collapsed = graph.collapse_disjoint_key_having_aggregates()?;
        assert_eq!(collapsed, 1);
        assert_eq!(graph.stages().last().unwrap().plan.schema(), expected_schema);
        // Producer stage (stage 0) now holds SinglePartitioned AggregateExec underneath FilterExec.
        let mut found_single_agg = false;
        let _ = graph.stages()[0].plan.apply(|node| {
            if let Some(agg) = node.downcast_ref::<AggregateExec>()
                && *agg.mode() == AggregateMode::SinglePartitioned
            {
                found_single_agg = true;
            }
            Ok(TreeNodeRecursion::Continue)
        });
        assert!(found_single_agg, "expected SinglePartitioned AggregateExec");

        // 2. Overlapping partitions [1, 100] and [100, 200] -> must NOT collapse.
        let (mut graph_overlap, _) = build_graph(Some((1, 100)), Some((100, 200)))?;
        assert_eq!(graph_overlap.collapse_disjoint_key_having_aggregates()?, 0);

        // 3. Missing stats / nullable partition -> must NOT collapse.
        let (mut graph_missing, _) = build_graph(Some((1, 100)), None)?;
        assert_eq!(graph_missing.collapse_disjoint_key_having_aggregates()?, 0);

        Ok(())
    }

    #[test]
    fn reuse_parquet_blocking_stage_for_partial_aggregate_matches_and_guards() -> ExecutionResult<()>
    {
        use datafusion::functions_aggregate::sum::sum_udaf;
        use datafusion::physical_expr::aggregate::AggregateExprBuilder;
        use datafusion::physical_expr::expressions::lit;
        use datafusion::physical_plan::aggregates::PhysicalGroupBy;
        use sail_common_datafusion::scan::ParquetScanMetadata;

        let schema = Arc::new(Schema::new(vec![
            Field::new("l_partkey", DataType::Int64, false),
            Field::new("l_quantity", DataType::Int64, false),
            Field::new("l_extendedprice", DataType::Int64, false),
        ]));

        let make_scan = |cols: &[(usize, &str)],
                         static_pred: Option<Arc<dyn PhysicalExpr>>|
         -> ExecutionResult<Arc<dyn ExecutionPlan>> {
            let mut pq = ParquetSource::new(Arc::clone(&schema));
            if let Some(pred) = static_pred {
                pq = pq.with_predicate(pred);
            }
            let proj = ProjectionExprs::new(
                cols.iter()
                    .map(|&(idx, alias)| ProjectionExpr {
                        expr: Arc::new(Column::new(schema.field(idx).name(), idx)),
                        alias: alias.to_string(),
                    })
                    .collect::<Vec<_>>(),
            );
            let pq_fs = pq.try_pushdown_projection(&proj)?.unwrap();
            let mut pf = PartitionedFile::new("lineitem.parquet".to_string(), 1024);
            pf.extensions
                .insert(ParquetScanMetadata { row_groups: vec![] });
            let cfg = FileScanConfigBuilder::new(ObjectStoreUrl::local_filesystem(), pq_fs)
                .with_file(pf)
                .build();
            Ok(DataSourceExec::from_data_source(cfg))
        };

        // Build Q17-like join: `FinalPartitioned(Partial(l_partkey, sum(l_quantity)))` ⋈ `base(l_partkey, l_quantity, l_extendedprice)`.
        let build_q17_graph =
            |base_cols: &[(usize, &str)],
             agg_pred: Option<Arc<dyn PhysicalExpr>>|
             -> ExecutionResult<(JobGraph, SchemaRef)> {
                let agg_ds = make_scan(&[(0, "#26"), (1, "#27")], agg_pred)?;
                let agg_in_schema = agg_ds.schema();
                let aggr_expr = Arc::new(
                    AggregateExprBuilder::new(
                        sum_udaf(),
                        vec![Arc::new(Column::new("#27", 1))],
                    )
                    .schema(Arc::clone(&agg_in_schema))
                    .alias("sum_qty")
                    .build()?,
                );
                let partial: Arc<dyn ExecutionPlan> = Arc::new(AggregateExec::try_new(
                    AggregateMode::Partial,
                    PhysicalGroupBy::new_single(vec![(
                        Arc::new(Column::new("#26", 0)) as Arc<dyn PhysicalExpr>,
                        "#26".to_string(),
                    )]),
                    vec![Arc::clone(&aggr_expr)],
                    vec![None],
                    agg_ds,
                    Arc::clone(&agg_in_schema),
                )?);
                let agg_repart: Arc<dyn ExecutionPlan> = Arc::new(RepartitionExec::try_new(
                    partial,
                    Partitioning::Hash(vec![Arc::new(Column::new("#26", 0))], 4),
                )?);
                let final_agg: Arc<dyn ExecutionPlan> = Arc::new(AggregateExec::try_new(
                    AggregateMode::FinalPartitioned,
                    PhysicalGroupBy::new_single(vec![(
                        Arc::new(Column::new("#26", 0)) as Arc<dyn PhysicalExpr>,
                        "#26".to_string(),
                    )]),
                    vec![aggr_expr],
                    vec![None],
                    agg_repart,
                    agg_in_schema,
                )?);

                let base_ds = make_scan(base_cols, None)?;
                let base_repart: Arc<dyn ExecutionPlan> = Arc::new(RepartitionExec::try_new(
                    base_ds,
                    Partitioning::Hash(vec![Arc::new(Column::new("#1", 0))], 4),
                )?);

                let join: Arc<dyn ExecutionPlan> = Arc::new(HashJoinExec::try_new(
                    final_agg,
                    base_repart,
                    vec![(
                        Arc::new(Column::new("#26", 0)),
                        Arc::new(Column::new("#1", 0)),
                    )],
                    None,
                    &JoinType::Inner,
                    None,
                    PartitionMode::Partitioned,
                    NullEquality::NullEqualsNothing,
                    false,
                )?);
                let expected_schema = join.schema();
                let graph = JobGraph::try_new(join, storage_options())?;
                Ok((graph, expected_schema))
            };

        // 1. Positive case: base projects superset (0, 1, 2), matching filter & Hash(l_partkey).
        let (mut graph, expected_schema) =
            build_q17_graph(&[(0, "#1"), (1, "#2"), (2, "#3")], None)?;
        let before = graph.stages().len();
        let mut extra_deps = vec![];
        let reused = graph.reuse_parquet_blocking_stage_for_partial_aggregate(&mut extra_deps)?;
        assert_eq!(reused, 1);
        assert_eq!(graph.stages().len(), before - 2);
        assert_eq!(graph.stages().last().unwrap().plan.schema(), expected_schema);

        // 2. Negative case: base does NOT project `l_quantity` (col 1) -> must NOT reuse.
        let (mut graph_missing_col, _) = build_q17_graph(&[(0, "#1"), (2, "#3")], None)?;
        assert_eq!(
            graph_missing_col.reuse_parquet_blocking_stage_for_partial_aggregate(&mut extra_deps)?,
            0
        );

        // 3. Negative case: agg scan has extra static predicate -> must NOT reuse.
        let pred: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("l_quantity", 1)),
            Operator::Gt,
            lit(10i64),
        ));
        let (mut graph_diff_pred, _) =
            build_q17_graph(&[(0, "#1"), (1, "#2"), (2, "#3")], Some(pred))?;
        assert_eq!(
            graph_diff_pred.reuse_parquet_blocking_stage_for_partial_aggregate(&mut extra_deps)?,
            0
        );

        Ok(())
    }

    #[test]
    fn deduplicates_parquet_partial_agg_stages_with_projected_sail_aliases() -> ExecutionResult<()>
    {
        use datafusion::functions_aggregate::sum::sum_udaf;
        use datafusion::physical_expr::aggregate::AggregateExprBuilder;
        use datafusion::physical_plan::aggregates::PhysicalGroupBy;
        use sail_common_datafusion::scan::ParquetScanMetadata;

        let schema = Arc::new(Schema::new(vec![
            Field::new("l_suppkey", DataType::Int64, false),
            Field::new("l_extendedprice", DataType::Int64, false),
        ]));

        let make_branch = |k_alias: &str, v_alias: &str| -> ExecutionResult<Arc<dyn ExecutionPlan>> {
            let pq = ParquetSource::new(Arc::clone(&schema));
            let proj = ProjectionExprs::new(vec![
                ProjectionExpr {
                    expr: Arc::new(Column::new("l_suppkey", 0)),
                    alias: k_alias.to_string(),
                },
                ProjectionExpr {
                    expr: Arc::new(Column::new("l_extendedprice", 1)),
                    alias: v_alias.to_string(),
                },
            ]);
            let pq_fs = pq.try_pushdown_projection(&proj)?.unwrap();
            let mut pf = PartitionedFile::new("lineitem.parquet".to_string(), 1024);
            pf.extensions
                .insert(ParquetScanMetadata { row_groups: vec![] });
            let cfg = FileScanConfigBuilder::new(ObjectStoreUrl::local_filesystem(), pq_fs)
                .with_file(pf)
                .build();
            let ds = DataSourceExec::from_data_source(cfg);
            let ds_schema = ds.schema();
            let aggr = Arc::new(
                AggregateExprBuilder::new(
                    sum_udaf(),
                    vec![Arc::new(Column::new(v_alias, 1))],
                )
                .schema(Arc::clone(&ds_schema))
                .alias(format!("sum({v_alias})"))
                .build()?,
            );
            let partial: Arc<dyn ExecutionPlan> = Arc::new(AggregateExec::try_new(
                AggregateMode::Partial,
                PhysicalGroupBy::new_single(vec![(
                    Arc::new(Column::new(k_alias, 0)) as Arc<dyn PhysicalExpr>,
                    k_alias.to_string(),
                )]),
                vec![aggr],
                vec![None],
                ds,
                ds_schema,
            )?);
            Ok(Arc::new(RepartitionExec::try_new(
                partial,
                Partitioning::Hash(vec![Arc::new(Column::new(k_alias, 0))], 4),
            )?))
        };

        let left = make_branch("#29", "#32")?;
        let right = make_branch("#9", "#12")?;
        let join: Arc<dyn ExecutionPlan> = Arc::new(HashJoinExec::try_new(
            left,
            right,
            vec![(
                Arc::new(Column::new("#29", 0)),
                Arc::new(Column::new("#9", 0)),
            )],
            None,
            &JoinType::Inner,
            None,
            PartitionMode::Partitioned,
            NullEquality::NullEqualsNothing,
            false,
        )?);
        let expected_schema = join.schema();
        let mut graph = JobGraph::try_new(join, storage_options())?;
        let before = graph.stages().len();
        let removed = graph.deduplicate_blocking_stages()?;
        assert_eq!(
            removed, 2,
            "identical Parquet Partial Aggregate branches differing only by projected #aliases must deduplicate"
        );
        assert_eq!(graph.stages().len(), before - 2);
        assert_eq!(graph.stages().last().unwrap().plan.schema(), expected_schema);
        Ok(())
    }
}
