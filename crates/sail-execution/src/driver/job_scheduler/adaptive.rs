//! Runtime adaptive coalescing of shuffle partitions.
//!
//! When the storage shuffle backend is used, each shuffle partition is materialized by a
//! blocking "merge" stage before the consumer stage runs. Once all merge stages read by a
//! consumer stage have succeeded, the shuffle statistics reported by the merge tasks tell
//! the size of each shuffle partition. Adjacent small partitions are then combined so that
//! each consumer task reads a contiguous range of shuffle partitions from every input.
//!
//! The decision is made at most once per stage, before any task attempt of the consumer
//! stage is created, so it is never revisited on retries.

use std::ops::Range;
use std::sync::Arc;

use datafusion::arrow::compute::SortOptions;
use datafusion::common::JoinType;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::physical_expr::{LexOrdering, Partitioning, PhysicalSortExpr};
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode};
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode, SortMergeJoinExec};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties, PlanProperties};
use log::{debug, warn};
use sail_physical_plan::spillable_hash_join::SpillableHashJoinExec;

use crate::driver::actor::{AdaptiveCoalesceOptions, SkewJoinOptions};
use crate::driver::job_scheduler::state::{
    CoalescedPartition, JobDescriptor, StageCoalesce, TaskDescriptor, TaskRegionState,
};
use crate::id::JobId;
use crate::job_graph::{InputMode, OutputMode};
use crate::plan::{RuntimeFilterCollectExec, StageInputExec};
use crate::shuffle::ShuffleBackendKind;
use crate::task::definition::FileSlice;

/// Coalesced partitions are never made smaller than this size
/// for the sake of the minimum parallelism.
const MIN_PARTITION_BYTES: u64 = 1024 * 1024;

/// The maximum number of tasks that a skewed partition is split into.
const MAX_SKEW_SPLITS: usize = 64;

/// Combines adjacent partitions into ranges whose total size is at most `target` bytes,
/// unless a single partition is already larger than `target`.
pub(crate) fn coalesce_partitions(bytes: &[u64], target: u64) -> Vec<Range<usize>> {
    let mut ranges = vec![];
    let mut start = 0;
    let mut size = 0u64;
    for (i, &b) in bytes.iter().enumerate() {
        if i > start && size.saturating_add(b) > target {
            ranges.push(start..i);
            start = i;
            size = 0;
        }
        size = size.saturating_add(b);
    }
    if start < bytes.len() {
        ranges.push(start..bytes.len());
    }
    ranges
}

/// Returns the target partition size, reduced so that roughly `min_partitions` partitions
/// are produced, but never below [`MIN_PARTITION_BYTES`].
pub(crate) fn effective_target_partition_bytes(
    total: u64,
    target: u64,
    min_partitions: usize,
) -> u64 {
    if min_partitions <= 1 {
        return target.max(1);
    }
    target
        .min((total / min_partitions as u64).max(MIN_PARTITION_BYTES))
        .max(1)
}

/// Returns whether the stage is a blocking storage merge stage that materializes
/// shuffle partitions, i.e. a stage created by `create_shuffle_input` in the planner
/// for a shuffle consumed by a single task per partition.
fn is_shuffle_merge_stage(job: &JobDescriptor, stage: usize) -> bool {
    let stage = &job.graph.stages()[stage];
    let inner = stage
        .plan
        .downcast_ref::<RuntimeFilterCollectExec>()
        .map(|c| c.input())
        .unwrap_or(&stage.plan);
    matches!(stage.mode, OutputMode::Blocking)
        && matches!(stage.inputs.as_slice(), [input] if matches!(input.mode, InputMode::Shuffle))
        && inner.downcast_ref::<StageInputExec<usize>>().is_some()
}

/// Returns the output size in bytes of each partition of the stage,
/// or [None] if any task has not succeeded with shuffle statistics.
fn partition_bytes(job: &JobDescriptor, stage: usize) -> Option<Vec<u64>> {
    job.stages[stage]
        .tasks
        .iter()
        .map(|task| {
            let idx = task.latest_succeeded_attempt()?;
            let attempt = task.attempts.get(idx)?;
            Some(attempt.shuffle_stats.as_ref()?.channel_bytes.iter().sum())
        })
        .collect()
}

fn with_partition_count(partitioning: &Partitioning, n: usize) -> Partitioning {
    match partitioning {
        Partitioning::Hash(keys, _) => Partitioning::Hash(keys.clone(), n),
        Partitioning::RoundRobinBatch(_) => Partitioning::RoundRobinBatch(n),
        _ => Partitioning::UnknownPartitioning(n),
    }
}

/// Rewrites the plan of a consumer stage so that the stage inputs at the given indices
/// have `n` partitions. Returns [None] if the plan cannot be rewritten safely.
fn rewrite_stage_plan(
    plan: &Arc<dyn ExecutionPlan>,
    inputs: &[usize],
    partitions: usize,
    n: usize,
) -> Option<Arc<dyn ExecutionPlan>> {
    // Every leaf of the plan must be a stage input, and every stage input that is not
    // coalesced must not have the same partition count as the stage, so that no part of
    // the plan still expects the original partitioning after the rewrite.
    let mut safe = true;
    let _ = plan.apply(|node| {
        if let Some(input) = node.downcast_ref::<StageInputExec<usize>>() {
            if !inputs.contains(input.input())
                && node.output_partitioning().partition_count() == partitions
            {
                safe = false;
            }
        } else if node.children().is_empty() {
            safe = false;
        }
        Ok(if safe {
            datafusion::common::tree_node::TreeNodeRecursion::Continue
        } else {
            datafusion::common::tree_node::TreeNodeRecursion::Stop
        })
    });
    if !safe {
        return None;
    }
    let result = Arc::clone(plan).transform_up(|node| {
        let Some(input) = node.downcast_ref::<StageInputExec<usize>>() else {
            return Ok(Transformed::no(node));
        };
        if !inputs.contains(input.input()) {
            return Ok(Transformed::no(node));
        }
        let properties = input.properties();
        let partitioning = with_partition_count(properties.output_partitioning(), n);
        let properties = PlanProperties::clone(properties).with_partitioning(partitioning);
        Ok(Transformed::yes(
            Arc::new(StageInputExec::new(*input.input(), Arc::new(properties)))
                as Arc<dyn ExecutionPlan>,
        ))
    });
    let plan = match result {
        Ok(x) => x.data,
        Err(e) => {
            warn!("failed to rewrite stage plan for coalescing: {e}");
            return None;
        }
    };
    (plan.output_partitioning().partition_count() == n).then_some(plan)
}

/// Tries to coalesce the partitions of the given consumer stage.
/// Returns `true` if the stage has been coalesced.
fn coalesce_stage(
    job_id: JobId,
    job: &mut JobDescriptor,
    stage: usize,
    options: &AdaptiveCoalesceOptions,
) -> bool {
    if job.stages[stage].coalesced.is_some() {
        return false;
    }
    let consumer = &job.graph.stages()[stage];
    let consumer_plan = Arc::clone(&consumer.plan);
    let partitions = consumer_plan.output_partitioning().partition_count();
    if partitions <= 1 {
        return false;
    }
    // Partition-count-changing rewrites (broadcast conversion, coalescing, skew splitting)
    // require that no consumer depends on this stage's partition count. In-place join
    // strategy switching (`SMJ <-> HashJoin`) preserves partition count and can still run.
    let consumers = &job.topology.stages[stage].consumers;
    let has_consumers = !consumers.is_empty();
    let can_change_partitions = !consumers.iter().any(|&c| {
        job.graph.stages()[c]
            .inputs
            .iter()
            .filter(|x| x.stage == stage)
            .any(|x| !matches!(x.mode, InputMode::Shuffle | InputMode::Broadcast))
    });
    if !can_change_partitions && options.shuffled_hash_join_max_partition_bytes == 0 {
        return false;
    }
    // Find the shuffle inputs and their partition sizes.
    let mut inputs = vec![];
    let mut producers = vec![];
    let mut sizes = vec![];
    for (i, input) in consumer.inputs.iter().enumerate() {
        let producer = &job.graph.stages()[input.stage];
        if !matches!(producer.mode, OutputMode::Blocking) {
            // Pipelined inputs run concurrently with this stage.
            return false;
        }
        if !matches!(input.mode, InputMode::Forward)
            || !is_shuffle_merge_stage(job, input.stage)
            || producer.plan.output_partitioning().partition_count() != partitions
        {
            continue;
        }
        let Some(bytes) = partition_bytes(job, input.stage) else {
            return false;
        };
        inputs.push(i);
        producers.push(input.stage);
        sizes.push(bytes);
    }
    if inputs.is_empty() {
        return false;
    }
    let mut consumer_plan = consumer_plan;
    let join = find_partitioned_join(&consumer_plan, &inputs);
    if can_change_partitions
        && options.broadcast_join_threshold_bytes > 0
        && let Some(join) = join
        && let Some(small) =
            choose_broadcast_side(&join, &sizes, options.broadcast_join_threshold_bytes)
        && convert_to_broadcast_join(
            job_id, job, stage, &inputs, &producers, &sizes, &join, small, options,
        )
    {
        return true;
    }
    let mut switched_join = false;
    let mut is_hash_join_after_switch = join.is_some_and(|j| !j.is_sort_merge);
    if options.shuffled_hash_join_max_partition_bytes > 0
        && let Some(switch_join) =
            join.or_else(|| find_partitioned_join_for_in_place_switch(&consumer_plan, &inputs))
        && let Some((new_plan, now_hash_join)) = maybe_switch_partitioned_join(
            job_id,
            stage,
            has_consumers,
            can_change_partitions,
            &consumer_plan,
            &sizes,
            &switch_join,
            partitions,
            options,
        )
    {
        job.graph.set_stage_plan(stage, Arc::clone(&new_plan));
        consumer_plan = new_plan;
        switched_join = true;
        is_hash_join_after_switch = now_hash_join;
    }
    if !can_change_partitions || !has_consumers {
        return switched_join;
    }
    let skew = options.skew_join.as_ref().and_then(|skew| {
        find_skewed_partitions(
            &consumer_plan,
            &inputs,
            &producers,
            &sizes,
            skew,
            options.target_partition_bytes,
        )
    });
    let bytes = (0..partitions)
        .map(|p| sizes.iter().map(|x| x[p]).fold(0u64, u64::saturating_add))
        .collect::<Vec<_>>();
    let total = bytes.iter().fold(0u64, |acc, x| acc.saturating_add(*x));
    let mut target = effective_target_partition_bytes(
        total,
        options.target_partition_bytes,
        options.min_partitions,
    );
    // Do not coalesce a partitioned hash join beyond the runtime per-partition build budget.
    if is_hash_join_after_switch && options.shuffled_hash_join_max_partition_bytes > 0 {
        target = target.min(options.shuffled_hash_join_max_partition_bytes);
    }
    let specs = build_partition_specs(&bytes, target, skew.as_deref().unwrap_or(&[]));
    let n = specs.len();
    let skewed = specs.iter().filter(|x| x.slice.is_some()).count();
    if skewed == 0 && n >= partitions {
        return switched_join;
    }
    let Some(plan) = rewrite_stage_plan(&consumer_plan, &inputs, partitions, n) else {
        debug!("job {job_id} stage {stage} cannot be coalesced");
        return switched_join;
    };
    debug!(
        "job {job_id} stage {stage} coalesced from {partitions} to {n} partitions \
        ({total} bytes, target {target} bytes, {skewed} skewed partition splits)"
    );
    job.graph.set_stage_plan(stage, plan);
    job.stages[stage]
        .tasks
        .resize_with(n, || TaskDescriptor { attempts: vec![] });
    job.stages[stage].coalesced = Some(StageCoalesce {
        partitions: specs,
        producers,
        broadcast_input: None,
    });
    job.topology.resize_stage_partitions(stage, n);
    true
}

/// Builds the partition specifications of a coalesced stage. Adjacent partitions are
/// coalesced, except skewed partitions, which are split into multiple partitions that
/// each read a slice of the skewed input.
fn build_partition_specs(
    bytes: &[u64],
    target: u64,
    skew: &[Option<(usize, usize)>],
) -> Vec<CoalescedPartition> {
    let mut specs = vec![];
    let mut start = 0;
    let flush = |specs: &mut Vec<CoalescedPartition>, start: usize, end: usize| {
        for range in coalesce_partitions(&bytes[start..end], target) {
            specs.push(CoalescedPartition {
                range: (range.start + start)..(range.end + start),
                slice: None,
            });
        }
    };
    for p in 0..bytes.len() {
        if let Some(Some((producer, count))) = skew.get(p) {
            flush(&mut specs, start, p);
            for index in 0..*count {
                specs.push(CoalescedPartition {
                    range: p..p + 1,
                    slice: Some((
                        *producer,
                        FileSlice {
                            index,
                            count: *count,
                        },
                    )),
                });
            }
            start = p + 1;
        }
    }
    flush(&mut specs, start, bytes.len());
    specs
}

/// A single partitioned equi-join (`HashJoinExec` or `SortMergeJoinExec`) found in a stage
/// plan, together with the indices into `inputs` / `producers` / `sizes` of its left and
/// right shuffle inputs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct PartitionedJoin {
    left: usize,
    right: usize,
    join_type: JoinType,
    is_sort_merge: bool,
}

/// Finds a single partitioned [`HashJoinExec`] or [`SortMergeJoinExec`] in `plan` whose
/// children read two different shuffle inputs in `inputs` (optionally through projections,
/// filters, or — for `SortMergeJoinExec` — pure `SortExec` nodes without a `fetch` limit),
/// with only projections, filters, or partial aggregates above the join.
fn find_partitioned_join(
    plan: &Arc<dyn ExecutionPlan>,
    inputs: &[usize],
) -> Option<PartitionedJoin> {
    find_partitioned_join_inner(plan, inputs, false)
}

/// Like [`find_partitioned_join`], but also walks past operators that are safe for
/// partition-preserving in-place join strategy switching (`SMJ <-> HashJoin`):
/// - `AggregateExec` in `SinglePartitioned` mode (with no input ordering requirement)
/// - `SortExec` above the join (e.g., `TopK(fetch=100)` above a post-join aggregate), which
///   sorts its own input and therefore does not depend on the join's output ordering.
fn find_partitioned_join_for_in_place_switch(
    plan: &Arc<dyn ExecutionPlan>,
    inputs: &[usize],
) -> Option<PartitionedJoin> {
    find_partitioned_join_inner(plan, inputs, true)
}

fn find_partitioned_join_inner(
    plan: &Arc<dyn ExecutionPlan>,
    inputs: &[usize],
    allow_in_place_ancestors: bool,
) -> Option<PartitionedJoin> {
    fn is_transparent(node: &Arc<dyn ExecutionPlan>, allow_pure_sort: bool) -> bool {
        node.downcast_ref::<ProjectionExec>().is_some()
            || node.downcast_ref::<FilterExec>().is_some()
            || (allow_pure_sort
                && node
                    .downcast_ref::<SortExec>()
                    .is_some_and(|sort| sort.fetch().is_none()))
    }
    fn find_input(
        node: &Arc<dyn ExecutionPlan>,
        inputs: &[usize],
        allow_pure_sort: bool,
    ) -> Option<usize> {
        let mut node = Arc::clone(node);
        loop {
            if let Some(input) = node.downcast_ref::<StageInputExec<usize>>() {
                return inputs.iter().position(|x| x == input.input());
            }
            if !is_transparent(&node, allow_pure_sort) {
                return None;
            }
            let child = match node.children().as_slice() {
                [child] => Arc::clone(child),
                _ => return None,
            };
            node = child;
        }
    }
    let mut node = Arc::clone(plan);
    let (left_child, right_child, join_type, allow_pure_sort) = loop {
        if let Some(join) = node.downcast_ref::<HashJoinExec>() {
            if !matches!(join.partition_mode(), PartitionMode::Partitioned) || join.null_aware {
                return None;
            }
            break (
                Arc::clone(join.left()),
                Arc::clone(join.right()),
                *join.join_type(),
                false,
            );
        }
        if let Some(join) = node.downcast_ref::<SpillableHashJoinExec>() {
            break (
                Arc::clone(join.left()),
                Arc::clone(join.right()),
                *join.join_type(),
                false,
            );
        }
        if let Some(join) = node.downcast_ref::<SortMergeJoinExec>() {
            break (
                Arc::clone(join.left()),
                Arc::clone(join.right()),
                join.join_type(),
                true,
            );
        }
        let allowed_agg = node.downcast_ref::<AggregateExec>().is_some_and(|x| {
            let no_ordered_aggrs = x.aggr_expr().iter().all(|e| e.order_bys().is_empty());
            if allow_in_place_ancestors {
                // For partition-preserving in-place SMJ -> HashJoin upgrades, allow `Partial`
                // and `SinglePartitioned` aggregates whose aggregate expressions do not require
                // input ordering (even if DataFusion set `InputOrderMode::Sorted` from the SMJ's
                // group-by prefix, because `rewrite_smj_to_partitioned_hash_join` rebuilds the
                // `AggregateExec` so it recomputes `InputOrderMode::Linear`).
                matches!(
                    x.mode(),
                    AggregateMode::Partial | AggregateMode::SinglePartitioned
                ) && no_ordered_aggrs
                    && x.limit_options().is_none()
            } else {
                matches!(x.mode(), AggregateMode::Partial)
                    && x.required_input_ordering().iter().all(Option::is_none)
            }
        });
        let allowed_outer_sort = allow_in_place_ancestors
            && node
                .downcast_ref::<SortExec>()
                .is_some_and(|s| s.preserve_partitioning());
        if !allowed_agg && !allowed_outer_sort && !is_transparent(&node, false) {
            return None;
        }
        let child = match node.children().as_slice() {
            [child] => Arc::clone(child),
            _ => return None,
        };
        node = child;
    };
    let left = find_input(&left_child, inputs, allow_pure_sort)?;
    let right = find_input(&right_child, inputs, allow_pure_sort)?;
    if left == right {
        return None;
    }
    Some(PartitionedJoin {
        left,
        right,
        join_type,
        is_sort_merge: allow_pure_sort,
    })
}

/// Removes pure ordering [`SortExec`] nodes (those with `fetch().is_none()`) from a join
/// input subtree when converting a [`SortMergeJoinExec`] into a [`HashJoinExec`].
fn strip_pure_sorts(
    plan: Arc<dyn ExecutionPlan>,
) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
    plan.transform_up(|node| {
        if let Some(sort) = node.downcast_ref::<SortExec>()
            && sort.fetch().is_none()
        {
            return Ok(Transformed::yes(Arc::clone(sort.input())));
        }
        Ok(Transformed::no(node))
    })
    .map(|t| t.data)
}

/// Chooses the side of a partitioned join to broadcast, if the total shuffle output
/// of that side is at most `threshold_bytes` and the join type allows building the hash
/// table from that side in every task. Since each task has its own copy of the build side,
/// the join must not output unmatched build-side rows.
fn choose_broadcast_side(
    join: &PartitionedJoin,
    sizes: &[Vec<u64>],
    threshold_bytes: u64,
) -> Option<usize> {
    if threshold_bytes == 0 {
        return None;
    }
    let left_total = sizes[join.left]
        .iter()
        .fold(0u64, |acc, &x| acc.saturating_add(x));
    let right_total = sizes[join.right]
        .iter()
        .fold(0u64, |acc, &x| acc.saturating_add(x));
    let left_ok = left_total <= threshold_bytes
        && matches!(
            join.join_type,
            JoinType::Inner | JoinType::Right | JoinType::RightSemi | JoinType::RightAnti
        );
    let right_ok = right_total <= threshold_bytes
        && matches!(
            join.join_type,
            JoinType::Inner | JoinType::Left | JoinType::LeftSemi | JoinType::LeftAnti
        );
    match (left_ok, right_ok) {
        (true, true) if right_total < left_total => Some(join.right),
        (true, _) => Some(join.left),
        (false, true) => Some(join.right),
        (false, false) => None,
    }
}

/// Rewrites a partitioned hash join stage plan into a broadcast (`CollectLeft`) hash join,
/// reading `small_input` as a single broadcast partition and `large_input` as `n` coalesced
/// probe partitions. Swaps the join inputs when `small_is_left` is `false`.
fn rewrite_broadcast_join_plan(
    plan: &Arc<dyn ExecutionPlan>,
    small_input: usize,
    large_input: usize,
    small_is_left: bool,
    n: usize,
) -> Option<Arc<dyn ExecutionPlan>> {
    let result = Arc::clone(plan).transform_up(|node| {
        if let Some(input) = node.downcast_ref::<StageInputExec<usize>>() {
            let partitions = if *input.input() == small_input {
                1
            } else if *input.input() == large_input {
                n
            } else {
                return Ok(Transformed::no(node));
            };
            let properties = PlanProperties::clone(input.properties())
                .with_partitioning(Partitioning::UnknownPartitioning(partitions));
            return Ok(Transformed::yes(Arc::new(StageInputExec::new(
                *input.input(),
                Arc::new(properties),
            )) as Arc<dyn ExecutionPlan>));
        }
        if let Some(hash_join) = node.downcast_ref::<HashJoinExec>().or_else(|| {
            node.downcast_ref::<SpillableHashJoinExec>()
                .map(|s| s.inner().as_ref())
        }) && matches!(hash_join.partition_mode(), PartitionMode::Partitioned)
        {
            // Reconstruct a clean HashJoinExec without any pre-existing local dynamic
            // filter before converting or swapping inputs: DataFusion's `swap_inputs()`
            // asserts `self.dynamic_filter.is_none()` because `FilterPushdown` may have
            // already attached a dynamic filter during physical optimization.
            let clean_join = HashJoinExec::try_new(
                Arc::clone(hash_join.left()),
                Arc::clone(hash_join.right()),
                hash_join.on().to_vec(),
                hash_join.filter().cloned(),
                hash_join.join_type(),
                hash_join.projection.as_deref().map(<[usize]>::to_vec),
                if small_is_left {
                    PartitionMode::CollectLeft
                } else {
                    PartitionMode::Partitioned
                },
                hash_join.null_equality(),
                hash_join.null_aware,
            )?;
            let new: Arc<dyn ExecutionPlan> = if small_is_left {
                Arc::new(clean_join)
            } else {
                clean_join.swap_inputs(PartitionMode::CollectLeft)?
            };
            return Ok(Transformed::yes(new));
        }
        if let Some(smj) = node.downcast_ref::<SortMergeJoinExec>() {
            let left = strip_pure_sorts(Arc::clone(smj.left()))?;
            let right = strip_pure_sorts(Arc::clone(smj.right()))?;
            let clean_join = HashJoinExec::try_new(
                left,
                right,
                smj.on().to_vec(),
                smj.filter().clone(),
                &smj.join_type(),
                smj.projection.clone(),
                if small_is_left {
                    PartitionMode::CollectLeft
                } else {
                    PartitionMode::Partitioned
                },
                smj.null_equality(),
                false,
            )?;
            let new: Arc<dyn ExecutionPlan> = if small_is_left {
                Arc::new(clean_join)
            } else {
                clean_join.swap_inputs(PartitionMode::CollectLeft)?
            };
            return Ok(Transformed::yes(new));
        }
        Ok(Transformed::no(node))
    });
    let plan = match result {
        Ok(x) => x.data,
        Err(e) => {
            warn!("failed to rewrite stage plan for broadcast join: {e}");
            return None;
        }
    };
    (plan.output_partitioning().partition_count() == n).then_some(plan)
}

fn is_smj_supported_join_type(join_type: JoinType) -> bool {
    matches!(
        join_type,
        JoinType::Inner
            | JoinType::Left
            | JoinType::Right
            | JoinType::Full
            | JoinType::LeftSemi
            | JoinType::LeftAnti
            | JoinType::RightSemi
            | JoinType::RightAnti
    )
}

/// Wraps a `HashJoinExec` (including one returned by `HashJoinExec::swap_inputs`, which
/// may be wrapped in a column-reordering `ProjectionExec`) in `SpillableHashJoinExec`.
fn wrap_spillable_hash_join(
    plan: Arc<dyn ExecutionPlan>,
) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
    if let Some(hj) = plan.downcast_ref::<HashJoinExec>() {
        let rebuilt = HashJoinExec::try_new(
            Arc::clone(hj.left()),
            Arc::clone(hj.right()),
            hj.on().to_vec(),
            hj.filter().cloned(),
            hj.join_type(),
            hj.projection.as_deref().map(<[usize]>::to_vec),
            *hj.partition_mode(),
            hj.null_equality(),
            hj.null_aware,
        )?;
        return Ok(Arc::new(SpillableHashJoinExec::try_new(Arc::new(rebuilt))?));
    }
    if let Some(proj) = plan.downcast_ref::<ProjectionExec>() {
        let wrapped_input = wrap_spillable_hash_join(Arc::clone(proj.input()))?;
        return Ok(Arc::new(ProjectionExec::try_new(
            proj.expr().to_vec(),
            wrapped_input,
        )?));
    }
    Ok(plan)
}

/// Returns `true` if `new` preserves the output ordering of `old` (or `old` was unordered).
/// Strict equality is conservative (may reject equivalent orderings with different expressions),
/// which is always safe.
fn ordering_preserved(old: &Arc<dyn ExecutionPlan>, new: &Arc<dyn ExecutionPlan>) -> bool {
    old.output_ordering().is_none() || old.output_ordering() == new.output_ordering()
}

/// Inspects actual post-shuffle per-partition byte sizes to dynamically switch a partitioned
/// join between `SortMergeJoinExec` and `HashJoinExec` / `SpillableHashJoinExec` (analogous
/// to Spark AQE `maxShuffledHashJoinLocalMapThreshold`, plus runtime build-side swap and
/// downgrade to SMJ when a skewed or underestimated build partition exceeds the memory budget).
///
/// Returns `Some((new_plan, now_hash_join))` when the stage plan was rewritten.
#[allow(clippy::too_many_arguments)]
fn maybe_switch_partitioned_join(
    job_id: JobId,
    stage: usize,
    has_consumers: bool,
    can_change_partitions: bool,
    plan: &Arc<dyn ExecutionPlan>,
    sizes: &[Vec<u64>],
    join: &PartitionedJoin,
    partitions: usize,
    options: &AdaptiveCoalesceOptions,
) -> Option<(Arc<dyn ExecutionPlan>, bool)> {
    let limit = options.shuffled_hash_join_max_partition_bytes;
    if limit == 0 {
        return None;
    }
    let must_preserve_ordering = !has_consumers || !can_change_partitions;
    let left_max = sizes[join.left].iter().copied().max().unwrap_or(0);
    let right_max = sizes[join.right].iter().copied().max().unwrap_or(0);
    let left_total = sizes[join.left]
        .iter()
        .fold(0u64, |acc, &x| acc.saturating_add(x));
    let right_total = sizes[join.right]
        .iter()
        .fold(0u64, |acc, &x| acc.saturating_add(x));

    if join.is_sort_merge {
        let build_is_left = match (left_max <= limit, right_max <= limit) {
            (true, true) => left_total <= right_total,
            (true, false) => true,
            (false, true) => false,
            (false, false) => return None,
        };
        let rewritten = rewrite_smj_to_partitioned_hash_join(
            plan,
            build_is_left,
            partitions,
            options.enable_spillable_hash_join,
        )?;
        if must_preserve_ordering && !ordering_preserved(plan, &rewritten) {
            return None;
        }
        debug!(
            "job {job_id} stage {stage} AQE upgraded SortMergeJoinExec -> {}HashJoinExec \
            (build_is_left={build_is_left}, left_max={left_max}, right_max={right_max}, limit={limit})",
            if options.enable_spillable_hash_join {
                "Spillable"
            } else {
                ""
            }
        );
        return Some((rewritten, true));
    }

    // Partitioned HashJoinExec / SpillableHashJoinExec:
    // 1. If the actual right (probe) side is significantly smaller than left (build) at runtime
    //    (>2x smaller) and fits within `limit`, or left exceeds `limit` while right fits, swap
    //    build side to right so we build a much smaller hash table.
    // 2. If left still exceeds `limit` (either right also exceeds `limit` or swap was rejected),
    //    downgrade to external `SortMergeJoinExec`.
    if right_max <= limit
        && (left_max > limit || right_total.saturating_mul(2) < left_total)
        && let Some(rewritten) = swap_partitioned_hash_join_build(plan, partitions)
        && (!must_preserve_ordering || ordering_preserved(plan, &rewritten))
    {
        debug!(
            "job {job_id} stage {stage} AQE swapped partitioned HashJoinExec build side to right \
            (left_total={left_total}, right_total={right_total}, left_max={left_max}, right_max={right_max}, limit={limit})"
        );
        return Some((rewritten, true));
    }
    if left_max <= limit {
        return None;
    }
    if !is_smj_supported_join_type(join.join_type) {
        return None;
    }
    let rewritten = rewrite_partitioned_hash_join_to_smj(plan, partitions)?;
    if must_preserve_ordering && !ordering_preserved(plan, &rewritten) {
        return None;
    }
    debug!(
        "job {job_id} stage {stage} AQE downgraded HashJoinExec -> SortMergeJoinExec \
        (left_max={left_max}, right_max={right_max} > limit={limit})"
    );
    Some((rewritten, false))
}

fn rewrite_smj_to_partitioned_hash_join(
    plan: &Arc<dyn ExecutionPlan>,
    build_is_left: bool,
    partitions: usize,
    enable_spillable: bool,
) -> Option<Arc<dyn ExecutionPlan>> {
    let mut rewritten_once = false;
    let result = Arc::clone(plan).transform_up(|node| {
        if !rewritten_once && let Some(smj) = node.downcast_ref::<SortMergeJoinExec>() {
            rewritten_once = true;
            let left = strip_pure_sorts(Arc::clone(smj.left()))?;
            let right = strip_pure_sorts(Arc::clone(smj.right()))?;
            let clean_join = HashJoinExec::try_new(
                left,
                right,
                smj.on().to_vec(),
                smj.filter().clone(),
                &smj.join_type(),
                smj.projection.clone(),
                PartitionMode::Partitioned,
                smj.null_equality(),
                false,
            )?;
            let join_exec: Arc<dyn ExecutionPlan> = if build_is_left {
                Arc::new(clean_join)
            } else {
                clean_join.swap_inputs(PartitionMode::Partitioned)?
            };
            let join_exec = if enable_spillable {
                wrap_spillable_hash_join(join_exec)?
            } else {
                join_exec
            };
            return Ok(Transformed::yes(join_exec));
        }
        if rewritten_once && let Some(agg) = node.downcast_ref::<AggregateExec>() {
            // Rebuild `AggregateExec` over its new unordered HashJoin child so DataFusion
            // recomputes `InputOrderMode::Linear` instead of retaining a stale `Sorted` /
            // `PartiallySorted` streaming mode derived from the removed `SortMergeJoinExec`.
            let rebuilt = AggregateExec::try_new(
                *agg.mode(),
                agg.group_expr().clone(),
                agg.aggr_expr().to_vec(),
                agg.filter_expr().to_vec(),
                Arc::clone(agg.input()),
                Arc::clone(&agg.input_schema),
            )?;
            return Ok(Transformed::yes(Arc::new(rebuilt) as Arc<dyn ExecutionPlan>));
        }
        Ok(Transformed::no(node))
    });
    match result {
        Ok(x) if x.transformed && x.data.output_partitioning().partition_count() == partitions => {
            Some(x.data)
        }
        Ok(_) => None,
        Err(e) => {
            warn!("failed to upgrade SortMergeJoinExec to partitioned HashJoinExec: {e}");
            None
        }
    }
}

fn swap_partitioned_hash_join_build(
    plan: &Arc<dyn ExecutionPlan>,
    partitions: usize,
) -> Option<Arc<dyn ExecutionPlan>> {
    let mut rewritten_once = false;
    let result = Arc::clone(plan).transform_up(|node| {
        if rewritten_once {
            return Ok(Transformed::no(node));
        }
        let was_spillable = node.downcast_ref::<SpillableHashJoinExec>().is_some();
        if let Some(hash_join) = node.downcast_ref::<HashJoinExec>().or_else(|| {
            node.downcast_ref::<SpillableHashJoinExec>()
                .map(|s| s.inner().as_ref())
        }) && matches!(hash_join.partition_mode(), PartitionMode::Partitioned)
            && !hash_join.null_aware
        {
            rewritten_once = true;
            let clean_join = HashJoinExec::try_new(
                Arc::clone(hash_join.left()),
                Arc::clone(hash_join.right()),
                hash_join.on().to_vec(),
                hash_join.filter().cloned(),
                hash_join.join_type(),
                hash_join.projection.as_deref().map(<[usize]>::to_vec),
                PartitionMode::Partitioned,
                hash_join.null_equality(),
                false,
            )?;
            let swapped = clean_join.swap_inputs(PartitionMode::Partitioned)?;
            let join_exec = if was_spillable {
                wrap_spillable_hash_join(swapped)?
            } else {
                swapped
            };
            return Ok(Transformed::yes(join_exec));
        }
        if rewritten_once && let Some(agg) = node.downcast_ref::<AggregateExec>() {
            // Rebuild `AggregateExec` over its new unordered HashJoin child so DataFusion
            // recomputes `InputOrderMode::Linear` instead of retaining a stale `Sorted` /
            // `PartiallySorted` streaming mode derived from the removed `SortMergeJoinExec`.
            let rebuilt = AggregateExec::try_new(
                *agg.mode(),
                agg.group_expr().clone(),
                agg.aggr_expr().to_vec(),
                agg.filter_expr().to_vec(),
                Arc::clone(agg.input()),
                Arc::clone(&agg.input_schema),
            )?;
            return Ok(Transformed::yes(Arc::new(rebuilt) as Arc<dyn ExecutionPlan>));
        }
        Ok(Transformed::no(node))
    });
    match result {
        Ok(x) if x.transformed && x.data.output_partitioning().partition_count() == partitions => {
            Some(x.data)
        }
        Ok(_) => None,
        Err(e) => {
            warn!("failed to swap partitioned HashJoinExec build side: {e}");
            None
        }
    }
}

fn rewrite_partitioned_hash_join_to_smj(
    plan: &Arc<dyn ExecutionPlan>,
    partitions: usize,
) -> Option<Arc<dyn ExecutionPlan>> {
    let mut rewritten_once = false;
    let result = Arc::clone(plan).transform_up(|node| {
        if !rewritten_once
            && let Some(hash_join) = node.downcast_ref::<HashJoinExec>().or_else(|| {
                node.downcast_ref::<SpillableHashJoinExec>()
                    .map(|s| s.inner().as_ref())
            })
            && matches!(hash_join.partition_mode(), PartitionMode::Partitioned)
            && !hash_join.null_aware
            && !hash_join.on().is_empty()
            && is_smj_supported_join_type(*hash_join.join_type())
        {
            rewritten_once = true;
            let left_exprs: Vec<PhysicalSortExpr> = hash_join
                .on()
                .iter()
                .map(|(l, _)| PhysicalSortExpr::new(Arc::clone(l), SortOptions::default()))
                .collect();
            let right_exprs: Vec<PhysicalSortExpr> = hash_join
                .on()
                .iter()
                .map(|(_, r)| PhysicalSortExpr::new(Arc::clone(r), SortOptions::default()))
                .collect();
            let (Some(left_ordering), Some(right_ordering)) =
                (LexOrdering::new(left_exprs), LexOrdering::new(right_exprs))
            else {
                return Ok(Transformed::no(node));
            };
            let left_sorted: Arc<dyn ExecutionPlan> = Arc::new(
                SortExec::new(left_ordering, Arc::clone(hash_join.left()))
                    .with_preserve_partitioning(true),
            );
            let right_sorted: Arc<dyn ExecutionPlan> = Arc::new(
                SortExec::new(right_ordering, Arc::clone(hash_join.right()))
                    .with_preserve_partitioning(true),
            );
            let sort_options = vec![SortOptions::default(); hash_join.on().len()];
            let mut smj = SortMergeJoinExec::try_new(
                left_sorted,
                right_sorted,
                hash_join.on().to_vec(),
                hash_join.filter().cloned(),
                *hash_join.join_type(),
                sort_options,
                hash_join.null_equality(),
            )?;
            if let Some(projection) = hash_join.projection.as_deref() {
                smj = smj.with_projection(Some(projection.to_vec()))?;
            }
            return Ok(Transformed::yes(Arc::new(smj) as Arc<dyn ExecutionPlan>));
        }
        if rewritten_once && let Some(agg) = node.downcast_ref::<AggregateExec>() {
            // Rebuild `AggregateExec` over its new unordered HashJoin child so DataFusion
            // recomputes `InputOrderMode::Linear` instead of retaining a stale `Sorted` /
            // `PartiallySorted` streaming mode derived from the removed `SortMergeJoinExec`.
            let rebuilt = AggregateExec::try_new(
                *agg.mode(),
                agg.group_expr().clone(),
                agg.aggr_expr().to_vec(),
                agg.filter_expr().to_vec(),
                Arc::clone(agg.input()),
                Arc::clone(&agg.input_schema),
            )?;
            return Ok(Transformed::yes(Arc::new(rebuilt) as Arc<dyn ExecutionPlan>));
        }
        Ok(Transformed::no(node))
    });
    match result {
        Ok(x) if x.transformed && x.data.output_partitioning().partition_count() == partitions => {
            Some(x.data)
        }
        Ok(_) => None,
        Err(e) => {
            warn!("failed to downgrade partitioned HashJoinExec to SortMergeJoinExec: {e}");
            None
        }
    }
}

/// Converts a partitioned hash join stage into a broadcast (`CollectLeft`) hash join,
/// reading the small side in full in every task and coalescing the large (probe) side.
#[allow(clippy::too_many_arguments)]
fn convert_to_broadcast_join(
    job_id: JobId,
    job: &mut JobDescriptor,
    stage: usize,
    inputs: &[usize],
    producers: &[usize],
    sizes: &[Vec<u64>],
    join: &PartitionedJoin,
    small: usize,
    options: &AdaptiveCoalesceOptions,
) -> bool {
    let large = if small == join.left {
        join.right
    } else {
        join.left
    };
    let small_input = inputs[small];
    let large_input = inputs[large];
    let large_bytes = &sizes[large];
    let large_total = large_bytes
        .iter()
        .fold(0u64, |acc, &x| acc.saturating_add(x));
    let target = effective_target_partition_bytes(
        large_total,
        options.target_partition_bytes,
        options.min_partitions,
    );
    let ranges = coalesce_partitions(large_bytes, target);
    let n = ranges.len();
    let partitions = large_bytes.len();
    // Both sides are already hash-partitioned on storage; converting to broadcast only pays
    // off when coalescing actually reduces the probe task count (`n < partitions`) and the
    // amplified small-side read/build volume stays within the threshold.
    // With worker-level broadcast caching and shared `PreparedHashJoinBuild`, amplification
    // scales with `min(n, broadcast_workers)` rather than `n`.
    if n == 0 || n >= partitions {
        return false;
    }
    let small_total = sizes[small]
        .iter()
        .fold(0u64, |acc, &x| acc.saturating_add(x));
    let amplification = if options.broadcast_workers > 0 {
        n.min(options.broadcast_workers)
    } else {
        n
    };
    if small_total.saturating_mul(amplification as u64) > options.broadcast_join_threshold_bytes {
        return false;
    }
    let single_region = job
        .topology
        .regions
        .iter()
        .any(|r| r.tasks.iter().filter(|t| t.stage == stage).count() > 1);
    if !single_region && n > 1 {
        return false;
    }
    // Never strip SortExec / SortMergeJoinExec ordering from a consumerless final stage
    // whose output ordering may satisfy a query-level `SORT BY`.
    if join.is_sort_merge
        && job.topology.stages[stage].consumers.is_empty()
        && job.graph.stages()[stage].plan.output_ordering().is_some()
    {
        return false;
    }
    let Some(plan) = rewrite_broadcast_join_plan(
        &job.graph.stages()[stage].plan,
        small_input,
        large_input,
        small == join.left,
        n,
    ) else {
        debug!("job {job_id} stage {stage} cannot be converted to broadcast join");
        return false;
    };
    let specs = ranges
        .into_iter()
        .map(|range| CoalescedPartition { range, slice: None })
        .collect();
    debug!(
        "job {job_id} stage {stage} converted to broadcast join: \
        broadcast input {small_input} (stage {}), probe input {large_input} (stage {}) \
        coalesced to {n} partitions ({large_total} bytes, target {target} bytes)",
        producers[small], producers[large],
    );
    job.graph.set_stage_plan(stage, plan);
    job.stages[stage]
        .tasks
        .resize_with(n, || TaskDescriptor { attempts: vec![] });
    job.stages[stage].coalesced = Some(StageCoalesce {
        partitions: specs,
        producers: vec![producers[large]],
        broadcast_input: Some(small_input),
    });
    resize_stage_topology(job, stage, n);
    true
}

/// Updates the task regions of `job` after `stage` has been resized to `n` partitions.
/// Handles both stages whose partitions all live in a single region and stages whose
/// partitions were sliced into one-task regions (such as final stages).
fn resize_stage_topology(job: &mut JobDescriptor, stage: usize, n: usize) {
    job.topology.resize_stage_partitions(stage, n);
    for (r, region) in job.topology.regions.iter().enumerate() {
        if region.tasks.is_empty() {
            job.regions[r].state = TaskRegionState::Succeeded;
        }
    }
}

/// Returns the plan input index and the join side of the shuffle inputs of a partitioned
/// hash join that can be split for skewed partitions.
///
/// The stage plan must consist of a single partitioned hash join whose children read
/// two different shuffle inputs, optionally through projections or filters, and only
/// such operators or partial aggregates can appear above the join.
/// A side can be split when each task reading a slice of that side and the full other
/// side produces disjoint output, which depends on the join type.
fn find_skew_join_inputs(
    plan: &Arc<dyn ExecutionPlan>,
    inputs: &[usize],
) -> Option<[Option<usize>; 2]> {
    let join = find_partitioned_join(plan, inputs)?;
    let left_ok = matches!(
        join.join_type,
        JoinType::Inner
            | JoinType::Left
            | JoinType::LeftSemi
            | JoinType::LeftAnti
            | JoinType::LeftMark
    );
    let right_ok = matches!(
        join.join_type,
        JoinType::Inner
            | JoinType::Right
            | JoinType::RightSemi
            | JoinType::RightAnti
            | JoinType::RightMark
    );
    Some([left_ok.then_some(join.left), right_ok.then_some(join.right)])
}

/// Returns, for each partition, the producer stage to slice and the number of slices
/// if the partition is skewed, or [None] if no partition is skewed.
fn find_skewed_partitions(
    plan: &Arc<dyn ExecutionPlan>,
    inputs: &[usize],
    producers: &[usize],
    sizes: &[Vec<u64>],
    options: &SkewJoinOptions,
    target: u64,
) -> Option<Vec<Option<(usize, usize)>>> {
    let sides = find_skew_join_inputs(plan, inputs)?;
    let partitions = sizes.first()?.len();
    let mut output = vec![None; partitions];
    let mut found = false;
    for side in sides.into_iter().flatten() {
        // A producer stage read by both sides cannot be sliced for one side only.
        if producers.iter().filter(|x| **x == producers[side]).count() > 1 {
            continue;
        }
        let mut nonzero = sizes[side]
            .iter()
            .copied()
            .filter(|x| *x > 0)
            .collect::<Vec<_>>();
        if nonzero.is_empty() {
            continue;
        }
        nonzero.sort_unstable();
        let median = nonzero[nonzero.len() / 2];
        let threshold = ((median as f64 * options.factor) as u64).max(options.threshold_bytes);
        for (p, &size) in sizes[side].iter().enumerate() {
            if size > threshold && output[p].is_none() {
                let count = size
                    .div_ceil(target.max(1))
                    .clamp(2, MAX_SKEW_SPLITS as u64) as usize;
                output[p] = Some((producers[side], count));
                found = true;
            }
        }
    }
    found.then_some(output)
}

/// Coalesces the partitions of stages in task regions that are about to be scheduled
/// for the first time.
pub(crate) fn coalesce_job_stages(
    job_id: JobId,
    job: &mut JobDescriptor,
    options: &AdaptiveCoalesceOptions,
) {
    if !matches!(
        job.graph.shuffle_backend(),
        ShuffleBackendKind::Storage { .. }
    ) {
        return;
    }
    let mut candidates = vec![];
    for (r, region) in job.topology.regions.iter().enumerate() {
        let ready = region
            .dependencies
            .iter()
            .all(|d| matches!(job.regions[*d].state, TaskRegionState::Succeeded));
        let fresh = region
            .tasks
            .iter()
            .all(|t| job.stages[t.stage].tasks[t.partition].attempts.is_empty());
        if !ready || !fresh {
            continue;
        }
        for t in &region.tasks {
            if t.partition != 0 {
                continue;
            }
            let partitions = job.stages[t.stage].tasks.len();
            let count = region.tasks.iter().filter(|x| x.stage == t.stage).count();
            if count == partitions {
                candidates.push((r, t.stage));
            } else if count == 1 && region.tasks.len() == 1 {
                // Sliced stage (one region per partition, e.g. a final join stage):
                // eligible once every partition's region is ready and fresh.
                let all_ready_and_fresh = (0..partitions).all(|p| {
                    job.topology
                        .task_regions
                        .get(&crate::driver::job_scheduler::topology::TaskTopology {
                            stage: t.stage,
                            partition: p,
                        })
                        .is_some_and(|&pr| {
                            job.topology.regions[pr].tasks.len() == 1
                                && job.topology.regions[pr].dependencies.iter().all(|d| {
                                    matches!(job.regions[*d].state, TaskRegionState::Succeeded)
                                })
                                && job.stages[t.stage].tasks[p].attempts.is_empty()
                        })
                });
                if all_ready_and_fresh {
                    candidates.push((r, t.stage));
                }
            }
        }
    }
    for (_, stage) in candidates {
        coalesce_stage(job_id, job, stage, options);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::driver::job_scheduler::state::TaskState;

    #[test]
    fn test_coalesce_partitions() {
        assert_eq!(coalesce_partitions(&[], 10), Vec::<Range<usize>>::new());
        assert_eq!(coalesce_partitions(&[1, 2, 3, 4], 100), vec![0..4]);
        assert_eq!(coalesce_partitions(&[5, 5, 5, 5], 10), vec![0..2, 2..4]);
        assert_eq!(
            coalesce_partitions(&[20, 1, 1, 20], 10),
            vec![0..1, 1..3, 3..4]
        );
        assert_eq!(coalesce_partitions(&[0, 0, 0], 1), vec![0..3]);
    }

    #[test]
    fn test_coalesce_job_stages() -> crate::error::ExecutionResult<()> {
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::datasource::memory::MemorySourceConfig;
        use datafusion::execution::TaskContext;
        use datafusion::physical_expr::expressions::Column;
        use datafusion::physical_plan::repartition::RepartitionExec;

        use crate::driver::job_scheduler::state::{JobState, TaskAttemptDescriptor};
        use crate::job_graph::{JobGraph, JobGraphOptions};
        use crate::shuffle::ShuffleCompression;
        use crate::task::stats::TaskShuffleStats;

        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]));
        let hash = |n| Partitioning::Hash(vec![Arc::new(Column::new("a", 0)) as _], n);
        let input = MemorySourceConfig::try_new_exec(&vec![vec![]; 4], schema, None)?;
        let plan = Arc::new(RepartitionExec::try_new(
            Arc::new(RepartitionExec::try_new(input, hash(4))?),
            hash(2),
        )?);
        let graph = JobGraph::try_new(
            plan,
            JobGraphOptions {
                shuffle_backend: ShuffleBackendKind::Storage {
                    path: None,
                    max_file_size: 1,
                    compression: ShuffleCompression::None,
                },
            },
        )?;
        let mut job =
            JobDescriptor::try_new(graph, JobState::Draining, Arc::new(TaskContext::default()))?;
        // stage 0: map, stage 1: merge, stage 2: map reading the merged partitions, ...
        assert!(is_shuffle_merge_stage(&job, 1));
        let consumer = 2;
        assert_eq!(job.stages[consumer].tasks.len(), 4);
        for (stage, bytes) in [(0, vec![1, 1, 1, 1]), (1, vec![10, 10, 1, 1])] {
            for (task, b) in job.stages[stage].tasks.iter_mut().zip(bytes) {
                task.attempts.push(TaskAttemptDescriptor {
                    state: TaskState::Succeeded,
                    messages: vec![],
                    cause: None,
                    job_output_fetched: false,
                    shuffle_stats: Some(TaskShuffleStats {
                        channel_bytes: vec![b],
                        channel_records: vec![1],
                    }),
                    started_at: None,
                    duration: None,
                    speculative: false,
                });
            }
        }
        for (r, region) in job.topology.regions.iter().enumerate() {
            if region.tasks.iter().all(|t| t.stage <= 1) {
                job.regions[r].state = TaskRegionState::Succeeded;
            }
        }
        let options = AdaptiveCoalesceOptions {
            target_partition_bytes: 12,
            ..Default::default()
        };
        coalesce_job_stages(JobId::from(1), &mut job, &options);
        let coalesced = job.stages[consumer]
            .coalesced
            .clone()
            .ok_or_else(|| crate::error::ExecutionError::InternalError("not coalesced".into()))?;
        assert_eq!(
            coalesced
                .partitions
                .iter()
                .map(|x| x.range.clone())
                .collect::<Vec<_>>(),
            vec![0..1, 1..4]
        );
        assert_eq!(coalesced.producers, vec![1]);
        assert_eq!(job.stages[consumer].tasks.len(), 2);
        assert_eq!(
            job.graph.stages()[consumer]
                .plan
                .output_partitioning()
                .partition_count(),
            2
        );
        let tasks = job
            .topology
            .regions
            .iter()
            .flat_map(|r| &r.tasks)
            .filter(|t| t.stage == consumer)
            .count();
        assert_eq!(tasks, 2);
        // The decision is never revisited.
        coalesce_job_stages(JobId::from(1), &mut job, &options);
        assert_eq!(job.stages[consumer].tasks.len(), 2);
        Ok(())
    }

    #[test]
    fn test_build_partition_specs_with_skew() {
        let slice = |index| Some((7, FileSlice { index, count: 2 }));
        let specs = build_partition_specs(&[1, 1, 100, 1, 1], 10, &[None, None, Some((7, 2))]);
        assert_eq!(
            specs,
            vec![
                CoalescedPartition {
                    range: 0..2,
                    slice: None
                },
                CoalescedPartition {
                    range: 2..3,
                    slice: slice(0)
                },
                CoalescedPartition {
                    range: 2..3,
                    slice: slice(1)
                },
                CoalescedPartition {
                    range: 3..5,
                    slice: None
                },
            ]
        );
    }

    #[test]
    fn test_find_skew_join_inputs() -> datafusion::common::Result<()> {
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::common::NullEquality;
        use datafusion::physical_expr::EquivalenceProperties;
        use datafusion::physical_expr::expressions::Column;
        use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};

        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]));
        let input = |i: usize| -> Arc<dyn ExecutionPlan> {
            Arc::new(StageInputExec::new(
                i,
                Arc::new(PlanProperties::new(
                    EquivalenceProperties::new(schema.clone()),
                    Partitioning::UnknownPartitioning(4),
                    EmissionType::Incremental,
                    Boundedness::Bounded,
                )),
            ))
        };
        let join = |join_type, mode| -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
            Ok(Arc::new(HashJoinExec::try_new(
                input(0),
                input(1),
                vec![(
                    Arc::new(Column::new("a", 0)) as _,
                    Arc::new(Column::new("a", 0)) as _,
                )],
                None,
                &join_type,
                None,
                mode,
                NullEquality::NullEqualsNothing,
                false,
            )?))
        };
        let inputs = [0, 1];
        assert_eq!(
            find_skew_join_inputs(&join(JoinType::Inner, PartitionMode::Partitioned)?, &inputs),
            Some([Some(0), Some(1)])
        );
        assert_eq!(
            find_skew_join_inputs(&join(JoinType::Left, PartitionMode::Partitioned)?, &inputs),
            Some([Some(0), None])
        );
        assert_eq!(
            find_skew_join_inputs(
                &join(JoinType::RightAnti, PartitionMode::Partitioned)?,
                &inputs
            ),
            Some([None, Some(1)])
        );
        assert_eq!(
            find_skew_join_inputs(&join(JoinType::Full, PartitionMode::Partitioned)?, &inputs),
            Some([None, None])
        );
        assert_eq!(
            find_skew_join_inputs(&join(JoinType::Inner, PartitionMode::CollectLeft)?, &inputs),
            None
        );
        let filtered: Arc<dyn ExecutionPlan> = Arc::new(FilterExec::try_new(
            Arc::new(datafusion::physical_expr::expressions::Literal::new(
                datafusion::common::ScalarValue::Boolean(Some(true)),
            )),
            join(JoinType::Inner, PartitionMode::Partitioned)?,
        )?);
        assert_eq!(
            find_skew_join_inputs(&filtered, &inputs),
            Some([Some(0), Some(1)])
        );
        Ok(())
    }

    #[test]
    fn test_effective_target_partition_bytes() {
        let mib = 1024 * 1024;
        assert_eq!(
            effective_target_partition_bytes(1000 * mib, 64 * mib, 0),
            64 * mib
        );
        assert_eq!(
            effective_target_partition_bytes(1000 * mib, 64 * mib, 100),
            10 * mib
        );
        assert_eq!(
            effective_target_partition_bytes(10 * mib, 64 * mib, 100),
            mib
        );
    }

    #[test]
    fn test_choose_broadcast_side() {
        let make = |join_type| PartitionedJoin {
            left: 0,
            right: 1,
            join_type,
            is_sort_merge: false,
        };
        let small = vec![10, 10, 10, 10]; // 40 bytes
        let smaller = vec![5, 5, 5, 5]; // 20 bytes
        let large = vec![1000, 1000, 1000, 1000]; // 4000 bytes

        // Threshold 0 disables conversion.
        assert_eq!(
            choose_broadcast_side(&make(JoinType::Inner), &[small.clone(), large.clone()], 0),
            None
        );
        // Inner join picks whichever side is <= threshold, or the smaller side if both qualify.
        assert_eq!(
            choose_broadcast_side(&make(JoinType::Inner), &[small.clone(), large.clone()], 100),
            Some(0)
        );
        assert_eq!(
            choose_broadcast_side(&make(JoinType::Inner), &[large.clone(), small.clone()], 100),
            Some(1)
        );
        assert_eq!(
            choose_broadcast_side(
                &make(JoinType::Inner),
                &[small.clone(), smaller.clone()],
                100
            ),
            Some(1)
        );
        assert_eq!(
            choose_broadcast_side(&make(JoinType::Inner), &[small.clone(), small.clone()], 100),
            Some(0)
        );
        assert_eq!(
            choose_broadcast_side(&make(JoinType::Inner), &[large.clone(), large.clone()], 100),
            None
        );
        // Left outer/semi/anti joins can only broadcast the right side.
        for jt in [JoinType::Left, JoinType::LeftSemi, JoinType::LeftAnti] {
            assert_eq!(
                choose_broadcast_side(&make(jt), &[small.clone(), large.clone()], 100),
                None
            );
            assert_eq!(
                choose_broadcast_side(&make(jt), &[large.clone(), small.clone()], 100),
                Some(1)
            );
        }
        // Right outer/semi/anti joins can only broadcast the left side.
        for jt in [JoinType::Right, JoinType::RightSemi, JoinType::RightAnti] {
            assert_eq!(
                choose_broadcast_side(&make(jt), &[small.clone(), large.clone()], 100),
                Some(0)
            );
            assert_eq!(
                choose_broadcast_side(&make(jt), &[large.clone(), small.clone()], 100),
                None
            );
        }
        // Full outer join can never broadcast either side.
        assert_eq!(
            choose_broadcast_side(&make(JoinType::Full), &[small.clone(), small], 100),
            None
        );
    }

    fn build_partitioned_hash_join_job(
        join_type: JoinType,
        num_partitions: usize,
        left_bytes: Vec<u64>,
        right_bytes: Vec<u64>,
        add_downstream_shuffle: bool,
    ) -> crate::error::ExecutionResult<(JobDescriptor, usize)> {
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::common::NullEquality;
        use datafusion::datasource::memory::MemorySourceConfig;
        use datafusion::execution::TaskContext;
        use datafusion::physical_expr::expressions::Column;
        use datafusion::physical_plan::repartition::RepartitionExec;

        use crate::driver::job_scheduler::state::{JobState, TaskAttemptDescriptor};
        use crate::job_graph::{JobGraph, JobGraphOptions};
        use crate::shuffle::ShuffleCompression;
        use crate::task::stats::TaskShuffleStats;

        let left_schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]));
        let right_schema = Arc::new(Schema::new(vec![Field::new("b", DataType::Int32, false)]));
        let side = |schema: Arc<Schema>,
                    col_name: &str|
         -> crate::error::ExecutionResult<Arc<dyn ExecutionPlan>> {
            let src =
                MemorySourceConfig::try_new_exec(&vec![vec![]; num_partitions], schema, None)?;
            Ok(Arc::new(RepartitionExec::try_new(
                src,
                Partitioning::Hash(
                    vec![Arc::new(Column::new(col_name, 0)) as _],
                    num_partitions,
                ),
            )?))
        };
        let join: Arc<dyn ExecutionPlan> = Arc::new(HashJoinExec::try_new(
            side(left_schema, "a")?,
            side(right_schema, "b")?,
            vec![(
                Arc::new(Column::new("a", 0)) as _,
                Arc::new(Column::new("b", 0)) as _,
            )],
            None,
            &join_type,
            None,
            PartitionMode::Partitioned,
            NullEquality::NullEqualsNothing,
            false,
        )?);
        let plan: Arc<dyn ExecutionPlan> = if add_downstream_shuffle {
            Arc::new(RepartitionExec::try_new(
                join,
                Partitioning::Hash(vec![Arc::new(Column::new("a", 0)) as _], 2),
            )?)
        } else {
            join
        };
        let graph = JobGraph::try_new(
            plan,
            JobGraphOptions {
                shuffle_backend: ShuffleBackendKind::Storage {
                    path: None,
                    max_file_size: 1024,
                    compression: ShuffleCompression::None,
                },
            },
        )?;
        let mut job =
            JobDescriptor::try_new(graph, JobState::Draining, Arc::new(TaskContext::default()))?;

        // Find the join stage and its two upstream shuffle merge stages.
        let join_stage = job
            .graph
            .stages()
            .iter()
            .position(|s| {
                let mut found = false;
                let _ = s.plan.apply(|n| {
                    if n.downcast_ref::<HashJoinExec>().is_some() {
                        found = true;
                        return Ok(datafusion::common::tree_node::TreeNodeRecursion::Stop);
                    }
                    Ok(datafusion::common::tree_node::TreeNodeRecursion::Continue)
                });
                found
            })
            .ok_or_else(|| {
                crate::error::ExecutionError::InternalError("join stage not found".into())
            })?;

        let merge_stages: Vec<usize> = job.graph.stages()[join_stage]
            .inputs
            .iter()
            .map(|input| input.stage)
            .collect();
        assert_eq!(merge_stages.len(), 2);
        assert!(is_shuffle_merge_stage(&job, merge_stages[0]));
        assert!(is_shuffle_merge_stage(&job, merge_stages[1]));

        // Mark all stages before join_stage as succeeded, attaching shuffle stats to merge stages.
        for s in 0..join_stage {
            let per_partition_bytes = if s == merge_stages[0] {
                Some(&left_bytes)
            } else if s == merge_stages[1] {
                Some(&right_bytes)
            } else {
                None
            };
            for (p, task) in job.stages[s].tasks.iter_mut().enumerate() {
                let bytes = per_partition_bytes.map_or(1, |v| v[p]);
                task.attempts.push(TaskAttemptDescriptor {
                    state: TaskState::Succeeded,
                    messages: vec![],
                    cause: None,
                    job_output_fetched: false,
                    shuffle_stats: Some(TaskShuffleStats {
                        channel_bytes: vec![bytes],
                        channel_records: vec![1],
                    }),
                    started_at: None,
                    duration: None,
                    speculative: false,
                });
            }
        }
        for (r, region) in job.topology.regions.iter().enumerate() {
            if region.tasks.iter().all(|t| t.stage < join_stage) {
                job.regions[r].state = TaskRegionState::Succeeded;
            }
        }
        Ok((job, join_stage))
    }

    #[test]
    fn test_adaptive_broadcast_join_conversion_small_left_and_right()
    -> crate::error::ExecutionResult<()> {
        for small_side in [0usize, 1] {
            let (left_bytes, right_bytes) = if small_side == 0 {
                (vec![10, 10, 10, 10], vec![1000, 1000, 1000, 1000])
            } else {
                (vec![1000, 1000, 1000, 1000], vec![10, 10, 10, 10])
            };
            let (mut job, join_stage) =
                build_partitioned_hash_join_job(JoinType::Inner, 4, left_bytes, right_bytes, true)?;
            let options = AdaptiveCoalesceOptions {
                target_partition_bytes: 2500, // 4x1000 -> 2 coalesced probe partitions [0..2, 2..4]
                broadcast_join_threshold_bytes: 100,
                ..Default::default()
            };
            coalesce_job_stages(JobId::from(10 + small_side as u64), &mut job, &options);

            let coalesced = job.stages[join_stage].coalesced.as_ref().ok_or_else(|| {
                crate::error::ExecutionError::InternalError(format!(
                    "expected broadcast conversion for small_side={small_side}"
                ))
            })?;
            assert_eq!(coalesced.broadcast_input, Some(small_side));
            assert_eq!(
                coalesced
                    .partitions
                    .iter()
                    .map(|p| p.range.clone())
                    .collect::<Vec<_>>(),
                vec![0..2, 2..4]
            );
            assert_eq!(job.stages[join_stage].tasks.len(), 2);

            let mut collect_left = false;
            job.graph.stages()[join_stage].plan.apply(|node| {
                if let Some(join) = node.downcast_ref::<HashJoinExec>() {
                    collect_left = matches!(join.partition_mode(), PartitionMode::CollectLeft);
                    assert_eq!(join.left().output_partitioning().partition_count(), 1);
                    assert_eq!(join.right().output_partitioning().partition_count(), 2);
                }
                Ok(datafusion::common::tree_node::TreeNodeRecursion::Continue)
            })?;
            assert!(
                collect_left,
                "HashJoinExec was not converted to CollectLeft for small_side={small_side}"
            );
            assert_eq!(
                job.graph.stages()[join_stage]
                    .plan
                    .output_partitioning()
                    .partition_count(),
                2
            );
        }
        Ok(())
    }

    #[test]
    fn test_adaptive_broadcast_join_above_threshold_stays_partitioned()
    -> crate::error::ExecutionResult<()> {
        let (mut job, join_stage) = build_partitioned_hash_join_job(
            JoinType::Inner,
            4,
            vec![1000, 1000, 1000, 1000],
            vec![1000, 1000, 1000, 1000],
            true,
        )?;
        let options = AdaptiveCoalesceOptions {
            target_partition_bytes: 2500,
            broadcast_join_threshold_bytes: 100,
            ..Default::default()
        };
        coalesce_job_stages(JobId::from(20), &mut job, &options);
        assert!(job.stages[join_stage].coalesced.is_none());
        let mut stayed_partitioned = false;
        job.graph.stages()[join_stage].plan.apply(|node| {
            if let Some(join) = node.downcast_ref::<HashJoinExec>() {
                stayed_partitioned = matches!(join.partition_mode(), PartitionMode::Partitioned);
            }
            Ok(datafusion::common::tree_node::TreeNodeRecursion::Continue)
        })?;
        assert!(stayed_partitioned);
        Ok(())
    }

    #[test]
    fn test_adaptive_broadcast_join_skips_when_not_coalesced_or_amplified()
    -> crate::error::ExecutionResult<()> {
        // Case 1: probe side does not coalesce (`n == partitions == 4`): broadcasting would
        // amplify small-side reads and hash-table builds 4x without reducing task count.
        let (mut job, join_stage) = build_partitioned_hash_join_job(
            JoinType::Inner,
            4,
            vec![10, 10, 10, 10], // total = 40 <= 100
            vec![1000, 1000, 1000, 1000],
            true,
        )?;
        let options = AdaptiveCoalesceOptions {
            target_partition_bytes: 1000, // 4x1000 -> stays 4 partitions (n == partitions)
            broadcast_join_threshold_bytes: 1000,
            ..Default::default()
        };
        coalesce_job_stages(JobId::from(21), &mut job, &options);
        assert!(job.stages[join_stage].coalesced.is_none());

        // Case 2: probe coalesces 4 -> 2, but `small_total * n = 80 * 2 = 160 > 100`.
        let (mut job2, join_stage2) = build_partitioned_hash_join_job(
            JoinType::Inner,
            4,
            vec![20, 20, 20, 20], // total = 80 <= 100, but 80 * 2 = 160 > 100
            vec![1000, 1000, 1000, 1000],
            true,
        )?;
        let options2 = AdaptiveCoalesceOptions {
            target_partition_bytes: 2500, // 4x1000 -> 2 partitions
            broadcast_join_threshold_bytes: 100,
            ..Default::default()
        };
        coalesce_job_stages(JobId::from(22), &mut job2, &options2);
        assert!(
            job2.stages[join_stage2]
                .coalesced
                .as_ref()
                .and_then(|c| c.broadcast_input)
                .is_none()
        );
        Ok(())
    }

    #[test]
    fn test_adaptive_broadcast_join_ineligible_join_types() -> crate::error::ExecutionResult<()> {
        let cases = [
            (JoinType::Full, vec![10, 10, 10, 10], vec![10, 10, 10, 10]),
            (
                JoinType::Left,
                vec![10, 10, 10, 10],
                vec![1000, 1000, 1000, 1000],
            ),
            (
                JoinType::Right,
                vec![1000, 1000, 1000, 1000],
                vec![10, 10, 10, 10],
            ),
        ];
        for (idx, (join_type, left_bytes, right_bytes)) in cases.into_iter().enumerate() {
            let (mut job, join_stage) =
                build_partitioned_hash_join_job(join_type, 4, left_bytes, right_bytes, true)?;
            let options = AdaptiveCoalesceOptions {
                target_partition_bytes: 2500,
                broadcast_join_threshold_bytes: 100,
                ..Default::default()
            };
            coalesce_job_stages(JobId::from(30 + idx as u64), &mut job, &options);
            assert!(
                job.stages[join_stage]
                    .coalesced
                    .as_ref()
                    .and_then(|c| c.broadcast_input)
                    .is_none(),
                "ineligible join {join_type:?} should not convert to broadcast"
            );
            let mut stayed_partitioned = false;
            job.graph.stages()[join_stage].plan.apply(|node| {
                if let Some(join) = node.downcast_ref::<HashJoinExec>() {
                    stayed_partitioned =
                        matches!(join.partition_mode(), PartitionMode::Partitioned);
                }
                Ok(datafusion::common::tree_node::TreeNodeRecursion::Continue)
            })?;
            assert!(
                stayed_partitioned,
                "ineligible join {join_type:?} should stay Partitioned"
            );
        }
        Ok(())
    }

    /// Self-contained benchmark/E2E test exercising all 3 AQE optimizations
    /// (coalescing, skew join splitting, runtime broadcast join conversion),
    /// distributed dynamic filter pushdown, and cache-aware Rendezvous task assignment.
    #[test]
    fn test_distributed_aqe_dynamic_filter_and_cache_aware_benchmark()
    -> Result<(), Box<dyn std::error::Error>> {
        use std::collections::{HashMap, HashSet};
        use std::time::Instant;

        use datafusion::arrow::array::{BooleanArray, Int64Array, RecordBatch};
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::common::ScalarValue;
        use datafusion::datasource::memory::MemorySourceConfig;
        use datafusion::execution::TaskContext;
        use datafusion::logical_expr::Operator;
        use datafusion::physical_expr::PhysicalExpr;
        use datafusion::physical_expr::expressions::{
            BinaryExpr, Column, DynamicFilterPhysicalExpr, Literal,
        };
        use datafusion::physical_plan::repartition::RepartitionExec;

        use crate::driver::job_scheduler::state::{JobState, TaskAttemptDescriptor};
        use crate::driver::task_assigner::{TaskAssigner, TaskAssignerOptions};
        use crate::dynamic_filter::{
            DynamicFilterCoordinator, DynamicFilterRegistry, DynamicFilterTarget,
            encode_dynamic_filter_update,
        };
        use crate::id::{TaskKey, WorkerId};
        use crate::job_graph::{JobGraph, JobGraphOptions, TaskPlacement};
        use crate::proto::RemoteExecutionCodec;
        use crate::shuffle::ShuffleCompression;
        use crate::task::scheduling::{TaskOutputKind, TaskRegion, TaskSet, TaskSetEntry};
        use crate::task::stats::TaskShuffleStats;

        let bench_start = Instant::now();
        let mib = 1024 * 1024u64;

        // -------------------------------------------------------------------------
        // 1. AQE Optimization 1: Runtime Partition Coalescing (16 -> 4 partitions)
        // -------------------------------------------------------------------------
        let t0 = Instant::now();
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]));
        let hash = |n| Partitioning::Hash(vec![Arc::new(Column::new("a", 0)) as _], n);
        let input = MemorySourceConfig::try_new_exec(&vec![vec![]; 16], schema, None)?;
        let coalesce_plan = Arc::new(RepartitionExec::try_new(
            Arc::new(RepartitionExec::try_new(input, hash(16))?),
            hash(4),
        )?);
        let coalesce_graph = JobGraph::try_new(
            coalesce_plan,
            JobGraphOptions {
                shuffle_backend: ShuffleBackendKind::Storage {
                    path: None,
                    max_file_size: 16 * mib as usize,
                    compression: ShuffleCompression::None,
                },
            },
        )?;
        let mut coalesce_job = JobDescriptor::try_new(
            coalesce_graph,
            JobState::Draining,
            Arc::new(TaskContext::default()),
        )?;
        for stage in 0..=1 {
            for task in &mut coalesce_job.stages[stage].tasks {
                task.attempts.push(TaskAttemptDescriptor {
                    state: TaskState::Succeeded,
                    messages: vec![],
                    cause: None,
                    job_output_fetched: false,
                    shuffle_stats: Some(TaskShuffleStats {
                        channel_bytes: vec![100 * 1024], // 100 KiB per partition
                        channel_records: vec![1000],
                    }),
                    started_at: None,
                    duration: None,
                    speculative: false,
                });
            }
        }
        for (r, region) in coalesce_job.topology.regions.iter().enumerate() {
            if region.tasks.iter().all(|t| t.stage <= 1) {
                coalesce_job.regions[r].state = TaskRegionState::Succeeded;
            }
        }
        let coalesce_before = coalesce_job.stages[2].tasks.len();
        coalesce_job_stages(
            JobId::from(100),
            &mut coalesce_job,
            &AdaptiveCoalesceOptions {
                target_partition_bytes: 512 * 1024, // 512 KiB target -> 16x100KiB -> 4 partitions
                ..Default::default()
            },
        );
        let coalesce_after = coalesce_job.stages[2].tasks.len();
        let coalesce_us = t0.elapsed().as_micros();
        assert_eq!(coalesce_before, 16);
        assert!(coalesce_after < coalesce_before);

        // -------------------------------------------------------------------------
        // 2. AQE Optimization 2: Runtime Skew Join Splitting
        // -------------------------------------------------------------------------
        let t1 = Instant::now();
        let mut skewed_left = vec![mib; 8];
        skewed_left[3] = 512 * mib; // 512 MiB skewed partition vs 1 MiB median
        let uniform_right = vec![8 * mib; 8];
        let (mut skew_job, skew_stage) =
            build_partitioned_hash_join_job(JoinType::Inner, 8, skewed_left, uniform_right, true)?;
        coalesce_job_stages(
            JobId::from(101),
            &mut skew_job,
            &AdaptiveCoalesceOptions {
                target_partition_bytes: 64 * mib,
                skew_join: Some(SkewJoinOptions {
                    factor: 5.0,
                    threshold_bytes: 256 * mib,
                }),
                ..Default::default()
            },
        );
        let skew_coalesced = skew_job.stages[skew_stage]
            .coalesced
            .as_ref()
            .ok_or_else(|| {
                crate::error::ExecutionError::InternalError("skew stage not rewritten".into())
            })?;
        let skew_split_count = skew_coalesced
            .partitions
            .iter()
            .filter(|p| p.slice.is_some())
            .count();
        let skew_total_tasks = skew_job.stages[skew_stage].tasks.len();
        let skew_us = t1.elapsed().as_micros();
        assert_eq!(skew_split_count, 8);

        // -------------------------------------------------------------------------
        // 3. AQE Optimization 3: Runtime Broadcast Join Conversion (8 -> 4 probe)
        // -------------------------------------------------------------------------
        let t2 = Instant::now();
        let probe_left = vec![32 * mib; 8]; // 256 MiB total
        let small_right = vec![2 * 1024; 8]; // 16 KiB total (<= 32 MiB threshold)
        let (mut bcast_job, bcast_stage) =
            build_partitioned_hash_join_job(JoinType::Inner, 8, probe_left, small_right, true)?;
        coalesce_job_stages(
            JobId::from(102),
            &mut bcast_job,
            &AdaptiveCoalesceOptions {
                target_partition_bytes: 64 * mib, // 8x32MiB -> 4 coalesced probe partitions
                skew_join: Some(SkewJoinOptions {
                    factor: 5.0,
                    threshold_bytes: 256 * mib,
                }),
                broadcast_join_threshold_bytes: 32 * mib,
                ..Default::default()
            },
        );
        let mut converted_to_collect_left = false;
        bcast_job.graph.stages()[bcast_stage].plan.apply(|node| {
            if let Some(join) = node.downcast_ref::<HashJoinExec>() {
                converted_to_collect_left =
                    matches!(join.partition_mode(), PartitionMode::CollectLeft);
            }
            Ok(datafusion::common::tree_node::TreeNodeRecursion::Continue)
        })?;
        let bcast_probe_partitions = bcast_job.stages[bcast_stage].tasks.len();
        let bcast_us = t2.elapsed().as_micros();
        assert!(converted_to_collect_left);
        assert_eq!(bcast_probe_partitions, 4);

        // -------------------------------------------------------------------------
        // 4. Distributed Dynamic Filter Pushdown (OR-combine & row pruning)
        // -------------------------------------------------------------------------
        let t3 = Instant::now();
        let df_schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let id_col: Arc<dyn PhysicalExpr> = Arc::new(Column::new("id", 0));
        let range_pred = |lo: i64, hi: i64| -> Arc<dyn PhysicalExpr> {
            let ge = Arc::new(BinaryExpr::new(
                Arc::clone(&id_col),
                Operator::GtEq,
                Arc::new(Literal::new(ScalarValue::Int64(Some(lo)))),
            ));
            let le = Arc::new(BinaryExpr::new(
                Arc::clone(&id_col),
                Operator::LtEq,
                Arc::new(Literal::new(ScalarValue::Int64(Some(hi)))),
            ));
            Arc::new(BinaryExpr::new(ge, Operator::And, le))
        };

        let df_job_id = JobId::from(103);
        let df_id = 42u64;
        let codec = RemoteExecutionCodec;
        let ctx = Arc::new(TaskContext::default());
        let mut coordinator = DynamicFilterCoordinator::default();
        coordinator.register_filter(df_job_id, df_id, Some(0), 2, HashSet::from([1usize]));
        let consumer_target = DynamicFilterTarget::Worker(WorkerId::from(1));
        let _ = coordinator.register_consumer_target(df_job_id, 1, consumer_target);

        let p0 = encode_dynamic_filter_update(&codec, &range_pred(10, 20), &df_schema, true)?;
        let p1 = encode_dynamic_filter_update(&codec, &range_pred(80, 90), &df_schema, true)?;
        let _ = coordinator.report_update(df_job_id, 0, 0, 0, df_id, p0, &ctx, &codec)?;
        let pushes = coordinator.report_update(df_job_id, 0, 1, 0, df_id, p1, &ctx, &codec)?;
        assert_eq!(pushes.len(), 1);
        assert!(pushes[0].1.is_complete);

        let registry = DynamicFilterRegistry::default();
        let consumer_df = Arc::new(DynamicFilterPhysicalExpr::new(
            vec![Arc::clone(&id_col)],
            Arc::new(Literal::new(ScalarValue::Boolean(Some(true)))),
        ));
        registry.register_consumer(df_job_id, df_id, Arc::clone(&consumer_df), &ctx, &codec)?;
        registry.apply_remote_update(df_job_id, df_id, pushes[0].1.clone(), &ctx, &codec)?;

        let total_rows = 100usize;
        let batch = RecordBatch::try_new(
            Arc::clone(&df_schema),
            vec![Arc::new(Int64Array::from_iter_values(0..total_rows as i64))],
        )?;
        let mask = consumer_df.evaluate(&batch)?.into_array(total_rows)?;
        let kept_rows = mask
            .as_any()
            .downcast_ref::<BooleanArray>()
            .ok_or_else(|| {
                crate::error::ExecutionError::InternalError("expected boolean mask".into())
            })?
            .true_count();
        let pruned_rows = total_rows - kept_rows;
        let df_us = t3.elapsed().as_micros();
        assert_eq!(kept_rows, 22); // [10..=20] (11) U [80..=90] (11) = 22 rows

        // -------------------------------------------------------------------------
        // 5. Cache-Aware Rendezvous Task Assignment (locality + minimal remapping)
        // -------------------------------------------------------------------------
        let t4 = Instant::now();
        let make_region = |job_id: u64, n: usize| TaskRegion {
            tasks: (0..n)
                .map(|p| {
                    (
                        TaskPlacement::Worker,
                        TaskSet {
                            entries: vec![TaskSetEntry {
                                key: TaskKey {
                                    job_id: JobId::from(job_id),
                                    stage: 0,
                                    partition: p,
                                    attempt: 0,
                                },
                                output: TaskOutputKind::Storage,
                            }],
                            // Deterministic file-scan affinity key per partition.
                            affinity: Some(0x9e37_79b9_7f4a_7c15u64.wrapping_mul(p as u64 + 1)),
                            excluded_workers: vec![],
                        },
                    )
                })
                .collect(),
        };
        let mut app_config = sail_common::config::AppConfig::load()?;
        app_config.cluster.worker_task_slots = 16;
        app_config.cluster.worker_max_count = 4;
        app_config.cluster.adaptive_coalesce_enabled = true;
        let driver_options = crate::driver::DriverOptions::try_new(
            &app_config,
            sail_common::runtime::RuntimeManager::try_new(&app_config.runtime)?.handle(),
            "bench-session".to_string(),
            crate::id::DriverId::from(1),
            0,
        )?;
        assert_eq!(
            driver_options
                .adaptive_coalesce
                .map(|o| o.broadcast_join_threshold_bytes),
            Some(app_config.cluster.adaptive_broadcast_join_threshold_bytes)
        );
        let mut assigner = TaskAssigner::new(TaskAssignerOptions::from(&driver_options));
        for w in 1..=4 {
            assigner.activate_worker(WorkerId::from(w));
        }
        assigner.enqueue_tasks(&make_region(200, 16))?;
        let wave1 = assigner.assign_tasks();
        let wave1_map: HashMap<usize, WorkerId> = wave1
            .iter()
            .filter_map(|a| match a.assignment {
                crate::task::scheduling::TaskAssignment::Worker { worker_id, .. } => {
                    a.set.tasks().next().map(|k| (k.partition, worker_id))
                }
                _ => None,
            })
            .collect();
        for a in &wave1 {
            for key in a.set.tasks() {
                assigner.unassign_task(key);
            }
        }

        // Repeat query wave: should achieve 100% cache locality!
        assigner.enqueue_tasks(&make_region(201, 16))?;
        let wave2 = assigner.assign_tasks();
        let wave2_hits = wave2
            .iter()
            .filter(|a| match a.assignment {
                crate::task::scheduling::TaskAssignment::Worker { worker_id, .. } => a
                    .set
                    .tasks()
                    .next()
                    .is_some_and(|k| wave1_map.get(&k.partition) == Some(&worker_id)),
                _ => false,
            })
            .count();
        for a in &wave2 {
            for key in a.set.tasks() {
                assigner.unassign_task(key);
            }
        }

        // Deactivate 1 of 4 workers: Rendezvous hashing should only remap tasks from that worker.
        assigner.deactivate_worker(WorkerId::from(4));
        assigner.enqueue_tasks(&make_region(202, 16))?;
        let wave3 = assigner.assign_tasks();
        let wave3_preserved = wave3
            .iter()
            .filter(|a| match a.assignment {
                crate::task::scheduling::TaskAssignment::Worker { worker_id, .. } => a
                    .set
                    .tasks()
                    .next()
                    .is_some_and(|k| wave1_map.get(&k.partition) == Some(&worker_id)),
                _ => false,
            })
            .count();
        let cache_us = t4.elapsed().as_micros();
        assert_eq!(wave2_hits, 16);
        assert!(wave3_preserved >= 8);

        let total_us = bench_start.elapsed().as_micros();
        println!(
            "\n=== Sail Distributed AQE + Dynamic Filter + Cache-Aware Benchmark ===\n\
             [1] Adaptive Coalescing    : {coalesce_before} -> {coalesce_after} partitions ({coalesce_us} us)\n\
             [2] Adaptive Skew Join     : {skew_split_count} skewed splits, {skew_total_tasks} total tasks ({skew_us} us)\n\
             [3] Adaptive Broadcast Join: Partitioned -> CollectLeft (8 -> {bcast_probe_partitions} probe partitions) ({bcast_us} us)\n\
             [4] Dynamic Filter Pushdown: {pruned_rows}/{total_rows} rows pruned ({:.1}%) ({df_us} us)\n\
             [5] Cache-Aware Rendezvous : {wave2_hits}/16 repeat locality (100.0%), {wave3_preserved}/16 preserved on 1/4 worker loss ({cache_us} us)\n\
             Total elapsed              : {total_us} us\n\
             =====================================================================",
            (pruned_rows as f64 / total_rows as f64) * 100.0,
        );
        Ok(())
    }

    #[test]
    fn rewrite_broadcast_join_swaps_inputs_even_with_dynamic_filter_attached()
    -> Result<(), Box<dyn std::error::Error>> {
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::config::ConfigOptions;
        use datafusion::logical_expr::JoinType;
        use datafusion::physical_expr::EquivalenceProperties;
        use datafusion::physical_expr::expressions::col;
        use datafusion::physical_optimizer::PhysicalOptimizerRule;
        use datafusion::physical_optimizer::filter_pushdown::FilterPushdown;
        use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
        use datafusion::physical_plan::joins::HashJoinExec;

        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int32, false)]));
        let props = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(Arc::clone(&schema)),
            Partitioning::UnknownPartitioning(4),
            EmissionType::Incremental,
            Boundedness::Bounded,
        ));
        let left: Arc<dyn ExecutionPlan> =
            Arc::new(StageInputExec::new(0usize, Arc::clone(&props)));
        let right: Arc<dyn ExecutionPlan> = Arc::new(StageInputExec::new(1usize, props));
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
        let optimized = FilterPushdown::new_post_optimization().optimize(join, &cfg)?;

        // small_is_left = false forces `swap_inputs(PartitionMode::CollectLeft)`
        let rewritten = rewrite_broadcast_join_plan(&optimized, 1, 0, false, 2);
        assert!(
            rewritten.is_some(),
            "rewrite_broadcast_join_plan must succeed even when FilterPushdown attached a dynamic filter"
        );
        let rewritten = rewritten.unwrap();
        assert_eq!(rewritten.output_partitioning().partition_count(), 2);
        Ok(())
    }

    #[test]
    fn sort_merge_join_converts_to_broadcast_hash_join_and_strips_sorts()
    -> Result<(), Box<dyn std::error::Error>> {
        use datafusion::arrow::compute::SortOptions;
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::common::NullEquality;
        use datafusion::logical_expr::JoinType;
        use datafusion::physical_expr::expressions::col;
        use datafusion::physical_expr::{EquivalenceProperties, PhysicalSortExpr};
        use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
        use datafusion::physical_plan::joins::{HashJoinExec, SortMergeJoinExec};
        use datafusion::physical_plan::sorts::sort::SortExec;

        let left_schema = Arc::new(Schema::new(vec![
            Field::new("lk", DataType::Int32, false),
            Field::new("lv", DataType::Utf8, true),
        ]));
        let right_schema = Arc::new(Schema::new(vec![
            Field::new("rk", DataType::Int32, false),
            Field::new("rv", DataType::Int64, true),
        ]));
        let left_props = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(Arc::clone(&left_schema)),
            Partitioning::UnknownPartitioning(4),
            EmissionType::Incremental,
            Boundedness::Bounded,
        ));
        let right_props = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(Arc::clone(&right_schema)),
            Partitioning::UnknownPartitioning(4),
            EmissionType::Incremental,
            Boundedness::Bounded,
        ));
        let left_in: Arc<dyn ExecutionPlan> = Arc::new(StageInputExec::new(0usize, left_props));
        let right_in: Arc<dyn ExecutionPlan> = Arc::new(StageInputExec::new(1usize, right_props));

        let left_sort: Arc<dyn ExecutionPlan> = Arc::new(
            SortExec::new(
                [PhysicalSortExpr::new_default(col("lk", &left_schema)?)].into(),
                left_in,
            )
            .with_preserve_partitioning(true),
        );
        let right_sort: Arc<dyn ExecutionPlan> = Arc::new(
            SortExec::new(
                [PhysicalSortExpr::new_default(col("rk", &right_schema)?)].into(),
                right_in,
            )
            .with_preserve_partitioning(true),
        );

        let smj = SortMergeJoinExec::try_new(
            left_sort,
            right_sort,
            vec![(col("lk", &left_schema)?, col("rk", &right_schema)?)],
            None,
            JoinType::Inner,
            vec![SortOptions::default()],
            NullEquality::NullEqualsNothing,
        )?
        .with_projection(Some(vec![3, 1]))?;
        let expected_schema = smj.schema();
        let plan: Arc<dyn ExecutionPlan> = Arc::new(smj);

        let found = find_partitioned_join(&plan, &[0, 1]).expect("should detect SMJ");
        assert_eq!(found.left, 0);
        assert_eq!(found.right, 1);
        assert_eq!(found.join_type, JoinType::Inner);

        // Test both left-broadcast and right-broadcast (swapped) conversions.
        for (small_input, large_input, small_is_left) in [(0, 1, true), (1, 0, false)] {
            let rewritten =
                rewrite_broadcast_join_plan(&plan, small_input, large_input, small_is_left, 2)
                    .expect("SMJ should rewrite to broadcast HashJoinExec");
            assert_eq!(rewritten.output_partitioning().partition_count(), 2);
            assert_eq!(rewritten.schema(), expected_schema);

            let mut hash_joins = 0usize;
            let mut smjs = 0usize;
            let mut sorts = 0usize;
            rewritten.apply(|node| {
                if let Some(hj) = node.downcast_ref::<HashJoinExec>() {
                    assert_eq!(*hj.partition_mode(), PartitionMode::CollectLeft);
                    hash_joins += 1;
                }
                if node.downcast_ref::<SortMergeJoinExec>().is_some() {
                    smjs += 1;
                }
                if node.downcast_ref::<SortExec>().is_some() {
                    sorts += 1;
                }
                Ok(datafusion::common::tree_node::TreeNodeRecursion::Continue)
            })?;
            assert_eq!(hash_joins, 1);
            assert_eq!(smjs, 0);
            assert_eq!(sorts, 0, "pure SortExec nodes under SMJ must be eliminated");
        }
        Ok(())
    }

    #[test]
    fn sort_merge_join_with_topk_sort_is_not_converted() -> Result<(), Box<dyn std::error::Error>> {
        use datafusion::arrow::compute::SortOptions;
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::common::NullEquality;
        use datafusion::logical_expr::JoinType;
        use datafusion::physical_expr::expressions::col;
        use datafusion::physical_expr::{EquivalenceProperties, PhysicalSortExpr};
        use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
        use datafusion::physical_plan::joins::SortMergeJoinExec;
        use datafusion::physical_plan::sorts::sort::SortExec;

        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int32, false)]));
        let props = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(Arc::clone(&schema)),
            Partitioning::UnknownPartitioning(4),
            EmissionType::Incremental,
            Boundedness::Bounded,
        ));
        let left_in: Arc<dyn ExecutionPlan> =
            Arc::new(StageInputExec::new(0usize, Arc::clone(&props)));
        let right_in: Arc<dyn ExecutionPlan> = Arc::new(StageInputExec::new(1usize, props));

        let topk_sort: Arc<dyn ExecutionPlan> = Arc::new(
            SortExec::new(
                [PhysicalSortExpr::new_default(col("k", &schema)?)].into(),
                left_in,
            )
            .with_preserve_partitioning(true)
            .with_fetch(Some(10)),
        );
        let smj: Arc<dyn ExecutionPlan> = Arc::new(SortMergeJoinExec::try_new(
            topk_sort,
            right_in,
            vec![(col("k", &schema)?, col("k", &schema)?)],
            None,
            JoinType::Inner,
            vec![SortOptions::default()],
            NullEquality::NullEqualsNothing,
        )?);
        assert!(
            find_partitioned_join(&smj, &[0, 1]).is_none(),
            "SMJ over Top-K SortExec (fetch=Some) must not be converted"
        );
        Ok(())
    }

    #[test]
    fn sort_merge_join_under_ordered_partial_aggregate_is_not_converted()
    -> Result<(), Box<dyn std::error::Error>> {
        use datafusion::arrow::compute::SortOptions;
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::common::NullEquality;
        use datafusion::logical_expr::JoinType;
        use datafusion::physical_expr::expressions::col;
        use datafusion::physical_expr::{EquivalenceProperties, PhysicalSortExpr};
        use datafusion::physical_plan::aggregates::PhysicalGroupBy;
        use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
        use datafusion::physical_plan::joins::SortMergeJoinExec;
        use datafusion::physical_plan::sorts::sort::SortExec;

        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int32, false)]));
        let props = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(Arc::clone(&schema)),
            Partitioning::UnknownPartitioning(4),
            EmissionType::Incremental,
            Boundedness::Bounded,
        ));
        let left_in: Arc<dyn ExecutionPlan> =
            Arc::new(StageInputExec::new(0usize, Arc::clone(&props)));
        let right_in: Arc<dyn ExecutionPlan> = Arc::new(StageInputExec::new(1usize, props));

        let left_sort: Arc<dyn ExecutionPlan> = Arc::new(
            SortExec::new(
                [PhysicalSortExpr::new_default(col("k", &schema)?)].into(),
                left_in,
            )
            .with_preserve_partitioning(true),
        );
        let right_sort: Arc<dyn ExecutionPlan> = Arc::new(
            SortExec::new(
                [PhysicalSortExpr::new_default(col("k", &schema)?)].into(),
                right_in,
            )
            .with_preserve_partitioning(true),
        );
        let smj: Arc<dyn ExecutionPlan> = Arc::new(SortMergeJoinExec::try_new(
            left_sort,
            right_sort,
            vec![(col("k", &schema)?, col("k", &schema)?)],
            None,
            JoinType::Inner,
            vec![SortOptions::default()],
            NullEquality::NullEqualsNothing,
        )?);
        let smj_schema = smj.schema();
        // GROUP BY on the SMJ join key (index 0) makes AggregateExec pick InputOrderMode::Sorted.
        let agg = AggregateExec::try_new(
            AggregateMode::Partial,
            PhysicalGroupBy::new_single(vec![(col("k", &smj_schema)?, "k".to_string())]),
            vec![],
            vec![],
            smj,
            smj_schema,
        )?;
        assert!(
            agg.required_input_ordering().iter().any(Option::is_some),
            "test setup must produce an ordered AggregateExec"
        );
        let plan: Arc<dyn ExecutionPlan> = Arc::new(agg);
        assert!(
            find_partitioned_join(&plan, &[0, 1]).is_none(),
            "SMJ under ordered Partial AggregateExec must not be converted"
        );
        Ok(())
    }

    #[test]
    fn sort_merge_join_skew_join_splits_skewed_partition() -> Result<(), Box<dyn std::error::Error>>
    {
        use datafusion::arrow::compute::SortOptions;
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::common::NullEquality;
        use datafusion::logical_expr::JoinType;
        use datafusion::physical_expr::expressions::col;
        use datafusion::physical_expr::{EquivalenceProperties, PhysicalSortExpr};
        use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
        use datafusion::physical_plan::joins::SortMergeJoinExec;
        use datafusion::physical_plan::sorts::sort::SortExec;

        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int32, false)]));
        let props = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(Arc::clone(&schema)),
            Partitioning::UnknownPartitioning(4),
            EmissionType::Incremental,
            Boundedness::Bounded,
        ));
        let left_in: Arc<dyn ExecutionPlan> =
            Arc::new(StageInputExec::new(0usize, Arc::clone(&props)));
        let right_in: Arc<dyn ExecutionPlan> = Arc::new(StageInputExec::new(1usize, props));
        let left_sort: Arc<dyn ExecutionPlan> = Arc::new(
            SortExec::new(
                [PhysicalSortExpr::new_default(col("k", &schema)?)].into(),
                left_in,
            )
            .with_preserve_partitioning(true),
        );
        let right_sort: Arc<dyn ExecutionPlan> = Arc::new(
            SortExec::new(
                [PhysicalSortExpr::new_default(col("k", &schema)?)].into(),
                right_in,
            )
            .with_preserve_partitioning(true),
        );
        let smj: Arc<dyn ExecutionPlan> = Arc::new(SortMergeJoinExec::try_new(
            left_sort,
            right_sort,
            vec![(col("k", &schema)?, col("k", &schema)?)],
            None,
            JoinType::Inner,
            vec![SortOptions::default()],
            NullEquality::NullEqualsNothing,
        )?);

        // Partition 0 on the right side is heavily skewed (1000 vs median 10).
        let sizes = vec![vec![10, 10, 10, 10], vec![1000, 10, 10, 10]];
        let skew = SkewJoinOptions {
            factor: 5.0,
            threshold_bytes: 100,
        };
        let plan_skew = find_skewed_partitions(&smj, &[0, 1], &[0, 1], &sizes, &skew, 250)
            .expect("SMJ with skewed right partition must produce a SkewJoinPlan");
        assert_eq!(plan_skew.len(), 4);
        assert_eq!(plan_skew[0], Some((1, 4)));
        assert!(plan_skew[1].is_none());
        assert!(plan_skew[2].is_none());
        assert!(plan_skew[3].is_none());
        Ok(())
    }

    #[test]
    fn adaptive_broadcast_join_uses_worker_amplification_factor()
    -> Result<(), Box<dyn std::error::Error>> {
        // 8 partitions coalesced to 4 probe tasks (n = 4 < 8), small side total = 400 bytes,
        // threshold = 1000 bytes:
        // - Per-task amplification (broadcast_workers = 0): 400 * 4 = 1600 > 1000 -> rejected
        // - Worker-aware (broadcast_workers = 2): 400 * min(4, 2) = 800 <= 1000 -> accepted
        let (mut job_rejected, stage) = build_partitioned_hash_join_job(
            JoinType::Inner,
            8,
            vec![50; 8],  // total = 400
            vec![200; 8], // total = 1600, target = 400 -> coalesces to n = 4
            true,
        )?;
        assert!(!coalesce_stage(
            JobId::from(1),
            &mut job_rejected,
            stage,
            &AdaptiveCoalesceOptions {
                target_partition_bytes: 400,
                min_partitions: 1,
                broadcast_join_threshold_bytes: 1000,
                broadcast_workers: 0,
                ..Default::default()
            },
        ));

        let (mut job_accepted, stage) =
            build_partitioned_hash_join_job(JoinType::Inner, 8, vec![50; 8], vec![200; 8], true)?;
        assert!(coalesce_stage(
            JobId::from(1),
            &mut job_accepted,
            stage,
            &AdaptiveCoalesceOptions {
                target_partition_bytes: 400,
                min_partitions: 1,
                broadcast_join_threshold_bytes: 1000,
                broadcast_workers: 2,
                ..Default::default()
            },
        ));
        Ok(())
    }

    #[test]
    fn test_aqe_runtime_hash_join_downgrades_to_smj_on_skewed_build_partition()
    -> crate::error::ExecutionResult<()> {
        // Both sides have a partition > limit (500 bytes): left has a 1000-byte skewed
        // partition and right has 600-byte partitions -> AQE must downgrade HashJoin -> SMJ.
        let (mut job, join_stage) = build_partitioned_hash_join_job(
            JoinType::Inner,
            4,
            vec![100, 100, 1000, 100],
            vec![600, 600, 600, 600],
            true,
        )?;
        let changed = coalesce_stage(
            JobId::from(50),
            &mut job,
            join_stage,
            &AdaptiveCoalesceOptions {
                target_partition_bytes: 100, // prevent coalescing so we isolate the HJ -> SMJ switch
                min_partitions: 4,
                shuffled_hash_join_max_partition_bytes: 500,
                enable_spillable_hash_join: true,
                ..Default::default()
            },
        );
        assert!(changed);
        let plan = &job.graph.stages()[join_stage].plan;
        assert_eq!(plan.output_partitioning().partition_count(), 4);
        let mut has_smj = false;
        let mut sort_count = 0usize;
        plan.apply(|node| {
            if node.downcast_ref::<SortMergeJoinExec>().is_some() {
                has_smj = true;
            }
            if node.downcast_ref::<SortExec>().is_some() {
                sort_count += 1;
            }
            Ok(datafusion::common::tree_node::TreeNodeRecursion::Continue)
        })?;
        assert!(
            has_smj,
            "expected HashJoinExec to downgrade to SortMergeJoinExec"
        );
        assert_eq!(sort_count, 2, "expected SortExec on both SMJ inputs");
        Ok(())
    }

    #[test]
    fn test_aqe_runtime_hash_join_swaps_build_side_when_only_right_fits()
    -> crate::error::ExecutionResult<()> {
        // Left has a 1000-byte partition (> 500 limit), right max is 200 (<= 500 limit):
        // AQE should swap build side to right instead of paying SMJ sort.
        let (mut job, join_stage) = build_partitioned_hash_join_job(
            JoinType::Inner,
            4,
            vec![100, 100, 1000, 100],
            vec![200, 200, 200, 200],
            true,
        )?;
        let changed = coalesce_stage(
            JobId::from(51),
            &mut job,
            join_stage,
            &AdaptiveCoalesceOptions {
                target_partition_bytes: 10_000,
                min_partitions: 4,
                shuffled_hash_join_max_partition_bytes: 500,
                enable_spillable_hash_join: false,
                ..Default::default()
            },
        );
        assert!(changed);
        let plan = &job.graph.stages()[join_stage].plan;
        let mut has_smj = false;
        let mut has_hj = false;
        plan.apply(|node| {
            if node.downcast_ref::<SortMergeJoinExec>().is_some() {
                has_smj = true;
            }
            if let Some(hj) = node.downcast_ref::<HashJoinExec>() {
                has_hj = matches!(hj.partition_mode(), PartitionMode::Partitioned);
            }
            Ok(datafusion::common::tree_node::TreeNodeRecursion::Continue)
        })?;
        assert!(
            !has_smj,
            "should swap HashJoin build side instead of downgrading to SMJ"
        );
        assert!(has_hj, "expected partitioned HashJoinExec");
        Ok(())
    }

    #[test]
    fn test_aqe_runtime_smj_upgrades_to_spillable_hash_join_and_strips_sorts()
    -> Result<(), Box<dyn std::error::Error>> {
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::common::NullEquality;
        use datafusion::physical_expr::EquivalenceProperties;
        use datafusion::physical_expr::expressions::col;
        use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};

        let left_schema = Arc::new(Schema::new(vec![
            Field::new("lk", DataType::Int32, false),
            Field::new("lv", DataType::Utf8, true),
        ]));
        let right_schema = Arc::new(Schema::new(vec![
            Field::new("rk", DataType::Int32, false),
            Field::new("rv", DataType::Int64, true),
        ]));
        let left_props = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(Arc::clone(&left_schema)),
            Partitioning::UnknownPartitioning(4),
            EmissionType::Incremental,
            Boundedness::Bounded,
        ));
        let right_props = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(Arc::clone(&right_schema)),
            Partitioning::UnknownPartitioning(4),
            EmissionType::Incremental,
            Boundedness::Bounded,
        ));
        let left_sort: Arc<dyn ExecutionPlan> = Arc::new(
            SortExec::new(
                [PhysicalSortExpr::new_default(col("lk", &left_schema)?)].into(),
                Arc::new(StageInputExec::new(0usize, left_props)),
            )
            .with_preserve_partitioning(true),
        );
        let right_sort: Arc<dyn ExecutionPlan> = Arc::new(
            SortExec::new(
                [PhysicalSortExpr::new_default(col("rk", &right_schema)?)].into(),
                Arc::new(StageInputExec::new(1usize, right_props)),
            )
            .with_preserve_partitioning(true),
        );
        let smj: Arc<dyn ExecutionPlan> = Arc::new(SortMergeJoinExec::try_new(
            left_sort,
            right_sort,
            vec![(col("lk", &left_schema)?, col("rk", &right_schema)?)],
            None,
            JoinType::Inner,
            vec![SortOptions::default()],
            NullEquality::NullEqualsNothing,
        )?);

        // Upgrade with spillable enabled, build on right (smaller) -> swaps inputs and strips sorts.
        let upgraded = rewrite_smj_to_partitioned_hash_join(&smj, false, 4, true)
            .expect("expected SMJ -> SpillableHashJoinExec upgrade");
        assert_eq!(upgraded.output_partitioning().partition_count(), 4);
        let mut has_spillable = false;
        let mut has_sort = false;
        upgraded.apply(|node| {
            if node.downcast_ref::<SpillableHashJoinExec>().is_some() {
                has_spillable = true;
            }
            if node.downcast_ref::<SortExec>().is_some() {
                has_sort = true;
            }
            Ok(datafusion::common::tree_node::TreeNodeRecursion::Continue)
        })?;
        assert!(
            has_spillable,
            "expected SpillableHashJoinExec after upgrade"
        );
        assert!(!has_sort, "expected pure SortExec nodes to be stripped");
        Ok(())
    }

    #[test]
    fn test_aqe_in_place_smj_upgrade_under_topk_and_single_partitioned_aggregate()
    -> Result<(), Box<dyn std::error::Error>> {
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::common::NullEquality;
        use datafusion::physical_expr::EquivalenceProperties;
        use datafusion::physical_expr::expressions::col;
        use datafusion::physical_plan::aggregates::PhysicalGroupBy;
        use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};

        // Simulates TPC-H Q18 Stage 12:
        // SortExec(TopK fetch=100) -> AggregateExec(SinglePartitioned) -> SortMergeJoinExec
        let left_schema = Arc::new(Schema::new(vec![
            Field::new("lk", DataType::Int32, false),
            Field::new("lv", DataType::Int64, true),
        ]));
        let right_schema = Arc::new(Schema::new(vec![
            Field::new("rk", DataType::Int32, false),
            Field::new("rv", DataType::Int64, true),
        ]));
        let left_props = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(Arc::clone(&left_schema)),
            Partitioning::UnknownPartitioning(4),
            EmissionType::Incremental,
            Boundedness::Bounded,
        ));
        let right_props = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(Arc::clone(&right_schema)),
            Partitioning::UnknownPartitioning(4),
            EmissionType::Incremental,
            Boundedness::Bounded,
        ));
        let left_sort: Arc<dyn ExecutionPlan> = Arc::new(
            SortExec::new(
                [PhysicalSortExpr::new_default(col("lk", &left_schema)?)].into(),
                Arc::new(StageInputExec::new(0usize, left_props)),
            )
            .with_preserve_partitioning(true),
        );
        let right_sort: Arc<dyn ExecutionPlan> = Arc::new(
            SortExec::new(
                [PhysicalSortExpr::new_default(col("rk", &right_schema)?)].into(),
                Arc::new(StageInputExec::new(1usize, right_props)),
            )
            .with_preserve_partitioning(true),
        );
        let smj: Arc<dyn ExecutionPlan> = Arc::new(SortMergeJoinExec::try_new(
            left_sort,
            right_sort,
            vec![(col("lk", &left_schema)?, col("rk", &right_schema)?)],
            None,
            JoinType::Inner,
            vec![SortOptions::default()],
            NullEquality::NullEqualsNothing,
        )?);
        let smj_schema = smj.schema();
        let agg: Arc<dyn ExecutionPlan> = Arc::new(AggregateExec::try_new(
            AggregateMode::SinglePartitioned,
            PhysicalGroupBy::new_single(vec![(col("lk", &smj_schema)?, "lk".to_string())]),
            vec![],
            vec![],
            smj,
            smj_schema,
        )?);
        let agg_schema = agg.schema();
        let topk: Arc<dyn ExecutionPlan> = Arc::new(
            SortExec::new(
                [PhysicalSortExpr::new_default(col("lk", &agg_schema)?)].into(),
                agg,
            )
            .with_fetch(Some(100))
            .with_preserve_partitioning(true),
        );

        let inputs = [0usize, 1usize];
        // Regular find_partitioned_join skips SinglePartitioned/TopK (unsafe for skew split).
        assert!(find_partitioned_join(&topk, &inputs).is_none());
        // In-place join switch finder recognizes it safely!
        let found = find_partitioned_join_for_in_place_switch(&topk, &inputs)
            .expect("expected in-place join finder to locate SMJ under TopK + SinglePartitioned");
        assert!(found.is_sort_merge);

        // Upgrading SMJ -> SpillableHashJoinExec strips the 2 inner SortExecs but preserves outer TopK!
        let upgraded = rewrite_smj_to_partitioned_hash_join(&topk, true, 4, true)
            .expect("expected SMJ -> SpillableHashJoinExec upgrade");
        assert_eq!(upgraded.output_partitioning().partition_count(), 4);
        assert!(
            upgraded
                .downcast_ref::<SortExec>()
                .is_some_and(|s| s.fetch() == Some(100)),
            "outer TopK SortExec must be preserved"
        );
        let mut sort_count = 0usize;
        let mut has_spillable = false;
        let mut agg_is_linear = false;
        upgraded.apply(|node| {
            if node.downcast_ref::<SortExec>().is_some() {
                sort_count += 1;
            }
            if node.downcast_ref::<SpillableHashJoinExec>().is_some() {
                has_spillable = true;
            }
            if let Some(agg) = node.downcast_ref::<AggregateExec>() {
                agg_is_linear = agg.required_input_ordering().iter().all(Option::is_none);
            }
            Ok(datafusion::common::tree_node::TreeNodeRecursion::Continue)
        })?;
        assert!(has_spillable);
        assert!(
            agg_is_linear,
            "AggregateExec above upgraded HashJoin must recompute InputOrderMode::Linear"
        );
        assert_eq!(
            sort_count, 1,
            "only the outer TopK SortExec should remain after stripping the 2 inner SMJ sorts"
        );
        // Output ordering from the outer TopK SortExec is preserved identically.
        assert_eq!(upgraded.output_ordering(), topk.output_ordering());
        Ok(())
    }

    #[test]
    fn test_aqe_runtime_hash_join_swaps_build_side_when_right_is_much_smaller_under_limit()
    -> crate::error::ExecutionResult<()> {
        // Simulates TPC-H Q18 Stage 8: both sides fit under `limit` (1000 bytes),
        // but right (10 bytes/part) is >2x smaller than left (400 bytes/part).
        // AQE must swap build side to right even though `left_max <= limit`.
        let (mut job, join_stage) = build_partitioned_hash_join_job(
            JoinType::Inner,
            4,
            vec![400, 400, 400, 400],
            vec![10, 10, 10, 10],
            true,
        )?;
        let changed = coalesce_stage(
            JobId::from(52),
            &mut job,
            join_stage,
            &AdaptiveCoalesceOptions {
                target_partition_bytes: 100,
                min_partitions: 4,
                shuffled_hash_join_max_partition_bytes: 1000,
                enable_spillable_hash_join: false,
                ..Default::default()
            },
        );
        assert!(
            changed,
            "expected AQE to swap HashJoin build side when right_total * 2 < left_total"
        );
        let plan = &job.graph.stages()[join_stage].plan;
        // After `swap_inputs` on an Inner join without projection, a ProjectionExec wraps the
        // swapped HashJoinExec whose left child is now StageInputExec(1).
        let mut left_input_id = None;
        plan.apply(|node| {
            if let Some(hj) = node.downcast_ref::<HashJoinExec>()
                && let Some(si) = hj.left().downcast_ref::<StageInputExec<usize>>()
            {
                left_input_id = Some(*si.input());
            }
            Ok(datafusion::common::tree_node::TreeNodeRecursion::Continue)
        })?;
        assert_eq!(
            left_input_id,
            Some(1),
            "expected right input (1) to become the left build side after AQE swap"
        );
        assert_eq!(plan.output_partitioning().partition_count(), 4);

        // Exact 2x boundary (`right_total * 2 == left_total`) must NOT swap.
        let (mut job_eq, stage_eq) = build_partitioned_hash_join_job(
            JoinType::Inner,
            4,
            vec![400, 400, 400, 400],
            vec![200, 200, 200, 200],
            true,
        )?;
        assert!(!coalesce_stage(
            JobId::from(53),
            &mut job_eq,
            stage_eq,
            &AdaptiveCoalesceOptions {
                target_partition_bytes: 100,
                min_partitions: 4,
                shuffled_hash_join_max_partition_bytes: 1000,
                enable_spillable_hash_join: false,
                ..Default::default()
            },
        ));
        Ok(())
    }
}
