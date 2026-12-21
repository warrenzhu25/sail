// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::compute::SortOptions;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode};
use datafusion::common::{JoinType, Result};
use datafusion::config::ConfigOptions;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::aggregates::AggregateExec;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::coop::CooperativeExec;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode, SortMergeJoinExec};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::statistics::{StatisticsArgs, StatisticsContext};
use log::debug;
use sail_common::config::SortMergeJoinThreshold;

/// Physical optimizer rule that converts partitioned [`HashJoinExec`] nodes whose
/// estimated build-side byte size meets or exceeds the resolved [`SortMergeJoinThreshold`]
/// into spillable [`SortMergeJoinExec`] nodes.
///
/// This runs after `JoinSelection` (so small broadcast `CollectLeft` joins are untouched
/// and the smaller input has already been placed on the left build side) and before
/// `OffsetSafeRequirements` / `EnsureRequirements` (so required hash repartitioning and
/// `SortExec` operators are inserted automatically).
#[derive(Debug, Clone)]
pub struct SelectLargeSortMergeJoin {
    threshold: SortMergeJoinThreshold,
    /// When `true` (safe when `SpillableHashJoinExec` is enabled as an OOM safety net), skip
    /// converting joins whose build side is a `HAVING`-filtered aggregate (`FilterExec` above
    /// `AggregateExec`), where static statistics cannot estimate post-aggregate selectivity.
    skip_having_aggregates: bool,
}

impl SelectLargeSortMergeJoin {
    #[cfg(test)]
    pub fn new(threshold_bytes: u64) -> Self {
        let threshold = if threshold_bytes > 0 {
            SortMergeJoinThreshold::Fixed(threshold_bytes)
        } else {
            SortMergeJoinThreshold::Disabled
        };
        Self::with_threshold(threshold)
    }

    pub fn with_threshold(threshold: SortMergeJoinThreshold) -> Self {
        Self {
            threshold,
            skip_having_aggregates: false,
        }
    }

    pub fn with_skip_having_aggregates(mut self, skip: bool) -> Self {
        self.skip_having_aggregates = skip;
        self
    }
}

/// Returns `true` if `plan` is a `HAVING`-filtered aggregate (`FilterExec` above an
/// `AggregateExec`, optionally separated by row-preserving pass-through operators). Static
/// byte-size statistics cannot estimate post-aggregate predicate selectivity, so when
/// `SpillableHashJoinExec` is enabled we avoid paying O(N log N) external sort on the probe side.
fn has_filter_over_aggregate(mut plan: &Arc<dyn ExecutionPlan>) -> bool {
    let mut saw_filter = false;
    loop {
        if plan.downcast_ref::<FilterExec>().is_some() {
            saw_filter = true;
        } else if plan.downcast_ref::<AggregateExec>().is_some() {
            return saw_filter;
        } else if plan.downcast_ref::<ProjectionExec>().is_none()
            && plan.downcast_ref::<RepartitionExec>().is_none()
            && plan.downcast_ref::<CoalescePartitionsExec>().is_none()
            && plan.downcast_ref::<CooperativeExec>().is_none()
        {
            return false;
        }
        let children = plan.children();
        if children.len() != 1 {
            return false;
        }
        plan = children[0];
    }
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

impl PhysicalOptimizerRule for SelectLargeSortMergeJoin {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if config.execution.target_partitions <= 1 || !config.optimizer.repartition_joins {
            return Ok(plan);
        }
        let threshold = self.threshold.resolve(config.execution.target_partitions);
        if threshold == 0 {
            return Ok(plan);
        }
        let statistics = StatisticsContext::new_with_registry(crate::sail_statistics_registry());
        plan.transform_up(|node| {
            let Some(join) = node.downcast_ref::<HashJoinExec>() else {
                return Ok(Transformed::no(node));
            };
            if !matches!(join.partition_mode(), PartitionMode::Partitioned)
                || join.null_aware
                || !is_smj_supported_join_type(*join.join_type())
                || (self.skip_having_aggregates && has_filter_over_aggregate(join.left()))
            {
                return Ok(Transformed::no(node));
            }
            // Only inspect the left (build) side: `JoinSelection` already swaps the smaller
            // input to the left for `Partitioned` hash joins, so `join.left()` determines
            // the in-memory hash table footprint.
            let Ok(stats) = statistics.compute(join.left().as_ref(), &StatisticsArgs::new()) else {
                return Ok(Transformed::no(node));
            };
            let Some(&left_bytes) = stats.total_byte_size.get_value() else {
                return Ok(Transformed::no(node));
            };
            if (left_bytes as u64) < threshold {
                return Ok(Transformed::no(node));
            }
            let sort_options = vec![SortOptions::default(); join.on().len()];
            let mut smj = match SortMergeJoinExec::try_new(
                Arc::clone(join.left()),
                Arc::clone(join.right()),
                join.on().to_vec(),
                join.filter().cloned(),
                *join.join_type(),
                sort_options,
                join.null_equality(),
            ) {
                Ok(smj) => smj,
                Err(err) => {
                    debug!(
                        "SelectLargeSortMergeJoin: keeping HashJoinExec because SortMergeJoinExec::try_new failed: {err}"
                    );
                    return Ok(Transformed::no(node));
                }
            };
            if let Some(projection) = join.projection.as_deref() {
                match smj.with_projection(Some(projection.to_vec())) {
                    Ok(projected) => smj = projected,
                    Err(err) => {
                        debug!(
                            "SelectLargeSortMergeJoin: keeping HashJoinExec because SortMergeJoinExec::with_projection failed: {err}"
                        );
                        return Ok(Transformed::no(node));
                    }
                }
            }
            Ok(Transformed::yes(Arc::new(smj) as Arc<dyn ExecutionPlan>))
        })
        .data()
    }

    fn name(&self) -> &str {
        "SelectLargeSortMergeJoin"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use datafusion::arrow::array::{Int32Array, Int64Array};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::common::stats::Precision;
    use datafusion::common::{JoinSide, NullEquality, Statistics};
    use datafusion::datasource::memory::MemorySourceConfig;
    use datafusion::datasource::source::DataSourceExec;
    use datafusion::execution::TaskContext;
    use datafusion::logical_expr::Operator;
    use datafusion::physical_expr::expressions::{BinaryExpr, col};
    use datafusion::physical_plan::joins::utils::{ColumnIndex, JoinFilter};
    use datafusion::physical_plan::placeholder_row::PlaceholderRowExec;
    use datafusion::physical_plan::repartition::RepartitionExec;
    use datafusion::physical_plan::sorts::sort::SortExec;
    use datafusion::physical_plan::{DisplayAs, DisplayFormatType, collect};

    use super::*;
    use crate::{PhysicalOptimizerOptions, get_physical_optimizers};

    #[derive(Debug)]
    struct StatsExec {
        inner: Arc<dyn ExecutionPlan>,
        bytes: Option<usize>,
    }

    impl DisplayAs for StatsExec {
        fn fmt_as(&self, t: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
            self.inner.fmt_as(t, f)
        }
    }

    impl ExecutionPlan for StatsExec {
        fn name(&self) -> &str {
            "StatsExec"
        }

        fn properties(&self) -> &Arc<datafusion::physical_plan::PlanProperties> {
            self.inner.properties()
        }

        fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
            vec![]
        }

        fn with_new_children(
            self: Arc<Self>,
            _children: Vec<Arc<dyn ExecutionPlan>>,
        ) -> Result<Arc<dyn ExecutionPlan>> {
            Ok(self)
        }

        fn apply_expressions(
            &self,
            _f: &mut dyn FnMut(
                &Arc<dyn datafusion::physical_expr::PhysicalExpr>,
            )
                -> Result<datafusion::common::tree_node::TreeNodeRecursion>,
        ) -> Result<datafusion::common::tree_node::TreeNodeRecursion> {
            Ok(datafusion::common::tree_node::TreeNodeRecursion::Continue)
        }

        fn execute(
            &self,
            partition: usize,
            context: Arc<TaskContext>,
        ) -> Result<datafusion::execution::SendableRecordBatchStream> {
            self.inner.execute(partition, context)
        }

        fn partition_statistics(&self, _partition: Option<usize>) -> Result<Arc<Statistics>> {
            let mut stats = Statistics::new_unknown(&self.schema());
            stats.total_byte_size = match self.bytes {
                Some(b) => Precision::Inexact(b),
                None => Precision::Absent,
            };
            Ok(Arc::new(stats))
        }
    }

    fn make_input(name: &str, bytes: Option<usize>) -> Arc<dyn ExecutionPlan> {
        let schema = Arc::new(Schema::new(vec![
            Field::new(format!("{name}_id"), DataType::Int32, false),
            Field::new(format!("{name}_val"), DataType::Int64, true),
        ]));
        let inner: Arc<dyn ExecutionPlan> = Arc::new(PlaceholderRowExec::new(schema));
        Arc::new(StatsExec { inner, bytes })
    }

    fn make_join(
        left_bytes: Option<usize>,
        right_bytes: Option<usize>,
        mode: PartitionMode,
        join_type: JoinType,
        projection: Option<Vec<usize>>,
        filter: Option<JoinFilter>,
        null_aware: bool,
    ) -> Arc<dyn ExecutionPlan> {
        let left = make_input("l", left_bytes);
        let right = make_input("r", right_bytes);
        let on = vec![(
            col("l_id", &left.schema()).unwrap(),
            col("r_id", &right.schema()).unwrap(),
        )];
        Arc::new(
            HashJoinExec::try_new(
                left,
                right,
                on,
                filter,
                &join_type,
                projection,
                mode,
                NullEquality::NullEqualsNothing,
                null_aware,
            )
            .unwrap(),
        )
    }

    fn make_filter() -> JoinFilter {
        let filter_schema = Arc::new(Schema::new(vec![
            Field::new("l_val", DataType::Int64, true),
            Field::new("r_val", DataType::Int64, true),
        ]));
        let expr = Arc::new(BinaryExpr::new(
            col("l_val", &filter_schema).unwrap(),
            Operator::Lt,
            col("r_val", &filter_schema).unwrap(),
        ));
        JoinFilter::new(
            expr,
            vec![
                ColumnIndex {
                    index: 1,
                    side: JoinSide::Left,
                },
                ColumnIndex {
                    index: 1,
                    side: JoinSide::Right,
                },
            ],
            filter_schema,
        )
    }

    fn multi_partition_config() -> ConfigOptions {
        let mut cfg = ConfigOptions::default();
        cfg.execution.target_partitions = 8;
        cfg
    }

    #[test]
    fn converts_large_and_exact_threshold_and_preserves_projection() -> Result<()> {
        let cfg = multi_partition_config();
        let rule = SelectLargeSortMergeJoin::new(100_000);

        // Strictly above threshold with projection -> SortMergeJoinExec
        let large = make_join(
            Some(200_000),
            Some(500_000),
            PartitionMode::Partitioned,
            JoinType::Inner,
            Some(vec![3, 1]),
            None,
            false,
        );
        let expected_schema = large.schema();
        let opt = rule.optimize(large, &cfg)?;
        assert!(opt.downcast_ref::<SortMergeJoinExec>().is_some());
        assert_eq!(opt.schema(), expected_schema);

        // Exact boundary (left_bytes == threshold) -> SortMergeJoinExec
        let boundary = make_join(
            Some(100_000),
            Some(500_000),
            PartitionMode::Partitioned,
            JoinType::Inner,
            None,
            None,
            false,
        );
        let opt_boundary = rule.optimize(boundary, &cfg)?;
        assert!(opt_boundary.downcast_ref::<SortMergeJoinExec>().is_some());

        // Below threshold -> stays HashJoinExec
        let small = make_join(
            Some(99_999),
            Some(500_000),
            PartitionMode::Partitioned,
            JoinType::Inner,
            None,
            None,
            false,
        );
        let opt_small = rule.optimize(small, &cfg)?;
        assert!(opt_small.downcast_ref::<HashJoinExec>().is_some());

        Ok(())
    }

    #[test]
    fn skips_when_disabled_or_config_disallows_repartitioning() -> Result<()> {
        let large = make_join(
            Some(200_000),
            Some(500_000),
            PartitionMode::Partitioned,
            JoinType::Inner,
            None,
            None,
            false,
        );

        // Threshold == 0
        let opt = SelectLargeSortMergeJoin::new(0)
            .optimize(Arc::clone(&large), &multi_partition_config())?;
        assert!(opt.downcast_ref::<HashJoinExec>().is_some());

        // target_partitions <= 1
        let mut single_part = multi_partition_config();
        single_part.execution.target_partitions = 1;
        let opt =
            SelectLargeSortMergeJoin::new(100_000).optimize(Arc::clone(&large), &single_part)?;
        assert!(opt.downcast_ref::<HashJoinExec>().is_some());

        // repartition_joins == false
        let mut no_repart = multi_partition_config();
        no_repart.optimizer.repartition_joins = false;
        let opt =
            SelectLargeSortMergeJoin::new(100_000).optimize(Arc::clone(&large), &no_repart)?;
        assert!(opt.downcast_ref::<HashJoinExec>().is_some());

        Ok(())
    }

    #[test]
    fn skips_broadcast_absent_stats_null_aware_and_unsupported_join_types() -> Result<()> {
        let cfg = multi_partition_config();
        let rule = SelectLargeSortMergeJoin::new(100_000);

        // CollectLeft broadcast join above threshold -> stays HashJoinExec
        let bcast = make_join(
            Some(200_000),
            Some(500_000),
            PartitionMode::CollectLeft,
            JoinType::Inner,
            None,
            None,
            false,
        );
        assert!(
            rule.optimize(bcast, &cfg)?
                .downcast_ref::<HashJoinExec>()
                .is_some()
        );

        // Absent total_byte_size -> stays HashJoinExec
        let absent = make_join(
            None,
            Some(500_000),
            PartitionMode::Partitioned,
            JoinType::Inner,
            None,
            None,
            false,
        );
        assert!(
            rule.optimize(absent, &cfg)?
                .downcast_ref::<HashJoinExec>()
                .is_some()
        );

        // Null-aware LeftAnti (DataFusion requires CollectLeft for null-aware joins) -> stays HashJoinExec
        let null_aware = make_join(
            Some(200_000),
            Some(500_000),
            PartitionMode::CollectLeft,
            JoinType::LeftAnti,
            None,
            None,
            true,
        );
        assert!(
            rule.optimize(null_aware, &cfg)?
                .downcast_ref::<HashJoinExec>()
                .is_some()
        );

        // Unsupported join type (LeftMark) -> stays HashJoinExec
        let left_mark = make_join(
            Some(200_000),
            Some(500_000),
            PartitionMode::Partitioned,
            JoinType::LeftMark,
            None,
            None,
            false,
        );
        assert!(
            rule.optimize(left_mark, &cfg)?
                .downcast_ref::<HashJoinExec>()
                .is_some()
        );

        Ok(())
    }

    #[test]
    fn handles_join_filters_and_falls_back_cleanly_if_smj_rejects() -> Result<()> {
        let cfg = multi_partition_config();
        let rule = SelectLargeSortMergeJoin::new(100_000);

        for join_type in [
            JoinType::Inner,
            JoinType::Left,
            JoinType::Right,
            JoinType::Full,
            JoinType::LeftSemi,
            JoinType::LeftAnti,
            JoinType::RightSemi,
            JoinType::RightAnti,
        ] {
            let plan = make_join(
                Some(200_000),
                Some(500_000),
                PartitionMode::Partitioned,
                join_type,
                None,
                Some(make_filter()),
                false,
            );
            let expected_schema = plan.schema();
            // Must never error: either converts cleanly to SMJ or falls back to HashJoinExec.
            let opt = rule.optimize(plan, &cfg)?;
            assert_eq!(opt.schema(), expected_schema);
            assert!(
                opt.downcast_ref::<SortMergeJoinExec>().is_some()
                    || opt.downcast_ref::<HashJoinExec>().is_some()
            );
        }

        Ok(())
    }

    #[tokio::test]
    async fn full_optimizer_pipeline_inserts_repartition_and_sort_and_matches_hash_join()
    -> Result<()> {
        let left_schema = Arc::new(Schema::new(vec![
            Field::new("l_id", DataType::Int32, false),
            Field::new("l_val", DataType::Int64, false),
        ]));
        let right_schema = Arc::new(Schema::new(vec![
            Field::new("r_id", DataType::Int32, false),
            Field::new("r_val", DataType::Int64, false),
        ]));

        let left_batch = RecordBatch::try_new(
            Arc::clone(&left_schema),
            vec![
                Arc::new(Int32Array::from(vec![3, 1, 2, 1])),
                Arc::new(Int64Array::from(vec![30, 10, 20, 11])),
            ],
        )?;
        let right_batch = RecordBatch::try_new(
            Arc::clone(&right_schema),
            vec![
                Arc::new(Int32Array::from(vec![2, 1, 4])),
                Arc::new(Int64Array::from(vec![200, 100, 400])),
            ],
        )?;

        let build_plan = || -> Result<Arc<dyn ExecutionPlan>> {
            let left_src: Arc<dyn ExecutionPlan> =
                DataSourceExec::from_data_source(MemorySourceConfig::try_new(
                    &[vec![left_batch.clone()]],
                    Arc::clone(&left_schema),
                    None,
                )?);
            let right_src: Arc<dyn ExecutionPlan> =
                DataSourceExec::from_data_source(MemorySourceConfig::try_new(
                    &[vec![right_batch.clone()]],
                    Arc::clone(&right_schema),
                    None,
                )?);
            let left: Arc<dyn ExecutionPlan> = Arc::new(StatsExec {
                inner: left_src,
                bytes: Some(200_000),
            });
            let right: Arc<dyn ExecutionPlan> = Arc::new(StatsExec {
                inner: right_src,
                bytes: Some(500_000),
            });
            let on = vec![(col("l_id", &left.schema())?, col("r_id", &right.schema())?)];
            Ok(Arc::new(HashJoinExec::try_new(
                left,
                right,
                on,
                None,
                &JoinType::Inner,
                None,
                PartitionMode::Partitioned,
                NullEquality::NullEqualsNothing,
                false,
            )?))
        };

        let mut cfg = ConfigOptions::default();
        cfg.execution.target_partitions = 4;
        cfg.optimizer.prefer_hash_join = true;
        cfg.optimizer.hash_join_single_partition_threshold = 0;
        cfg.optimizer.hash_join_single_partition_threshold_rows = 0;

        let mut hj_plan = build_plan()?;
        for rule in get_physical_optimizers(PhysicalOptimizerOptions::default()) {
            hj_plan = rule.optimize(hj_plan, &cfg)?;
        }

        let mut smj_plan = build_plan()?;
        for rule in get_physical_optimizers(PhysicalOptimizerOptions {
            sort_merge_join_threshold: SortMergeJoinThreshold::Fixed(100_000),
            ..Default::default()
        }) {
            smj_plan = rule.optimize(smj_plan, &cfg)?;
        }

        let mut has_smj = false;
        let mut has_sort = false;
        let mut has_repart = false;
        smj_plan.apply(|node| {
            if node.downcast_ref::<SortMergeJoinExec>().is_some() {
                has_smj = true;
            }
            if node.downcast_ref::<SortExec>().is_some() {
                has_sort = true;
            }
            if node.downcast_ref::<RepartitionExec>().is_some() {
                has_repart = true;
            }
            Ok(datafusion::common::tree_node::TreeNodeRecursion::Continue)
        })?;
        assert!(has_smj, "expected SortMergeJoinExec in optimized plan");
        assert!(
            has_sort,
            "expected SortExec inserted under SortMergeJoinExec"
        );
        assert!(
            has_repart,
            "expected RepartitionExec inserted under SortMergeJoinExec"
        );

        let task_ctx = Arc::new(TaskContext::default());
        let extract_rows = |batches: Vec<RecordBatch>| -> Vec<(i32, i64, i32, i64)> {
            let mut rows = Vec::new();
            for batch in batches {
                let c0 = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap();
                let c1 = batch
                    .column(1)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                let c2 = batch
                    .column(2)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap();
                let c3 = batch
                    .column(3)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                for i in 0..batch.num_rows() {
                    rows.push((c0.value(i), c1.value(i), c2.value(i), c3.value(i)));
                }
            }
            rows.sort_unstable();
            rows
        };

        let hj_rows = extract_rows(collect(hj_plan, Arc::clone(&task_ctx)).await?);
        let smj_rows = extract_rows(collect(smj_plan, task_ctx).await?);
        assert_eq!(
            hj_rows,
            vec![(1, 10, 1, 100), (1, 11, 1, 100), (2, 20, 2, 200)]
        );
        assert_eq!(smj_rows, hj_rows);

        Ok(())
    }

    #[test]
    fn skips_having_filtered_aggregate_build_side() -> Result<()> {
        use datafusion::logical_expr::Operator;
        use datafusion::physical_expr::expressions::{BinaryExpr, Column, Literal};
        use datafusion::physical_plan::aggregates::{AggregateMode, PhysicalGroupBy};

        let huge_left = make_input("l", Some(100_000_000_000));
        let left_schema = huge_left.schema();
        let agg = Arc::new(AggregateExec::try_new(
            AggregateMode::Single,
            PhysicalGroupBy::new_single(vec![(
                Arc::new(Column::new("l_id", 0)),
                "l_id".to_string(),
            )]),
            vec![],
            vec![],
            huge_left,
            left_schema,
        )?) as Arc<dyn ExecutionPlan>;
        let having = Arc::new(FilterExec::try_new(
            Arc::new(BinaryExpr::new(
                Arc::new(Column::new("l_id", 0)),
                Operator::Gt,
                Arc::new(Literal::new(datafusion::common::ScalarValue::Int32(Some(10)))),
            )),
            agg,
        )?) as Arc<dyn ExecutionPlan>;
        let right = make_input("r", Some(100_000_000_000));

        let join = Arc::new(HashJoinExec::try_new(
            having,
            right,
            vec![(
                Arc::new(Column::new("l_id", 0)),
                Arc::new(Column::new("r_id", 0)),
            )],
            None,
            &JoinType::RightSemi,
            None,
            PartitionMode::Partitioned,
            NullEquality::NullEqualsNothing,
            false,
        )?) as Arc<dyn ExecutionPlan>;

        assert!(has_filter_over_aggregate(
            join.downcast_ref::<HashJoinExec>().unwrap().left()
        ));

        // Control case: with `skip_having_aggregates = false` (non-spillable HashJoin),
        // the large HAVING build side IS converted to SMJ (or stays HJ only if stats absent).
        // With `skip_having_aggregates = true` (SpillableHashJoin enabled), it MUST stay HJ.
        let mut config = ConfigOptions::default();
        config.execution.target_partitions = 4;
        let rule_skip = SelectLargeSortMergeJoin::new(1).with_skip_having_aggregates(true);
        let optimized = rule_skip.optimize(Arc::clone(&join), &config)?;
        assert!(
            optimized.downcast_ref::<HashJoinExec>().is_some(),
            "must NOT convert HAVING-filtered aggregate build side to SMJ when skip_having_aggregates=true"
        );
        // Also verify `has_filter_over_aggregate` returns false when filter is BELOW aggregate.
        let filtered_input = Arc::new(FilterExec::try_new(
            Arc::new(BinaryExpr::new(
                Arc::new(Column::new("l_id", 0)),
                Operator::Gt,
                Arc::new(Literal::new(datafusion::common::ScalarValue::Int32(Some(
                    10,
                )))),
            )),
            make_input("l", Some(100_000_000_000)),
        )?) as Arc<dyn ExecutionPlan>;
        let agg_over_filter = Arc::new(AggregateExec::try_new(
            AggregateMode::Single,
            PhysicalGroupBy::new_single(vec![(
                Arc::new(Column::new("l_id", 0)),
                "l_id".to_string(),
            )]),
            vec![],
            vec![],
            Arc::clone(&filtered_input),
            filtered_input.schema(),
        )?) as Arc<dyn ExecutionPlan>;
        assert!(!has_filter_over_aggregate(&agg_over_filter));
        Ok(())
    }

    #[test]
    fn test_auto_threshold_scales_with_target_partitions_and_caps_at_worker_limit() -> Result<()> {
        // 1 GiB per-worker memory, 8 slots, non-spillable:
        // - P = 8  (P/S = 1): threshold = max(256 MiB, 1 GiB / 5 = 204.8 MiB) = 256 MiB
        // - P = 64 (P/S = 8): threshold = min(1.6 GiB, 3 GiB) = 1.6 GiB
        // - P = 10_000:       threshold = min(250 GiB, 3 GiB) = 3 GiB (capped for skew safety)
        const GIB: usize = 1024 * 1024 * 1024;
        let rule = SelectLargeSortMergeJoin::with_threshold(SortMergeJoinThreshold::Auto {
            executor_memory_bytes: GIB as u64,
            worker_task_slots: Some(8),
            enable_spillable_hash_join: false,
        });

        // 1 GiB build side: >= 256 MiB at P=8 (SMJ), < 1.6 GiB at P=64 (stays HJ).
        let medium_join = make_join(
            Some(GIB),
            Some(10 * GIB),
            PartitionMode::Partitioned,
            JoinType::Inner,
            None,
            None,
            false,
        );
        let mut cfg_p8 = ConfigOptions::default();
        cfg_p8.execution.target_partitions = 8;
        let out_p8 = rule.optimize(Arc::clone(&medium_join), &cfg_p8)?;
        assert!(
            out_p8.downcast_ref::<SortMergeJoinExec>().is_some(),
            "1 GiB build with P=8 (threshold 256 MiB) should convert to SMJ"
        );

        let mut cfg_p64 = ConfigOptions::default();
        cfg_p64.execution.target_partitions = 64;
        let out_p64 = rule.optimize(Arc::clone(&medium_join), &cfg_p64)?;
        assert!(
            out_p64.downcast_ref::<HashJoinExec>().is_some(),
            "1 GiB build with P=64 (threshold 1.6 GiB) should stay HashJoinExec"
        );

        // 4 GiB build side exceeds the 3x worker-memory skew cap (3 GiB) even with P=10_000.
        let skewed_join = make_join(
            Some(4 * GIB),
            Some(10 * GIB),
            PartitionMode::Partitioned,
            JoinType::Inner,
            None,
            None,
            false,
        );
        let mut cfg_huge_p = ConfigOptions::default();
        cfg_huge_p.execution.target_partitions = 10_000;
        let out_huge_p = rule.optimize(skewed_join, &cfg_huge_p)?;
        assert!(
            out_huge_p.downcast_ref::<SortMergeJoinExec>().is_some(),
            "4 GiB build must convert to SMJ due to 3x worker-memory cap even when P=10_000"
        );

        // Single-partition execution (`target_partitions <= 1`) skips Auto conversion.
        let mut cfg_p1 = ConfigOptions::default();
        cfg_p1.execution.target_partitions = 1;
        let out_p1 = rule.optimize(Arc::clone(&medium_join), &cfg_p1)?;
        assert!(out_p1.downcast_ref::<HashJoinExec>().is_some());

        // Spillable Auto rule uses the higher 2x slot / 12x cap threshold:
        // 1 GiB worker, 8 slots, P = 64 -> min(16 GiB, 12 GiB) = 12 GiB.
        let spillable_rule = SelectLargeSortMergeJoin::with_threshold(SortMergeJoinThreshold::Auto {
            executor_memory_bytes: GIB as u64,
            worker_task_slots: Some(8),
            enable_spillable_hash_join: true,
        });
        let join_10g = make_join(
            Some(10 * GIB),
            Some(20 * GIB),
            PartitionMode::Partitioned,
            JoinType::Inner,
            None,
            None,
            false,
        );
        assert!(
            spillable_rule
                .optimize(join_10g, &cfg_p64)?
                .downcast_ref::<HashJoinExec>()
                .is_some(),
            "10 GiB build < 12 GiB spillable cap should stay HashJoinExec"
        );
        let join_13g = make_join(
            Some(13 * GIB),
            Some(20 * GIB),
            PartitionMode::Partitioned,
            JoinType::Inner,
            None,
            None,
            false,
        );
        assert!(
            spillable_rule
                .optimize(join_13g, &cfg_p64)?
                .downcast_ref::<SortMergeJoinExec>()
                .is_some(),
            "13 GiB build >= 12 GiB spillable cap should convert to SMJ"
        );
        Ok(())
    }
}
