// SPDX-License-Identifier: Apache-2.0

//! Real `--release` Before-vs-After performance benchmark for the 5 optimizations on `dev`:
//!   1. AQE Partition Coalescing (200 small shuffle partitions -> 4 coalesced partitions)
//!   2. Runtime Broadcast Join vs Partitioned Hash Join (200k fact x 1k dim)
//!   3. Dynamic Filter Pushdown (ON vs OFF) on real multi-row-group Parquet files on disk
//!   4. Cache-Aware Rendezvous vs Round-Robin Task Assignment (4 workers, 64 partitions, 10 waves)
//!   5. Storage Shuffle Hardening (`SAILSHF1` CRC32 + `MemoryPool` reservation, 32 MB Uncompressed & ZSTD)
//!
//! Run with:
//!   cargo +1.99.1 test --release -p sail-execution --test bench_dev_optimizations -- --ignored --nocapture

use std::fs::File;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Instant;

use datafusion::arrow::array::{Int32Array, Int64Array, RecordBatch, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::common::NullEquality;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::execution::TaskContext;
use datafusion::functions_aggregate::expr_fn::{count, sum};
use datafusion::functions_aggregate::sum::sum_udaf;
use datafusion::logical_expr::JoinType;
use datafusion::parquet::arrow::ArrowWriter;
use datafusion::parquet::file::properties::WriterProperties;
use datafusion::physical_expr::aggregate::AggregateExprBuilder;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::{Partitioning, PhysicalExpr};
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode, PhysicalGroupBy};
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::{ExecutionPlan, collect};
use datafusion::prelude::{ParquetReadOptions, SessionConfig, SessionContext, col};
use sail_execution::bench_support::{
    bench_aqe_broadcast_decision, bench_aqe_coalesce_decision, bench_storage_shuffle_roundtrip,
    bench_task_assignment,
};
use uuid::Uuid;

type BenchResult<T> = Result<T, Box<dyn std::error::Error>>;

struct TempFileGuard(PathBuf);

impl Drop for TempFileGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

fn median_ms(samples: &mut [f64]) -> f64 {
    samples.sort_by(|a, b| a.total_cmp(b));
    let n = samples.len();
    if n == 0 {
        return 0.0;
    }
    if n % 2 == 1 {
        samples[n / 2]
    } else {
        (samples[n / 2 - 1] + samples[n / 2]) / 2.0
    }
}

// =============================================================================
// 1. AQE Partition Coalescing: 200 small partitions -> 4 coalesced partitions
// =============================================================================
struct CoalesceBenchResult {
    aqe_before_parts: usize,
    aqe_after_parts: usize,
    aqe_decision_us: u128,
    before_ms: f64,
    after_ms: f64,
    total_rows: usize,
}

async fn run_bench_1_aqe_coalescing() -> BenchResult<CoalesceBenchResult> {
    const NUM_PARTS_BEFORE: usize = 200;
    const ROWS_PER_PART: usize = 200; // 200 x 200 = 40,000 rows
    const NUM_PARTS_AFTER: usize = 4;
    const ITERS: usize = 10;

    // Step A: Verify real Sail AQE `coalesce_job_stages` coalesces 200 -> 4 partitions.
    // 200 partitions x 4 KiB = 800 KiB; target = 200 KiB -> 4 coalesced partitions.
    let (aqe_before_parts, aqe_after_parts, aqe_decision_us) =
        bench_aqe_coalesce_decision(NUM_PARTS_BEFORE, 4 * 1024, 200 * 1024)?;
    assert_eq!(aqe_before_parts, NUM_PARTS_BEFORE);
    assert_eq!(aqe_after_parts, NUM_PARTS_AFTER);

    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int32, false),
        Field::new("v", DataType::Int64, false),
    ]));

    let mut uncoalesced_parts: Vec<Vec<RecordBatch>> = Vec::with_capacity(NUM_PARTS_BEFORE);
    for p in 0..NUM_PARTS_BEFORE {
        let base = (p * ROWS_PER_PART) as i64;
        let k = Int32Array::from_iter_values((0..ROWS_PER_PART).map(|i| ((base + i as i64) % 500) as i32));
        let v = Int64Array::from_iter_values((0..ROWS_PER_PART).map(|i| base + i as i64));
        let batch = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(k), Arc::new(v)])?;
        uncoalesced_parts.push(vec![batch]);
    }

    // Coalesced: group each contiguous range of 50 small partitions into 1 partition (4 partitions total).
    let chunk_size = NUM_PARTS_BEFORE / NUM_PARTS_AFTER;
    let mut coalesced_parts: Vec<Vec<RecordBatch>> = Vec::with_capacity(NUM_PARTS_AFTER);
    for chunk in uncoalesced_parts.chunks(chunk_size) {
        let merged: Vec<RecordBatch> = chunk.iter().flat_map(|p| p.iter().cloned()).collect();
        coalesced_parts.push(merged);
    }

    let build_agg_plan = |partitions: &[Vec<RecordBatch>],
                          n_parts: usize|
     -> BenchResult<Arc<dyn ExecutionPlan>> {
        let src: Arc<dyn ExecutionPlan> =
            MemorySourceConfig::try_new_exec(partitions, Arc::clone(&schema), None)?;
        let group_expr: Vec<(Arc<dyn PhysicalExpr>, String)> =
            vec![(Arc::new(Column::new("k", 0)), "k".to_string())];
        let aggr_expr = vec![Arc::new(
            AggregateExprBuilder::new(sum_udaf(), vec![Arc::new(Column::new("v", 1))])
                .schema(Arc::clone(&schema))
                .alias("sum_v")
                .build()?,
        )];
        let partial: Arc<dyn ExecutionPlan> = Arc::new(AggregateExec::try_new(
            AggregateMode::Partial,
            PhysicalGroupBy::new_single(group_expr),
            aggr_expr.clone(),
            vec![None],
            src,
            Arc::clone(&schema),
        )?);
        let repartition: Arc<dyn ExecutionPlan> = Arc::new(RepartitionExec::try_new(
            partial,
            Partitioning::Hash(vec![Arc::new(Column::new("k", 0)) as _], n_parts),
        )?);
        let final_group: Vec<(Arc<dyn PhysicalExpr>, String)> =
            vec![(Arc::new(Column::new("k", 0)), "k".to_string())];
        let final_agg: Arc<dyn ExecutionPlan> = Arc::new(AggregateExec::try_new(
            AggregateMode::FinalPartitioned,
            PhysicalGroupBy::new_single(final_group),
            aggr_expr,
            vec![None],
            repartition,
            Arc::clone(&schema),
        )?);
        Ok(Arc::new(CoalescePartitionsExec::new(final_agg)))
    };

    let ctx = Arc::new(TaskContext::default());
    let mut before_samples = Vec::with_capacity(ITERS);
    let mut after_samples = Vec::with_capacity(ITERS);
    let mut before_groups = 0usize;
    let mut after_groups = 0usize;

    // 1 warmup + ITERS timed runs.
    for iter in 0..=ITERS {
        let plan_before = build_agg_plan(&uncoalesced_parts, NUM_PARTS_BEFORE)?;
        let t0 = Instant::now();
        let res_before = collect(plan_before, Arc::clone(&ctx)).await?;
        let dt_before = t0.elapsed().as_secs_f64() * 1_000.0;

        let plan_after = build_agg_plan(&coalesced_parts, NUM_PARTS_AFTER)?;
        let t1 = Instant::now();
        let res_after = collect(plan_after, Arc::clone(&ctx)).await?;
        let dt_after = t1.elapsed().as_secs_f64() * 1_000.0;

        before_groups = res_before.iter().map(RecordBatch::num_rows).sum();
        after_groups = res_after.iter().map(RecordBatch::num_rows).sum();
        if iter > 0 {
            before_samples.push(dt_before);
            after_samples.push(dt_after);
        }
    }
    assert_eq!(before_groups, 500);
    assert_eq!(before_groups, after_groups);

    Ok(CoalesceBenchResult {
        aqe_before_parts,
        aqe_after_parts,
        aqe_decision_us,
        before_ms: median_ms(&mut before_samples),
        after_ms: median_ms(&mut after_samples),
        total_rows: NUM_PARTS_BEFORE * ROWS_PER_PART,
    })
}

// =============================================================================
// 2. Runtime Broadcast Join vs Partitioned Hash Join (200k fact x 1k dim)
// =============================================================================
struct BroadcastJoinBenchResult {
    aqe_converted: bool,
    aqe_decision_us: u128,
    before_ms: f64,
    after_ms: f64,
    joined_rows: usize,
}

async fn run_bench_2_broadcast_join() -> BenchResult<BroadcastJoinBenchResult> {
    const NUM_PARTS: usize = 8;
    const FACT_ROWS: usize = 200_000;
    const DIM_ROWS: usize = 1_000;
    const ITERS: usize = 10;

    // Step A: Verify real Sail AQE `coalesce_job_stages` rewrites Partitioned -> CollectLeft.
    let (aqe_converted, _probe_tasks, aqe_decision_us) = bench_aqe_broadcast_decision(
        NUM_PARTS,
        4 * 1024 * 1024, // 8 x 4 MiB = 32 MiB probe
        2 * 1024,        // 8 x 2 KiB = 16 KiB build
        10 * 1024 * 1024,
    )?;
    assert!(aqe_converted);

    let fact_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("dim_key", DataType::Int32, false),
        Field::new("amount", DataType::Int64, false),
    ]));
    let dim_schema = Arc::new(Schema::new(vec![
        Field::new("dim_key", DataType::Int32, false),
        Field::new("weight", DataType::Int64, false),
    ]));

    let fact_per_part = FACT_ROWS / NUM_PARTS;
    let mut fact_parts: Vec<Vec<RecordBatch>> = Vec::with_capacity(NUM_PARTS);
    for p in 0..NUM_PARTS {
        let base = p * fact_per_part;
        let ids = Int32Array::from_iter_values((0..fact_per_part).map(|i| (base + i) as i32));
        let keys = Int32Array::from_iter_values(
            (0..fact_per_part).map(|i| ((base + i) % DIM_ROWS) as i32),
        );
        let amounts = Int64Array::from_iter_values((0..fact_per_part).map(|i| (base + i) as i64));
        fact_parts.push(vec![RecordBatch::try_new(
            Arc::clone(&fact_schema),
            vec![Arc::new(ids), Arc::new(keys), Arc::new(amounts)],
        )?]);
    }

    let dim_per_part = DIM_ROWS / NUM_PARTS;
    let mut dim_parts: Vec<Vec<RecordBatch>> = Vec::with_capacity(NUM_PARTS);
    for p in 0..NUM_PARTS {
        let base = p * dim_per_part;
        let keys = Int32Array::from_iter_values((0..dim_per_part).map(|i| (base + i) as i32));
        let weights =
            Int64Array::from_iter_values((0..dim_per_part).map(|i| ((base + i) * 7) as i64));
        dim_parts.push(vec![RecordBatch::try_new(
            Arc::clone(&dim_schema),
            vec![Arc::new(keys), Arc::new(weights)],
        )?]);
    }

    let build_partitioned_join = || -> BenchResult<Arc<dyn ExecutionPlan>> {
        let dim_src = MemorySourceConfig::try_new_exec(&dim_parts, Arc::clone(&dim_schema), None)?;
        let fact_src =
            MemorySourceConfig::try_new_exec(&fact_parts, Arc::clone(&fact_schema), None)?;
        let dim_shuf = Arc::new(RepartitionExec::try_new(
            dim_src,
            Partitioning::Hash(vec![Arc::new(Column::new("dim_key", 0)) as _], NUM_PARTS),
        )?);
        let fact_shuf = Arc::new(RepartitionExec::try_new(
            fact_src,
            Partitioning::Hash(vec![Arc::new(Column::new("dim_key", 1)) as _], NUM_PARTS),
        )?);
        let join = Arc::new(HashJoinExec::try_new(
            dim_shuf,
            fact_shuf,
            vec![(
                Arc::new(Column::new("dim_key", 0)) as _,
                Arc::new(Column::new("dim_key", 1)) as _,
            )],
            None,
            &JoinType::Inner,
            None,
            PartitionMode::Partitioned,
            NullEquality::NullEqualsNothing,
            false,
        )?);
        Ok(Arc::new(CoalescePartitionsExec::new(join)))
    };

    let build_broadcast_join = || -> BenchResult<Arc<dyn ExecutionPlan>> {
        let dim_src = MemorySourceConfig::try_new_exec(&dim_parts, Arc::clone(&dim_schema), None)?;
        let fact_src =
            MemorySourceConfig::try_new_exec(&fact_parts, Arc::clone(&fact_schema), None)?;
        // Small build side coalesced to 1 partition (broadcast); large probe side NOT hash-shuffled!
        let dim_bcast = Arc::new(CoalescePartitionsExec::new(dim_src));
        let join = Arc::new(HashJoinExec::try_new(
            dim_bcast,
            fact_src,
            vec![(
                Arc::new(Column::new("dim_key", 0)) as _,
                Arc::new(Column::new("dim_key", 1)) as _,
            )],
            None,
            &JoinType::Inner,
            None,
            PartitionMode::CollectLeft,
            NullEquality::NullEqualsNothing,
            false,
        )?);
        Ok(Arc::new(CoalescePartitionsExec::new(join)))
    };

    let ctx = Arc::new(TaskContext::default());
    let mut before_samples = Vec::with_capacity(ITERS);
    let mut after_samples = Vec::with_capacity(ITERS);
    let mut before_rows = 0usize;
    let mut after_rows = 0usize;

    for iter in 0..=ITERS {
        let p_before = build_partitioned_join()?;
        let t0 = Instant::now();
        let out_before = collect(p_before, Arc::clone(&ctx)).await?;
        let dt_before = t0.elapsed().as_secs_f64() * 1_000.0;

        let p_after = build_broadcast_join()?;
        let t1 = Instant::now();
        let out_after = collect(p_after, Arc::clone(&ctx)).await?;
        let dt_after = t1.elapsed().as_secs_f64() * 1_000.0;

        before_rows = out_before.iter().map(RecordBatch::num_rows).sum();
        after_rows = out_after.iter().map(RecordBatch::num_rows).sum();
        if iter > 0 {
            before_samples.push(dt_before);
            after_samples.push(dt_after);
        }
    }
    assert_eq!(before_rows, FACT_ROWS);
    assert_eq!(before_rows, after_rows);

    Ok(BroadcastJoinBenchResult {
        aqe_converted,
        aqe_decision_us,
        before_ms: median_ms(&mut before_samples),
        after_ms: median_ms(&mut after_samples),
        joined_rows: after_rows,
    })
}

// =============================================================================
// 3. Dynamic Filter Pushdown (ON vs OFF) on real multi-row-group Parquet file
// =============================================================================
struct DynamicFilterBenchResult {
    total_rows: usize,
    total_row_groups: usize,
    off_ms: f64,
    on_ms: f64,
    off_rows_scanned: usize,
    on_rows_scanned: usize,
    on_rg_pruned: usize,
    matched_rows: i64,
}

fn collect_scan_metrics(plan: &Arc<dyn ExecutionPlan>) -> (usize, usize) {
    let mut rows_scanned = 0usize;
    let mut rg_pruned = 0usize;
    let _ = plan.apply(|node| {
        if node.children().is_empty()
            && let Some(metrics) = node.metrics()
        {
            if let Some(out) = metrics.output_rows() {
                rows_scanned += out;
            }
            for m in metrics.iter() {
                if let datafusion::physical_plan::metrics::MetricValue::PruningMetrics {
                    name,
                    pruning_metrics,
                } = m.value()
                    && name.contains("row_groups_pruned_statistics")
                {
                    rg_pruned += pruning_metrics.pruned();
                }
            }
        }
        Ok(TreeNodeRecursion::Continue)
    });
    (rows_scanned, rg_pruned)
}

async fn run_bench_3_dynamic_filter_parquet() -> BenchResult<DynamicFilterBenchResult> {
    const TOTAL_ROWS: usize = 500_000;
    const NUM_ROW_GROUPS: usize = 50;
    const ROWS_PER_RG: usize = TOTAL_ROWS / NUM_ROW_GROUPS; // 10,000 rows/RG
    const ITERS: usize = 5;

    let parquet_path = std::env::temp_dir().join(format!(
        "sail_bench_df_{}.parquet",
        Uuid::new_v4()
    ));
    let _guard = TempFileGuard(parquet_path.clone());

    let fact_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("val", DataType::Int64, false),
        Field::new("payload", DataType::Utf8, false),
    ]));

    // Write 50 sorted row groups (10,000 rows each = 500,000 rows total) to disk.
    {
        let file = File::create(&parquet_path)?;
        let props = WriterProperties::builder()
            .set_max_row_group_row_count(Some(ROWS_PER_RG))
            .build();
        let mut writer = ArrowWriter::try_new(file, Arc::clone(&fact_schema), Some(props))?;
        for rg in 0..NUM_ROW_GROUPS {
            let start = (rg * ROWS_PER_RG) as i64;
            let ids = Int64Array::from_iter_values(start..(start + ROWS_PER_RG as i64));
            let vals = Int64Array::from_iter_values((start..(start + ROWS_PER_RG as i64)).map(|x| x * 3));
            let payloads = StringArray::from_iter_values(
                (0..ROWS_PER_RG).map(|i| format!("row_payload_value_{:08}", start as usize + i)),
            );
            let batch = RecordBatch::try_new(
                Arc::clone(&fact_schema),
                vec![Arc::new(ids), Arc::new(vals), Arc::new(payloads)],
            )?;
            writer.write(&batch)?;
            writer.flush()?;
        }
        writer.close()?;
    }

    // Selective dimension table: 2% of key range [240_000 .. 250_000) -> matches 1 of 50 row groups.
    let dim_schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let dim_batch = RecordBatch::try_new(
        Arc::clone(&dim_schema),
        vec![Arc::new(Int64Array::from_iter_values(240_000..250_000i64))],
    )?;

    let make_ctx = |enable_df: bool| -> BenchResult<SessionContext> {
        let cfg = SessionConfig::new()
            .with_target_partitions(4)
            .set_bool(
                "datafusion.optimizer.enable_dynamic_filter_pushdown",
                enable_df,
            )
            .set_bool(
                "datafusion.optimizer.enable_join_dynamic_filter_pushdown",
                enable_df,
            )
            .set_bool("datafusion.execution.parquet.pushdown_filters", enable_df)
            .set_bool("datafusion.execution.parquet.pruning", true);
        let ctx = SessionContext::new_with_config(cfg);
        ctx.register_batch("dim", dim_batch.clone())?;
        Ok(ctx)
    };

    let ctx_off = make_ctx(false)?;
    ctx_off
        .register_parquet(
            "fact",
            parquet_path.to_string_lossy().as_ref(),
            ParquetReadOptions::default(),
        )
        .await?;

    let ctx_on = make_ctx(true)?;
    ctx_on
        .register_parquet(
            "fact",
            parquet_path.to_string_lossy().as_ref(),
            ParquetReadOptions::default(),
        )
        .await?;

    async fn build_join_plan(ctx: &SessionContext) -> BenchResult<Arc<dyn ExecutionPlan>> {
        let fact = ctx.table("fact").await?;
        let dim = ctx.table("dim").await?;
        let df = fact
            .join(dim, JoinType::Inner, &["id"], &["id"], None)?
            .aggregate(vec![], vec![count(col("fact.id")), sum(col("fact.val"))])?;
        Ok(df.create_physical_plan().await?)
    }

    let mut off_samples = Vec::with_capacity(ITERS);
    let mut on_samples = Vec::with_capacity(ITERS);
    let mut off_rows_scanned = 0usize;
    let mut on_rows_scanned = 0usize;
    let mut on_rg_pruned = 0usize;
    let mut off_cnt = 0i64;
    let mut on_cnt = 0i64;
    let mut off_sum = 0i64;
    let mut on_sum = 0i64;

    for iter in 0..=ITERS {
        let plan_off = build_join_plan(&ctx_off).await?;
        let t0 = Instant::now();
        let res_off = collect(Arc::clone(&plan_off), ctx_off.task_ctx()).await?;
        let dt_off = t0.elapsed().as_secs_f64() * 1_000.0;

        let plan_on = build_join_plan(&ctx_on).await?;
        let t1 = Instant::now();
        let res_on = collect(Arc::clone(&plan_on), ctx_on.task_ctx()).await?;
        let dt_on = t1.elapsed().as_secs_f64() * 1_000.0;

        let (r_off, _) = collect_scan_metrics(&plan_off);
        let (r_on, pruned_on) = collect_scan_metrics(&plan_on);
        off_rows_scanned = r_off;
        on_rows_scanned = r_on;
        on_rg_pruned = pruned_on;

        let extract = |batches: &[RecordBatch]| -> BenchResult<(i64, i64)> {
            let b = batches.first().ok_or("empty result")?;
            let c = b
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .ok_or("cnt not int64")?
                .value(0);
            let s = b
                .column(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .ok_or("sum not int64")?
                .value(0);
            Ok((c, s))
        };
        (off_cnt, off_sum) = extract(&res_off)?;
        (on_cnt, on_sum) = extract(&res_on)?;

        if iter > 0 {
            off_samples.push(dt_off);
            on_samples.push(dt_on);
        }
    }
    assert_eq!(off_cnt, 10_000);
    assert_eq!(off_cnt, on_cnt);
    assert_eq!(off_sum, on_sum);
    assert!(
        on_rows_scanned < off_rows_scanned,
        "expected dynamic filter pushdown to reduce rows scanned ({on_rows_scanned} vs {off_rows_scanned})"
    );

    Ok(DynamicFilterBenchResult {
        total_rows: TOTAL_ROWS,
        total_row_groups: NUM_ROW_GROUPS,
        off_ms: median_ms(&mut off_samples),
        on_ms: median_ms(&mut on_samples),
        off_rows_scanned,
        on_rows_scanned,
        on_rg_pruned,
        matched_rows: on_cnt,
    })
}

// =============================================================================
// 4. Cache-Aware Rendezvous vs Round-Robin Task Assignment
// =============================================================================
struct CacheAwareBenchResult {
    rr_hit_rate_pct: f64,
    rr_warm_hit_rate_pct: f64,
    rr_assign_us: u128,
    rr_sim_io_ms: f64,
    hrw_hit_rate_pct: f64,
    hrw_warm_hit_rate_pct: f64,
    hrw_assign_us: u128,
    hrw_sim_io_ms: f64,
}

fn run_bench_4_cache_aware_assignment() -> BenchResult<CacheAwareBenchResult> {
    const WORKERS: usize = 4;
    const SLOTS_PER_WORKER: usize = 32; // >= 24 so HRW skew fits without fallback
    const PARTITIONS: usize = 64;
    const WAVES: usize = 10; // 640 total task assignments
    // Realistic latency model: 0.15 ms local MokaFileRangeCache hit vs 25.0 ms cold S3 fetch.
    const HIT_LATENCY_MS: f64 = 0.15;
    const MISS_LATENCY_MS: f64 = 25.0;

    let rr = bench_task_assignment(WORKERS, SLOTS_PER_WORKER, PARTITIONS, WAVES, false)?;
    let hrw = bench_task_assignment(WORKERS, SLOTS_PER_WORKER, PARTITIONS, WAVES, true)?;

    assert_eq!(rr.total_assignments, PARTITIONS * WAVES);
    assert_eq!(hrw.total_assignments, PARTITIONS * WAVES);

    let sim_io = |hits: usize, total: usize| -> f64 {
        let misses = total.saturating_sub(hits);
        (hits as f64 * HIT_LATENCY_MS + misses as f64 * MISS_LATENCY_MS) / WORKERS as f64
    };

    let rr_hit_rate_pct = (rr.total_hits as f64 / rr.total_assignments as f64) * 100.0;
    let rr_warm_hit_rate_pct = (rr.warm_hits as f64 / rr.warm_assignments as f64) * 100.0;
    let hrw_hit_rate_pct = (hrw.total_hits as f64 / hrw.total_assignments as f64) * 100.0;
    let hrw_warm_hit_rate_pct = (hrw.warm_hits as f64 / hrw.warm_assignments as f64) * 100.0;

    assert!(
        hrw_warm_hit_rate_pct > 95.0,
        "expected Rendezvous warm hit rate > 95%, got {hrw_warm_hit_rate_pct:.1}%"
    );

    Ok(CacheAwareBenchResult {
        rr_hit_rate_pct,
        rr_warm_hit_rate_pct,
        rr_assign_us: rr.assign_elapsed_us,
        rr_sim_io_ms: sim_io(rr.total_hits, rr.total_assignments),
        hrw_hit_rate_pct,
        hrw_warm_hit_rate_pct,
        hrw_assign_us: hrw.assign_elapsed_us,
        hrw_sim_io_ms: sim_io(hrw.total_hits, hrw.total_assignments),
    })
}

// =============================================================================
// 5. Storage Shuffle Hardening (SAILSHF1 CRC32 + MemoryPool, 32 MB)
// =============================================================================
struct ShuffleBenchEntry {
    raw_mb: f64,
    wire_mb: f64,
    write_ms: f64,
    read_ms: f64,
    write_mb_s: f64,
    read_mb_s: f64,
    crc32_ms: f64,
    crc32_overhead_pct: f64,
}

async fn run_bench_5_storage_shuffle() -> BenchResult<(ShuffleBenchEntry, ShuffleBenchEntry)> {
    // 32 MB of Arrow data: 64 batches x 16,384 rows x (Int64 + Int64 + Int64 + Int64 = 32 bytes/row)
    // = 32 MiB exact raw array bytes.
    const NUM_BATCHES: usize = 64;
    const ROWS_PER_BATCH: usize = 16_384;
    const MAX_FILE_SIZE: usize = 8 * 1024 * 1024; // 8 MiB per shuffle segment
    const MEMORY_LIMIT: usize = 64 * 1024 * 1024; // 64 MiB MemoryPool cap

    let schema = Arc::new(Schema::new(vec![
        Field::new("c0", DataType::Int64, false),
        Field::new("c1", DataType::Int64, false),
        Field::new("c2", DataType::Int64, false),
        Field::new("c3", DataType::Int64, false),
    ]));

    let mut batches = Vec::with_capacity(NUM_BATCHES);
    for b in 0..NUM_BATCHES {
        let base = (b * ROWS_PER_BATCH) as i64;
        let c0 = Int64Array::from_iter_values(base..(base + ROWS_PER_BATCH as i64));
        let c1 = Int64Array::from_iter_values((0..ROWS_PER_BATCH).map(|i| (i % 1024) as i64));
        let c2 = Int64Array::from_iter_values((0..ROWS_PER_BATCH).map(|i| (base + i as i64) * 3));
        let c3 = Int64Array::from_iter_values((0..ROWS_PER_BATCH).map(|i| ((i * 17) % 4096) as i64));
        batches.push(RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(c0), Arc::new(c1), Arc::new(c2), Arc::new(c3)],
        )?);
    }

    let run_mode = |use_zstd: bool| {
        let batches = &batches;
        async move {
            // 1 warmup + 3 timed iterations (take median).
            let mut write_samples = Vec::with_capacity(3);
            let mut read_samples = Vec::with_capacity(3);
            let mut crc_samples = Vec::with_capacity(3);
            let mut last_raw = 0usize;
            let mut last_wire = 0usize;

            for iter in 0..4 {
                let stats =
                    bench_storage_shuffle_roundtrip(batches, use_zstd, MAX_FILE_SIZE, MEMORY_LIMIT)
                        .await?;
                assert_eq!(stats.total_rows, NUM_BATCHES * ROWS_PER_BATCH);
                assert_eq!(
                    stats.final_pool_reserved, 0,
                    "MemoryPool reservation must return to 0 after commit"
                );
                last_raw = stats.raw_bytes;
                last_wire = stats.wire_bytes;
                if iter > 0 {
                    write_samples.push(stats.write_ms);
                    read_samples.push(stats.read_ms);
                    crc_samples.push(stats.crc32_hash_ms);
                }
            }

            let raw_mb = last_raw as f64 / (1024.0 * 1024.0);
            let wire_mb = last_wire as f64 / (1024.0 * 1024.0);
            let write_ms = median_ms(&mut write_samples);
            let read_ms = median_ms(&mut read_samples);
            let crc32_ms = median_ms(&mut crc_samples);
            // Total roundtrip includes 1x CRC compute on write + 1x CRC verify on read.
            let crc32_overhead_pct = ((2.0 * crc32_ms) / (write_ms + read_ms)) * 100.0;

            Ok::<_, Box<dyn std::error::Error>>(ShuffleBenchEntry {
                raw_mb,
                wire_mb,
                write_ms,
                read_ms,
                write_mb_s: raw_mb / (write_ms / 1_000.0),
                read_mb_s: raw_mb / (read_ms / 1_000.0),
                crc32_ms,
                crc32_overhead_pct,
            })
        }
    };

    let uncompressed = run_mode(false).await?;
    let zstd = run_mode(true).await?;
    Ok((uncompressed, zstd))
}

#[tokio::test]
#[ignore]
async fn bench_dev_optimizations_before_vs_after() -> BenchResult<()> {
    let b1 = run_bench_1_aqe_coalescing().await?;
    let b2 = run_bench_2_broadcast_join().await?;
    let b3 = run_bench_3_dynamic_filter_parquet().await?;
    let b4 = run_bench_4_cache_aware_assignment()?;
    let (b5_none, b5_zstd) = run_bench_5_storage_shuffle().await?;

    let s1 = b1.before_ms / b1.after_ms;
    let s2 = b2.before_ms / b2.after_ms;
    let s3 = b3.off_ms / b3.on_ms;
    let s4 = b4.rr_sim_io_ms / b4.hrw_sim_io_ms;

    println!();
    println!("============================================================================================");
    println!("  Sail `dev` Release Before-vs-After Performance Benchmark (cargo --release)");
    println!("============================================================================================");
    println!(
        "[1] AQE Partition Coalescing ({} rows, {} -> {} partitions; AQE decision: {} us)",
        b1.total_rows, b1.aqe_before_parts, b1.aqe_after_parts, b1.aqe_decision_us
    );
    println!(
        "    Before (200 uncoalesced parts): {:7.2} ms",
        b1.before_ms
    );
    println!(
        "    After  (  4 coalesced parts)  : {:7.2} ms  | Speedup: {:.2}x",
        b1.after_ms, s1
    );
    println!("--------------------------------------------------------------------------------------------");
    println!(
        "[2] Runtime Broadcast Join ({} joined rows; AQE Partitioned->CollectLeft: {}, {} us)",
        b2.joined_rows, b2.aqe_converted, b2.aqe_decision_us
    );
    println!(
        "    Before (Partitioned + 2x Hash Shuffle): {:7.2} ms ({:6.2} M rows/s)",
        b2.before_ms,
        (b2.joined_rows as f64 / 1e6) / (b2.before_ms / 1e3)
    );
    println!(
        "    After  (CollectLeft Broadcast)        : {:7.2} ms ({:6.2} M rows/s) | Speedup: {:.2}x",
        b2.after_ms,
        (b2.joined_rows as f64 / 1e6) / (b2.after_ms / 1e3),
        s2
    );
    println!("--------------------------------------------------------------------------------------------");
    println!(
        "[3] Dynamic Filter Pushdown on Disk Parquet ({} rows, {} row groups, {} matched)",
        b3.total_rows, b3.total_row_groups, b3.matched_rows
    );
    println!(
        "    Before (DF OFF): {:7.2} ms | rows scanned: {:>7} / {}",
        b3.off_ms, b3.off_rows_scanned, b3.total_rows
    );
    println!(
        "    After  (DF ON) : {:7.2} ms | rows scanned: {:>7} / {} (RGs pruned: {}/{}) | Speedup: {:.2}x",
        b3.on_ms, b3.on_rows_scanned, b3.total_rows, b3.on_rg_pruned, b3.total_row_groups, s3
    );
    println!("--------------------------------------------------------------------------------------------");
    println!("[4] Cache-Aware Rendezvous vs Round-Robin Task Assignment (4 workers, 64 parts x 10 waves)");
    println!(
        "    Before (Round-Robin): {:5.1}% overall ({:5.1}% warm) hit rate | assign: {:4} us | sim I/O: {:7.1} ms",
        b4.rr_hit_rate_pct, b4.rr_warm_hit_rate_pct, b4.rr_assign_us, b4.rr_sim_io_ms
    );
    println!(
        "    After  (Rendezvous) : {:5.1}% overall ({:5.1}% warm) hit rate | assign: {:4} us | sim I/O: {:7.1} ms | Speedup: {:.2}x",
        b4.hrw_hit_rate_pct, b4.hrw_warm_hit_rate_pct, b4.hrw_assign_us, b4.hrw_sim_io_ms, s4
    );
    println!("--------------------------------------------------------------------------------------------");
    println!("[5] Storage Shuffle Hardening (SAILSHF1 CRC32 + MemoryPool reservation, {:.1} MiB Arrow IPC)", b5_none.raw_mb);
    println!(
        "    Uncompressed (wire {:5.1} MiB): write {:6.2} ms ({:7.1} MB/s) | read {:6.2} ms ({:7.1} MB/s) | CRC32: {:4.2} ms/pass ({:.2}% overhead)",
        b5_none.wire_mb,
        b5_none.write_ms,
        b5_none.write_mb_s,
        b5_none.read_ms,
        b5_none.read_mb_s,
        b5_none.crc32_ms,
        b5_none.crc32_overhead_pct
    );
    println!(
        "    ZSTD         (wire {:5.1} MiB): write {:6.2} ms ({:7.1} MB/s) | read {:6.2} ms ({:7.1} MB/s) | CRC32: {:4.2} ms/pass ({:.2}% overhead)",
        b5_zstd.wire_mb,
        b5_zstd.write_ms,
        b5_zstd.write_mb_s,
        b5_zstd.read_ms,
        b5_zstd.read_mb_s,
        b5_zstd.crc32_ms,
        b5_zstd.crc32_overhead_pct
    );
    println!("============================================================================================");

    Ok(())
}
