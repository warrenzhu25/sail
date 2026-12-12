// SPDX-License-Identifier: Apache-2.0

//! Real multi-process (`local-process-cluster`) distributed E2E integration test and benchmark.
//!
//! Spawns real `sail worker` OS processes via [`ProcessWorkerManager`] with:
//! - Storage shuffle (`SAILSHF1` CRC32 + `MemoryPool` reservation)
//! - AQE partition coalescing + skew join + runtime partitioned-to-broadcast hash join
//! - Distributed dynamic filter pushdown across stages
//! - Cache-aware Rendezvous task assignment
//! - Speculative execution
//!
//! Run with:
//!   cargo +1.99.1 test -p sail-cli --test local_process_cluster_e2e -- --nocapture

#![expect(clippy::unwrap_used)]

use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::time::{Duration, Instant};

use datafusion::arrow::array::{
    Int32Array, Int64Array, LargeStringArray, RecordBatch, StringArray, StringViewArray,
};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::execution::SendableRecordBatchStream;
use datafusion::functions_aggregate::expr_fn::{count, max, sum};
use datafusion::logical_expr::JoinType;
use datafusion::parquet::arrow::ArrowWriter;
use datafusion::parquet::file::properties::WriterProperties;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::{ParquetReadOptions, SessionConfig, SessionContext, col, lit};
use futures::TryStreamExt;
use sail_common::actor::ActorSystem;
use sail_common::config::{
    AppConfig, ExecutionMode, FlightShuffleBackend, ShuffleBackend, ShuffleCompression,
    StorageShuffleBackend, SystemCatalogStore,
};
use sail_common::runtime::RuntimeHandle;
use sail_common_datafusion::session::job::JobRunner;
use sail_common_datafusion::session::repartition::RepartitionBufferConfig;
use sail_common_datafusion::session::shuffle::ShuffleWriteConfig;
use sail_execution::DriverId;
use sail_execution::driver::{
    DriverComponents, DriverGateway, DriverGatewayOptions, DriverHandle, DriverOptions,
    DriverRegistryAccessor,
};
use sail_execution::error::{ExecutionError, ExecutionResult};
use sail_execution::job_runner::ClusterJobRunner;
use sail_execution::worker_manager::{ProcessWorkerManager, ProcessWorkerManagerOptions};
use sail_telemetry::events::SystemEventReporter;
use sail_telemetry::telemetry::{global_system_event_reporter, init_telemetry};
use sail_telemetry::{ResourceKind, ResourceOptions};
use uuid::Uuid;

type TestResult<T> = Result<T, Box<dyn std::error::Error>>;

struct TempDirGuard(PathBuf);

impl TempDirGuard {
    fn new(prefix: &str) -> TestResult<Self> {
        let dir = std::env::temp_dir().join(format!("{prefix}-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&dir)?;
        Ok(Self(dir))
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[derive(Default)]
struct SingleDriverRegistry {
    driver: Mutex<Option<(DriverId, DriverHandle)>>,
}

impl SingleDriverRegistry {
    fn set(&self, driver_id: DriverId, handle: DriverHandle) {
        let mut guard = self.driver.lock().unwrap_or_else(PoisonError::into_inner);
        *guard = Some((driver_id, handle));
    }
}

#[tonic::async_trait]
impl DriverRegistryAccessor for SingleDriverRegistry {
    async fn get(&self, driver_id: DriverId) -> ExecutionResult<DriverHandle> {
        let guard = self.driver.lock().unwrap_or_else(PoisonError::into_inner);
        match guard.as_ref() {
            Some((id, handle)) if *id == driver_id => Ok(handle.clone()),
            _ => Err(ExecutionError::InvalidArgument(format!(
                "driver {driver_id} not found"
            ))),
        }
    }
}

/// Returns the OS PIDs of live `sail worker` child processes of this test process.
#[cfg(target_os = "linux")]
fn live_child_worker_pids() -> Vec<u32> {
    let my_pid = std::process::id();
    let mut pids = Vec::new();
    let Ok(entries) = std::fs::read_dir("/proc") else {
        return pids;
    };
    for entry in entries.flatten() {
        let Some(pid) = entry
            .file_name()
            .to_str()
            .and_then(|s| s.parse::<u32>().ok())
        else {
            continue;
        };
        if pid == my_pid {
            continue;
        }
        let Ok(stat) = std::fs::read_to_string(format!("/proc/{pid}/stat")) else {
            continue;
        };
        // Format: "<pid> (<comm>) <state> <ppid> ..."
        let Some(after_comm) = stat.rsplit_once(") ").map(|(_, rest)| rest) else {
            continue;
        };
        let mut fields = after_comm.split_whitespace();
        let state = fields.next().unwrap_or("");
        let ppid = fields.next().and_then(|s| s.parse::<u32>().ok());
        if state == "Z" || ppid != Some(my_pid) {
            continue;
        }
        let Ok(cmdline) = std::fs::read(format!("/proc/{pid}/cmdline")) else {
            continue;
        };
        let args: Vec<&str> = cmdline
            .split(|&b| b == 0)
            .filter_map(|s| std::str::from_utf8(s).ok())
            .filter(|s| !s.is_empty())
            .collect();
        if args.contains(&"worker") {
            pids.push(pid);
        }
    }
    pids.sort();
    pids
}

fn event_reporter(config: &AppConfig) -> TestResult<SystemEventReporter> {
    static INITIALIZED: OnceLock<Result<(), String>> = OnceLock::new();
    INITIALIZED
        .get_or_init(|| {
            init_telemetry(
                &config.telemetry,
                &config.catalog.system,
                ResourceOptions {
                    kind: ResourceKind::Server,
                },
            )
            .map_err(|e| e.to_string())
        })
        .clone()?;
    global_system_event_reporter()
        .ok_or_else(|| "global system event reporter not initialized".into())
}

/// Generates a star-schema Parquet dataset on disk:
/// - `fact/` (4 files x 10 row groups x 10,000 rows = 400,000 rows, 40 row groups total).
///   Each row group `rg` in `0..40` has `dim_key` strictly in `[rg * 100, (rg + 1) * 100)`,
///   so Parquet min/max statistics allow dynamic filter pushdown to prune 39/40 row groups.
/// - `dim/` (2 files x 2,000 rows = 4,000 rows, `dim_key` in `0..4000`).
///   Only `dim_key` in `200..300` (100 rows, matching row group 2) has `category = 7`.
struct StarSchemaDataset {
    _root: TempDirGuard,
    fact_dir: PathBuf,
    dim_dir: PathBuf,
    expected_region_totals: Vec<(i32, i64, i64)>,
    expected_join_rows: i64,
    expected_join_weighted_total: i64,
}

fn write_star_schema_dataset() -> TestResult<StarSchemaDataset> {
    const NUM_FACT_FILES: usize = 4;
    const ROW_GROUPS_PER_FILE: usize = 10;
    const ROWS_PER_RG: usize = 10_000;
    const NUM_REGIONS: i32 = 8;
    const TARGET_RG: usize = 2; // dim_key in [200, 300)
    const TARGET_CATEGORY: i32 = 7;

    let root = TempDirGuard::new("sail-local-process-cluster-data")?;
    let fact_dir = root.path().join("fact");
    let dim_dir = root.path().join("dim");
    std::fs::create_dir_all(&fact_dir)?;
    std::fs::create_dir_all(&dim_dir)?;

    let fact_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("dim_key", DataType::Int32, false),
        Field::new("region", DataType::Int32, false),
        Field::new("amount", DataType::Int64, false),
    ]));

    let mut region_counts = vec![0i64; NUM_REGIONS as usize];
    let mut region_sums = vec![0i64; NUM_REGIONS as usize];
    let mut expected_join_rows = 0i64;
    let mut expected_join_weighted_total = 0i64;

    let props = WriterProperties::builder()
        .set_max_row_group_row_count(Some(ROWS_PER_RG))
        .build();

    let mut global_id = 0i32;
    for file_idx in 0..NUM_FACT_FILES {
        let path = fact_dir.join(format!("part-{file_idx:02}.parquet"));
        let file = File::create(&path)?;
        let mut writer = ArrowWriter::try_new(file, Arc::clone(&fact_schema), Some(props.clone()))?;

        for rg_in_file in 0..ROW_GROUPS_PER_FILE {
            let rg = file_idx * ROW_GROUPS_PER_FILE + rg_in_file;
            let key_base = (rg * 100) as i32;

            let mut ids = Vec::with_capacity(ROWS_PER_RG);
            let mut dim_keys = Vec::with_capacity(ROWS_PER_RG);
            let mut regions = Vec::with_capacity(ROWS_PER_RG);
            let mut amounts = Vec::with_capacity(ROWS_PER_RG);

            for i in 0..ROWS_PER_RG {
                let id = global_id;
                global_id += 1;
                let dim_key = key_base + (i % 100) as i32;
                let region = id % NUM_REGIONS;
                let amount = ((id % 50) + 1) as i64;

                ids.push(id);
                dim_keys.push(dim_key);
                regions.push(region);
                amounts.push(amount);

                region_counts[region as usize] += 1;
                region_sums[region as usize] += amount;

                if rg == TARGET_RG {
                    let weight = ((dim_key % 7) + 1) as i64;
                    expected_join_rows += 1;
                    expected_join_weighted_total += amount * weight;
                }
            }

            let batch = RecordBatch::try_new(
                Arc::clone(&fact_schema),
                vec![
                    Arc::new(Int32Array::from(ids)),
                    Arc::new(Int32Array::from(dim_keys)),
                    Arc::new(Int32Array::from(regions)),
                    Arc::new(Int64Array::from(amounts)),
                ],
            )?;
            writer.write(&batch)?;
            writer.flush()?;
        }
        writer.close()?;
    }

    let dim_schema = Arc::new(Schema::new(vec![
        Field::new("dim_key", DataType::Int32, false),
        Field::new("category", DataType::Int32, false),
        Field::new("weight", DataType::Int64, false),
    ]));

    let total_dim_keys = (NUM_FACT_FILES * ROW_GROUPS_PER_FILE * 100) as i32; // 4,000
    let target_lo = (TARGET_RG * 100) as i32;
    let target_hi = ((TARGET_RG + 1) * 100) as i32;

    for file_idx in 0..2 {
        let path = dim_dir.join(format!("part-{file_idx:02}.parquet"));
        let file = File::create(&path)?;
        let mut writer = ArrowWriter::try_new(file, Arc::clone(&dim_schema), None)?;

        let start = file_idx * (total_dim_keys / 2);
        let end = start + (total_dim_keys / 2);
        let keys: Vec<i32> = (start..end).collect();
        let categories: Vec<i32> = keys
            .iter()
            .map(|&k| {
                if (target_lo..target_hi).contains(&k) {
                    TARGET_CATEGORY
                } else {
                    k % 6 // 0..=5, never equals TARGET_CATEGORY (7)
                }
            })
            .collect();
        let weights: Vec<i64> = keys.iter().map(|&k| ((k % 7) + 1) as i64).collect();

        let batch = RecordBatch::try_new(
            Arc::clone(&dim_schema),
            vec![
                Arc::new(Int32Array::from(keys)),
                Arc::new(Int32Array::from(categories)),
                Arc::new(Int64Array::from(weights)),
            ],
        )?;
        writer.write(&batch)?;
        writer.close()?;
    }

    let expected_region_totals = (0..NUM_REGIONS)
        .map(|r| (r, region_counts[r as usize], region_sums[r as usize]))
        .collect();

    Ok(StarSchemaDataset {
        _root: root,
        fact_dir,
        dim_dir,
        expected_region_totals,
        expected_join_rows,
        expected_join_weighted_total,
    })
}

fn build_cluster_config(
    shuffle_dir: Option<&Path>,
    optimized: bool,
) -> TestResult<AppConfig> {
    let mut config = AppConfig::load()?;
    config.mode = ExecutionMode::LocalProcessCluster;
    config.cluster.driver_listen_host = "127.0.0.1".to_string();
    config.cluster.driver_listen_port = 0;
    config.cluster.driver_external_host = "127.0.0.1".to_string();
    config.cluster.driver_external_port = 0;
    config.cluster.worker_initial_count = 2;
    config.cluster.worker_max_count = 2;
    config.cluster.worker_task_slots = 16;
    config.cluster.worker_launch_timeout_secs = 30;
    config.cluster.task_launch_timeout_secs = 30;
    config.cluster.task_stream_creation_timeout_secs = 15;
    config.cluster.task_max_attempts = 2;
    config.cluster.shuffle_backend = match shuffle_dir {
        Some(dir) => ShuffleBackend::Storage(StorageShuffleBackend {
            path: Some(format!("file://{}", dir.display())),
            max_file_size: 4 * 1024 * 1024,
            compression: ShuffleCompression::Lz4,
        }),
        None => ShuffleBackend::Flight(FlightShuffleBackend {
            compression: ShuffleCompression::None,
            connection_count: std::num::NonZeroUsize::new(1).unwrap(),
            initial_stream_window_size: None,
            initial_connection_window_size: None,
        }),
    };
    config.catalog.system.store = SystemCatalogStore::Memory;
    config.telemetry.disable();

    if optimized {
        config.cluster.adaptive_coalesce_enabled = true;
        config.cluster.adaptive_coalesce_target_partition_bytes = 2 * 1024 * 1024;
        config.cluster.adaptive_coalesce_min_partitions = 4;
        config.cluster.adaptive_skew_join_enabled = true;
        config.cluster.adaptive_broadcast_join_threshold_bytes = 10 * 1024 * 1024;
        config.optimizer.enable_distributed_dynamic_filter_pushdown = true;
        config.cluster.speculation_enabled = true;
        config.cluster.speculation_quantile = 0.75;
        config.cluster.speculation_multiplier = 1.5;
        config.cluster.speculation_min_threshold_ms = 200;
    } else {
        config.cluster.adaptive_coalesce_enabled = false;
        config.cluster.adaptive_skew_join_enabled = false;
        config.cluster.adaptive_broadcast_join_threshold_bytes = 0;
        config.optimizer.enable_distributed_dynamic_filter_pushdown = false;
        config.cluster.speculation_enabled = false;
    }

    Ok(config)
}

fn build_driver_session(
    config: &AppConfig,
    target_partitions: usize,
    force_partitioned_join: bool,
) -> SessionContext {
    let mut session_config = SessionConfig::new()
        .with_target_partitions(target_partitions)
        .with_extension(Arc::new(RepartitionBufferConfig::new(
            config.cluster.task_stream_buffer,
        )))
        .with_extension(Arc::new(ShuffleWriteConfig::new(
            config.cluster.shuffle_write_buffer_size,
        )));

    let opts = session_config.options_mut();
    opts.execution.parquet.pruning = true;
    opts.execution.parquet.pushdown_filters = true;
    opts.optimizer.enable_dynamic_filter_pushdown = true;
    opts.optimizer.enable_join_dynamic_filter_pushdown =
        config.optimizer.enable_distributed_dynamic_filter_pushdown;
    if force_partitioned_join {
        // Force DataFusion's static planner to choose Partitioned HashJoinExec so that
        // runtime distributed dynamic filter pushdown and AQE partitioned-to-broadcast
        // join conversion are exercised across real stage boundaries.
        opts.optimizer.hash_join_single_partition_threshold = 0;
        opts.optimizer.hash_join_single_partition_threshold_rows = 0;
    }

    SessionContext::new_with_config(session_config)
}

async fn execute_plan(
    runner: &ClusterJobRunner,
    session: &SessionContext,
    plan: Arc<dyn ExecutionPlan>,
) -> TestResult<Vec<RecordBatch>> {
    let stream: SendableRecordBatchStream = runner.execute(session, plan).await?;
    let batches: Vec<RecordBatch> = stream.try_collect().await?;
    Ok(batches)
}

async fn build_warmup_plan(
    session: &SessionContext,
    dataset: &StarSchemaDataset,
) -> TestResult<Arc<dyn ExecutionPlan>> {
    let df = session
        .read_parquet(
            dataset.dim_dir.to_string_lossy().as_ref(),
            ParquetReadOptions::default(),
        )
        .await?
        .aggregate(vec![], vec![count(col("dim_key")).alias("cnt")])?;
    Ok(df.create_physical_plan().await?)
}

async fn build_agg_plan(
    session: &SessionContext,
    dataset: &StarSchemaDataset,
) -> TestResult<Arc<dyn ExecutionPlan>> {
    // Two-level aggregation so the intermediate shuffled stage (32 partitions)
    // has a downstream Shuffle consumer and is eligible for AQE partition coalescing.
    let df = session
        .read_parquet(
            dataset.fact_dir.to_string_lossy().as_ref(),
            ParquetReadOptions::default(),
        )
        .await?
        .aggregate(
            vec![col("region"), col("dim_key")],
            vec![
                count(col("id")).alias("sub_cnt"),
                sum(col("amount")).alias("sub_amount"),
            ],
        )?
        .aggregate(
            vec![col("region")],
            vec![
                sum(col("sub_cnt")).alias("cnt"),
                sum(col("sub_amount")).alias("total_amount"),
            ],
        )?;
    Ok(df.create_physical_plan().await?)
}

async fn build_join_plan(
    session: &SessionContext,
    dataset: &StarSchemaDataset,
) -> TestResult<Arc<dyn ExecutionPlan>> {
    let fact = session
        .read_parquet(
            dataset.fact_dir.to_string_lossy().as_ref(),
            ParquetReadOptions::default(),
        )
        .await?;
    let dim = session
        .read_parquet(
            dataset.dim_dir.to_string_lossy().as_ref(),
            ParquetReadOptions::default(),
        )
        .await?
        .filter(col("category").eq(lit(7i32)))?
        .with_column_renamed("dim_key", "d_dim_key")?;
    let df = fact
        .join(dim, JoinType::Inner, &["dim_key"], &["d_dim_key"], None)?
        .aggregate(
            vec![col("category")],
            vec![
                count(col("id")).alias("cnt"),
                sum(col("amount") * col("weight")).alias("weighted_total"),
            ],
        )?;
    Ok(df.create_physical_plan().await?)
}

fn extract_region_totals(batches: &[RecordBatch]) -> Vec<(i32, i64, i64)> {
    let mut rows = Vec::new();
    for batch in batches {
        let region = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        let cnt = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let total = batch
            .column(2)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        for i in 0..batch.num_rows() {
            rows.push((region.value(i), cnt.value(i), total.value(i)));
        }
    }
    rows.sort_by_key(|&(r, _, _)| r);
    rows
}

fn extract_join_summary(batches: &[RecordBatch]) -> (i32, i64, i64) {
    let mut rows = Vec::new();
    for batch in batches {
        let category = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        let cnt = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let weighted = batch
            .column(2)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        for i in 0..batch.num_rows() {
            rows.push((category.value(i), cnt.value(i), weighted.value(i)));
        }
    }
    assert_eq!(rows.len(), 1, "expected 1 summary row, got {rows:?}");
    rows[0]
}

fn median_ms(samples: &mut [f64]) -> f64 {
    samples.sort_by(|a, b| a.total_cmp(b));
    let n = samples.len();
    if n % 2 == 1 {
        samples[n / 2]
    } else {
        (samples[n / 2 - 1] + samples[n / 2]) / 2.0
    }
}

struct SuiteMetrics {
    worker_pids: Vec<u32>,
    agg_ms: f64,
    join_cold_ms: f64,
    join_warm_ms: f64,
}

async fn run_storage_cluster_suite(
    label: &str,
    optimized: bool,
    dataset: &StarSchemaDataset,
) -> TestResult<SuiteMetrics> {
    let shuffle_dir = TempDirGuard::new(&format!("sail-shuffle-{label}"))?;
    let config = build_cluster_config(Some(shuffle_dir.path()), optimized)?;
    let runtime = RuntimeHandle::current();

    let sail_bin = PathBuf::from(env!("CARGO_BIN_EXE_sail"));
    assert!(
        sail_bin.exists(),
        "sail binary not found at {}",
        sail_bin.display()
    );

    let process_manager = ProcessWorkerManager::new(ProcessWorkerManagerOptions {
        program: sail_bin,
        program_args: vec![],
        stop_grace_period: Duration::from_secs(5),
    });

    let mut gateway =
        DriverGateway::try_new(DriverGatewayOptions::new(&config, runtime.clone())).await?;
    let registry = Arc::new(SingleDriverRegistry::default());
    let driver_id = DriverId::from(1);
    let options = DriverOptions::try_new(
        &config,
        runtime,
        format!("local-process-e2e-{label}"),
        driver_id,
        gateway.port(),
    )?;
    let components = DriverComponents {
        worker_manager: Box::new(process_manager),
        event_reporter: event_reporter(&config)?,
    };

    let mut system = ActorSystem::new();
    let runner = ClusterJobRunner::new(&mut system, options, components);
    registry.set(driver_id, runner.driver());
    gateway.start(registry);
    runner.driver().activate().await?;

    // 1. Warmup query to ensure both `sail worker` OS processes are launched & registered.
    let warmup_session = build_driver_session(&config, 4, true);
    let warmup_plan = build_warmup_plan(&warmup_session, dataset).await?;
    let warmup = execute_plan(&runner, &warmup_session, warmup_plan).await?;
    let warmup_cnt: i64 = warmup
        .iter()
        .map(|b| {
            b.column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0)
        })
        .sum();
    assert_eq!(warmup_cnt, 4_000, "{label}: warmup dim count mismatch");

    #[cfg(target_os = "linux")]
    let worker_pids = {
        let pids = live_child_worker_pids();
        assert_eq!(
            pids.len(),
            2,
            "{label}: expected 2 distinct live `sail worker` OS processes, got {pids:?}"
        );
        pids
    };
    #[cfg(not(target_os = "linux"))]
    let worker_pids: Vec<u32> = Vec::new();

    // 2. Query 1: Multi-partition aggregation (32 partitions -> AQE coalesced to 4,
    //    exercising Storage shuffle SAILSHF1 CRC32 + MemoryPool + AQE coalesce).
    let agg_session = build_driver_session(&config, 32, true);
    let mut agg_samples = Vec::with_capacity(3);
    for _ in 0..3 {
        let agg_plan = build_agg_plan(&agg_session, dataset).await?;
        let t0 = Instant::now();
        let agg_batches = execute_plan(&runner, &agg_session, agg_plan).await?;
        agg_samples.push(t0.elapsed().as_secs_f64() * 1000.0);
        let region_totals = extract_region_totals(&agg_batches);
        assert_eq!(
            region_totals, dataset.expected_region_totals,
            "{label}: aggregation results mismatch"
        );
    }
    let agg_ms = median_ms(&mut agg_samples);

    // 3. Query 2: Star-schema selective join over multi-row-group Parquet files
    //    (Runtime AQE partitioned-to-broadcast join conversion + probe coalescing +
    //    cache-aware Rendezvous assignment + speculation enabled).
    let join_session = build_driver_session(&config, 8, true);
    let join_plan = build_join_plan(&join_session, dataset).await?;
    let t1 = Instant::now();
    let join_batches = execute_plan(&runner, &join_session, join_plan).await?;
    let join_cold_ms = t1.elapsed().as_secs_f64() * 1000.0;
    let (cat, cnt, weighted) = extract_join_summary(&join_batches);
    assert_eq!(cat, 7, "{label}: join category mismatch");
    assert_eq!(
        cnt, dataset.expected_join_rows,
        "{label}: join row count mismatch"
    );
    assert_eq!(
        weighted, dataset.expected_join_weighted_total,
        "{label}: join weighted total mismatch"
    );

    // 4. Query 3: Repeated query on the same Parquet files (verifying consistent results & warm cache).
    let mut warm_samples = Vec::with_capacity(3);
    for _ in 0..3 {
        let join_plan_repeat = build_join_plan(&join_session, dataset).await?;
        let t2 = Instant::now();
        let repeat_batches = execute_plan(&runner, &join_session, join_plan_repeat).await?;
        warm_samples.push(t2.elapsed().as_secs_f64() * 1000.0);
        let (cat2, cnt2, weighted2) = extract_join_summary(&repeat_batches);
        assert_eq!((cat2, cnt2, weighted2), (cat, cnt, weighted));
    }
    let join_warm_ms = median_ms(&mut warm_samples);

    runner.stop().await;
    gateway.stop().await;

    #[cfg(target_os = "linux")]
    {
        for _ in 0..50 {
            if live_child_worker_pids().is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(
            live_child_worker_pids().is_empty(),
            "{label}: worker processes should be stopped after cluster shutdown"
        );
    }

    Ok(SuiteMetrics {
        worker_pids,
        agg_ms,
        join_cold_ms,
        join_warm_ms,
    })
}

async fn run_flight_dynamic_filter_suite(
    label: &str,
    enable_distributed_df: bool,
    min_scan_bytes: Option<u64>,
    dataset: &StarSchemaDataset,
) -> TestResult<(Vec<u32>, f64)> {
    let mut config = build_cluster_config(None, enable_distributed_df)?;
    match min_scan_bytes {
        Some(bytes) => {
            config.optimizer.distributed_dynamic_filter_min_scan_bytes = bytes;
        }
        None => {
            assert_eq!(
                config.optimizer.distributed_dynamic_filter_min_scan_bytes,
                64 * 1024 * 1024,
                "default distributed_dynamic_filter_min_scan_bytes should be 64 MiB"
            );
        }
    }
    let runtime = RuntimeHandle::current();
    let sail_bin = PathBuf::from(env!("CARGO_BIN_EXE_sail"));
    let process_manager = ProcessWorkerManager::new(ProcessWorkerManagerOptions {
        program: sail_bin,
        program_args: vec![],
        stop_grace_period: Duration::from_secs(5),
    });

    let mut gateway =
        DriverGateway::try_new(DriverGatewayOptions::new(&config, runtime.clone())).await?;
    let registry = Arc::new(SingleDriverRegistry::default());
    let driver_id = DriverId::from(1);
    let options = DriverOptions::try_new(
        &config,
        runtime,
        format!("local-process-df-{label}"),
        driver_id,
        gateway.port(),
    )?;
    let components = DriverComponents {
        worker_manager: Box::new(process_manager),
        event_reporter: event_reporter(&config)?,
    };

    let mut system = ActorSystem::new();
    let runner = ClusterJobRunner::new(&mut system, options, components);
    registry.set(driver_id, runner.driver());
    gateway.start(registry);
    runner.driver().activate().await?;

    let warmup_session = build_driver_session(&config, 4, true);
    let warmup_plan = build_warmup_plan(&warmup_session, dataset).await?;
    let _ = execute_plan(&runner, &warmup_session, warmup_plan).await?;

    #[cfg(target_os = "linux")]
    let worker_pids = {
        let pids = live_child_worker_pids();
        assert_eq!(pids.len(), 2, "{label}: expected 2 live worker processes");
        pids
    };
    #[cfg(not(target_os = "linux"))]
    let worker_pids: Vec<u32> = Vec::new();

    // Pipelined Flight shuffle with Partitioned HashJoinExec: dim hash-build reports dynamic
    // filter updates to DriverActor, which pushes them across processes to fact Parquet scans.
    let join_session = build_driver_session(&config, 4, true);
    let mut samples = Vec::with_capacity(3);
    for _ in 0..3 {
        let join_plan = build_join_plan(&join_session, dataset).await?;
        let t0 = Instant::now();
        let batches = execute_plan(&runner, &join_session, join_plan).await?;
        samples.push(t0.elapsed().as_secs_f64() * 1000.0);
        let (cat, cnt, weighted) = extract_join_summary(&batches);
        assert_eq!(cat, 7);
        assert_eq!(cnt, dataset.expected_join_rows);
        assert_eq!(weighted, dataset.expected_join_weighted_total);
    }

    runner.stop().await;
    gateway.stop().await;

    #[cfg(target_os = "linux")]
    {
        for _ in 0..50 {
            if live_child_worker_pids().is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(live_child_worker_pids().is_empty());
    }

    Ok((worker_pids, median_ms(&mut samples)))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_local_process_cluster_e2e_and_benchmark() -> TestResult<()> {
    let dataset = write_star_schema_dataset()?;

    let baseline = tokio::time::timeout(
        Duration::from_secs(120),
        run_storage_cluster_suite("baseline", false, &dataset),
    )
    .await??;

    let optimized = tokio::time::timeout(
        Duration::from_secs(120),
        run_storage_cluster_suite("optimized", true, &dataset),
    )
    .await??;

    let (flight_off_pids, flight_df_off_ms) = tokio::time::timeout(
        Duration::from_secs(120),
        run_flight_dynamic_filter_suite("df-off", false, None, &dataset),
    )
    .await??;

    // Small dataset (~2 MiB) is below the default 64 MiB scan-size gate, so distributed
    // dynamic filter RPC routing is skipped automatically with zero cross-process overhead.
    let (flight_on_pids, flight_df_on_ms) = tokio::time::timeout(
        Duration::from_secs(120),
        run_flight_dynamic_filter_suite("df-on-gated", true, None, &dataset),
    )
    .await??;

    let agg_speedup = baseline.agg_ms / optimized.agg_ms.max(0.001);
    let join_cold_speedup = baseline.join_cold_ms / optimized.join_cold_ms.max(0.001);
    let join_warm_speedup = baseline.join_warm_ms / optimized.join_warm_ms.max(0.001);
    let flight_df_speedup = flight_df_off_ms / flight_df_on_ms.max(0.001);

    println!();
    println!("================================================================================");
    println!("Sail Multi-Process Cluster (local-process-cluster) E2E & Benchmark");
    println!(
        "  Storage Shuffle (LZ4 + SAILSHF1 CRC32): 2 real `sail worker` OS processes x 16 slots"
    );
    println!("    Baseline  worker PIDs : {:?}", baseline.worker_pids);
    println!("    Optimized worker PIDs : {:?}", optimized.worker_pids);
    println!(
        "  Flight Pipelined Shuffle (Dynamic Filter): 2 real `sail worker` OS processes x 16 slots"
    );
    println!("    DF-OFF    worker PIDs : {:?}", flight_off_pids);
    println!("    DF-ON     worker PIDs : {:?}", flight_on_pids);
    println!("--------------------------------------------------------------------------------");
    println!(
        "{:<44} | {:>10} | {:>10} | {:>8}",
        "Query", "Baseline", "Optimized", "Speedup"
    );
    println!("--------------------------------------------------------------------------------");
    println!(
        "{:<44} | {:>8.1} ms | {:>8.1} ms | {:>7.2}x",
        "1. Storage Agg (32 parts -> AQE coalesced)",
        baseline.agg_ms,
        optimized.agg_ms,
        agg_speedup
    );
    println!(
        "{:<44} | {:>8.1} ms | {:>8.1} ms | {:>7.2}x",
        "2. Storage Selective Join (cold, AQE Bcast)",
        baseline.join_cold_ms,
        optimized.join_cold_ms,
        join_cold_speedup
    );
    println!(
        "{:<44} | {:>8.1} ms | {:>8.1} ms | {:>7.2}x",
        "3. Storage Selective Join (warm, repeated)",
        baseline.join_warm_ms,
        optimized.join_warm_ms,
        join_warm_speedup
    );
    println!(
        "{:<44} | {:>8.1} ms | {:>8.1} ms | {:>7.2}x",
        "4. Flight Small Join (DF-ON gated @ 64 MiB)",
        flight_df_off_ms,
        flight_df_on_ms,
        flight_df_speedup
    );
    println!("================================================================================");
    println!();

    Ok(())
}

/// Large star-schema Parquet dataset (3.2M rows across 64 files / 128 row groups with wide string
/// payloads) used to benchmark real multi-process net speedup from distributed dynamic filter
/// pushdown.
struct LargeStarSchemaDataset {
    _root: TempDirGuard,
    fact_dir: PathBuf,
    dim_dir: PathBuf,
    fact_total_bytes: u64,
    total_files: usize,
    total_row_groups: usize,
    total_rows: usize,
    expected_join_rows: i64,
    expected_join_weighted_total: i64,
    expected_max_payload: String,
}

fn write_large_star_schema_dataset() -> TestResult<LargeStarSchemaDataset> {
    const NUM_FACT_FILES: usize = 64; // 8 files per partition across 8 partitions
    const ROW_GROUPS_PER_FILE: usize = 2; // 128 row groups total
    const ROWS_PER_RG: usize = 25_000; // 3,200,000 rows total
    const TARGET_RG: usize = 17; // dim_key in [1700, 1800) -> 127/128 (99.2%) RGs prunable
    const TARGET_CATEGORY: i32 = 7;

    let root = TempDirGuard::new("sail-local-process-large-df-data")?;
    let fact_dir = root.path().join("fact");
    let dim_dir = root.path().join("dim");
    std::fs::create_dir_all(&fact_dir)?;
    std::fs::create_dir_all(&dim_dir)?;

    let fact_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("dim_key", DataType::Int32, false),
        Field::new("amount", DataType::Int64, false),
        Field::new("payload", DataType::Utf8, false),
    ]));

    let props = WriterProperties::builder()
        .set_max_row_group_row_count(Some(ROWS_PER_RG))
        .build();

    let mut expected_join_rows = 0i64;
    let mut expected_join_weighted_total = 0i64;
    let mut expected_max_payload = String::new();
    let mut fact_total_bytes = 0u64;
    let mut global_id = 0i32;

    for file_idx in 0..NUM_FACT_FILES {
        let path = fact_dir.join(format!("part-{file_idx:02}.parquet"));
        let file = File::create(&path)?;
        let mut writer = ArrowWriter::try_new(file, Arc::clone(&fact_schema), Some(props.clone()))?;

        for rg_in_file in 0..ROW_GROUPS_PER_FILE {
            let rg = file_idx * ROW_GROUPS_PER_FILE + rg_in_file;
            let key_base = (rg * 100) as i32;

            let mut ids = Vec::with_capacity(ROWS_PER_RG);
            let mut dim_keys = Vec::with_capacity(ROWS_PER_RG);
            let mut amounts = Vec::with_capacity(ROWS_PER_RG);
            let mut payloads = Vec::with_capacity(ROWS_PER_RG);

            for i in 0..ROWS_PER_RG {
                let id = global_id;
                global_id += 1;
                let dim_key = key_base + (i % 100) as i32;
                let amount = ((id % 50) + 1) as i64;
                let mix = (id as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15);
                let payload = format!(
                    "ev-{rg:03}-{i:05}-{mix:016x}-padding-analytics-record-v1"
                );

                ids.push(id);
                dim_keys.push(dim_key);
                amounts.push(amount);

                if rg == TARGET_RG {
                    let weight = ((dim_key % 7) + 1) as i64;
                    expected_join_rows += 1;
                    expected_join_weighted_total += amount * weight;
                    if payload > expected_max_payload {
                        expected_max_payload = payload.clone();
                    }
                }
                payloads.push(payload);
            }

            let batch = RecordBatch::try_new(
                Arc::clone(&fact_schema),
                vec![
                    Arc::new(Int32Array::from(ids)),
                    Arc::new(Int32Array::from(dim_keys)),
                    Arc::new(Int64Array::from(amounts)),
                    Arc::new(StringArray::from(payloads)),
                ],
            )?;
            writer.write(&batch)?;
            writer.flush()?;
        }
        writer.close()?;
        fact_total_bytes += std::fs::metadata(&path)?.len();
    }

    let dim_schema = Arc::new(Schema::new(vec![
        Field::new("dim_key", DataType::Int32, false),
        Field::new("category", DataType::Int32, false),
        Field::new("weight", DataType::Int64, false),
    ]));

    let total_dim_keys = (NUM_FACT_FILES * ROW_GROUPS_PER_FILE * 100) as i32;
    let target_lo = (TARGET_RG * 100) as i32;
    let target_hi = ((TARGET_RG + 1) * 100) as i32;

    for file_idx in 0..2 {
        let path = dim_dir.join(format!("part-{file_idx:02}.parquet"));
        let file = File::create(&path)?;
        let mut writer = ArrowWriter::try_new(file, Arc::clone(&dim_schema), None)?;

        let start = file_idx * (total_dim_keys / 2);
        let end = start + (total_dim_keys / 2);
        let keys: Vec<i32> = (start..end).collect();
        let categories: Vec<i32> = keys
            .iter()
            .map(|&k| {
                if (target_lo..target_hi).contains(&k) {
                    TARGET_CATEGORY
                } else {
                    k % 6
                }
            })
            .collect();
        let weights: Vec<i64> = keys.iter().map(|&k| ((k % 7) + 1) as i64).collect();

        let batch = RecordBatch::try_new(
            Arc::clone(&dim_schema),
            vec![
                Arc::new(Int32Array::from(keys)),
                Arc::new(Int32Array::from(categories)),
                Arc::new(Int64Array::from(weights)),
            ],
        )?;
        writer.write(&batch)?;
        writer.close()?;
    }

    Ok(LargeStarSchemaDataset {
        _root: root,
        fact_dir,
        dim_dir,
        fact_total_bytes,
        total_files: NUM_FACT_FILES,
        total_row_groups: NUM_FACT_FILES * ROW_GROUPS_PER_FILE,
        total_rows: NUM_FACT_FILES * ROW_GROUPS_PER_FILE * ROWS_PER_RG,
        expected_join_rows,
        expected_join_weighted_total,
        expected_max_payload,
    })
}

async fn build_large_join_plan(
    session: &SessionContext,
    dataset: &LargeStarSchemaDataset,
) -> TestResult<Arc<dyn ExecutionPlan>> {
    let fact = session
        .read_parquet(
            dataset.fact_dir.to_string_lossy().as_ref(),
            ParquetReadOptions::default(),
        )
        .await?;
    let dim = session
        .read_parquet(
            dataset.dim_dir.to_string_lossy().as_ref(),
            ParquetReadOptions::default(),
        )
        .await?
        .filter(col("category").eq(lit(7i32)))?
        .with_column_renamed("dim_key", "d_dim_key")?;
    let df = fact
        .join(dim, JoinType::Inner, &["dim_key"], &["d_dim_key"], None)?
        .aggregate(
            vec![col("category")],
            vec![
                count(col("id")).alias("cnt"),
                sum(col("amount") * col("weight")).alias("weighted_total"),
                max(col("payload")).alias("max_payload"),
            ],
        )?;
    Ok(df.create_physical_plan().await?)
}

fn extract_large_join_summary(batches: &[RecordBatch]) -> TestResult<(i32, i64, i64, String)> {
    let mut rows = Vec::new();
    for batch in batches {
        let category = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        let cnt = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let weighted = batch
            .column(2)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let payload_col = batch.column(3);
        for i in 0..batch.num_rows() {
            let payload_val = if let Some(arr) = payload_col.as_any().downcast_ref::<StringArray>()
            {
                arr.value(i).to_string()
            } else if let Some(arr) = payload_col.as_any().downcast_ref::<StringViewArray>() {
                arr.value(i).to_string()
            } else if let Some(arr) = payload_col.as_any().downcast_ref::<LargeStringArray>() {
                arr.value(i).to_string()
            } else {
                return Err(format!(
                    "unexpected payload column type: {:?}",
                    payload_col.data_type()
                )
                .into());
            };
            rows.push((
                category.value(i),
                cnt.value(i),
                weighted.value(i),
                payload_val,
            ));
        }
    }
    assert_eq!(rows.len(), 1, "expected 1 summary row, got {rows:?}");
    Ok(rows.pop().unwrap())
}

async fn run_large_flight_dynamic_filter_suite(
    label: &str,
    enable_distributed_df: bool,
    min_scan_bytes: u64,
    dataset: &LargeStarSchemaDataset,
) -> TestResult<(Vec<u32>, f64)> {
    let mut config = build_cluster_config(None, enable_distributed_df)?;
    config.optimizer.distributed_dynamic_filter_min_scan_bytes = min_scan_bytes;
    let runtime = RuntimeHandle::current();
    let sail_bin = PathBuf::from(env!("CARGO_BIN_EXE_sail"));
    let process_manager = ProcessWorkerManager::new(ProcessWorkerManagerOptions {
        program: sail_bin,
        program_args: vec![],
        stop_grace_period: Duration::from_secs(5),
    });

    let mut gateway =
        DriverGateway::try_new(DriverGatewayOptions::new(&config, runtime.clone())).await?;
    let registry = Arc::new(SingleDriverRegistry::default());
    let driver_id = DriverId::from(1);
    let options = DriverOptions::try_new(
        &config,
        runtime,
        format!("local-process-large-df-{label}"),
        driver_id,
        gateway.port(),
    )?;
    let components = DriverComponents {
        worker_manager: Box::new(process_manager),
        event_reporter: event_reporter(&config)?,
    };

    let mut system = ActorSystem::new();
    let runner = ClusterJobRunner::new(&mut system, options, components);
    registry.set(driver_id, runner.driver());
    gateway.start(registry);
    runner.driver().activate().await?;

    // Warmup both worker OS processes.
    let warmup_session = build_driver_session(&config, 4, true);
    let warmup_df = warmup_session
        .read_parquet(
            dataset.dim_dir.to_string_lossy().as_ref(),
            ParquetReadOptions::default(),
        )
        .await?
        .aggregate(vec![], vec![count(col("dim_key")).alias("cnt")])?;
    let _ = execute_plan(&runner, &warmup_session, warmup_df.create_physical_plan().await?).await?;

    #[cfg(target_os = "linux")]
    let worker_pids = {
        let pids = live_child_worker_pids();
        assert_eq!(pids.len(), 2, "{label}: expected 2 live worker processes");
        pids
    };
    #[cfg(not(target_os = "linux"))]
    let worker_pids: Vec<u32> = Vec::new();

    let join_session = build_driver_session(&config, 8, true);
    let mut samples = Vec::with_capacity(3);
    for _ in 0..3 {
        let join_plan = build_large_join_plan(&join_session, dataset).await?;
        let t0 = Instant::now();
        let batches = execute_plan(&runner, &join_session, join_plan).await?;
        samples.push(t0.elapsed().as_secs_f64() * 1000.0);
        let (cat, cnt, weighted, max_payload) = extract_large_join_summary(&batches)?;
        assert_eq!(cat, 7);
        assert_eq!(cnt, dataset.expected_join_rows);
        assert_eq!(weighted, dataset.expected_join_weighted_total);
        assert_eq!(max_payload, dataset.expected_max_payload);
    }

    runner.stop().await;
    gateway.stop().await;

    #[cfg(target_os = "linux")]
    {
        for _ in 0..50 {
            if live_child_worker_pids().is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(live_child_worker_pids().is_empty());
    }

    Ok((worker_pids, median_ms(&mut samples)))
}

#[ignore = "large-scan multi-process benchmark (run with --release -- --ignored --nocapture)"]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn bench_local_process_cluster_large_scan_dynamic_filter() -> TestResult<()> {
    let t_gen = Instant::now();
    let dataset = write_large_star_schema_dataset()?;
    let gen_ms = t_gen.elapsed().as_secs_f64() * 1000.0;
    let min_scan_bytes = 1024 * 1024; // 1 MiB
    assert!(
        dataset.fact_total_bytes >= min_scan_bytes,
        "large fact dataset ({} bytes) should exceed 1 MiB min_scan_bytes",
        dataset.fact_total_bytes
    );

    let (off_pids, df_off_ms) = tokio::time::timeout(
        Duration::from_secs(180),
        run_large_flight_dynamic_filter_suite("df-off", false, min_scan_bytes, &dataset),
    )
    .await??;

    let (on_pids, df_on_ms) = tokio::time::timeout(
        Duration::from_secs(180),
        run_large_flight_dynamic_filter_suite("df-on", true, min_scan_bytes, &dataset),
    )
    .await??;

    let speedup = df_off_ms / df_on_ms.max(0.001);

    println!();
    println!("================================================================================");
    println!("Sail Multi-Process Large-Scan Distributed Dynamic Filter Benchmark");
    println!(
        "  Fact dataset : {} rows across {} files / {} row groups ({:.2} MiB on disk, generated in {:.1} ms)",
        dataset.total_rows,
        dataset.total_files,
        dataset.total_row_groups,
        dataset.fact_total_bytes as f64 / (1024.0 * 1024.0),
        gen_ms
    );
    println!("  Threshold    : min_scan_bytes = 1.00 MiB");
    println!("  DF-OFF PIDs  : {:?}", off_pids);
    println!("  DF-ON  PIDs  : {:?}", on_pids);
    println!("--------------------------------------------------------------------------------");
    println!(
        "{:<44} | {:>10} | {:>10} | {:>8}",
        "Query", "DF-OFF", "DF-ON", "Speedup"
    );
    println!("--------------------------------------------------------------------------------");
    println!(
        "{:<44} | {:>8.1} ms | {:>8.1} ms | {:>7.2}x",
        "Large Selective Join (127/128 RGs prunable)",
        df_off_ms,
        df_on_ms,
        speedup
    );
    println!("================================================================================");
    println!();

    assert!(
        df_on_ms < df_off_ms,
        "expected distributed dynamic filter pushdown to beat baseline on large scan: DF-ON={df_on_ms:.1} ms vs DF-OFF={df_off_ms:.1} ms"
    );
    Ok(())
}
