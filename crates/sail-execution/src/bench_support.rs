// SPDX-License-Identifier: Apache-2.0

//! Internal helpers exposed exclusively for release performance benchmarks in `tests/`.

use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::time::Instant;

use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::common::NullEquality;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::execution::TaskContext;
use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryPool};
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::logical_expr::JoinType;
use datafusion::physical_expr::Partitioning;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};
use datafusion::physical_plan::repartition::RepartitionExec;
use futures::TryStreamExt;
use object_store::memory::InMemory;
use object_store::{ObjectStore, ObjectStoreExt};
use url::Url;

use crate::driver::AdaptiveCoalesceOptions;
use crate::driver::job_scheduler::adaptive::coalesce_job_stages;
use crate::driver::job_scheduler::state::{
    JobDescriptor, JobState, TaskAttemptDescriptor, TaskRegionState, TaskState,
};
use crate::driver::task_assigner::{TaskAssigner, TaskAssignerOptions};
use crate::error::{ExecutionError, ExecutionResult};
use crate::id::{JobId, TaskKey, TaskStreamKey, WorkerId};
use crate::job_graph::{JobGraph, JobGraphOptions, TaskPlacement};
use crate::shuffle::{ShuffleBackendKind, ShuffleCompression};
use crate::stream::storage::StorageStreamManager;
use crate::task::scheduling::{TaskAssignment, TaskOutputKind, TaskRegion, TaskSet, TaskSetEntry};
use crate::task::stats::TaskShuffleStats;

/// Runs the real AQE `coalesce_job_stages` on a `num_partitions`-partition shuffle stage
/// and returns `(before_tasks, after_tasks, decision_us)`.
pub fn bench_aqe_coalesce_decision(
    num_partitions: usize,
    bytes_per_partition: u64,
    target_partition_bytes: u64,
) -> ExecutionResult<(usize, usize, u128)> {
    let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]));
    let hash = |n| Partitioning::Hash(vec![Arc::new(Column::new("a", 0)) as _], n);
    let input = MemorySourceConfig::try_new_exec(&vec![vec![]; num_partitions], schema, None)?;
    let plan = Arc::new(RepartitionExec::try_new(
        Arc::new(RepartitionExec::try_new(input, hash(num_partitions))?),
        hash(4),
    )?);
    let graph = JobGraph::try_new(
        plan,
        JobGraphOptions {
            shuffle_backend: ShuffleBackendKind::Storage {
                path: None,
                max_file_size: 16 * 1024 * 1024,
                compression: ShuffleCompression::None,
            },
        },
    )?;
    let mut job = JobDescriptor::try_new_with_options(
        graph,
        JobState::Draining,
        Arc::new(TaskContext::default()),
        false,
        vec![],
    )?;
    for stage in 0..=1 {
        for task in &mut job.stages[stage].tasks {
            task.attempts.push(TaskAttemptDescriptor {
                state: TaskState::Succeeded,
                messages: vec![],
                cause: None,
                job_output_fetched: false,
                shuffle_stats: Some(TaskShuffleStats {
                    channel_bytes: vec![bytes_per_partition],
                    channel_records: vec![200],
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
    let before = job.stages[2].tasks.len();
    let t0 = Instant::now();
    coalesce_job_stages(
        JobId::from(1001),
        &mut job,
        &AdaptiveCoalesceOptions {
            target_partition_bytes,
            min_partitions: 0,
            skew_join: None,
            broadcast_join_threshold_bytes: 0,
            broadcast_workers: 0,
        },
    );
    let decision_us = t0.elapsed().as_micros();
    let after = job.stages[2].tasks.len();
    Ok((before, after, decision_us))
}

/// Runs the real AQE `coalesce_job_stages` on a partitioned `HashJoinExec` and returns
/// `(converted_to_collect_left, probe_tasks, decision_us)`.
pub fn bench_aqe_broadcast_decision(
    num_partitions: usize,
    probe_bytes_per_partition: u64,
    build_bytes_per_partition: u64,
    broadcast_threshold_bytes: u64,
) -> ExecutionResult<(bool, usize, u128)> {
    let left_schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]));
    let right_schema = Arc::new(Schema::new(vec![Field::new("b", DataType::Int32, false)]));
    let side = |schema: Arc<Schema>, col_name: &str| -> ExecutionResult<Arc<dyn ExecutionPlan>> {
        let src = MemorySourceConfig::try_new_exec(&vec![vec![]; num_partitions], schema, None)?;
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
        &JoinType::Inner,
        None,
        PartitionMode::Partitioned,
        NullEquality::NullEqualsNothing,
        false,
    )?);
    let plan: Arc<dyn ExecutionPlan> = Arc::new(RepartitionExec::try_new(
        join,
        Partitioning::Hash(vec![Arc::new(Column::new("a", 0)) as _], 2),
    )?);
    let graph = JobGraph::try_new(
        plan,
        JobGraphOptions {
            shuffle_backend: ShuffleBackendKind::Storage {
                path: None,
                max_file_size: 16 * 1024 * 1024,
                compression: ShuffleCompression::None,
            },
        },
    )?;
    let mut job = JobDescriptor::try_new_with_options(
        graph,
        JobState::Draining,
        Arc::new(TaskContext::default()),
        false,
        vec![],
    )?;

    let join_stage = job
        .graph
        .stages()
        .iter()
        .position(|s| {
            let mut found = false;
            let _ = s.plan.apply(|n| {
                if n.downcast_ref::<HashJoinExec>().is_some() {
                    found = true;
                    return Ok(TreeNodeRecursion::Stop);
                }
                Ok(TreeNodeRecursion::Continue)
            });
            found
        })
        .ok_or_else(|| ExecutionError::InternalError("join stage not found".into()))?;

    let merge_stages: Vec<usize> = job.graph.stages()[join_stage]
        .inputs
        .iter()
        .map(|input| input.stage)
        .collect();
    if merge_stages.len() != 2 {
        return Err(ExecutionError::InternalError(
            "expected 2 upstream merge stages".into(),
        ));
    }

    for s in 0..join_stage {
        let bytes = if s == merge_stages[0] {
            probe_bytes_per_partition
        } else if s == merge_stages[1] {
            build_bytes_per_partition
        } else {
            1
        };
        for task in &mut job.stages[s].tasks {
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

    let t0 = Instant::now();
    coalesce_job_stages(
        JobId::from(1002),
        &mut job,
        &AdaptiveCoalesceOptions {
            target_partition_bytes: 64 * 1024 * 1024,
            min_partitions: 0,
            skew_join: None,
            broadcast_join_threshold_bytes: broadcast_threshold_bytes,
            broadcast_workers: 0,
        },
    );
    let decision_us = t0.elapsed().as_micros();

    let mut converted_to_collect_left = false;
    job.graph.stages()[join_stage].plan.apply(|node| {
        if let Some(join) = node.downcast_ref::<HashJoinExec>() {
            converted_to_collect_left = matches!(join.partition_mode(), PartitionMode::CollectLeft);
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    let probe_tasks = job.stages[join_stage].tasks.len();
    Ok((converted_to_collect_left, probe_tasks, decision_us))
}

#[derive(Debug, Clone)]
pub struct TaskAssignmentBenchStats {
    pub total_assignments: usize,
    pub total_hits: usize,
    pub warm_assignments: usize,
    pub warm_hits: usize,
    pub assign_elapsed_us: u128,
}

/// Benchmarks the real `TaskAssigner` across `num_waves` repeated queries of `num_partitions`
/// file-scan partitions on `num_workers` workers.
///
/// Each wave submits the same `num_partitions` file-scan affinity keys with a realistic
/// shifted partition order `(p + wave) % num_partitions` (reflecting varying filter/split order
/// across concurrent or repeated queries) and tracks per-worker local cache residency.
pub fn bench_task_assignment(
    num_workers: usize,
    slots_per_worker: usize,
    num_partitions: usize,
    num_waves: usize,
    cache_aware: bool,
) -> ExecutionResult<TaskAssignmentBenchStats> {
    let options = TaskAssignerOptions::new(slots_per_worker, num_workers)
        .with_cache_aware_assignment(cache_aware);
    let mut assigner = TaskAssigner::new(options);
    for w in 1..=num_workers {
        assigner.activate_worker(WorkerId::from(w as u64));
    }

    // Track per-worker bounded LRU cache (modeling a local MokaFileRangeCache sized at 1.5x
    // each worker's fair share of the dataset, so pinned partitions stay hot while sprayed
    // round-robin partitions suffer LRU thrashing).
    let per_worker_cache_cap = ((num_partitions / num_workers.max(1)) * 3 / 2).max(1);
    let mut worker_cache: HashMap<WorkerId, VecDeque<usize>> = HashMap::new();
    let mut total_assignments = 0usize;
    let mut total_hits = 0usize;
    let mut warm_assignments = 0usize;
    let mut warm_hits = 0usize;
    let mut assign_elapsed_ns = 0u128;

    for wave in 0..num_waves {
        // Shift partition order per wave to model realistic multi-query / split-ordering variance.
        let region = TaskRegion {
            tasks: (0..num_partitions)
                .map(|i| {
                    let p = (i + wave) % num_partitions;
                    (
                        TaskPlacement::Worker,
                        TaskSet {
                            entries: vec![TaskSetEntry {
                                key: TaskKey {
                                    job_id: JobId::from(2000 + wave as u64),
                                    stage: 0,
                                    partition: p,
                                    attempt: 0,
                                },
                                output: TaskOutputKind::Storage,
                            }],
                            affinity: Some(0x9e37_79b9_7f4a_7c15u64.wrapping_mul(p as u64 + 1)),
                            excluded_workers: vec![],
                        },
                    )
                })
                .collect(),
        };

        assigner.enqueue_tasks(&region)?;
        let t0 = Instant::now();
        let assignments = assigner.assign_tasks();
        assign_elapsed_ns += t0.elapsed().as_nanos();

        for a in &assignments {
            if let TaskAssignment::Worker { worker_id, .. } = a.assignment
                && let Some(key) = a.set.tasks().next()
            {
                total_assignments += 1;
                let lru = worker_cache.entry(worker_id).or_default();
                let is_hit = if let Some(pos) = lru.iter().position(|&x| x == key.partition) {
                    lru.remove(pos);
                    lru.push_back(key.partition);
                    true
                } else {
                    if lru.len() >= per_worker_cache_cap {
                        lru.pop_front();
                    }
                    lru.push_back(key.partition);
                    false
                };
                if is_hit {
                    total_hits += 1;
                }
                if wave > 0 {
                    warm_assignments += 1;
                    if is_hit {
                        warm_hits += 1;
                    }
                }
            }
        }

        for a in &assignments {
            for key in a.set.tasks() {
                assigner.unassign_task(key);
            }
        }
    }

    Ok(TaskAssignmentBenchStats {
        total_assignments,
        total_hits,
        warm_assignments,
        warm_hits,
        assign_elapsed_us: assign_elapsed_ns / 1_000,
    })
}

#[derive(Debug, Clone)]
pub struct StorageShuffleBenchStats {
    pub raw_bytes: usize,
    pub wire_bytes: usize,
    pub total_rows: usize,
    pub write_ms: f64,
    pub read_ms: f64,
    pub crc32_hash_ms: f64,
    pub final_pool_reserved: usize,
}

/// Benchmarks the real `StorageStreamManager` (`SAILSHF1` CRC32 framing + `MemoryPool` reservation)
/// writing and reading `batches` through an in-memory `ObjectStore`.
pub async fn bench_storage_shuffle_roundtrip(
    batches: &[RecordBatch],
    use_zstd: bool,
    max_file_size: usize,
    memory_limit_bytes: usize,
) -> ExecutionResult<StorageShuffleBenchStats> {
    let schema = batches
        .first()
        .ok_or_else(|| ExecutionError::InvalidArgument("empty batches".into()))?
        .schema();
    let raw_bytes: usize = batches.iter().map(|b| b.get_array_memory_size()).sum();

    let store = Arc::new(InMemory::new());
    let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(memory_limit_bytes));
    let runtime = RuntimeEnvBuilder::new()
        .with_memory_pool(Arc::clone(&pool))
        .build_arc()?;
    let url =
        Url::parse("memory:///").map_err(|e| ExecutionError::InvalidArgument(e.to_string()))?;
    runtime.register_object_store(&url, Arc::clone(&store) as Arc<dyn ObjectStore>);
    let context = TaskContext::default().with_runtime(runtime);

    let compression = if use_zstd {
        ShuffleCompression::Zstd
    } else {
        ShuffleCompression::None
    };
    let manager = StorageStreamManager::new(
        Some("memory:///shuffle".to_string()),
        "bench-session".to_string(),
        max_file_size,
        compression,
    );
    let key = TaskStreamKey {
        job_id: JobId::from(3001),
        stage: 0,
        partition: 0,
        attempt: 0,
        channel: 0,
    };

    // Write all batches through StorageStreamManager.
    let t_write = Instant::now();
    let mut sink = manager.create_stream(key.clone(), Arc::clone(&schema), &context)?;
    for batch in batches {
        sink.write(batch.clone()).await?;
    }
    sink.commit().await?;
    let write_ms = t_write.elapsed().as_secs_f64() * 1_000.0;

    let final_pool_reserved = pool.reserved();

    // Measure exact wire bytes stored and standalone CRC32 cost over those exact payloads.
    let metas: Vec<_> = store
        .list(None)
        .try_collect()
        .await
        .map_err(|e| ExecutionError::InternalError(e.to_string()))?;
    let mut stored_payloads = Vec::with_capacity(metas.len());
    let mut wire_bytes = 0usize;
    for meta in &metas {
        let bytes = store
            .get(&meta.location)
            .await
            .map_err(|e| ExecutionError::InternalError(e.to_string()))?
            .bytes()
            .await
            .map_err(|e| ExecutionError::InternalError(e.to_string()))?;
        wire_bytes += bytes.len();
        stored_payloads.push(bytes);
    }

    // Measure pure CRC32 computation over the exact framed payloads (1x write + 1x read = 2 passes
    // compared against write+read total, or 1 pass for read verification).
    let t_crc = Instant::now();
    let mut crc_sink = 0u32;
    for buf in &stored_payloads {
        if buf.len() > 12 {
            crc_sink ^= crc32fast::hash(&buf[12..]);
        }
    }
    std::hint::black_box(crc_sink);
    let crc32_hash_ms = t_crc.elapsed().as_secs_f64() * 1_000.0;

    // Read all batches back through StorageStreamManager (verifies SAILSHF1 magic + CRC32).
    let t_read = Instant::now();
    let out_batches: Vec<RecordBatch> = manager
        .fetch_stream(key, None, schema, &context)?
        .try_collect()
        .await
        .map_err(|e| ExecutionError::InternalError(e.to_string()))?;
    let read_ms = t_read.elapsed().as_secs_f64() * 1_000.0;
    let total_rows: usize = out_batches.iter().map(RecordBatch::num_rows).sum();

    Ok(StorageShuffleBenchStats {
        raw_bytes,
        wire_bytes,
        total_rows,
        write_ms,
        read_ms,
        crc32_hash_ms,
        final_pool_reserved,
    })
}
