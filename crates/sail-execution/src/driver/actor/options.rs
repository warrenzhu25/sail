// SPDX-License-Identifier: Apache-2.0

use std::time::Duration;

use sail_common::config::{AppConfig, ExecutionMode};
use sail_common::process_memory::available_memory;
use sail_common::runtime::RuntimeHandle;
use sail_common::utils::retry::RetryStrategy;
use sail_telemetry::events::SystemEventReporter;

use crate::error::{ExecutionError, ExecutionResult};
use crate::id::DriverId;
use crate::shuffle::ShuffleBackendKind;
use crate::worker_manager::WorkerManager;

#[readonly::make]
pub struct DriverOptions {
    pub enable_tls: bool,
    pub session_id: String,
    pub driver_id: DriverId,
    pub driver_server_port: u16,
    pub driver_external_host: String,
    pub driver_external_port: u16,
    pub worker_initial_count: usize,
    pub worker_max_count: usize,
    pub worker_task_slots: usize,
    pub worker_max_idle_time: Duration,
    pub worker_heartbeat_interval: Duration,
    pub worker_heartbeat_timeout: Duration,
    pub worker_launch_timeout: Duration,
    pub worker_launch_retry_strategy: RetryStrategy,
    pub task_launch_timeout: Duration,
    pub task_stream_buffer: usize,
    pub task_stream_memory_limit: usize,
    pub shuffle_write_buffer_size: usize,
    pub task_stream_stall_timeout: Duration,
    pub task_stream_creation_timeout: Duration,
    pub task_max_attempts: usize,
    pub shuffle_backend: ShuffleBackendKind,
    pub adaptive_coalesce: Option<AdaptiveCoalesceOptions>,
    pub speculation: Option<SpeculationOptions>,
    pub enable_distributed_dynamic_filter_pushdown: bool,
    pub distributed_dynamic_filter_min_scan_bytes: u64,
    /// Dynamic `(max_total_bytes, max_entry_bytes)` budget for worker-level caches
    /// (`StorageBroadcastCache` and `PreparedHashBuildCache`), derived from executor memory.
    pub worker_cache_budget: (usize, usize),
    pub rpc_retry_strategy: RetryStrategy,
    pub runtime: RuntimeHandle,
}

/// Options for coalescing shuffle partitions at runtime.
#[derive(Debug, Clone, Copy, Default)]
pub struct AdaptiveCoalesceOptions {
    pub target_partition_bytes: u64,
    pub min_partitions: usize,
    pub skew_join: Option<SkewJoinOptions>,
    /// The maximum total shuffle output size (in bytes) of one side of a partitioned hash join
    /// for converting it into a broadcast hash join at runtime (`0` disables the conversion).
    pub broadcast_join_threshold_bytes: u64,
    /// Upper bound on distinct workers executing broadcast tasks (`0` falls back to task count `n`).
    /// With worker-level broadcast caching and shared `PreparedHashJoinBuild`, broadcast read and
    /// build amplification scales with `min(n, broadcast_workers)` rather than `n`.
    pub broadcast_workers: usize,
    /// Maximum actual post-shuffle byte size of any single build-side partition for keeping or
    /// upgrading a partitioned join to `HashJoinExec` / `SpillableHashJoinExec` at runtime
    /// (`0` disables runtime SMJ <-> HashJoin switching).
    pub shuffled_hash_join_max_partition_bytes: u64,
    /// Whether runtime `SortMergeJoinExec -> HashJoinExec` upgrades should wrap the join in
    /// `SpillableHashJoinExec`.
    pub enable_spillable_hash_join: bool,
}

/// Options for splitting skewed partitions of partitioned hash joins at runtime.
#[derive(Debug, Clone, Copy)]
pub struct SkewJoinOptions {
    pub factor: f64,
    pub threshold_bytes: u64,
}

/// Options for speculative execution of straggler tasks.
#[derive(Debug, Clone, Copy)]
pub struct SpeculationOptions {
    /// Minimum fraction of tasks in a stage that must succeed before speculation activates.
    pub quantile: f64,
    /// A running task is a straggler if its elapsed time exceeds `multiplier * median_duration`.
    pub multiplier: f64,
    /// Minimum median succeeded task duration required before speculation activates.
    pub min_threshold: Duration,
}

pub struct DriverComponents {
    pub worker_manager: Box<dyn WorkerManager>,
    pub event_reporter: SystemEventReporter,
}

impl DriverOptions {
    pub fn try_new(
        config: &AppConfig,
        runtime: RuntimeHandle,
        session_id: String,
        driver_id: DriverId,
        driver_server_port: u16,
    ) -> ExecutionResult<Self> {
        if config.cluster.worker_task_slots == 0 {
            return Err(ExecutionError::InvalidArgument(
                "worker task slots must be greater than zero".to_string(),
            ));
        }
        let speculation = if config.cluster.speculation_enabled {
            let quantile = config.cluster.speculation_quantile;
            if !quantile.is_finite() || quantile <= 0.0 || quantile > 1.0 {
                return Err(ExecutionError::InvalidArgument(format!(
                    "speculation quantile must be in (0.0, 1.0], got {quantile}"
                )));
            }
            let multiplier = config.cluster.speculation_multiplier;
            if !multiplier.is_finite() || multiplier < 1.0 {
                return Err(ExecutionError::InvalidArgument(format!(
                    "speculation multiplier must be >= 1.0, got {multiplier}"
                )));
            }
            Some(SpeculationOptions {
                quantile,
                multiplier,
                min_threshold: Duration::from_millis(config.cluster.speculation_min_threshold_ms),
            })
        } else {
            None
        };
        Ok(Self {
            enable_tls: config.cluster.enable_tls,
            session_id,
            driver_id,
            driver_server_port,
            driver_external_host: config.cluster.driver_external_host.clone(),
            driver_external_port: config.cluster.driver_external_port,
            worker_initial_count: config.cluster.worker_initial_count,
            worker_max_count: config.cluster.worker_max_count,
            worker_task_slots: config.cluster.worker_task_slots,
            worker_max_idle_time: Duration::from_secs(config.cluster.worker_max_idle_time_secs),
            worker_heartbeat_interval: Duration::from_secs(
                config.cluster.worker_heartbeat_interval_secs,
            ),
            worker_heartbeat_timeout: Duration::from_secs(
                config.cluster.worker_heartbeat_timeout_secs,
            ),
            worker_launch_timeout: Duration::from_secs(config.cluster.worker_launch_timeout_secs),
            worker_launch_retry_strategy: (&config.cluster.worker_launch_retry_strategy).into(),
            rpc_retry_strategy: (&config.cluster.rpc_retry_strategy).into(),
            task_launch_timeout: Duration::from_secs(config.cluster.task_launch_timeout_secs),
            task_stream_buffer: config.cluster.task_stream_buffer,
            task_stream_memory_limit: resolve_task_stream_memory_limit(config),
            shuffle_write_buffer_size: config.cluster.shuffle_write_buffer_size,
            task_stream_stall_timeout: Duration::from_secs(
                config.cluster.task_stream_stall_timeout_secs,
            ),
            task_stream_creation_timeout: Duration::from_secs(
                config.cluster.task_stream_creation_timeout_secs,
            ),
            task_max_attempts: config.cluster.task_max_attempts,
            shuffle_backend: (&config.cluster.shuffle_backend).into(),
            adaptive_coalesce: config.cluster.adaptive_coalesce_enabled.then(|| {
                AdaptiveCoalesceOptions {
                    target_partition_bytes: config.cluster.adaptive_coalesce_target_partition_bytes,
                    min_partitions: match config.cluster.adaptive_coalesce_min_partitions {
                        0 => {
                            config
                                .cluster
                                .worker_max_count
                                .max(config.cluster.worker_initial_count)
                                .max(1)
                                * config.cluster.worker_task_slots
                        }
                        n => n,
                    },
                    skew_join: config.cluster.adaptive_skew_join_enabled.then_some(
                        SkewJoinOptions {
                            factor: config.cluster.adaptive_skew_join_factor,
                            threshold_bytes: config.cluster.adaptive_skew_join_threshold_bytes,
                        },
                    ),
                    broadcast_join_threshold_bytes: config
                        .cluster
                        .adaptive_broadcast_join_threshold_bytes,
                    broadcast_workers: config
                        .cluster
                        .worker_max_count
                        .max(config.cluster.worker_initial_count)
                        .max(1),
                    shuffled_hash_join_max_partition_bytes:
                        resolve_shuffled_hash_join_max_partition_bytes(config),
                    enable_spillable_hash_join: config.optimizer.enable_spillable_hash_join,
                }
            }),
            speculation,
            enable_distributed_dynamic_filter_pushdown: config
                .optimizer
                .enable_distributed_dynamic_filter_pushdown,
            distributed_dynamic_filter_min_scan_bytes: config
                .optimizer
                .distributed_dynamic_filter_min_scan_bytes,
            worker_cache_budget: config.effective_worker_cache_budget(),
            runtime,
        })
    }
}

/// Computes the runtime per-partition build-side byte limit for AQE SMJ <-> ShuffledHashJoin
/// switching (analogous to Spark's `spark.sql.adaptive.maxShuffledHashJoinLocalMapThreshold`),
/// anchored strictly on single-worker memory and per-worker concurrency (never cluster total RAM).
fn resolve_shuffled_hash_join_max_partition_bytes(config: &AppConfig) -> u64 {
    let available_cpus = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(1);
    resolve_shuffled_hash_join_max_partition_bytes_with_cpus(config, available_cpus)
}

fn resolve_shuffled_hash_join_max_partition_bytes_with_cpus(
    config: &AppConfig,
    host_cpus: usize,
) -> u64 {
    if !config.optimizer.prefer_hash_join {
        return 0;
    }
    let m = config.effective_executor_memory_bytes() as u128;
    if m == 0 {
        return 0;
    }
    let raw_slots = config.cluster.worker_task_slots.max(1);
    // In local cluster modes, `worker_task_slots` is often inflated by the UNION expansion
    // factor (e.g., 128–256 logical slots on a 16-core worker). Cap the concurrency divisor
    // at per-worker physical cores so logical slot inflation doesn't collapse the per-partition
    // hash-join budget.
    let effective_slots = match config.mode {
        ExecutionMode::LocalCluster | ExecutionMode::LocalProcessCluster => {
            let workers = config
                .cluster
                .worker_max_count
                .max(config.cluster.worker_initial_count)
                .max(1);
            let per_worker_cpus = (host_cpus / workers).max(1);
            raw_slots.min(per_worker_cpus)
        }
        ExecutionMode::Local | ExecutionMode::KubernetesCluster => raw_slots,
    } as u128;
    let bytes = if config.optimizer.enable_spillable_hash_join {
        // Allow up to 2x slot RAM raw (~5x HT, 1-pass Grace spill), floored at min(256 MiB, M/2)
        // and capped at 1.2x worker RAM so a single skewed partition never explodes worker RAM.
        // Only apply the physical-CPU cap in spillable mode where Grace spilling prevents OOM.
        let per_slot = m.saturating_mul(2) / effective_slots;
        let floor = (256 * 1024 * 1024u128).min(m / 2);
        let cap = m.saturating_mul(6) / 5;
        per_slot.min(cap).max(floor)
    } else {
        // Non-spillable: conservatively use raw `worker_task_slots` so concurrent in-flight hash
        // tables never exceed worker RAM (0.2x slot RAM raw -> ~0.5x HT after ~2.5x expansion).
        let per_slot = m / (raw_slots as u128).saturating_mul(5);
        let floor = (64 * 1024 * 1024u128).min(m / 4);
        let cap = m.saturating_mul(3) / 10;
        per_slot.min(cap).max(floor)
    };
    bytes.min(u64::MAX as u128) as u64
}

/// Computes the per-worker `task_stream_memory_limit`.
///
/// When `cluster.task_stream_memory_limit == 0` (auto), `LocalProcessCluster`
/// launches multiple worker OS processes on the same host. Dividing the default
/// 1/3-of-host-RAM stream budget across the configured worker count prevents
/// `N` local workers from collectively reserving `N/3` of host memory and
/// triggering the OS OOM killer (`systemd-oomd`).
fn resolve_task_stream_memory_limit(config: &AppConfig) -> usize {
    resolve_task_stream_memory_limit_with_available(
        config.cluster.task_stream_memory_limit,
        &config.mode,
        config.cluster.worker_initial_count,
        config.cluster.worker_max_count,
        config.cluster.shuffle_write_buffer_size,
        available_memory(),
    )
}

fn resolve_task_stream_memory_limit_with_available(
    configured: usize,
    mode: &ExecutionMode,
    worker_initial_count: usize,
    worker_max_count: usize,
    shuffle_write_buffer_size: usize,
    available_bytes: Option<u64>,
) -> usize {
    if configured != 0 || !matches!(mode, ExecutionMode::LocalProcessCluster) {
        return configured;
    }
    let Some(available) = available_bytes else {
        return 0;
    };
    let workers = worker_max_count.max(worker_initial_count).max(1) as u64;
    let per_worker = available / 3 / workers;
    let floor = (shuffle_write_buffer_size as u64).max(64 * 1024 * 1024);
    usize::try_from(per_worker.max(floor)).unwrap_or(usize::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn local_process_cluster_splits_default_stream_memory_across_workers() {
        let host_ram = 120u64 * 1024 * 1024 * 1024; // 120 GiB
        // 4 local worker processes -> 120 / 3 / 4 = 10 GiB per worker (40 GiB total, not 160 GiB!)
        let per_worker = resolve_task_stream_memory_limit_with_available(
            0,
            &ExecutionMode::LocalProcessCluster,
            4,
            4,
            32 * 1024 * 1024,
            Some(host_ram),
        );
        assert_eq!(per_worker, 10 * 1024 * 1024 * 1024);

        // Explicit user limit is preserved unchanged.
        let explicit = resolve_task_stream_memory_limit_with_available(
            4 * 1024 * 1024 * 1024,
            &ExecutionMode::LocalProcessCluster,
            4,
            4,
            32 * 1024 * 1024,
            Some(host_ram),
        );
        assert_eq!(explicit, 4 * 1024 * 1024 * 1024);

        // Kubernetes pods keep 0 (each pod uses 1/3 of its own container cgroup limit).
        let k8s = resolve_task_stream_memory_limit_with_available(
            0,
            &ExecutionMode::KubernetesCluster,
            4,
            4,
            32 * 1024 * 1024,
            Some(host_ram),
        );
        assert_eq!(k8s, 0);
    }

    #[test]
    fn shuffled_hash_join_max_partition_bytes_caps_inflated_slots_at_worker_cpus()
    -> Result<(), Box<dyn std::error::Error>> {
        use sail_common::config::{FairMemoryPoolConfig, MemoryPoolConfig};

        const GIB: u64 = 1024 * 1024 * 1024;
        let mut config = AppConfig::load()?;
        config.mode = ExecutionMode::LocalProcessCluster;
        config.cluster.worker_initial_count = 4;
        config.cluster.worker_max_count = 4;
        config.cluster.worker_task_slots = 128; // inflated for UNION ALL
        config.runtime.memory_pool = MemoryPoolConfig::Fair(FairMemoryPoolConfig {
            max_size: (8 * GIB) as usize,
        });
        config.optimizer.prefer_hash_join = true;
        config.optimizer.enable_spillable_hash_join = true;

        // 64 host CPUs / 4 workers = 16 CPUs/worker -> 2 * 8 GiB / 16 = 1 GiB (not 256 MiB).
        assert_eq!(
            resolve_shuffled_hash_join_max_partition_bytes_with_cpus(&config, 64),
            GIB
        );

        // Disabling prefer_hash_join disables runtime SMJ <-> HJ switching.
        config.optimizer.prefer_hash_join = false;
        assert_eq!(
            resolve_shuffled_hash_join_max_partition_bytes_with_cpus(&config, 64),
            0
        );
        Ok(())
    }
}
