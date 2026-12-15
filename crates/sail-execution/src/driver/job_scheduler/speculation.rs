// SPDX-License-Identifier: Apache-2.0

//! Speculative execution for straggler task mitigation.
//!
//! When enabled via `cluster.speculation_enabled`, the scheduler monitors active stages whose
//! completed task fraction has reached `quantile` and whose median succeeded task duration is at
//! least `min_threshold`. Any remaining running task whose elapsed time exceeds
//! `multiplier * median_duration` (and that does not already have a speculative attempt) is
//! launched as a backup attempt — preferring a different worker than the straggler. Once either
//! attempt succeeds, the slower sibling attempt is canceled cleanly without failing the task or
//! stage.

use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use datafusion::datasource::sink::DataSinkExec;
use datafusion::physical_plan::ExecutionPlan;
use indexmap::IndexMap;
use log::debug;
use sail_system_store::SystemEvent;
use sail_telemetry::events::SystemEventReporter;
use tokio::time::Instant;

use crate::driver::actor::SpeculationOptions;
use crate::driver::job_scheduler::state::{
    JobDescriptor, JobState, StageState, TaskAttemptDescriptor, TaskState,
};
use crate::driver::job_scheduler::topology::TaskTopology;
use crate::id::{JobId, TaskKey};
use crate::job_graph::OutputMode;
use crate::shuffle::ShuffleBackendKind;
use crate::task::scheduling::{
    TaskAssignment, TaskAssignmentGetter, TaskOutputKind, TaskRegion, TaskSet, TaskSetEntry,
};

/// Returns `true` if `plan` is a side-effecting write, sink, or commit operator
/// whose duplicate execution under speculation could corrupt or duplicate external output.
///
/// Internal shuffle writers (`ShuffleWriteExec`) are explicitly excluded because shuffle
/// outputs are keyed by attempt and safe to speculate.
fn is_non_idempotent_write_node(plan: &Arc<dyn ExecutionPlan>) -> bool {
    if plan.downcast_ref::<DataSinkExec>().is_some() {
        return true;
    }
    let name = plan.name();
    if name == "ShuffleWriteExec" {
        return false;
    }
    name.contains("Sink")
        || name.contains("Writer")
        || name.contains("Write")
        || name.contains("Commit")
        || name == "FileDeleteExec"
}

/// Returns `true` if any operator in the stage plan tree performs non-idempotent writes.
pub(crate) fn stage_contains_write_sink(plan: &Arc<dyn ExecutionPlan>) -> bool {
    if is_non_idempotent_write_node(plan) {
        return true;
    }
    plan.children().into_iter().any(stage_contains_write_sink)
}

/// Computes the median duration from a non-empty slice of durations.
pub(crate) fn median_duration(durations: &mut [Duration]) -> Option<Duration> {
    if durations.is_empty() {
        return None;
    }
    durations.sort_unstable();
    let mid = durations.len() / 2;
    if durations.len() % 2 == 1 {
        Some(durations[mid])
    } else {
        Some((durations[mid - 1] + durations[mid]) / 2)
    }
}

/// Scans all active jobs for straggler tasks and creates speculative backup attempts.
///
/// Returns one single-task [`TaskRegion`] per newly created speculative attempt.
pub(crate) fn find_speculative_tasks(
    jobs: &mut IndexMap<JobId, JobDescriptor>,
    options: &SpeculationOptions,
    now: Instant,
    assignments: &dyn TaskAssignmentGetter,
    event_reporter: &SystemEventReporter,
    session_id: &str,
) -> Vec<TaskRegion> {
    let mut regions = Vec::new();
    for (&job_id, job) in jobs.iter_mut() {
        if !matches!(job.state, JobState::Running { .. }) {
            continue;
        }
        regions.extend(find_speculative_tasks_for_job(
            job_id,
            job,
            options,
            now,
            assignments,
            event_reporter,
            session_id,
        ));
    }
    regions
}

fn find_speculative_tasks_for_job(
    job_id: JobId,
    job: &mut JobDescriptor,
    options: &SpeculationOptions,
    now: Instant,
    assignments: &dyn TaskAssignmentGetter,
    event_reporter: &SystemEventReporter,
    session_id: &str,
) -> Vec<TaskRegion> {
    let mut regions = Vec::new();
    let stage_count = job.stages.len();

    for s in 0..stage_count {
        if !matches!(job.stages[s].state, StageState::Active) {
            continue;
        }
        if stage_contains_write_sink(&job.graph.stages()[s].plan) {
            continue;
        }
        let total_tasks = job.stages[s].tasks.len();
        if total_tasks < 2 {
            continue;
        }

        let mut succeeded_count = 0usize;
        let mut durations = Vec::with_capacity(total_tasks);
        for task in &job.stages[s].tasks {
            if let Some(idx) = task.latest_succeeded_attempt() {
                succeeded_count += 1;
                if let Some(duration) = task.attempts[idx].duration {
                    durations.push(duration);
                }
            }
        }

        if succeeded_count == total_tasks {
            continue;
        }
        let progress = (succeeded_count as f64) / (total_tasks as f64);
        if progress < options.quantile {
            continue;
        }

        let Some(median) = median_duration(&mut durations) else {
            continue;
        };
        if median < options.min_threshold {
            continue;
        }

        let threshold = median.mul_f64(options.multiplier);
        let stage_plan = &job.graph.stages()[s];
        let placement = stage_plan.placement;
        let output = match stage_plan.mode {
            OutputMode::Pipelined => TaskOutputKind::Local,
            OutputMode::Blocking => match job.graph.shuffle_backend() {
                ShuffleBackendKind::Storage { .. } => TaskOutputKind::Storage,
                ShuffleBackendKind::Celeborn { .. } => TaskOutputKind::External,
                ShuffleBackendKind::Flight { .. } => unreachable!(),
            },
        };

        for p in 0..total_tasks {
            // Only speculate tasks in independent single-task regions so a backup attempt
            // can run and finish without gang-scheduling dependencies.
            let is_single_task_region = job
                .topology
                .task_regions
                .get(&TaskTopology {
                    stage: s,
                    partition: p,
                })
                .and_then(|&r| job.topology.regions.get(r))
                .is_some_and(|region| region.tasks.len() == 1);
            if !is_single_task_region {
                continue;
            }

            let task = &mut job.stages[s].tasks[p];
            // Skip tasks that have already succeeded, already started streaming job output,
            // already have multiple active attempts, or already launched a speculative attempt
            // in the current wave.
            if task.latest_succeeded_attempt().is_some()
                || task.attempts.iter().any(|a| a.job_output_fetched)
                || task.active_attempt_count() != 1
                || task.attempts.last().is_some_and(|a| a.speculative)
            {
                continue;
            }

            let Some((orig_attempt_idx, orig_attempt)) = task
                .attempts
                .iter()
                .enumerate()
                .rev()
                .find(|(_, a)| !a.state.is_terminal())
            else {
                continue;
            };
            if !matches!(orig_attempt.state, TaskState::Running) {
                continue;
            }
            let Some(started_at) = orig_attempt.started_at else {
                continue;
            };
            let elapsed = now.saturating_duration_since(started_at);
            if elapsed <= threshold {
                continue;
            }

            let original_key = TaskKey {
                job_id,
                stage: s,
                partition: p,
                attempt: orig_attempt_idx,
            };
            let excluded_workers = match assignments.get(&original_key) {
                Some(TaskAssignment::Worker { worker_id, .. }) => vec![*worker_id],
                _ => vec![],
            };

            let new_attempt = task.attempts.len();
            task.attempts.push(TaskAttemptDescriptor {
                state: TaskState::Created,
                messages: vec![],
                cause: None,
                job_output_fetched: false,
                shuffle_stats: None,
                started_at: None,
                duration: None,
                speculative: true,
            });
            event_reporter.report(SystemEvent::TaskCreated {
                session_id: session_id.to_string(),
                job_id: u64::from(job_id),
                stage: s as u64,
                partition: p as u64,
                attempt: new_attempt as u64,
                status: TaskState::Created.status().to_string(),
                created_at: Utc::now(),
            });
            debug!(
                "speculating job {job_id} stage {s} partition {p} attempt {new_attempt} \
                 (elapsed={elapsed:?}, median={median:?}, threshold={threshold:?}, \
                 excluded_workers={excluded_workers:?})"
            );

            regions.push(TaskRegion {
                tasks: vec![(
                    placement,
                    TaskSet {
                        entries: vec![TaskSetEntry {
                            key: TaskKey {
                                job_id,
                                stage: s,
                                partition: p,
                                attempt: new_attempt,
                            },
                            output: output.clone(),
                        }],
                        // Do not pin to the cache-affine worker where the straggler is slow.
                        affinity: None,
                        excluded_workers,
                    },
                )],
            });
        }
    }

    regions
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;
    use std::time::Duration;

    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::datasource::memory::MemorySourceConfig;
    use datafusion::physical_expr::Partitioning;
    use datafusion::physical_plan::ExecutionPlan;
    use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
    use datafusion::physical_plan::repartition::RepartitionExec;
    use datafusion::prelude::SessionContext;
    use sail_common::actor::{ActorContext, ActorSystem};
    use tokio::time::Instant;

    use super::*;
    use crate::driver::DriverActor;
    use crate::driver::job_scheduler::options::JobSchedulerOptions;
    use crate::driver::job_scheduler::state::TaskRegionState;
    use crate::driver::job_scheduler::{JobAction, JobScheduler, event_reporter, test_driver_args};
    use crate::driver::task_assigner::{TaskAssigner, TaskAssignerOptions};
    use crate::id::WorkerId;

    struct MapAssignments(HashMap<TaskKey, TaskAssignment>);

    impl TaskAssignmentGetter for MapAssignments {
        fn get(&self, key: &TaskKey) -> Option<&TaskAssignment> {
            self.0.get(key)
        }
    }

    /// Builds a 2-stage blocking plan whose stage 0 has 4 independent single-task
    /// blocking regions (one per partition) and stage 1 consumes its shuffle output.
    fn four_partition_blocking_plan() -> Result<Arc<dyn ExecutionPlan>, Box<dyn std::error::Error>>
    {
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]));
        let source = MemorySourceConfig::try_new_exec(
            &[vec![], vec![], vec![], vec![]],
            schema,
            None,
        )?;
        let repartition = Arc::new(RepartitionExec::try_new(
            source,
            Partitioning::RoundRobinBatch(4),
        )?);
        Ok(Arc::new(CoalescePartitionsExec::new(repartition)))
    }

    fn scheduler_with_speculation(
        speculation: Option<SpeculationOptions>,
    ) -> Result<JobScheduler, Box<dyn std::error::Error>> {
        let mut config = sail_common::config::AppConfig::load()?;
        config.cluster.shuffle_backend = sail_common::config::ShuffleBackend::Celeborn(
            sail_common::config::CelebornShuffleBackend {
                master_endpoints: vec!["127.0.0.1:9097".to_string()],
                compression: sail_common::config::CelebornCompressionCodec::None,
                heartbeat_interval_secs: 10,
                endpoint_overrides: vec![],
                partition_split_threshold: 1 << 30,
                partition_split_mode: sail_common::config::CelebornPartitionSplitMode::Soft,
            },
        );
        if let Some(spec) = speculation {
            config.cluster.speculation_enabled = true;
            config.cluster.speculation_quantile = spec.quantile;
            config.cluster.speculation_multiplier = spec.multiplier;
            config.cluster.speculation_min_threshold_ms = spec.min_threshold.as_millis() as u64;
        } else {
            config.cluster.speculation_enabled = false;
        }
        config.catalog.system.store = sail_common::config::SystemCatalogStore::Memory;
        config.telemetry.disable();
        let runtime = sail_common::runtime::RuntimeHandle::current();
        let driver_options = crate::driver::DriverOptions::try_new(
            &config,
            runtime,
            "speculation-test".to_string(),
            crate::id::DriverId::from(1),
            0,
        )?;
        Ok(JobScheduler::new(
            JobSchedulerOptions::from(&driver_options),
            event_reporter(&config)?,
        ))
    }

    #[tokio::test]
    async fn speculation_respects_quantile_multiplier_min_threshold_and_no_double_speculation()
    -> Result<(), Box<dyn std::error::Error>> {
        let mut system = ActorSystem::new();
        let handle = system.spawn::<DriverActor>(test_driver_args("spec-driver")?);
        let mut ctx = ActorContext::new(&handle);

        let mut scheduler = scheduler_with_speculation(Some(SpeculationOptions {
            quantile: 0.75,
            multiplier: 1.5,
            min_threshold: Duration::from_millis(100),
        }))?;
        let session = SessionContext::new();
        let (job_id, _stream) = scheduler.accept_job(
            &mut ctx,
            four_partition_blocking_plan()?,
            session.task_ctx(),
            vec![],
        )?;
        let _ = scheduler.refresh_job(job_id);

        let t0 = Instant::now();
        let mut map = HashMap::new();
        for p in 0..4 {
            let key = TaskKey {
                job_id,
                stage: 0,
                partition: p,
                attempt: 0,
            };
            map.insert(
                key.clone(),
                TaskAssignment::Worker {
                    worker_id: WorkerId::from((p + 1) as u64),
                    slot: 0,
                },
            );
            scheduler.update_task_at(&key, TaskState::Scheduled, None, None, t0);
            scheduler.update_task_at(&key, TaskState::Running, None, None, t0);
        }
        let assignments = MapAssignments(map);

        // Only 2/4 (50% < 75%) succeeded: must NOT speculate even if partition 3 is slow.
        for p in 0..2 {
            let key = TaskKey {
                job_id,
                stage: 0,
                partition: p,
                attempt: 0,
            };
            scheduler.update_task_at(
                &key,
                TaskState::Succeeded,
                None,
                None,
                t0 + Duration::from_millis(200),
            );
        }
        assert!(
            scheduler
                .find_speculative_tasks(t0 + Duration::from_millis(500), &assignments)
                .is_empty(),
            "must not speculate below quantile"
        );

        // 3/4 (75% >= 75%) succeeded with median = 200ms (>= 100ms min_threshold).
        let key2 = TaskKey {
            job_id,
            stage: 0,
            partition: 2,
            attempt: 0,
        };
        scheduler.update_task_at(
            &key2,
            TaskState::Succeeded,
            None,
            None,
            t0 + Duration::from_millis(200),
        );

        // At t0 + 300ms (elapsed = 300ms == 1.5 * 200ms, not strictly greater): must NOT speculate.
        assert!(
            scheduler
                .find_speculative_tasks(t0 + Duration::from_millis(300), &assignments)
                .is_empty(),
            "must not speculate at or below multiplier * median"
        );

        // At t0 + 301ms (elapsed > 300ms): MUST speculate partition 3 as attempt 1,
        // excluding worker 4 (where attempt 0 is running).
        let speculative =
            scheduler.find_speculative_tasks(t0 + Duration::from_millis(301), &assignments);
        assert_eq!(speculative.len(), 1);
        let (_, set) = &speculative[0].tasks[0];
        assert_eq!(set.entries.len(), 1);
        assert_eq!(
            set.entries[0].key,
            TaskKey {
                job_id,
                stage: 0,
                partition: 3,
                attempt: 1,
            }
        );
        assert_eq!(set.excluded_workers, vec![WorkerId::from(4)]);

        // Calling again later must NEVER double-speculate partition 3.
        assert!(
            scheduler
                .find_speculative_tasks(t0 + Duration::from_millis(1_000), &assignments)
                .is_empty(),
            "must never double-speculate the same task"
        );

        // Verify TaskAssigner places the speculative backup on a different worker than worker 4.
        let mut assigner = TaskAssigner::new(TaskAssignerOptions::new(4, 4));
        for id in 1..=4 {
            assigner.activate_worker(WorkerId::from(id));
        }
        assigner.enqueue_tasks(&speculative[0])?;
        let assigned = assigner.assign_tasks();
        assert_eq!(assigned.len(), 1);
        match assigned[0].assignment {
            TaskAssignment::Worker { worker_id, .. } => {
                assert_ne!(
                    worker_id,
                    WorkerId::from(4),
                    "speculative attempt should avoid the straggler's worker"
                );
            }
            TaskAssignment::Driver => panic!("expected worker assignment"),
        }

        Ok(())
    }

    #[tokio::test]
    async fn speculation_ignores_fast_stages_below_min_threshold()
    -> Result<(), Box<dyn std::error::Error>> {
        let mut system = ActorSystem::new();
        let handle = system.spawn::<DriverActor>(test_driver_args("spec-fast")?);
        let mut ctx = ActorContext::new(&handle);

        let mut scheduler = scheduler_with_speculation(Some(SpeculationOptions {
            quantile: 0.75,
            multiplier: 1.5,
            min_threshold: Duration::from_millis(100),
        }))?;
        let session = SessionContext::new();
        let (job_id, _stream) = scheduler.accept_job(
            &mut ctx,
            four_partition_blocking_plan()?,
            session.task_ctx(),
            vec![],
        )?;
        let _ = scheduler.refresh_job(job_id);

        let t0 = Instant::now();
        for p in 0..4 {
            let key = TaskKey {
                job_id,
                stage: 0,
                partition: p,
                attempt: 0,
            };
            scheduler.update_task_at(&key, TaskState::Running, None, None, t0);
        }
        // 3/4 finish in 20ms (< 100ms min_threshold).
        for p in 0..3 {
            let key = TaskKey {
                job_id,
                stage: 0,
                partition: p,
                attempt: 0,
            };
            scheduler.update_task_at(
                &key,
                TaskState::Succeeded,
                None,
                None,
                t0 + Duration::from_millis(20),
            );
        }

        let assignments = MapAssignments(HashMap::new());
        assert!(
            scheduler
                .find_speculative_tasks(t0 + Duration::from_millis(500), &assignments)
                .is_empty(),
            "must ignore stages whose median duration is below min_threshold"
        );
        Ok(())
    }

    #[tokio::test]
    async fn speculation_backup_finishes_first_cancels_straggler_and_succeeds_stage()
    -> Result<(), Box<dyn std::error::Error>> {
        let mut system = ActorSystem::new();
        let handle = system.spawn::<DriverActor>(test_driver_args("spec-backup-wins")?);
        let mut ctx = ActorContext::new(&handle);

        let mut scheduler = scheduler_with_speculation(Some(SpeculationOptions {
            quantile: 0.75,
            multiplier: 1.5,
            min_threshold: Duration::from_millis(100),
        }))?;
        let session = SessionContext::new();
        let (job_id, _stream) = scheduler.accept_job(
            &mut ctx,
            four_partition_blocking_plan()?,
            session.task_ctx(),
            vec![],
        )?;
        let _ = scheduler.refresh_job(job_id);

        let t0 = Instant::now();
        for p in 0..4 {
            let key = TaskKey {
                job_id,
                stage: 0,
                partition: p,
                attempt: 0,
            };
            scheduler.update_task_at(&key, TaskState::Running, None, None, t0);
        }
        for p in 0..3 {
            let key = TaskKey {
                job_id,
                stage: 0,
                partition: p,
                attempt: 0,
            };
            scheduler.update_task_at(
                &key,
                TaskState::Succeeded,
                None,
                None,
                t0 + Duration::from_millis(150),
            );
        }
        let _ = scheduler.refresh_job(job_id);

        let assignments = MapAssignments(HashMap::new());
        let regions =
            scheduler.find_speculative_tasks(t0 + Duration::from_millis(400), &assignments);
        assert_eq!(regions.len(), 1);

        // Backup attempt 1 starts and finishes first while attempt 0 is still running.
        let backup_key = TaskKey {
            job_id,
            stage: 0,
            partition: 3,
            attempt: 1,
        };
        let orig_key = TaskKey {
            job_id,
            stage: 0,
            partition: 3,
            attempt: 0,
        };
        scheduler.update_task_at(
            &backup_key,
            TaskState::Running,
            None,
            None,
            t0 + Duration::from_millis(405),
        );
        scheduler.update_task_at(
            &backup_key,
            TaskState::Succeeded,
            None,
            None,
            t0 + Duration::from_millis(450),
        );

        let actions = scheduler.refresh_job(job_id);
        // Slower original attempt 0 must be canceled cleanly.
        assert!(
            actions
                .iter()
                .any(|a| matches!(a, JobAction::CancelTask { key } if key == &orig_key)),
            "expected CancelTask for slower attempt 0, got {actions:?}"
        );
        assert_eq!(scheduler.get_task_state(&orig_key), Some(TaskState::Canceled));
        assert_eq!(
            scheduler.get_task_state(&backup_key),
            Some(TaskState::Succeeded)
        );
        // All stage 0 regions must be Succeeded (stage 1 should now be scheduled).
        assert!(
            actions
                .iter()
                .any(|a| matches!(a, JobAction::ScheduleTaskRegion { .. })),
            "downstream stage should be scheduled once all stage 0 partitions succeed"
        );
        let region_idx = scheduler
            .task_region(&backup_key)
            .ok_or("missing task region")?;
        assert!(matches!(
            scheduler.jobs[&job_id].regions[region_idx].state,
            TaskRegionState::Succeeded
        ));
        Ok(())
    }

    #[tokio::test]
    async fn speculation_original_finishes_first_cancels_backup_and_succeeds_stage()
    -> Result<(), Box<dyn std::error::Error>> {
        let mut system = ActorSystem::new();
        let handle = system.spawn::<DriverActor>(test_driver_args("spec-orig-wins")?);
        let mut ctx = ActorContext::new(&handle);

        let mut scheduler = scheduler_with_speculation(Some(SpeculationOptions {
            quantile: 0.75,
            multiplier: 1.5,
            min_threshold: Duration::from_millis(100),
        }))?;
        let session = SessionContext::new();
        let (job_id, _stream) = scheduler.accept_job(
            &mut ctx,
            four_partition_blocking_plan()?,
            session.task_ctx(),
            vec![],
        )?;
        let _ = scheduler.refresh_job(job_id);

        let t0 = Instant::now();
        for p in 0..4 {
            let key = TaskKey {
                job_id,
                stage: 0,
                partition: p,
                attempt: 0,
            };
            scheduler.update_task_at(&key, TaskState::Running, None, None, t0);
        }
        for p in 0..3 {
            let key = TaskKey {
                job_id,
                stage: 0,
                partition: p,
                attempt: 0,
            };
            scheduler.update_task_at(
                &key,
                TaskState::Succeeded,
                None,
                None,
                t0 + Duration::from_millis(150),
            );
        }

        let assignments = MapAssignments(HashMap::new());
        let regions =
            scheduler.find_speculative_tasks(t0 + Duration::from_millis(400), &assignments);
        assert_eq!(regions.len(), 1);

        let backup_key = TaskKey {
            job_id,
            stage: 0,
            partition: 3,
            attempt: 1,
        };
        let orig_key = TaskKey {
            job_id,
            stage: 0,
            partition: 3,
            attempt: 0,
        };
        scheduler.update_task_at(
            &backup_key,
            TaskState::Running,
            None,
            None,
            t0 + Duration::from_millis(405),
        );
        // Original attempt 0 finishes first!
        scheduler.update_task_at(
            &orig_key,
            TaskState::Succeeded,
            None,
            None,
            t0 + Duration::from_millis(420),
        );

        let actions = scheduler.refresh_job(job_id);
        assert!(
            actions
                .iter()
                .any(|a| matches!(a, JobAction::CancelTask { key } if key == &backup_key)),
            "expected CancelTask for slower backup attempt 1, got {actions:?}"
        );
        assert_eq!(
            scheduler.get_task_state(&orig_key),
            Some(TaskState::Succeeded)
        );
        assert_eq!(
            scheduler.get_task_state(&backup_key),
            Some(TaskState::Canceled)
        );
        let region_idx = scheduler
            .task_region(&orig_key)
            .ok_or("missing task region")?;
        assert!(matches!(
            scheduler.jobs[&job_id].regions[region_idx].state,
            TaskRegionState::Succeeded
        ));
        Ok(())
    }

    #[tokio::test]
    async fn speculation_disabled_returns_no_tasks() -> Result<(), Box<dyn std::error::Error>> {
        let mut system = ActorSystem::new();
        let handle = system.spawn::<DriverActor>(test_driver_args("spec-disabled")?);
        let mut ctx = ActorContext::new(&handle);

        let mut scheduler = scheduler_with_speculation(None)?;
        let session = SessionContext::new();
        let (job_id, _stream) = scheduler.accept_job(
            &mut ctx,
            four_partition_blocking_plan()?,
            session.task_ctx(),
            vec![],
        )?;
        let _ = scheduler.refresh_job(job_id);

        let t0 = Instant::now();
        for p in 0..4 {
            let key = TaskKey {
                job_id,
                stage: 0,
                partition: p,
                attempt: 0,
            };
            scheduler.update_task_at(&key, TaskState::Running, None, None, t0);
        }
        for p in 0..3 {
            let key = TaskKey {
                job_id,
                stage: 0,
                partition: p,
                attempt: 0,
            };
            scheduler.update_task_at(
                &key,
                TaskState::Succeeded,
                None,
                None,
                t0 + Duration::from_millis(200),
            );
        }

        let assignments = MapAssignments(HashMap::new());
        assert!(
            scheduler
                .find_speculative_tasks(t0 + Duration::from_secs(10), &assignments)
                .is_empty(),
            "speculation must be a no-op when disabled"
        );
        Ok(())
    }

    #[derive(Debug)]
    struct DummyWriterExec {
        input: Arc<dyn ExecutionPlan>,
        properties: Arc<datafusion::physical_plan::PlanProperties>,
    }

    impl DummyWriterExec {
        fn new(input: Arc<dyn ExecutionPlan>) -> Self {
            let properties = Arc::clone(input.properties());
            Self { input, properties }
        }
    }

    impl datafusion::physical_plan::DisplayAs for DummyWriterExec {
        fn fmt_as(
            &self,
            _t: datafusion::physical_plan::DisplayFormatType,
            f: &mut std::fmt::Formatter,
        ) -> std::fmt::Result {
            write!(f, "DummyWriterExec")
        }
    }

    impl ExecutionPlan for DummyWriterExec {
        fn name(&self) -> &str {
            "DeltaWriterExec"
        }

        fn properties(&self) -> &Arc<datafusion::physical_plan::PlanProperties> {
            &self.properties
        }

        fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
            vec![&self.input]
        }

        fn apply_expressions(
            &self,
            _f: &mut dyn FnMut(
                &Arc<dyn datafusion::physical_expr::PhysicalExpr>,
            ) -> datafusion::common::Result<
                datafusion::common::tree_node::TreeNodeRecursion,
            >,
        ) -> datafusion::common::Result<datafusion::common::tree_node::TreeNodeRecursion> {
            Ok(datafusion::common::tree_node::TreeNodeRecursion::Continue)
        }

        fn with_new_children(
            self: Arc<Self>,
            children: Vec<Arc<dyn ExecutionPlan>>,
        ) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
            Ok(Arc::new(Self::new(Arc::clone(&children[0]))))
        }

        fn execute(
            &self,
            partition: usize,
            context: Arc<datafusion::execution::TaskContext>,
        ) -> datafusion::common::Result<datafusion::physical_plan::SendableRecordBatchStream> {
            self.input.execute(partition, context)
        }
    }

    #[tokio::test]
    async fn write_stage_is_not_speculated() -> Result<(), Box<dyn std::error::Error>> {
        let mut system = ActorSystem::new();
        let handle = system.spawn::<DriverActor>(test_driver_args("spec-write-stage")?);
        let mut ctx = ActorContext::new(&handle);

        let mut scheduler = scheduler_with_speculation(Some(SpeculationOptions {
            quantile: 0.75,
            multiplier: 1.5,
            min_threshold: Duration::from_millis(100),
        }))?;
        let session = SessionContext::new();

        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]));
        let source = MemorySourceConfig::try_new_exec(
            &[vec![], vec![], vec![], vec![]],
            Arc::clone(&schema),
            None,
        )?;
        let sink: Arc<dyn ExecutionPlan> = Arc::new(DummyWriterExec::new(source));
        let repartition = Arc::new(RepartitionExec::try_new(
            sink,
            Partitioning::RoundRobinBatch(4),
        )?);
        let plan: Arc<dyn ExecutionPlan> = Arc::new(CoalescePartitionsExec::new(repartition));

        let (job_id, _stream) = scheduler.accept_job(&mut ctx, plan, session.task_ctx(), vec![])?;
        let _ = scheduler.refresh_job(job_id);

        assert!(
            stage_contains_write_sink(&scheduler.jobs[&job_id].graph.stages()[0].plan),
            "stage 0 containing DeltaWriterExec must be detected as a write stage"
        );

        let t0 = Instant::now();
        for p in 0..4 {
            let key = TaskKey {
                job_id,
                stage: 0,
                partition: p,
                attempt: 0,
            };
            scheduler.update_task_at(&key, TaskState::Running, None, None, t0);
        }
        for p in 0..3 {
            let key = TaskKey {
                job_id,
                stage: 0,
                partition: p,
                attempt: 0,
            };
            scheduler.update_task_at(
                &key,
                TaskState::Succeeded,
                None,
                None,
                t0 + Duration::from_millis(200),
            );
        }

        let assignments = MapAssignments(HashMap::new());
        let regions = scheduler.find_speculative_tasks(t0 + Duration::from_secs(10), &assignments);
        assert!(
            regions.is_empty(),
            "stages containing DataSinkExec must never be speculated, got {regions:?}"
        );
        Ok(())
    }
}
