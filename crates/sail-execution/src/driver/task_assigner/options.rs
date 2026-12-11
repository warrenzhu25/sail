// SPDX-License-Identifier: Apache-2.0

use crate::driver::DriverOptions;

#[readonly::make]
pub struct TaskAssignerOptions {
    pub worker_task_slots: usize,
    pub worker_max_count: usize,
    pub cache_aware_assignment: bool,
}

#[cfg(test)]
impl TaskAssignerOptions {
    pub(super) fn new(worker_task_slots: usize, worker_max_count: usize) -> Self {
        Self {
            worker_task_slots,
            worker_max_count,
            cache_aware_assignment: true,
        }
    }

    pub(super) fn with_cache_aware_assignment(mut self, enabled: bool) -> Self {
        self.cache_aware_assignment = enabled;
        self
    }
}

impl From<&DriverOptions> for TaskAssignerOptions {
    fn from(options: &DriverOptions) -> Self {
        Self {
            worker_task_slots: options.worker_task_slots,
            worker_max_count: options.worker_max_count,
            cache_aware_assignment: true,
        }
    }
}
