// SPDX-License-Identifier: Apache-2.0

use std::collections::BTreeMap;

use datafusion::arrow::array::RecordBatch;
use serde::Serialize;

use super::{InspectionState, timestamp_micros};
use crate::spec::inspection::files_schema;
use crate::spec::{DeltaError, DeltaResult};

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct FileRow<'a> {
    path: &'a str,
    size: i64,
    modification_time: i64,
    data_change: bool,
    partition_values: BTreeMap<&'a str, Option<&'a str>>,
    num_records: Option<i64>,
    stats: Option<&'a str>,
}

fn parse_num_records(stats: Option<&str>) -> Option<i64> {
    let stats = stats?;
    let value: serde_json::Value = serde_json::from_str(stats).ok()?;
    value.get("numRecords")?.as_i64()
}

pub(super) fn batch(state: &InspectionState) -> DeltaResult<RecordBatch> {
    let schema = files_schema();
    let adds = state.snapshot.adds();
    if adds.is_empty() {
        return Ok(RecordBatch::new_empty(schema));
    }
    let mut sorted: Vec<_> = adds.iter().collect();
    sorted.sort_by(|a, b| a.path.cmp(&b.path));
    let rows = sorted
        .into_iter()
        .map(|add| {
            let partition_values = add
                .partition_values
                .iter()
                .map(|(k, v)| (k.as_str(), v.as_deref()))
                .collect();
            Ok(FileRow {
                path: &add.path,
                size: add.size,
                modification_time: timestamp_micros(add.modification_time)?,
                data_change: add.data_change,
                partition_values,
                num_records: parse_num_records(add.stats.as_deref()),
                stats: add.stats.as_deref(),
            })
        })
        .collect::<DeltaResult<Vec<_>>>()?;
    serde_arrow::to_record_batch(schema.fields(), &rows).map_err(DeltaError::generic_err)
}
