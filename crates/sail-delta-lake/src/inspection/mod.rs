// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::array::RecordBatch;
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::{DataFusionError, Result, plan_err};
use datafusion::datasource::{MemTable, provider_as_source};
use datafusion::logical_expr::TableSource;
use sail_catalog::manager::CatalogManager;
use sail_common_datafusion::datasource::SourceInfo;
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_data_source::options::ResolveOptions;

mod detail;
mod files;
mod history;

use crate::DeltaLakeSource;
use crate::delta_log::LogStoreRef;
use crate::options::r#gen::DeltaReadOptions;
use crate::snapshot::DeltaSnapshot;
use crate::spec::inspection::DeltaInspectionType;
use crate::spec::{DeltaError, DeltaResult};
use crate::table::{DeltaPinAccess, load_delta_read_state};

pub(crate) struct InspectionState {
    snapshot: Arc<DeltaSnapshot>,
    log_store: LogStoreRef,
    table_name: Option<String>,
}

pub(crate) async fn load_state(
    ctx: &dyn Session,
    info: SourceInfo,
    kind: DeltaInspectionType,
) -> Result<InspectionState> {
    let table_name = match &info.lakehouse_table {
        Some(table) => Some(
            ctx.extension::<CatalogManager>()?
                .resolve_fully_qualified_object_name(&table.catalog_table)
                .map_err(|error| DataFusionError::External(Box::new(error)))?
                .join("."),
        ),
        None => None,
    };
    let table_url = DeltaLakeSource::parse_table_url(ctx, info.paths).await?;
    let mut options = DeltaReadOptions::resolve(ctx, info.options)?;
    if !matches!(kind, DeltaInspectionType::Files)
        && (options.version_as_of.is_some() || options.timestamp_as_of.is_some())
    {
        return plan_err!("time travel is not supported for DESCRIBE DETAIL or DESCRIBE HISTORY");
    }
    // Inspection needs table state rather than a data-read mode.
    options.metadata_as_data_read = false;
    options.read_change_feed = false;
    // DETAIL and FILES need active files; HISTORY reads commit logs directly.
    let metadata_only = matches!(kind, DeltaInspectionType::History);
    // Reuse the read path so catalog-ratified, unpublished commits participate in the snapshot.
    let (snapshot, log_store, _) = load_delta_read_state(
        ctx,
        table_url,
        None,
        options,
        metadata_only,
        false,
        info.lakehouse_table,
        DeltaPinAccess::None,
    )
    .await?;
    Ok(InspectionState {
        snapshot,
        log_store,
        table_name,
    })
}

pub(crate) async fn record_batch(
    state: &InspectionState,
    kind: DeltaInspectionType,
    history_limit: Option<usize>,
) -> Result<RecordBatch> {
    Ok(match kind {
        DeltaInspectionType::Detail => detail::batch(state).await?,
        DeltaInspectionType::History => history::batch(state, history_limit).await?,
        DeltaInspectionType::Files => files::batch(state)?,
    })
}

/// Build an in-memory DataFusion [`TableProvider`] for a Delta Lake metadata inspection
/// relation (`.history`, `.detail`, or `.files`) pinned to a single reconciled snapshot.
pub async fn create_inspection_table(
    ctx: &dyn Session,
    info: SourceInfo,
    kind: DeltaInspectionType,
    history_limit: Option<usize>,
) -> Result<Arc<dyn TableProvider>> {
    let state = load_state(ctx, info, kind).await?;
    let batch = record_batch(&state, kind, history_limit).await?;
    Ok(Arc::new(MemTable::try_new(
        batch.schema(),
        vec![vec![batch]],
    )?))
}

pub(crate) fn memory_source(batch: RecordBatch) -> Result<Arc<dyn TableSource>> {
    // The immutable batch pins one reconciled snapshot. The shared memory-source codec handles
    // projection, filtering, joins, and worker transport without a format-specific physical node.
    Ok(provider_as_source(Arc::new(MemTable::try_new(
        batch.schema(),
        vec![vec![batch]],
    )?)))
}

fn timestamp_micros(millis: i64) -> DeltaResult<i64> {
    millis
        .checked_mul(1_000)
        .ok_or_else(|| DeltaError::generic("Delta timestamp exceeds microsecond range"))
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use std::collections::HashMap;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU64, Ordering};

    use datafusion::arrow::array::{
        Array, BooleanArray, Int32Array, Int64Array, ListArray, MapArray, StringArray,
        TimestampMicrosecondArray,
    };
    use datafusion::prelude::{SessionContext, col};
    use object_store::local::LocalFileSystem;
    use sail_common_datafusion::datasource::{OptionLayer, SourceInfo};
    use sail_common_datafusion::lakerelation::{
        LakeRelationAccess, LakeRelationProvider, LakeRelationResolution, LakeRelationTimeTravel,
    };
    use sail_common_datafusion::lakesource::LakeSource;
    use url::Url;

    use super::*;
    use crate::delta_log::{StorageConfig, default_logstore};
    use crate::spec::inspection::{detail_schema, files_schema, history_schema};
    use crate::spec::{
        Add, CommitAction, DataType, DeltaOperation, Metadata, Protocol, Remove, SaveMode,
        StructField, StructType,
    };
    use crate::transaction::{CommitBuilder, CommitProperties};

    struct TempDeltaDir {
        path: PathBuf,
    }

    impl TempDeltaDir {
        fn new(prefix: &str) -> Self {
            static COUNTER: AtomicU64 = AtomicU64::new(0);
            let id = COUNTER.fetch_add(1, Ordering::Relaxed);
            let path = std::env::temp_dir().join(format!(
                "sail_delta_inspection_{prefix}_{}_{id}",
                std::process::id()
            ));
            let _ = std::fs::remove_dir_all(&path);
            std::fs::create_dir_all(&path).unwrap();
            Self { path }
        }

        fn url(&self) -> Url {
            Url::from_directory_path(&self.path).unwrap()
        }
    }

    impl Drop for TempDeltaDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.path);
        }
    }

    fn make_add(
        path: &str,
        part: &str,
        size: i64,
        modification_time: i64,
        num_records: i64,
    ) -> Add {
        Add {
            path: path.to_string(),
            partition_values: HashMap::from([("part".to_string(), Some(part.to_string()))]),
            size,
            modification_time,
            data_change: true,
            stats: Some(format!(r#"{{"numRecords":{num_records}}}"#)),
            ..Add::default()
        }
    }

    fn source_info(url: &Url, options: Vec<(String, String)>) -> SourceInfo {
        SourceInfo {
            paths: vec![url.to_string()],
            lakehouse_table: None,
            schema: None,
            constraints: Default::default(),
            partition_by: vec![],
            bucket_by: None,
            sort_order: vec![],
            options: if options.is_empty() {
                vec![]
            } else {
                vec![OptionLayer::OptionList { items: options }]
            },
            read_case_sensitive: false,
            snapshot_pins: None,
        }
    }

    async fn setup_multi_commit_table(dir: &TempDeltaDir) -> Result<(SessionContext, Url)> {
        let url = dir.url();
        let fs = Arc::new(LocalFileSystem::new_with_prefix(&dir.path).unwrap());
        let root_fs = Arc::new(LocalFileSystem::new());
        let log_store = default_logstore(fs, root_fs.clone(), &url, &StorageConfig);

        let protocol = Protocol::new(1, 2, None, None);
        let schema = StructType::try_new([
            StructField::not_null("id", DataType::LONG),
            StructField::nullable("part", DataType::STRING),
        ])?;
        let metadata = Metadata::try_new(
            Some("test_delta_table".to_string()),
            Some("inspection test table".to_string()),
            schema,
            vec!["part".to_string()],
            1_700_000_000_000,
            HashMap::from([("delta.appendOnly".to_string(), "false".to_string())]),
        )?;

        // Commit 0: CREATE TABLE with 1 initial file
        let add0 = make_add("part=a/part-0000.parquet", "a", 1024, 1_700_000_001_000, 10);
        CommitBuilder::from(CommitProperties::default().with_operation_metrics(HashMap::from([
            ("numFiles".to_string(), serde_json::json!(1)),
            ("numOutputRows".to_string(), serde_json::json!(10)),
        ])))
        .with_actions(vec![
            CommitAction::Protocol(protocol.clone()),
            CommitAction::Metadata(metadata.clone()),
            CommitAction::Add(add0.clone()),
        ])
        .build(
            None,
            log_store.clone(),
            DeltaOperation::Create {
                mode: SaveMode::ErrorIfExists,
                location: url.to_string(),
                protocol: Box::new(protocol),
                metadata: Box::new(metadata),
            },
        )
        .await?;

        // Commit 1: WRITE (Append) adding 2 files
        let add1 = make_add("part=a/part-0001.parquet", "a", 2048, 1_700_000_002_000, 20);
        let add2 = make_add("part=b/part-0002.parquet", "b", 512, 1_700_000_003_000, 5);
        let snap0 = DeltaSnapshot::try_new(
            log_store.as_ref(),
            crate::snapshot::DeltaSnapshotConfig::default(),
            Some(0),
            None,
        )
        .await?;
        CommitBuilder::from(CommitProperties::default().with_operation_metrics(HashMap::from([
            ("numFiles".to_string(), serde_json::json!(2)),
            ("numOutputRows".to_string(), serde_json::json!(25)),
        ])))
        .with_actions(vec![CommitAction::Add(add1), CommitAction::Add(add2)])
        .build(
            Some(Arc::new(snap0)),
            log_store.clone(),
            DeltaOperation::Write {
                mode: SaveMode::Append,
                partition_by: Some(vec!["part".to_string()]),
                predicate: None,
                overwrite_scope: None,
            },
        )
        .await?;

        // Commit 2: WRITE removing part-0000 and adding part-0003
        let remove0 = Remove {
            path: add0.path,
            data_change: true,
            deletion_timestamp: Some(1_700_000_004_000),
            ..Remove::default()
        };
        let add3 = make_add("part=b/part-0003.parquet", "b", 4096, 1_700_000_004_000, 40);
        let snap1 = DeltaSnapshot::try_new(
            log_store.as_ref(),
            crate::snapshot::DeltaSnapshotConfig::default(),
            Some(1),
            None,
        )
        .await?;
        CommitBuilder::from(CommitProperties::default().with_operation_metrics(HashMap::from([
            ("numAddedFiles".to_string(), serde_json::json!(1)),
            ("numRemovedFiles".to_string(), serde_json::json!(1)),
        ])))
        .with_actions(vec![CommitAction::Remove(remove0), CommitAction::Add(add3)])
        .build(
            Some(Arc::new(snap1)),
            log_store.clone(),
            DeltaOperation::Write {
                mode: SaveMode::Overwrite,
                partition_by: Some(vec!["part".to_string()]),
                predicate: Some("part = 'a'".to_string()),
                overwrite_scope: None,
            },
        )
        .await?;

        let ctx = SessionContext::new();
        ctx.runtime_env()
            .register_object_store(&Url::parse("file:///").unwrap(), root_fs);
        Ok((ctx, url))
    }

    #[test]
    fn delta_lake_source_resolves_inspection_relations() {
        let source = Arc::new(DeltaLakeSource);
        assert!(source.clone().relation_provider().is_some());

        let expected = [
            ("HISTORY", "history", LakeRelationTimeTravel::Unsupported),
            ("detail", "detail", LakeRelationTimeTravel::Unsupported),
            ("Files", "files", LakeRelationTimeTravel::Supported),
        ];
        for (input, canonical, time_travel) in expected {
            let LakeRelationResolution::Supported(rel) = source.resolve_relation(input) else {
                unreachable!("expected Supported for {input}");
            };
            assert_eq!(rel.name(), canonical);
            assert_eq!(rel.access(), LakeRelationAccess::MetadataRead);
            assert_eq!(rel.time_travel(), time_travel);
        }
        assert_eq!(
            source.resolve_relation("unknown_meta"),
            LakeRelationResolution::Unrecognized
        );
    }

    #[tokio::test]
    async fn inspection_history_detail_and_files_against_local_delta_table() -> Result<()> {
        let dir = TempDeltaDir::new("multi_commit");
        let (ctx, url) = setup_multi_commit_table(&dir).await?;
        let state = ctx.state();

        // 1. Verify `.history`
        let history_table = create_inspection_table(
            &state,
            source_info(&url, vec![]),
            DeltaInspectionType::History,
            None,
        )
        .await?;
        assert_eq!(history_table.schema(), history_schema());
        let history_batches = ctx
            .read_table(history_table)?
            .select_columns(&[
                "version",
                "timestamp",
                "operation",
                "operationParameters",
                "operationMetrics",
            ])?
            .sort(vec![col("version").sort(false, false)])?
            .collect()
            .await?;
        assert_eq!(history_batches.len(), 1);
        let hb = &history_batches[0];
        assert_eq!(hb.num_rows(), 3);
        let versions = hb.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(versions.values(), &[2, 1, 0]);
        let timestamps = hb
            .column(1)
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .unwrap();
        assert!(timestamps.value(0) > timestamps.value(1));
        assert!(timestamps.value(1) > timestamps.value(2));
        let ops = hb.column(2).as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(ops.value(0), "WRITE");
        assert_eq!(ops.value(1), "WRITE");
        assert_eq!(ops.value(2), "CREATE TABLE");
        assert!(hb.column(3).as_any().downcast_ref::<MapArray>().is_some());
        assert!(hb.column(4).as_any().downcast_ref::<MapArray>().is_some());

        // Verify history limit
        let limited_history = create_inspection_table(
            &state,
            source_info(&url, vec![]),
            DeltaInspectionType::History,
            Some(2),
        )
        .await?;
        let limited_batches = ctx
            .read_table(limited_history)?
            .select_columns(&["version"])?
            .sort(vec![col("version").sort(false, false)])?
            .collect()
            .await?;
        let limited_versions = limited_batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(limited_versions.values(), &[2, 1]);

        // 2. Verify `.detail`
        let detail_table = create_inspection_table(
            &state,
            source_info(&url, vec![]),
            DeltaInspectionType::Detail,
            None,
        )
        .await?;
        assert_eq!(detail_table.schema(), detail_schema());
        let detail_batches = ctx
            .read_table(detail_table)?
            .select_columns(&[
                "format",
                "id",
                "name",
                "location",
                "createdAt",
                "lastModified",
                "partitionColumns",
                "numFiles",
                "sizeInBytes",
                "minReaderVersion",
                "minWriterVersion",
            ])?
            .collect()
            .await?;
        assert_eq!(detail_batches.len(), 1);
        let db = &detail_batches[0];
        assert_eq!(db.num_rows(), 1);
        assert_eq!(
            db.column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .value(0),
            "delta"
        );
        assert!(
            !db.column(1)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .value(0)
                .is_empty()
        );
        assert_eq!(
            db.column(2)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .value(0),
            "test_delta_table"
        );
        assert_eq!(
            db.column(3)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .value(0),
            url.as_str().trim_end_matches('/')
        );
        assert_eq!(
            db.column(4)
                .as_any()
                .downcast_ref::<TimestampMicrosecondArray>()
                .unwrap()
                .value(0),
            1_700_000_000_000_000
        );
        assert!(
            db.column(5)
                .as_any()
                .downcast_ref::<TimestampMicrosecondArray>()
                .unwrap()
                .value(0)
                > 0
        );
        let part_cols = db.column(6).as_any().downcast_ref::<ListArray>().unwrap();
        let part_vals = part_cols.value(0);
        assert_eq!(
            part_vals
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .value(0),
            "part"
        );
        assert_eq!(
            db.column(7)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0),
            3
        );
        assert_eq!(
            db.column(8)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0),
            2048 + 512 + 4096
        );
        assert_eq!(
            db.column(9)
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap()
                .value(0),
            1
        );
        assert_eq!(
            db.column(10)
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap()
                .value(0),
            2
        );

        // 3. Verify `.files`
        let files_table = create_inspection_table(
            &state,
            source_info(&url, vec![]),
            DeltaInspectionType::Files,
            None,
        )
        .await?;
        assert_eq!(files_table.schema(), files_schema());
        let file_batches = ctx
            .read_table(files_table)?
            .select_columns(&[
                "path",
                "size",
                "modificationTime",
                "dataChange",
                "partitionValues",
                "numRecords",
                "stats",
            ])?
            .sort(vec![col("path").sort(true, false)])?
            .collect()
            .await?;
        assert_eq!(file_batches.len(), 1);
        let fb = &file_batches[0];
        assert_eq!(fb.num_rows(), 3);
        let paths = fb.column(0).as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(
            (0..3).map(|i| paths.value(i)).collect::<Vec<_>>(),
            vec![
                "part=a/part-0001.parquet",
                "part=b/part-0002.parquet",
                "part=b/part-0003.parquet",
            ]
        );
        let sizes = fb.column(1).as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(sizes.values(), &[2048, 512, 4096]);
        let mod_times = fb
            .column(2)
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .unwrap();
        assert_eq!(
            mod_times.values(),
            &[
                1_700_000_002_000_000,
                1_700_000_003_000_000,
                1_700_000_004_000_000,
            ]
        );
        let data_changes = fb
            .column(3)
            .as_any()
            .downcast_ref::<BooleanArray>()
            .unwrap();
        assert!(data_changes.value(0) && data_changes.value(1) && data_changes.value(2));
        assert!(fb.column(4).as_any().downcast_ref::<MapArray>().is_some());
        let num_records = fb.column(5).as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(num_records.values(), &[20, 5, 40]);
        let stats_col = fb.column(6).as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(stats_col.value(0), r#"{"numRecords":20}"#);

        // 4. Verify `.files` time travel to version 0 sees only the initial file
        let files_v0 = create_inspection_table(
            &state,
            source_info(&url, vec![("versionAsOf".to_string(), "0".to_string())]),
            DeltaInspectionType::Files,
            None,
        )
        .await?;
        let v0_batches = ctx
            .read_table(files_v0)?
            .select_columns(&["path", "numRecords"])?
            .collect()
            .await?;
        assert_eq!(v0_batches[0].num_rows(), 1);
        assert_eq!(
            v0_batches[0]
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .value(0),
            "part=a/part-0000.parquet"
        );
        assert_eq!(
            v0_batches[0]
                .column(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0),
            10
        );

        // 5. Verify time travel on `.detail` and `.history` is rejected
        for unsupported in [DeltaInspectionType::Detail, DeltaInspectionType::History] {
            let err = create_inspection_table(
                &state,
                source_info(&url, vec![("versionAsOf".to_string(), "0".to_string())]),
                unsupported,
                None,
            )
            .await;
            assert!(err.is_err(), "expected time travel error for {unsupported:?}");
        }

        // 6. Verify LakeRelationProvider::create_relation wiring on DeltaLakeSource
        let lake_source = DeltaLakeSource;
        for name in ["history", "detail", "files"] {
            let LakeRelationResolution::Supported(rel) = lake_source.resolve_relation(name) else {
                return plan_err!("expected Supported for {name}");
            };
            let table_source = lake_source
                .create_relation(&state, source_info(&url, vec![]), rel)
                .await?;
            let expected_schema = match name {
                "history" => history_schema(),
                "detail" => detail_schema(),
                "files" => files_schema(),
                _ => unreachable!(),
            };
            assert_eq!(table_source.schema(), expected_schema);
        }

        Ok(())
    }
}
