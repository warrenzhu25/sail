# 第 05 篇：Lakehouse 与存储层——Delta Lake、Iceberg、多 Catalog 与缓存体系

> 现代分析引擎的核心战场在 Lakehouse（湖仓一体）。Sail 没有把 Delta Lake 和 Apache Iceberg 当作简单的外部扫描插件，而是用纯 Rust 构建了支持分布式读写、事务提交、Deletion Vector 与多云 Catalog 凭证托管的完整湖仓存储栈。

---

## 1. 统一多 Catalog 抽象：`sail-catalog` 与 7 大实现

在 `crates/sail-session/src/session_factory/server.rs` 中我们看到，Sail 主动关闭了 DataFusion 默认的 Catalog，转而挂载自研的 **`CatalogManager`**（`crates/sail-catalog/src/manager/mod.rs`）。

### `CatalogManager` 与 `CatalogProvider`

- **`CatalogManager`** 统一管理一个 Session 内的三类对象：
  1. 已注册的多套 `CatalogProvider` 实例（`catalogs: HashMap<Arc<str>, Arc<dyn CatalogProvider>>`）以及当前默认 Catalog / Database；
  2. 临时视图与全局临时视图（`TemporaryViewManager`，位于 `crates/sail-catalog/src/temp_view.rs`）；
  3. 临时函数及对象变更追踪（`CatalogObjectTracker`，位于 `crates/sail-catalog/src/manager/tracker.rs`）。
- **`CatalogProvider`** Trait（`crates/sail-catalog/src/provider/mod.rs`）不仅涵盖标准的 `create_database` / `get_database` / `create_table` / `get_table` / `drop_table` 等 CRUD 操作，还深度融入了 Lakehouse 现代特性：
  - `canonical_namespace`：统一多段命名空间别名（例如 Unity Catalog 将单段 `schema` 规范化为 `[default_catalog, schema]`），防止缓存和凭证路由出现键分裂；
  - `case_insensitive_identifiers`：区分大小写敏感（如 Iceberg REST）与不敏感（如 Unity Catalog）的元信息匹配规则；
  - `vended_credentials_enabled`：声明是否启用 Catalog 下发的临时存储凭证（Vended Credentials）；
  - 湖仓专属提交与规划钩子（`crates/sail-catalog/src/lakehouse.rs`）：如 `ResolveLakehouseTableRequest`、`DeltaRatifiedCommitRequest`、`PublishIcebergTableRequest`、`LakehouseScanPlanningRequest`。

Sail 在 Workspace 中实现了 **7 个开箱即用的 Catalog Crate**：

| Crate | 核心实现结构体 | 适用场景与特点 |
| :--- | :--- | :--- |
| `sail-catalog-memory` | `MemoryCatalogProvider` | 进程内内存 Catalog（`is_session_local() = true`），适合本地开发与测试 |
| `sail-catalog-system` | `SystemCatalogProvider` | 暴露只读系统表（读取 `sail-system-store` 中的会话、作业与配置事件） |
| `sail-catalog-glue` | `GlueCatalogProvider` | 对接 AWS Glue Data Catalog（基于 `aws-sdk-glue`） |
| `sail-catalog-hms` | `HmsCatalogProvider` | 对接传统 Apache Hive Metastore（基于 `sail-thrift` + `sail-common-hms`） |
| `sail-catalog-iceberg` | `IcebergRestCatalogProvider` | 对接标准 Apache Iceberg REST Catalog（含 OAuth2、Scan Planning、Vended Credentials） |
| `sail-catalog-unity` | `UnityCatalogProvider` | 对接 Databricks Unity Catalog（含 Delta 托管提交与临时凭证下发） |
| `sail-catalog-onelake` | `OneLakeCatalogProvider` | 对接 Microsoft Fabric OneLake Catalog |

---

## 2. 分布式原生 Delta Lake 引擎：`sail-delta-lake`

打开 `crates/sail-delta-lake/src/lib.rs` 与 `physical_plan/mod.rs`，你会发现 Sail 并没有简单套壳 `delta-rs` 的单机扫描器，而是把 Delta 协议的**读、写、更新、删除、合并与表维护**全部拆解成了可分布式并行执行的 DataFusion `ExecutionPlan` 算子！

```text
Delta 表分布式读取与写回流水线 (crates/sail-delta-lake/src/physical_plan/)

[读路径]
DeltaDiscoveryExec (发现 _delta_log JSON / Checkpoint 文件)
        |
        v
DeltaLogReplayExec (分布式并行重放 Add/Remove Action，支持元数据统计裁剪)
        |
        v
DeltaScanByAddsExec (按活跃 Add 文件列表并行扫描 Parquet，自动应用 Deletion Vector 过滤)

[写 / MERGE / DELETE / UPDATE 路径]
输入流 ---> DeltaWriterExec (并行写新 Parquet 文件，输出 Add Action 批次)
       \--> DeletionVectorRowsWriterExec (MOR 模式并行写 Deletion Vector 位置删除文件)
       \--> DeltaRemoveActionsExec (生成逻辑删除的 Remove Action 批次)
        |
        v (汇聚到单分区)
DeltaCommitExec (基于 LogStore 执行乐观并发控制 OCC，原子提交新版本 JSON / Catalog Ratified Commit)
```

这套全算子化设计（由 `DeltaPhysicalPlanner` 在 `crates/sail-delta-lake/src/physical_plan/planner/` 中编排，覆盖 `plan_delete`、`plan_delete_mor`、`plan_update`、`plan_merge`、`plan_merge_mor`）带来了巨大优势：
- **百万文件级大表不 OOM**：Delta Log 重放（`DeltaLogReplayExec`）本身就是分布式执行的，不再受限于单台 Driver 内存；
- **完整支持现代 Delta 特性**：包含 Deletion Vector（Copy-on-Write 与 Merge-on-Read 两种模式）、Change Data Feed（`change_data_feed/`）、Liquid Clustering（`clustering/`）、`DeltaMetadataStatsExec`（`DeltaMetadataAggregateRewriter` 支持 `COUNT(*)` 直接走元数据秒出）、`DeltaOptimizeRewriteExec`（`OPTIMIZE` 小文件合并）与 `DeltaMaintenanceExec`（`VACUUM`）；
- **双层快照缓存**：通过 `DeltaSnapshotCache`（跨查询缓存已解析快照）与 `DeltaTableCache`（会话扩展）显著降低重复读表时的对象存储 LIST/GET 延迟。

---

## 3. 原生 Apache Iceberg 引擎：`sail-iceberg`

与 Delta 类似，`crates/sail-iceberg` 也采用了完全算子化的原生架构：

- **规范与元数据层**（`spec/` & `table/`）：完整实现了 Iceberg Schema、Partition Spec / Transform（`identity`、`bucket`、`truncate`、`year/month/day/hour`）、Sort Order、Snapshot、View Metadata 以及 `IcebergMetadataCache`。
- **分布式读取算子**（`physical_plan/`）：
  - `IcebergDiscoveryExec`：解析表快照与 Manifest List；
  - `IcebergManifestScanExec`：分布式并行扫描 Manifest 文件并基于分区与列统计做裁剪；
  - `IcebergScanByDataFilesExec`：按数据文件并行读取，并合并位置删除（Positional Delete）与等值删除（Equality Delete）文件。
- **事务与写入层**（`operations/` & `wap.rs`）：提供 `Transaction`、`IcebergWriter`、Schema Evolution（`schema_evolution/`）、Row Lineage、以及 Write-Audit-Publish（`wap.rs`）分支写入能力，由 `IcebergPhysicalPlanner` 统一接入 `ExtensionQueryPlanner`。

---

## 4. 对象存储路由与多层缓存：`sail-object-store` 与 `sail-cache`

云原生湖仓查询的性能瓶颈往往在对象存储 I/O（S3 / GCS / Azure Blob / HDFS / HTTP / Hugging Face）。Sail 在存储底座上做了两层非常扎实的工程建设：

### 4.1 动态对象存储与 Vended Credentials：`sail-object-store`

在 `crates/sail-object-store/src/registry.rs` 中，**`DynamicObjectStoreRegistry`** 实现了 DataFusion 的 `ObjectStoreRegistry` Trait，具备以下能力：
- **按需懒加载与装饰器链**（`layers/`）：首次访问某个 `s3://bucket`、`gs://bucket`、`abfs://...`、`hdfs://...` 或 `hf://...`（`HuggingFaceObjectStore`）时动态构建底层 `ObjectStore`，并按需包裹 `LazyObjectStore`、`LoggingObjectStore`、`RuntimeAwareObjectStore`（确保网络 I/O 跑在专用 I/O Tokio Runtime 上，不抢占计算线程）以及 `RuntimeAwareMultipartStore`。
- **前缀路由与临时凭证托管**（`vended/`）：当 Iceberg REST 或 Unity Catalog 为某张表下发临时凭证（如 AWS STS / Azure SAS）时，`VendedObjectStores` 会通过 **`PrefixRoutingObjectStore`** 在同一 Bucket 下按表路径前缀精准路由到对应的凭证实例。在分布式集群模式下，`vended/worker.rs` 支持 Worker 按需向 Driver 拉取并刷新该会话的临时存储凭证，彻底避免把长期静态密钥暴露给所有计算节点。
- **会话隔离回退**（`AmbientObjectStoreFallback`）：子会话可以继承父会话的环境存储，而不会泄露各自的 Vended Credentials 路由表。

### 4.2 四维 `Moka` 缓存与远程 Checkpoint：`sail-cache`

打开 `crates/sail-cache/src/`，Sail 基于高性能并发缓存库 `moka` 构建了四类细粒度缓存，并在 `scope.rs` 中提供作用域感知与自动失效（`ListingCacheGuard` / `ListingCacheInvalidation`）：

1. **`MokaFileListingCache`**（`file_listing_cache.rs`）：缓存对象存储目录 `list()` 结果，并在写表/DDL 后自动失效对应前缀；
2. **`MokaFileMetadataCache`**（`file_metadata_cache.rs`）：缓存 Parquet Footer 等文件级元数据（配合 `ScopedParquetMetadataFetcher`）；
3. **`MokaFileRangeCache`**（`file_range_cache.rs`）：缓存热数据的字节区间（Byte Range），配合 `ScopedParquetFileReaderFactory` 直接减少云存储 GET 请求；
4. **`MokaFileStatisticsCache`**（`file_statistics_cache.rs`）：缓存文件级列统计信息，加速重复规划阶段的代价估算与裁剪。

此外，`crates/sail-cache/src/remote_checkpoint.rs` 中的 **`RemoteCheckpointRegistry`** 维护了 `df.checkpoint()` 写入的远程检查点文件元数据（`RemoteCheckpointDescriptor` / `RemoteCheckpointPartition`），确保会话结束后及时回收临时存储。

---

## 本篇小结

- `sail-catalog` 通过 `CatalogManager` + `CatalogProvider` 统一屏蔽了 Memory、System、Glue、HMS、Iceberg REST、Unity、OneLake 七种元信息后端。
- `sail-delta-lake` 与 `sail-iceberg` 均采用“元数据发现 -> 并行日志/清单重放 -> 并行扫描/写入 -> 原子提交”的全算子化架构，原生适配分布式执行。
- `sail-object-store` 解决了多云存储懒加载、I/O 运行时隔离与分布式 Vended Credentials 路由；`sail-cache` 则通过四类 `Moka` 缓存把云存储元数据与热数据延迟压到最低。

下一篇也是系列最后一篇，我们将剖析 Sail 独树一帜的进程内 `PyO3` Python UDF 执行机制，并给出一份面向源码贡献者的二次开发切入点实战地图。
