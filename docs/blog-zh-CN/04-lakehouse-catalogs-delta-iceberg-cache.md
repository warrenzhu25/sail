# 04 统一 Lakehouse 生态：全算子化 Delta/Iceberg、七种 Catalog 与四层 Moka 缓存

一个分布式查询引擎在单机跑分上快十倍并不难，真正决定它能否走进企业核心生产环境的，是 **Lakehouse（湖仓一体）生态底座**：能不能直接读写公司数据湖里的 Delta Lake 和 Apache Iceberg 表？能不能无缝接入 AWS Glue（亚马逊云托管元数据目录）、Hive Metastore（Apache Hive 元数据服务，简称 HMS）、Databricks Unity Catalog（统一湖仓治理目录）和 Microsoft OneLake（微软 Fabric 统一数据湖）？以及，当一张表在 S3 上躺着 1 万个 Parquet 文件时，引擎会不会把好不容易省下来的计算时间全挥霍在对象存储的网络往返延迟上？

LakeSail 在这一层投入了极高的工程密度：用 100% 纯 Rust 从零构建了 **全算子化分布式 Delta/Iceberg 引擎 + 统一七种 Catalog 抽象 + 分布式临时凭证托管（Vended Credentials）+ 四层 `Moka` 对象存储缓存**，彻底告别了传统 Spark 令人抓狂的“JAR 包依赖地狱”。

---

## 一、前置背景知识：先算清对象存储与湖仓的物理账

### 1. 为什么不能直接把 Parquet 文件扔进 S3 目录当表用？

早期数据湖确实是这么干的，但很快会撞上三堵墙：
- **并发写入损坏**：任务 A 正在往 `s3://bucket/orders/` 写 100 个文件，写到第 50 个时任务 B 开始读，读到一半脏数据；如果任务 A 第 60 个文件失败，目录里会留下一堆垃圾半成品。
- **更新与删除成本极高**：业务要按 GDPR（欧盟《通用数据保护条例》，赋予用户数据删除权）法规删掉 1 个用户的 3 条记录，难道要把包含这 3 条记录的 500 MB Parquet 文件整份重写一遍吗？
- **Schema 演进与时间旅行缺失**：加一列、改列名、或者想回滚到昨晚 12 点的数据版本，裸目录束手无策。

**Delta Lake** 和 **Apache Iceberg** 本质上都是 **贴在不可变 Parquet 文件堆外面的事务账本**：
- **Delta Lake** 通过 `_delta_log/` 目录下的 20 位补零顺序编号 JSON 日志（`00000000000000000000.json`、`00000000000000000001.json`）和周期性 Parquet Checkpoint 文件，记录每次提交新增（`Add`）和逻辑删除（`Remove`）了哪些文件；结合 **Deletion Vector**（行级位图删除向量），更新/删除只需写一个极小的位图文件而无需重写原 Parquet。
- **Apache Iceberg** 则维护一棵清晰的四层不可变元数据树：`metadata.json（内含 snapshots）→ Manifest List（清单列表）→ Manifest（文件清单与列级统计）→ Data Files / Delete Files（位置删除与等值删除文件）`。

两者的共同点是让廉价的对象存储瞬间拥有了数据库的 **ACID（原子性、一致性、隔离性、持久性）事务、乐观并发控制（OCC）、时间旅行（Time Travel）和行级变更** 能力。

### 2. Catalog（元数据目录）与存储凭证分发

全公司可能有几万张表分布在几十个云存储桶里。当用户写 `SELECT * FROM prod.sales.orders` 时，**Catalog** 负责回答三个问题：这张表在哪（Location）、当前最新合法快照版本是谁（原子提交指针）、以及当前用户有没有权限读。

现代云原生 Catalog（如 Databricks Unity Catalog、Apache Iceberg REST [基于 HTTP 的标准接口协议] Catalog）更进一步引入了 **Vended Credentials（临时存储凭证分发）**：计算集群不再需要在所有 Worker 环境变量里写死一把权限过大的永久 AWS Access Key，而是由 Catalog 在鉴权通过后，按表动态下发短时效、仅限该表路径前缀的临时凭证（如 AWS STS [安全令牌服务] Token 或 Azure SAS [共享访问签名] Token）。

### 3. 对象存储延迟账本：为什么缓存决定生死？

云对象存储（S3 / GCS / Cloudflare R2 [免出口流费对象存储]）吞吐极高、价格极低，但单次请求的 **网络往返延迟（RTT）高达 20~80 毫秒**。我们来算一笔极其现实的账：

假设一张**裸 Parquet 目录**表有 **5,000 个 Parquet 文件**（Delta 和 Iceberg 通过事务日志/Manifest 清单本身就免去了数据目录 `LIST`）：
- 每次查询如果没有缓存，先做目录列举（`LIST`，每次最多返回 1,000 个对象）需要 **5 次** 串行请求（约 250 ms）；
- 读取每个 Parquet 文件尾部的 Footer 元数据，如果采用传统两步探测（先读最后 8 字节拿长度，再发第二次 `GET` 拉 Footer），5,000 个文件就是 **10,000 次** `GET` 请求——按 64 路并发计算需要约 157 轮，每轮 20~80 ms，光元数据探查就要花掉 **3~12.5 秒**；
- 借助对象存储后缀范围请求（`Range: bytes=-N`）实现 **乐观尾部探测**（Sail 默认 `parquet.metadata_size_hint = 512 KiB`，可将每个文件压缩为 1 次 `GET`，但冷缓存时 5,000 个文件也会产生约 2.44 GiB 的乐观尾部读取流量，且小于 512 KiB 的小文件会被整文件读入），再配合 **四层缓存**，第二次及后续查询对 Delta/Iceberg 表可降为 **O(1) 次版本探测请求**，元数据耗时从数秒骤降至毫秒级！

---

## 二、现有方案痛点 vs LakeSail 纯 Rust 湖仓栈

在传统 Spark 及混合加速器（Comet / Auron）体系里，接入 Lakehouse 往往意味着运维人员最头疼的 **“JAR Hell（依赖地狱）”**：Delta Connector、Iceberg Runtime、AWS Glue SDK（软件开发工具包）、Hadoop S3A、Guava、Jackson 的版本号只要有一个对不上，作业启动直接 `NoSuchMethodError` 或 `ClassNotFoundException`。

| 对比维度 | 原生 Spark / 混合加速器 | LakeSail（Sail 纯 Rust 湖仓栈） |
| :--- | :--- | :--- |
| Delta / Iceberg 读写 | 依赖各自的外部 Java JAR 插件 | 原生全算子化实现（`sail-delta-lake`、`sail-iceberg`） |
| 多 Catalog 接入 | 需分别打包 Glue / HMS / Unity 插件 | 统一 `sail-catalog` 抽象，开箱内置 **7 大 Catalog** |
| 对象存储底座 | Hadoop FileSystem（S3A / ABFS [微软云存储协议] / GCS） | 纯 Rust `object_store`，原生异步 I/O 运行时隔离 |
| 临时凭证托管 | 各插件实现割裂，配置繁琐 | 引擎级 `VendedObjectStores` + 前缀路由 + Worker 动态拉取 |
| 跨云与 AI 数据源 | 偏传统对象存储与 HDFS | 覆盖 S3、GCS、Azure、R2、HDFS、HTTP 及 Hugging Face |
| 缓存体系 | 依赖外置 Alluxio（分布式数据缓存层）或商业版特性 | 内置四维 `Moka` 缓存 + Delta/Iceberg 元数据快照缓存 |

---

## 三、统一多 Catalog 抽象：`sail-catalog` 与七大内置实现

在组装 `SessionContext` 时，Sail 主动关闭了 DataFusion 默认的 Catalog，转而挂载自研的 **`CatalogManager`**，在同一个会话内统一纳管三类对象：
1. 已注册的多套 `CatalogProvider` 实例以及当前默认 Catalog 与 Database；
2. 临时视图与全局临时视图（`TemporaryViewManager`，全局临时库默认为 `global_temp`）；
3. 临时函数及目录对象变更追踪（`CatalogObjectTracker`）。

### `CatalogProvider` 的四个现代湖仓设计亮点

`sail-catalog` 定义的 `CatalogProvider` Trait 绝不只是简单的表增删改查，它把现代 Lakehouse 最容易踩坑的跨云差异全部标准化了：
- **`canonical_namespace`（规范化命名空间）**：不同 Catalog 对多段命名空间的习惯不同（例如 Unity Catalog 习惯把单段 `schema` 补全为 `[default_catalog, schema]`）。通过统一规范化，彻底避免不同写法导致缓存键分裂或权限路由失效。
- **`case_insensitive_identifiers`（大小写策略声明）**：精确区分大小写敏感的 Catalog（如 Iceberg REST）与大小写不敏感的 Catalog（如 Unity Catalog）。
- **`vended_credentials_enabled`（临时凭证开关）**：声明当前 Catalog 是否下发临时对象存储凭证。
- **原生湖仓提交与扫描规划钩子**：内置 `ResolveLakehouseTableRequest`、`DeltaRatifiedCommitRequest`（Unity Catalog 托管 Delta 事务提交）、`PublishIcebergTableRequest` 以及 `LakehouseScanPlanningRequest`（支持服务端裁剪规划）。

开箱即用的 **7 大 Catalog Crate** 覆盖了从本地开发到多云生产的全部主流生态：

| Crate | 核心实现 | 适用场景与底层协议 |
| :--- | :--- | :--- |
| `sail-catalog-memory` | `MemoryCatalogProvider` | 会话隔离的内存目录（`is_session_local = true`），本地开发与测试默认配置 |
| `sail-catalog-system` | `SystemCatalogProvider` | 只读 `system.*` 系统表，底层由 `sail-system-store`（内存或 `fjall` LSM [日志结构合并树] 磁盘）支撑，可 SQL 查会话/作业/指标 |
| `sail-catalog-glue` | `GlueCatalogProvider` | 对接 AWS Glue Data Catalog（基于纯 Rust `aws-sdk-glue`） |
| `sail-catalog-hms` | `HmsCatalogProvider` | 对接传统 Apache Hive Metastore（基于纯 Rust `sail-thrift` + `sail-common-hms`） |
| `sail-catalog-iceberg` | `IcebergRestCatalogProvider` | 对接标准 Iceberg REST Catalog（支持 OAuth2 [开放授权认证协议]、Scan Planning、Vended Credentials） |
| `sail-catalog-unity` | `UnityCatalogProvider` | 对接 Databricks Unity Catalog（支持 Delta 托管提交与 Vended Credentials） |
| `sail-catalog-onelake` | `OneLakeCatalogProvider` | 对接 Microsoft Fabric OneLake Catalog |

---

## 四、全算子化分布式 Delta Lake 与 Apache Iceberg 引擎

Sail 在湖仓引擎设计上有一个非常惊艳的架构突破：**它没有把 Delta 和 Iceberg 包装成单机在 Driver 上解析日志的传统 TableProvider，而是把元数据发现、日志/清单重放、行级删除合并、数据写入、以及原子提交全部拆解成了可分布式并行执行的 DataFusion `ExecutionPlan` 算子**！

```text
  [ 全算子化分布式 Delta Lake 流水线 (sail-delta-lake) ]

  读路径:
    DeltaDiscoveryExec (发现 _delta_log JSON / Checkpoint 列表)
          |
          v  (分布式并行打散到多个 Worker)
    DeltaLogReplayExec (并行重放 Add/Remove + 统计裁剪, 不 OOM)
          |
          v
    DeltaScanByAddsExec (并行扫 Parquet + 应用 Deletion Vector)

  写 / UPDATE / DELETE / MERGE 路径:
    输入流 -+-> DeltaWriterExec (并行写 Parquet, 吐出 Add 批次)
            +-> DeletionVectorRowsWriterExec (MOR 并行写删除位图)
            +-> DeltaRemoveActionsExec (生成逻辑删除 Remove 批次)
            |
            v  (汇聚至单分区)
    DeltaCommitExec (OCC 校验 + 原子提交 JSON / Catalog Ratified)
```

### 1. 为什么“全算子化”是处理百万文件大表的关键？

在许多单机或简化版引擎里，读取一张积累了 50 万个 Parquet 文件、包含数千个 JSON 日志的 Delta 表时，Driver 必须把整张表的快照日志全部加载到单台机器内存里重放，极易直接触发 **Driver OOM**。

而在 Sail 的全算子化架构里，`DeltaLogReplayExec`（以及 Iceberg 侧的 `IcebergManifestScanExec`）本身就是一个普通的 DataFusion 物理算子！为了保证分布式重放的顺序正确性，日志记录按文件路径哈希分区并携带提交版本号，使同一文件的所有 `Add`/`Remove` 动作落入同一分区按序归并（最新版本胜出），随后并行过滤掉不满足 `WHERE` 条件的文件，彻底突破单机 Driver 内存天花板。

### 2. `sail-delta-lake` 支持的现代企业级特性

通过 `DeltaPhysicalPlanner`（覆盖 `plan_delete`、`plan_delete_mor`、`plan_update`、`plan_merge`、`plan_merge_mor`），Sail 原生补齐了 Delta Lake 协议的众多现代核心特性：
- **COW 与 MOR 双模式行级变更**：支持传统的 Copy-on-Write（重写受影响文件）以及现代 **Merge-on-Read**（通过 `DeletionVectorRowsWriterExec` 仅写轻量级 Roaring Bitmap 删除向量，大幅降低小比例更新/删除时的写放大）；
- **元数据秒答聚合**：`DeltaMetadataAggregateRewriter` 识别 `SELECT COUNT(*) FROM delta_table` 这类纯聚合查询，编排 `DeltaMetadataStatsExec` 从活跃 `Add` 动作的 `numRecords` 统计中计算精确行数（并扣除 Deletion Vector 删除基数；若任一活跃文件缺失 `numRecords` 统计则自动回退扫描 Parquet，绝不返回错误估算）；
- **全套湖仓运维与增量能力**：原生支持 **Change Data Feed**（CDF 增量变更流）、**Liquid Clustering**（自适应动态聚簇布局，免手工静态分区）、表克隆、`OPTIMIZE` 小文件合并（`DeltaOptimizeRewriteExec`）以及 `VACUUM` 过期文件清理（`DeltaMaintenanceExec`）；
- **跨查询快照缓存（`DeltaSnapshotCache`）**：默认全局开启（`execution.delta_snapshot_cache.type = "global"`，TTL [缓存存活过期时间] 1800 秒，最多缓存 256 个快照）。关键细节在于**绝不返回脏数据**——每次复用缓存快照前，都会先向 Catalog 托管提交或 `_delta_log` 校验最新版本号，若表已更新则只做增量重放。

### 3. `sail-iceberg` 原生分布式架构

`sail-iceberg` 采用了与 Delta 对称的纯 Rust 全算子化设计：
- **完整规范层**：支持 Iceberg Schema、Partition Spec 与全部主流分区变换（`identity`、`bucket`、`truncate`、`year`、`month`、`day`、`hour`、`void`）、Sort Order、Snapshot 以及 View Metadata；
- **三段式分布式读路径**：`IcebergDiscoveryExec`（解析表元数据与 Manifest List）→ `IcebergManifestScanExec`（分布式并行扫描 Manifest Avro [Apache 行式二进制序列化格式] 并基于分区和列统计做文件裁剪）→ `IcebergScanByDataFilesExec`（按数据文件并行读取，并自动合并 **Positional Delete** 位置删除与 **Equality Delete** 等值删除文件）；
- **事务、血缘与 WAP 写入**：内置 `Transaction`、`IcebergWriter`、Schema Evolution（安全加减改列）、Row Lineage（Iceberg v3 行级血缘特性）以及数据工程极受欢迎的 **WAP**（Write-Audit-Publish，先写入审计分支验证数据质量，校验通过后再原子发布到主分支）；
- **不可变元数据缓存（`IcebergMetadataCache`）**：默认全局开启（`execution.iceberg_metadata_cache.type = "global"`，TTL 1800 秒，上限 1024 条）。由于 Iceberg 的 Metadata JSON、Manifest List 和 Manifest Avro 一经写入即**永久不可变**，缓存命中率极高且天然无脏读风险。

---

## 五、对象存储路由、分布式临时凭证与四维 `Moka` 缓存

再往上往下看，无论是 Delta、Iceberg 还是普通 Parquet/CSV/JSON/Avro，最终都要落到 `sail-object-store` 和 `sail-cache` 这两层存储底座上。

### 1. `DynamicObjectStoreRegistry` 与装饰器链

Sail 没有要求运维人员在启动前把所有可能访问的 S3 Bucket 静态写死在配置文件里，而是实现了 **`DynamicObjectStoreRegistry`**：
- **按需懒加载多云与 AI 数据源**：首次遇到 `s3://`、`gs://`、`abfs://`、Cloudflare R2、`hdfs://`（通过纯 Rust `hdfs-native-object-store` 免 JVM 直连 HDFS）、`http://` 乃至 **`hf://`（Hugging Face Hub）** 时，动态实例化对应的 `ObjectStore`，让数据科学家用标准 Spark SQL 直接分析 Hugging Face 开源数据集；
- **四层职责清晰的装饰器链**：每个底层 `ObjectStore` 会按需包裹 `LazyObjectStore`（延迟初始化）、`LoggingObjectStore`（观测日志）、**`RuntimeAwareObjectStore`**（强制把所有远程网络 I/O 路由到独立的 `io` Tokio Runtime，绝不阻塞计算线程）以及 `RuntimeAwareMultipartStore`。

### 2. 分布式临时凭证路由：`VendedObjectStores`

在多租户企业湖仓里，同一个 S3 Bucket 下往往存放着财务部和市场部的两张表（`s3://corp-lake/finance/orders` 和 `s3://corp-lake/marketing/clicks`），Unity Catalog 或 Iceberg REST Catalog 会为两张表下发权限完全隔离的两套临时 STS Token。

Sail 用一套极其优雅的机制打通了单机与分布式集群的临时凭证路由：

```text
  [ Driver 侧 ]
  CatalogProvider (Unity / Iceberg REST) -> 下发带前缀的 STS/SAS 凭证
                                              |
                                              v
                                   VendedObjectStores
                                   PrefixRoutingObjectStore
                                   (按表路径前缀精准路由到对应凭证)
                                              ^
                                              | (Worker 按需 gRPC 拉取)
  [ Worker 侧 ]                               |
  Worker 扫 Parquet/Delta/Iceberg -> vended/worker.rs -> 缓存与续期
```

1. **`PrefixRoutingObjectStore`**：即使多张表位于同一个 Bucket，也能按最长路径前缀精准匹配到各自的临时凭证，互相绝不越权；
2. **Worker 按需动态拉取与刷新（`vended/worker.rs`）**：集群模式下，Worker 启动时不需要携带任何云存储永久密钥；当 Worker 执行某张表的扫描任务时，按需向 Driver 请求并缓存该会话对应的临时凭证，临近过期时自动刷新；
3. **会话隔离回退（`AmbientObjectStoreFallback`）**：子会话可以安全继承全局环境存储（例如公用只读目录），但绝不会向其他会话泄露自己的 `VendedObjectStores` 路由表。

### 3. 四层 `Moka` 缓存架构与精准参数设计

与其把整个大文件粗暴下载到本地 SSD 占满磁盘，Sail 在 `sail-cache` 中基于高性能并发缓存库 `moka` 构建了四层精准缓存，每层均支持配置作用域（`global` 进程内跨会话共享 / `session` 会话隔离 / `none` 关闭）与 TTL 过期：

| 缓存层级 | 实现与配置前缀 | 默认策略与容量 | 解决的核心痛点与注意事项 |
| :--- | :--- | :--- | :--- |
| **1. 目录列举缓存** | `MokaFileListingCache`；`execution.file_listing_cache.*` | 默认 `none`；TTL 1800s，上限 10,000 条 | 避免重复 `LIST` 目录；通过 `ListingCacheGuard` 在 Sail 内部写表/DDL 后自动失效对应前缀（默认关闭以防外部并发写入不可见） |
| **2. 文件元数据缓存** | `MokaFileMetadataCache`；`parquet.file_metadata_cache.*` | 默认 `global`；TTL 1800s，容量默认不限（`size_limit = 0`） | 缓存 Parquet Footer 与 Page Index；**警告：百万文件级大表长期查询若保持 `size_limit = 0` 可能引发内存持续增长甚至 OOM，生产环境应显式设置字节上限（如 2~4 GiB）** |
| **3. 列统计信息缓存** | `MokaFileStatisticsCache`；`parquet.file_statistics_cache.*` | 默认 `global`；TTL 1800s，上限 10,000 条 | 缓存文件级列 Min/Max/Null 统计，加速重复规划阶段的 `JoinReorder` 代价估算与文件剪枝 |
| **4. 热点字节区间缓存** | `MokaFileRangeCache`；`parquet.file_range_cache.*` | 默认 `global`；TTL 1800s，总上限 256 MiB，单条上限 16 MiB | 缓存高频 Parquet 列数据块；结合 Moka 自身抗扫描的 W-TinyLFU（兼顾频率与时间局部性的现代缓存准入算法）策略与单条 16 MiB 上限，防止一次性大扫描冲刷热维度表 |

> **集群模式缓存提示**：以上四层 `Moka` 缓存均为**进程级内存缓存**（即每个 Worker 各自持有独立的 256 MiB 字节区间缓存）。在多 Worker 集群中，若未做缓存亲和性调度，重复扫描同一大表时命中率会随 Worker 数量增加而有所稀释。

此外，`sail-cache` 还提供了 **`RemoteCheckpointRegistry`**（配合 `execution.checkpoint.path` 配置）：当用户调用 `df.checkpoint()` 截断超长血缘时，Sail 将中间结果持久化到共享对象存储（不回退到 Driver 内存或 Worker 本地盘，确保分布式一致），并在会话关闭时自动清理对应命名空间的临时文件。

---

## 六、适用边界与缓存一致性提醒

这套纯 Rust Lakehouse 栈开箱即用、零依赖冲突，但在企业落地时有两个边界必须提前评估：

1. **老旧私有表格式与 Java SerDe**：如果你的遗留数仓重度依赖 Apache Hudi（主打近实时更新的开源湖仓表格式）、老版本 Hive ACID 事务表，或者历史积累的自定义 Java `InputFormat` / `SerDe` JAR 包，纯 Rust 引擎目前无法直接加载这些 JVM 插件，建议先将核心表迁移到标准 Delta Lake、Apache Iceberg 或 Parquet。
2. **多引擎并发写入时的缓存一致性**：
   - 对于 **Delta Lake / Iceberg 表**，由于底层数据文件不可变且每次查询都会重新校验最新快照版本号，即使外部 Spark/Flink（开源流批一体实时计算引擎）集群同时在后台写入，也能保证强一致，可以放心保持快照缓存和元数据缓存开启；
   - 对于 **裸 Parquet/CSV 目录**，元数据/统计/字节区间缓存依赖对象 ETag（文件内容哈希标签）/mtime（最后修改时间）变化自动失效，而发现新文件或原地覆写前提是 **`execution.file_listing_cache` 保持默认关闭（`none`）**；若为追求极致列目录加速手动开启了它，务必根据外部写入频率设置较短 `ttl`（如 60 秒），接受 TTL 内的最终一致性。

---

## 七、本章小结与阅读导航

这一章我们看透了 LakeSail 如何在零 JVM 依赖的前提下，用纯 Rust 建成了一整套现代湖仓存储底座：
- **多目录统一接入**：`CatalogManager` + `CatalogProvider` 一举打通 Memory、System、AWS Glue、Hive Metastore、Iceberg REST、Unity Catalog 与 OneLake 七种目录实现；
- **全算子化 Delta 与 Iceberg**：把日志重放、Manifest 扫描、Deletion Vector / Positional & Equality Delete 合并与 OCC 原子提交全部编译为分布式 DataFusion 物理算子，百万文件大表也不 OOM；
- **安全与极速 I/O**：`DynamicObjectStoreRegistry` 隔离 I/O 运行时并用 `PrefixRoutingObjectStore` 实现无密钥的分布式 Vended Credentials；四层 `Moka` 缓存 + Delta/Iceberg 快照缓存把对象存储请求与尾延迟压到极致。

至此，LakeSail 的核心架构高光已经全部展现完毕。但作为一名严谨的架构师，在拍板引入任何新技术之前，必须卸下滤镜看清它的真实短板与演进方向。下一章 [第 05 篇](05-fault-tolerance-gaps-and-roadmap.md)，我们将坦诚剖析 Sail 在分布式容错、AQE 自适应优化、数据倾斜治理与有状态流计算上的真实现状，并勾勒出最值得深耕的五大架构演进方向。
