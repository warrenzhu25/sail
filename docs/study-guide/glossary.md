# LakeSail（`sail`）核心术语与 Crate 速查表

> 阅读源码或文档时遇到高频概念、结构体与 Crate 名称，可在此快速定位其含义与源码路径。

---

## 一、核心架构术语

| 术语 / 结构体 | 所在路径 | 含义与工程作用 |
| :--- | :--- | :--- |
| **`spec::Plan`** | `crates/sail-common/src/spec/` | Sail 统一前端中间表示（IR），同时承接 Spark SQL AST 与 Spark Connect Protobuf 两种输入 |
| **`SparkConnectServer`** | `crates/sail-spark-connect/src/server.rs` | 实现 Spark Connect gRPC 协议的服务端入口，支持流式 `ExecutePlan`、`AnalyzePlan` 与 `ReattachExecute` |
| **`ExecutorBuffer`** | `crates/sail-spark-connect/src/executor.rs` | 容量为 128 的环形 `VecDeque` 缓冲，为 Spark Connect 断线重连提供已发响应重放与 `ReleaseUntil` 回收 |
| **`SessionManagerActor`** | `crates/sail-session/src/session_manager/actor/core.rs` | 串行管理多租户 `SessionContext`、空闲超时探测、Driver 生命周期与优雅停机的顶层 Actor |
| **`ServerSessionFactory`** | `crates/sail-session/src/session_factory/server.rs` | 组装定制版 DataFusion `SessionState` 的工厂，关闭默认 Catalog/函数并挂载 Sail 全部扩展 |
| **`ServerSessionMutator`** | `crates/sail-session/src/session_factory/server.rs` | 协议层定制 Trait，供 Spark Connect 挂载 `SparkSession`、Flight SQL 挂载 `FlightSession` |
| **`TreeParser` / `TreeText`** | `crates/sail-sql-parser/src/tree/` | 由 `sail-sql-macro` 派生的无损语法树 Trait，既可基于 `chumsky` 解析，也可还原原始 SQL 片段 |
| **`PlanResolver`** | `crates/sail-plan/src/resolver/mod.rs` | 将 `spec::Plan` 翻译为 DataFusion `LogicalPlan` 与 `NamedPlan` 的核心规划器 |
| **`NamedPlan`** | `crates/sail-plan/src/resolver/plan.rs` | 封装 `LogicalPlan` 与原始 Spark 输出列名列表，用于规避 DataFusion 重名列限制并在最终物理计划还原列名 |
| **`ExtensionQueryPlanner`** | `crates/sail-session/src/planner.rs` | 实现 DataFusion `QueryPlanner`，负责共享 CTE 物理规划、标量子查询复用与扩展物理节点翻译 |
| **`JoinReorder`** | `crates/sail-physical-optimizer/src/join_reorder/` | Sail 自研的代价驱动动态规划（DP）多表连接重排优化器 |
| **`Actor` / `ActorContext`** | `crates/sail-common/src/actor.rs` | 基于 Tokio 的轻量 Actor 框架，支持有界/无界邮箱、子任务级联取消与 `fastrace` 链路追踪 |
| **`JobGraph` / `Stage`** | `crates/sail-execution/src/job_graph/mod.rs` | 将单机 `ExecutionPlan` 切分为拓扑有序分布式 Stage 的执行图，原生支持动态 `RangeShuffle` |
| **`DriverActor` / `WorkerActor`** | `crates/sail-execution/src/{driver,worker}/actor/core.rs` | 集群主从调度核心；Driver 聚合 `JobScheduler`、`TaskAssigner`、`WorkerPool`、`WorkerScaler`，Worker 托管 `TaskRunnerActor` |
| **`TaskStreamFlightServer`** | `crates/sail-execution/src/stream/service/server.rs` | 集群内部 Arrow Flight Shuffle 服务端，根据 `TaskStreamTicket` 流式吐出上游分区数据 |
| **`SailFlightSqlService`** | `crates/sail-flight/src/service.rs` | 面向外部客户端的 Arrow Flight SQL 服务入口，复用 `sail-sql-analyzer` 与 `sail-plan` |
| **`ShuffleBackendKind`** | `crates/sail-execution/src/shuffle.rs` | 可插拔 Shuffle 后端枚举，支持 `Flight`（内存+Flight）、`Storage`（对象存储）与 `Celeborn` |
| **`LifecycleManagerActor`** | `crates/sail-celeborn/src/lifecycle/actor/` | 运行在 Driver 内的 Celeborn 生命周期管理 Actor，负责与 Celeborn Master 通信 |
| **`CatalogManager` / `CatalogProvider`** | `crates/sail-catalog/src/{manager,provider}/` | 统一多 Catalog 管理与扩展接口，支持临时视图、规范命名空间与湖仓提交钩子 |
| **`VendedObjectStores`** | `crates/sail-object-store/src/vended/` | 管理 Catalog 下发的临时存储凭证，通过 `PrefixRoutingObjectStore` 按路径前缀路由并支持 Worker 远程拉取 |
| **`PySparkUdfPayload`** | `crates/sail-python-udf/src/cereal/pyspark_udf.rs` | 适配 PySpark 3.x 至 4.3 多版本 `read_udfs` 帧格式的 UDF 载荷编解码器 |
| **`PyMapStream` / `PyInputStream`** | `crates/sail-python-udf/src/stream.rs` | 用独立 OS 线程 + `py.detach` 释放 GIL + 有界通道桥接 Tokio 异步流与 Python 迭代器 UDF |

---

## 二、40 个 Workspace Crate 速查

| Crate | 一句话职责 |
| :--- | :--- |
| `sail-cli` | 独立命令行入口，内嵌 CPython 与 `mimalloc`，提供 Spark Server、Flight Server、Worker、Shell、MCP 子命令 |
| `sail-spark-connect` | Spark Connect gRPC 服务端、Protobuf 转换、可重连 `Executor` 与流式查询管理 |
| `sail-flight` | Arrow Flight SQL 服务端入口与指标埋点 |
| `sail-python` | 面向 Python 生态发布的 PyO3 扩展包封装 |
| `sail-session` | `SessionManagerActor`、Server/Worker `SessionFactory`、`ExtensionQueryPlanner` 与会话级优化器组装 |
| `sail-sql-parser` | 基于 `chumsky` 自研的 Spark SQL 词法分析器、Pratt 表达式解析器与无损 AST |
| `sail-sql-macro` | 为 `sail-sql-parser` 自动派生 `TreeParser` / `TreeText` 的过程宏 Crate |
| `sail-sql-analyzer` | 将 Spark SQL AST 翻译为统一 `sail_common::spec::Plan` |
| `sail-plan` | `PlanResolver`、Spark 函数路由层、共享 CTE 与流式计划改写 |
| `sail-logical-plan` | Spark 专属扩展逻辑节点（`RangeNode`、`BarrierNode`、`MergeNode`、`MapPartitionsNode` 等） |
| `sail-logical-optimizer` | Spark 兼容 `TypeCoercion`、Lambda 解析、子查询归一化与逻辑优化规则 |
| `sail-physical-plan` | Spark 专属扩展物理算子（`RangeRepartitionExec`、`BarrierExec`、`RemoteCheckpoint*Exec` 等） |
| `sail-physical-optimizer` | 30 余条物理优化规则编排，含自研 DP `JoinReorder`、`WindowTopN` 与分区安全规则 |
| `sail-function` | Spark 兼容标量/聚合/窗口 UDF（HLL/Theta/CountMin 草图、Bitmap、分位数、Variant 聚合等） |
| `sail-execution` | 分布式执行引擎：`JobGraph`、Driver/Worker/TaskRunner Actor、K8s/Local Worker 管理与 Shuffle 传输 |
| `sail-celeborn` | 纯 Rust 实现的 Apache Celeborn 客户端协议、`LifecycleManagerActor` 与 `ShuffleClientActor` |
| `sail-data-source` | 统一数据源注册表（Parquet/CSV/JSON/Avro/Text/Binary/Socket/Rate/Console/Noop/Python 数据源） |
| `sail-delta-lake` | 全算子化分布式 Delta Lake 引擎（支持 OCC 提交、Deletion Vector、MOR/COW Merge、CDF、Liquid Clustering） |
| `sail-iceberg` | 全算子化分布式 Apache Iceberg 引擎（支持 Manifest 并行扫描、位置/等值删除、Schema 演进与 WAP） |
| `sail-catalog` | `CatalogManager`、`CatalogProvider` Trait、临时视图管理与湖仓通用协议抽象 |
| `sail-catalog-memory` | 会话隔离的内存 Catalog 实现 |
| `sail-catalog-system` | 暴露内部运行时观测数据的只读系统表 Catalog |
| `sail-catalog-glue` | AWS Glue Data Catalog 适配实现 |
| `sail-catalog-hms` | Apache Hive Metastore Catalog 适配实现 |
| `sail-catalog-iceberg` | Apache Iceberg REST Catalog 适配实现 |
| `sail-catalog-unity` | Databricks Unity Catalog 适配实现 |
| `sail-catalog-onelake` | Microsoft Fabric OneLake Catalog 适配实现 |
| `sail-object-store` | `DynamicObjectStoreRegistry`、多云对象存储装饰器层与分布式 Vended Credentials 前缀路由 |
| `sail-cache` | 基于 `moka` 的文件列表/元数据/字节区间/统计信息四维缓存与 `RemoteCheckpointRegistry` |
| `sail-python-udf` | 基于 `PyO3` 与 `arrow-pyarrow` 的进程内零拷贝 PySpark UDF/UDAF/UDTF 执行引擎 |
| `sail-common` | 通用配置、轻量 Actor 框架、`spec` 中间表示、Tokio 运行时管理与 gRPC `ServerBuilder` |
| `sail-common-datafusion` | 面向 DataFusion 的公共扩展 Trait、Schema 规范化、重命名与流式事件协议 |
| `sail-common-spark` | Spark 通用类型、配置键与兼容辅助工具 |
| `sail-common-hms` | Hive Metastore 通用元信息转换辅助 |
| `sail-telemetry` | OpenTelemetry Tracing/Metrics/Logs 与 `fastrace` 集成 |
| `sail-system-store` | 面向 `system.*` 系统表的内部事件持久化与查询存储 |
| `sail-thrift` | 为 Hive Metastore 等协议生成的 Thrift 序列化代码 |
| `sail-mimalloc` | 封装 `mimalloc` v3 作为全局内存分配器 |
| `sail-build-scripts` | Protobuf / Thrift 等构建期代码生成公共脚本 |
| `sail-gold-test` | 基于 `insta` 的 SQL 解析、计划与输出黄金快照测试框架 |
