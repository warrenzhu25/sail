# LakeSail 原理与源码导读（完整单页版）

> 本文件由分章文档自动汇总，方便在 GitHub 浏览器中一页到底连续阅读。需要离线或 Kindle 阅读可下载 [sail-study-guide-zh-CN.epub](sail-study-guide-zh-CN.epub)。

## 目录

- [LakeSail（`sail`）原理与核心源码深度导读](#part-0)
- [第 01 篇：Workspace 全景、Spark Connect gRPC 入口与 Session 生命周期](#part-1)
- [第 02 篇：自研 Spark SQL Parser、Analyzer 与 `sail-plan` 计划翻译](#part-2)
- [第 03 篇：PhysicalPlan、自定义物理优化器与 Spark 函数体系](#part-3)
- [第 04 篇：分布式执行核心——Actor 框架、Driver/Worker、Flight 与 Celeborn](#part-4)
- [第 05 篇：Lakehouse 与存储层——Delta Lake、Iceberg、多 Catalog 与缓存体系](#part-5)
- [第 06 篇：Python UDF 执行机制与二次开发实战切入点](#part-6)
- [LakeSail（`sail`）核心术语与 Crate 速查表](#part-7)

---

<a id="part-0"></a>

> **零门槛先修**：如果直接读源码较吃力，建议先浏览 [原理与架构设计博客系列（通俗入门版）](../blog-zh-CN/README.md)。

## LakeSail（`sail`）原理与核心源码深度导读

> **源码基准**：LakeSail `0.8.0`（commit `415a15d`，Rust 2024 Edition，Apache DataFusion `56.0.0`，Apache Arrow `60.2.0`，PyO3 `0.29.0`）。
> 本文档所有架构描述、文件路径、结构体、Trait 与函数名均直接核对自本地仓库，旨在用清晰直白的工程视角讲透“如何基于 DataFusion 从零构建一个 Spark Connect 兼容的分布式计算引擎”。

---

## 为什么值得精读 LakeSail？

过去几年，大数据查询引擎领域最引人注目的技术路线之一就是“用 Rust + Apache Arrow + DataFusion 重写 Spark”。与 Comet、Auron、Gluten 等“寄生在 JVM Spark Executor 内部做原生加速”的方案不同，**LakeSail**（`sail`） 选择了一条更彻底的路线：

- **彻底告别 JVM**：完整实现 **Spark Connect gRPC 协议**（同时提供 **Arrow Flight SQL** 入口），原生 PySpark 客户端无需修改代码，直接通过 `SparkSession.builder.remote("sc://...")` 连上 Sail 即可执行 DataFrame、Spark SQL 与 Python UDF。
- **自研 Spark 前端与分布式执行层**：在 DataFusion 之上补齐了自研 `chumsky` Spark SQL 解析器、Spark 语义兼容的逻辑与物理优化器、基于 Tokio Actor 的 Driver/Worker 分布式调度器、Arrow Flight / 对象存储 / Apache Celeborn 三套 Shuffle 后端，以及原生 Delta Lake / Apache Iceberg 读写引擎。
- **进程内零拷贝 Python UDF**：借助 `PyO3` 与 `arrow-pyarrow` 在进程内直接运行 CPython，省去了传统 Spark 频繁 fork Python Worker 进程与 Socket 序列化的开销。

精读 Sail 源码，你将一次性收获“如何将嵌入式引擎 DataFusion 工程化为分布式湖仓引擎”的完整范本。

---

## 阅读路线图

本系列共 6 篇深度导读 + 1 份核心术语与 Crate 速查表，建议按顺序阅读，也可以按需跳转：

| 章节 | 文件 | 核心主题 | 适合解决的问题 |
| :--- | :--- | :--- | :--- |
| 第 01 篇 | [01-workspace-spark-connect-and-session.md](01-workspace-spark-connect-and-session.md) | Workspace 全景、Spark Connect 与 Session | 40 个 Crate 如何分层？gRPC 请求如何路由到 `SessionContext`？ |
| 第 02 篇 | [02-sql-parser-analyzer-and-plan-resolver.md](02-sql-parser-analyzer-and-plan-resolver.md) | SQL Parser、Analyzer 与 PlanResolver | SQL 与 Spark Connect Protobuf 如何统一翻译成 DataFusion `LogicalPlan`？ |
| 第 03 篇 | [03-physical-plan-optimizer-and-functions.md](03-physical-plan-optimizer-and-functions.md) | 物理计划、优化规则与函数体系 | Sail 新增了哪些物理算子与优化规则？Spark 函数兼容层怎么组织？ |
| 第 04 篇 | [04-actor-driver-worker-flight-and-celeborn.md](04-actor-driver-worker-flight-and-celeborn.md) | Actor 调度、Flight Shuffle 与 Celeborn | 单机物理计划如何切分为分布式 `JobGraph`？三套 Shuffle 后端如何工作？ |
| 第 05 篇 | [05-delta-iceberg-catalogs-and-cache.md](05-delta-iceberg-catalogs-and-cache.md) | Delta、Iceberg、多 Catalog 与缓存层 | 湖仓表读写、7 种 Catalog、`Moka` 缓存与 Vended Credentials 如何协同？ |
| 第 06 篇 | [06-python-udf-and-extensibility-map.md](06-python-udf-and-extensibility-map.md) | Python UDF 机制与二次开发指南 | `PyO3` 进程内 UDF 如何避免阻塞 Tokio？如何动手加函数、加规则、加 Catalog？ |
| 术语表 | [glossary.md](glossary.md) | 核心术语与 Crate 速查表 | 遇到 `spec::Plan`、`TaskStreamTicket`、`JobGraph` 等概念随时查阅 |

---

## Workspace 40 个 Crate 分层地图

根目录 `Cargo.toml` 通过 `members = ["crates/*"]` 纳管了整整 **40 个 Crate**，模块边界极其清晰：

| 分层 | Crate 列表 | 核心职责 |
| :--- | :--- | :--- |
| **入口与协议层** | `sail-cli`、`sail-spark-connect`、`sail-flight`、`sail-python` | CLI 主程序（内嵌 Python 与 `mimalloc`）、Spark Connect gRPC 服务、Arrow Flight SQL 服务、Python 绑定包 |
| **会话与编排层** | `sail-session` | `SessionManagerActor`、Server/Worker `SessionFactory`、`ExtensionQueryPlanner`、共享 CTE 与标量子查询编排 |
| **SQL 与计划前端** | `sail-sql-parser`、`sail-sql-macro`、`sail-sql-analyzer`、`sail-plan` | `chumsky` Spark SQL 词法/语法解析、派生宏、AST 到 `spec::Plan` 翻译、`PlanResolver` 到 `LogicalPlan` 翻译 |
| **逻辑与物理内核** | `sail-logical-plan`、`sail-logical-optimizer`、`sail-physical-plan`、`sail-physical-optimizer`、`sail-function` | 自定义逻辑/物理节点、Spark 兼容类型推导与优化规则（含 `JoinReorder`）、Spark 兼容标量/聚合/窗口 UDF |
| **分布式执行层** | `sail-execution`、`sail-celeborn` | `JobGraph` 切分、`DriverActor` / `WorkerActor` / `TaskRunnerActor`、Flight/Storage/Celeborn Shuffle 后端 |
| **湖仓与数据源层** | `sail-data-source`、`sail-delta-lake`、`sail-iceberg` | 统一数据源注册表，以及分布式 Delta Lake（含 Deletion Vector、Merge/MOR）与 Iceberg 读写引擎 |
| **多 Catalog 层** | `sail-catalog`、`sail-catalog-memory`、`sail-catalog-system`、`sail-catalog-glue`、`sail-catalog-hms`、`sail-catalog-iceberg`、`sail-catalog-unity`、`sail-catalog-onelake` | 统一 `CatalogProvider` 与 `CatalogManager`，覆盖内存、系统表、AWS Glue、Hive Metastore、Iceberg REST、Unity、OneLake |
| **存储、缓存与 UDF** | `sail-object-store`、`sail-cache`、`sail-python-udf` | 动态对象存储注册与 Vended Credentials 路由、4 类 `Moka` 缓存与远程 Checkpoint、`PyO3` 进程内 Python UDF |
| **公共与基础设施** | `sail-common`、`sail-common-datafusion`、`sail-common-spark`、`sail-common-hms`、`sail-telemetry`、`sail-system-store`、`sail-thrift`、`sail-mimalloc`、`sail-build-scripts`、`sail-gold-test` | 轻量 Actor 框架、`spec` 中间表示、配置、OpenTelemetry + 系统表事件存储、Thrift 生成、黄金快照测试 |

---

## 端到端数据流全景

```text
PySpark / Spark Connect Client             Flight SQL Client
              | (gRPC)                             | (Arrow Flight SQL)
              v                                    v
   crates/sail-spark-connect                crates/sail-flight
   (SparkConnectServer + proto)           (SailFlightSqlService)
              |                                    |
              |   +--- SQL String ---> sail-sql-parser -> sail-sql-analyzer
              v   |                                |
        sail_common::spec::Plan <------------------+
              |
              v
     crates/sail-plan (PlanResolver -> DataFusion LogicalPlan)
              |
              v
     crates/sail-logical-optimizer & sail-session/src/optimizer.rs
              |
              v
     crates/sail-session/src/planner.rs (ExtensionQueryPlanner)
     + crates/sail-physical-optimizer (get_physical_optimizers)
              |
              +---> Local Mode: 直接在本地 Session 执行 ExecutionPlan
              |
              +---> Cluster Mode: crates/sail-execution
                    JobGraph -> DriverActor -> WorkerActor -> TaskRunnerActor
                    Shuffle: Arrow Flight / Object Store / Apache Celeborn
```

准备好后，请进入第 01 篇：[01-workspace-spark-connect-and-session.md](01-workspace-spark-connect-and-session.md)。


---

<a id="part-1"></a>

## 第 01 篇：Workspace 全景、Spark Connect gRPC 入口与 Session 生命周期

> 本篇带你从 `sail` 二进制启动入口出发，理清 40 个 Crate 的工程约束、Spark Connect gRPC 服务端架构，以及 `SessionManagerActor` 与 `ServerSessionFactory` 如何组装一个完整兼容 Spark 的 DataFusion `SessionContext`。

---

## 1. 工程底座与 `sail-cli` 启动玄机

打开仓库根目录的 `Cargo.toml`，有两个细节能立刻看出 Sail 的工程标准：

1. **极严苛的 Clippy 约束**：在 `[workspace.lints.clippy]` 中，项目直接将 `unwrap_used`、`expect_used`、`panic`、`dbg_macro`、`todo` 全部设为 `deny`。这意味着生产代码中几乎不允许随手 `.unwrap()`，所有错误必须走 `thiserror` 封装的结构化错误链向上传播。
2. **核心依赖锁定**：基于 Rust 2024 Edition，锁定 `datafusion = "56.0.0"`、`arrow = "60.2.0"`、`tonic = "0.14.6"`、`pyo3 = "0.29.0"`，并通过 `sail-mimalloc`（底层封装 `rustfs-mimalloc-sys` 对应的 mimalloc v3）替换全局内存分配器。

再看二进制入口 `crates/sail-cli/src/main.rs`，第一眼就能看到一个非常巧妙的设计：

```text
sail 启动 (crates/sail-cli/src/main.rs)
   ├── 检查环境变量 CliConfigEnv::RUN_PYTHON
   │     ├── 为 true  --> run_python_interpreter() -> 调用 Py_Main() 伪装成标准 python 解释器
   │     └── 为 false --> 设置 RUN_PYTHON=true -> Python::initialize() -> sail_cli::runner::main(args)
   └── 全局分配器: static GLOBAL: sail_mimalloc::MiMalloc
```

为什么要做这个环境变量判断？因为 Sail 作为独立二进制分发时内嵌了 CPython，Python 标准库 `multiprocessing` 等模块会读取 `sys.executable`（此时指向 `sail` 可执行文件本身）来 fork 子进程。通过先设置 `RUN_PYTHON=true` 再初始化 Python，所有由 Python 侧 fork 出来的子进程都会自动进入 `run_python_interpreter()` 分支，无缝扮演标准 Python 解释器。

在 `crates/sail-cli/src/runner.rs` 下，Sail 提供了多种运行子命令：
- `crates/sail-cli/src/spark/server.rs`：启动 Spark Connect gRPC 服务器；
- `crates/sail-cli/src/flight/server.rs`：启动 Arrow Flight SQL 服务器；
- `crates/sail-cli/src/worker/entrypoint.rs`：启动分布式集群的 Worker 节点；
- `crates/sail-cli/src/spark/shell.rs` 与 `mcp_server.rs`：交互式 Shell 与 MCP 服务入口。

---

## 2. Spark Connect gRPC 入口：`sail-spark-connect`

当 PySpark 客户端执行 `SparkSession.builder.remote("sc://localhost:50051").getOrCreate()` 时，所有请求都会进入 `crates/sail-spark-connect/src/entrypoint.rs` 的 `serve` 与 `serve_with_session_factory` 函数。

启动流程非常清晰：
1. 创建根 `ActorSystem::new()`；
2. 调用 `create_spark_session_manager_with_factory`（位于 `crates/sail-spark-connect/src/session_manager.rs`）启动 `SessionManagerActor`；
3. 构造 `SparkConnectServer::new(session_manager)`，包裹为 `SparkConnectServiceServer`，开启 `Gzip` / `Zstd` 压缩与 `GRPC_MAX_MESSAGE_LENGTH_DEFAULT` 解码上限；
4. 通过 `sail_common::server::ServerBuilder` 注册 gRPC 服务和反射描述符，最后交给 `session_manager.serve(builder, listener, signal)` 统一托管优雅停机。

### 核心 RPC 分发逻辑

在 `crates/sail-spark-connect/src/server.rs` 中，`SparkConnectServer` 实现了 Tonic 生成的 `SparkConnectService` Trait。最关键的两个入口如下：

- **`execute_plan`**：返回流式响应 `ExecutePlanResponseStream`。
  - 先通过 `resolve_session` 校验 `session_id`（必须为 36 字符 UUID）与 `client_observed_server_side_session_id`，从 `SessionManager` 获取或创建 `SessionContext`。
  - 根据 `Plan.op_type` 分发：
    - `plan::OpType::Root(relation)`：走 `service::handle_execute_relation`，把关系代数计划翻译并执行，流式吐出 Arrow IPC 格式的 `ArrowBatch`。
    - `plan::OpType::Command(cmd)`：走 `handle_command`，覆盖 `SqlCommand`、`WriteOperation`、`WriteOperationV2`、`CreateDataframeView`、`RegisterFunction`、`RegisterTableFunction`、`MergeIntoTableCommand`、`CheckpointCommand`、流式查询管理命令等。
  - 注意一个很细致的工程优化：`is_control_command` 会识别流式控制命令（`StreamingQueryCommand` / `StreamingQueryManagerCommand`），让它们直接跑在主运行时上，避免计算线程池打满时控制面卡死。
- **`analyze_plan`**：走 `handle_analyze`，支持 `Schema`、`Explain`、`TreeString`、`IsLocal`、`IsStreaming`、`InputFiles`、`DdlParse`、`SameSemantics`、`SemanticHash`、`Persist`、`Unpersist` 等元数据与分析请求。

### 可重连执行与环形缓冲：`Executor`

Spark Connect 协议支持客户端断网重连（`ReattachExecute` / `ReleaseExecute`）。Sail 在 `crates/sail-spark-connect/src/executor.rs` 中用 `Executor` + `ExecutorBuffer` 实现了这一机制：

```text
DataFusion RecordBatchStream
         |
         v (转换为 Arrow IPC 字节流 + 规范化 Spark Schema)
    Executor 任务线程
         |
         +---> 写入 ExecutorBuffer (VecDeque, 默认容量 EXECUTOR_BUFFER_CAPACITY = 128)
         |       └── 每条 ExecutorOutput 带唯一 UUID，支持 Reattach 时从断点重放
         |       └── 收到 ReleaseUntil(id) 时调用 remove_until(id) 回收已确认批次
         v
    mpsc::channel ---> ExecutePlanResponseStream ---> gRPC 客户端
```

每次 `RecordBatch` 在发给客户端前，还会经过 `sail_common_datafusion::schema::normalize_record_batch` 与 `spark_arrow_schema`，将 DataFusion 内部可能生成的 `Utf8View` 等视图类型规范化为 PySpark 客户端兼容的 Arrow 类型。

---

## 3. Session 生命周期管理：`SessionManagerActor`

Sail 没有用一把全局 `RwLock<HashMap>` 硬扛多租户会话，而是把整个会话生命周期收口到了 `crates/sail-session/src/session_manager/actor/core.rs` 的 **`SessionManagerActor`** 中。

`SessionManagerActor` 维护的核心状态包括：
- `session_ids: HashMap<...>` 与 `sessions: IndexMap<...>`：映射 `(client_session_id, user_id)` 到服务端会话及对应的 `SessionContext`；
- `drivers` 与 `driver_id_generator: IdGenerator`：在集群模式下，为每个会话绑定独立的 `DriverActor` 实例；
- `driver_gateway`：在 `start()` 阶段启动统一的 Driver gRPC 网关，并注入 `SessionDriverRegistry`（实现 `DriverRegistryAccessor`），这样多个 Session 的 Worker 可以通过同一个网关端口按 `DriverId` 路由到各自的 `DriverActor`；
- `event_reporter`：向 `sail-system-store` 上报会话与配置变更事件，支撑 `system.*` 系统表观测。

它处理的 7 类核心消息（`SessionManagerMessage`）构成了完整的会话状态机：
1. `GetOrCreateSession`：首次访问触发异步创建，期间并发请求会排队等待；
2. `CompleteSessionCreation`：创建完成后回填 `SessionContext` 与 `DriverId` 并唤醒等待者；
3. `ProbeIdleSession`：空闲超时探测，自动清理长期无活动的过期会话；
4. `DeleteSession`：响应 `ReleaseSession` 请求，回收会话及对应 Driver；
5. `SetSessionFailure`：标记异常会话，避免僵尸状态残留；
6. `GetDriver`：供 `SessionDriverRegistry` 按 `DriverId` 查找 `DriverHandle`；
7. `Shutdown`：优雅停机时，**先逐一关闭所有 Driver 并等待其子 Actor 退出，最后才停止 `driver_gateway`**，防止活跃的任务流连接被提前切断。

---

## 4. `ServerSessionFactory` 如何组装 DataFusion

在 `crates/sail-session/src/session_factory/server.rs` 中，`ServerSessionFactory` 展示了“深度定制 DataFusion”的标准范式。它并没有直接用 `SessionContext::new()`，而是彻底接管了 `SessionConfig`、`RuntimeEnv` 与 `SessionStateBuilder`：

1. **关闭 DataFusion 默认内置功能**：
   - 调用 `.with_create_default_catalog_and_schema(false)` 和 `.with_information_schema(false)`，因为 Catalog 和系统表完全由 Sail 自己接管；
   - 不注册 DataFusion 默认函数集，仅手动补注一个 `first_value_udaf()`（源码注释明确提到：DataFusion 的 `replace_distinct_aggregate` 优化规则隐式依赖该函数存在）。
2. **通过 `SessionConfig::with_extension` 挂载 10 余项 Sail 扩展**：
   - `DataSourceRegistry`（`create_data_source_registry()`）：统一管理 Parquet/CSV/JSON/Avro/Delta/Iceberg 等格式；
   - `CatalogManager`（`create_catalog_manager()`）：管理多 Catalog、临时视图与临时函数；
   - `JobService`（包装 `Box<dyn JobRunner>`）：屏蔽本地执行与分布式集群执行的差异；
   - `ActivityTracker`、`RemoteCheckpointRegistry`、`SharedCteConfig`、`ShuffleWriteConfig`、`ParquetWriteConfig`、`SystemTableService`、`DeltaTableCache`；
   - `VendedObjectStores` 与 4 类缓存（`file_listing_cache`、`file_range_cache`、`delta_snapshot_cache`、`iceberg_metadata_cache`）。
3. **注入 Sail 自定义的编译与优化管线**：
   - `.with_analyzer_rules(default_analyzer_rules())`
   - `.with_optimizer_rules(default_optimizer_rules())`
   - `.with_physical_optimizer_rules(get_physical_optimizers(...))`
   - `.with_statistics_registry(sail_statistics_registry())`
   - `.with_query_planner(new_query_planner())`
4. **预留协议层定制钩子 `ServerSessionMutator`**：
   - Spark Connect 侧可以通过实现 `ServerSessionMutator` Trait（`mutate_config` / `mutate_state` / `mutate_runtime_env`），往 `SessionConfig` 里追加 `SparkSession` 扩展（保存 Spark 配置、Executor 表与流查询状态），而 Flight SQL 侧则挂载 `FlightSession`。

这种“核心 `sail-session` 管通用会话与执行 + 协议层通过 `ServerSessionMutator` 注入专有状态”的分层设计，让 Spark Connect 与 Flight SQL 共享了 95% 以上的代码路径。

---

## 本篇小结

- `sail-cli` 通过 `RUN_PYTHON` 环境变量巧妙解决了独立二进制内嵌 Python 后的 `multiprocessing` 子进程问题。
- `sail-spark-connect` 通过 `SparkConnectServer` 与带环形缓冲的 `Executor` 完整承接 Spark Connect gRPC 流式协议与断线重连。
- `sail-session` 用 `SessionManagerActor` 串行化管理多租户会话与 Driver 生命周期，并用 `ServerSessionFactory` 把 DataFusion 改造成完全由 Sail 掌控的内核。

下一篇，我们将深入查询编译的前半段：自研 Spark SQL 解析器、语义分析器与 `PlanResolver`。


---

<a id="part-2"></a>

## 第 02 篇：自研 Spark SQL Parser、Analyzer 与 `sail-plan` 计划翻译

> 为什么 Sail 没有直接复用 DataFusion 内置的 `sqlparser-rs`？一条 Spark SQL 字符串和一条 Spark Connect Protobuf 请求，又是如何在 `sail_common::spec::Plan` 处汇合，最终变成 DataFusion `LogicalPlan` 的？本篇逐层拆解这条编译链路。

---

## 1. 为什么自研 `sail-sql-parser`？

DataFusion 默认依赖社区的 `sqlparser-rs`，但 Spark SQL 拥有大量独特的方言语法：如反引号标识符、前缀原始字符串 `r'...'` / `X'...'`、嵌套多行注释 `/* /* ... */ */`、反斜杠与双引号混合转义、`LATERAL VIEW EXPLODE`、`CLUSTER BY`、`DISTRIBUTE BY`、`PIVOT` / `UNPIVOT`、Delta/Iceberg 专属 DDL/DML（`MERGE INTO`、`CONVERT TO DELTA`、`TIME TRAVEL`）以及复杂的提示语法 `/*+ BROADCAST(t) */`。硬改 `sqlparser-rs` 维护成本极高，因此 Sail 决定基于 **`chumsky`** 组合子库从头打造 Spark SQL 解析器。

### 词法、语法与宏协作架构

`crates/sail-sql-parser` 与 `crates/sail-sql-macro` 配合，形成了一套声明式的无损语法树体系：

```text
SQL 原始文本 (&str)
      |
      v  crates/sail-sql-parser/src/lexer.rs
Token 序列 (Word / SingleLineComment / MultiLineComment / String / Number / Punctuation)
      |  保留每个 Token 的原始切片与 TokenSpan
      v  crates/sail-sql-parser/src/parser.rs + #[derive(TreeParser)] (sail-sql-macro)
强类型 AST (Statement / Query / Expr / DataType / ObjectName)
      |  同时实现 TreeText Trait，可无损还原原始 SQL 片段（用于 VIEW 定义、列别名生成）
      v  crates/sail-sql-analyzer/src/{statement,query,expression,data_type}.rs
sail_common::spec::Plan (与 Spark Connect 共享的统一 IR)
```

源码中有几个值得学习的 Rust 技巧：
1. **Unicode 标识符与嵌套注释**：在 `crates/sail-sql-parser/src/lexer.rs` 中，`word()` 允许 Unicode 字母数字与下划线，并即时通过 `Keyword::get(e.slice())` 做关键字查表；`multi_line_comment()` 使用 `chumsky::prelude::recursive` 支持 Spark 允许的嵌套 `/* ... */` 注释。
2. **避免递归解析器循环引用泄漏**：在 `crates/sail-sql-parser/src/parser.rs` 的 `query()` 和 `expression()` 中，因为 `Query`、`Expr`、`TableWithJoins` 三者相互递归，源码刻意将根节点作为所有权持有者，利用 `chumsky::recursive::recursive` 返回的弱引用打破环，确保解析器 Drop 时内存被干净释放。
3. **表达式优先级**（Pratt Parsing）：借助 `chumsky` 的 `pratt` 特性处理算术、逻辑、位运算和比较符的优先级与结合性。
4. **过程宏减负**：AST 节点通过 `crates/sail-sql-macro` 自动派生 `TreeParser` 和 `TreeText`，把成百上千条 SQL 产生式的样板代码压缩到了结构体和枚举定义本身。

---

## 2. 统一中间表示：`sail_common::spec::Plan`

在 Sail 的架构里，**`sail_common::spec`** 是整个前端最核心的枢纽。无论是 SQL 还是 DataFrame API，进入规划器前都会先归一化成 `spec::Plan`：

- **SQL 路径**：`crates/sail-sql-analyzer/src/statement.rs` 中的 `from_ast_statement`（以及 `query.rs`、`expression.rs`、`data_type.rs`、`literal/`）将 AST 转换为 `spec::Plan::Query(spec::QueryPlan)` 或 `spec::Plan::Command(spec::CommandPlan)`。例如 `literal/interval.rs` 专门处理 Spark 繁复的 `INTERVAL` 字面量语法，`literal/datetime.rs` 处理日期时间字面量。
- **Spark Connect 路径**：`crates/sail-spark-connect/src/proto/`（`plan.rs`、`expression.rs`、`data_type.rs`、`literal.rs`、`function.rs`）将 Protobuf 消息逐一转换为同一个 `spec::Plan`。

这一层抽象的工程收益非常大：
- `sail-plan` 完全不需要知道请求来自 SQL、PySpark DataFrame 还是 Arrow Flight SQL（见 `crates/sail-flight/src/service.rs` 中直接调用 `parse_one_statement` -> `from_ast_statement` -> `resolve_and_execute_plan`）；
- 所有 Spark 语义（如表/列解析、函数分派、CTE、窗口、DML）只需要在 `sail-plan` 实现一次。

---

## 3. 核心翻译器：`sail-plan` 与 `PlanResolver`

拿到 `spec::Plan` 后，执行进入 `crates/sail-plan/src/lib.rs` 的核心入口函数 **`resolve_and_execute_plan`**：

```text
spec::Plan
   |
   v  PlanResolver::new(ctx, config).with_shared_ctes().resolve_named_plan(plan)
NamedPlan { plan: LogicalPlan, fields: Option<Vec<String>> }
   |  (记录 InitialLogicalPlan)
   v  ctx.execute_logical_plan(plan) -> (SessionState, LogicalPlan)
   |
   v  plan_with_shared_ctes(&session_state, plan)
      ├── session_state.optimize(&plan)        # 运行 Analyzer + LogicalOptimizer
      ├── rewrite_streaming_plan(plan)         # 若为流计划则注入流算子适配
      └── query_planner.create_physical_plan() # 生成 ExecutionPlan
   |  (记录 FinalLogicalPlan)
   v  rename_physical_plan(plan, &fields)      # 还原 Spark 原始列名（含大小写与重名列）
   |
   v
Arc<dyn ExecutionPlan>
```

### 为什么需要 `NamedPlan` 与 `PlanResolverState`？

DataFusion 的 `DFSchema` 强制要求同一张表或同一层投影中的列名必须唯一（且通常按规范化方式处理），但 Spark 允许 `SELECT a, a FROM t` 这样输出两个同名列，也允许保留原始大小写或复杂表达式文本作为输出列名。

`crates/sail-plan/src/resolver/state.rs` 中的 **`PlanResolverState`** 完美解决了这一矛盾：
- 在逻辑计划内部，Sail 为每个列分配唯一的内部隐藏名（Field ID 风格），彻底规避 DataFusion 对重名列的报错；
- 同时在状态机中维护表源缓存（`TableSourceKey`、`LakePathSourceKey`、`WrittenLookupKey`），确保同一条语句内多次读取同一张表或视图时，即使期间发生临时视图变动或快照推进，也能锁定一致的快照（`LakeSnapshotPins`）；
- `resolve_named_plan` 最终返回 `NamedPlan { plan, fields }`，等物理计划生成完毕后，由 `rename_physical_plan` 在最顶层把内部列名还原为 Spark 用户看到的精确列名。

### 模块化的 Resolver 组织

打开 `crates/sail-plan/src/resolver/`，可以看到按职责精细拆分的子模块：
- `query/`：覆盖 `project`、`filter`、`aggregate`、`join`、`lateral_join`、`window`、`pivoting`、`cte`、`recursion`（递归 CTE）、`time_travel`、`udtf`、`sample`、`na`、`stat` 等 30 余个关系算子；
- `expression/`：覆盖 `attribute`、`cast`、`function`、`lambda`（高阶函数）、`subquery`、`wildcard`、`struct_comparison`、`window` 等；
- `command/`：覆盖 `insert`、`write_v1`、`write_v2`、`write_stream`、`merge`、`update`、`delete`、`row_level`、`checkpoint`、`delta`、`procedure` 等命令；
- `tree/`：专门处理需要从表达式树提取到计划层的特殊语义，包括 `explode.rs`（生成器展开）、`window.rs`（窗口提取）、`exists.rs`、`monotonic_id.rs`、`spark_partition_id.rs`、`seeded_random.rs`。

---

## 4. 自定义逻辑节点与逻辑优化器

标准 DataFusion `LogicalPlan` 无法表达某些 Spark 特有操作，因此 `crates/sail-logical-plan/src/` 定义了一批实现 `UserDefinedLogicalNodeCore` 的扩展节点：
- **基础与兼容算子**：`RangeNode`（`spark.range()`）、`ShowStringNode`（`df.show()` 格式化）、`TailNode`（`df.tail(n)`）、`SchemaPivotNode`（Schema 推断透视）、`BarrierNode`（执行屏障）；
- **分区与标识算子**：`ExplicitRepartitionNode`（区分 `repartition` / `coalesce` / `repartitionByRange`）、`SparkPartitionIdNode`、`MonotonicIdNode`、`SeededRandomNode`、`MapPartitionsNode`（支撑 `mapInPandas` / `mapInArrow` 等）；
- **湖仓与状态算子**：`MergeNode`（`MERGE INTO`）、`RowLevelWriteNode`、`CheckConstraintsNode`、`IdentityGenerateNode`、`RemoteCheckpointCommandNode` / `RemoteCheckpointRelationNode`；
- **流式算子**：`streaming/` 下的 `StreamSourceAdapterNode`、`StreamSourceWrapperNode`、`StreamFilterNode`、`StreamLimitNode`、`StreamCollectorNode`。

### 逻辑分析与优化规则：`sail-logical-optimizer`

在 `crates/sail-logical-optimizer/src/lib.rs` 中，Sail 对 DataFusion 的分析与优化流水线做了精准的外科手术式改造：

1. **Analyzer 规则**（`default_analyzer_rules`）：
   - 前置 `ResolveLambdaVariables`（解析高阶函数 Lambda 参数）与 `NormalizeSubqueryAliases`；
   - **直接替换 DataFusion 内置的 `TypeCoercion`** 为 Sail 自研的 `sail_logical_optimizer::type_coercion::TypeCoercion`，源码明确注释说明 DataFusion 默认类型提升规则与 Spark 不一致；
   - 追加 `ExtractScalarIteratorUDF`：在常量折叠之前，把需要分区流执行的迭代器 UDF（如 `ScalarPandasIter` / `ScalarArrowIter`）提取为独立节点；
   - 在 `crates/sail-session/src/optimizer.rs` 中进一步追加 `ResolveInputFileMetadata`，处理 Spark 的 `input_file_name()` 等虚拟元信息列。
2. **Optimizer 规则**（`default_optimizer_rules`）：
   - 前置 `DecorrelateLateralProjection`，优先把仅在投影中引用外层列的简单 `LATERAL` 子查询改写为 `CrossJoin + Projection`，把复杂情形留给 DataFusion 的 `DecorrelateLateralJoin`；
   - 集成 `NormalizeScalarSubqueryKeys`、`RestorePredicateSubqueryCastKeys`（处理浮点/Decimal 关联键）、`EliminateSorts`、`PruneSeededRandomColumns`、`RewriteBinaryGrouping` 等十余条 Spark 语义修复与优化规则；
   - 在 `crates/sail-session/src/optimizer.rs` 中特意过滤掉 DataFusion 的 `push_down_leaf_projections`，避免破坏部分 Spark 列裁剪边界行为。

---

## 本篇小结

- `sail-sql-parser` 用 `chumsky` + `sail-sql-macro` 实现了无损、支持嵌套注释与 Spark 方言的解析器。
- `sail_common::spec::Plan` 统一了 SQL、Spark Connect、Flight SQL 三条前端入口。
- `sail-plan` 的 `PlanResolver` + `PlanResolverState` 解决了 Spark 重名列与快照一致性问题，配合 `sail-logical-plan` 与 `sail-logical-optimizer` 完成了从 Spark 语义到 DataFusion `LogicalPlan` 的无缝桥接。

下一篇，我们将进入物理计划生成、物理优化器（含自研 `JoinReorder`）与 `sail-function` 函数体系。


---

<a id="part-3"></a>

## 第 03 篇：PhysicalPlan、自定义物理优化器与 Spark 函数体系

> 经过逻辑优化的 `LogicalPlan` 只是“做什么”，真正决定单机与分布式执行效率的，是物理计划翻译、物理优化规则以及底层的向量化函数实现。本篇深入 `sail-session/src/planner.rs`、`sail-physical-plan`、`sail-physical-optimizer` 与 `sail-function`。

---

## 1. 物理计划翻译中枢：`ExtensionQueryPlanner`

在 `crates/sail-session/src/planner.rs` 中，Sail 通过实现 DataFusion 的 `QueryPlanner` 与 `ExtensionPlanner` Trait，把所有自定义逻辑节点翻译为物理 `ExecutionPlan`。

其中最亮眼的设计之一是 **共享 CTE（Shared CTE）物理规划**。在 `ExtensionQueryPlanner::create_physical_plan` 中：
1. 先通过 `shared_cte_bodies(logical_plan)` 按依赖顺序找出所有被多次引用的 CTE 定义；
2. 逐个调用 `plan_shared_cte` 为每个 CTE 单独生成物理计划，并注册到 `SharedCtePlanner`；
3. 再规划主查询，把对 CTE 的多次引用绑定到共享的物理节点（`crates/sail-physical-plan/src/shared_cte/` 中的 `tee.rs` 与 `blocking.rs` 负责多消费者扇出与死锁检测）；
4. 如果检测到某些引用会导致阻塞死锁或策略不允许共享（`decline_shared_ctes` / `restrict_shared_ctes`），则自动回退重新规划，兼顾性能与正确性。

同时，`ExtensionQueryPlanner` 还会通过 `share_equivalent_scalar_subqueries` 合并等价的标量子查询，避免重复扫描同一份底层数据。

在扩展规划器链条上，Sail 串联了多个领域的 `ExtensionPlanner`：
- `ExtensionPhysicalPlanner`：翻译 `RangeNode`、`ShowStringNode`、`TailNode`、`BarrierNode`、`MapPartitionsNode`、`MonotonicIdNode`、`SparkPartitionIdNode`、`ExplicitRepartitionNode`、`RemoteCheckpoint*Node`、`CatalogCommandNode`、`LakeProcedureNode`、流式节点等；
- `DeltaPhysicalPlanner`（`sail-delta-lake`）与 `IcebergPhysicalPlanner`（`sail-iceberg`）：翻译湖仓专属读写、Merge 与维护计划；
- `ListingPhysicalPlanner`、`ConsolePhysicalPlanner`、`NoopPhysicalPlanner`、`PythonPhysicalPlanner`（`sail-data-source`）及 `SystemTablePhysicalPlanner`（`sail-catalog-system`）。

---

## 2. 自定义物理算子：`sail-physical-plan`

打开 `crates/sail-physical-plan/src/`，除了与逻辑节点一一对应的常规算子外，有几类面向分布式与 Spark 语义的物理算子尤为关键：

| 算子结构体 | 源码路径 | 核心作用 |
| :--- | :--- | :--- |
| `RangeRepartitionExec` / `RangePartitionSampleExec` | `range_repartition.rs`、`range_sample.rs`、`range_split.rs` | 实现 Spark 的 `RangePartitioner`：先水塘采样，再由 Driver 计算切分点，最后按区间重分区 |
| `ExplicitRepartitionExec` | `repartition.rs` | 保留用户显式调用的 `repartition(n)` / `coalesce(n)` 意图，防止被默认优化器错误合并 |
| `BarrierExec` | `barrier.rs` | 强制屏障同步，确保上游写操作或准备阶段完全完成后再启动下游读取 |
| `MergeCardinalityCheckExec` | `merge_cardinality_check.rs` | 为 `MERGE INTO` 做基数检查，单条目标行命中多条源行时按 Spark 规范报错 |
| `RemoteCheckpointWriteExec` / `RemoteCheckpointCommitExec` | `remote_checkpoint.rs` | 实现 `df.checkpoint()`，把中间结果持久化到远程对象存储并截断血缘 |
| `CatalogCommandExec` / `LakeProcedureExec` | `catalog_command.rs`、`lake_procedure.rs` | 将 DDL 与湖仓存储过程统一纳入 `ExecutionPlan` 执行模型 |
| `SharedCte`（`tee.rs` / `blocking.rs`） | `shared_cte/` | 单机下用内存/落盘 Tee 广播共享 CTE，集群下交由分布式 Stage 多消费处理 |

---

## 3. 物理优化流水线：`sail-physical-optimizer`

`crates/sail-physical-optimizer/src/lib.rs` 中的 **`get_physical_optimizers`** 完整编排了 30 余条物理优化规则的执行顺序。Sail 不是简单在 DataFusion 规则后面追加，而是把自研规则精准地“插针”到 DataFusion 规则的各个阶段：

```text
1. OutputRequirements (Add) -> AggregateStatistics -> EliminateConstantJoin
2. [可选] JoinReorder (Sail 自研动态规划多表连接重排)
3. JoinSelection -> SelectSemiJoinBuildSide (Sail)
4. OptimizeCorrelationCasts (Sail) -> FilterPushdown -> WindowTopN (Sail)
5. WrapInputFileMetadataSource -> PushDownInputFileMetadata (Sail 虚拟列下推)
6. ResolveWriterInputs -> OffsetSafeRequirements -> OptimizeScanPartitions (Sail)
7. CombinePartialFinalAggregate -> OptimizeAggregateOrder -> ContextSafeProjectionPushdown (Sail)
8. OutputRequirements (Remove) -> TopKAggregation -> LimitPushPastWindows -> LimitPushdown
9. PushdownSort -> EnsureCooperative -> PostFilterPushdown (Sail)
10. KeepPartitionSensitiveInputs -> RemoveSatisfiedKeyDistribution
    -> RewriteExplicitRepartition -> RewriteCollectLeftHashJoin -> EnforceBarrierPartitioning
```

下面重点剖析其中 4 个最具工程含金量的自研物理优化规则：

### 3.1 自研代价驱动多表重排：`JoinReorder`

位于 `crates/sail-physical-optimizer/src/join_reorder/`，这是一个非常扎实的动态规划（DP）连接重排器，模块划分堪比教科书：
- `graph.rs` & `builder.rs`：从物理计划树提取连续的 Join 关系，构建超图/连接图；
- `cardinality_estimator.rs` & `cost_model.rs`：结合表统计信息（配合 `statistics.rs` 的 `sail_statistics_registry()`）估算中间结果基数与 Join 代价；
- `enumerator.rs` & `dp_plan.rs` & `join_set.rs`：通过位图集合 `JoinSet` 枚举最优连接顺序与连接树形态；
- `reconstructor.rs`：将选出的最优 DP 计划重建回 DataFusion `ExecutionPlan`，同时遵守 `SharedCteRestrictions` 约束，避免破坏共享 CTE 边界。

### 3.2 窗口 Top-N 优化：`WindowTopN`

针对分析查询中极高频的 `SELECT ... FROM (SELECT *, row_number() OVER (PARTITION BY k ORDER BY v DESC) AS rn FROM t) WHERE rn <= 10`，`crates/sail-physical-optimizer/src/window_topn.rs` 将紧跟在 `WindowExec` 之上的 `Filter(rn <= k)` 识别并下推，避免对整个分区做全量排序。

### 3.3 分布式与分区安全规则

- **`KeepPartitionSensitiveInputs`**（`partition_sensitive.rs`）：保护 `SparkPartitionIdExec`、`MonotonicIdExec`、`SeededRandomExec` 等对输入分区编号敏感的算子，防止上游分区数被意外合并或重排。
- **`RewriteExplicitRepartition`**（`explicit_repartition.rs`）：在分区敏感算子确认边界之后，将 `ExplicitRepartitionExec` 改写为标准的 Round-Robin 或 Hash `RepartitionExec`。
- **`RewriteCollectLeftHashJoin`**（`collect_left.rs`）：调整 `CollectLeft` 广播模式下的 Hash Join 形态，使其在分布式 Stage 切分时正确触发 Broadcast Shuffle。
- **`EnforceBarrierPartitioning`**（`barrier.rs`）：确保 `BarrierExec` 两侧的分区要求与分布式调度约束一致。
- **`ContextSafeProjectionPushdown`**（`projection_pushdown.rs`）：替代默认投影下推，保证在存在上下文相关表达式（如文件元数据列）时不会把必需列裁剪掉。

---

## 4. Spark 兼容函数体系：`sail-plan/src/function` 与 `sail-function`

Spark SQL 拥有超过 400 个内置标量、聚合、窗口和生成器函数。Sail 在函数兼容上采用了非常务实的三层复用策略：

```text
Spark 函数调用 (spec::Expr::UnresolvedFunction)
         |
         v  crates/sail-plan/src/function/ (函数名路由与参数适配层)
         |   ├── scalar/ (array, bitwise, collection, conditional, conversion,
         |   │            csv, datetime, geo, hash, jev, json, lambda, map, math,
         |   │            misc, predicate, string, struct, url, variant, vector, xml)
         |   ├── aggregate.rs / window.rs / generator.rs / table/
         |
         +---> 1. 直接复用 DataFusion 内置函数 (datafusion-functions / nested)
         +---> 2. 复用上游 datafusion-spark (Cargo.toml 中显式引入)
         +---> 3. 语义有差异或上游缺失 --> 调用 crates/sail-function 自研 UDF
```

打开 `crates/sail-function/src/`，可以看到 Sail 自己补齐的重量级向量化函数实现：
- **草图与位图聚合**（`aggregate/` + `utils/`）：基于 `datasketches` 和 `roaring` 实现 Spark 兼容的 `hll_sketch`、`theta_sketch`、`count_min_sketch`，以及 `bitmap_construct_agg`、`bitmap_and_agg`、`bitmap_or_agg`。
- **统计与分位数聚合**：`percentile`、`approx_percentile`、`percentile_disc`、`kurtosis`、`skewness`、`regr`（线性回归族）、`mode`、`histogram_numeric`、`max_min_by`、`try_avg`、`grouping_id`、`vector_avg`、`vector_sum`。
- **半结构化 Variant 与嵌套支持**：`schema_of_variant_agg`（配合 `parquet-variant` / `parquet-variant-compute` 支持 Spark 4.0 Variant 类型）。
- **核心标量与窗口辅助**：
  - `scalar/explode.rs`：支撑 `explode` / `posexplode` / `inline`；
  - `scalar/spark_order_key.rs` 与 `scalar/normalize_float_keys.rs`：解决 Spark 中 `NaN`、`-0.0` 与 `+0.0` 在排序和哈希分组时的精确等价语义；
  - `scalar/mixed_numeric.rs` 与 `scalar/correlation_cast.rs`：处理混合数值比较与关联子查询类型转换；
  - `window/first_last_value.rs` 与 `window/ntile.rs`：严格对齐 Spark 的 `ignore_nulls` 与分桶边界行为。

---

## 本篇小结

- `ExtensionQueryPlanner` 是逻辑到物理的翻译总控，内置了共享 CTE 的规划与防死锁回退机制。
- `sail-physical-plan` 补齐了区间采样重分区、屏障同步、Merge 基数校验、远程 Checkpoint 等关键物理算子。
- `sail-physical-optimizer` 通过 30 余条精细编排的规则（包含自研动态规划 `JoinReorder`、`WindowTopN` 和一系列分布式安全规则），让物理计划既高效又贴合 Spark 语义。
- `sail-plan/src/function/` 与 `sail-function` 共同构成了“复用 DataFusion + 复用 `datafusion-spark` + 自研补齐”的三层函数兼容体系。

下一篇，我们将揭开 Sail 最激动人心的部分：分布式执行引擎——Actor 框架、Driver/Worker 调度、Arrow Flight Shuffle 与 Apache Celeborn 集成。


---

<a id="part-4"></a>

## 第 04 篇：分布式执行核心——Actor 框架、Driver/Worker、Flight 与 Celeborn

> Apache DataFusion 本身是单机多线程引擎，Sail 如何在不魔改 DataFusion 内核的前提下，把它扩展成支持 Local Cluster 与 Kubernetes 集群的分布式引擎？本篇深入 `sail-common/src/actor.rs`、`sail-execution`、`sail-flight` 与 `sail-celeborn`。

---

## 1. 极简而优雅的 Actor 框架：`sail-common/src/actor.rs`

分布式调度系统充满异步事件（心跳、任务状态回调、Worker 上下线、Shuffle 完成通知、优雅停机）。如果用满屏的 `Arc<Mutex<State>>`，极易产生死锁与状态竞态。Sail 在 `crates/sail-common/src/actor.rs` 中仅用 680 行代码就写出了一个与 Tokio 深度融合的轻量级 Actor 框架：

- **核心抽象 `Actor<Q = BoundedMailbox>`**：
  - 支持 `BoundedMailbox`（默认容量 `ACTOR_CHANNEL_SIZE = 8`，自带背压）与 `UnboundedMailbox`；
  - 生命周期只有 3 个异步方法：`start(&mut self, ctx)`、`receive(&mut self, ctx, msg) -> ActorAction`（返回 `Continue` 或 `Stop`）、`stop(self, ctx)`。
- **结构化并发与级联清理 `ActorContext`**：
  - 持有 `tasks: JoinSet<()>` 与 `children: ActorSystem`；
  - 当 Actor 需要在不阻塞事件循环的前提下做耗时 I/O 时，调用 `ctx.spawn(fut)`；当父 Actor 退出或 Drop 时，所有派生的后台任务与子 Actor 会自动被取消和回收。
- **原生分布式链路追踪**：消息外层包裹 `MessageEnvelope<M>`，要求 `Message: SpanAssociation`，自动跨异步通道传递 `fastrace::SpanContext`，让一条 SQL 从 gRPC 到 Driver 再到 Worker 的全链路耗时在 OpenTelemetry 中一目了然。

整个 Sail 集群就是一棵清晰的 Actor 树：

```text
SessionManagerActor (crates/sail-session)
   └── DriverActor (每 Session 一个, crates/sail-execution/src/driver/)
         ├── TaskRunnerActor (Driver 本地执行单分区/收集阶段)
         ├── LifecycleManagerActor (可选, Celeborn 模式下管理 Shuffle 生命周期)
         └── ShuffleClientActor (可选, Celeborn 客户端)

WorkerActor (每 Worker 进程一个, crates/sail-execution/src/worker/)
   ├── TaskRunnerActor (真正执行 DataFusion ExecutionPlan 分区)
   ├── PeerTracker (跟踪集群内其他 Worker 地址)
   └── ShuffleClientActor (可选, Celeborn 客户端)
```

---

## 2. 从单机 `ExecutionPlan` 到分布式 `JobGraph`

当 `JobService` 收到物理计划并在集群模式下运行时，核心转换发生在 `crates/sail-execution/src/job_graph/mod.rs` 与 `planner.rs`。

**`JobGraph`** 将一棵单机 DataFusion 物理计划树切割成拓扑有序的多个 **`Stage`**（每个 Stage 包含若干个 `partition`，每个 partition 的一次运行就是一个 `Task` 及若干重试 `Attempt`，Task 输出按路由拆分为多个 `Channel`）：

1. **Stage 切分边界**：遇到需要跨节点重分布数据的算子（如 `RepartitionExec`、`CoalescePartitionsExec`、`CollectLeft` 的 `HashJoinExec`、`CrossJoinExec`、`BarrierExec`、`RangeRepartitionExec` 等），`JobGraph` 在此处“剪开”计划树：
   - 上游 Stage 顶部插入 **`ShuffleWriteExec`**（`crates/sail-execution/src/plan/shuffle_write.rs`），按 `ShufflePartitioning` 把数据路由写入下游 Channel；
   - 下游 Stage 底部插入 **`StageInputExec`**（`crates/sail-execution/src/plan/stage_input.rs`），在实际派发任务时替换为具体的 **`ShuffleReadExec`**（`crates/sail-execution/src/plan/shuffle_read.rs`）。
2. **动态区间 Shuffle**（`RangeShuffle`）：对于 `ORDER BY` 或 `repartitionByRange`，切分点在编译期是未知的。`JobGraph` 专门维护了 `range_shuffles: Vec<RangeShuffle>`：
   - 先由上游采样 Stage 算出样本，再在 Driver 本地运行 `split_points` Stage 确定区间切分点与最终分区数；
   - 随后 Driver 调用 `JobGraph::resize_range_shuffle(shuffle, partitions)` 动态调整 writer Stage 及其所有下游 Stage 的 Channel 与分区数，再解锁下游 Stage 调度。
3. **跨节点物理计划序列化**：`crates/sail-execution/src/proto/`（`codec.rs`、`encode.rs`、`decode.rs`、`converter.rs`）基于 `datafusion-proto` 扩展了自定义编解码器，把 Sail 所有自定义物理算子（包括 Delta/Iceberg/Python UDF/Shuffle 节点）序列化为 Protobuf 字节流，随任务定义发给远程 Worker。

---

## 3. Driver 与 Worker 的调度协作

### Driver 侧四大组件

在 `crates/sail-execution/src/driver/actor/core.rs` 中，`DriverActor` 内部组合了四个职责纯粹的状态机模块：
- **`JobScheduler`**（`driver/job_scheduler/`）：维护所有 Job 的 Stage 拓扑图、依赖就绪状态（`topology.rs`）与 `RangeShuffle` 屏障，决定哪些 Task 可以进入可调度队列；
- **`TaskAssigner`**（`driver/task_assigner/`）：将待执行 Task 分配给空闲的 Worker Slot（考虑本地性、重试次数与失败隔离）；
- **`WorkerPool`**（`driver/worker_pool/`）：管理 Worker 生命周期（启动、注册、心跳、下线），底层通过 `WorkerManager` Trait 抽象两种部署模式：
  - `LocalWorkerManager`（`worker_manager/local.rs`）：在本机以独立 Tokio Task 或进程启动多个 Worker，零运维体验分布式；
  - `KubernetesWorkerManager`（`worker_manager/kubernetes.rs`）：直接通过 `kube` + `k8s-openapi` 动态创建和回收 Worker Pod。
- **`WorkerScaler`**（`driver/worker_scaler/`）：根据积压任务量动态决定扩容或缩容 Worker 数量。

### Worker 侧执行闭环

`WorkerActor`（`crates/sail-execution/src/worker/actor/core.rs`）启动后：
1. 通过 `DriverClientSet` 连接 Driver 注册自身地址与 Slot 容量，并注入 `set_metric_sender` 把 Worker 侧的 OpenTelemetry 指标周期性回传给 Driver；
2. 收到 Driver 派发的任务后，交由子 Actor **`TaskRunnerActor`**（`crates/sail-execution/src/task_runner/`）反序列化物理计划并在 Worker 的 `SessionContext` 中驱动 DataFusion 异步流执行；
3. 执行状态（Running / Succeeded / Failed）与输出流定位信息实时上报 Driver，Driver 随之解锁下游 Stage 或触发失败重试。

---

## 4. 三套 Shuffle 后端与 Arrow Flight 双重角色

Sail 在 `crates/sail-execution/src/shuffle.rs` 中抽象了 **`ShuffleBackendKind`**，支持三种可插拔的 Shuffle 传输后端：

```text
ShuffleWriteExec (Task 输出)
       |
       +---> [1] Flight 模式 (默认)
       |         LocalStreamManager (内存队列 + 溢写)
       |         下游通过 TaskStreamFlightClient --(Arrow Flight DoGet + TaskStreamTicket)--> 上游 TaskStreamFlightServer
       |
       +---> [2] Storage 模式
       |         StorageStreamManager 直接将 Shuffle 数据压缩写入共享对象存储 (S3/GCS/HDFS 等)
       |         下游按路径拉取，适合无状态弹性 Spot Worker 场景
       |
       +---> [3] Celeborn 模式
                 sail-celeborn: Push-based 远程 Shuffle 服务
                 Driver 托管 LifecycleManagerActor，Worker 通过 ShuffleClientActor 推送/拉取分区数据
```

### 4.1 Arrow Flight Shuffle 细节

在 `crates/sail-execution/src/stream/service/server.rs` 中，`TaskStreamFlightServer<K>` 实现了标准 `arrow_flight::flight_service_server::FlightService`：
- 下游拉取数据时发送包含 `TaskStreamTicket`（编码了 `job_id`、`stage`、`partition`、`attempt`、`channel` 以及是否消费即释放 `release` 标志）的 `DoGet` 请求；
- 上游通过 `TaskStreamFetcher` 从 `LocalStreamManager` 获取对应的 `TaskStreamSource`，再用 `FlightDataEncoderBuilder` 将 Arrow `RecordBatch` 编码为 FlightData 流（支持配置 Shuffle 压缩算法）发回下游；
- `ShuffleBuffer` 与 `ShuffleCompact`（`crates/sail-execution/src/plan/shuffle_buffer.rs`、`shuffle_compact.rs`）负责小批次合并，避免网络帧碎片化。

> **区分 `sail-flight` 与 `sail-execution` 的 Flight**：`crates/sail-flight/src/service.rs` 中的 `SailFlightSqlService` 是面向外部 BI/JDBC 客户端的 **Arrow Flight SQL 前端服务**（接收 SQL 字符串，走 `parse_one_statement` -> `from_ast_statement` -> `resolve_and_execute_plan`）；而 `sail-execution/src/stream/service/` 是集群内部节点间传输中间数据的 **Arrow Flight Shuffle 通道**。

### 4.2 原生 Rust 实现 Apache Celeborn 客户端：`sail-celeborn`

对于超大规模 Shuffle，Sail 在 `crates/sail-celeborn` 中用纯 Rust 实现了 Apache Celeborn 协议客户端：
- `protocol/transport.rs`：直接兼容 Celeborn 的底层帧传输协议；
- `master/client.rs` 与 `worker/client.rs`：分别与 Celeborn Master（申请 Shuffle Slot、心跳、分区切分）和 Celeborn Worker（PushData / FetchChunk）通信；
- `lifecycle/actor/`：**`LifecycleManagerActor`** 运行在 `DriverActor` 内部，集中与 Celeborn Master 交互；而各 `WorkerActor` 上只挂载轻量的 `RemoteLifecycleManager`（通过 Driver gRPC 转发控制请求）与 `ShuffleClientActor`（直连 Celeborn Worker 读写数据），完美复用 Celeborn 的主从分工模型。

---

## 本篇小结

- Sail 自研的 `sail-common/src/actor.rs` 用极小的代码量实现了带背压、结构化并发与 `fastrace` 链路追踪的 Actor 体系。
- `JobGraph` 将 DataFusion 物理计划自动切分为分布式 Stage，并原生支持需要运行时采样的动态 `RangeShuffle`。
- `DriverActor` + `WorkerActor` + `TaskRunnerActor` 配合本地/K8s `WorkerManager`，以及 Flight / Storage / Celeborn 三套 Shuffle 后端，构建出了生产级的云原生分布式执行内核。

下一篇，我们将深入湖仓与存储层：原生 Delta Lake、Apache Iceberg、7 种 Catalog 抽象与多层缓存架构。


---

<a id="part-5"></a>

## 第 05 篇：Lakehouse 与存储层——Delta Lake、Iceberg、多 Catalog 与缓存体系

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


---

<a id="part-6"></a>

## 第 06 篇：Python UDF 执行机制与二次开发实战切入点

> 在 PySpark 生态中，Python UDF 往往是性能黑洞。Sail 选择用 `PyO3` 在 Rust 进程内直接嵌入 CPython 并借助 Arrow 零拷贝交互，彻底重塑了 UDF 执行路径。本篇前半段深入 `sail-python-udf` 源码，后半段则为你整理一份清晰的“改代码实战地图”。

---

## 1. 进程内 Python UDF 架构：`sail-python-udf`

传统 Apache Spark 执行 Python UDF 时，JVM Executor 必须通过本地 Socket 连接独立的 Python Worker 子进程，将数据序列化过去、算完再序列化回来。而 Sail 本身是原生 Rust 进程，直接在进程内通过 `PyO3` 初始化 CPython，并借助 `arrow-pyarrow` 实现 Rust Arrow `Array` / `RecordBatch` 与 Python `pyarrow.Array` / `pyarrow.RecordBatch` 之间的 C Data Interface 零拷贝交换。

### 1.1 覆盖全家族的 PySpark UDF 形态

打开 `crates/sail-python-udf/src/udf/`，可以看到 Sail 针对 PySpark 不同粒度的 UDF 实现了完整适配：

| 实现文件 | 核心结构体 / 类型 | 对应 PySpark API 与执行方式 |
| :--- | :--- | :--- |
| `pyspark_udf.rs` | `PySparkUDF` (`Batch` / `ArrowBatch` / `ScalarPandas` / `ScalarArrow`) | 普通标量 `@udf`、`@pandas_udf` 与 Spark 4.0 原生 `@arrow_udf`，实现 DataFusion `ScalarUDFImpl` |
| `pyspark_scalar_iter_udf.rs` | `PySparkScalarIterUDF` (`ScalarPandasIter` / `ScalarArrowIter`) | 迭代器标量 UDF，在逻辑分析阶段被 `ExtractScalarIteratorUDF` 提取为分区流算子 |
| `pyspark_map_iter_udf.rs` | `PySparkMapIterUDF` | `df.mapInPandas()` / `df.mapInArrow()`，通过 `MapPartitionsExec` 驱动 |
| `pyspark_group_map_udf.rs` | `PySparkGroupMapUDF` | `df.groupby(...).applyInPandas()` / `applyInArrow()` |
| `pyspark_cogroup_map_udf.rs` | `PySparkCogroupMapUDF` | `df1.groupby(...).cogroup(df2.groupby(...)).applyInPandas()` |
| `pyspark_udaf.rs` | `PySparkUDAF` | 聚合型 Pandas/Arrow UDF（配合 `accumulator.rs`） |
| `pyspark_udtf.rs` | `PySparkUDTF` | Spark 3.5+ 表值函数 `@udtf`（`TableFunction`） |

### 1.2 跨版本反序列化兼容：`cereal/pyspark_udf.rs`

PySpark 客户端通过 Spark Connect 发过来的 UDF `command` 字段，本质上是 `cloudpickle` 序列化后的字节流，而且不同版本的 PySpark（3.x、4.0、4.1、4.2、4.3）对 `pyspark.worker.read_udfs` 的流式帧头格式要求各不相同。

`crates/sail-python-udf/src/cereal/pyspark_udf.rs` 中的 **`PySparkUdfPayload`** 非常聪明地复用了 Python 侧原生反序列化器：
1. `PySparkUdfPayload::build` 根据探测到的运行时 `PySparkVersion`（`V3` / `V4_0` / `V4_1` / `V4_2` / `V4_3`），将 `eval_type`、配置键值对、`input_types` Schema JSON 与 `command` 字节重新封装成目标版本 `pyspark.worker` 期望的标准二进制帧；
2. `PySparkUdfPayload::load` 在首次执行时（通过 `LazyPyObject` 懒加载缓存，见 `crates/sail-python-udf/src/lazy.rs`）把字节包裹进 `io.BytesIO`，直接调用 `pyspark.worker.read_udfs(CPickleSerializer(), ...)` 还原出可调用的 Python 函数对象。

这样既无需用 Rust 重写复杂的 `cloudpickle` 解析器，又能自动跟进 PySpark 多版本演进。

### 1.3 GIL、Tokio 与背压的精妙解耦：`PyMapStream`

在 Rust 异步引擎里内嵌同步的 Python 解释器，最容易踩的坑是**在 Tokio 工作线程里直接拿 GIL 阻塞整个异步执行器，或者在持有 GIL 时同步等待下游导致死锁**。

`crates/sail-python-udf/src/stream.rs` 中的 **`PyMapStream`** 与 **`PyInputStream`** 给出了教科书级的解法：

```text
DataFusion 上游 SendableRecordBatchStream (Tokio 异步流)
        |
        v  (在专用 OS 线程 std::thread::spawn 中运行 Python)
PyInputStream::__next__()
   ├── 1. py.detach(|| handle.block_on(state.lock().await.next()))
   │      -> 主动释放 Python GIL，阻塞等待 Tokio 上游吐出下一个 RecordBatch
   │      -> 同时 select! 监听 oneshot 停止信号，下游取消时立即退出
   └── 2. batch.try_to_py(py, large_var_types)
          -> 重新拿回 GIL，通过 arrow-pyarrow 零拷贝转成 PyArrow RecordBatch 交给 Python 迭代器
        |
        v  Python UDF 迭代产出结果批次 -> RecordBatch::from_pyarrow_bound()
tokio::sync::mpsc::channel(16)  (带背压的有界通道 OUTPUT_CHANNEL_BUFFER = 16)
        |
        v
ReceiverStream<Result<RecordBatch>> ---> DataFusion 下游算子
```

注意几个极其关键的工程细节：
- **专用 OS 线程而非 `tokio::spawn`**：源码注释明确写着，由于 Python 迭代器内部存在阻塞拉取，必须用 `std::thread::spawn` 隔离，防止饿死 Tokio 核心调度线程；
- **`py.detach(...)` 释放 GIL**：在等待上游 I/O 或计算数据时释放 GIL，允许同进程内其他分区的 Python UDF 线程并行推进；
- **有界背压与取消信号**：输出端使用容量为 16 的有界 `mpsc::channel`，配合 `oneshot` 停止信号，如果下游触发 `LIMIT 10` 提前终止，Drop `PyMapStream` 时会立刻唤醒并优雅回收 Python 线程。

---

## 2. 二次开发切入点与改代码实战指南

读完前五篇与本篇，如果你想基于 Sail 做定制开发或向社区提 PR，下面这份“按需定位”的实战地图能帮你迅速找到修改入口与验证方法。

### 场景 A：新增一个 Spark 兼容内置函数

1. **先查上游**：检查 `datafusion-functions` 和 `datafusion-spark` 是否已有完全等价实现；若语义一致，只需在 `crates/sail-plan/src/function/scalar/`（或 `aggregate.rs` / `window.rs`）中添加路由映射即可。
2. **需要自研实现**：
   - 在 `crates/sail-function/src/{scalar,aggregate,window}/` 下新建模块，实现 `ScalarUDFImpl` / `AggregateUDFImpl` / `WindowUDFImpl`；
   - 在 `crates/sail-plan/src/function/` 对应分类模块中注册函数名及参数类型适配（注意 Spark 隐式类型转换与 `NULL` 处理）。
3. **验证**：编写单元测试，并在 `crates/sail-gold-test`（基于 `insta` 快照测试框架）或 Python 端 PySpark 兼容性测试集中补充用例。

### 场景 B：新增一条逻辑或物理优化规则

1. **逻辑层**：
   - 在 `crates/sail-logical-optimizer/src/` 下新增实现 `AnalyzerRule` 或 `OptimizerRule` 的结构体；
   - 在 `crates/sail-logical-optimizer/src/lib.rs` 的 `default_analyzer_rules()` 或 `default_optimizer_rules()` 中按依赖顺序插入（注意与 `TypeCoercion`、子查询去关联规则的先后关系）。
2. **物理层**：
   - 在 `crates/sail-physical-optimizer/src/` 下实现 `PhysicalOptimizerRule`；
   - 在 `crates/sail-physical-optimizer/src/lib.rs` 的 `get_physical_optimizers()` 中找到正确阶段挂载（如需要在 `JoinSelection` 之前还是在 `RewriteExplicitRepartition` 之后）。

### 场景 C：新增自定义逻辑/物理算子（支持分布式执行）

1. 在 `crates/sail-logical-plan/src/` 定义 `UserDefinedLogicalNodeCore`；
2. 在 `crates/sail-physical-plan/src/` 定义对应的 `ExecutionPlan`；
3. 在 `crates/sail-session/src/planner.rs` 的 `ExtensionPhysicalPlanner` 中添加逻辑节点到物理节点的翻译分支；
4. **切勿遗漏分布式序列化**：在 `crates/sail-execution/src/proto/`（`encode.rs`、`decode.rs`、`codec.rs` 及对应 `.proto` 文件）中为新物理算子补充编解码逻辑，否则在 Local Cluster / K8s 集群模式下派发任务到 Worker 时会报编解码错误！

### 场景 D：接入一个新的企业内部 Catalog

1. 参考 `crates/sail-catalog-memory` 或 `crates/sail-catalog-iceberg`，新建 `crates/sail-catalog-<name>`；
2. 实现 `crates/sail-catalog/src/provider/mod.rs` 中的 `CatalogProvider` Trait（按需覆写 `canonical_namespace`、`case_insensitive_identifiers`、`vended_credentials_enabled` 及湖仓提交钩子）；
3. 在 `crates/sail-common/src/config/` 添加对应配置项，并在 `crates/sail-session/src/catalog.rs` 的 `create_catalog_manager` 中注册构建逻辑。

### 场景 E：开发规范与防踩坑清单

- **严守 Workspace Clippy 红线**：切记根目录 `Cargo.toml` 禁用了 `unwrap_used`、`expect_used`、`panic`、`dbg_macro`、`todo`，提交代码前务必运行 `cargo clippy --workspace --all-targets`。
- **绝不在 Actor `receive()` 中长时间阻塞**：在 `DriverActor`、`WorkerActor`、`SessionManagerActor` 中修改代码时，任何网络 RPC 或重型 I/O 都应通过 `ctx.spawn(...)` 异步执行完成后再通过 `handle.send(...)` 回传消息，避免卡死整个 Actor 邮箱。
- **区分本地与集群测试**：修改 `sail-physical-optimizer`、`sail-delta-lake` 或 `sail-object-store` 时，除了单机模式，务必在 `LocalCluster` 模式下验证跨 Worker 计划序列化、Shuffle 与 Vended Credentials 拉取是否正常。

---

## 本篇小结

- `sail-python-udf` 通过进程内 `PyO3`、`arrow-pyarrow` 零拷贝、`PySparkUdfPayload` 跨版本帧封装，以及 `PyMapStream` 的“专用 OS 线程 + `py.detach` 释放 GIL + 有界背压通道”设计，兼顾了极致性能与异步运行时安全。
- 借助清晰的 Crate 分层，无论是加函数、加优化规则、加分布式物理算子还是接新 Catalog，都有唯一且可预测的代码切入点。

如果需要随时速查专业名词或 Crate 映射，请翻阅 [glossary.md](glossary.md)。


---

<a id="part-7"></a>

## LakeSail（`sail`）核心术语与 Crate 速查表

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

