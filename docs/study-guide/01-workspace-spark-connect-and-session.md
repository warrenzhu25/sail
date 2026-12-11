# 第 01 篇：Workspace 全景、Spark Connect gRPC 入口与 Session 生命周期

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
