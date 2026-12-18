# 01 Spark Connect 与统一计划翻译：从 PySpark / SQL 到高效物理计划的全链路拆解

当你把 PySpark 代码里的连接串改成 `SparkSession.builder.remote("sc://sail-host:50051").getOrCreate()` 时，一行业务逻辑都没改，LakeSail 却能精准执行复杂的 `groupBy`、窗口函数、递归 CTE、多表关联以及大量充满历史细节的 Spark SQL 方言。这背后并不是什么黑盒魔法，而是一套极其严谨的 **多协议接入 + 会话隔离 + 统一中间表示 + Spark 语义编译器**。

本章将把这条前端编译流水线的每一个齿轮完全拆开：从客户端发出一个 gRPC 请求开始，一直追踪到它变成一棵经过 30 余条物理优化规则打磨的 DataFusion `ExecutionPlan`。读完这一章，你将彻底掌握无 JVM 的 Spark 前端是如何从零建成的。

---

## 一、前置背景知识：四个必须先吃透的编译基础

### 1. 逻辑计划（LogicalPlan）与物理计划（ExecutionPlan）

执行一条查询很像给施工队下达建筑任务：
- **逻辑计划** 表达的是 **目标是什么**（What）：例如“扫描订单表和用户表，过滤掉金额小于 100 的订单，按 `user_id` 关联，最后按地区分组求和”。它只关心关系代数的等价语义，不关心底层用 Hash Join（哈希连接，把小表建成内存哈希表供大表探查）还是 Sort-Merge Join（排序归并连接，两表先按连接键排序再双指针归并），也不关心数据怎么分片。
- **物理计划** 表达的是 **具体怎么干**（How）：例如“用 Parquet Page Index（Parquet 文件内的页级最小/最大值索引）只读需要的列并裁剪行组 → 小表走广播收集 → 大表走 HashJoin 探查 → 本地部分聚合（Partial HashAggregate）→ 按地区哈希重分区 → 全局最终聚合（Final HashAggregate）”。

查询优化器分为两段：**逻辑优化器** 做与物理实现无关的等价代数改写（如谓词下推、子查询去关联、隐式类型对齐）；**物理优化器** 则结合表统计信息、分区分布、排序属性和代价模型，决定具体的执行算子与数据重分布策略。

### 2. 解析器组合子（Parser Combinators） vs ANTLR

传统数据库和 Spark 官方普遍使用 **ANTLR**（Another Tool for Language Recognition，经典语法解析器代码生成器）：先写一份 `.g4` 文本语法文件，再用外部工具生成数万行庞大的 Java 解析器代码。它的缺点是生成代码晦涩难懂、与宿主语言类型系统割裂，且很难在 Rust 工程里优雅维护。

**解析器组合子**（Parser Combinators，如 Rust 的 `chumsky`）采用完全不同的思路：每个微小语法规则（比如“识别一个关键字”、“识别一个括号表达式”）都是一个普通且强类型的 Rust 函数；复杂语法规则通过 `.then()`、`.or()`、`.repeated()` 等高阶函数像搭乐高一样直接组合出来。配合 **Pratt Parsing**（运算符优先级解析算法），它可以极其自然地处理乘除高于加减、左结合与右结合等复杂表达式优先级，并且全程享受 Rust 编译期类型检查。

### 3. 为什么标准 SQL 引擎直接跑 Spark SQL 会处处报错？

Apache DataFusion 自带了基于 `sqlparser-rs` 的解析器和标准 PostgreSQL 风格的类型系统，但如果直接把线上 Spark SQL 喂给它，十条里往往有八条会报错或算错，原因在于 Spark 十余年积累的深厚方言鸿沟：
- **词法与语法差异**：反引号标识符、前缀原始字符串 `r'...'` 与十六进制字面量 `X'...'`、嵌套多行注释 `/* 外层 /* 内层 */ 结束 */`、`LATERAL VIEW EXPLODE`、`DISTRIBUTE BY`、`CLUSTER BY`、`PIVOT / UNPIVOT`、优化提示 `/*+ BROADCAST(t) */`，以及 Delta/Iceberg 专属 DDL（数据定义语言，如建表/删表）/DML（数据操作语言，如插删改合并）。
- **隐式类型转换（Type Coercion）与 ANSI 模式差异**：在传统非 ANSI（美国国家标准学会，SQL 中指严格遵循标准报错语义的模式）模式（`spark.sql.ansi.enabled = false`）下，字符串 `"123"` 与数值比较/运算会自动隐式转换，非法字符串转数字或浮点数除以 `0` 返回 `NULL` 而非抛错；而从 Spark 4.0 起默认开启 ANSI 模式（`spark.sql.ansi.enabled = true`），除以 `0` 会抛出 `DIVIDE_BY_ZERO`，非法字符串转换也会直接报错。Sail 通过会话级 `spark.sql.ansi.enabled` 控制双模式分支，并严格对齐 Spark 中 `NaN`（Not a Number，浮点数“非数值”标记）、`-0.0` 与 `+0.0` 的排序与哈希等价规则（`NaN = NaN` 为真且排在所有数值之后，`-0.0` 与 `+0.0` 哈希等价）。
- **大小写策略、重名列与规范化列名**：Spark 默认按大小写不敏感解析列名（`spark.sql.caseSensitive = false`），但输出时保留原始大小写；同时允许 `SELECT a, a FROM t` 输出同名列，并对未命名表达式（如 `SELECT a+1`）按 Spark 规范化打印规则生成输出列名 `(a + 1)`。

### 4. Spark Connect gRPC 与断线重连语义

在 Spark Connect 协议中，客户端通过 `ExecutePlan` 发起一个 **服务端流式 RPC**（Server-Streaming gRPC）。但现实网络会抖动、Notebook 浏览器会短暂断线。为此协议设计了 **可重连执行**（Reattachable Execute）：服务端必须给发出的每一条响应打上唯一 `response_id` 并暂存；客户端断线后可以携带上次收到的 `response_id` 调用 `ReattachExecute` 从断点无缝续传，并在安全消费后调用 `ReleaseExecute` 通知服务端释放缓存。

---

## 二、协议入口与多租户会话管理

### 1. `SparkConnectServer` 与可重连环形缓冲 `ExecutorBuffer`

当 PySpark 客户端执行 `df.collect()` 时，gRPC 请求抵达 `sail-spark-connect` 中的 `SparkConnectServer`（基于 Rust 异步 gRPC 框架 `tonic` 实现，默认开启 Gzip/Zstd [高效开源压缩算法] 压缩）。其核心 RPC 分发如下：

- **`execute_plan`**：先通过 `resolve_session` 校验 36 字符 UUID（通用唯一识别码）格式的 `session_id` 和 `client_observed_server_side_session_id`，向会话管理器获取对应 `SessionContext`。然后按 `Plan.op_type` 分流：
  - `OpType::Root(relation)`：执行关系查询，把结果分批转为 Arrow IPC 格式的 `ArrowBatch` 流式发回。
  - `OpType::Command(cmd)`：执行命令，涵盖 `SqlCommand`、`WriteOperation` / `WriteOperationV2`、`CreateDataframeView`、`RegisterFunction`、`MergeIntoTableCommand`、`CheckpointCommand` 以及流查询控制命令。
  - **控制面隔离优化**：`is_control_command` 会识别流式控制命令（如查询状态、停止流作业），将其直接调度到 **主运行时**（`primary` Tokio Runtime）执行，确保即便计算线程池（`compute` Runtime）被重查询打满，控制指令依然毫秒级响应。
- **`analyze_plan`**：专门处理不触发实际计算、或只返回元数据的请求，如 `Schema`、`Explain`、`TreeString`、`IsLocal`、`IsStreaming`、`InputFiles`、`DdlParse`、`SameSemantics`、`SemanticHash`、`Persist`、`Unpersist`。

为了优雅支持 `ReattachExecute` 断线重连与长时间查询保活，Sail 在每个执行任务外层包裹了 **`Executor`** 与 **`ExecutorBuffer`**：

```text
  DataFusion SendableRecordBatchStream
                  |
                  v  normalize_record_batch + spark_arrow_schema
                     (将内部 Utf8View 等对齐为 PySpark 兼容类型)
             Executor 后台任务
                  |
                  +-> ExecutorBuffer (VecDeque, 默认容量 128)
                  |     - 每条 ExecutorOutput 绑定唯一 UUID
                  |     - 断线后 ReattachExecute 按 UUID 重放
                  |     - ReleaseUntil(id) 调用 remove_until() 回收
                  |     - 超 15 秒无数据自动发空响应心跳保活
                  v
           mpsc::channel -> ExecutePlanResponseStream -> gRPC
```

> **图注（首次出现术语速览）**：`Utf8View` 是 Arrow 的视图字符串列类型（通过短串内联减少拷贝）；`VecDeque` 为 Rust 标准库双端队列；`mpsc`（Multi-Producer Single-Consumer）指多生产者单消费者异步通道。

这个容量为 **128** 个批次的 `ExecutorBuffer` 非常克制：既足以覆盖常见网络闪断期间的在途批次重放，又通过有界队列自然施加了背压（下游消费变慢时反向限流上游，防止内存撑爆）——如果客户端消费太慢且不发 `ReleaseUntil`，上游执行任务会暂停等待，防止服务端内存无限膨胀（按默认 8192 行/批估算，窄表约占数十 MB，宽表则可能达数百 MB，因此客户端应及时消费或释放）。同时默认每 **15 秒**（`spark.execution_heartbeat_interval_secs`）发送一次空响应心跳，防止云上负载均衡器（ALB/NLB [应用/网络层负载均衡] / Ingress [K8s 入口网关]）因长时间空闲掐断 gRPC 长连接。

当执行发生错误时，Sail 会将内部错误转换为标准 gRPC 状态码与错误详情元数据，客户端通过 Spark Connect 的 `FetchErrorDetails` RPC 还原为 PySpark 原生的 `AnalysisException` 或 `SparkRuntimeException`。此外需注意：**Spark Connect 客户端传来的 `user_id` 本身不带内置身份认证**，多租户生产环境需在外层网关或配合 `cluster.enable_tls`（TLS 为传输层安全加密协议）/ 鉴权代理做好访问控制；会话隔离覆盖临时视图、会话配置与独立 Driver，但同进程内多个会话仍共享进程级内存与 CPU 池。

> **客户端版本与 API 兼容边界**：Sail 兼容 PySpark 3.5 及 4.x（含 4.0/4.1+）的 Spark Connect 协议；但受 Spark Connect 协议本身设计限制，依赖本地 JVM 共享内存的旧式 API（如 `df.rdd`、`sparkContext`、`_jvm`）在设计上不支持，所谓“零修改迁移”适用于标准 DataFrame 与 Spark SQL 作业。

### 2. `SessionManagerActor`：用 Actor 取代全局大锁

如果服务端同时服务几百个 Notebook 或 BI 并发会话，用一把全局 `RwLock<HashMap>`（读写锁，允许多读但写独占）来管理会话创建、空闲过期、故障清理和优雅停机，极易在异步环境下写出死锁或竞态 Bug。

Sail 在 `sail-session` 中将所有会话状态收口到了 **`SessionManagerActor`**。它通过异步邮箱串行处理 7 类核心消息（`SessionManagerMessage`），构成了无全局共享锁的生命周期状态机：

1. **`GetOrCreateSession`**：首次访问某个 `(client_session_id, user_id)` 时触发异步创建；若同一会话在创建完成前有并发请求抵达，会进入等待队列，避免重复建两个会话。
2. **`CompleteSessionCreation`**：异步构建完成，将 `SessionContext` 和集群模式下的 `DriverId` 回填进 `IndexMap`，唤醒所有等待请求。
3. **`ProbeIdleSession`**：周期性探测空闲会话；超过 Sail 进程级配置 `spark.session_timeout_secs`（默认 900 秒）或 `flight.session_timeout_secs`（默认 3600 秒）自动回收内存、临时视图及关联的分布式资源。

> **区分 Sail 进程配置与 Spark 会话配置**：像 `spark.session_timeout_secs`、`optimizer.share_cte_definitions` 属于 Sail 的进程级 `AppConfig`（启动时通过 `SAIL_*` 环境变量配置，`.` 替换为 `__`，详见第 06 篇），`spark.conf.set(...)` 无法修改它们；而 `spark.sql.ansi.enabled`、`spark.sql.caseSensitive`、`spark.sql.session.timeZone`、`spark.sql.parquet.binaryAsString` 等标准 Spark 键则支持通过 `spark.conf.set(...)` 按会话动态生效。
4. **`DeleteSession`**：响应客户端 `ReleaseSession`，立即释放会话及对应 `DriverActor`。
5. **`SetSessionFailure`**：记录异常会话状态，防止僵尸会话残留。
6. **`GetDriver`**：供统一的 `driver_gateway`（通过 `SessionDriverRegistry`）按 `DriverId` 路由到对应会话的 `DriverActor`——这使得多租户集群的所有 Worker 可以复用同一个 Driver 网关端口。
7. **`Shutdown`**：优雅停机时严格遵守反序释放原则——**先逐一关闭所有会话的 `DriverActor` 并等待其子任务退出，最后才关闭 `driver_gateway`**，防止活跃 Shuffle 或状态回报连接被粗暴掐断。

### 3. `ServerSessionFactory`：深度接管 DataFusion 内核

拿到会话请求后，Sail 并不是简单调一句 `SessionContext::new()`，而是通过 **`ServerSessionFactory`** 对 DataFusion 做了“换芯级”定制：

1. **清空默认配置**：关闭 DataFusion 自带的默认 Catalog、Schema（表结构模式）和 `information_schema`，且不注册默认函数集——唯一例外是手动补注了一个 `first_value_udaf()`（UDAF 即用户自定义聚合函数），因为 DataFusion 内部的 `replace_distinct_aggregate` 优化规则隐式依赖该函数存在。
2. **通过 `SessionConfig::with_extension` 挂载 10 余项 Sail 扩展**：包括 `DataSourceRegistry`、`CatalogManager`、`JobService`（屏蔽本地与集群执行差异）、`ActivityTracker`、`RemoteCheckpointRegistry`、`SharedCteConfig`、`ShuffleWriteConfig`、`ParquetWriteConfig`、`SystemTableService`、`DeltaTableCache`、`VendedObjectStores` 以及四类对象存储缓存。
3. **接管四条核心编译管线**：完整替换为 Sail 的 `default_analyzer_rules()`、`default_optimizer_rules()`、`get_physical_optimizers()`、`sail_statistics_registry()` 以及 `ExtensionQueryPlanner`。
4. **协议钩子 `ServerSessionMutator`**：通过 Trait（Rust 的接口特征抽象）回调，Spark Connect 侧注入 `SparkSession` 扩展（保存 `spark.*` 配置、Executor 表与流查询表），Arrow Flight SQL 侧注入 `FlightSession`。两套协议由此共享了绝大部分后端编译与执行代码路径。

---

## 三、双入口汇流：自研 SQL 解析器与统一 IR `spec::Plan`

在 PySpark 日常开发中，用户常常混用 DataFrame API 和 `spark.sql("...")`（比如先用 SQL 建一个带 CTE 的临时视图，再用 DataFrame 做关联和过滤）；而在企业 BI 场景下，客户端还会通过 Arrow Flight SQL 直接发来原始 SQL 字符串。

Sail 的前端架构用一道漂亮的“漏斗”将三条入口彻底统一：

```text
  入口 A: PySpark DataFrame        入口 B: spark.sql("...") / Flight SQL
  (Spark Connect Protobuf)         (原始 Spark SQL 文本)
             |                                |
             v                                v
   [ sail-spark-connect ]          [ sail-sql-parser + sail-sql-macro ]
   Protobuf -> spec 转换器          Chumsky 词法/Pratt 语法 + 无损 AST
             |                                |
             |                                v
             |                     [ sail-sql-analyzer ]
             |                     AST -> spec 语义翻译
             +---------------+----------------+
                             |
                             v
              [ 统一中间表示: sail_common::spec::Plan ]
              (QueryPlan / CommandPlan, 完整表达 Spark 语义)
                             |
                             v
              [ sail-plan: PlanResolver + PlanResolverState ]
              绑定 Catalog/函数/CTE, 内部唯一列名隔离 -> NamedPlan
                             |
                             v
              [ sail-logical-optimizer ]
              Spark 隐式类型转换 / 子查询改写 / Lambda 解析
                             |
                             v
              [ ExtensionQueryPlanner + sail-physical-optimizer ]
              共享 CTE 规划 / DP JoinReorder / WindowTopN / 分区安全规则
                             |
                             v
              [ rename_physical_plan ] -> 最终 ExecutionPlan
```

> **图注（首次出现术语速览）**：`AST`（Abstract Syntax Tree）即抽象语法树，是 SQL 文本解析后的结构化树；`Lambda` 指高阶函数中的匿名内联表达式（如 `x -> x + 1`）。

### 1. 自研 `sail-sql-parser` 的四个精妙工程技巧

为了彻底攻克 Spark SQL 方言，Sail 基于 `chumsky` 和过程宏 `sail-sql-macro` 打造了无损语法树体系，其中四个设计细节极具参考价值：

1. **Unicode 标识符与嵌套多行注释**：词法分析器在 `lexer.rs` 中原生允许 Unicode 字母数字与下划线标识符，并通过 `phf`（编译期生成的无冲突完美哈希表）瞬间完成关键字查表；针对 Spark 允许的嵌套多行注释 `/* 外层 /* 内层 */ 结束 */`，直接利用 `chumsky::prelude::recursive` 递归匹配，同时完整保留每个 Token（词法单元）的原始源码切片与 `TokenSpan` 位置信息，报错时能精准指向出错行和列。
2. **用弱引用打破递归解析器的内存泄漏环**：在 SQL 文法中，`Query`（查询）、`Expr`（表达式，可含标量子查询）与 `TableWithJoins`（表连接，可含派生表子查询）三者互相递归引用。如果天真地用 `Rc` / `Arc`（Rust 的单线程/多线程引用计数智能指针）互指，解析器在 Drop 时会产生引用计数循环泄漏。Sail 特意指定根节点作为唯一强所有权持有者，利用 `chumsky::recursive::recursive` 返回的弱引用连接子规则，确保解析器销毁时零内存泄漏。
3. **过程宏派生 `TreeParser` 与 `TreeText`**：借助 `sail-sql-macro`，AST 结构体只需标上 `#[derive(TreeParser)]`，即可自动生成组合子解析代码和无损还原原始 SQL 文本的 `TreeText` 实现。无损还原能力对 `CREATE VIEW` 保存原始视图定义 SQL 至关重要；而针对 `SELECT a + 1` 的默认列命名，Sail 则另行遵循 Spark 规范化表达式打印格式（输出 `(a + 1)`）。
4. **专治 Spark 复杂字面量**：在 `sail-sql-analyzer` 中，专门拆分出 `literal/interval.rs`（处理诸如 `INTERVAL '1-2' YEAR TO MONTH`、`INTERVAL 3 DAYS 4 HOURS` 等繁复区间语法）和 `literal/datetime.rs`，再与 `statement.rs`、`query.rs`、`expression.rs`、`data_type.rs` 一起将 AST 翻译为 `spec::Plan`。

### 2. 为什么 `spec::Plan` 是整个前端的“定海神针”？

通过把 Protobuf 和 SQL AST 全部先降维成纯 Rust 结构体 `sail_common::spec::Plan`，Sail 收获了巨大的架构红利：
- `sail-plan` 完全感知不到请求来自 PySpark、Spark SQL 还是 Arrow Flight SQL（`SailFlightSqlService` 收到 SQL 后只需三步：`parse_one_statement` → `from_ast_statement` → `resolve_and_execute_plan`）；
- 所有复杂的 Spark 语义规则（表名解析、CTE 作用域、高阶 Lambda 函数、`LATERAL VIEW EXPLODE`、时间旅行、DML/DDL 命令）只需要在 `sail-plan` 维护**唯一一套实现**，绝不会出现“SQL 里能跑、DataFrame 里报错”的双轨分裂。

---

## 四、`PlanResolver` 与逻辑优化：把 Spark 语义精准映射到 DataFusion

拿到 `spec::Plan` 后，编译进入核心入口 `resolve_and_execute_plan`。这里最精妙的工程难题是如何化解 **Spark 语义与 DataFusion 内部约束的冲突**。

### 1. `PlanResolverState` 与 `NamedPlan`：巧解重名列与快照一致性

DataFusion 的 `DFSchema` 强制要求同一层投影中的列名必须唯一，否则直接报 Schema 错误。但 Spark 允许 `SELECT a, a FROM t`，也允许保留原始大小写。

Sail 在 `PlanResolverState` 中采用了类似数据库内部 **Field ID**（列字段内部唯一编号）的两阶段策略：
1. **内部唯一命名与大小写解析**：在翻译为 `LogicalPlan` 的全过程中，Sail 按当前会话的 `spark.sql.caseSensitive`（默认 `false` 不敏感）完成列绑定，同时为每一个输出列分配全局唯一的内部隐藏标识符（Field ID 风格），彻底消除 DataFusion 对重名列和大小写折叠的报错风险；用户期望看到的原始大小写与重名列列表则记录在 **`NamedPlan { plan: LogicalPlan, fields: Option<Vec<String>> }`** 中。
2. **顶层精准还原**：等逻辑优化、物理规划和物理优化全部结束后，在最顶层调用 `rename_physical_plan(plan, &fields)`，把物理计划的输出 Schema 一次性还原为用户期望的精确列名（包括重名列和原始大小写）。
3. **单语句快照锁定（`LakeSnapshotPins`）**：如果同一条 SQL 里两次自连接同一张 Delta/Iceberg 表（`SELECT * FROM orders a JOIN orders b ON ...`），在并发写入场景下两次查表可能读到不同版本导致结果逻辑错乱。`PlanResolverState` 维护了 `TableSourceKey` 与 `LakeSnapshotPins`，确保单条语句内多次引用同一张表或临时视图时，严格锁定同一个一致快照版本。

### 2. 自定义逻辑节点与 Spark 逻辑优化流水线

当标准 DataFusion `LogicalPlan` 无法表达某些 Spark 专属语义时，`sail-logical-plan` 通过实现 `UserDefinedLogicalNodeCore` 补齐了一批一等公民节点：
- **基础与分区节点**：`RangeNode`（`spark.range()`）、`ShowStringNode`（`df.show()` 表格格式化）、`TailNode`（`df.tail(n)`）、`ExplicitRepartitionNode`（区分显式 `repartition` / `coalesce` / `repartitionByRange`）、`SparkPartitionIdNode`、`MonotonicIdNode`、`SeededRandomNode`、`MapPartitionsNode`（支撑 `mapInPandas` / `mapInArrow`）、`BarrierNode`（执行屏障）。
- **湖仓与状态节点**：`MergeNode`（`MERGE INTO`）、`RowLevelWriteNode`、`CheckConstraintsNode`、`IdentityGenerateNode`、`RemoteCheckpointCommandNode` / `RemoteCheckpointRelationNode`。
- **流式适配节点**：`StreamSourceAdapterNode`、`StreamSourceWrapperNode`、`StreamFilterNode`、`StreamLimitNode`、`StreamCollectorNode`。

随后，逻辑计划依次流经 `sail-logical-optimizer` 定制的两段规则：

1. **Analyzer 阶段（`default_analyzer_rules`）**：
   - 前置 `ResolveLambdaVariables`（将 `transform(arr, x -> x + 1)` 中的高阶 Lambda 变量绑定到真实列类型）与 `NormalizeSubqueryAliases`；
   - **彻底替换 DataFusion 内置的 `TypeCoercion`** 为 Sail 自研的 Spark `TypeCoercion`，逐一对齐 Spark 的数值提升、字符串-数值隐式转换、数组/结构体元素求最宽公共类型（Wider Type）规则；
   - 追加 `ExtractScalarIteratorUDF`：在常量折叠之前，将需要按分区流执行的 `ScalarPandasIter` / `ScalarArrowIter` 从标量表达式中提取为独立的流式节点；
   - 在 `sail-session/src/optimizer.rs` 中追加 `ResolveInputFileMetadata`，解析 `input_file_name()` 等虚拟文件元信息列。
2. **Optimizer 阶段（`default_optimizer_rules`）**：
   - 前置 `DecorrelateLateralProjection`：优先将只在投影中引用外层列的简单 `LATERAL` 子查询直接改写为高效的 `CrossJoin + Projection`，仅把复杂情形留给通用去关联规则；
   - 串联 `NormalizeScalarSubqueryKeys`、`RestorePredicateSubqueryCastKeys`（防止浮点/Decimal [高精度定点数] 关联键因隐式 Cast [类型转换] 导致关联失效）、`EliminateSorts`、`PruneSeededRandomColumns`、`RewriteBinaryGrouping` 等十余条规则；
   - 刻意剔除 DataFusion 默认的 `push_down_leaf_projections`，避免破坏部分 Spark 列裁剪的边界语义。

---

## 五、物理规划、30 余条物理优化规则与三层函数体系

逻辑计划经过优化后，进入 **`ExtensionQueryPlanner`**，开启物理化与深度代价优化。

### 1. `ExtensionQueryPlanner` 与防死锁的共享 CTE 规划

分析型 SQL 经常用 `WITH hot_users AS (...)` 定义一个昂贵的 CTE（公共表表达式），然后在主查询里引用两三次（例如自连接或 `UNION ALL`）。如果天真地展开内联，同一份大表会被反复扫描和聚合好几遍。

Sail 的 `ExtensionQueryPlanner` 内置了极其谨慎的 **共享 CTE（Shared CTE）** 物理规划机制（受 `optimizer.share_cte_definitions` 控制，默认开启）：
1. 通过 `shared_cte_bodies` 按依赖拓扑顺序找出所有被多次引用的 CTE；
2. 并非无脑共享所有 CTE——仅在三类高收益/必需场景下共享：CTE 包含非确定性函数（如 `rand()`，必须保证所有引用看到同一份值）、嵌套引用了其他多引用 CTE、或者 CTE 本身已经是物化算子（如聚合/排序，共享不额外增加峰值内存）；对于普通流水线过滤 CTE，仅当所有引用都是 Hash Join 的 Build 侧时才共享；
3. **单机与集群差异化扇出**：在单机模式下通过 `tee.rs` / `blocking.rs` 扇出给多个消费者，并做 **阻塞死锁检测**——如果某个消费者需要拉完所有数据才能推进而另一个消费者被上游背压卡住，规划器会通过 `decline_shared_ctes` / `restrict_shared_ctes` 自动回退为独立求值；在集群模式下，共享 CTE 会被切分为独立的分布式上游 Stage，由多个下游 Stage 共同消费其 Shuffle 输出（开启内存池限制且无本地临时盘时，集群模式会收紧共享范围以防死锁）。
4. 同时执行 `share_equivalent_scalar_subqueries`，把重复出现的等价标量子查询合并成一次计算。

此外，`ExtensionQueryPlanner` 串联了覆盖全领域的扩展物理规划器：`ExtensionPhysicalPlanner`（核心 Spark 算子）、`DeltaPhysicalPlanner`、`IcebergPhysicalPlanner`、`ListingPhysicalPlanner`、`PythonPhysicalPlanner`、`SystemTablePhysicalPlanner` 等，将所有自定义逻辑节点翻译为对应的物理 `ExecutionPlan`（如 `RangeRepartitionExec`、`BarrierExec`、`MergeCardinalityCheckExec`、`RemoteCheckpointWriteExec`）。

### 2. 物理优化流水线：自研 DP `JoinReorder` 与关键规则剖析

在 `sail-physical-optimizer` 的 `get_physical_optimizers` 中，Sail 精细编排了 **34 条物理优化规则**（开启 `optimizer.enable_join_reorder` 时共 34 条，默认开启；关闭时 33 条），将自研规则精准插入 DataFusion 物理优化的关键阶段（下图为核心规则节选）：

```text
  阶段 1 (准备与消元):
    OutputRequirements(Add) -> AggregateStatistics -> EliminateConstJoin
  阶段 2 (多表重排):
    [默认开启] JoinReorder (Sail 自研动态规划多表连接重排)
  阶段 3 (连接选择):
    JoinSelection -> SelectSemiJoinBuildSide (Sail)
  阶段 4 (下推与窗口):
    OptimizeCorrelationCasts -> FilterPushdown -> WindowTopN (Sail)
  阶段 5 (元信息与扫描):
    PushDownInputFileMetadata -> OptimizeScanPartitions (Sail)
  阶段 6 (聚合与投影):
    CombinePartialFinalAggregate -> ContextSafeProjectionPushdown (Sail)
  阶段 7 (TopK 与排序):
    OutputRequirements(Remove) -> TopKAggregation -> LimitPushWindows
    -> HashJoinBuffering -> LimitPushdown -> PushdownSort -> PostFilter
  阶段 8 (分布式与分区安全):
    KeepPartitionSensitiveInputs -> RemoveSatisfiedKeyDistribution
    -> RewriteExplicitRepartition -> RewriteCollectLeftHashJoin
    -> EnforceBarrierPartitioning
```

其中四组自研规则的工程含金量极高：

1. **代价驱动动态规划多表重排（`JoinReorder`）**：
   多表 Join（≥ 3 张表）的顺序决定了中间结果是 10 MB 还是 100 GB。Sail 在 `join_reorder/` 下完整实现了一套教科书级的 DP 连接重排器（由 `optimizer.enable_join_reorder` 控制，默认 `true`）：
   - `graph.rs` / `builder.rs` 从物理计划树提取连续 Join 构建连接超图；为控制动态规划指数级搜索时间，默认将单次重排的关系数上限设为 **`max_relations = 12`**，超出时将多余子树视为叶子边界；
   - `cardinality_estimator.rs` 与 `cost_model.rs` 结合 `sail_statistics_registry()` 采集的统计信息（来自 Parquet Footer [文件末尾元数据区]、Delta/Iceberg 清单统计等；缺失统计时回退保守估算）计算不同连接树的中间基数与代价；
   - `enumerator.rs` / `join_set.rs` 用位图集合 `JoinSet` 枚举最优连接顺序；随后交由 `JoinSelection` 与 `optimizer.enable_join_swap` 决定单次 Join 的小表 Build 侧与广播模式；
   - `reconstructor.rs` 将最优 DP 计划重建为物理计划树，并严格遵守 `SharedCteRestrictions` 避免破坏共享 CTE 边界。
2. **窗口 Top-N 优化（`WindowTopN`）**：
   针对业务报表里高频出现的“按分组取前 K 名”（`row_number() OVER (PARTITION BY k ORDER BY v DESC) AS rn ... WHERE rn <= 10`），常规执行需要对输入做全量排序（复杂度 `O(N log N)`，内存占用 `O(N)`）。`WindowTopN` 识别出 `Filter(rn <= k)` 后，改为为 **每个窗口分组（`PARTITION BY` 键）维护一个大小为 `K` 的堆**，时间复杂度降至 `O(N log K)`，内存占用降至 **`O(G × K)`**（`G` 为不同分组键的基数；若为 `RANK`/`DENSE_RANK` 且存在大量并列值，实际保留行数可能略大于 `K`）。需注意：**当 `G` 极大或 `K` 极大时，内存仍可能很高，且该 Top-K 算子不支持磁盘溢写**，必要时可通过 `optimizer.enable_window_topn = false` 关闭。
3. **分布式与分区安全防线**：
   - `KeepPartitionSensitiveInputs`：保护 `SparkPartitionIdExec`、`MonotonicIdExec`、`SeededRandomExec` 等依赖输入分区编号的算子，禁止上游优化器擅自合并或重排分区；
   - `RewriteExplicitRepartition`：在分区敏感算子锁定边界后，再将用户显式指定的 `ExplicitRepartitionExec` 展开为标准 Round-Robin（轮询均匀分发）或 Hash `RepartitionExec`；
   - `RewriteCollectLeftHashJoin`：规范化广播 Hash Join 的左表形态，确保后续分布式 `JobGraph` 能准确识别并生成 Broadcast Shuffle；
   - `EnforceBarrierPartitioning`：确保 `BarrierExec` 两侧的分区要求与分布式阶段切分一致。
4. **上下文安全投影下推（`ContextSafeProjectionPushdown`）**：
   替代 DataFusion 默认投影下推，避免把 `input_file_name()` 等上下文相关虚拟列错误裁剪掉。

### 3. 三层 Spark 函数兼容体系

Spark 拥有超过 400 个内置标量、聚合、窗口和生成器函数。Sail 没有重复造轮子，而是构建了极为务实的三层路由体系：
1. **第一层（直接复用 DataFusion）**：语义与 Spark 完全一致的基础数学、字符串、日期函数，直接由 `sail-plan/src/function/` 路由到 `datafusion-functions`；
2. **第二层（复用上游 `datafusion-spark`）**：借助 Apache DataFusion 社区共建的 `datafusion-spark` Crate 承接通用 Spark 兼容函数；
3. **第三层（`sail-function` 深度自研补齐）**：对语义有微妙差异或上游缺失的重量级函数，全部用 Rust + Arrow 向量化自研实现：
   - **草图与位图聚合**：基于 `datasketches`（低内存近似去重/频次统计草图库）与 `roaring`（高效压缩位图库）实现 `hll_sketch`、`theta_sketch`、`count_min_sketch` 以及 `bitmap_construct_agg` / `bitmap_and_agg` / `bitmap_or_agg`；
   - **高阶统计与分位数**：`percentile`、`approx_percentile`、`percentile_disc`、`kurtosis`、`skewness`、`regr_*` 线性回归族、`mode`、`histogram_numeric`、`max_min_by`、`try_avg`、`grouping_id`、`vector_avg`；
   - **Spark 4.0 Variant 半结构化类型**：借助 `parquet-variant`（可紧凑存储嵌套 JSON 等无固定 Schema 数据的二进制格式）支持 `schema_of_variant_agg` 等 Variant 运算；
   - **Spark 浮点与排序精确语义**：`spark_order_key` 与 `normalize_float_keys` 专门处理 `NaN` 排在末尾且相等、`-0.0` 与 `+0.0` 归并的细节，保证排序与哈希分组结果和原生 Spark 逐位一致。

---

## 六、端到端追踪：一条真实 SQL 在前端的完整旅程

为了把上述所有组件串成一条活的流水线，我们追踪一条典型分析查询在 Sail 前端经历的每一步变换：

```sql
WITH recent_orders AS (
  SELECT user_id, amount
  FROM prod.sales.orders
  WHERE dt >= '2026-05-01' AND amount > '100'
)
SELECT user_id, amount, amount, rn
FROM (
  SELECT o.user_id, o.amount,
         row_number() OVER (
           PARTITION BY o.user_id ORDER BY o.amount DESC
         ) AS rn
  FROM recent_orders o
  JOIN prod.sales.users u ON o.user_id = u.id
) t
WHERE rn <= 5
```

1. **两步接入与解析**：PySpark 执行 `df = spark.sql(...)` 时先发送 `SqlCommand` 拿到服务端返回的关系引用；随后调用 `df.collect()` 发送 `Root` 关系触发真正执行。请求经 `SparkConnectServer` 与 `SessionManagerActor` 路由到当前 `SessionContext`，由 `sail-sql-parser` 解析出无损 AST、`sail-sql-analyzer` 翻译为 `spec::Plan::Query`。
2. **绑定与内部重命名**：`PlanResolver` 通过 `CatalogManager` 解析 `prod.sales.orders` 和 `prod.sales.users` 的 Schema 与统计信息；遇到输出包含两个重名列 `amount, amount` 时，在 `PlanResolverState` 中分配唯一内部列 ID 规避 DataFusion 冲突，并把原始输出列名 `["user_id", "amount", "amount", "rn"]` 存入 `NamedPlan`。
3. **逻辑分析与优化**：`sail-logical-optimizer` 中的 Spark `TypeCoercion` 发现 `amount > '100'` 是数值列与字符串字面量比较，按 Spark 规则将 `'100'` 转换为 `amount` 列的类型（例如 `DECIMAL(p, s)` 或 `DOUBLE`）；随后由优化器的谓词下推规则将 `dt >= '2026-05-01'` 推至表扫描层。
4. **物理规划与优化**：
   - `ExtensionQueryPlanner` 发现 `recent_orders` 仅被引用一次，直接内联；
   - `JoinSelection` 读取两表统计信息，将较小的 `users` 表选为 HashJoin 的 Build 侧并决定是否启用 `CollectLeft` 广播模式（若是 ≥ 3 张表的复杂关联，还会先由 `JoinReorder` 做 DP 顺序重排）；随后 `RewriteCollectLeftHashJoin` 将其规范化为分布式 `JobGraph` 可识别的广播形态；
   - `WindowTopN` 识别出 `row_number() ... WHERE rn <= 5`，将全量排序替换为为**每个 `user_id` 分组只保留 5 行**的堆排 Top-K 算子；
   - `rename_physical_plan` 在最顶层把内部列 ID 精准还原为 `user_id`、`amount`、`amount`、`rn`。
5. **规划延迟体验**：由于全链路运行在编译好的纯 Rust 内存中，没有 JVM 对象树分配开销，整套从 gRPC 解包到产出分布式就绪 `ExecutionPlan` 的规划通常仅需 **数毫秒**，相比原生 Spark Catalyst 的 JVM 规划延迟，交互式短查询体验提升非常直观。

---

## 七、本章小结与阅读导航

这一章我们把 LakeSail 的前端编译引擎彻底拆解了一遍：
- **协议与会话**：`SparkConnectServer` + 128 容量 `ExecutorBuffer` 承接断线重连与心跳保活；`SessionManagerActor` 用无锁状态机管理多租户会话；`ServerSessionFactory` 彻底接管 DataFusion 内核并通过 `ServerSessionMutator` 统一服务 Spark Connect 与 Arrow Flight SQL。
- **双路汇流**：自研 `chumsky` + `sail-sql-macro` 解析器攻克 Spark 方言，与 Spark Connect Protobuf 共同收敛至 `spec::Plan`。
- **语义对齐与深度优化**：`NamedPlan` 化解重名列限制，Spark `TypeCoercion` 对齐类型规则，`ExtensionQueryPlanner` 解决共享 CTE 防死锁，30 余条物理优化规则（DP `JoinReorder`、`WindowTopN`、分区安全防线）配合三层函数体系产出高质量物理计划。

拿到了这棵精良的单机 `ExecutionPlan` 之后，真正的大戏才刚刚开始：DataFusion 本身只懂单机多核，LakeSail 如何在不魔改 DataFusion 内核的前提下，把这棵计划树自动切分成分布式 Stage，用轻量级 Actor 调度到几十上百个 Kubernetes Pod 上，并用 Arrow Flight 和 Celeborn 完成高速跨节点 Shuffle？请继续阅读 [第 02 篇](02-actor-distributed-execution-and-shuffle.md)。
