> **在线阅读**：[单页完整版 Markdown（浏览器直接预览）](sail-study-guide-full.md) · [Kindle EPUB 下载（2:1 等宽字体）](sail-study-guide-zh-CN.epub)

> **零门槛先修**：如果直接读源码较吃力，建议先浏览 [原理与架构设计博客系列（通俗入门版）](../blog-zh-CN/README.md)。

# LakeSail（`sail`）原理与核心源码深度导读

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
