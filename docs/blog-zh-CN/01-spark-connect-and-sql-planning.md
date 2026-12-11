# 01 Spark Connect 与统一计划翻译：PySpark 和 SQL 如何无痛变成 DataFusion 计划

当你把 PySpark 代码里的连接地址改成 `SparkSession.builder.remote("sc://localhost:50051")` 时，一行业务代码都没动，Sail 却能精准执行复杂的 `groupBy`、窗口函数、CTE 和 Spark SQL 方言。这背后并不是什么魔法，而是一套极其严谨的 **协议解耦 + 统一中间表示 + 语义对齐编译器**。

---

## 一、前置背景知识（零门槛）

要理解 Sail 的查询编译链路，先弄清三个数据库与分布式引擎里的基础概念：**逻辑计划与物理计划**、**gRPC 与 Protobuf**，以及 **SQL 方言差异**。

### 1. 什么是逻辑计划（Logical Plan）和物理计划（Physical Plan）？

你可以把执行一条 SQL 想象成点外卖：
- **逻辑计划** 表达的是 **你要做什么**：比如“从订单表里筛选出金额大于 100 的记录，再按用户分组求和”。它不关心数据存在哪块磁盘、用哪种算法做关联。
- **物理计划** 表达的是 **具体怎么干活**：比如“先用 Parquet 过滤器只读金额列，再在内存中用 HashAggregate 做局部聚合，然后按用户 ID 做哈希 Shuffle 分发到 16 个分区，最后汇总”。

任何现代计算引擎的核心前端工作，都是把用户的 SQL 字符串或 DataFrame API 一步步翻译、优化成高效的物理计划。

### 2. Spark Connect 如何用 gRPC 传递意图？

传统 PySpark 像是在本地遥控器上按一下，就立刻跨语言调用 JVM 里的一个函数；而 Spark Connect 则是把用户的 DataFrame 链式调用在客户端拼成一棵 **Protobuf 树状结构**（叫做 `Relation` 或 `Command`），通过 **gRPC** 一次性发给服务端。服务端解析完这棵树、算出结果后，把结果打包成 **Apache Arrow IPC 流** 通过 gRPC 流式发回给客户端。

### 3. 为什么 DataFusion 不能直接跑 Spark SQL？

虽然 Apache DataFusion 本身自带 SQL 解析器，但 **标准 PostgreSQL 风格 SQL 与 Spark SQL 之间存在海量方言差异**：
- 语法差异：Spark 支持反引号标识符、`LATERAL VIEW EXPLODE`、`DISTRIBUTE BY`、`CLUSTER BY`、`CACHE TABLE`、`CREATE TABLE USING DELTA` 等独特语法。
- 类型推导与隐式转换（Type Coercion）：在 Spark 里，字符串 `"123"` 和整数 `456` 相加会自动转成数值，浮点数除零返回 `NULL` 而不是报错，空值（NULL）和 `NaN` 的排序规则也与标准 SQL 截然不同。

如果直接把 Spark SQL 扔给 DataFusion 默认解析器，十条线上业务 SQL 里大概有八条会直接报错或算错。

---

## 二、现有方案的痛点与竞品对比

面对如何兼容 Spark 语义这道考题，业界主要有三种做法：

| 方案路线 | 代表项目 | 工作方式 | 核心优势 | 核心痛点 |
| :--- | :--- | :--- | :--- | :--- |
| 复用 Spark Catalyst 前端 | Comet / Auron / Gluten | 让 JVM 里的 Spark Catalyst 解析 SQL 并生成物理计划，再把计划片段转给原生引擎 | 天然继承 100% Spark 语法与方言兼容 | 必须长期背负 JVM Driver，无法摆脱 Java 进程与规划延迟 |
| 通用 IR 中间层转译 | Gluten（Substrait） | 将计划转成跨引擎标准 Substrait，再映射到目标引擎 | 理论上可对接多个底层引擎 | Spark 专有语义难以塞进通用标准，扩展维护成本高 |
| 纯 Rust 重建前端编译器 | LakeSail（Sail） | 在 Rust 中自研 Spark SQL 解析器与计划翻译器，统一输出 DataFusion 计划 | 零 JVM、编译延迟极低、同时支持 Spark Connect 与 Flight SQL | 必须在 Rust 里逐项对齐 Spark 十五年积累的语法与类型规则 |

对于坚持“零 JVM”的 Sail 来说，第三条路虽然前期最苦，但却是唯一能彻底消除 JVM Driver 的正道。

---

## 三、核心设计原理与架构权衡

Sail 的查询前端设计非常干净，核心秘诀在于 **两条入口殊途同归，汇入统一的中间规范层（Spec Plan），再经过定制化的逻辑与物理优化流水线**。

```text
  入口 A：PySpark DataFrame              入口 B：SQL 字符串 / Flight SQL
  (Spark Connect Protobuf)              (spark.sql("...") / BI 工具)
             │                                       │
             ▼                                       ▼
    [ sail-spark-connect ]              [ sail-sql-parser + analyzer ]
    Protobuf Relation/Command           Chumsky 组合子解析 + 语法分析
             │                                       │
             └───────────────────┬───────────────────┘
                                 ▼
                   [ 统一中间表示：spec::Plan ]
                  (屏蔽入口差异，表达完整 Spark 语义)
                                 │
                                 ▼
                       [ sail-plan Resolver ]
               将 Spec 翻译为 DataFusion LogicalPlan
              (绑定 Catalog 表、解析 CTE、映射 Spark 函数)
                                 │
                                 ▼
                  [ sail-logical-optimizer（定制）]
            Spark 隐式类型转换 / 子查询改写 / 去重 / 消除冗余排序
                                 │
                                 ▼
                  [ sail-physical-optimizer（定制）]
           Join 重排 / 窗口 TopN 优化 / 键分布对齐 / 过滤与投影下推
                                 │
                                 ▼
                     DataFusion ExecutionPlan
                   (交由分布式调度器切分 Stage 执行)
```

这条编译流水线里有四个非常精妙的架构设计：

1. **用 Rust 解析器组合子自研 Spark SQL 解析器**
   Sail 没有去魔改通用的 `sqlparser-rs`，而是基于 `chumsky` 解析器组合子库和自定义过程宏（`sail-sql-macro`）从头编写了 `sail-sql-parser`。这样做的好处是语法规则与 Spark 官方 ANTLR 文法高度对齐，能精确处理 Spark 特有的关键词、复杂嵌套类型字面量以及方言扩展，同时保留了极佳的编译期类型检查和错误位置提示。
2. **用 `spec::Plan` 统一 DataFrame 与 SQL 两条路径**
   在 PySpark 里，用户经常把 DataFrame API 和 `spark.sql(...)` 混着写（比如先用 SQL 建临时视图，再用 DataFrame 关联）。Sail 把 Spark Connect 传来的 Protobuf 协议和 SQL 解析生成的 AST 全部先转换成同一套纯 Rust 数据结构 `spec::Plan`。从此往后，所有的表解析、函数绑定和优化器只需要维护 **一套代码**。甚至连 Sail 额外支持的 **Arrow Flight SQL**（供 BI 工具和 JDBC/ADBC 客户端直连），也能直接复用这套前端，几乎零额外开发量。
3. **在 DataFusion 优化器外层叠加 Spark 语义优化规则**
   DataFusion 自带的优化器遵循标准 SQL 语义，无法满足 Spark 的所有细节。因此 Sail 在逻辑优化阶段（`sail-logical-optimizer`）专门内置了庞大的 `type_coercion`（Spark 隐式类型转换规则）、相关子查询解关联（`scalar_subquery_keys`）、`lateral_join` 等规则；在物理优化阶段（`sail-physical-optimizer`）则增加了基于统计信息的 Join 顺序重排（`join_reorder`）、窗口函数 TopN 下推（`window_topn`）、显式重分区保护（`explicit_repartition`）等关键优化。
4. **把 Spark 函数生态拆成原生算子与标量函数库**
   Sail 在 `sail-function` 和 `datafusion-spark` 中实现了数百个与 Spark 行为逐一对齐的内置函数（日期时间、正则表达式、高阶 Lambda 函数、加密哈希、JSON/XML 解析等），确保用户在 DataFrame 和 SQL 里调用常见函数时无需退回低效路径。

---

## 四、性能收益与适用边界

这套纯 Rust 前端带来的最直观收益是 **极低的查询规划延迟与内存开销**：
- 在原生 Spark 中，提交一条简单 SQL 往往要经历 Catalyst 几十轮 JVM 对象树遍历和 Janino 代码生成，耗时动辄几百毫秒；而在 Sail 中，从 gRPC 解包、SQL 解析到生成物理计划通常只需 **几毫秒**，对交互式 BI 查询和短平快探索分析体验提升巨大。
- 由于不依赖 JVM，Spark Connect 服务端可以作为轻量级无状态微服务部署，轻松支撑多租户并发会话（`SessionManager` 隔离各会话的临时视图、配置和目录状态）。

当然，这套路线也有清晰的 **适用边界**：
- **长尾语法与冷门函数**：Spark 历经十余年积累了极其庞大的语法角落和数百个冷门函数（尤其是历史遗留的 Hive 兼容语法）。尽管 Sail 提供了兼容性扫描工具（Spark-to-Sail Scanner）帮助提前排查，但遇到极其冷门的 Spark 表达式或 ANSI 边界细节时，仍可能遇到未实现或行为细微差异的情况。
- **动态代码扩展受限**：因为没有 JVM，传统的 Scala/Java RDD 算子和 JAR 包形式的 Hive UDF 无法直接加载到 Sail 的计划流水线里；业务代码必须基于标准 Spark SQL、DataFrame API 或 Python UDF。

---

## 五、下一步看源码

搞懂了 PySpark 与 SQL 如何汇流成 DataFusion 物理计划后，可以继续阅读配套源码导读的第二章 [../study-guide/02-spark-connect-and-planning.md](../study-guide/02-spark-connect-and-planning.md)，深入 `sail-spark-connect`、`sail-sql-parser` 和 `sail-plan` 的核心模块追踪一次请求的完整编译过程。
