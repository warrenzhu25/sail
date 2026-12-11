# 第 02 篇：自研 Spark SQL Parser、Analyzer 与 `sail-plan` 计划翻译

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
