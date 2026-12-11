# 第 03 篇：PhysicalPlan、自定义物理优化器与 Spark 函数体系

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
