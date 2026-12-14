# Sail 研究计划：背景、现状与研究方向

> 作者：Warren（warrenzhu25/sail）
> 基线：lakehq/sail `main` @ `54a6c78f`（2026-12-13）；个人主线 `dev`（基于 2026-12-11 的上游）
> 定位：**个人研究和学习用**，不以向上游提 PR 为目标。所以可以不顾兼容性，专注于机制本身。
> 说明：文中"预期收益"都是**待验证的假设**；"现状"部分对照过上述两个 commit 的代码，代码路径都相对于仓库根目录。

---

## 目录

1. Sail 是什么：一条查询的生命周期
2. 分布式执行模型（理解 dev 分支的前提）
3. 物理优化器
4. 和 Spark 的关键差异（学习视角）
5. dev 分支现状和审阅结论
6. 研究方向 R1–R6
7. 实验方法
8. 分支整理建议
9. 术语表

---

## 1. Sail 是什么：一条查询的生命周期

Sail 是一个用 Rust 写的计算引擎，对外兼容 Spark 的接口（Spark Connect 协议和 Spark SQL），内部完全基于 Apache DataFusion 和 Arrow。它不是"给 Spark 加一个 native 加速层"（那是 Auron、Gluten、Comet 的做法），而是**直接替换掉 Spark 的 JVM 部分**：PySpark 客户端连上来，看到的是一个 Spark 服务，但后面没有 JVM。

一条查询从客户端到结果，大致经过这些阶段：

```
PySpark 客户端
   │  Spark Connect (gRPC)
   ▼
sail-spark-connect      接收请求，管理 session 和配置
   ▼
sail-plan (resolver)    Spark 的计划和 SQL → DataFusion 逻辑计划
   ▼                    （sail-sql-parser / sail-sql-analyzer 负责 SQL 解析）
sail-logical-optimizer  逻辑优化（在 DataFusion 规则之上加 Sail 自己的规则）
   ▼
DataFusion 物理规划      逻辑计划 → ExecutionPlan 树
   ▼
sail-physical-optimizer 物理优化（join 重排、join 选择、过滤下推、TopK 等）
   ▼
┌─ local 模式：在本进程里直接执行 ExecutionPlan
└─ cluster 模式：
     sail-execution/job_graph   把物理计划切成多个 stage（JobGraph）
     driver/job_scheduler       按依赖关系调度 stage 和 task
     driver/task_assigner       把 task 分配到 worker 的 slot 上
     worker / task_runner       执行 task，通过 shuffle 后端交换数据
```

数据源和表格式：`sail-data-source`（parquet、csv 等）、`sail-delta-lake`、`sail-iceberg`，以及多种 catalog（`sail-catalog-*`：Glue、HMS、Unity、Iceberg REST 等）。

### 运行模式（配置项 `mode`）

| 模式 | 含义 | 用途 |
|---|---|---|
| `local`（默认） | 单进程，直接执行物理计划，没有 job graph | 开发、单机分析 |
| `local-cluster` | 单进程里跑 driver 和若干 worker（线程），走完整的分布式代码路径 | 测试分布式逻辑 |
| `kubernetes-cluster` | driver 和 worker 是 K8s 上的独立 pod | 生产部署 |
| `local-process-cluster`（你的 dev 分支新增） | worker 是本机的独立进程 | 在单机上测试真正的跨进程行为（进程退出、RPC） |

> **学习要点**：`local` 模式完全不会走到 `sail-execution` 的分布式代码。研究分布式优化，至少要用 `local-cluster`，最好用 `local-process-cluster` 或 K8s。

---

## 2. 分布式执行模型

这一节是理解 dev 分支所有改动的前提。

### 2.1 JobGraph 和 Stage

`crates/sail-execution/src/job_graph/` 把一个物理计划切成多个 **stage**。切分点是需要跨分区交换数据的地方（repartition、broadcast、合并到单分区等）。每个 stage 的结构（`job_graph/mod.rs` 的 `struct Stage`）如下：

- `plan`：这个 stage 要执行的 DataFusion 物理计划片段；
- `inputs`：依赖哪些上游 stage，以及以什么方式读（`InputMode`）；
- `mode`：输出模式（`OutputMode`）；
- `distribution`：输出怎么分成 channel（下游按 channel 读）；
- `placement`：在 driver 上跑还是在 worker 上跑（`TaskPlacement`）；
- `group`：slot sharing group 的名字。

一个 stage 按分区并行，**每个分区是一个 task**。task 失败重试时会产生新的 **attempt**。

### 2.2 输入模式（`InputMode`）：下游怎么读上游

| 模式 | 含义 | 对应 Spark 概念 |
|---|---|---|
| `Forward` | 第 p 个分区读上游第 p 个分区的全部 channel | 窄依赖 |
| `Merge` | 每个分区读上游所有分区 | 合并成一个 |
| `Shuffle` | 第 p 个分区读上游所有分区的第 p 个 channel | shuffle 读 |
| `Broadcast` | 每个分区读上游全部数据 | broadcast |
| `Rescale { partitions }` | 每个分区读上游一段连续的分区 | AQE 的分区合并 |

> **学习要点**：`Rescale` 是"把相邻的小分区合起来读"的通用机制，你 dev 分支的 adaptive coalesce 就是在运行时把 `Shuffle` 改写成连续区间读。

### 2.3 输出模式（`OutputMode`）：流水线还是落盘

- **`Pipelined`（流水线）**：上游 task 一边算一边把数据流给下游，上下游**必须同时运行**。延迟低、不落盘；代价是一个 task 失败，往往整组 task 都要重跑。
- **`Blocking`（落盘）**：上游全部写完，下游才开始读。可以单独重试，也能在下游开始前**拿到上游的完整统计**（AQE 的前提）。

### 2.4 Shuffle 后端（`crates/sail-execution/src/shuffle.rs`，配置 `cluster.shuffle_backend.type`）

| 后端 | 默认 | 机制 | shuffle 输出模式 |
|---|---|---|---|
| `flight` | **是** | task 之间用 Arrow Flight 直接流式传输 | Pipelined |
| `storage` | 否 | 上游流水线写给一个**合并 stage**（`create_shuffle_input`），合并 stage 把每个分区写成对象存储上的文件（Blocking），下游再读文件 | 上游 Pipelined + 合并 stage Blocking |
| `celeborn` | 否 | 写到外部的 Celeborn shuffle 服务 | Blocking |

storage 后端的文件路径按 attempt 隔离（`stream/storage/core.rs`：`.../partition-{p}/attempt-{a}/channel-{c}`），支持压缩（`ShuffleCompression`）。

> **学习要点（非常重要）**：默认的 `flight` 后端下，shuffle 是纯流水线的，**下游开始时上游还没写完，拿不到统计**。你 dev 分支的 adaptive coalesce、skew join、运行时转 broadcast 都依赖 storage 后端合并 stage 产生的统计，所以**只在 `storage` 后端加上 `cluster.adaptive_coalesce_enabled=true` 时才生效**。这是研究方向 R3 的出发点。

### 2.5 Task region、slot 和调度

- `driver/job_scheduler/topology.rs` 把**通过流水线连接的 stage 归成一组**，组成 task region。一个 region 里的 task 要**同时调度**（gang scheduling），因为流水线上下游必须同时在线。
- region 之间按依赖关系排序：一个 region 要等它依赖的 region（经过 Blocking 边）完成之后才能开始。
- `driver/task_assigner/core.rs` 把 region 分配到 driver 或 worker 的 slot 上；每个 worker 默认有 8 个 slot（`cluster.worker_task_slots`）。
- task 之间的数据流有内存上限和背压（`cluster.task_stream_memory_limit`、`task_stream_stall_timeout_secs` 等）。

> **学习要点**：Spark 每次 shuffle 都落盘，所以调度单位是"stage"；Sail 默认流水线，调度单位实际上是"region"。很多 Spark 的经验（AQE、推测执行、单个 task 重试）在 Sail 里都要先回答"在 region 里怎么办"。

### 2.6 Driver 和 worker 的组件

```
driver/
  actor/          driver 的 actor：处理 RPC、任务状态汇报、事件
  job_scheduler/  JobGraph → region → task；状态机（state.rs）；拓扑（topology.rs）
  task_assigner/  slot 分配
  worker_pool/    worker 的生命周期
  worker_scaler/  按需扩缩 worker
worker_manager/   启动 worker：local.rs（线程或进程）、kubernetes.rs
worker/、task_runner/  worker 端：接收 task、执行 plan、汇报状态
stream/           task 之间的数据流：flight、storage、合并读取（merge.rs）
```

---

## 3. 物理优化器（`crates/sail-physical-optimizer`）

Sail 在 DataFusion 默认规则的基础上加了自己的规则，顺序见 `lib.rs`。和性能研究关系最大的几条：

| 规则 | 作用 |
|---|---|
| `JoinReorder` | 基于代价的 join 重排：`join_reorder/` 下有基数估计（`cardinality_estimator.rs`）、代价模型（`cost_model.rs`）、动态规划枚举（`dp_plan.rs`、`enumerator.rs`），以及 `early_filter` |
| `JoinSelection` | 选 hash join 的模式（Partitioned 或 CollectLeft，即 broadcast），以及 build 侧 |
| `SelectSemiJoinBuildSide` | semi join 的 build 侧选择 |
| `FilterPushdown` / `PostFilterPushdown` | 过滤下推，包括 DataFusion 的 **dynamic filter**（hash join 和 TopK 在运行时产生的过滤条件） |
| `WindowTopN`、`TopKAggregation`、`TopKRepartition` | TopK 类的专门优化 |
| `CombinePartialFinalAggregate` | 合并 partial 和 final 聚合 |
| `HashJoinBuffering` | hash join 的缓冲 |

> **学习要点**：这些规则**都只在规划时运行一次**，依据的是规划时的统计（文件元数据、估算的基数）。运行时的真实数据量不会反馈回来，除非是你 dev 分支在调度层做的那些局部改写。这是研究方向 R2 的出发点。

---

## 4. 和 Spark 的关键差异（学习视角）

| 维度 | Spark | Sail（上游） | 研究含义 |
|---|---|---|---|
| shuffle | 永远落盘 | 默认流水线（flight） | 统计在下游开始前不可用 |
| AQE | 有：分区合并、倾斜 join、运行时转 broadcast、重新规划 | 上游没有（你的 dev 分支在 storage 后端上实现了前三项的局部版本） | 运行时重新规划是空白（R2） |
| 调度单位 | stage | 流水线 region（gang） | 推测执行和重试的语义不同（R5） |
| 失败恢复 | 重跑丢失的 map 输出 | flight 下通常重跑整个 region | 流水线和落盘的取舍（R3） |
| 执行引擎 | JVM + codegen | Rust + Arrow 向量化 | 单机 CPU 效率高，瓶颈更可能在数据移动和调度 |
| dynamic filter | runtime filter（bloom filter，需要额外子查询） | DataFusion 的 dynamic filter，**只在单个 stage 内生效**（你的 dev 扩展到了跨 stage） | 跨 stage 的时序问题（R1） |

---

## 5. dev 分支现状和审阅结论

dev 相对上游有 18 个 commit，约 1.3 万行。所有优化都有独立的开关，**默认都关闭**。

### 5.1 特性一览

| 特性 | 主要代码 | 开关（默认值） |
|---|---|---|
| shuffle 输出统计回传（按 channel 统计内存字节和行数） | `plan/shuffle_write.rs`、`task_runner`、`job_scheduler/state.rs` | 随下面各项启用 |
| 运行时分区合并 | `job_scheduler/adaptive.rs` | `cluster.adaptive_coalesce_enabled`（false），目标 64 MiB |
| 倾斜 join 拆分 | `adaptive.rs`、storage reader 的文件切片 | `cluster.adaptive_skew_join_enabled`（false），5 倍中位数且大于 256 MiB |
| 运行时转 broadcast join | `adaptive.rs` 的 `choose_broadcast_side` | `cluster.adaptive_broadcast_join_threshold_bytes`（32 MiB，需先开 coalesce） |
| 规划时 broadcast 小表 | session 配置 | `optimizer.broadcast_join_threshold_bytes`（10 MiB） |
| 跨 stage dynamic filter | `dynamic_filter.rs`（driver 端协调器、worker 端注册表） | `optimizer.enable_distributed_dynamic_filter_pushdown`（false），scan 小于 64 MiB 不启用 |
| 推测执行 | `job_scheduler/speculation.rs` | `cluster.speculation_enabled`（false） |
| cache 感知的任务分配（Rendezvous hash） | `task_assigner` | — |
| sail-cache 动态容量和 TTL | `sail-cache` | — |
| storage shuffle 缓冲计入 MemoryPool，CRC32 校验 | `stream/storage` | — |
| join_reorder 支持 SMJ、统计辅助函数、early_filter 维表上限 | `sail-physical-optimizer/join_reorder` | — |
| local-process-cluster 模式，worker 退出检测 | `worker_manager/local.rs` | `mode` |
| Delta `.files` 元数据表 | `sail-delta-lake` | — |

### 5.2 审阅结论

**已核对、正确的设计：**
- shuffle 统计用的是**未压缩的内存字节数**，不会像 Auron 那样被压缩率误导 AQE。
- 倾斜拆分只切"切开后结果不变"的一侧：inner、left、left semi/anti/mark 切 build 侧；inner、right、right semi/anti/mark 切 probe 侧。带 final 聚合的 stage 被排除。
- 运行时转 broadcast：左侧小只允许 Inner/Right/RightSemi/RightAnti，右侧小只允许 Inner/Left/LeftSemi/LeftAnti，FULL 被排除。不会出现"broadcast 侧未匹配的行在每个分区各输出一次"的问题。
- 跨 stage dynamic filter：多个 producer 时会**等全部 producer 完成**才把 OR 合并的结果下发；任何一个 producer 报告 `true` 就提前短路成不过滤。不会出现只合并了一部分就去过滤的情况。
- 推测执行只针对单 task 的 region，已经开始向客户端输出结果的 task 不推测；storage 输出按 attempt 隔离目录。

**问题和风险：**

| # | 问题 | 影响 | 建议 |
|---|---|---|---|
| 1 | 推测执行没有排除**写表的 stage**（Delta/Iceberg/文件写入） | 两个 attempt 都写文件；commit 是否只采用胜出 attempt 的文件清单还没有确认 | 先排除写入 stage，或者加测试证实不会多出文件 |
| 2 | 跨 stage dynamic filter **没有调度配合** | probe 侧的 scan 可能在过滤条件到达前已经读完，收益取决于运气 | 见 R1 |
| 3 | `bench_support` 无条件编译进库里（`pub mod`，只加了 `#[doc(hidden)]`） | 测试代码进了生产二进制 | 改成 `#[cfg(test)]` 或 feature 控制 |
| 4 | 现有 benchmark 是 micro benchmark（含模拟的 cache 模型） | 端到端收益未知 | 在多进程集群上跑 TPC-DS，见第 7 节 |
| 5 | AQE 类优化**只在 storage 后端生效**，默认是 flight | 默认配置下这些代码都不会运行 | 见 R3 |
| 6 | 自适应决策"每个 stage 只做一次，重试时不重新决策" | 上游 stage 因结果不确定而重算后，统计可能变了 | 做研究可以接受，记录为已知限制 |

---

## 6. 研究方向

每个方向的格式：背景 → 问题 → 假设 → 方案 → 预期观察 → 风险 → 学到什么。

### R1. 感知过滤条件的调度（Filter-Aware Scheduling）

**背景**：hash join 的 build 侧建好之后，就知道 join key 的范围（min/max 或值集合）。DataFusion 的 dynamic filter 会把它推给 probe 侧的 scan，scan 在打开文件和裁剪 row group 时检查这个条件，跳过不可能匹配的数据。你的 dev 把它扩展到了跨 stage。

**问题**：调度器不知道 scan stage 和 build stage 之间存在过滤依赖。两者通常并行启动，scan 读完了过滤条件才到，就白算了。

**假设**：对于"probe 侧 scan 很大、build 侧很小且过滤性很强"的 join（典型的星型查询：大事实表 join 带过滤的小维表），**让 scan 等 build 侧的过滤条件完成再开始**，节省的 IO 远大于等待的时间。

**方案**：
1. 调度器在 `register_job` 时就知道哪些 stage 是某个过滤条件的 consumer（`DynamicFilterCoordinator` 已经有这个信息）。
2. 代价判断：`等待代价 ≈ build stage 预计剩余时间`，`收益 ≈ scan 字节 × 预计过滤比例 / scan 吞吐`。预计过滤比例可以用 build 侧的 NDV 除以 probe 侧 key 的 NDV 来估（规划时的统计）。
3. 收益大于代价时，把 consumer stage 的 region 的依赖改成"等过滤条件完成"（相当于临时加一条依赖边），并设一个超时，超时就直接开始。

**预期观察**：TPC-DS 中星型 join 较多的 query（q3、q7、q19、q42、q52、q55 这一类），scan 字节明显下降；没有选择性的 join 基本不变。

**风险**：
- 等待会加长关键路径：设超时，只在代价模型判定有利时等；
- 依赖边可能和 gang scheduling 冲突（同一个 region 里既有 producer 又有 consumer）：只处理位于不同 region 的情况；
- slot 不够时，有可能出现等待的 region 占着 slot、producer 拿不到 slot 的情况：等待期间不占用 slot（推迟分配，而不是分配后阻塞）。

**学到什么**：调度和优化器之间的信息传递；星型查询的结构；运行时统计的价值。

### R2. 运行时重新规划（Adaptive Re-Planning）

**背景**：Spark AQE 最强的地方不是分区合并，而是**每个 query stage 完成后，用真实统计重新优化剩下的逻辑计划**（重新选 join 策略，甚至影响 join 顺序）。你 dev 里的 AQE 是在调度层对单个 stage 做局部改写。

**问题**：Sail 的 `JoinReorder` 依赖规划时的基数估计。估计错误（比如相关性很强的多个过滤条件）时，join 顺序可能差几个数量级，而且执行中无法纠正。

**假设**：在 storage 后端下，第一层 stage 完成后，用真实的行数重新跑一次 `JoinReorder`，对多表 join 的 query 能显著减少中间结果。

**方案**：
1. 先测量：用 dev 的 shuffle 统计（真实行数）和 `cardinality_estimator.rs` 的估计值做对比，统计 TPC-DS 中估计误差超过 10 倍的 join 有多少。**这一步本身就是很好的学习材料。**
2. 如果误差确实大：在 job scheduler 中，当某个 stage 完成，并且它的下游还包含未执行的多表 join 时，把剩余部分的物理计划，连同已完成 stage 的真实统计，交给 `JoinReorder` 重新优化，然后重建剩余的 job graph。
3. 难点是"已经执行过的部分不能变"：已完成的 stage 当作一个有准确统计的叶子节点。

**预期观察**：多表 join 且估计误差大的 query，中间 shuffle 字节和耗时下降；估计本来就准的 query 不变。

**风险**：
- 改写 job graph 时状态管理复杂（已有的 task、attempt、region）：只在 stage 之间的边界做，不改已调度的部分；
- 重新优化有开销：只在有剩余多表 join 时触发。

**学到什么**：基数估计为什么难；DP join 枚举；AQE 的本质。

### R3. 按边选择流水线还是落盘（Hybrid Shuffle）

**背景**：flight（流水线）延迟低，但没有统计，失败后要重跑整个 region；storage（落盘）有统计、能单独重试，但多一次写读和一个合并 stage。现在只能整个作业统一选一种。

**问题**：一个 query 里的不同 shuffle 边特征差别很大。小数据量的边用流水线最好；大数据量、下游需要 AQE 决策或者容易失败的边，用落盘更好。

**假设**：按边混合使用，能同时拿到流水线的低延迟和落盘的自适应能力，在 TPC-DS 上优于两种纯模式。

**方案**：
1. 先做两组纯模式的对比：flight 和 storage（加上 AQE 开关）跑同一套 TPC-DS，得到每个 query 在两种模式下的耗时。**这一步就能回答"AQE 的收益能不能覆盖落盘的成本"。**
2. 在 `job_graph/planner.rs` 中把 `shuffle_output_mode` 从"按后端决定"改成"按边决定"。规则可以从简单开始：预估数据量超过阈值，或者下游是 join（需要倾斜和 broadcast 决策）时用落盘，否则用流水线。
3. 后续把规则替换成代价模型。

**预期观察**：混合模式的总耗时不比两种纯模式中较好的那个差，并且在部分 query 上超过两者。

**风险**：
- 同一个作业里混用两种 stream 实现，可能引出边界情况（region 划分、重试）：先在 local-process-cluster 上跑完整的测试；
- 数据量预估不准：有 R2 的测量作为基础。

**学到什么**：流水线执行和批式执行的本质取舍；region 和 gang scheduling 的约束。

### R4. 倾斜处理的扩展

**背景**：dev 只处理"单个 partitioned hash join 加两个 shuffle 输入"的 stage。

**问题**：sort-merge join 和聚合的倾斜都没有处理。聚合的倾斜（某个 group key 特别大）在真实负载中很常见。

**方案**：
1. SMJ 的倾斜：复用文件切片机制，切法和 hash join 相同（切 inner/outer 中允许切的那一侧）。
2. 聚合的倾斜：倾斜的 key 先在 map 端做局部聚合，再加盐打散（两阶段聚合）。这需要在规划时就留出改写的空间。

**预期观察**：用合成的倾斜数据（Zipf 分布的 key）做测试，最慢 task 和中位数 task 的耗时比明显下降。

**风险**：聚合加盐会改变计划的结构，正确性测试要覆盖 distinct、avg 等不能直接拆分的聚合。

### R5. 流水线 region 的推测执行和容错

**背景**：dev 的推测执行只覆盖单 task 的 region。默认的 flight 模式下，大部分 task 都在多 task 的 region 里，推测执行几乎不会触发。

**问题**：一个慢 task 会拖慢整个流水线 region（上下游都在等它）。

**方案**：
1. 先测量：在 flight 模式下，统计 region 中最慢 task 和中位数的耗时比，判断拖尾问题有多严重。
2. 如果严重，研究的方向是在流水线上做"可重放"的输入：上游的输出在内存里保留一个窗口，下游推测 attempt 可以从头读。或者在检测到拖尾后，把这条边动态切换成落盘（和 R3 结合）。

**风险**：内存开销；实现复杂度高。这一项更偏研究，可能只做到测量和分析。

### R6. 端到端消融（所有方向的基础，最先做）

**目的**：回答"dev 里每个优化的真实贡献是多少"。

**方案**：在 local-process-cluster（或者 K8s）上跑 TPC-DS SF100，固定 worker 数和 slot 数，跑下面这些配置：

| 配置 | shuffle 后端 | AQE（coalesce/skew/broadcast） | dynamic filter | 推测执行 |
|---|---|---|---|---|
| A 基线 | flight | — | — | — |
| B | storage | 关 | — | — |
| C | storage | 开 | — | — |
| D | storage | 开 | 开 | — |
| E | storage | 开 | 开 | 开 |
| F | flight | — | 开 | — |

- B 减 A：落盘本身的成本；
- C 减 B：AQE 的收益；
- D 减 C、F 减 A：跨 stage dynamic filter 在两种后端下的收益；
- E 减 D：推测执行的收益（最好在人为制造慢节点的情况下测）。

**预期观察**：一张每个 query 在每种配置下的耗时表。它决定 R1 到 R5 的优先级。

---

## 7. 实验方法

1. **Amdahl 定律**：整体收益 ≈ 该环节占总时间的比例 × 该环节的提速。先测量占比，再决定做什么。
2. **每个实验一页记录**（建议放在 `docs/research/` 下）：
   - 假设：我认为 X 是瓶颈，改 Y 之后，指标 Z 应该变化多少；
   - 改动：commit 和开关；
   - 数据：规模、集群配置、每组跑 3 次，报告中位数和波动；
   - 结论：是否符合预期，为什么；
   - 学到什么。
3. **正确性**：每个改变计划结构的实验，都要和 `local` 模式的结果做对比（`local` 模式不走分布式代码，可以当作参照）。
4. **指标**：耗时、shuffle 读写字节、scan 字节、task 数、最慢 task 和中位数的比、spill。

---

## 8. 分支整理建议

| 分支 | 状态 | 建议 |
|---|---|---|
| `dev` | 主线 | 保留，作为研究的基础 |
| `pr/*`（5 个） | 和 dev 中对应的 commit 相同 | 不提 PR 的话可以删除 |
| `shuffle-stats`、`adaptive-coalesce`、`skew-join`、`local-process-cluster`、`worker-exit-detection`、`broadcast-join-thresholds` | 内容已经在 dev 里 | 删除 |
| `disk-shuffle-integration`、`multiprocess-cluster`、`sorted-shuffle-file`、`disk-shuffle-hardening` | 基于 5 月的上游，已被上游的 storage 后端取代 | 存档（打 tag 后删除分支）；还没移植的想法（stage 重试、fsync）按新架构重做 |
| `deepdive`、`learning-docs`、`study-guide` | 文档 | `deepdive ⊂ learning-docs`，合成一个；EPUB 二进制只留在个人 fork |
| `main` | 落后上游，只多 3 个文档 commit | 和上游同步 |

---

## 9. 术语表

| 术语 | 含义 |
|---|---|
| Stage | job graph 中的一个执行单元，有自己的物理计划片段，按分区并行 |
| Task / Attempt | stage 的一个分区是一个 task；task 的每次执行是一个 attempt |
| Channel | stage 输出的一路数据，下游按 channel 读（shuffle 时一个 channel 对应一个下游分区） |
| Region | 通过流水线连接的一组 stage 的 task，需要同时调度 |
| Slot | worker 上能同时执行一个 task 的位置 |
| Pipelined / Blocking | 输出模式：边算边传 / 全部写完再读 |
| Gang scheduling | 一组 task 要么一起调度，要么都不调度 |
| Dynamic filter | 运行时由 join build 侧或 TopK 产生、推给 scan 的过滤条件 |
| AQE | Adaptive Query Execution：根据运行时统计调整执行计划 |
| SPJ | Storage-Partitioned Join：利用表的分区或分桶布局，省掉 join 的 shuffle |
