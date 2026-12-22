# Sail 流式计算（Structured Streaming）底层原理、现状全景与 Phase 1 中文 RFC 详解

> **写给读者的定位**：本文是一份**自洽的中文技术参考 + 上游 RFC 中文完整版**。即使你熟悉 Spark Structured Streaming 但此前没看过 Sail 源码，读完本文也能彻底搞懂：
> 1. **Sail 内部的流式引擎到底是怎么跑起来的？**（核心设计思想、关键词与源码组件逐一拆解）
> 2. **为什么 Sail 的连续流内核与 Spark 的微批 API 存在天然错配？**（以及业界怎么优雅桥接）
> 3. **Phase 1 完整中文 RFC**（我们准备发给 `lakehq/sail` 维护者 `@linhr` / `@lonless9` 的设计提案、边界划分与 5 个 PR 实施计划）
>
> 配套英文版（可直接发往 GitHub Discussion）：[rfc_structured_streaming_phase1.md](./rfc_structured_streaming_phase1.md)

---

## 第一章：背景——Spark 流计算 vs Flink/Sail 流计算的两种世界观

在看 Sail 源码之前，先理清流计算领域最核心的一条分水岭：

| 维度 | Spark Structured Streaming（微批 Micro-Batch） | Flink / RisingWave / **Sail**（连续流 + Retraction） |
|---|---|---|
| **执行模型** | 定时把源端新数据切成一小批（Batch 0, Batch 1, ...），每一批都当成一个**独立的短命批处理作业**跑完 | 算子长驻运行，数据像水流一样**持续流过**整条管道，控制信号（Checkpoint/Watermark）以“特殊消息”混在数据流里一起漂流 |
| **状态更新表达** | 每次微批结束后，通过 `OutputMode`（`append` / `update` / `complete`）决定整批怎么写出 | **Retraction（回撤 / Changelog 流）**：聚合值从 10 变成 11 时，向下游发两条记录：`(-10 撤回旧值)` + `(+11 插入新值)` |
| **优点** | 复用批引擎、天然有 `batchId`、`foreachBatch` 极其简单、天然适合 Iceberg/Delta 事务提交 | 延迟低（毫秒级）、天然支持增量物化视图与 CDC（Change Data Capture）级联聚合 |
| **难点** | 延迟受限于微批调度开销；难以优雅表达多层 CDC 级联更新 | **与 Spark API 有语义错配**：没有天然 `batchId`、外部存储不懂回撤标记、分布式状态快照复杂度极高 |

**最关键的事实**：Sail 底层复用了 Apache DataFusion，但作者在设计 Sail 流式架构时，**并没有照搬 Spark 的微批调度循环**，而是选择了一条非常漂亮的路线——**把控制信号（Marker）和回撤标记（Retraction）直接编码进标准 Arrow `RecordBatch` 中，借用 DataFusion 原生的流式 `RecordBatchStream` 管道跑连续流！**

---

## 第二章：Sail 现有流式组件与核心关键词全拆解

下面把 Sail 代码库中所有流式核心概念、数据结构与算子逐一讲透（附真实源码路径）：

### 2.1 最核心的巧思：Flow Event Schema（把控制信号藏进普通 Arrow 表里）
- **源码**：`crates/sail-common-datafusion/src/streaming/event/{schema.rs, encoding.rs, marker.rs}`
- **为什么这么设计？** DataFusion 的整个执行框架（`ExecutionPlan`、`SendableRecordBatchStream`、Arrow Flight）只认一种数据类型：`Arrow RecordBatch`。如果另造一套流式消息框架，DataFusion 的所有表达式、投影、过滤都要重写。
- **Sail 的解法**：在每一个流式 `RecordBatch` 的最前面，强制插入 **2 个隐藏系统列**：

```text
+------------------+-------------------+--------+--------+-----+
| 列 0: _marker    | 列 1: _retracted  | 业务列1 | 业务列2 | ... |
| (Binary, 可空)   | (Boolean, 非空)   |        |        |     |
+------------------+-------------------+--------+--------+-----+
| NULL             | false (+插入)      |  "u1"  |   100  | ... |  ◀── 普通数据行（仅多 2 bit/行 开销！）
| NULL             | true  (-撤回)      |  "u1"  |    80  | ... |  ◀── 回撤行（表示撤回旧值 80）
| Protobuf(Marker) | false (占位)       |  NULL  |   0    | ... |  ◀── 控制信号行（1 行独占一个 Batch）
+------------------+-------------------+--------+--------+-----+
```

- **关键词解释**：
  - **`_marker`（`MARKER_FIELD_NAME`）**：可空二进制列。普通数据行这里全为 `NULL`（Arrow 的 null bitmap 每行只占 **1 bit**，开销几乎为零）；控制信号则被编码成一个只有 **1 行** 的 `RecordBatch`，把 Protobuf 序列化后的 `FlowMarker` 放进 `_marker`，其余业务列填占位符。
  - **`_retracted`（`RETRACTED_FIELD_NAME`）**：非空布尔列（每行仅占 **1 bit**）。`false` 表示正常插入/新值（`+I`/`+U`），`true` 表示撤回旧值（`-D`/`-U`）。
  - **`EncodedFlowEventStream` / `DecodedFlowEventStream`**：负责在「类型安全的 Rust 枚举 `FlowEvent::{Data, Marker}`」与「带 2 个隐藏列的 Arrow `RecordBatch`」之间互相转换。

### 2.2 四种核心控制信号：`FlowMarker`
- **源码**：`crates/sail-common-datafusion/src/streaming/event/marker.rs`
- 目前 Protobuf 里已经定义好了 4 种流式控制信号（但**目前只定义了格式，协调逻辑尚未实现**）：
  1. **`FlowMarker::LatencyTracker { source, id, timestamp }`**：延迟探针。Source 定期注入带时间戳的探针，下游算子收到后拿当前时间减去它，就能算出端到端流处理延迟。
  2. **`FlowMarker::Watermark { source, timestamp }`**：水位线。告诉下游算子：“事件时间早于 `timestamp` 的数据以后不会再来了，你可以放心关闭对应时间窗口并清理过期内存状态了。”
  3. **`FlowMarker::Checkpoint { id }`**：检查点屏障（Barrier）。用于把无限流切成一个个逻辑检查点，触发状态快照与 Sink 原子提交。
  4. **`FlowMarker::EndOfData`**：数据结束信号。**注意一个很精妙的细节**：对于有界流（比如跑完固定范围的测试或 `Trigger.AvailableNow`），Source **不能直接把流关闭（EOF）**，因为关闭后下游就收不到最后一个 `Checkpoint` 信号了！正确做法是先发 `EndOfData`，等最后一次 `Checkpoint` 走完再优雅结束作业。

### 2.3 流式逻辑计划改写器：`StreamingRewriter`
- **源码**：`crates/sail-plan/src/streaming/rewriter.rs`
- 当用户用 PySpark 写 `spark.readStream...filter(...).select(...).writeStream...` 时，Sail 先走标准 SQL/DataFrame 解析生成普通的批处理 `LogicalPlan`；一旦检测到计划里包含 `StreamSourceTableProvider`，就会调用 **`rewrite_streaming_plan()`** 把整棵逻辑树自动翻译成流式计划：
  - **`TableScan`（流数据源）** → 换成 **`StreamSourceWrapperNode`**（调用 `StreamSource::scan` 输出带 `_marker`/`_retracted` 的流）。
  - **`TableScan`（静态数据源，如 `Range` / `Values`）** → 包一层 **`StreamSourceAdapterNode`**，给静态批数据补上全 `NULL` 的 `_marker` 和全 `false` 的 `_retracted` 列，让它能和流一起运算。
  - **`Projection`（`SELECT`）** → 自动在投影列表最前面插入 `col("_marker")` 和 `col("_retracted")`，防止用户 `select("a", "b")` 时把两个系统列不小心扔掉！
  - **`Filter`（`WHERE`）** → 把条件 `p` 自动改写成 **`p OR (_marker IS NOT NULL)`**，确保过滤条件**永远不会误删控制信号行**！并且翻译成专门的物理算子 **`StreamFilterExec`**（源码：`crates/sail-physical-plan/src/streaming/filter.rs`），把 `benefits_from_input_partitioning` 设为 `false`——**这是为了防止 DataFusion 优化器自作聪明插入 `RoundRobinBatch` 重分区，把原本有序的 Marker 顺序打乱！**
  - **`Limit`** → 翻译成 **`StreamLimitNode` / `StreamLimitExec`**（只计数数据行，不把 Marker 算进 Limit 行数）。
  - **`StreamCollectorExec`**（源码：`crates/sail-physical-plan/src/streaming/collector.rs`）：用于没有 Sink 的有界流查询（如 `show()` / 测试收集），要求输入必须是 `Boundedness::Bounded`，去掉 `_marker` 后返回普通数据。
  - **目前全部报错 `not_impl_err!` 的算子**：`Join`、`AsOfJoin`、`Aggregate`、`Window`、`Repartition`、`Unnest`。

### 2.4 接入层与生命周期管理：`write_stream.rs` & `StreamingQueryManager`
- **`crates/sail-plan/src/resolver/command/write_stream.rs`**：解析 Spark Connect 传来的 `WriteStream` 命令（格式、路径、目标表、分区列等）。目前 `foreach_writer` 报 `todo`，`foreach_batch` 报 `unsupported`，`WriteMode` 硬编码为 `Append`。
- **`crates/sail-spark-connect/src/streaming.rs`**：管理正在后台运行的流式查询（`StreamingQuery` / `StreamingQueryManager`）：
  - 在 `runtime.primary()` 协程上监管停止信号（确保即使计算线程池满载，`query.stop()` 控制指令也能瞬间响应）；
  - 在 `runtime.compute()` 线程池上不断 `.next().await` 拉取执行流，把异常转成 `SparkThrowable` 供 `query.status()` / `awaitTermination()` 查询。

### 2.5 上游在途冲突区：PR `#2846`（`@lonless9`）
- 核心维护者 `@lonless9` 目前有一个正在推进的 PR **`#2846: feat: cdc streaming aggregation for Delta Lake`**，正在开发：
  - `crates/sail-physical-plan/src/streaming/{aggregate,accumulator,state}.rs`（流式聚合算子与状态抽象）；
  - `crates/sail-delta-lake/src/streaming.rs`（Delta Lake CDC 流式读取）。
- **结论**：我们的 Phase 1 必须**严格绕开这几个文件**，不要另造一套聚合状态 API，等 `#2846` 合入后再在其状态抽象之上推进 Phase 2 的窗口聚合与去重。

---

## 第三章：为什么不能直接“重写半个 Flink”？（5 大语义错配）

理解了第二章的现状，就能一眼看穿 Sail 流式演进最大的陷阱：
> **不要看到 `FlowMarker::Checkpoint` 就一头扎进“分布式 Chandy-Lamport Barrier 对齐 + RocksDB/SlateDB 持久化状态后端 + 分布式流式 Shuffle”——那是 6–12 个月的团队级深坑，短期交付不了完整用户功能。**

反之，如果对外要兼容 **Spark Structured Streaming**，必须先在设计上正面回答 **5 个本质性的语义错配**：

1. **没有天然 `batchId`（影响 `Trigger.AvailableNow` / `Once` / `foreachBatch`）**
   - Spark 用户习惯“一批一批”地理解和排查流作业；Sail 内部是连续流。
   - **解法**：把相邻两个 `FlowMarker::Checkpoint { id }` 之间定义为一个 **逻辑 Epoch**，令 **`batchId = checkpoint.id`**！
2. **内部 Retraction 流 vs 外部 `OutputMode` 冲突（会造成静默数据污染！）**
   - 如果把带 `_retracted = true` 的撤回行直接写进 Parquet / Iceberg / Console 的 append sink，旧记录会被当成正常新数据写进去，结果彻底算错！
   - **解法**：在规划期建立 **`算子 × OutputMode × Sink 能力` 校验矩阵**，不兼容组合直接报错；Phase 1 聚焦 **insert-only（`append`）** 流。
3. **湖仓表（Iceberg / Delta）不可能逐行提交**
   - 连续流每秒吐出成百上千个 batch，若每次都 commit Iceberg，几分钟就会产生海量小文件和元数据爆炸。
   - **解法**：湖仓 Sink 在一个 Epoch 内只写数据文件，**严格等到 `Checkpoint { id }` 到达时才做一次原子提交**；并用 `(query_id, epoch_id)` 写入 Iceberg Snapshot Summary（或 Delta `txn` action）实现崩溃重试幂等去重。
4. **`Watermark` 与空闲分区卡死（Idle Partition Stalling）**
   - 连续流在多路输入汇合时 `Watermark = min(各上游 Watermark)`。一旦 64 个分区里有 1 个分区长时间没数据，全局 Watermark 彻底停滞，状态无限暴涨直到 OOM。后续 Phase 2 实现 Watermark 时第一天就必须内置 **Idle-Source Timeout**，并提前声明不要求与 Spark 微批输出逐批完全一致（只保证最终语义等价）。
5. **`foreachBatch` 需要物化与反压**
   - Spark 用户在 `foreachBatch(df, batch_id)` 里会跑 `MERGE INTO` 或多次 action，要求 `df` 是有界数据集且 `batch_id` 重试稳定。必须按 Epoch 缓冲/Spill 物化，且在用户 Python 回调执行期间对上游施加反压。

---

## 第四章：Structured Streaming Phase 1 中文完整 RFC

> 以下是 [rfc_structured_streaming_phase1.md](./rfc_structured_streaming_phase1.md) 的完整中文对照版，方便你审阅和修改后再发给上游维护者。

### 4.1 提案名称与定位
**《RFC：Structured Streaming Phase 1 —— Epoch 控制面、Stream-Static Join 与可恢复的湖仓增量 ETL》**
- **沟通对象**：`@linhr`、`@lonless9`
- **核心思路**：**保留 Sail 现有的 Continuous Data Plane（`FlowMarker` + `_retracted`）**，在其上叠加一层轻量的 **Epoch Control Plane（负责 Offsets、Progress、Commit 与 Recovery）**，以 5 个小粒度、可独立审阅的 PR 优先吃下生产环境 **70%+ 的真实 Spark Streaming 场景**（流式维表关联 + 增量湖仓入湖 ETL），且与 `#2846` 零冲突。

```text
           Spark Structured Streaming API
        Trigger / OutputMode / foreachBatch
                         │
                         ▼
              Epoch Control Plane          ◀── 本 RFC 新增的轻量控制层
        Offsets · Progress · Commit · Recovery
                         │
                         ▼
              Continuous Data Plane        ◀── 完整保留 Sail 现有连续流内核
       FlowMarker · _retracted · Operators
                         │
                         ▼
              Transactional Lakehouse
           (Iceberg / Delta 原子提交)
```

### 4.2 四项核心契约（拟与维护者达成共识）

#### 契约 1：Epoch 控制面与 `Trigger` 映射
- 相邻两个 `FlowMarker::Checkpoint { id }` 之间定义为一个逻辑 Epoch（`batchId == checkpoint.id`）。
- **`Trigger.AvailableNow` / `Trigger.Once`**：查询启动时固定 Source 的数据上界（frontier，如当前 Iceberg 最新 Snapshot ID 或 Kafka 高水位 Offset）；Source 消费到上界后发出最后一个 `Checkpoint { id }`，再发 `FlowMarker::EndOfData`，优雅排空后自动退出。
- **`Trigger.ProcessingTime`**：映射为周期性注入 `FlowMarker::Checkpoint { id }` 的时间间隔。
- **湖仓 Sink 提交时机**：仅在 `Checkpoint { id }` 屏障完成时触发一次原子提交。

#### 契约 2：`OutputMode` × `_retracted` 规划期能力校验
- 每个流式算子声明输出属于 **insert-only** 还是 **retracting** 流。
- **`append` 模式**：强制要求 insert-only 流（或 Phase 2 中经 Watermark 定稿的窗口输出）；遇到未定稿的回撤流直接在规划期报 `PlanError`，杜绝静默脏写。
- **`update` / `complete` 模式**：要求下游 Sink 或适配层显式支持回撤/Upsert 或 Epoch 末全量输出（后续无缝对接 `#2846`）。
- **Phase 1 范围**：先打通 insert-only（`append`）主干。

#### 契约 3：Stream-Static Broadcast Hash Join（`LogicalPlan::Join`）
- **定位**：直接打通流式实时宽表补全（如 Kafka / Rate / Iceberg 增量流 ⋈ Iceberg / Delta 维表），不需要任何状态后端，且可复用现有 Worker 级广播与共享哈希表能力。
- **Phase 1 边界**：
  - 仅支持 `Inner` 与流在左侧的 `Left Outer` 等值连接；
  - 静态侧必须是有界表且受构建内存预算限制；
  - **Snapshot 固定（Pinning）**：查询启动时固定静态维表的单一 Snapshot，确保所有 Worker 与失败重放看到完全一致的维表版本；
  - **单次构建**：静态侧只构建 1 次哈希表，绝不随每个 Batch 重复扫表；
  - **Marker 保序透传**：`FlowMarker` 行绕过哈希探测，按原顺序透传给下游；
  - 首版显式拒绝 Retracting 流输入，暂不做 Stream-Stream Join / `AsOfJoin` / 动态刷新维表。

#### 契约 4：最小 Epoch 恢复日志 + 幂等湖仓 Sink（与 `foreachBatch`）
- **最小持久化 Epoch 日志**（对象存储原子 JSON 文件，不依赖 RocksDB/SlateDB）：
  - 记录字段：`query_id`、`epoch_id`、`source_start_offsets`、`source_end_offsets`、`pinned_dim_snapshots`、`sink_commit_id`、`status`（`Planned → Writing → Prepared → Committed`）。
  - 明确在文档中声明：**不兼容 Spark 原生 checkpoint 目录二进制格式**。
- **幂等事务性 Sink**：
  - **Iceberg Sink（Phase 1 首选）**：Epoch 内写出数据文件，收到 `Checkpoint { id }` 后在 Snapshot Summary 写入 `(sail.streaming.query_id, sail.streaming.epoch_id)` 原子提交（参考 Flink Iceberg Sink）；重启恢复时校验最新 Snapshot Summary 跳过已提交 Epoch，杜绝重复写入。
  - **Delta Sink**：复用 Delta 原生 `txn` action（`appId` / `version`），实施前与 `#2846` 对齐避免重复。
- **Exactly-Once 验收铁律**：必须通过全套**故障注入测试**（写文件中崩溃、写完文件提交前崩溃、提交成功但日志未落盘前崩溃、双实例并发恢复 fencing、源 Snapshot 已过期报错）后，才对外宣称 Exactly-Once。
- **`foreachBatch`（Phase 1b）**：待 Epoch 边界稳定后，按 Epoch 将数据缓冲/Spill 物化为临时 Relation，通过 Spark Connect Python Worker 回调用户函数 `(df, batch_id)`，回调期间对上游施加反压。

### 4.3 明确不做的事项（Non-Goals，防范围蔓延）
- **零侵入 `#2846`**：不改动 `crates/sail-physical-plan/src/streaming/{aggregate,accumulator,state}.rs` 与 `crates/sail-delta-lake/src/streaming.rs`。
- **Phase 1 不做分布式流式 Shuffle（`LogicalPlan::Repartition`）**：长驻流水线 Channel + Barrier 对齐涉及核心运行时，留待 Phase 3 与 `@linhr` 共建。
- **Phase 1 不做通用持久化状态后端（RocksDB / SlateDB）**与在线状态扩缩容。
- **Phase 1 不重写 Native Rust Kafka**：待 Phase 1 固化 `StreamSource` 的 Offset/Frontier 契约后，Phase 2 再评估纯 Rust `rskafka`（免 C 库 `librdkafka` 打包问题）。
- **Phase 1 不做 Watermark 空闲分区策略与 Stream-Stream Interval Join**。

### 4.4 5 个小粒度 PR 拆解路线

| PR | 范围 | 依赖关系 |
|---|---|---|
| **PR 1** | **Streaming Progress、`EndOfData` 排空与有界 Source Frontier 契约**（扩展 `StreamSource` frontier 能力 + `OutputMode`/Retraction 规划期校验 + 基础 `StreamingQueryProgress`） | 独立 |
| **PR 2** | **Stream-Static Broadcast Hash Join**（`StreamingRewriter` + `StreamStaticHashJoinExec`，insert-only `Inner`/`Left Outer`，启动固定静态 Snapshot） | 依赖 PR 1 |
| **PR 3** | **Iceberg 增量快照 Source + `Trigger.AvailableNow` / `Once`**（有界 `(start_snapshot_id, end_snapshot_id]` append-only 扫描接入 `StreamSource`） | 依赖 PR 1（+ Iceberg 增量扫描） |
| **PR 4** | **最小 Epoch 日志 + 幂等 Iceberg Streaming Sink**（Snapshot Summary 去重 + 全套故障注入恢复测试） | 依赖 PR 3 |
| **PR 5** | **`foreachBatch` Sink**（按 Epoch 物化 + 带反压的 Python 回调） | 依赖 PR 4 |

### 4.5 给维护者（`@linhr`、`@lonless9`）的 4 个拍板问题
1. **Epoch 与 `FlowMarker` 契约**：将 Spark `batchId` 映射到 `FlowMarker::Checkpoint { id }`（并将 `Trigger.AvailableNow` 映射到固定 frontier + 最终 `Checkpoint` + `EndOfData`），是否符合 Sail 流式运行时的长期演进方向？
2. **与 `#2846` 的边界**：`#2846`（`crates/sail-delta-lake/src/streaming.rs`）是仅覆盖 Delta CDC *Source* + 流式聚合，还是也计划包含 Delta Streaming *Sink* 与 Checkpoint 状态持久化？我们需要确保零重复建设。
3. **`OutputMode` 与 Retraction**：Phase 1 先在规划期对不支持 `_retracted` 的 Sink 强制限定 insert-only（`append`），把 Retraction 适配层留到与 `#2846` 集成时再做，是否认可？
4. **落地优先级**：在 **PR 2（Stream-Static Join）** 和 **PR 3–4（`Trigger.AvailableNow` + Iceberg 增量 Source/Sink）** 之间，你们更希望先 Review 和合入哪一个？
