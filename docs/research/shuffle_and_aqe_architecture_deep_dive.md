# Sail Shuffle、Broadcast Join 与 AQE 架构深度调研报告

> **目的**：系统梳理 Sail 分布式执行引擎当前的 Shuffle 架构（Flight / Storage / Celeborn）、Broadcast Join 执行机制以及 AQE（Adaptive Query Execution）运行时优化，深入对比 Apache Spark、Trino/Velox 与 DataFusion 单机引擎的设计差异，重点分析「**如果将 Sail Storage Shuffle 改为 Spark 风格的 Map 端单文件索引，能否适配 S3/GCS 对象存储、风险与收益在哪里**」，并给出数据驱动的短/中/长期演进路线图。
>
> **实验环境**：`wz.c.googlers.com`（64 vCPU, 117 GiB RAM, NVMe SSD），TPC-DS SF100（37 GB Parquet, 99 条查询），4 Workers × 256 Slots（`local-process-cluster`）。
>
> **交叉验证说明**：本文所有源码路径、行号、配置默认值及对象存储量化分析均已对照 Sail 仓库源码与 DataFusion 56.0.0 源码完成双模型交叉核验（`Gemini 4 Neon` + `Gemini 4 Hydrogen`）。

---

## 目录

1. [背景：我们从 TPC-DS SF100 实测中发现了什么？](#1-背景我们从-tpc-ds-sf100-实测中发现了什么)
2. [Sail 代码库导览：Shuffle 与 Stage 切分全景](#2-sail-代码库导览shuffle-与-stage-切分全景)
3. [核心机制对比：Spark AQE vs. Sail AQE vs. Trino/Velox](#3-核心机制对比spark-aqe-vs-sail-aqe-vs-trino-velox)
4. [深度剖析：为什么 Spark 能做「Probe 侧 Shuffle 消除」，而 Sail 当前不能？](#4-深度剖析为什么-spark-能做probe-侧-shuffle-消除而-sail-当前不能)
5. [关键决策分析：如果把 Sail 改成 Spark 风格的 Map 端单文件索引，能否适配对象存储？风险在哪？](#5-关键决策分析如果把-sail-改成-spark-风格的-map-端单文件索引能否适配对象存储风险在哪)
6. [隐蔽的巨大机会：为什么 `A_flight` 比单机 `local` 慢 1.43×？](#6-隐蔽的巨大机会为什么-a_flight-比单机-local-慢-143)
7. [短 / 中 / 长期演进路线图与关键工程细节](#7-短--中--长期演进路线图与关键工程细节)

---

## 1. 背景：我们从 TPC-DS SF100 实测中发现了什么？

在 R6 端到端基准测试（`docs/research/baseline_r6_results.md`）以及随后的专项消融实验中，我们观测到了四个极具启发性的现象：

### 现象 A：Storage Shuffle 比 Flight Shuffle 慢 +20.5%（全量 99 条），压缩算法贡献显著
- TPC-DS SF100 全量 99 查询：`A_flight` 耗时 **227.46 s**，`B_storage` 耗时 **274.00 s**（慢 **+46.54 s / +20.5%, 1.20×**）；在 92 条共同通过子集上为 `185.97 s → 229.87 s`（**+23.6%, 1.24×**）。
- 其中仅 5 条最重 Shuffle 查询（`q80`, `q25`, `q78`, `q67`, `q4`）就占了 **+28.9 s**（`57.96 s → 86.88 s`）。
- **压缩算法专项消融实验**（在这 5 条重 Shuffle 查询上对比 `lz4` / `zstd` / `none`）：
  - `lz4`：总耗时 **120.45 s**（Geomean **23.94 s**）—— **最快**
  - `zstd`（Sail Storage 默认）：总耗时 **130.97 s**（Geomean **25.67 s**，比 `lz4` 慢 **+8.7%**）
  - `none`（不压缩）：总耗时 **162.01 s**（Geomean **30.59 s**，比 `lz4` 慢 **+34.5%**，磁盘写入带宽打满）

### 现象 B：开启 AQE Broadcast Join 后，部分查询反而变慢 1.8×–2.5×
在修复了 DataFusion 56 `HashJoinExec::swap_inputs` 的 `dynamic_filter` 断言失败后，我们在 `C_storage_aqe`（`lz4` + `broadcast_threshold = 32 MiB`）上实测了回归最明显的查询（注：基线 `zstd` 下 `q15` 也从 `434.9 ms → 956.1 ms` 变慢 2.20×，`q31` 从 `2174.8 ms → 3245.3 ms` 变慢 1.49×）：
- `q15`（`lz4`）：`0.87 s → 1.57 s`（**1.82× 变慢**）
- `q31`（`lz4`）：`3.70 s → 9.24 s`（**2.50× 变慢**）

查看 Driver 的 AQE debug 日志后，真相大白：
```text
job 26 stage 8  converted to broadcast join: broadcast input 0 (stage 3), probe input 1 (stage 7) coalesced to 64 partitions (84.8 MB, target 1048576 bytes)
job 29 stage 36 converted to broadcast join: broadcast input 0 (stage 31), probe input 1 (stage 35) coalesced to 64 partitions (414.7 MB, target 1048576 bytes)
```
**Probe 侧 coalescing 后仍然是 64 个分区**，而 AQE 却把已经 shuffle 落盘成 64 个前缀文件的小表转成了 Broadcast Join！结果：
- 64 个 task **各自对小表全部 64 个分区前缀执行 `list` + `get`**（`64 × 64 = 4,096` 次 `LIST` + `≥ 4,096` 次 `GET` = **≥ 8,192 次对象存储请求**，叠加 CRC32 校验与 LZ4 解压，造成 **64× I/O 放大**）；
- 同一张 Hash 表被重复构建了 **64 遍**（**64× CPU 与内存放大**）；
- 下游任务数却 **1 个都没减少**（依然是 64 个 task）。

### 现象 C：为什么 `q15`（84.8 MB）和 `q31`（414.7 MB）根本没有发生 Coalesce？—— 隐藏的 `min_partitions = 1024` 陷阱！
看上面日志里不起眼的一行：`target 1048576 bytes`（1 MiB）！明明 `adaptive_coalesce_target_partition_bytes` 默认是 **64 MiB**，为什么实际目标缩水到了 **1 MiB**？
看 `crates/sail-execution/src/driver/actor/options.rs:151–160`：
- 当 `cluster.adaptive_coalesce_min_partitions == 0`（默认）时，Sail 按 `max(worker_max_count, worker_initial_count, 1) * worker_task_slots` 计算 `min_partitions`。
- 在我们的基准配置中（`4 workers × 256 task_slots`），**`min_partitions = 1,024`**！
- `effective_target_partition_bytes(total, 64 MiB, 1024)` 计算 `64 MiB.min((total / 1024).max(1 MiB))` → 对于任何 shuffle 总量 `< 1 GiB` 的 stage，目标分区大小被强行压到 **`1 MiB`**（总量必须超过 `64 GiB` 才能达到 64 MiB 目标）！
- 由于 `q15` 平均每分区 `1.32 MiB > 1 MiB`、`q31` 平均每分区 `6.48 MiB > 1 MiB`，**过度配置的 `worker_task_slots = 256` 几乎让整个 TPC-DS SF100 的 AQE Partition Coalescing 静默失效了！**

### 现象 D：哪怕是纯内存 `A_flight`，也比单机 `local` 慢 1.43×
- 单机 64 线程 `local`：**159.07 s**；4 Worker 集群 `A_flight`：**227.46 s**（相差 **+68.4 s**）。
- 背后有两大核心原因：（1）`Flight` 默认启用了 **`zstd` 压缩**且 `connection_count = 1`（`application.yaml:481`）；（2）Sail 集群模式下，**所有静态规划的 `CollectLeft` 广播 Join 在单 Worker 内部也没有共享 Hash 表**（第 6 节详述）。

---

## 2. Sail 代码库导览：Shuffle 与 Stage 切分全景

如果你刚开始读 Sail 的分布式执行代码，可以按以下 4 个核心模块快速建立心智模型：

### 2.1 Stage 切分与三种 Shuffle 后端：`crates/sail-execution/src/job_graph/planner.rs`
Sail 拿到 DataFusion 优化后的物理执行计划（`Arc<dyn ExecutionPlan>`），通过 `JobGraph::try_new` 将其切分成多个 **Stage**。每当遇到需要跨分区重分布数据的算子（`RepartitionExec`、`ExplicitRepartitionExec`、Broadcast 输入等），`planner.rs` 会插入一个 Stage 边界。

Sail 目前支持三种 Shuffle Backend（定义在 `crates/sail-execution/src/shuffle.rs`）：

1. **`Flight`（默认，纯内存流式管道）**：
   - 上游 Stage 为 `OutputMode::Pipelined`，在每个 Worker 进程内存中维护基于 `VecDeque` 的有界多消费者队列（`LocalStreamManager` + `StreamMemory` 字节预算记账，`crates/sail-execution/src/stream/local/queue.rs`, `memory.rs`；注：`Broadcast`/`Merge` 输入为无界队列 `limit = None`，见 `job_graph/mod.rs:285–302`）。
   - 下游 Stage 与上游**同时调度并发运行**：同 Worker 内的消费者直接进程内读 `LocalStreamManager`（绕过 gRPC，见 `task_runner/actor/handler.rs:641–646`）；跨 Worker 消费者通过 Arrow Flight gRPC（默认 **`zstd` 压缩**、`connection_count = 1`）拉取数据。
   - **优点**：零落盘、低延迟、流水线并行。
   - **缺点**：无法在运行中拿到上游完整分区大小，因此**不支持 AQE**；大查询内存压力大，容错需重算整条流水线。

2. **`Storage`（对象存储/文件系统阻塞式 Shuffle，AQE 的载体）**：
   - 看 `crates/sail-execution/src/job_graph/planner.rs:1657–1679` 的 `create_shuffle_input()`：
     - 对于所有经由 `create_shuffle_input()` 的 Hash Shuffle（`InputMode::Shuffle`）和 Broadcast Shuffle（`InputMode::Broadcast`），Sail **并不会**让 Map Stage 直接把 `M × R` 个小块写到对象存储，而是在 Map Stage 和 Consumer Stage 之间**额外插入一个阻塞式的 `Merge` Stage**（`OutputMode::Blocking`）：
       - **Stage 0（Map，`Pipelined`）**：产生 `R` 个内存通道，通过**无压缩**的 Flight RPC（`shuffle.rs:88–93` 中 `Storage` 后端的 `flight_compression()` 为 `None`）传给 Stage 1。
       - **Stage 1（Merge，`Blocking`）**：`R` 个 task（Broadcast 时 `R = 1`）各自收齐来自所有 `M` 个 mapper 的第 `r` 个桶，由 `StorageStreamSink`（`crates/sail-execution/src/stream/storage/core.rs`）打包成带 **12 字节完整性帧头（`SAILSHF1` + CRC32）** 的 Arrow IPC 流（默认 `zstd` 压缩，按**压缩后**缓冲区达到 `max_file_size = 128 MiB` 切分），写入：
         `{prefix}/{session_id}/job-{job_id}/stage-{stage}/partition-{r}/attempt-{a}/channel-0/part-00000000000000000000.arrow`（20 位补零编号，`core.rs:310`）。
       - **Stage 2（Consumer）**：等 Stage 1 全部完成后才被调度，通过 `InputMode::Forward` 从对象存储读入各分区文件。
   - **3 种不插入 Merge Stage 的例外**（阅读代码时需注意）：
     1. 可重放的非文件扫描 `CollectLeft` 构建侧（如 `MemorySourceConfig`、`RangeExec`、`EmptyExec`、`PlaceholderRowExec` + 纯 `Projection`/`Filter`，见 `planner.rs:655–690, 726–730`）：直接内联到每个 join task，不单独拆 stage。
     2. `ScalarSubqueryExec` 与 `SharedCteExec`（`planner.rs:1183, 1515–1530, 1645–1652`）：使用 `OutputMode::Blocking` 直写 Storage，无独立 Merge Stage。
     3. `SortPreservingMergeExec`（`create_merge_input`, `planner.rs:1498–1513`）与非广播 `CoalesceExec`（`create_rescale_input`, `planner.rs:1532–1554`）：即使在 `Storage` 模式下也保持 `OutputMode::Pipelined` 走 Flight 流式传输。
   - **统计口径注意**：每个 Merge task 上报的 `TaskShuffleStats.channel_bytes` 记录的是 `batch.get_array_memory_size()`（`plan/shuffle_write.rs:610`），即**解压后的内存 Arrow 字节数**；而 `storage.max_file_size = 128 MiB` 约束的是**压缩后的 IPC 缓冲区字节数**。

3. **`Celeborn`（外置分布式 Shuffle 服务）**：
   - Map Stage 设为 `OutputMode::Blocking`，直接把数据 Push 给 Celeborn Worker，由 Celeborn 服务端完成按分区聚合与合并，Consumer 直接从 Celeborn 拉取。

### 2.2 任务准备与执行：`crates/sail-execution/src/task_runner/preparation.rs`
- Driver 将每个 Stage 的 `ExecutionPlan` 序列化为 Protobuf（`PhysicalPlanNode`），连同 `TaskDefinition` 发给各 Worker。
- **非常关键的实现细节**：在 `TaskPreparation::execute_plan()`（`preparation.rs:70–169`）中，Worker 为**每一个独立 Task（即每一个 Partition）单独反序列化出一份全新的 `Arc<dyn ExecutionPlan>`**（第 80–81 行 `proto_to_physical_plan_with_dynamic_filters`），然后执行 `plan.execute(key.partition, context)`（第 167 行）。
- 这意味着：**同一个 Worker 进程内并发运行的同一 Stage 的 16 个 Task，彼此之间完全不共享 `ExecutionPlan` 对象，也不共享 `HashJoinExec(CollectLeft)` 内部的 `OnceAsync<JoinLeftData>`！**

### 2.3 运行时 AQE：`crates/sail-execution/src/driver/job_scheduler/adaptive.rs`
- 默认配置：`cluster.adaptive_coalesce_enabled` 和 `cluster.adaptive_skew_join_enabled` 默认均为 **`false`**（`application.yaml:347–376`）；开启后 `adaptive_broadcast_join_threshold_bytes` 默认 `32 MiB`，`adaptive_coalesce_target_partition_bytes` 默认 `64 MiB`。
- 当 `shuffle_backend` 为 `Storage` 且一个 Stage 的上游阻塞 `Merge` Stage 全部 `Succeeded` 后，Driver 调用 `coalesce_job_stages()`，依次尝试：
  1. **Runtime Broadcast Join 转换**（`convert_to_broadcast_join`）：某侧总内存大小 ≤ 阈值时，将 `HashJoinExec(Partitioned)` 改写为 `HashJoinExec(CollectLeft)`，小侧改为广播读全部分区，大侧做分区合并。（注：无下游消费者的最终 stage 若是单任务切片 region，需 probe 合并到 `n == 1` 才能转换，见 `adaptive.rs:535–542`。）
  2. **Skew Join 倾斜切分**（`find_skewed_partitions`，要求 `has_consumers == true`）：若某分区大小超过 `max(factor × median, threshold)`，将该分区按底层 `part-*.arrow` 文件列表切分为多个 `FileSlice` 并行处理。
  3. **Partition Coalescing 分区合并**（`coalesce_partitions`，要求 `has_consumers == true`）：将相邻小分区合并到接近 `effective_target_partition_bytes`。

---

## 3. 核心机制对比：Spark AQE vs. Sail AQE vs. Trino/Velox

为什么 Spark 的 AQE 运行时转 Broadcast Join 几乎总是大赚，而 Sail 却在 `q15`/`q31` 上变慢了？下表给出了本质差异：

| 对比维度 | Apache Spark AQE | Trino / Velox | Sail 当前实现 | DataFusion 单机 (`local`) |
| :--- | :--- | :--- | :--- | :--- |
| **调度模型** | 1 Task / Partition（但通过 Executor 级 BroadcastManager 共享） | **1 多线程 Task / Stage / Worker**（同节点多 Driver 线程天然共享同一份计划） | **1 Task / Partition**（每 Task 独立反序列化 `ExecutionPlan`） | 单进程单 `Arc<ExecutionPlan>` |
| **默认分布式 Join 算子** | **SortMergeJoin (SMJ)**（两侧均需 `O(N log N)` 排序） | **Partitioned HashJoin** | **Partitioned HashJoin** | **HashJoin** |
| **转 Broadcast 能否省去大表排序？** | **能！**（SMJ → BHJ 彻底消除大表 Sort，收益极大） | 不能（原本就是 HashJoin） | 不能（原本就是 HashJoin） | 不能 |
| **Broadcast 共享粒度** | **Executor 进程级共享**（Driver 收集 + `TorrentBroadcast` + 共享 `HashedRelation`，1 份/节点；缺点是 Driver 可能成为瓶颈） | **Worker 节点级共享**（共享 `LookupSource`，1 份/节点） | **Task 级独立重建**（每分区各自读全量小表 + 各自建 Hash 表，1 份/Task！） | **进程级共享**（单 `Arc<HashJoinExec>` 内 `OnceAsync<JoinLeftData>`，全机共 1 份） |
| **4 Worker × 64 分区下，小表建表次数** | **4 次** | **4 次** | **64 次**（**16× 冗余！**） | **1 次** |
| **转 Broadcast 能否消除 Probe 侧网络 Shuffle？** | **能！**（`OptimizeShuffleWithLocalRead`，受限于下游分区要求与本地性等待） | 流水线模式不消除（FTE 落盘模式可动态转广播） | **不能！**（Merge Stage 已完成全网 Shuffle 与落盘） | 无网络 Shuffle |

**一句话总结**：
Spark AQE 转 Broadcast Join 靠的是「**三连红利**」：（1）消除大表 Sort；（2）`OptimizeLocalShuffleReader` 尽量消除大表网络 Shuffle；（3）Executor 级共享广播 Hash 表。
而 Sail 当前实现**一个红利都没吃到**，反而因为每个 Task 独立重建广播表 + `min_partitions = 1024` 导致 Probe 侧维持 64 分区，白白付出了 **64× I/O + 64× 解压 + 64× 建表 CPU**！

---

## 4. 深度剖析：为什么 Spark 能做「Probe 侧 Shuffle 消除」，而 Sail 当前不能？

表面上，Spark 和 Sail 的 Storage Shuffle 都是「Shuffle 写阶段结束后，AQE 拿统计信息做决策」，但**两者的阻塞 Barrier 落在完全不同的位置**！

### 4.1 Spark 的 2-Stage Shuffle 拓扑（Barrier 在 **Map 写本地盘**，网络传输之前）

```text
[Stage 0: Map Stage（M 个 Mapper，跑在各 Executor 本地）]
  每个 Mapper i 在本地写 1 个合并数据文件 + 1 个偏移索引文件：
    shuffle_0_i.data  : [桶0 | 桶1 | 桶2 | ... | 桶63]
    shuffle_0_i.index : [offset_0, offset_1, ..., offset_64]
  >>> 注意：此时 0 字节跨节点网络传输发生！<<<
          │
          │  <=== Spark AQE 在此处拿到每个 (mapper i, reduce桶 r) 的精确字节数！
          ▼
[Stage 1: Reduce / Join Stage]
  • 若保持 SMJ：64 个 Reducer 各自通过网络向全部 M 个 Mapper 拉取对应桶（M×64 全网 Shuffle）+ 排序。
  • 若 AQE 转 BHJ + OptimizeShuffleWithLocalRead：
    在下游算子不依赖原 Hash 分区的前提下，Spark 取消全网 Shuffle，按 Mapper 粒度（可合并/切分）调度 Probe Task，
    尽量将 Task 调度到原 Mapper 节点直接顺序读本地 shuffle_0_i.data（全部 64 个桶一起读），
    与本 Executor 共享的那 1 份小表 HashedRelation 做探测（仅当本地槽位超时或节点下线时才回退远程拉取）。
    >>> Probe 侧跨节点网络传输大幅趋近于 0！排序 = 0！<<<
```

### 4.2 Sail Storage Shuffle 的 3-Stage 拓扑（Barrier 在 **Merge 写对象存储**，网络传输之后）

```text
[Stage 0: Map Stage（M 个 Mapper，OutputMode::Pipelined）]
  按 Hash 分成 R=64 个内存通道，通过无压缩 Arrow Flight gRPC 流式发往 Stage 1
          │
          │  >>> 注意：M × 64 的全网 Flight RPC Shuffle 在这里已经 100% 发生完了！<<<
          ▼
[Stage 1: Merge Stage（R=64 个 Merge Task，OutputMode::Blocking）]
  每个 Merge Task r 收齐全部 M 个 Mapper 发来的第 r 个桶，
  经过 Arrow IPC 序列化 + 压缩（Zstd/LZ4）+ 12B CRC32 帧头，写入对象存储：
    .../stage-1/partition-0/attempt-0/channel-0/part-00000000000000000000.arrow
    .../stage-1/partition-1/attempt-0/channel-0/part-00000000000000000000.arrow
    ...
    .../stage-1/partition-63/attempt-0/channel-0/part-00000000000000000000.arrow
          │
          │  <=== Sail AQE (coalesce_job_stages) 只能在此处拿到 64 个分区的大小！
          ▼
[Stage 2: Consumer Join Stage]
  读取 Stage 1 已经按 Join Key 分好区的 64 个对象存储文件。
```

**对比一个容易忽略的细节（静态 Broadcast vs AQE 动态 Broadcast）**：
- **静态 `CollectLeft` 广播**在 Storage 模式下，Stage 1 只有 **1** 个 Merge 分区（`partition-0`），因此 64 个 Probe Task 总计发 `64 LIST + 64 GET = 128` 次对象存储请求；
- **AQE 运行时转广播**面对的是原本已经按 Hash 落成 **64** 个分区的 Stage 1，因此每个 Probe Task 都要遍历全部 64 个分区前缀，导致 `64 × 64 = 4,096 LIST + ≥ 4,096 GET = ≥ 8,192` 次请求！

---

## 5. 关键决策分析：如果把 Sail 改成 Spark 风格的 Map 端单文件索引，能否适配对象存储？风险在哪？

这是一个非常核心的分布式存储架构权衡问题。我们用**云对象存储（S3 / GCS / Azure Blob）的物理与计费特性**做一笔精确的定量账：

### 5.1 假设：把 Sail Storage Shuffle 改为「Map 端单文件 + 分区偏移索引」
去掉中间的 `Merge` Stage，让 Stage 0（`M` 个 Mapper）直接把自己的 `R` 个分区拼接写成 **1 个对象存储文件**（末尾附带各分区 `[offset, len]` footer 索引，共 `M` 个对象），然后 Stage 1（`R` 个 Reducer）按索引发 **HTTP Range GET** 读取各自负责的分区片段（空桶 `len == 0` 可跳过）。

### 5.2 定量对比：小规模 vs 10 TB 大规模下的对象存储 API 与延迟账单

> 注意：Sail 当前 `StorageStreamManager::fetch_stream`（`stream/storage/core.rs:96–104`）在读取每个分区前都会先调一次 `list(Some(&prefix))`，且单文件超过 `max_file_size = 128 MiB` 时会切分为多个 `part-*.arrow`。在 S3/GCS 上，`LIST` 属于昂贵的 Class A 请求（约 `$0.005 / 1,000` 次，是 `GET` 的 12.5×，且共享更紧的 `3,500/s` 前缀限流）。

| 指标 | Sail 现有方案（Map → Flight → Merge → S3） | Map 端单文件索引直写 S3（Spark 风格） |
| :--- | :--- | :--- |
| **Stage 数量** | 3 个（多 1 个 Merge Stage 和 1 跳 Flight） | **2 个**（少 1 个 Stage、少 1 跳网络传输） |
| **对象存储 PUT 次数** | `Σ ceil(part_size / 128 MiB)`（全是大对象顺序写） | `M` 次（每个 Mapper 写 1 个大对象） |
| **规模 1：`M=64, R=64`（TPC-DS SF100，每分区 < 128 MiB）** | `64 PUT + 64 LIST + 64 GET` = **192 次请求** | `64 PUT + ≤ 4,096 Range GET`（最多 **4,160 次**） |
| **规模 2：`M=500, R=500`（10 TB 原始 / ~3–5 TB 压缩，每分区 6–10 GB）** | 约 `25k–40k PUT + 500 LIST + 25k–40k GET`（每次都是 **128 MiB 大块顺序读写**） | `500 PUT` + 最多 **`250,000` 次小 Range GET**（单次仅 ~12–20 MB 甚至几百 KB，请求数多 **5–10×** 且并发打爆限流） |
| **AQE 转 Broadcast 时的读形态** | 仍需读 Probe 全部分区；若小表未共享则放大严重 | 取消 `M×R` Range GET，每个 Probe Task 整文件读 1 个 Mapper 文件（总 GET 降至 `M`），但**在 S3 上没有本地性（仍是远程网络读）** |
| **在本地 NVMe / 共享 POSIX SSD 上** | 多了一次 Flight 序列化 + 额外 Merge Stage 调度与落盘 | `pread()` 走 OS Page Cache，4,096 次读取仅需几毫秒，**极快！** |

### 5.3 在云对象存储（S3 / GCS）上的六大核心风险

如果直接把 Map 端单文件索引用于 S3 / GCS，会撞上 **6 个工业界经典深坑**（这也是 LinkedIn 造 **Magnet**、阿里造 **Celeborn**、腾讯造 **Uniffle**、以及 Sail 原作者设计 **Merge Stage** 的根本原因）：

1. **风险 1：`O(M × R)` 读请求放大与 S3/GCS 限流（503 SlowDown / 429）**
   - S3 单分区前缀默认限流约 `5,500 GET/s`（`3,500 PUT/LIST/s`），GCS 单 bucket 也有约 `~5,000 GET/s` 初始爬坡限流。
   - 当 `M=500, R=500` 时，25 万次并发 Range GET 突发会瞬间触发限流与指数退避重试，长尾延迟飙升。
2. **风险 2：云对象存储高 TTFB 放大（Small Random Range Read 灾难）**
   - 本地 NVMe 单次随机读延迟约 **~50 µs**；同区域 S3/GCS 单次 HTTP Range GET 的 p50 TTFB 为 **10–40 ms**（p99 可达 **50–150 ms**，慢 **300×–2,000×**）。
   - 对于中小型 Shuffle（每个 `(m, r)` 桶只有几十到几百 KB），海量小 Range GET 必须开极高 HTTP 连接池并发才能掩盖 TTFB，徒增连接/内存开销与 503 风险。
3. **风险 3：S3 Multipart Upload 5 MiB 最小分片限制 → 强依赖本地 Spill 磁盘！**
   - Sail 现有的 Merge Task 每个只开 **1** 个 `StorageStreamSink`，内存严格被 `max_file_size = 128 MiB` 封顶。
   - 若改为 Map 端写单文件 `[桶0 | 桶1 | ... | 桶R-1 | footer]`：在无本地磁盘的云原生 K8s Pod 上，你**无法**用 S3 Multipart Upload 并行刷每个桶（S3/GCS 强制每个非尾分片 **≥ 5 MiB**，`R = 500` 时最低需要 `2.5 GiB` 内存且小桶根本无法成片），因此 Mapper 被迫在内存攒完所有 `R` 个桶再一次性写出，或者**硬性依赖本地临时 SSD 做 Spill 合并**！
4. **风险 4：容错、推测执行与缺失的 `FetchFailed` 血缘重算**
   - 对象存储不可原地修改，推测执行（`speculation.rs` 允许推测 `ShuffleWriteExec`）和失败重试会产生孤儿对象或未提交的 Multipart Upload，必须有严格的清理机制。
   - 更关键的是：**Sail 当前的 `JobScheduler` 还没有 Spark 风格的 `FetchFailed → 使上游单个 Mapper 失效并重算` 血缘恢复机制**。在单文件 Map-side 模式下，一旦某个本地 NVMe 节点宕机或某 1 个 Mapper 对象损坏，目前无法只重跑那 1 个 Mapper。
5. **风险 5：云厂商按次计费的 API 成本**
   - 25 万次 Range GET 单次 Shuffle 约额外产生 `$0.10` 的 GET 费用，高频大集群每天数万次 Shuffle 会显著推高账单。
6. **风险 6：Driver 元数据分发与每桶 Arrow IPC 开销**
   - Driver 需要收集并广播 `M × R` 规模的 `(offset, length)` 索引矩阵（`1000 × 1000` 稠密矩阵约 8–16 MB），且每个非空小桶都需要独立的 Arrow IPC Schema/Footer 开销。

### 5.4 结论：两种架构各自的最佳适用边界
- **云对象存储（S3 / GCS / Azure Blob）**：**不要**用朴素的 Map 端单文件 + `M×R` Range GET！Sail 当前的「Push-Merge（合并成 `R` 个大对象）」或外置 Shuffle 服务（Celeborn）才是对象存储上的正确解法。
- **本地 NVMe / K8s Local SSD**：Map 端单文件索引（Spark 风格）+ 节点级 **External Shuffle Service**（因为多机环境下 Worker 不能直接 `pread` 另一台机器的本地盘）+ `FetchFailed` 血缘重算才是长期极速方案。

---

## 6. 隐蔽的巨大机会：为什么 `A_flight` 比单机 `local` 慢 1.43×？

除了 `Flight` 默认开启 `zstd` 压缩与 `connection_count = 1` 之外，我们在追踪代码时挖出了一个影响 **所有模式（Flight + Storage，静态广播 + AQE 动态广播）** 的核心性能瓶颈：

看 `crates/sail-execution/src/task_runner/preparation.rs` 的 `execute_plan()`（第 70–169 行）：
- 第 80–81 行：`proto_to_physical_plan_with_dynamic_filters(...)` 为每个 Task 独立反序列化一份全新的 `ExecutionPlan`；
- 第 167 行：`plan.execute(key.partition, context)?`。

在 TPC-DS SF100 的 99 条查询里，绝大多数星型连接（`store_sales ⋈ date_dim ⋈ item ⋈ customer ⋈ store`）都是由优化器静态规划为 **`HashJoinExec(mode = CollectLeft)`** 的广播 Join（注：`planner.rs:480–520` 会将 `Left`/`LeftSemi`/`LeftAnti`/`LeftMark`/`Full` 转回 `Partitioned`，保留 `Inner`/`Right`/`RightSemi`/`RightAnti`/`RightMark` 为 `CollectLeft`）：
- **单机 `local` 模式**：整个查询只有一个 `Arc<HashJoinExec>` 实例，64 个线程共享其内部的 `OnceAsync<JoinLeftData>` —— 维表只读 **1 遍**、Hash 表只建 **1 份**、内存只占 **1 份**。
- **Sail 集群模式（4 Workers × 64 分区 = 每 Worker 16 个 Task）**：
  - 同一个 Worker 进程内的 16 个 Task 各自独立拉取广播输入（16 次 Flight 传输或 16 次 Storage 读盘+解压），各自独立构建 **16 份一模一样的 Hash 表**！
  - **16× 冗余 CPU + 16× 冗余内存 + 彻底冲垮 CPU L3 Cache！**

**实现 Worker 进程级的广播输入与 `CollectLeft` Hash 表共享，是一箭三雕的最高 ROI 优化**：
1. 直接大幅加速 **Flight** 下所有静态广播 Join，缩小 `A_flight`（227s）与 `local`（159s）的 68s 差距；
2. 直接大幅加速 **Storage** 下所有静态广播 Join（`B_storage`）；
3. 让 **AQE Runtime Broadcast Join** 的小表放大系数从 `64×`（Task 数）骤降到 `4×`（Worker 数），且 **100% 兼容 S3/GCS 对象存储，零小文件/Range-GET 风险**！

---

## 7. 短 / 中 / 长期演进路线图与关键工程细节

综合收益、工程复杂度与云对象存储兼容性，建议按以下三阶段推进：

### 阶段一：短期速赢（低风险、立竿见影）
1. **AQE Broadcast Join 放大门控 + `min_partitions` 合理化**
   - 已在当前工作区 `adaptive.rs` 实现门控（待提交）：仅当 `n < partitions` 且 `small_total × n <= broadcast_join_threshold_bytes` 时才触发运行时转广播，彻底消除 `q15`/`q31` 回归（单测 12/12 通过）。
   - **同时修复 `min_partitions` 过度膨胀问题**：基准测试及默认配置不应把过量 `worker_task_slots`（如 `4 × 256 = 1024`）直接当作 `adaptive_coalesce_min_partitions`，否则所有 `< 1 GiB` 的 stage 都会被锁死在 `1 MiB` 目标导致 coalescing 失效。
2. **Storage Shuffle 默认压缩切换为 `lz4` + 读端异步预取（Prefetch）**
   - 实测 `lz4` 在重 Shuffle 查询上比默认 `zstd` 快 **8%–16%**，比 `none` 快 **25%+**。
   - 在 `StorageStreamManager::fetch_stream` 中加入 1-file 异步预取，重叠 `store.get` I/O 与 CRC32 + LZ4 解压。
3. **修复 `q14` 动态过滤器死锁**
   - 已在当前工作区 `preparation.rs` 实现 `ScalarSubqueryExec` / `CrossJoinExec` / `NestedLoopJoinExec` 的单分区穿透及回归测试（单测 5/5 通过），解决 `SharedBoundsAccumulator` 卡死在 `1/64` 的问题，打通 TPC-DS 分布式动态过滤 **99/99**。

### 阶段二：中期核心杠杆（最高 ROI，全后端受益）
4. **Worker 进程级广播缓存与 `CollectLeft` Hash 表共享**
   - **Step 4a — Storage 广播输入缓存（低风险，仅服务 Storage）**：
     - 在 `StorageStreamManager` 增加带 `MemoryReservation` 与字节上限保护的 per-worker `broadcast_cache`。
     - **关键坑点**：
       1. 仅在 `replicated == true && slice.is_none()` 时缓存（避免与 Skew Join 的 `FileSlice` 冲突）；
       2. 缓存清理必须挂在 **`CloseJob`** + 有界 LRU（注意：`CleanUpStorageStreams` 在当前源码中**只发给 Driver，不发给 Worker**，见 `driver/actor/handler.rs:872–884`！如需 stage 级即时释放，需额外加 Worker 失效 RPC）；
       3. 首次拉取的 Future 必须脱离单个 Task 的 `TaskMonitor` 取消句柄，防止取消 1 个推测执行 Task 连带打断同节点其他 15 个 Task。
   - **Step 4b — Worker 级 `CollectLeft` Hash 表共享（终极方案，Flight + Storage 通吃）**：
     - **直接复用 DataFusion 56 现有公开 API**：DataFusion 56 已经为分布式引擎提供了 `HashJoinExec::prepare_build()` + `HashJoinExecBuilder::with_prepared_build(Arc<PreparedHashJoinBuild>)`（`datafusion-physical-plan/src/joins/hash_join/exec/prepared.rs`）！
     - **落地前必须处理的 4 个工程细节**：
       1. **`Utf8View` 与 JoinType 限制**：DataFusion 56 的 `PreparedHashJoinBuild` 目前仅支持 `JoinType::Inner` 且拒绝 `Utf8View`/`BinaryView` 列（`prepared.rs:319–333`），而 Sail 默认 `parquet.schema_force_view_types = true`（`application.yaml:801`），TPC-DS 维表大量使用 `Utf8View`！因此需要扩展 `PreparedHashJoinBuild` 支持 `Utf8View` 及 `Right`/`RightSemi`/`RightAnti`（均不依赖 `visited_indices_bitmap`），不支持的类型自动回退到 Step 4a 缓存。
       2. **Flight 模式 `replicas` 释放防死锁（极其关键！）**：`JobGraph::replicas()`（`job_graph/mod.rs:247–271`）在 Flight 模式下为每个消费者 Task 分配了 1 份 replica（共 64 份）。如果同 Worker 16 个 Task 共享 1 份 `PreparedHashJoinBuild`，其余 15 个跳过 `join.left` 的 Task **必须显式调用 `ShuffleReadExec::release_unexecuted()`**（或改为按 Worker 分配 replica），否则上游 Flight 写端会卡死在内存上限直到 `300 s` 超时！
       3. **稳定的算子缓存键**：`preparation.rs:121` 当前传 `operator_id: None`，需按 `stage.plan` 在 per-task 重写前的确定性 DFS 序号作为 `(job_id, stage, op_idx)` 键。
       4. **`DynamicFilterPhysicalExpr` 与取消安全**：共享 `PreparedHashJoinBuild` 时保持每个 Task 的 `dynamic_filter` 独立，且共享 build Future 脱离单 Task 取消作用域，由 Worker 缓存条目持有 `MemoryReservation` 直到 `CloseJob`。
5. **动态过滤器建表侧选择率/基数门控**
   - 保留 `q21`（6.85×）、`q32`（2.79×）、`q16`（2.49×）大加速，消除 `q88`/`q8`/`q6`/`q64` 的 2× 回归。

### 阶段三：长期架构演进（1 TB+ 规模与极速本地 Shuffle）
6. **基于代价/内存阈值的 `SortMergeJoinExec` 选择 + AQE `SMJ → BHJ` 转换**
   - DataFusion 56 已自带可 spill 的 `SortMergeJoinExec`，Sail 也已在 `proto/codec.rs`、`join_reorder` 等处支持它（当前受 `optimizer.prefer_hash_join = true` 默认关闭）。
   - 补齐「大 Join 自动选 SMJ（或 HashJoin 运行时 spill 回退）」以攻克 1 TB TPC-H SF1000 `q9` OOM，并扩展 `adaptive.rs` 支持 `SortMergeJoinExec → HashJoinExec(CollectLeft)` 转换。
7. **面向本地 NVMe / K8s Local SSD 的 Map 端单文件索引 Shuffle（可选模式）**
   - 配套节点级 **External Shuffle Service**（多机远程读取本地盘）+ `JobScheduler` 的 **`FetchFailed` 上游单 Mapper 重算**，在本地 SSD 场景去掉 `Merge` Stage 并解锁 `OptimizeLocalShuffleReader`；而 `s3://`/`gs://` 云对象存储继续保持 Push-Merge / Celeborn。
