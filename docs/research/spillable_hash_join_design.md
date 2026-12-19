# Sail `SpillableHashJoinExec`（Hybrid / Grace Hash Join Spill）详细设计文档

> **状态**：已实现并合入 `dev`（2026-12-19，全 10 种 `JoinType` 一次落地）
> **目标**：在不放弃 HashJoin 平时零排序性能的前提下，彻底根治 DataFusion 56 `HashJoinExec` 在 Build 端超内存时直接 OOM 的架构短板，补齐「统计信息失准 / 无统计」场景下最后 1% 的稳定性防线。
>
> **实测验收结论**：
> - **1 TB TPC-H SF1000 `q9` 单机 Local（关闭 Auto-SMJ，仅给 16 GiB `FairSpillPool`）**：此前 80 GiB 必 OOM 失败 → **368.4s 一次通过**（`rows=175`，0 OOM，0 Swap，**峰值物理内存 Max RSS 仅 7.34 GiB**，降幅 >10×，自动触发 2 级 16 路正交 Grace Hash Join Spill，2,176 次 spill 事件，0 次 SMJ 降级）。
> - **TPC-DS SF100 全量 99q（4 Worker 集群，与 Bloom Filter + AQE 同开）**：**99/99 全部通过，与参考结果 0 行数偏差**。
> - **单元测试**：`sail-physical-plan` 7/7（含全 10 种 `JoinType` × 双 `NullEquality` × `JoinFilter` × 投影差分测试、512 KiB 紧内存强制 Spill 对比原生 OOM、98% 单键倾斜 SMJ Fallback、多分区动态过滤安全、排序剥离与等值类保留）+ `sail-physical-optimizer` 187/187 + `sail-execution` 48/48（含 Protobuf 往返）全部通过。

---

## 1. 背景与动机

### 1.1 现状与痛点
我们在 Sail 中已经落地了两道大表 Join 防线：
1. **编译期自动 SMJ（`SelectLargeSortMergeJoin` + 25% 集群内存自动阈值）**：当左表估算字节数 `>= 25% × cluster_mem` 时自动切换为可落盘的 `SortMergeJoinExec`，再配合运行时 AQE `SMJ → BHJ` 对实际变小的表切回广播并剥离 `SortExec`。
2. **跨 Blocking Shuffle 分布式 Bloom Filter 剪枝**：在 Probe 大表写 Shuffle 前砍掉 75%–97% 无效行。

但这套组合拳仍存在一个**结构性盲区**：
- **编译期统计可能严重低估或缺失**：例如多层过滤/子查询/UDF/无统计 Parquet 外表，实际 Build 端可能有 15 GiB，但编译期估算只有 500 MiB（或 `Precision::Absent`），导致优化器仍然选择了 `HashJoinExec`。
- **DataFusion 56.0.0 的 `HashJoinExec` 尚不支持 Spill**：我们在 `datafusion-physical-plan-56.0.0/src/joins/hash_join/` 中确认，只有 `SortExec` 和 `GroupedHashAggregateStream` 实现了磁盘溢写；一旦 `HashJoinExec` 的 Build 端在执行期触发 `MemoryReservation::try_grow() -> Err(ResourcesExhausted)`，整个查询会直接失败（典型案例如 1 TB TPC-H SF1000 `q9` 在单机 Local 80 GiB `FairSpillPool` 下 `HashJoinInput[53]` OOM）。

### 1.2 设计目标与非目标
- **目标**：
  1. **热路径零回退（In-Memory Fast Path）**：当 Build 端放得进 `MemoryPool` 时，性能与原生 `HashJoinExec` 基本一致（不产生任何磁盘 I/O，不增加额外拷贝）。
  2. **OOM 无缝触发 Spill（Hybrid Grace Hash Join）**：当 `MemoryReservation::try_grow` 失败时，自动将 Build 端按二级 Hash 拆分为 `K` 个子分区，部分热桶留内存、其余冷桶刷盘；Probe 端单次流式扫描，命中内存桶直接输出结果，命中落盘桶写 Probe 临时文件；最后逐桶回读完成连接。
  3. **全 `JoinType` 语义精确一致**：与 DataFusion 原生 `HashJoinExec` 在所有边界条件下（NULL、`NullEquality`、空表、重复键、残余 `JoinFilter`）逐行结果 100% 一致。
  4. **倾斜防死循环**：若单个桶递归拆分后仍无法装入内存（例如极端单键倾斜），自动退化为对该单桶走外部排序 `SortMergeJoin` 或给出明确错误，绝不无限递归。
  5. **与 Sail 现有优化和平共存**：兼容 `FairSpillPool`、`SpillManager`、`RemoteExecutionCodec`（Protobuf 序列化）、AQE 和跨 Blocking Shuffle Bloom Filter。
- **非目标（Phase 1 不做）**：
  - 不在第一阶段改造 `PreparedHashJoinBuild`（跨 Task 共享哈希表仅针对 < 64 MiB–512 MiB 的小广播表，本就不会 OOM）。
  - 不强行在第一阶段支持 `PartitionMode::CollectLeft` 的全集群广播 Spill（Broadcast 超过内存预算应优先由 AQE 拦截不转广播，但 `CollectLeft` 算子本身可复用同一套单分区 Spill 状态机）。

---

## 2. 核心算法：Hybrid Grace Hash Join

### 2.1 为什么选 Hybrid Grace Hash Join 而不是纯外部排序？
| 维度 | Sort-Merge Join (SMJ) | Hybrid Grace Hash Join |
|---|---|---|
| 内存放得下时 | 仍需双侧 O(N log N) 排序（慢 2×） | **纯内存 HashJoin，零排序、零磁盘 I/O** |
| 略超内存时（如 1.3× 内存） | 两侧全量外部归并排序 | **仅将 ~30% 冷桶落盘，~70% 热桶直接内存完成（Hybrid 优势）** |
| 严重超内存时（如 5× 内存） | 两侧全量外排 | 按 `K=16` 分桶，每桶仅占 1/16 内存，逐桶重建小哈希表 |
| 实现复杂度 | DataFusion 已有 | 中高（需管理分桶状态机、外连接位图、递归防倾斜） |

### 2.2 四阶段状态机全景

```text
                        ┌─────────────────────────────────────────┐
                        │   State 0: InMemoryBuild (热路径)        │
                        │   正常收集 Build 批次 + 构建哈希表        │
                        └────────────────────┬────────────────────┘
                                             │
                   ┌─────────────────────────┴──────────────────────────┐
                   │ Build 完成且未超内存                                 │ try_grow() 返回 ResourcesExhausted!
                   ▼                                                    ▼
    ┌──────────────────────────────┐                     ┌─────────────────────────────────────────┐
    │ State 1A: InMemoryProbe      │                     │ State 1B: SpillBuild (二级 Hash 分桶)    │
    │ 100% 等价原生 HashJoinExec    │                     │ 1. 选取新 seed（≠ Shuffle seed）和 K=16 桶 │
    │ 流式扫右表 → 探测 → 输出      │                     │ 2. 将已有 Build 批次按 hash2 % K 分发到 K 桶│
    └──────────────────────────────┘                     │ 3. 选定 M 个热桶留内存，其余 K-M 个刷盘    │
                                                         │ 4. 继续读完剩余 Build 流，热桶留内存/冷桶刷盘│
                                                         └────────────────────┬────────────────────┘
                                                                              │ Build 流 EOF
                                                                              ▼
                                                         ┌─────────────────────────────────────────┐
                                                         │ State 2: HybridProbe (单次扫右表)        │
                                                         │ 1. 为 M 个内存热桶构建内存哈希表          │
                                                         │ 2. 流式读 Probe 批次，算同一个 hash2 % K │
                                                         │    ├─ 命中内存热桶 → 立即探测并 yield 输出│
                                                         │    └─ 命中落盘冷桶 i → 写入 probe_spill[i]│
                                                         │ 3. Probe 流 EOF → 释放热桶哈希表与内存    │
                                                         └────────────────────┬────────────────────┘
                                                                              │
                                                                              ▼
                                                         ┌─────────────────────────────────────────┐
                                                         │ State 3: ReplaySpilledBuckets (逐桶消化) │
                                                         │ 对每个落盘桶 i = 0..K-1：                │
                                                         │   若 probe_spill[i] 为空且非 Left/Full：  │
                                                         │     直接跳过！                            │
                                                         │   否则：递归执行子 Join(build[i], probe[i])│
                                                         │   ├─ 装得下内存 → 建小哈希表 → 扫 probe[i]│
                                                         │   └─ 仍 OOM → depth < MAX_DEPTH 时换新    │
                                                         │      seed 再拆 K 桶；超深度退化单桶 SMJ   │
                                                         └─────────────────────────────────────────┘
```

### 2.3 关键算法细节：二级 Hash 种子（防 Hash 碰撞！）
- **极其容易踩的坑**：分布式 `HashJoinExec(Partitioned)` 的输入已经被上游 `ShuffleWriteExec` 用 `hash(key, seed_0) % 64` 分过区了！如果 Spill 分桶复用了同一个 `seed_0`，那么所有落进当前分区的键的 `hash % 64` 全相等，取低位 bit 做 `hash % K` 会导致 **100% 的键全撞进同一个桶（0 拆分效果）**！
- **解法**：每一层递归深度 `depth` 使用独立混合种子 `seed = SPLITMIX_BASE.wrapping_add(depth as u64 * 0x9e37_79b9_7f4a_7c15)`（或取 `hash >> (depth * 8)` 的不同高位段），保证二级分桶与上游 Shuffle 完全正交。

---

## 3. 全 `JoinType` 语义矩阵与正确性保障

HashJoin Spill 最容易出隐蔽 Bug 的地方是**非 Inner Join（特别是 Left / Right / Full / Anti / Mark）**以及**残余 `JoinFilter`**。下面逐类给出精确语义不变式：

| JoinType | Build 侧（Left）空桶 | Probe 侧（Right）空桶 | 跨桶独立性 | 特殊状态需求 |
|---|---|---|---|---|
| **Inner** | 直接跳过该桶 | 直接跳过该桶 | 完全独立 | 无 |
| **Left (Outer)** | 直接跳过该桶 | **不能跳过**：必须输出 `build[i]` 所有行 + Right 填 NULL | 完全独立（每个 Left 行只属于 1 个桶） | 桶内维护 `visited_left_side: BooleanBufferBuilder`，桶结束时发射未匹配 Left 行 |
| **Right (Outer)** | **不能跳过**：必须输出 `probe[i]` 所有行 + Left 填 NULL | 直接跳过该桶 | 完全独立（每个 Right 行只属于 1 个桶） | 探测时未匹配 Right 行直接补 Left NULL 输出 |
| **Full (Outer)** | 输出 `probe[i]` + Left NULL | 输出 `build[i]` + Right NULL | 完全独立 | 同时满足 Left + Right 规则 |
| **LeftSemi** | 直接跳过 | 直接跳过 | 完全独立 | 桶内 `visited_left_side` 标记已匹配 Left 行，桶结束时发射（保证每行最多输出 1 次） |
| **LeftAnti** | 直接跳过 | **不能跳过**：输出 `build[i]` 全部行 | 完全独立 | 桶内 `visited_left_side` 标记已匹配 Left 行，桶结束时发射未匹配行 |
| **RightSemi** | 直接跳过 | 直接跳过 | 完全独立 | 探测命中即输出（注意 `JoinFilter` 下每个 Right 行最多输出 1 次） |
| **RightAnti** | **不能跳过**：输出 `probe[i]` 全部行 | 直接跳过 | 完全独立 | 探测全未命中（含 `JoinFilter`）才输出 Right 行 |

### 3.1 NULL Join Key 的精确处理
- **`NullEquality::NullEqualsNothing`（SQL 默认 `=`）**：
  - 含 NULL Key 的 Build 行永远不会匹配任何 Probe 行：
    - `Inner / Right / RightSemi / RightAnti`：Build 侧 NULL 行可直接丢弃（不占内存也不写盘）；
    - `Left / Full / LeftAnti`：Build 侧 NULL 行直接发射（Right 填 NULL），无需入桶！
  - 含 NULL Key 的 Probe 行永远不会匹配任何 Build 行：
    - `Inner / Left / LeftSemi / LeftAnti`：Probe 侧 NULL 行直接丢弃；
    - `Right / Full / RightAnti`：Probe 侧 NULL 行直接发射（Left 填 NULL），无需入桶！
- **`NullEquality::NullEqualsNull`（`IS NOT DISTINCT FROM`）**：
  - 将 NULL 映射为固定哨兵哈希值，正常入桶参与分桶与相等性比较。

### 3.2 残余 `JoinFilter`（如 `a.x = b.x AND a.y > b.y`）
- 因为所有 `a.x = b.x` 的行**保证落入同一个二级 Hash 桶**，所以残余 `JoinFilter` 在每个桶内独立求值的结果与全局求值 **100% 数学等价**！
- **唯一前提**：Build 桶与 Probe 桶落盘时，必须保留 `JoinFilter` 所需的全部列（即 `build_input.schema()` 和 `probe_input.schema()` 的完整列），不能提前丢弃。

---

## 4. 内存记账与 Spill 文件管理（防 Spill 期间二次 OOM！）

### 4.1 预留缓冲防「Spill 时自己 OOM」
在 `FairSpillPool` 下，如果等到 100% 内存耗尽才尝试分配 `K = 16` 个分桶写缓冲（`BatchCoalescer` / Arrow IPC 编码缓冲），缓冲分配本身就会再次触发 OOM！
- **解法（借鉴 DataFusion `SortExec` 的 `sort_spill_reservation_bytes` 模式）**：
  1. 算子启动时，提前向 `MemoryPool` 申请一小块独立的 **`spill_writer_reservation`**（例如 `min(pool_share * 5%, 16 MiB)`，按 `K` 个桶平分，每桶 `1 MiB` 写缓冲）。
  2. 主哈希表和 Build 批次使用独立的 **`build_reservation`**。
  3. 当 `build_reservation.try_grow(batch_bytes)` 失败时，我们手里**已经稳稳握着 `spill_writer_reservation`**，可以直接把内存里的 Build 批次按 `K` 桶切片并流式写入 `SpillManager`（每攒满 `1 MiB` 就 flush 一个 IPC batch 到磁盘并清空缓冲），随后调用 `build_reservation.shrink(...)` 立刻归还内存！

### 4.2 复用 DataFusion `SpillManager` 与磁盘格式
- 直接复用 DataFusion 内置的 `datafusion::physical_plan::spill::SpillManager`（自动尊重 Sail 配置的 `SAIL_RUNTIME__TEMPORARY_FILES__PATHS`、`MAX_SIZE` 磁盘限额，以及 `RefCountedTempFile` 在 `Drop` 时自动删文件，绝不泄漏临时文件）。
- 压缩格式：默认沿用 `SpillCompression::Lz4Frame`（高吞吐、低 CPU，压缩比 ~2.5×）。
- 内存预算自适应：
  - 保留多少个热桶 `M` 在内存？
    - 在首次触发 Spill 时，把内存里现有 Build 批次按 `K = 16` 拆分后，按内存剩余额度尽量保留 `M` 个最小桶在内存（至少释放 >= 50% 当前占用，若内存极紧则 `M = 0` 全部落盘），避免反复触发小规模 Spill 抖动。

### 4.3 倾斜桶递归保护（Termination Guarantee）
- 设置 `MAX_SPILL_DEPTH = 4`（4 层 16 路拆分理论可把数据打散到 `16^4 = 65,536` 桶）。
- **单键倾斜检测**：如果在某层拆分后，超过 90% 的行依然落入同一个桶（说明存在超高频单 Join Key，继续换 Hash 种子拆分毫无意义）：
  - 直接停止递归，对该单桶启用 **Fallback 路径**：
    - `Inner / Left / Right / Full`：对当前单桶的 `(build_spill[i], probe_spill[i])` 直接构造一个单分区 `SortExec` + `SortMergeJoinExec`（复用 DataFusion 原生可落盘外排 SMJ，保证 100% 不 OOM 且结果精确！）；
    - 若单键倾斜大到连单键多对多笛卡尔积输出都巨大，SMJ 依然可以流式逐批吐出，内存恒定 O(1)。

---

## 5. 与 Sail 架构的集成方案

### 5.1 算子落点与透明替换策略
有两个集成方案可选：
- **方案 A（推荐，非侵入式封装）**：在 `crates/sail-physical-plan/src/spillable_hash_join.rs` 实现 `SpillableHashJoinExec`，并在 `sail-physical-optimizer` 中由一条轻量规则（紧接在 `JoinSelection` 之后）按配置开关将符合条件的 `HashJoinExec(Partitioned)` 替换为 `SpillableHashJoinExec`（或在 `SelectLargeSortMergeJoin` 之前/替代之）。
  - **优点**：完全不 fork DataFusion 源码，升级 DataFusion 57/58 零冲突；且未触发 Spill 时内部直接委托或复用同一套 `HashMap` 探测内核。
  - **热路径零开销设计**：`SpillableHashJoinExec` 内部保留 `inner: Arc<HashJoinExec>` 语义参数（`on`, `filter`, `join_type`, `projection`, `null_equality`, `mode`），在 `RemoteExecutionCodec` 新增 1 个 `SpillableHashJoinExecNode`（复用现有 `HashJoinExec` 的编码字段）。
- **方案 B（直接给上游 DataFusion 提 PR）**：直接改 DataFusion `HashJoinExec` 的 `HashJoinStream`。工程周期长、需要上游维护者排期，不适合我们快速在 Sail 上验证收益，但方案 A 验证成熟后可以直接把核心状态机移植贡献给上游 DataFusion！

### 5.2 与 Sail 现有特性的交互核对
1. **AQE（`adaptive.rs`）**：
   - `find_partitioned_join` 同步识别 `SpillableHashJoinExec`，支持运行时发现小表转 Broadcast `HashJoinExec(CollectLeft)` 以及 Skew Join 拆片！
2. **跨 Blocking Shuffle 分布式 Bloom Filter（第 14 节）**：
   - `plan_blocking_semi_join_filters` 同步识别 `SpillableHashJoinExec`（只需在 `apply` 里多加 1 个 `downcast_ref` 分支），完美兼容！
3. **动态过滤（`DynamicFilterPhysicalExpr`）**：
   - In-memory fast path 照常更新 Min/Max 动态过滤；一旦进入 Spill 路径，立即对旧版 `DynamicFilterPhysicalExpr` 调用 `mark_complete()`（退化为 `lit(true)`），绝不阻塞消费端。
4. **Metrics 观测**：
   - 暴露标准 DataFusion `ExecutionPlan::metrics()`：`spill_count`、`spilled_bytes`、`spilled_rows`、`peak_mem_used`、`max_spill_depth`、`fallback_smj_buckets`，方便在日志和压测中精准量化 Spill 触发次数与落盘量。

---

## 6. 分阶段实施路线与验证计划

### Phase 1：核心 Hybrid Grace Hash Join（Inner / Left / LeftSemi / RightSemi）
- 实现 `SpillableHashJoinExec` + 4 阶段状态机 + `SpillManager` 落盘 + 二级 Hash 种子 + 单键倾斜 SMJ Fallback。
- 单元测试（遵循强制回归测试规范）：
  1. **零 Spill 热路径**：大内存池下验证 `spill_count == 0` 且逐行结果与 `HashJoinExec` 100% 一致；
  2. **紧内存池强制 Spill**：极小 `FairSpillPool`（如 `512 KiB`）下，`HashJoinExec` 必然报 `ResourcesExhausted`，而 `SpillableHashJoinExec` 触发 `spill_count > 0` 并输出逐行完全一致的结果；
  3. **多级递归 + 极端单键倾斜 Fallback**：95% 相同 Key + 紧内存池，验证不会死循环、正确触发单桶 SMJ Fallback；
  4. **残余 `JoinFilter` + NULL Key + 空表 + 投影列重排** 全组合差分测试（对比原生 `HashJoinExec`）。

### Phase 2：补齐 Outer / Anti / Mark 全 `JoinType` + `RemoteExecutionCodec`
- 补齐 `Right` / `Full` / `LeftAnti` / `RightAnti` / `LeftMark` 的 `visited_left_side` 桶内状态机；
- 注册 `SpillableHashJoinExecNode` Protobuf 编解码、AQE `adaptive.rs` 识别、`plan_blocking_semi_join_filters` 识别。

### Phase 3：1 TB SF1000 & TPC-DS SF100 端到端验证
- **核心验收靶子 1**：1 TB TPC-H SF1000 **`q9` 单机 Local（80 GiB `FairSpillPool`）**——此前必 OOM 失败，开启 `SpillableHashJoinExec` 后 **0 OOM 跑通**！
- **核心验收靶子 2**：TPC-DS SF100 99/99 全部通过，0 行数偏差，且热路径（不触发 Spill 时）总耗时无回归（< 3%）。
- **核心验收靶子 3**：1 TB TPC-H SF1000 集群 64 GiB MemoryMax 下，即使把 `Auto-SMJ` 关闭也 0 OOM 稳过。

---

## 7. 开放决策点（供 Review 确认）

1. **与 `Auto-SMJ` 的默认关系**：
   - **选项 A（推荐）**：`SpillableHashJoinExec` 上线稳定后作为**默认安全网**（平时走纯内存 HashJoin，OOM 自动 Spill），`SelectLargeSortMergeJoin` 保留为可选显式配置或提高自动阈值（例如从 25% 提到 50%），避免中等大表误切 SMJ 付出无谓排序开销。
   - **选项 B**：两者同时开启，25% 以上已知超大表直接 SMJ，25% 以下统计失准的由 `SpillableHashJoinExec` 兜底。
2. **Phase 1 优先范围**：先落地 `Inner / Left / LeftSemi / RightSemi`（覆盖 TPC-H 22/22 和 TPC-DS 90%+ 重 Join）验证 SF1000 `q9` 0 OOM，再在 Phase 2 补全 `Right / Full / Anti`？
