# Sail 近期 PR 与性能优化全景深度解析（技术博客 / Kindle 阅读版）

> 本文面向希望**不翻原始 `git diff` 就能彻底读懂每一项优化的设计动机、前置背景、核心代码改动、组件协作流程与实测收益**的读者，将截至 2026-12-19 在 `warrenzhu25/sail` 上保留推进的 14 项核心 PR 与分布式性能优化整理成一篇自洽的技术长文（已移除确定不合入上游的 CRC32 帧头 / `sail-cache` TTL / Delta Lake `.files` 三项）。每一项均附带**带内联中文注释的核心代码 `diff`**，并经过跨模型（Gemini 4 Neon / Claude Opus 5.5）逐行对照源码交叉验证。
>
> 相关深度架构背景文档：
> - `docs/research/shuffle_and_aqe_architecture_deep_dive.md`
> - GitHub 在线阅读：`https://github.com/warrenzhu25/sail/blob/dev/docs/research/shuffle_and_aqe_architecture_deep_dive.md`

---

## 第零章：阅读前置——Sail 分布式执行引擎与优化器核心概念全景

在深入每个 PR 的故事之前，先把贯穿全文的 **4 条主干流水线与核心术语** 讲清楚。读完这一章，后面每一节里出现的 `Slot`、`Blocking Merge Stage`、`TaskRegion`、`EnsureRequirements`、`MemoryReservation` 都会一目了然。

### 0.1 一条 SQL 在 Sail 里的完整生命周期

```text
SQL / Spark Connect 请求
  │
  ▼
[1. 物理优化流水线 (crates/sail-physical-optimizer/src/lib.rs)]
  OutputRequirements(add)
    → AggregateStatistics → EliminateConstantJoin
    → JoinReorder                ◀── PR 4：DP 多表重排，扩展支持 SortMergeJoinExec
    → JoinSelection              ◀── 决定小表走 Broadcast(CollectLeft) 还是 Partitioned
    → SelectSemiJoinBuildSide    ◀── 为 Semi/Anti Join 选小端做 Build
    → SelectLargeSortMergeJoin   ◀── PR 8：超大 Partitioned HashJoin 自动切可落盘 SMJ
    → FilterPushdown             ◀── 把过滤条件与 HashJoin 动态过滤器下推到 ParquetScan
    → OffsetSafeRequirements     ◀── 包装 EnsureRequirements：自动插入 RepartitionExec + SortExec
    → OptimizeScanPartitions → CombinePartialFinalAggregate → ContextSafeProjectionPushdown ...
  │
  ▼
[2. 分布式图切分 (JobGraph::try_new)]
  把单机物理计划在 Shuffle 边界切成多个 Stage，按拓扑序排列（上游 Stage 编号 < 下游）
  │
  ▼
[3. 调度拓扑构建 (JobTopology::try_new_with_dependencies)]
  把 Pipelined（流式直连）的 Stage 合并成 TaskRegion；Blocking（落盘阻塞）边界切开不同 Region
  │
  ▼
[4. Driver 调度 & AQE 运行时改写 (JobScheduler + adaptive.rs + DynamicFilterCoordinator)]
  按 Region 依赖把 Task 分发给 Worker 的空闲 Slot；
  Blocking Stage 完成后，AQE 根据真实 Shuffle 字节数动态合并分区 / 转 Broadcast / 拆数据倾斜
  │
  ▼
[5. Worker 任务执行 (TaskRunnerActor + preparation.rs + StorageStreamManager)]
  反序列化物理计划 → 挂接 ShuffleRead/Write & 共享哈希表/广播缓存 → 流式拉取/写出 Arrow RecordBatch
```

### 0.2 关键术语通俗词典

- **Worker 与 Slot（任务槽位）**：
  - 一个 **Worker** 是一个独立的执行进程（例如 4 个 Worker 进程组成集群）。
  - **Slot（`worker_task_slots`）** 是单个 Worker 允许同时运行的并发 Task 上限（例如 `4 Workers × 256 Slots = 1024 总槽位`）。
  - **为什么 Slot 很关键？** 除了控制并发度，Sail 的 AQE（自适应查询执行）默认会参考集群总槽位数计算 `adaptive_coalesce_min_partitions`（防止把分区合得太少导致集群空转）。第 6 节的 AQE 回归就是因为高 Slot 配置导致 `min_partitions` 过大、分区合并不动却强行转广播。
- **Stage、Partition、Task 与 Channel**：
  - **Stage**：不含 Shuffle 边界的一段物理算子树（例如一次 Parquet 扫描 + 过滤）。
  - **Partition（分区）**：一个 Stage 并行切片的份数（如 64 分区）；每个分区对应一个实际调度运行的 **Task**。
  - **Channel（输出通道）**：Task 写出 Shuffle 数据时按 Hash/Range 路由到的下游目标分区号（例如 64 个输出 channel）。
- **Flight Shuffle（流式网络） vs Storage Shuffle（落盘对象存储 + Blocking Merge Stage）**：
  - **Flight Shuffle（`OutputMode::Pipelined`）**：上游 Task 直接通过 Arrow Flight gRPC 把数据推给下游 Task，上下游**并发流水线运行**，延迟低，但一旦中途失败难以局部重试，也无法提前知道 Shuffle 总大小。
  - **Storage Shuffle（`OutputMode::Blocking`）**：上游把 Arrow IPC 数据写入本地盘或 S3/GCS。为了避免 `M × N` 小文件爆炸，Sail 会在 Scan/ShuffleWrite Stage 与下游 Join Stage 之间自动插入一层 **`OutputMode::Blocking` 的 Merge Stage**（把同分区的多路输出合并成大小受控的 `part-*.arrow` 文件）。
  - **Blocking Merge Stage 的双刃剑**：它把上游和下游彻底隔开——优点是等它落盘完后，Driver 拿到了每个分区的**精确字节数**，从而解锁了 AQE（第 6、8、13 节）；缺点是下游 Join 在上游大表扫完前根本无法启动，导致旧版「下游反推上游」的 Dynamic Filter 彻底失效（第 14 节专门攻克了这个问题）。
- **TaskRegion（任务调度区域）**：
  - `JobTopology` 把所有通过 `Pipelined` 边相连的 Stage 归为同一个 **TaskRegion**（必须同时启动才能流式互传数据），而 `Blocking` 边把上下游切进不同 Region，形成严格先后执行的 DAG。
- **`MemoryPool` / `MemoryReservation` 与 Spill（落盘溢写）**：
  - DataFusion 用 `MemoryPool`（如 `FairSpillPool`）为集群内所有算子记账：算子申请内存前必须先通过 `MemoryReservation::try_resize` 预留额度。额度不足时，支持 Spill 的算子（如 `SortExec`、`ExternalSorter`）会把内存数据溢写到临时磁盘目录，避免被 Linux OS OOM Killer 直接杀掉整个 Worker 进程。

---

## 全景状态总览（更新至 2026-12-22）

| 编号 | 主题 | 状态 | 分支 / Commit / PR | 改动规模 |
|---|---|---|---|---|
| **1** | Storage Shuffle 写缓冲纳入 `MemoryPool` | **已发 PR（CI 全绿 + Copilot 🟢 Approval）** | `lakehq/sail#3323` (`10fbc61`) | 1 file, `+326 / -29` |
| **2** | Storage Shuffle 流式读写（Multipart + `StreamDecoder`） | **已发 PR（三模型瘦身，CI 全绿）** | `lakehq/sail#3360` (`f7218211`) | 1 file, `+1005 / -105` |
| **3** | Worker 级 Storage Broadcast Cache | **已发 PR（三模型瘦身，CI 全绿）** | `lakehq/sail#3375` (`0ab6e00f`) | 5 files, `+571 / -5` |
| **4** | `PushLeftSemiLeftAntiThroughJoin`（攻克 SF1000 Q18） | **已发 PR（16/16 CI 全绿）** | `lakehq/sail#3376` (`ce76a69d`) | 17 files（含全量 snapshot 刷新） |
| **5** | 超大 Partitioned Join 自动切 SMJ（`SelectLargeSortMergeJoin`） | **已发 PR（三模型瘦身，CI 全绿）** | `lakehq/sail#3381` (`03231f0c`) | 5 files, `+653` |
| **6** | `SpillableHashJoinExec`：可落盘 Grace Hash Join + SMJ 倾斜兜底 | **已发 PR（三模型瘦身，CI 全绿）** | `lakehq/sail#3382` (`a7d2301d`) | 11 files, `+1751` |
| **7** | Worker 级共享 `PreparedHashJoinBuild` | **已发 PR（三模型瘦身，CI 全绿）** | `lakehq/sail#3383` (`6a9b3591`) | 20 files, `+1072 / -9` |
| **8** | `join_reorder` 支持 `SortMergeJoinExec` | **已发 PR（三模型瘦身，CI 全绿）** | `lakehq/sail#3384` (`d40e29b7`) | 3 files, `+443 / -132` |
| **9** | **分布式 CTE/子查询 Blocking Stage 复用（含 Q15 匿名别名修复）** | **本地独立分支就绪（未 push）** | `pr/reuse-blocking-shuffle-stage` (`948ba9e4`) | Q15 `196.8s → 99.9s` (**1.97×**) |
| **10** | **`ReuseSemiJoinAggregate` 消除自连接重扫** | **Claude 复核加固，本地独立分支就绪（未 push）** | `pr/reuse-semi-join-aggregate` (`c16b8ec0`) | Q18 `179.2s → 117.1s` (**-62.1s**) |
| **11** | **`PushDownProjectionExpressionsThroughJoin` 减宽/降基数下推** | **Claude 复核加固，本地独立分支就绪（未 push）** | `pr/push-down-projection-expr` (`83445cd1`) | Q9 `277.9s → 253.7s` (**-24.2s**) |
| **12** | **`InferEquijoinConstantFilters` 等值连接常量过滤推导** | **Claude 复核加固，本地独立分支就绪（未 push）** | `pr/infer-join-filters` (`99748a9a`) | 2 files, `+574`；TPC-DS 99q `532s → 417s` |
| **13** | **小表字符串等值选择性估计** | **本地独立分支就绪（未 push）** | `pr/small-table-string-selectivity` (`1dc17ce2`) | 改善小维度表 Join 顺序选择 |
| **14** | **延迟 `EnsureCooperative` 至物理优化末尾** | **本地独立分支就绪（未 push）** | `pr/defer-ensure-cooperative` (`abd25459`) | 避免包装层阻断物理规则匹配 |
| **15** | **单 Worker 内存自动推导 SMJ 阈值（Hybrid Option C）** | **三模型复核就绪（依赖 #3381，未 push）** | `pr/auto-smj-threshold` (`d0579e28`) | 5 files, `+292 / -27` |
| **16** | 跨 Blocking Shuffle 分布式 Semi-Join Bloom Filter + `ParquetSource` 下推 + 外连接穿透 | **保留在 `dev`**（含 `21e942f2` 外连接保留侧穿透） | `ca34e670` → `a05ec43c` → `06bceecd` → `21e942f2` | SF1000 `q17 -52.6%`；TPC-DS `q80 7.76×` / `q78 2.60×` |
| **17** | AQE 运行时自适配（`SMJ ↔ HJ` 双向切换 + Build/Probe 翻转 + `SMJ → BHJ` + 槽位封顶） | **保留在 `dev`**（2,945 行 `adaptive.rs` 底座，待与上游对齐 RFC） | `9206e334` → `4ade70ac` → `5741cb3d` → `6932928e` | TPC-DS 99q `-21.9%`；Q18 Stage 8 `4.5 GB → 345 KB` |

### 上游可提交性分级（维护者视角需求体检）

对照 `lakehq/sail` Open Issues 与维护者公开方向，将保留的本地独立 PR 分支按「上游接受度 & 收益」分为两档：

- **第一档（真实硬需求 / 高收益 / 零或极低配置成本，优先发）**：
  - **PR 9**（`pr/storage-shuffle-streaming-io`）：直接命中上游 **Issue #2987** + `@linhr` 提出的 streaming shuffle 路线图；零新配置、纯标准 Arrow IPC、1 TB 峰值 RSS 降 ~37%。
  - **PR 7**（`pr/storage-shuffle-broadcast-cache`）：纯内部性能优化、零新配置，直接消除同 Worker 多 Task 重复 `LIST/GET`（呼应 **Issue #3083**）。
  - **PR 6**（`pr/shared-prepared-hash-join-build`）：硬核性能优化（TPC-DS SF100 真实触发 83 次），消除同 Worker 重复构建广播哈希表，已 rebase 到最新 `upstream/main` 并经 Claude 复核。
  - **Q18 逻辑优化**（`pr/push-down-semi-anti-join`）：对标 Spark Catalyst 经典规则，2 个文件零配置，将 1 TB TPC-H Q18 从 600s 超时拉进 281s。
- **第二档（合理补缺 / 较大架构特性，挑着发或先讨论）**：
  - **PR 4**（`pr/join-reorder-smj-rebase`）：修补 `prefer_hash_join = false` 时 `join_reorder` 失效的缺口，零新配置。
  - **`SpillableHashJoinExec`**（`pr/spillable-hash-join`）：1 TB Q9 峰值内存降 >10×（80 GiB OOM → 7.34 GiB 通过），上游分支默认关闭（`default: "false"`）确保零侵入。
  - **PR 8**（`pr/select-large-sort-merge-join`）：新增用户配置项且依赖静态估算，建议留本地 `dev` 或先开 Issue 讨论。

---

## 第一部分：已提交到上游 `lakehq/sail` 的 PR

### 1. PR #3323：Storage Shuffle 写缓冲纳入 DataFusion `MemoryPool`

- **PR 链接**：`https://github.com/lakehq/sail/pull/3323`
- **分支 / Commit**：`pr/storage-shuffle-memory-pool`（`10fbc61`, 基于 `upstream/main` `fa5bf37`）
- **最新状态（2026-12-16）**：**18/18 CI Checks 全绿通过**（Rust Lint/Build/Tests、Spark 3.5.9 & 4.3.0、Python 4.1.4/4.2.1/4.3.0、Docs、Codecov），**Copilot 复审给出 🟢 Approval recommended（0 open issues）**。
- **改动文件与行数**：
  - `crates/sail-execution/src/stream/storage/core.rs`：**`+326 / -29`**（核心实现 ~75 行 + 回归单测 ~250 行）

#### 先听一个 2 分钟的故事（假设听众完全不懂 Sail / DataFusion）

> **一句话定位**：给“绕开账本偷偷花内存”的 Shuffle 写缓冲区补上记账，防止进程悄悄吃光内存被 Linux OOM Killer 一刀秒杀。

1. **前置背景：什么是 Shuffle 写缓冲 & `MemoryPool`？**
   - 分布式计算做完过滤或聚合后，需要把数据按分区重新洗牌（Shuffle）发给下一阶段。在 Storage Shuffle 模式下，Worker 会把中间结果先攒在内存里的字节数组（`Vec<u8>`）里，攒够 128 MiB 再整块写到 S3/本地盘。
   - 为了防止机器内存爆掉，引擎里有一本“全进程统一内存账本”（`MemoryPool`）：任何算子要占内存，必须先向账本“申请额度”（`MemoryReservation`）；账本说没钱了，算子就该主动把数据落盘（Spill），而不是硬撑到被操作系统直接杀掉。
2. **问题出在哪？（64 个部门偷偷用私房钱）**
   - 之前 Storage Shuffle 的写缓冲**压根没接入这本账本**！一个 Task 同时开 64 个输出通道往外写，每个通道悄悄攒几十 MB，整个进程瞬间多出好几个 GB 的“黑户内存”。账本还以为内存很宽裕，结果 Linux 内核直接弹出 OOM Killer 把整个 Worker 进程干掉了。
3. **怎么修的？**
   - 给每个 `StorageStreamSink` 绑定一个专属的记账凭证 `MemoryReservation`：每写入一批数据，按底层的 `Vec::capacity()`（真实占用的堆空间，而不是 `len()`）向账本更新额度；连最后写完文件尾标（`finish()` 可能触发 `Vec` 倍增扩容）的那一步也严格记账；一旦超限或出错/取消，立刻清空缓冲并把额度归零。

> **面试 30 秒口述版（STAR）**：
> “我们在高并发 Storage Shuffle 场景下遇到 Worker 无预警被 OS OOM Kill。排查发现 Shuffle 写端的内存缓冲 `Vec<u8>` 没有向 DataFusion 的 `MemoryPool` 记账，64 路并发写会在账本不知情下吃掉数 GB 堆内存。我把写缓冲全面接入 `MemoryReservation`，按 `Vec::capacity()` 精确记账并在 `write`、`finish()` 扩容以及异常/Drop 路径上做到零泄漏释放。PR #3323 已通过 18/18 CI 检查并获 Copilot Approval。”

#### 修复前 vs 修复后：核心代码改动精讲
**修复前**：`StorageStreamSink` 直接把 Arrow IPC `StreamWriter<Vec<u8>>` 写进裸内存缓冲区，写满 `max_file_size`（默认 128 MiB）后一次性 `store.put()`，整个过程完全绕过 `MemoryPool`。

**修复后**（核心数据流）：
```text
StorageStreamManager::create_stream()
  └─ 向 context.memory_pool() 注册 MemoryConsumer("StorageStreamSink[partition:channel]")
  └─ 拿到 MemoryReservation 注入 StorageStreamSink
       │
       ├─ write(batch):
       │    1. 懒初始化 StreamWriter<Vec<u8>>（空流不占任何内存）
       │    2. writer.write(batch) 编码到内部 Vec<u8>
       │    3. reservation.try_resize(writer.get_ref().capacity())  ◀── 按 capacity() 而非 len() 记账
       │       └─ 超限时立即 clear_buffer() + reservation.free() 并返回 ResourcesExhausted
       │
       └─ flush_file():
            1. writer.finish() 写入 Arrow IPC EOS 尾标
            2. bytes = writer.into_inner()
            3. reservation.try_resize(bytes.capacity())  ◀── Copilot 复核补齐：finish() 扩容也严格记账
            4. store.put(path, bytes) → 成功后 reservation.free()
            (abort / Drop / 任意错误均统一走 clear_buffer() 归零预留，绝不泄漏)
```

**核心代码 Diff 精读（`crates/sail-execution/src/stream/storage/core.rs`）**：
```diff
 impl StorageStreamSink {
     async fn write(&mut self, batch: RecordBatch) -> Result<()> {
         writer.write(&batch)?;
+        // ◀── 关键：按 Vec::capacity() 而非 len() 记账，真实反映倍增扩容后的堆内存
+        if let Err(error) = self.reservation.try_resize(writer.get_ref().capacity()) {
+            self.clear_buffer(); // ◀── 失败立即清空缓冲并 free()，避免半残泄漏
+            return Err(error);
+        }
     }

     async fn flush_file(&mut self) -> Result<()> {
         let bytes = writer.into_inner()?; // ◀── finish() 追加 IPC EOS 尾标可能触发 Vec 再次扩容
+        if let Err(error) = self.reservation.try_resize(bytes.capacity()) {
+            drop(bytes);
+            self.reservation.free();
+            return Err(error);
+        }
         self.store.put(&path, PutPayload::from(bytes)).await?;
+        self.reservation.free(); // ◀── 落盘后归零预留
     }
 }
```

#### 双模型交叉验证发现了什么
使用双模型独立 Review 后，修掉了 3 个容易漏掉的细节：
- 原先按 `buffer.len()` 记账，低估了 `Vec` 倍增扩容的真实堆内存，改为按 `buffer.capacity()` 记账；
- 抽出 `clear_buffer()` 统一管理失败/abort/flush 后的缓冲清理与 reservation 释放；
- `MemoryConsumer` 命名细化为 `StorageStreamSink[{partition}:{channel}]`，方便 OOM 报错日志定位具体任务和 channel。

#### 怎么测试的
- `cargo test -p sail-execution stream::storage`：**5/5 passed**
- `cargo clippy --no-deps -p sail-execution --tests -- -D warnings`：**0 warnings**
- **2026-12-16 PR Review 跟进（`10fbc61`）**：响应 Copilot 评论——`writer.finish()` 追加 Arrow IPC EOS 标记时若 `Vec` 满载会触发扩容，在 `writer.into_inner()` 之后、`put()` 之前补充 `self.reservation.try_resize(bytes.capacity())`（失败时显式 `drop(bytes)` 并 `free()`），新增回归测试 `flush_updates_reservation_when_finish_reallocates_buffer`。
- 覆盖场景：正常缓冲与 flush 后归零、`finish()` 扩容触达上限拒绝并释放、`tight_pool` 触发 `ResourcesExhausted`、`tiny_pool` 首次写入即拒绝、`abort()` 释放、未 `commit()` 直接 `drop` 释放、空流 `commit()`。

#### 风险与缓解
- **风险 1（配置偏小的集群更容易触发 `ResourcesExhausted`）**：以前未记账时靠 OS 兜底，现在严格走 `MemoryPool`，如果用户把 `memory_pool` 设得极小同时 `max_file_size` 很大，可能比以前更早报 OOM 错误。
  - **缓解**：这是正确且期望的行为（比被 OS OOM Kill 强得多），且报错信息明确指出 `StorageStreamSink[p:c]`，便于调大内存池或调小 `max_file_size`。
- **风险 2（`try_resize` 发生在 `writer.write` 之后）**：单次极大 batch 在扩容瞬间会短暂超出 pool 才被 `try_resize` 拦截。
  - **缓解**：Arrow IPC `StreamWriter` 无法在编码前精确预知压缩后字节数，事后按 `capacity()` 立即检查并在失败时 `clear_buffer()` 释放，已符合 DataFusion 各大算子的惯用模式。

---

## 第二部分：本地已完成双模型交叉验证与单测、待确认发 PR

### 4. PR 4：`join_reorder` 支持 `SortMergeJoinExec`

- **本地分支 / Commit**：`pr/join-reorder-smj-rebase` (`8ca6d3e`, 基于 `upstream/main` `fa5bf37`)
- **改动文件与行数**：
  - `crates/sail-physical-optimizer/src/join_reorder/builder.rs`：**`+178 / -66`**
  - `crates/sail-physical-optimizer/src/join_reorder/mod.rs`：**`+228 / -5`**
  - `crates/sail-physical-optimizer/src/join_reorder/reconstructor.rs`：**`+41 / -13`**
  - 合计：3 files, **`+447 / -84`**

#### 先听一个 2 分钟的故事（假设听众完全不懂 Sail / DataFusion）

> **一句话定位**：多表 Join 时，先把小表连起来再连大表能快几十倍；但以前 Sail 的“自动排兵布阵”优化器只认识 HashJoin，一遇到 SortMergeJoin 就直接罢工。

1. **前置背景：什么是 Join Reorder（多表连接重排）？**
   - 假设 SQL 要连 5 张表：A（10 亿行）⋈ B（10 亿行）⋈ C（100 行）。如果傻傻按 SQL 书写顺序先算 A ⋈ B，中间结果可能膨胀到几十亿行；但如果优化器用动态规划（DP）重新排个顺序，先算 A ⋈ C，结果瞬间缩成 100 行，再连 B 就快如闪电。
2. **问题出在哪？（导航软件只认识汽车，不认识货车）**
   - 数据库里 Join 有两种常见做法：**HashJoin**（建内存哈希表，快但大表容易爆内存）和 **SortMergeJoin（SMJ）**（先排序再归并，支持落盘不爆内存）。
   - Sail 的 DP 重排优化器（`join_reorder`）之前写死只识别 `HashJoinExec`。一旦用户为了防 OOM 关闭了 `prefer_hash_join = false`（让引擎改用 SMJ），重排优化器看到 `SortMergeJoinExec` 就当成“不认识的黑盒”，直接放弃重排——5 张表按原始烂顺序硬跑，性能惨不忍睹！
3. **怎么修的？**
   - 让构图器同时识别 `Inner` 类型的 `HashJoinExec` 和 `SortMergeJoinExec`（并严格保留列投影映射 `projection`，防列错位）；排完最优顺序重建计划时，如果用户设了 `prefer_hash_join = false`，就老老实实重建成 `SortMergeJoinExec`（绝不偷偷改回易 OOM 的 HashJoin），再交给下游规则自动插排序。

> **面试 30 秒口述版（STAR）**：
> “Sail 的基于代价的 DP Join Reorder 之前只支持 `HashJoinExec`，导致用户在防 OOM 切换成 `SortMergeJoinExec` 后多表重排完全失效。我扩展了 Join Graph 构建器和计划重建器以原生支持 `Inner` SMJ，并在双模型 Review 中修复了子 SMJ 带 `projection` 时列索引错位、以及重建时违背 `prefer_hash_join=false` 的两个严重缺陷，120/120 单测全绿。”

#### 所处优化流水线位置 & 核心代码改动精讲
在 `crates/sail-physical-optimizer/src/lib.rs` 的物理优化流水线中：
```text
EliminateConstantJoin → [JoinReorder (本 PR)] → JoinSelection → SelectLargeSortMergeJoin → FilterPushdown → OffsetSafeRequirements(插 Repartition + Sort)
```
- **上游是谁**：逻辑计划刚翻译成物理计划，当用户关闭 `prefer_hash_join = false` 时，多表 Join 树里的算子已经是 `SortMergeJoinExec`。
- **修复前**：`GraphBuilder` 只 `downcast_ref::<HashJoinExec>()`，遇到 `SortMergeJoinExec` 就当成不透明叶子节点直接停下，整棵多表 Join 树完全不重排。
- **修复后（3 个文件协同）**：
  1. **`builder.rs`**：抽出公共 `visit_equi_join(...)`，同时提取 `HashJoinExec(Inner)` 与 `SortMergeJoinExec(Inner)` 加入 DP Join Graph；关键是**透传 `join_plan.projection.as_deref()`**（还原列投影重排映射，防止上层列索引错位）；非 Inner SMJ（Left/Right/Full）保持作为安全边界不动。
  2. **`mod.rs` & `reconstructor.rs`**：根据配置计算 `use_sort_merge_join = !prefer_hash_join && target_partitions > 1 && repartition_joins` 传给 `PlanReconstructor`。DP 算出最优连接顺序后：
     - `use_sort_merge_join == false` → 重建为 `HashJoinExec`；
     - `use_sort_merge_join == true` → 重建为 `SortMergeJoinExec`（尊重用户配置，不悄悄改回易 OOM 的 HashJoin）。
- **下游怎么接力**：`PlanReconstructor` 重建出的 `SortMergeJoinExec` 暂不带 `SortExec`；流经后面的 `OffsetSafeRequirements`（包装 `EnforceDistribution` + `EnforceSorting`）时，会自动为新的 SMJ 补齐 Hash `RepartitionExec` 和双侧 `SortExec`。

**核心代码 Diff 精读（`crates/sail-physical-optimizer/src/join_reorder/reconstructor.rs`）**：
```diff
-        let join_plan = Arc::new(HashJoinExec::try_new(
-            left_plan, right_plan, on_conditions, join_filter,
-            &join_type, projection.clone(), PartitionMode::Auto, null_equality, false,
-        )?);
+        // ◀── 当 prefer_hash_join=false 时按原意重建 SortMergeJoinExec，不再偷偷改回 HashJoin
+        let join_plan: Arc<dyn ExecutionPlan> = if self.use_sort_merge_join {
+            let sort_options = vec![SortOptions::default(); on_conditions.len()];
+            let mut smj = SortMergeJoinExec::try_new(
+                left_plan, right_plan, on_conditions, join_filter,
+                join_type, sort_options, null_equality,
+            )?;
+            if let Some(proj) = projection.clone() {
+                smj = smj.with_projection(proj)?; // ◀── 严格保留列投影映射（Claude 复核 Blocker 修复）
+            }
+            Arc::new(smj)
+        } else {
+            Arc::new(HashJoinExec::try_new(
+                left_plan, right_plan, on_conditions, join_filter,
+                &join_type, projection.clone(), PartitionMode::Auto, null_equality, false,
+            )?)
+        };
```

#### 双模型交叉验证发现了什么
双模型一致捕获了 **2 个 Blocker 级 Bug**（非常关键！）：
- **Blocker 1（列映射错乱 / Silent Corruption）**：初版提取 `SortMergeJoinExec` 时把 `projection` 参数硬编码成了 `None`！如果子 `SortMergeJoinExec` 带有列投影重排（如 `[2, 0]`），上层 Join 的列索引会映射到完全错误的列。现已改为传递 `join_plan.projection.as_deref()`，并补充回归测试 `test_projected_child_sort_merge_join_maps_columns_correctly`。
- **Blocker 2（违背 `prefer_hash_join = false`）**：初版 `PlanReconstructor` 无条件输出 `HashJoinExec`，即使用户显式要求 SMJ 也会被悄悄改回 HashJoin（可能导致大表 OOM）。现已改为 `prefer_hash_join = false` 时重建 `SortMergeJoinExec`，并补充回归测试 `test_all_sort_merge_join_preserves_smj_when_prefer_hash_join_false`。

#### 怎么测试的
- `cargo test -p sail-physical-optimizer join_reorder`：**120/120 passed**
- `cargo clippy -p sail-physical-optimizer --tests -- -D warnings`：**0 warnings**
- 新增测试涵盖：SMJ 图提取、非 Inner SMJ 边界保留、多路 SMJ 重排、`prefer_hash_join = false` 保 SMJ、带 `projection` 的子 SMJ 列映射。

#### 风险与缓解
- **风险 1（重建后的 `SortMergeJoinExec` 缺少 `SortExec`）**：`PlanReconstructor` 重建出的 `SortMergeJoinExec` 本身不直接插入 `SortExec`。
  - **缓解**：在 DataFusion 56 / Sail 的物理优化流水线中，`JoinReorder` 位于 `EnsureRequirements`（由 `OffsetSafeRequirements` 包装）之前，后续规则会自动为新的 `SortMergeJoinExec` 补齐所需的重分区与 `SortExec`。
- **风险 2（`JoinReorder` 位于 `JoinSelection` 之前）**：当 `use_sort_merge_join = true` 时，直接输出 `SortMergeJoinExec` 会绕过 `JoinSelection` 的编译期 `try_collect_left` 广播转换（`JoinSelection` 只处理 `HashJoinExec(Auto)`）。
  - **缓解**：开启 AQE 后由第 8 项的运行时 `SMJ → BHJ` 转换接管，而且运行时基于真实 Shuffle 字节数比编译期估算更准确。
- **风险 3（默认排序选项与已有 `SortExec` 边界）**：重建使用 `SortOptions::default()`，且 `GraphBuilder` 不穿透已存在的 `SortExec`（会将其作为安全边界）。
  - **缓解**：`JoinReorder` 在 `EnsureRequirements` 之前运行，正常查询此时尚未插入 `SortExec`，不影响常规多表重排。

---

## 第三部分：`dev` 分支上最新落地的分布式执行与 AQE 核心优化

> 以下 4 项均已在 `dev` 上实现与验证，**未来提上游时建议按功能拆成 4 个独立 PR**，彼此职责单一、易于审阅。

### 5. Q14 分布式 Dynamic Filter 死锁修复

- **Commit**：`377ca81`（已推送至 `origin/dev`）
- **改动文件与行数**：
  - `crates/sail-execution/src/task_runner/preparation.rs`：**`+125 / -1`**（核心修复 `+37 / -1` + 回归单测与导入 ~88 行）

#### 先听一个 2 分钟的故事（假设听众完全不懂 Sail / DataFusion）

> **一句话定位**：这是一个典型的**“把单机多线程引擎改造成分布式集群时，跨进程同步假设被打破”**导致的永久死锁。

1. **前置背景：什么是 Dynamic Filter（运行时动态过滤）？**
   - 做大表和小表 Join 时，与其先傻傻扫完大表几十亿行再去匹配，不如先等小表算完，把小表里出现过的 key 范围（比如 `id IN [10, 500]`）**动态发给大表扫描端**，让大表边扫边把 95% 匹配不上的行直接扔掉。
2. **单机世界 vs 分布式世界的“签到本冲突”**：
   - Sail 底层的算子复用的是**单机引擎 DataFusion**。在单机世界里，一个 `HashJoin` 分 64 个分区，这 64 个分区是**同一个进程里的 64 个线程**并发跑的。
   - DataFusion 实现 Dynamic Filter 时，在进程内存里放了一本共享的“签到本”（`SharedBoundsAccumulator`）：每个小表分区算完就来打个勾，**必须集齐 64 个勾（`64/64`）**，大表扫描端才会被唤醒放行。
   - 但到了 Sail **分布式集群**，这 64 个分区被拆成了 **64 个独立的 Task**，派发到不同的 Worker 进程（甚至不同机器）上——**每个 Task 进程里只跑自己那 1 个分区，根本没有另外 63 个兄弟线程！**
   - 如果不做任何处理，每个 Task 跑完自己的小表分区，在自己进程里的签到本上签下 `1/64`，然后大表扫描端就**永远干等剩下 63 个永远不会出现的线程来签到——永久死锁！**
3. **Sail 原来的解法：“发任务前，把 64 改写成 1”**：
   - 因此每个 Worker 在真正执行 Task 之前，都会先跑一遍改写函数（`preparation.rs` 里的 `rewrite_single_partition_dynamic_filter_joins_for_partition`）：从算子树顶部一路往下巡检，找到里面的 `HashJoin`，把“等 64 个分区签到”改写成“只等 **1** 个分区签到（`1/1`）”。本地 `1/1` 签完就立刻上报给 Driver，由 Driver 跨机器汇总 64 个 Task 的结果。
4. **真正的 Bug：巡检保安在“非对称路口”提前撤退了！**
   - 原版巡检函数写了一条过于一刀切的停步规则：**“往下递归时，只要发现某个节点的任意一个子节点分区数 ≠ 父节点分区数，就立刻 `return`，不再往下找。”**
   - 在 TPC-DS `q14` 里，恰好在 `HashJoin` 头顶套了一个 `ScalarSubqueryExec`（标量子查询算子，例如 `WHERE price > (SELECT AVG(price) ...)`）：
     ```text
     ScalarSubqueryExec (父节点：64 分区)
       ├── child 0（主干道，64 分区） ──▶ HashJoinExec(Partitioned, 64 分区)  ◀── 必须改写成 1 分区！
       └── child 1..3（标量子查询，1 分区）                                     ◀── 只返回单个标量值，天然是 1 分区！
     ```
   - 巡检保安走到 `ScalarSubqueryExec` 门口，一看旁边挂着 1 分区的标量子查询（`1 ≠ 64`），直接转身走人，**压根没进 64 分区的主干道**！
   - 结果底下的 `HashJoin` 成了漏网之鱼：Task 跑完自己那份签了个 `1/64`，大表扫描端永远卡死在等待 `64/64`，整条 `q14` 无限挂起！
   - 举一反三，我们还顺手排查了所有“一边 1 分区广播、一边 64 分区主干道”的非对称算子——`CrossJoinExec` 和 `NestedLoopJoinExec` 存在一模一样的死锁隐患，一并修掉。

> **面试 30 秒口述版（STAR）**：
> “我们把单机引擎 DataFusion 改造成分布式执行时，在 TPC-DS Q14 上遇到开启 Dynamic Filter 必现永久死锁。排查发现 DataFusion 的动态过滤要求同进程内集齐 64/64 个分区汇报才放行大表扫描，而分布式下每个 Task 只跑 1 个分区，靠任务启动前的改写逻辑把 64 改成 1。但 Q14 在 Join 上方多了一层 `ScalarSubqueryExec`，它的标量分支只有 1 分区，触发了改写逻辑‘子分区数不一致就停止递归’的早退条件，导致下方 Join 漏改、永远卡在 1/64。我对 `ScalarSubqueryExec` 以及同类非对称算子 `CrossJoin`/`NestedLoopJoin` 做了精准主分支下探修复并补齐回归单测，Q14 从永久挂死恢复到 17s 稳定通过。”

#### 核心代码 Diff 精读（`crates/sail-execution/src/task_runner/preparation.rs`）
```diff
      if children.iter().any(|child| {
          child.output_partitioning().partition_count() != parent_partitions
      }) {
+         // ◀── ScalarSubqueryExec 主干道 child 0 是 64 分区，child 1..N 是 1 分区标量广播；
+         //     只沿主干道 child 0 继续下探改写内部 HashJoinExec(Partitioned) 为单分区，破除 1/64 死锁
+         if node.downcast_ref::<ScalarSubqueryExec>().is_some() && !children.is_empty() {
+             let mut new_children: Vec<_> = children.into_iter().cloned().collect();
+             new_children[0] = rewrite_single_partition_dynamic_filter_joins_for_partition(
+                 partition, Arc::clone(&new_children[0]),
+             )?;
+             return Ok(node.with_new_children(new_children)?);
+         }
+         // ◀── 同理：CrossJoinExec / NestedLoopJoinExec 左侧是 1 分区广播，沿右侧主干道 child 1 继续下探
+         if (node.downcast_ref::<CrossJoinExec>().is_some()
+             || node.downcast_ref::<NestedLoopJoinExec>().is_some())
+             && children.len() == 2
+         {
+             let right = rewrite_single_partition_dynamic_filter_joins_for_partition(
+                 partition, Arc::clone(children[1]),
+             )?;
+             return Ok(node.with_new_children(vec![Arc::clone(children[0]), right])?);
+         }
          return Ok(node);
      }
```

#### 怎么测试的
- 新增单测 `scalar_subquery_dynamic_filter_join_rewrites_to_single_partition`：**5/5 passed**；
- TPC-DS SF100 `q14` 端到端实测（4 Worker，64 分区）：
  - `F_flight_dyn`：**OK 17.95s (`rows=100`)**（修复前永久死锁）
  - `D_storage_aqe_dyn`：**OK 17.46s (`rows=100`)**（修复前永久死锁）

#### 风险与缓解
- **风险**：如果其他单分支多子节点的自定义算子（如某些新的 Join 变体）也把 64 分区主输入与 1 分区广播输入混在一起，可能仍需补充白名单。
  - **缓解**：当前覆盖了 DataFusion 中所有常见的非对称分区多子节点算子（`ScalarSubqueryExec`、`CrossJoinExec`、`NestedLoopJoinExec`），且逻辑保守，不会误改 1 分区广播子树。

---

### 6. AQE Broadcast Join 放大门槛修复

- **Commit**：`2e97189`（已推送至 `origin/dev`）
- **改动文件与行数**：
  - `crates/sail-execution/src/driver/job_scheduler/adaptive.rs`：**`+57 / -1`**（核心修复 ~15 行 + 回归单测 ~42 行）

#### 先听一个 2 分钟的故事（假设听众完全不懂 Sail / DataFusion）

> **一句话定位**：开启自适应查询优化（AQE）后反而变慢 46%——因为把“原本各读 1/64 的小表”原地改成了“64 个任务每人读完整份”，白白制造了 64 倍读放大。

1. **前置背景：AQE 运行时转 Broadcast Join 本来是干嘛的？**
   - 在分布式 Join 里，如果两张表都已经按 Key 切成 64 份落盘了，正常做法是 64 个 Task 一对一配对（Task 0 只读左表第 0 份和右表第 0 份）。
   - AQE 的妙招是：等上游落盘完，如果发现**大表其实很小**，就把大表的 64 个小任务合并成比如 4 个任务，同时把小表**广播**给这 4 个任务——任务数从 64 降到 4，调度开销大降！
2. **为什么开启 AQE 反而慢了 46%？（搬家公司少搬了一趟，结果把家具复印了 64 份）**
   - 我们集群配了高并发槽位（`4 Worker × 256 Slots = 1024`），AQE 怕把任务合太少让机器闲着，结果把大表**一个任务都没合并掉，依然是 64 个任务**！
   - 但代码没检查“任务数到底减没减少”，只要小表 ≤ 10 MB 就强行把 `Partitioned` 改成 `Broadcast`：
     - **改之前**：64 个任务每人只读小表的 **1/64**（总共 64 次对象存储读，建 1 份总哈希表）；
     - **改之后**：64 个任务**没少一个**，但每个任务都要去把小表的**全部 64 份**全读一遍并各自建完整哈希表——总计 `64 × 64 = 4,096` 次读 + 64 份哈希表，**零收益却凭空放大 64 倍！**
3. **怎么修的？**
   - 加上两道常识护栏：① 没真正减少大表任务数（`n >= partitions`）绝不原地转广播；② 广播总放大体积（`小表大小 × 份数`）不能超过广播阈值。

> **面试 30 秒口述版（STAR）**：
> “开启 AQE 后我们在 TPC-DS SF100 的 5 条查询上观察到 46% 的性能回退。定位发现高 Slot 配置导致 Coalesce 没能减少 probe 任务数（仍为 64 个），而 AQE 仍把已分区的 Join 原地转成 Broadcast，造成 64 倍对象存储读放大和哈希表重复构建。我增加了‘必须减少任务数’与‘放大后总体积受限’两道门槛，这 5 条查询从 83.5s 降至 53.2s（快 36.2%，反超无 AQE 基线 6.8%）。”

#### 修复前 vs 修复后：核心代码改动精讲
在 `crates/sail-execution/src/driver/job_scheduler/adaptive.rs` 的 `convert_to_broadcast_join` 中加上两道硬性门槛（配合第 13 节后续进一步升级为按 Worker 数核算）：
```rust
// 门槛 1：两侧都已 Shuffle 落盘，若没有真正减少 probe 任务数（n >= partitions），
// 原地做 Partitioned Join 只需读 1/partitions 的小表，绝不转广播。
if n == 0 || n >= partitions {
    return false;
}
// 门槛 2：按总放大体积核算（第 13 节升级为 n.min(broadcast_workers)），防读/建表爆炸。
if small_total.saturating_mul(n as u64) > options.broadcast_join_threshold_bytes {
    return false;
}
```

**核心代码 Diff 精读（`crates/sail-execution/src/driver/job_scheduler/adaptive.rs`）**：
```diff
     let ranges = coalesce_partitions(large_bytes, target);
     let n = ranges.len();
-    if n == 0 {
+    let partitions = large_bytes.len();
+    if n == 0 || n >= partitions { // ◀── 没减少 probe 任务数就绝不原地转广播（防 64× 无效放大）
+        return false;
+    }
+    let small_total = sizes[small].iter().fold(0u64, |acc, &x| acc.saturating_add(x));
+    if small_total.saturating_mul(n as u64) > options.broadcast_join_threshold_bytes {
         return false;
     }
```

#### 怎么测试的
- 新增回归测试 `test_adaptive_broadcast_join_skips_when_not_coalesced_or_amplified`：**12/12 passed**；
- TPC-DS SF100 5 条最差 AQE 回归查询（`q15, q23, q31, q67, q68`，`lz4` + `min_partitions=16`）端到端实测：
  - 修复前坏 AQE：`83.46s`
  - Baseline Storage（无 AQE）：`57.12s`
  - 修复后 AQE：**`53.23s`（比 Baseline 快 6.8%，比坏 AQE 快 36.2%）**
  - 其中 `q15`: `644ms -> 581ms`，`q23`: `26.1s -> 23.7s`，`q67`: `25.3s -> 24.1s`，`q68`: `2.58s -> 2.27s`。

#### 风险与缓解
- **风险**：门槛偏保守时，部分小表在 `n` 较大（例如 `n = 16`，小表 1 MB，总放大 16 MB > 10 MB 阈值）时会放弃转 Broadcast 而继续走 Partitioned Join。
  - **缓解**：配合第 7 项（Worker 级 Broadcast Cache）落地后，同 Worker 的多个 Task 共享一次对象存储读取；未来进一步结合共享 `PreparedHashJoinBuild` 后，可以按 Worker 数（而非 Task 数 `n`）来核算放大成本。

---

### 7. PR 7（本地独立 PR 就绪）：Worker 级 Storage Broadcast Cache

- **本地独立 PR 分支 / Commit**：`pr/storage-shuffle-broadcast-cache`（`819a4e0`, 基于 `upstream/main` `fa5bf37`；`dev` 上原 commit `cac3ef1`）
- **改动文件与行数**：
  - `crates/sail-execution/src/stream/storage/core.rs`：**`+616 / -2`**（核心实现 ~220 行 + `CountingObjectStore` 全场景并发/取消/错误重试/FIFO 淘汰单测 ~395 行）
  - `crates/sail-execution/src/stream/accessor.rs`：**`+3`**
  - `crates/sail-execution/src/task_runner/actor/message.rs`：**`+1`**
  - `crates/sail-execution/src/task_runner/actor/core.rs`：**`+2 / -1`**
  - `crates/sail-execution/src/task_runner/actor/handler.rs`：**`+7 / -2`**
  - 合计：5 files, **`+629 / -5`**

#### 先听一个 2 分钟的故事（假设听众完全不懂 Sail / DataFusion）

> **一句话定位**：同一台机器上的 16 个任务都需要同一份广播小表——与其 16 个人各自跑一趟 S3 下载并解压，不如派 1 个人去拿回来放在办公室公共桌上大家直接用。

1. **前置背景：什么是广播小表读放大？**
   - 做 Broadcast Join 时，小表会被“广播”给所有大表分区的任务。在一个 4 节点集群、64 分区的查询里，单个 Worker 进程上往往同时跑着 16 个大表任务，它们都需要读**完全一模一样**的这份小表文件。
2. **问题出在哪？（16 个同事各自点同一份外卖）**
   - 之前每个 Task 都当自己是孤岛，各自去 S3/本地存储发起一次 `LIST`、一次 `GET` 和一次 Arrow IPC 解码。同一台 Worker 上并发跑 `T` 个 Task，就会产生 `T` 倍对象存储 API 请求与 `T` 倍解码 CPU，在云对象存储上极易撞到 QPS 限流。
3. **怎么修的？（带“取消隔离”的 Singleflight 缓存）**
   - 在 Worker 进程内加一层 `StorageBroadcastCache`：第一个来的 Task 负责去拉取并解码，其他并发兄弟 Task 全部 `.await` 同一个 `Shared` Future，直接共享解码后的 `Arc<Vec<RecordBatch>>`——`T` 次拉取瞬间压成 **1 次**！
   - **最妙的并发细节（取消隔离）**：拉取任务跑在独立的 `tokio::spawn` 上，哪怕“第一个派去拿外卖的同事”中途被取消了（比如推测执行杀掉了慢任务），后台拉取依然继续完成，不会害得后面等着的 15 个兄弟白等重来；超大流（>64 MiB）负缓存直接回退流式读；Job 结束时立刻释放全部缓存。

> **面试 30 秒口述版（STAR）**：
> “在 Broadcast Join 场景下，同一 Worker 上的 `T` 个并发 Task 会重复对同一广播流发起 `T` 次对象存储 LIST/GET 和 Arrow 解码。我在 Worker 侧设计了基于 `Shared<BoxFuture>` + 独立 `tokio::spawn` 的取消隔离 Singleflight 缓存 `StorageBroadcastCache`，将 `T` 次拉取合并为 1 次，并用 `Arc::ptr_eq` 防陈旧任务竞态、单条超限负缓存和 Job 级生命周期清理。已干净 rebase 到最新 `upstream/main` 且单测/Clippy 全绿。”

#### 修复前 vs 修复后：核心代码改动与 Singleflight 协同流程
**修复前**：`TaskStreamAccessor` 打开输入流时没有把 `replicated` 标志传给 `StorageStreamManager::fetch_stream`，导致同一 Worker 上并发运行的 `T` 个广播 Task 各自独立发起 `LIST` + `GET` + Arrow IPC 解码。

**修复后（跨 5 个文件的数据流与取消隔离 Singleflight）**：
```text
TaskInput.replicated (Driver 生成 TaskDefinition 时标记广播输入)
  └─> TaskStreamAccessor → TaskRunnerMessage::FetchStorageStream { replicated }
        └─> StorageStreamManager::fetch_stream(..., replicated, ...)
              ├─ replicated == false (普通 Shuffle): 直接流式直读，零额外开销
              └─ replicated == true  (广播流): 走 StorageBroadcastCache (按 job_id + key 缓存)
                   ├─ 命中已完成条目: 直接返回内存中的 Arc<Vec<RecordBatch>>（0 LIST / 0 GET / 0 解码）
                   └─ 首次未命中: 构造 detached tokio::spawn 拉取任务并用 futures::future::Shared 包装
                        ├─ 并发兄弟 Task 全部 .await 同一个 Shared future（合并成 1 次 LIST + 1 次 GET）
                        ├─ 即使首个 Task 被取消（如推测执行），detached 任务仍继续完成，不丢弃 JoinHandle
                        ├─ 超过单条上限 64 MiB → 负缓存 Ok(None)，后续同 Worker Task 回退流式直读
                        ├─ 全局上限 256 MiB → FIFO 淘汰旧条目，并用 Arc::ptr_eq 校验身份防陈旧任务误记账
                        └─ Job 结束时 TaskRunnerMessage::CloseJob → streams.close_job(job_id) 立刻释放
```

**核心代码 Diff 精读（跨 `accessor.rs` / `handler.rs` / `storage/core.rs`）**：
```diff
 // crates/sail-execution/src/stream/accessor.rs
  impl TaskStreamReader for MultiChannelTaskStreamReader {
      self.streams.fetch_storage_stream(
          key.task_stream_key(self.key.job_id, self.input.stage),
+         self.input.replicated, // ◀── 把 Driver 标记的广播流标志一路透传到 StorageStreamManager
          self.schema.clone(),
      )
  }

 // crates/sail-execution/src/task_runner/actor/handler.rs
  pub(super) fn handle_close_job(&mut self, job_id: JobId) -> ActorAction {
      self.extensions.local_streams.remove_streams(job_id, None);
+     if let Ok(streams) = self.extensions.storage_streams() {
+         streams.close_job(job_id); // ◀── Job 结束即刻释放该 Job 的全部广播缓存条目
+     }
  }

 // crates/sail-execution/src/stream/storage/core.rs
+ type CachedBatches = std::result::Result<Option<Arc<Vec<RecordBatch>>>, TaskStreamError>;
+ type SharedFetch = Shared<BoxFuture<'static, CachedBatches>>; // ◀── 取消隔离的 Singleflight
+
+ impl StorageBroadcastCache {
+     fn get_or_spawn(self: &Arc<Self>, key: TaskStreamKey, store: Arc<dyn ObjectStore>, prefix: Path) -> SharedFetch {
+         let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
+         if let Some(existing) = state.entries.get(&key) {
+             return existing.fetch.clone(); // ◀── 命中/在途直接复用同一 Shared future（0 额外 LIST/GET）
+         }
+         let entry = Arc::new_cyclic(|weak: &Weak<BroadcastCacheEntry>| {
+             // ◀── 独立 tokio::spawn：首个 consumer 被取消（如推测执行）绝不中断兄弟 Task 的共享拉取
+             let handle = tokio::spawn(async move {
+                 let mut stream = StorageStreamManager::stream_from_storage(store, prefix);
+                 let mut batches = Vec::new();
+                 let mut total_bytes = 0usize;
+                 while let Some(batch) = stream.try_next().await? {
+                     total_bytes = total_bytes.saturating_add(batch.get_array_memory_size());
+                     if total_bytes > max_entry_bytes {
+                         return Ok::<_, TaskStreamError>((None, 0)); // ◀── 超单条 64 MiB → 负缓存，后续直读
+                     }
+                     batches.push(batch);
+                 }
+                 Ok((Some(Arc::new(batches)), total_bytes))
+             });
+             let fut: BoxFuture<'static, CachedBatches> = Box::pin(async move {
+                 match handle.await {
+                     Ok(Ok((Some(batches), bytes))) => { cache.record_size(&key_for_task, &weak, bytes); Ok(Some(batches)) }
+                     Ok(Ok((None, _))) => Ok(None),
+                     Ok(Err(err)) => { cache.remove_entry(&key_for_task, &weak); Err(err) } // ◀── 失败清理，允许重试
+                     Err(join_err) => { cache.remove_entry(&key_for_task, &weak); Err(...) }
+                 }
+             });
+             BroadcastCacheEntry { fetch: fut.shared() }
+         });
+         let fetch = entry.fetch.clone();
+         state.entries.insert(key, entry);
+         fetch
+     }
+ }
```

#### 跨模型交叉验证（Claude Opus）发现了什么
- 抓出初版 `OnceCell::get_or_try_init` 嵌套 `tokio::spawn` 的缺陷：取消首个 consumer 会丢弃 `JoinHandle` 导致兄弟 Task 重复发起 LIST/GET —— 已重构为 `Shared<BoxFuture>`；
- 抓出陈旧 cell 完成/失败可能误覆盖新 entry 记账的竞态 —— 已加 `Arc::ptr_eq` 身份校验；
- 移除未使用的 `MemoryConsumer`/`MemoryReservation` 导入与多余的 `fetch_stream_with_cache` 包装，并补齐取消/超限/错误重试/FIFO 淘汰回归测试。

#### 怎么测试的
- `cargo test -p sail-execution stream::storage`：**6/6 passed**（含 `broadcast_cache_coalesces_concurrent_reads_and_clears_on_close_job`、`broadcast_cache_canceling_first_consumer_does_not_duplicate_fetch`、`broadcast_cache_handles_oversized_error_retry_and_fifo_eviction`）
- `cargo clippy --no-deps -p sail-execution --tests -- -D warnings`：**0 warnings**

#### 风险与缓解
- **风险 1（缓存内存的瞬时超限与池外记账）**：`256 MiB` 淘汰在解码完成后调用 `record_size` 时执行，并发未命中可能短暂超过 `256 MiB`，且已在迭代 `Arc<Vec<RecordBatch>>` 的在途 Task 会继续持有内存直至读完；该缓存也不计入单 Task `MemoryPool`。
  - **缓解**：256 MiB 上限对多 GB Worker 进程来说非常可控，且 `close_job` 在 Job 结束时即刻清理；后续可暴露为配置项或对接全局共享池。
- **风险 2（单条超 `64 MiB` 时的首次双读）**：首个 Task 读到超过 `64 MiB` 后回退直读，会触发一次重读，之后 `OnceCell` 缓存 `Ok(None)` 让后续同 Worker Task 直接流式读取。
  - **缓解**：广播阈值默认远小于 64 MiB（通常 10 MiB），正常广播表不会触达此上限。

---

### 8. AQE `SortMergeJoinExec → HashJoinExec(CollectLeft)` 转换与 `SortExec` 消除

- **所在文件**：`crates/sail-execution/src/driver/job_scheduler/adaptive.rs`（`+347 / -70`）
- **定位**：对应架构演进文档中的「阶段三：长期架构演进 — 第 6 项」，是实现“大 Join 默认走可 spill 的 SMJ 避免 OOM、运行时若发现一侧变小则动态转为 Broadcast HashJoin”的关键执行层闭环。

#### 先听一个 2 分钟的故事（假设听众完全不懂 Sail / DataFusion）

> **一句话定位**：大表 Join 怕爆内存，编译期只能保守选慢但稳的“先排序再归并”（SMJ）；运行时发现过滤后其实一边很小，AQE 立刻在半路把它换回免排序的“广播 HashJoin”，两头兼得！

1. **前置背景：为什么大表 Join 有“快 vs 稳”的两难？**
   - **SortMergeJoin（SMJ）**：两边先按 Key 排序再拉链归并，支持写磁盘绝不 OOM，但双侧排序是 O(N log N)，比较慢。
   - **Broadcast HashJoin（BHJ）**：小表放内存建哈希表，大表扫一遍就完事，零排序，快 2× 以上！
   - 问题是编译期估算经常不准：过滤前觉得有 10 GB（不敢走广播，保守选了 SMJ），结果实际跑完过滤后落盘一看——**只有 500 KB**！
2. **问题出在哪？（AQE 以前只认 HashJoin，不认 SMJ）**
   - 以前 `adaptive.rs` 只会对 `HashJoinExec(Partitioned)` 做运行时转广播。如果计划选的是 `SortMergeJoinExec`，哪怕小表落盘后只有 500 KB，AQE 也视而不见，白白花大力气把大表和小表各自排一遍序；而且数据倾斜拆分（Skew Join）也不支持 SMJ。
3. **怎么修的？（运行时原地替换 + 剥离排序 + 4 道安全护栏）**
   - 上游落盘拿到真实字节数后，如果发现一侧足够小，AQE 直接把 `SortMergeJoinExec` 原地替换成 `HashJoinExec(CollectLeft)`，并把两侧多余的 `SortExec` 整棵剥掉！
   - **关键安全护栏**：剥掉排序前必须确认上方没有依赖排序的算子——不能剥掉带 `LIMIT` 的 Top-K 排序、不能破坏有序流式聚合（`AggregateExec` 必须是无序 `Linear`）、不能破坏最终结果的 `SORT BY`。同时顺手打通了 SMJ 的倾斜分区拆分。

> **面试 30 秒口述版（STAR）**：
> “为了在防 OOM 和高性能之间取得平衡，我扩展了 Sail 的 AQE 框架，支持在运行时将 `SortMergeJoinExec` 动态转为广播 `HashJoinExec(CollectLeft)` 并剥离双侧 `SortExec`，同时解锁了 SMJ 的 Skew Join 拆分。过程中专门加了 Top-K 排序、有序 Partial 聚合和终态 `SORT BY` 三道正确性护栏。在 TPC-DS SF100 全量 99q 实测中，将 SMJ 模式下总耗时从 952s 降至 743s（-21.9%，省 209 秒，0 偏差）。”

#### 修复前 vs 修复后：核心代码改动与算子树改写示意
**修复前**：`adaptive.rs` 的 `find_partitioned_hash_join` 只认识 `HashJoinExec(Partitioned)`，遇到 `SortMergeJoinExec` 直接放弃。

**修复后**：当上游 Blocking Merge Stage 落盘后发现其中一侧真实字节数足够小，AQE 直接把整棵 SMJ 子树就地改写并剥离双侧 `SortExec`：
```text
[改写前：双侧 O(N log N) 排序 + 分区 SortMergeJoin]
  AggregateExec(Partial, InputOrderMode::Linear)   ◀── 严格校验不能是 Sorted/PartiallySorted 有序聚合
    └─ SortMergeJoinExec(on, filter, join_type, projection, null_equality)
         ├── left:  SortExec(fetch=None) ──> StageInputExec(小表, 64 分区)
         └── right: SortExec(fetch=None) ──> StageInputExec(大表, 64 分区)

                        ▼  adaptive.rs::rewrite_broadcast_join_plan()  ▼

[改写后：零排序 + 合并后广播 HashJoin]
  AggregateExec(Partial)
    └─ HashJoinExec(CollectLeft, 完整保留 on/filter/join_type/projection/null_equality)
         ├── left:  StageInputExec(小表, Broadcast 全量)      ◀── strip_pure_sorts 剥离 SortExec
         └── right: StageInputExec(大表, 合并为 n 个分区)     ◀── 若小表在右，调 swap_inputs(CollectLeft)
```
**4 道核心正确性护栏**：
1. **有序聚合护栏**：若 Join 上方有 `AggregateExec(Partial)`，必须满足 `required_input_ordering().iter().all(Option::is_none)`（即 `InputOrderMode::Linear`），绝不破坏依赖 SMJ 排序输出的流式有序聚合；
2. **Top-K 排序护栏**：`strip_pure_sorts` 只剥离 `sort.fetch().is_none()` 的纯排序，绝不误删带 `LIMIT` 的 Top-K `SortExec`；
3. **终态排序护栏**：若处于无下游消费者的终态 Stage（`consumers.is_empty()`）且计划要求非空 `output_ordering()`（如 `SORT BY`），拒绝剥离排序；
4. **同步解锁 SMJ Skew Join**：`find_skew_join_inputs` 复用泛化后的 `find_partitioned_join`，让倾斜的 SMJ 分区也能被拆片（Skew 路径保留 `SortExec` 确保每片依然有序）。

**核心代码 Diff 精读（`crates/sail-execution/src/driver/job_scheduler/adaptive.rs`）**：
```diff
 // 1. 泛化 PartitionedJoin，同时识别 HashJoinExec(Partitioned) 与 SortMergeJoinExec
-struct PartitionedHashJoin { left: usize, right: usize, join_type: JoinType }
+struct PartitionedJoin { left: usize, right: usize, join_type: JoinType, is_sort_merge: bool }

-fn is_transparent(node: &Arc<dyn ExecutionPlan>) -> bool {
+fn is_transparent(node: &Arc<dyn ExecutionPlan>, allow_pure_sort: bool) -> bool {
     node.downcast_ref::<ProjectionExec>().is_some()
         || node.downcast_ref::<FilterExec>().is_some()
+        || (allow_pure_sort
+            && node.downcast_ref::<SortExec>().is_some_and(|sort| sort.fetch().is_none()))
+            // ◀── 仅允许穿透 fetch=None 的纯 SortExec，绝不误删带 LIMIT 的 Top-K 排序
 }

 // 2. Join 上方若存在 AggregateExec(Partial)，必须确认它不依赖输入排序
+ if let Some(agg) = node.downcast_ref::<AggregateExec>() {
+     if matches!(agg.mode(), AggregateMode::Partial)
+         && agg.required_input_ordering().iter().all(Option::is_none) // ◀── 必须是 InputOrderMode::Linear
+     { /* 允许继续向下找 Join */ }
+ }

 // 3. 改写计划时把 SortMergeJoinExec 原地替换为 HashJoinExec(CollectLeft)，并剥离双侧纯 SortExec
+ if let Some(smj) = node.downcast_ref::<SortMergeJoinExec>() {
+     let left = strip_pure_sorts(Arc::clone(smj.left()))?;
+     let right = strip_pure_sorts(Arc::clone(smj.right()))?;
+     let hash_join = HashJoinExec::try_new(
+         left, right, smj.on.clone(), smj.filter.clone(),
+         &smj.join_type, None, PartitionMode::CollectLeft, smj.null_equality,
+     )?; // ◀── 完整保留 on / filter / join_type / null_equality，若小表在右再 swap_inputs
+ }
```

#### 怎么测试的
- 单元测试（`cargo test -p sail-execution driver::job_scheduler::adaptive`：**15/15 passed**）：
  - `sort_merge_join_converts_to_broadcast_hash_join_and_strips_sorts`：验证左广播与右广播（带 `projection` 交换输入）均正确转为 `HashJoinExec(CollectLeft)` 且 `SortExec` 归零；
  - `sort_merge_join_with_topk_sort_is_not_converted`：验证带 `fetch = Some(10)` 的 Top-K `SortExec` 绝对不会被误转或剥离；
  - `sort_merge_join_under_ordered_partial_aggregate_is_not_converted`：验证 `GROUP BY` 键与 SMJ 键重合产生的有序 `AggregateExec(Partial)` 不会被误转破坏排序。
- **空载全量 99 条 TPC-DS SF100 基准对比（2026-12-16 实测，4 Worker × 256 Slots，64 分区，Storage Shuffle `lz4`，`min_partitions=32`，全部 99/99 通过、0 报错、0 行数偏差）**：

| 模式（99 条 TPC-DS SF100） | 总耗时 | 几何平均 | 对比说明 |
|---|---:|---:|---|
| `SMJ_base`（纯 SMJ，无 AQE） | 952.05 s | 3,519.5 ms | 基线 |
| `SMJ_aqe32`（`SMJ→BHJ` + Broadcast Cache + Shared Build） | **743.23 s** | **2,815.1 ms** | 比 `SMJ_base` 快 **21.9%**（省 208.8 s；73 快 / 14 平 / 12 慢） |
| `HJ_aqe32`（HashJoin + AQE + Broadcast Cache + Shared Build） | **370.52 s** | **1,886.0 ms** | 比全局 SMJ 快 **2×**，直接印证「小/中 Join 走 HJ + 超大 Join 走 SMJ」混合架构的最优性 |

#### 风险与缓解
- **风险 1（剥离 `SortExec` 破坏有序聚合或下游排序依赖）**：双模型交叉验证明确指出了 `AggregateExec(Partial)` 的 `InputOrderMode::Sorted/PartiallySorted` 和终态 `SORT BY` 两个隐患。
  - **缓解**：已在代码中加上两道硬保护（`InputOrderMode::Linear` 检查 + 无下游终态 `output_ordering().is_some()` 拒绝转换）并补齐回归单测；有下游消费者时 `coalesce_stage` 已要求消费者只能是 `Shuffle` 或 `Broadcast`。
- **风险 2（SMJ Skew Join 路径覆盖）**：已在第 13 节补充 `sort_merge_join_skew_join_splits_skewed_partition` 回归单测覆盖 SMJ 倾斜分区识别与拆分。

---

### 9. PR 6（本地独立 PR 就绪）：Worker 级共享 `PreparedHashJoinBuild`（Step 4b）

- **本地独立 PR 分支 / Commit**：`pr/shared-prepared-hash-join-build`（`c3dbc62`, 基于 `upstream/main` `fa5bf37`；`dev` 上原 commit `a81cf13`）
- **改动文件与行数**：
  - `crates/sail-execution/src/task_runner/prepared_build.rs`：**`+754`**（新增模块：`PreparedHashBuildCache`、`PreparedBuildKey`、`collect_eligible_prepared_builds`、`attach_prepared_hash_builds` 及单测）
  - `crates/sail-execution/src/task_runner/preparation.rs`：**`+94 / -11`**（将同步 `preparation_stream` 拆为两阶段 `preparation_stream_async` + 模块级 `PendingReads` Drop 守卫）
  - `crates/sail-execution/src/task_runner/actor/{mod,core,handler}.rs` + `task_runner/mod.rs`：**`+8`**（在 `TaskRunnerActor` 挂载 `prepared_builds: Arc<PreparedHashBuildCache>` 并在 `handle_close_job` 调用 `close_job(job_id)`）
  - 合计：6 files, **`+853 / -11`**

#### 先听一个 2 分钟的故事（假设听众完全不懂 Sail / DataFusion）

> **一句话定位**：PR 7 已经让同机 16 个任务共享一份广播数据（省了网络和解压），但它们仍各自把这份数据建了 16 遍一模一样的哈希表——本 PR 让它们**连内存里的哈希表也只建 1 份、16 个任务直接共享**！

1. **前置背景：广播表拉下来之后还要干嘛？**
   - 拿到小表数据后，`HashJoinExec` 必须先遍历小表、算出每个 key 的 Hash 值并塞进内存哈希表（Build 阶段），然后才能用大表去查（Probe 阶段）。
   - 如果一台 Worker 上同时跑 16 个大表任务，即便小表已经缓存好了，16 个任务还是会各自花 CPU 建 **16 份完全相同的哈希表**，内存也白白占 16 份！
2. **为什么不能直接建完塞进去？（一个极隐蔽的生命周期坑）**
   - DataFusion 有个隐藏铁律：一旦你把建好的哈希表（`PreparedHashJoinBuild`）挂到 `HashJoinExec` 上，就**严禁**再调用 `with_new_children()` 修改它的子节点（直接报错）。
   - 可偏偏 Sail 的链路追踪 `trace_execution_plan` 在任务启动时，会遍历整棵计划树、给每个节点套一层 `TracingExec`（恰好调用 `with_new_children()`）！
3. **怎么修的？（拆成“两阶段异步准备” + 取消防泄漏守卫）**
   - 把原本同步的任务准备拆成两阶段：
     - **阶段 1（同步）**：反序列化计划 → 扫描符合条件的广播 Join 并编上稳定缓存键 → 替换 Shuffle 读 → **先包好 `TracingExec`**！
     - **阶段 2（异步）**：去 Worker 级 `PreparedHashBuildCache` 查表（用 `OnceCell` 做 Singleflight，16 个并发任务只建 1 次、共享同一个 `Arc<PreparedHashJoinBuild>`）→ 挂载后再执行！
   - 另外把未执行的 `ShuffleReadExec` 装进 `PendingReads` 的 RAII `Drop` 守卫，万一任务在阶段 1 和阶段 2 之间被取消，也能自动释放不泄漏流。

> **面试 30 秒口述版（STAR）**：
> “即便有 Broadcast Cache 消除重复下载，同 Worker 上并发执行 `T` 个广播 Join 任务仍会重复构建 `T` 份相同哈希表，浪费 `T` 倍 CPU 与内存。我在 Worker 侧实现了 `PreparedHashBuildCache` 共享 `Arc<PreparedHashJoinBuild>`，并将任务准备拆成两阶段异步流水线，先完成 `TracingExec` 包装再挂载共享哈希表以绕开 DataFusion 的 `with_new_children` 限制，同时用 `PendingReads` Drop 守卫消除取消路径的流泄漏。在 TPC-DS SF100 99q 中真实命中共享构建 83 次，0 报错。”

#### 修复前 vs 修复后：核心代码改动与两阶段任务准备流水线
**为什么不能简单在 `prepare_plan` 里直接挂哈希表？**
DataFusion 有一个隐藏顺序不变量：一旦 `HashJoinExec` 挂载了 `PreparedHashJoinBuild`，调用 `with_new_children()` 就会直接报错拒绝替换 `left` 子节点；而 Sail 的遥测追踪 `trace_execution_plan` 恰好会遍历算子树、用 `TracingExec` 包裹子节点并调用 `with_new_children()`！

因此本 PR 把 Worker 侧原本同步的 `preparation_stream` 拆成**两阶段 `preparation_stream_async`**，并在 `TaskRunnerActor` 上挂载 Worker 级 `PreparedHashBuildCache`：
```text
[阶段 1：spawn_blocking（CPU 同步准备，在 preparation.rs::prepare_plan）]
  1. Protobuf 反序列化物理计划
  2. collect_eligible_prepared_builds(): 在 rewrite_shuffle 之前扫描每个 HashJoinExec，
     按序编号 join_ordinal，仅放行同时满足全部条件的节点：
       - Inner + CollectLeft + !null_aware + left 单分区 + left 只依赖 replicated=true 的广播输入
     生成稳定缓存键 PreparedBuildKey { job_id, stage, join_ordinal, inputs }
  3. rewrite_shuffle(): 把 StageInputExec 替换为 ShuffleReadExec，并封装进 PendingReads Drop 守卫
  4. trace_execution_plan(): 在挂载 PreparedHashJoinBuild 之前先包好 TracingExec！

[阶段 2：async（异步构建/复用哈希表，在 prepared_build.rs::attach_prepared_hash_builds）]
  5. 对每个符合条件的 HashJoinExec，以 PreparedBuildKey 查 PreparedHashBuildCache：
     - 内部用 tokio::sync::OnceCell 做 Singleflight：
       首个到达的 Task 调 join.prepare_build(...) 建表一次；同 Worker 并发兄弟 Task 等待并直接共享 Arc<PreparedHashJoinBuild>
     - 单条上限 64 MiB、Worker 全局总量上限 256 MiB（FIFO 淘汰）；Job 结束由 handle_close_job 立即释放 MemoryPool 预留
  6. 调用 join.with_prepared_build(Arc::clone(&build)) 挂载后，再执行 plan.execute(partition, context)
```
**跨模型复核（Claude Opus）救命修复**：初版 `PreparedTaskPlan` 只存了裸 `Vec<ShuffleReadExec>`，若任务在阶段 1 返回与阶段 2 启动之间被取消，未执行的 `ShuffleReadExec` 不会调用 `release_unexecuted()` 导致流泄漏；现已将 `PendingReads` 守卫直接移入 `PreparedTaskPlan`。

**核心代码 Diff 精读（`crates/sail-execution/src/task_runner/{handler,preparation,prepared_build}.rs`）**：
```diff
 // crates/sail-execution/src/task_runner/actor/handler.rs
  let stream = TaskPreparation {
      session_id: self.session_id.clone(),
      handle: ctx.handle().clone(),
+     prepared_builds: Arc::clone(&self.prepared_builds), // ◀── 注入 Worker 级共享哈希表缓存
      celeborn: self.extensions.celeborn_streams.is_some(),
  };
  pub(super) fn handle_close_job(&mut self, job_id: JobId) -> ActorAction {
+     self.prepared_builds.close_job(job_id); // ◀── Job 结束立即释放缓存的 MemoryPool 预留
  }

 // crates/sail-execution/src/task_runner/preparation.rs
+ // ◀── 阶段 1 (spawn_blocking) 与阶段 2 (async) 之间若任务被取消，Drop 守卫确保释放未执行 ShuffleReadExec
+ struct PendingReads(Option<Vec<ShuffleReadExec>>);
+ impl Drop for PendingReads {
+     fn drop(&mut self) {
+         if let Some(reads) = self.0.take() {
+             for read in &reads { read.release_unexecuted(); }
+         }
+     }
+ }
+
- preparation_stream(key.clone(), move |canceled| self.execute_plan(...))
+ preparation_stream_async(
+     key.clone(),
+     move |canceled| self.prepare_plan(&key, &definition, &proto, &canceled, context),
+     // ◀── 阶段 1 先完成反序列化 → collect_eligible_prepared_builds → rewrite_shuffle → trace_execution_plan
+     move |mut prepared, canceled| async move {
+         // ◀── 阶段 2 在 TracingExec 包装之后挂载 PreparedHashJoinBuild，绕开 DataFusion with_new_children 限制
+         let plan = attach_prepared_hash_builds(
+             prepared.plan, &prepared.eligible_builds, &prepared_builds, &prepared.context,
+         ).await?;
+         if canceled.is_cancelled() { return Err(ExecutionError::InternalError("task canceled".into())); }
+         let stream = plan.execute(partition, prepared.context)?;
+         Ok(release_unexecuted_on_drop(stream, prepared.reads.take()))
+     },
+ )
```

#### 测试增删明细
- **新增测试（2 个核心单测，无删减旧测试）**：
  - `shared_prepared_build_executes_build_once_across_concurrent_tasks_and_clears_on_close_job`：8 个并发任务共享同一广播表，断言 build 侧只执行 **1 次**、所有任务连接结果一致、`close_job` 精准清理当前 Job 条目；
  - `trace_execution_plan_before_attach_prepared_build_succeeds`：回归验证先 `trace_execution_plan` 再 `attach_prepared_hash_builds` 不触发 DataFusion `with_new_children` 报错且结果正确。
- **保留全部原有 `preparation.rs` 测试（3 个）**：`dropping_an_unpolled_stream_does_not_prepare`、`preparation_errors_and_panics_are_stream_errors`、`cancellation_during_preparation_drops_the_abandoned_result`（合计 **5/5 passed**，`clippy --no-deps --tests -- -D warnings` **0 warnings**）。
- **端到端验证**：全量 99 条 TPC-DS SF100 实测中真实触发共享构建 **83 次**，0 报错、99/99 行数一致。

#### 风险与缓解
- **风险 1（改动体量偏大且默认开启）**：缓存的 `PreparedHashJoinBuild` 持有 `MemoryPool` 预留直到 `close_job`（或 256 MiB 淘汰），在超长多 Stage Job 中会延长部分内存占用窗口。
  - **缓解**：已通过 64 MiB 单条 / 256 MiB 总量硬上限控制，发上游前建议评估是否增加一个配置开关。

---

### 10. PR 8（本地独立 PR 就绪，暂建议留本地/先讨论）：超大 Partitioned Join 自动切 `SortMergeJoinExec`

- **本地独立 PR 分支 / Commit**：`pr/select-large-sort-merge-join`（`305c1b6`, 基于 `upstream/main` `fa5bf37`；`dev` 上 commit `af6e483`）
- **改动文件与行数**：
  - `crates/sail-physical-optimizer/src/sort_merge_join.rs`：**`+621`**（新增规则 `SelectLargeSortMergeJoin`，核心 ~115 行 + 5 组 9 项回归测试 ~505 行）
  - `crates/sail-common/src/config/application.{rs,yaml}`：**`+11`**（新增 `optimizer.sort_merge_join_threshold_bytes`，默认 `0` 关闭）
  - `crates/sail-physical-optimizer/src/lib.rs`：**`+8`**（扩展 `PhysicalOptimizerOptions`，当 `threshold > 0` 时注册规则）
  - `crates/sail-session/src/session_factory/server.rs`：**`+4`**（透传配置到 `PhysicalOptimizerOptions`）
  - 合计：5 files, **`+644 / -0`**

#### 先听一个 2 分钟的故事（假设听众完全不懂 Sail / DataFusion）

> **一句话定位**：以前只能“全盘快但容易 OOM（全 HashJoin）”或“全盘稳但慢 2 倍（全 SMJ）”二选一；这条规则让引擎按每个 Join 的大小自动分流——小/中 Join 走 HashJoin 飙速度，超大 Join 自动切 SMJ 写盘保命。

1. **前置背景：一刀切全局开关的痛点**
   - 在一条包含 6 个 Join 的复杂 SQL 里，往往 5 个都是几十 MB 的小表连接，只有 1 个是几十 GB 的超大表连接。
   - 以前只有一个全局开关 `prefer_hash_join`：开了，那 1 个超大 Join 把内存炸穿；关了，另外 5 个小 Join 全被迫排序，整体慢了一倍！
2. **怎么修的？（按单个 Join 体积精准分流）**
   - 新增一条物理优化规则 `SelectLargeSortMergeJoin`，精准卡在 `JoinSelection`（选完小表广播）之后、`OffsetSafeRequirements`（插重分区与排序）之前：
     - 小表广播（`CollectLeft`）绝不碰；
     - 只检查大表分区 Join（`Partitioned`）的较小一侧（左表 Build 侧）估算字节数：只要 `>= threshold`，就原地替换为支持落盘的 `SortMergeJoinExec`（并保留列投影），让下游规则自动插排序；
     - 若缺乏统计信息或遇到 SMJ 不支持的特殊 Join 类型，优雅跳过保留原 HashJoin。

> **面试 30 秒口述版（STAR）**：
> “此前引擎只能通过全局开关在 HashJoin（快但 1 TB 级易 OOM）与 SortMergeJoin（稳但慢 2×）之间二选一。我新增了 `SelectLargeSortMergeJoin` 物理优化规则，基于单 Join 粒度的 Build 侧字节估算自动将超大分区 Join 切到可落盘 SMJ、保留中小 Join 走 HashJoin，并与运行时 AQE `SMJ→BHJ` 形成闭环，使 1 TB TPC-H SF1000 的 `q5/q8/q9` 在 64 GiB 内存硬限下 0 OOM 稳过。”

#### 所处物理优化流水线位置 & 核心代码改动精讲
这条新规则为什么**必须**插在 `lib.rs` 的正中间位置？看它的上下游邻居就瞬间明白：
```text
[上游规则 1] JoinReorder              ── 先用 DP 排好最优多表连接顺序
[上游规则 2] JoinSelection            ── 把小表变成 HashJoinExec(CollectLeft) 广播，大表设为 Partitioned 并把较小端放左边
[上游规则 3] SelectSemiJoinBuildSide  ── 为 Semi/Anti Join 选定更小的 Build 端
                │
                ▼
[本 PR 规则] SelectLargeSortMergeJoin ── 只看 Partitioned HashJoin：若左表估算字节 >= threshold，切换为可落盘 SortMergeJoinExec
                │
                ▼
[下游规则 1] FilterPushdown           ── 已切成 SMJ 的超大 Join 不会白建无效的 HashJoin 动态过滤
[下游规则 2] OffsetSafeRequirements   ── 包装 DataFusion 的 EnsureRequirements：自动为新 SMJ 插入 Hash RepartitionExec + 双侧 SortExec！
```
- **核心判断逻辑（`crates/sail-physical-optimizer/src/sort_merge_join.rs`）**：
  1. 配置项 `optimizer.sort_merge_join_threshold_bytes`（默认 `0` 关闭，零侵入），经 `server.rs` 透传到 `PhysicalOptimizerOptions`；
  2. 在 `optimize()` 中通过 `StatisticsContext::new_with_registry(crate::sail_statistics_registry())` 计算每个 `HashJoinExec(Partitioned)` 左表（build 侧）的 `total_byte_size`；
  3. **6 道跳过条件**：`threshold == 0`、`target_partitions <= 1`、`!repartition_joins`、`CollectLeft`（小表广播不碰）、`null_aware` / `LeftMark` / `RightMark`（SMJ 不支持）、以及 `total_byte_size == Precision::Absent`（无统计不盲切）；
  4. 当 `left_bytes >= threshold` 时调用 `SortMergeJoinExec::try_new(...)` 并通过 `with_projection(...)` 保留原投影列；若因特殊 `JoinFilter`/投影组合返回 `Err`（Claude 复核加固），记录 `debug!` 并优雅回退保留原 `HashJoinExec`，绝不中断规划。
- **与第 8 节 AQE `SMJ → BHJ` 形成完整闭环**：编译期把可能 OOM 的超大 Join 保守切到可落盘的 SMJ，运行时若经过过滤发现一侧 Shuffle 实际很小，再由第 8 节的 AQE 动态切回 Broadcast HashJoin 并剥离 `SortExec`！

**核心代码 Diff 精读（`crates/sail-physical-optimizer/src/sort_merge_join.rs`）**：
```diff
+impl PhysicalOptimizerRule for SelectLargeSortMergeJoin {
+    fn optimize(&self, plan: Arc<dyn ExecutionPlan>, config: &ConfigOptions) -> Result<Arc<dyn ExecutionPlan>> {
+        if self.threshold_bytes == 0 || config.execution.target_partitions <= 1 || !config.optimizer.repartition_joins {
+            return Ok(plan); // ◀── 禁用/单分区/禁止重分区直接跳过
+        }
+        let statistics = StatisticsContext::new_with_registry(crate::sail_statistics_registry());
+        plan.transform_up(|node| {
+            let Some(join) = node.downcast_ref::<HashJoinExec>() else { return Ok(Transformed::no(node)); };
+            // ◀── 只看 Partitioned（不碰小表 CollectLeft 广播），跳过 null_aware 与不支持的 JoinType
+            if !matches!(join.partition_mode(), PartitionMode::Partitioned)
+                || join.null_aware || !is_smj_supported_join_type(*join.join_type()) {
+                return Ok(Transformed::no(node));
+            }
+            // ◀── JoinSelection 已把较小端换到左表，只看左表（build 端）内存体积
+            let Ok(stats) = statistics.compute(join.left().as_ref(), &StatisticsArgs::new()) else { ... };
+            let Some(&left_bytes) = stats.total_byte_size.get_value() else { return Ok(Transformed::no(node)); };
+            if (left_bytes as u64) < self.threshold_bytes { return Ok(Transformed::no(node)); }
+            // ◀── 构建 SortMergeJoinExec 并保留 projection；失败则打 debug 日志优雅回退 HashJoin
+            let Ok(mut smj) = SortMergeJoinExec::try_new(...) else { return Ok(Transformed::no(node)); };
+            if let Some(proj) = join.projection.clone() { smj = smj.with_projection(proj)?; }
+            Ok(Transformed::yes(Arc::new(smj)))
+        }).data()
+    }
+}
```

#### 测试增删明细
- **新增 5 个测试函数（覆盖 9 类边界，无删减旧测试；删除了初版无效的 `EmptyExec` 占位断言）**：
  - `converts_large_and_exact_threshold_and_preserves_projection`：验证大于阈值、精确等于阈值（`left_bytes == threshold`）均转换且保留 `projection` schema，小于阈值保持 `HashJoinExec`；
  - `skips_when_disabled_or_config_disallows_repartitioning`：验证 `threshold=0`、`target_partitions=1`、`repartition_joins=false` 均跳过；
  - `skips_broadcast_absent_stats_null_aware_and_unsupported_join_types`：验证 `CollectLeft`、`Precision::Absent`、`null_aware=true`、`LeftMark` 均跳过；
  - `handles_join_filters_and_falls_back_cleanly_if_smj_rejects`：遍历 8 种 `JoinType` + `JoinFilter`，验证均不报错且保持 schema 一致；
  - `full_optimizer_pipeline_inserts_repartition_and_sort_and_matches_hash_join`：端到端跑完整 `get_physical_optimizers` 流水线，验证插入了 `RepartitionExec` + `SortExec`，且实际执行结果与 `HashJoinExec` 逐行一致。
- **1 TB TPC-H SF1000 端到端实测与瓶颈优化**（2026-12-16，独立 `systemd-run --user --scope -p MemoryMax=64G -p MemorySwapMax=0` + `FairSpillPool=32 GiB` + Storage Shuffle `lz4`）：
  - 全量验证（`sort_merge_join_threshold_bytes=2 GiB`）：**`q5` 468.9 s (`rows=5`) / `q8` 537.8 s (`rows=2`) / `q9` 537.2 s (`rows=175`)**，**3/3 全部通过，0 OOM、0 超时**（注：必须开启 `SAIL_RUNTIME__MEMORY_POOL__TYPE=fair` 有界内存池，`SortExec` 才会触发落盘）。
  - 结合 **Storage Shuffle 流式读写（`aafec1e`）+ Worker 级 AQE（`1ab2eff`）+ 调优阈值（`SMJ>=10 GiB`, `AQE Bcast<=64 MiB`）** 对 `q5` 做 `/usr/bin/time -v` 前后对比：
    - 峰值 RSS：从流式前的 ~38 GiB 降至 **23.67–24.07 GiB**（`Swaps: 0`，`Major page faults: 0`）；
    - 耗时：**485.1 s → 384.5 s（-20.8%，省 100.7 s）**；
    - 写盘量：**206.3 GiB → 114.0 GiB（-44.7%，省 92.3 GiB）**；读盘量：**361.6 GiB → 285.9 GiB（-20.9%）**；用户态 CPU **-36.6%**（避免对 3.4 GiB 的过滤后 `orders` 错切 SMJ 导致 60 亿行 `lineitem` 全量外排）。

#### 风险与缓解
- **风险**：依赖编译期统计估算，阈值设低会误伤可放进内存的中大 Join（放弃 HashJoin 动态过滤并引入排序开销）；且新增了用户配置项。
  - **缓解**：默认 `0`（完全关闭），零影响现有行为；建议先留本地 `dev` 或开 Issue 与维护者讨论。

---

### 12. PR 9（本地独立 PR 就绪，第一梯队推荐发）：Storage Shuffle 流式读写（Multipart 写 + Arrow `StreamDecoder` 读）

- **本地独立 PR 分支 / Commit**：`pr/storage-shuffle-streaming-io`（`b6974cc`, 基于最新 `upstream/main` `62a53f7`；`dev` 上 commit `aafec1e`）
- **改动文件与行数**：
  - `crates/sail-execution/src/stream/storage/core.rs`：**`+546 / -69`**（单文件独立 PR，与 #3323 解耦，直接呼应上游 **Issue #2987** 及 `@linhr` 在 #3324 提出的 streaming read/write 方向）

#### 先听一个 2 分钟的故事（假设听众完全不懂 Sail / DataFusion）

> **一句话定位**：以前 Shuffle 读写像“必须用卡车一次性拉完整车 128 MB 货再整车卸”，把内存撑爆；改成“传送带 5 MB 一小箱边装边发、读端边收边解码”，1 TB 查询峰值内存直降 37%！

1. **前置背景：Storage Shuffle 为什么会吃掉几十 GB 内存？**
   - **写端旧做法**：Worker 写 Shuffle 文件时，把所有数据先塞进一个内存 `Vec<u8>`，非要攒满 **128 MiB** 才一次性 `store.put()` 上传。64 个输出通道同时写，单写缓冲就能吃掉数 GB 堆内存！
   - **读端旧做法**：下游读 Shuffle 文件时，一口气 `store.get().bytes()` 把整个 **128 MiB** 文件全读进内存，再整块丢给解码器！
2. **核心洞察：为什么是 `5 MiB`、`put` vs `multipart`、本地盘怎么处理、以及读端怎么流式解码？**
   - **改之前 vs 改之后全景对比**：
     ```text
     [改之前：整文件攒满再读写（默认单文件上限 128 MiB）]
       写端：上游 Batch ──▶ 一直往内存 Vec<u8> 里塞 ──▶ 攒满 128 MiB ──▶ 一次性 store.put(128 MiB)
       读端：store.get() ──▶ .bytes().await 一次性把整份 128 MiB 吃进内存 ──▶ 同步 StreamReader 解码

     [改之后：边攒边发、边拉边解]
       写端：上游 Batch ──▶ 编码进 Vec<u8> ──▶ 每满 5 MiB 切一片发走并立刻释放内存（手里永远只留 < 5 MiB 尾巴）
       读端：store.get() ──▶ 每次只拉一小块字节（如 1 MiB）──▶ 喂给 Arrow StreamDecoder ──▶ 凑够 1 个 Batch 立刻吐给下游并丢弃旧字节
     ```
   - **`put` vs `multipart` 与为什么偏偏是 `5 MiB`**：
     - **`put`** 是单次整文件上传（1 次 RPC，延迟最低）；**`multipart`** 是分片流式上传（开启会话 → 分片上传 `put_part` → `complete` 合并）。
     - AWS S3 / GCS / Cloudflare R2 等对象存储协议硬性规定：**除最后一片外，前面每一片必须 ≥ 5 MiB**，R2 甚至要求前面所有非尾片**严格等长**。
     - 因此 Sail 采用**懒升级（Lazy Promotion）**：文件总大小 **≤ 5 MiB** 时走单次 `put()`（零多余 RPC）；一旦超过 5 MiB 立刻升级为 `multipart`，每次精确切出 `5 MiB` 发走并释放内存，最后把不足 5 MiB 的尾巴作为尾片提交（出错或 Drop 自动 `abort()` 防孤儿分片）。
   - **写到本地盘（`LocalFileSystem`）为什么也用 `5 MiB` 而不是 `4 KB`？**
     - Sail 底层统一走 `object_store` 接口，`LocalFileSystem::put_multipart` 底层就是打开本地临时文件顺序 `write_all` 到 OS Page Cache、`complete()` 时原子 `rename`。
     - 若按 `4 KB` 页大小在用户态调 async `put_part`，128 MiB 要触发 32,768 次 syscall 与异步调度，纯耗 CPU；而 **`5 MiB`** 在本地盘上是高吞吐大块顺序写（128 MiB 仅 26 次写入），单通道内存又只占 5 MiB，还能和 S3/GCS/R2 共用一套代码。本地盘真正单独调优的是**读端块大小**（从默认 64 KB 调到 **1 MiB**，减少 blocking 线程池切换）。
   - **读端 `StreamDecoder` 如何一步步流式解码？**
     - Arrow IPC 是纯顺序追加的消息帧流（Schema 头 + 若干 `RecordBatch` 帧 + EOS 尾标）。读端每次只拉一小块字节喂给非阻塞增量状态机 `StreamDecoder`：凑齐 1 个完整 `RecordBatch`（通常几百 KB）就立刻 `yield` 给下游算子并释放已解码字节，只保留未凑齐的半截零头拼下一块字节；EOF 时调 `decoder.finish()` 校验完整性，防截断文件被静默吞掉。

> **面试 30 秒口述版（STAR）**：
> “在 1 TB TPC-H 压测中，Storage Shuffle 原先整块缓冲 128 MiB 再 `put`、读端整块 `get().bytes()` 吃进内存导致峰值 RSS 高达 38 GiB。我利用 Arrow IPC 顺序追加特性，将写端改造成 5 MiB 分片的 Multipart 流式上传（小文件保留单次 `put`、异常/Drop 自动 `abort`），读端改为零拷贝 `into_stream()` + 非阻塞 `StreamDecoder` 增量解码，且保持 100% 标准 Arrow IPC 格式。实测 1 TB `q5` 峰值 RSS 直降 37%（38 GiB → 23.7 GiB）。”

#### 修复前 vs 修复后：核心代码改动与零拷贝流式读写流程
**为什么 Arrow IPC 可以「分段掏空缓冲区」做流式上传？**
Arrow IPC `StreamWriter<Vec<u8>>` 是纯顺序追加格式（先写 Schema 消息，再依次追加每个 `RecordBatch` 消息，最后写 EOS 尾标），**永远不会回退 seek**。因此每攒满 `5 MiB` 就用 `std::mem::take(writer.get_mut())` 把已编码字节掏出来交给 S3/GCS `MultipartUpload::put_part()`，底层落盘的依然是 **100% 标准连续的 Arrow IPC 流**！

```text
[写端：StorageStreamSink (crates/sail-execution/src/stream/storage/core.rs)]
  每个 RecordBatch 到达 write(batch):
    ├─ 编码进内部 Vec<u8>（Arrow StreamWriter）
    ├─ 若文件总大小未超 5 MiB（DEFAULT_MULTIPART_CHUNK_SIZE）就 commit/flush：
    │    └─ 走单次 store.put()（1 次 RPC，小文件零额外开销！）
    └─ 若缓冲 >= 5 MiB 且未达 max_file_size（128 MiB）：
         ├─ 懒开启 store.put_multipart(&path)
         ├─ std::mem::take(writer.get_mut()) 掏空缓冲 → upload.put_part(chunk) 立刻释放内存
         └─ flush_file() 写完 EOS 后调 upload.complete()；
            任何错误 / abort() / Drop 均自动调 upload.abort()（Drop 内经 tokio Handle spawn，杜绝 S3 孤儿分片）

[读端：StorageReadState (彻底替换整文件 StreamReader<Cursor<Bytes>>)]
  store.get(&location).into_stream()   ◀── 异步按网络/磁盘 chunk 流式读取，不再整块拉 128 MiB 进内存
    └─> Buffer::from(chunk)（零拷贝包装 Bytes）
    └─> Arrow 60 原生非阻塞 StreamDecoder::decode(&mut pending)
          ├─ 每凑齐一个完整 RecordBatch 立刻 yield 给下游算子
          └─ 对象 EOF 时调 decoder.finish()，截断文件直接报错而非静默丢数据
```
**在 `dev` 上同步清理的内容（`aafec1e`）**：按 `@linhr` 在 #3324 的架构反馈，移除了阻碍流式读写的自定义 12 字节 `SAILSHF1` CRC32 帧头，回归纯标准 Arrow IPC 流；同步将 3 个旧 CRC 测试替换为下方 4 个流式读写与容错生命周期测试。

**核心代码 Diff 精读（`crates/sail-execution/src/stream/storage/core.rs` 读端流式解码）**：
```diff
                     StorageReadState {
                         store: Arc::clone(&store),
                         locations: locations.into_iter(),
-                        reader: None, // ◀── 旧版：整块 store.get().bytes() 一次性吃进 128 MiB 堆内存
+                        byte_stream: None, // ◀── 新版：异步 chunk 流
+                        decoder: StreamDecoder::new(), // ◀── Arrow 60 非阻塞增量解码器
+                        pending: Buffer::from(&[][..]),
                     },
                     |mut state| async move {
                         loop {
-                            if let Some(reader) = state.reader.as_mut() {
-                                match reader.next() {
-                                    Some(Ok(batch)) => return Ok(Some((batch, state))),
-                                    None => state.reader = None,
-                                }
+                            if let Some(byte_stream) = state.byte_stream.as_mut() {
+                                // ◀── 有完整 RecordBatch 立刻吐出，不等整个文件读完
+                                if let Some(batch) = state.decoder.decode(&mut state.pending)? {
+                                    return Ok(Some((batch, state)));
+                                }
+                                match byte_stream.next().await {
+                                    Some(Ok(chunk)) if !chunk.is_empty() => state.pending = Buffer::from(chunk), // ◀── 零拷贝
+                                    None => { state.decoder.finish()?; state.byte_stream = None; } // ◀── EOF 校验防截断
+                                }
                             }
```

#### 测试增删明细（PR 9 `b6974cc`）
- **保留上游全部 3 个原有测试**：`shuffle_prefix_decodes_url_path`、`stream_prefix_includes_channel`、`missing_storage_path_is_invalid`。
- **新增 4 个流式与容错回归测试（基于自研 `ChunkedObjectStore` + `CountingUpload` 计数桩）**：
  - `small_file_uses_single_put_and_streams_back_for_all_compressions`：验证 `None / Lz4 / Zstd` 小文件均走 `put_calls == 1, multipart_calls == 0`，且经 19 字节分块流式读回完全一致；
  - `multipart_streaming_write_and_chunked_streaming_read`：设置 `chunk_size=512` 触发 multipart 分片写入（断言 `multipart_calls == 1, put_calls == 0, part_calls >= 2`），并通过 **17 字节非对齐极小分块**流式读回 6 个 LZ4 压缩 batch，验证逐行一致；
  - `abort_and_drop_clean_up_in_flight_multipart_upload`：分别验证显式 `abort()` 与直接 `drop(sink)` 均真实触发 `upload.abort()`（`abort_calls` 递增至 1 和 2）；
  - `truncated_ipc_stream_returns_error`：截断 IPC 流中间字节，验证流式读端 `decoder.finish()` 正确返回错误。
- **验证**：`cargo test -p sail-execution stream::storage` **7/7 passed**（`dev` 上含 FileSlice/MemoryPool/BroadcastCache 为 **10/10 passed**）；`cargo clippy --no-deps -p sail-execution --lib` 与 `--tests` 双路 `-D warnings` **0 warnings**；1 TB SF1000 `q5` 峰值 RSS 从 ~38 GiB 降至 **23.67 GiB（-37%）**。
- **附：1 TB SF1000 `q5` 分布式 Dynamic Filter 压测结论（2026-12-17）**：在 Blocking Storage Shuffle 下，下游 Stage 12（`orders ⋈ lineitem`）无法在阻塞边界前将动态过滤器推给上游 Stage 10（`lineitem` scan），`lineitem` 写盘量仍为 114.0 GiB 且因无效 bounds 同步超时（600s）。后续需补 DAG Blocking 拓扑检查跳过无效注册，并考虑从 `orders` 侧提前生成 Semi-Join Runtime Filter。

#### 风险与缓解
- **风险 1（R2 等对象存储的等长分片与分片数上限）**：Cloudflare R2 要求 multipart 除最后一片外严格等长，且 S3/R2 限制单文件最多 10,000 片。
  - **缓解**：PR #3360 已实现按固定精确 `chunk_size`（5 MiB）切片发送（100% 兼容 R2）并加入最大分片数自动轮转保护。
- **风险 2（串行 `put_part`）**：单 channel 内分片串行上传以换取最小内存占用，极端大单分区吞吐受限于单路上传延迟。
  - **缓解**：Shuffle 写端天然由 64 个输出 channel 并行分摊，总吞吐已充分打满。

---

### 13. AQE Worker 级广播放大核算 + SMJ Skew Join 回归测试

- **Commit**：`1ab2eff`（已合入 `dev`）
- **改动文件与行数**：
  - `crates/sail-execution/src/driver/actor/options.rs`：**`+9`**（在 `AdaptiveCoalesceOptions` 新增 `broadcast_workers: usize`，由 `DriverOptions::try_new` 按 `worker_max_count.max(worker_initial_count).max(1)` 填充）
  - `crates/sail-execution/src/driver/job_scheduler/adaptive.rs`：**`+113 / -2`**（升级放大系数公式 + 新增 2 个单测）
  - `crates/sail-execution/src/driver/job_scheduler/core.rs` + `bench_support.rs`：补充测试构造字段 `broadcast_workers: 0`（保持旧测试按 task 数 `n` 行为不变）
  - 合计：4 files, **`+162 / -10`**

#### 先听一个 2 分钟的故事（假设听众完全不懂 Sail / DataFusion）

> **一句话定位**：前面我们用 Broadcast Cache + 共享哈希表让同一台机器上的 16 个任务只读 1 次、只建 1 次表；现在 AQE 的成本账本也该更新——按“机器数（Worker 数）”算放大倍数，而不是按“任务数（Task 数）”虚算！

- **串联第 6、7、9 节的最后一块拼图**：
  - **第 6 节**为了防止 64 个任务把小表放大 64 倍，加了保守门槛 `小表 × 任务数 n <= 阈值`；
  - **第 7 节（Broadcast Cache）+ 第 9 节（共享 `PreparedHashJoinBuild`）**落地后，同一台 Worker 进程上无论跑 16 个还是 64 个 Task，广播表都**只从对象存储读 1 次、只在内存里建 1 份哈希表**；
  - 所以真实放大倍数从任务数 `n`（比如 32）降成了 `min(n, Worker 数)`（比如 4），整整放宽了 **8 倍**，释放出大量本该走广播的加速机会！

> **面试 30 秒口述版（STAR）**：
> “在 Worker 级 Broadcast Cache 和共享哈希表落地后，广播的实际内存与 I/O 放大倍数已从 Task 数降为 Worker 数。我将 AQE 的广播成本核算公式从 `small_total * n` 升级为 `small_total * min(n, broadcast_workers)`，同时保留了必须减少任务数的硬门槛，并补齐了 SMJ Skew Join 拆分回归单测（17/17 通过）。”

**核心代码改动**：
1. `DriverOptions::try_new` 按 `worker_max_count.max(worker_initial_count).max(1)` 填充 `AdaptiveCoalesceOptions.broadcast_workers`；
2. 在 `adaptive.rs::convert_to_broadcast_join` 中将放大系数升级为：
   ```rust
   let amplification = if options.broadcast_workers > 0 {
       n.min(options.broadcast_workers)
   } else {
       n
   };
   if small_total.saturating_mul(amplification as u64) > options.broadcast_join_threshold_bytes {
       return false;
   }
   ```
   同时保留 `n < partitions`（必须实际减少 probe 任务数）硬门槛，既释放了更多合法的 Broadcast Join 机会，又彻底杜绝了无收益的读放大。

**核心代码 Diff 精读（`crates/sail-execution/src/driver/job_scheduler/adaptive.rs`）**：
```diff
-    if small_total.saturating_mul(n as u64) > options.broadcast_join_threshold_bytes {
+    // ◀── 同 Worker 共享 Broadcast Cache + PreparedHashJoinBuild，放大系数从任务数 n 降为 min(n, workers)
+    let amplification = if options.broadcast_workers > 0 {
+        n.min(options.broadcast_workers)
+    } else {
+        n
+    };
+    if small_total.saturating_mul(amplification as u64) > options.broadcast_join_threshold_bytes {
         return false;
     }
```

#### 测试增删明细
- **新增 2 个测试（无删减旧测试）**：
  - `sort_merge_join_skew_join_splits_skewed_partition`：构造双侧带 `SortExec` 的 4 分区 `SortMergeJoinExec`（右表分区 0 为 1000 字节 vs 中位数 10 字节），验证 `find_skewed_partitions` 准确识别并拆分为 4 片；
  - `adaptive_broadcast_join_uses_worker_amplification_factor`：验证 8→4 分区合并、小表 400B、阈值 1000B 场景下，`broadcast_workers=0`（400×4=1600>1000）拒绝转换，而 `broadcast_workers=2`（400×2=800≤1000）成功转为 Broadcast Join。
- **验证**：`cargo test -p sail-execution driver::job_scheduler::adaptive` **17/17 passed**。

---

### 14. 跨 Blocking Storage Shuffle 的分布式 Semi-Join Bloom Filter 剪枝（2026-12-18）

- **状态**：已合入 `dev`（经过 Claude Opus 5.5 跨模型 Review 并修复全部 6 项有效建议 + 45/45 单元测试 + 1 TB TPC-H SF1000 与 TPC-DS SF100 99q 全量实测验证）
- **改动文件**：新增 2 个核心模块（`bloom_filter.rs`、`plan/runtime_filter_collect.rs`）+ 更新 17 个文件（`dynamic_filter.rs`、`topology.rs`、`state.rs`、`core.rs`、`adaptive.rs`、`preparation.rs`、`task_runner/actor/*`、`physical.proto`、`proto/codec.rs`、`Cargo.toml` 等）

#### 先听一个 2 分钟的故事（假设听众完全不懂 Sail / DataFusion）

> **一句话定位**：在落盘 Shuffle 架构下，传统“下游 Join 算完再反推上游扫描”的动态过滤完全失效；我们把过滤器的生产端**前移到小表落盘阶段**，用紧凑的 **Bloom Filter（布隆过滤器）** 在大表写盘 Shuffle 之前直接砍掉 **80%–99%** 的废数据，让 1 TB 查询直接快了 **2–3 倍**！

1. **前置背景：什么是动态过滤（Runtime Filter），为什么旧机制在落盘 Shuffle 下“彻底失灵”？**
   - 做 `小表 ⋈ 60 亿行大表` 时，如果能把小表里的有效 Key 提前发给大表扫描端，大表就能在读磁盘时直接把 95% 匹配不上的行扔掉，省掉 95% 的 Shuffle 写盘和网络传输。
   - **旧机制为什么失灵（两道死穴）**：
     1. **时间先后死穴**：DataFusion 原生动态过滤由**下游 Join 阶段**产出，再反向推给**上游大表扫描**。但 Storage Shuffle 是**阻塞落盘（Blocking）**的——大表必须先全部扫完并写盘，下游 Join 才会启动！等下游 Join 启动时，60 亿行大表早就全写完 102 GiB 磁盘了，黄花菜都凉了（甚至还引发了 `q5` 600s 超时）！
     2. **Min/Max 范围死穴**：旧机制只推 `min <= key <= max`，可 TPC-H 里过滤后的小表 Key 均匀撒在全值域（min=1, max=1.5 亿），范围过滤几乎 **0% 剪枝率**！
2. **我们的解法（对标 Spark DPP / Databricks Photon 的 Semi-Join Reduction）**：
   - **前移生产端**：在小表扫描/Shuffle 落盘阶段（Stage A）顶部顺手挂一个轻量旁路算子 `RuntimeFilterCollectExec`，零额外 I/O 边写 Shuffle 边建一个 **256-bit 分块布隆过滤器（Split-Block Bloom Filter）**；
   - **Driver 端 O(1) 增量合并**：64 个分区一汇报，Driver 立刻按位 OR 合并进**单份**位图（内存恒定 1×，而非 64×），若填充率 >85% 说明过滤不了什么，自动短路放弃不浪费探测 CPU；
   - **DAG 调度加边 + 传递剪枝**：在任务 DAG 里加一条无环边 `小表 Stage A → 大表扫描 Stage B`，等小表几秒跑完、Driver 把合并好的 Bloom Filter 按 Worker 去重下发后，再启动大表扫描——**在写盘 Shuffle 之前直接扔掉 80%–99% 无效行**！甚至还能跨多表内连接传递（如 Q9 用 5% 选择性的 `part` 同时剪枝 277 GiB `lineitem` 和 47 GiB `partsupp`）！

> **面试 30 秒口述版（STAR）**：
> “在 Blocking Storage Shuffle 架构下，原生‘下游 Join 反推上游扫描’的动态过滤因阻塞屏障彻底失效，且 Min/Max 对均匀分布 Key 剪枝率为 0%，导致 1 TB TPC-H `q5/q8` 写出上百 GB 无效 Shuffle。我设计并实现了跨 Blocking Shuffle 的分布式 Semi-Join Bloom Filter 剪枝：将收集点前移至 Build Stage 旁路构建 256-bit Split-Block Bloom Filter，Driver 端 O(1) 增量 OR 合并并带 85% 饱和短路，通过无环 DAG 依赖边在 Probe 大表写盘前向量化剪枝，并支持多表内连接传递传播。实测 1 TB SF1000 `q8` 提速 **3.14×（538s→171s，写盘 -97%）**、`q5` **-65%（485s→172s）**、`q9` **-43%（537s→306s）**，TPC-DS 99/99 零偏差。”

#### 优化后是怎么工作的？涉及哪些组件及端到端协同流程
核心思路类似 Spark DPP / Databricks Photon / Velox 的 **Semi-Join Reduction**：**把动态过滤器的生产端从下游 Join Stage（Stage C）前移到 Blocking Build Stage（Stage A）**，在 Build 端写 Shuffle 时顺手构建紧凑的 **Split-Block Bloom Filter**，并在调度 DAG 中加一条无环边 `Stage A → Stage B`，让 Build 端先跑完、Driver 合并并下发全局 Bloom Filter 后再启动 Probe 大表扫描，在 **Shuffle 写盘之前** 直接砍掉 80%–99% 的无效行！

```text
[Planning 阶段 - Driver]
  JobGraph::try_new()
    └─> plan_blocking_semi_join_filters()
          ├─ 识别 Blocking HashJoinExec / SortMergeJoinExec（仅 Inner/Left/LeftSemi/RightSemi + NullEqualsNothing）
          ├─ 穿透 Storage Merge Stage + 中间 Inner Join（含 Projection 列重映射）定位 Build Origin 与 Probe DataSourceExec
          ├─ 安全防护：拒绝含 fetch/Limit 的 Probe、拒绝多消费者共享 Scan/CTE、拒绝 >60M 行超大 Build、保证 Stage DAG 无环
          ├─ Build Stage 顶部套 RuntimeFilterCollectExec；Probe Scan 上方套 FilterExec(DynamicFilterPhysicalExpr)
          └─ 返回额外调度边 (build_stage, probe_stage)
    └─> JobTopology::try_new_with_dependencies()
          └─ 做 Region 级可达性无环校验，写入 Probe Region → Build Region 依赖边
    └─> DynamicFilterCoordinator::register_job()
          ├─ 注册新的 RuntimeFilterCollectExec 路由
          └─ 对旧的「Producer 阻塞依赖 Consumer」的不可达动态过滤器立即 mark_complete() 并跳过注册（根治 600s 超时）

[Runtime 执行阶段 - Build Stage A → Driver → Probe Stage B]
  1. Build Stage A 各分区在 Worker 上流式执行：
     RuntimeFilterCollectExec 零额外 I/O 旁路观测每个 RecordBatch 的 Build Key，写入 256-bit SplitBlockBloomFilter；
     流 EOF 时按饱和度（>85% 退化为 lit(true)）/ 空分区（lit(false)）更新 DynamicFilterPhysicalExpr 并 mark_complete()。
  2. Happens-Before 屏障（TaskRunner preparation.rs + watch_producer_dynamic_filter）：
     Worker 将分区 Bloom Filter 经 LZ4 压缩后通过 ReportDynamicFilterUpdate RPC 发给 Driver，
     仅当 await_on_eof=true（RuntimeFilterCollectExec）时等待 Driver RPC ACK 完成后，才回报 TaskStatus::Succeeded。
  3. Driver 端 O(1) 内存增量合并（DynamicFilterCoordinator::report_update）：
     每收到一个 Build 分区报告，立刻按位 OR 并入单个 MergedBloomState（峰值内存仅 1× filter_size，而非 P×），
     若任意时刻 fill_ratio > 0.85 或出现混合非 Bloom 谓词则立即短路降级为 noop_complete()。
  4. Probe Stage B 启动前下推（register_consumer_target + DynamicFilterRegistry）：
     Build Stage A 全部完成后，JobTopology 解锁 Probe Stage B；
     Driver 按 Worker 去重推送合并后的单一 BloomFilterPhysicalExpr（每个 Worker 仅推 1 次，而非每 Task 1 次）；
     Worker 侧 FilterExec(DynamicFilterPhysicalExpr) 在 Parquet 解码后、Repartition/ShuffleWriteExec 前直接向量化过滤无效行！
```

#### 各核心组件职责
1. **`SplitBlockBloomFilter` & `BloomFilterPhysicalExpr`**（`crates/sail-execution/src/bloom_filter.rs`）：
   - 采用与 Parquet/Impala 一致的 256-bit（8×`u32`）缓存行对齐分块结构 + 跨进程确定性 Hash（SplitMix64 / FNV-1a），天然支持多分区无损按位 OR 合并；
   - 支持 `Int32/Int64/UInt32/UInt64/Date32/Date64/Utf8/LargeUtf8/Utf8View` 向量化探测，NULL 键严格返回 `false`（符合 SQL `NullEqualsNothing` 语义）；
   - `lz4_flex` 压缩序列化 + 解压前 4 字节长度头校验（防解压炸弹）。
2. **`RuntimeFilterCollectExec`**（`crates/sail-execution/src/plan/runtime_filter_collect.rs`）：
   - 透传 `ExecutionPlan`，保持原 Stage 的 Schema/Partitioning/Ordering 不变；流 EOF/Error/Drop 均保证 `mark_complete()` 绝不挂死。
3. **跨 Blocking 规划与协调**（`crates/sail-execution/src/dynamic_filter.rs`）：
   - 多跳穿透 Storage Merge Stage 与中间 Inner Join（支持如 `q5` 的 `supplier → (orders ⋈ lineitem)`、`q8` 的 `part → (orders ⋈ lineitem)`）；
   - 自适应 Sizing：有行数统计按 `10 bits/key` 分配；无行数统计时优先按 `build_scan_bytes / 64` 估算使小维表保持 L2/L3 缓存友好（几百 KiB），Join Stage Build 按 Probe 规模分档（`>=50 GiB` 用 16 MiB、`>=5 GiB` 用 2 MiB、其余 256 KiB）。
4. **拓扑与 AQE 协同**（`topology.rs`、`state.rs`、`adaptive.rs`）：
   - `JobTopology::try_new_with_dependencies` 支持 Range Shuffle 重建时保留额外依赖边，并做 Region 级环检测；
   - `adaptive.rs` 的 `is_shuffle_merge_stage` 穿透 `RuntimeFilterCollectExec`，完整保留 AQE Coalesce / Broadcast / Skew Join。
5. **Worker 侧 Happens-Before 与安全取消**（`task_runner/preparation.rs`、`task_runner/actor/*`）：
   - `ProducerDynamicFilter::await_on_eof` 仅对 `RuntimeFilterCollectExec` 开启（避免命中共享 `PreparedHashJoinBuild` 的旧 `HashJoinExec` 因不调 `mark_complete()` 而挂死），且 ACK 等待纳入 `tokio::select!` 响应任务取消。
6. **Protobuf 编解码**（`proto/sail/plan/physical.proto`、`proto/codec.rs`）：
   - 新增 `ExtendedPhysicalExprNode::BloomFilter`（field 9）与 `ExtendedPhysicalPlanNode::RuntimeFilterCollect`（field 86）。

**核心代码 Diff 精读（Driver 端 O(1) 增量 OR 合并 & Blocking 跳过）**：
```diff
 // crates/sail-execution/src/dynamic_filter.rs
+ // 1. register_job(): 若 Producer 阻塞依赖 Consumer（旧版跨 Blocking 死锁/600s 超时根因），直接跳过并完成
+ if let Some(p_stage) = producer_stage
+     && consumer_stages.iter().any(|c_stage| blocking_deps[p_stage].contains(c_stage))
+ {
+     mark_stage_consumer_filter_complete(graph, &consumer_stages, filter_id);
+     continue;
+ }
+
+ // 2. report_update(): 64 个 Build 分区到达时直接按位 OR 并入单个 MergedBloomState（内存恒定 1×，而非 64×）
+ if let Some(bloom_expr) = e.downcast_ref::<BloomFilterPhysicalExpr>() {
+     match &mut state.merged_bloom {
+         Some(merged) if !merged.saturated => {
+             if merged.filter.merge(bloom_expr.filter()).is_err()
+                 || merged.filter.fill_ratio() > MAX_BLOOM_FILL_RATIO {
+                 merged.saturated = true; // ◀── 超过 85% 饱和度自动短路降级为 lit(true)，不浪费探测 CPU
+             }
+         }
+         None => { state.merged_bloom = Some(MergedBloomState::new(...)); }
+     }
+     expr = None; // ◀── 立刻释放单分区位图内存
+ }
+
+ // 3. register_consumer_target(): 按 Worker 去重，每个 Worker 只推 1 次合并后的 Bloom Filter
- state.consumer_targets.insert(target);
- if let Some(payload) = &state.latest_payload { replays.push((filter_id, payload.clone())); }
+ if state.consumer_targets.insert(target) && let Some(payload) = &state.latest_payload {
+     replays.push((filter_id, payload.clone()));
+ }
```

#### 跨模型 Review（Claude Opus 5.5）发现与修复 + 后续三项深度加固
- **首轮 Review 修复 6 项有效问题**：Probe 端禁止下推到带 `fetch()` 限行算子下方、禁止过滤多消费者共享 Scan/CTE、`JobTopology` 增加 Region 级环检测并改为遍历 `task_to_region`、LZ4 解压前置长度校验、Driver 混合谓词防御降级、Worker ACK 等待响应 `cancel`，以及魔数常量化。
- **后续三项加固（经 Claude Opus 5.5 两轮交叉审查 PASS）**：
  1. **动态过滤 Producer Schema 越界修复（`resolve_producer_filter_schema`）**：此前 DataFusion 将 `HashJoinExec` 动态过滤下推到带投影的 `ParquetSource` 时，谓词携带未投影的表列索引（如 `s_nationkey@3`），但 `join.right().schema()` 只有投影后的 2 列，导致大量 `failed to process dynamic filter` WARN 刷屏。现按优先级匹配 `base` → 消费者 `ParquetSource::table_schema()`（含文件列 + Hive 分区列）→ 无歧义字段补齐，实测 WARN 降至 **0 条**；
  2. **`stage_file_scan_bytes()` 分片字节范围重复累加 Bug 修复**：此前直接累加 `file.object_meta.size`，当 DataFusion 将单个大文件按 `file.range` 切成 20–300 个 byte-range split 时，扫描量被虚高 20×–300×（10 GiB `part` 被误算成 206 GiB，62 GiB `orders` 被误算成 18.8 TB），导致大表误判。现按 `file.range` 实际区间长度累加；
  3. **`MAX_BLOOM_BUILD_SCAN_BYTES = 16 GiB` 启发式上限**：在缺少行数统计时，原始 Parquet 扫描量 > 16 GiB（按 64 B/row 约 2.68 亿行）的超大 Build 表直接规划期跳过，避免必然饱和的 Bloom Filter 拖慢 Probe 启动。

#### 实测结果与回归验证
- **单元测试**：`cargo test -p sail-execution --lib -- bloom_filter dynamic_filter topology adaptive` **49/49 passed**（新增 14 个回归与集成测试，覆盖 HashJoin/SMJ、不安全 JoinType/`NullEqualsNull`、带 `fetch` Limit 防护、三表星型 Join 穿透投影、超大 Build 行数/扫描量跳过与紧凑 Sizing、多分区按位 OR 合并/空分区/饱和短路/Worker 去重推送、不可达旧过滤器跳过、Parquet 投影/未投影/Hive 分区列 Schema 解析、`file.range` 分片字节统计、Protobuf 往返）。
- **1 TB TPC-H SF1000 端到端实测**（4 Worker × 256 Slots，64 GiB MemoryMax，0 Swap，无 Fat LTO，**全程零手工 SMJ 阈值**、`SCHEMA_WARN_COUNT = 0`）：
  - **`q3`**（`rows=10`）：**600 s 超时 → 193.0 s** 稳过（`await_on_eof` 根治 Top-K `SortExec` 挂死）；
  - **`q5`**（`rows=5`）：**485.1 s（调优后 302.3 s；旧 DynFilter 600s 超时）→ 171.9–174.3 s**（**-64.6% / -43.1%**，反超单机 Local 214.58 s）；Shuffle 峰值落盘 **101.9 GiB → 24.8 GiB（-75.7%）**；
  - **`q8`**（`rows=2`）：**537.8 s → 171.5 s（-68.1%，3.14×）**，反超单机 Local（209.95 s）18%+；Shuffle 峰值落盘压至 **2.22 GiB（-97%+）**；
  - **`q9`**（`rows=175`）：**537.2 s → 365.01 s（-32.1%，省 172.2 s）**，且在单机 Local 80 GiB OOM 失败的场景下 64 GiB 稳过；
  - **`q7`**（`rows=4`）：**194.84 s** 稳过。
- **TPC-DS SF100 全量 99q 回归**：**99/99 全部通过，与 Local 行数 0 偏差**（旧 `D_storage_aqe_dyn` 仅 92/99）；Sizing 修复后 5 条多 Join 慢查询总耗时从 `180.6 s → 64.5 s`（`q24` `-84.8%`、`q50` `-66.9%`、`q16` `-66.6%`、`q17` `-61.8%`）。

#### 风险与缓解
- **风险 1（串行化延迟）**：新增 `Build Stage → Probe Stage` 依赖边会推迟 Probe Scan 启动；若 Build Stage 很慢且最终 Bloom 饱和，会白等 Build 耗时（如 SF1000 `q3` 的 1.4 亿行 `orders ⋈ customer`）。
  - **缓解**：已内置 `MAX_BLOOM_BUILD_ROWS = 60M` 编译期基数门槛与 `build_scan_bytes > probe_scan_bytes` 防护；在有表统计信息时自动跳过超大 Build。
- **风险 2（内存占用）**：高并发下每个 Build Task 持有一个分区 Bloom Filter。
  - **缓解**：小维表按 `build_scan_bytes / 64` 紧凑分配（数百 KiB），大表上限封顶 16–32 MiB，Driver 端 O(1) 增量合并、Worker 端全任务共享单份 `Arc<BloomFilterPhysicalExpr>`，SF1000 实测全程 0 Swap。

---

### 15. 零魔数自动内存感知：SMJ 自动切换阈值与 Worker 缓存动态预算（2026-12-18）

- **状态**：已合入 `dev`
- **涉及文件**：`crates/sail-common/src/config/application.rs`、`crates/sail-session/src/session_factory/server.rs`、`crates/sail-execution/src/stream/storage/core.rs`、`crates/sail-execution/src/task_runner/prepared_build.rs`、`driver/actor/{options,core}.rs`、`worker/actor/{options,core}.rs`、`task_runner/actor/{options,core}.rs`

#### 先听一个 2 分钟的故事（假设听众完全不懂 Sail / DataFusion）

> **一句话定位**：让用户自己填“多少 GB 切 SMJ”或写死“缓存 256 MB”都不现实——用户根本不知道该填多少！改成引擎**自动读取容器 cgroup / 物理内存**，按比例动态推导所有阈值，做到真正的开箱即用。

1. **痛点在哪？（没人知道该填 `2 GiB` 还是 `20 GiB`）**
   - 此前有两个地方高度依赖拍脑袋数字：① `sort_merge_join_threshold_bytes` 默认是 `0`（关闭），用户不知道该填多少——填小了中小查询慢 2 倍，填大了大查询照样 OOM；② Worker 的广播缓存和共享哈希表缓存写死 `64 MiB / 256 MiB`，放 512 MiB 小容器里太大，放 64 GiB 大机器上又太抠门。
2. **怎么改的？（读 cgroup 内存 + 按集群/单机动态比例推导）**
   - 复用容器内存感知（取 Linux cgroup `memory.max`、物理内存与 `MemoryPool` 上限的合理值，单机多 Worker 自动除以 Worker 数防超卖）：
     - **SMJ 切换阈值**：默认自动取**集群总内存的 25%**（下限 256 MiB），用户若显式配置则优先尊重用户覆盖；
     - **Worker 缓存预算**：每类缓存默认取 **Executor 内存的 5%**（夹紧在 `[64 MiB, 2 GiB]`），单条上限为总预算的 25%。

> **面试 30 秒口述版（STAR）**：
> “此前 SMJ 切换阈值和 Worker 缓存上限依赖用户手工调参或硬编码魔数，在不同规格容器下极易配置失配。我基于容器 cgroup 内存与 `MemoryPool` 配额设计了零魔数自动预算推导：自动按集群内存 25% 设定 SMJ 阈值、按 Executor 内存 5%（夹紧 64 MiB–2 GiB）设定缓存上限，并处理了单机多进程共享宿主机的防超卖切分。整个 1 TB TPC-H SF1000 22/22 通关全程零手工 SMJ 阈值调参。”

#### 核心代码改动与自动推导公式（不看 diff 也能懂）
复用 Sail 已有的 `sail_common::process_memory::available_memory()`（自动读取 Linux **cgroup v2 `memory.max`** / **cgroup v1 `memory.limit_in_bytes`** 与宿主机物理内存 `sysconf` 的最小值），在 `AppConfig` 上新增 4 个纯函数方法，全链路零手工配置自动生效：

```text
AppConfig::effective_executor_memory_bytes()
  ├─ 若配置了有界 MemoryPool (Fair / Greedy, max_size > 0) → 直接取 max_size
  └─ 否则取 available_memory()（兜底 4 GiB）
       └─ LocalProcessCluster / LocalCluster 多 Worker 共享宿主机 → 除以 worker_count（防 N 倍超卖）

AppConfig::effective_cluster_memory_bytes()
  ├─ Local 模式 → executor_mem
  └─ 分布式模式 → executor_mem × workers

1. 自动 HashJoin → SMJ 切换阈值 (ServerSessionFactory → SelectLargeSortMergeJoin):
   effective_sort_merge_join_threshold_bytes():
     ├─ 用户显式配置 > 0 → 优先尊重用户覆盖
     └─ 默认 0（自动）   → max(cluster_mem × 25%, 256 MiB)
        例：4 × 8 GiB 集群 → 自动得 8 GiB；80 GiB 单机 → 自动得 20 GiB；SF100 小查询完全不受影响

2. 自动 Worker 级缓存预算 (DriverOptions / WorkerOptions → StorageBroadcastCache & PreparedHashBuildCache):
   effective_worker_cache_budget():
     ├─ max_total_bytes = clamp(executor_mem × 5%, 64 MiB, 2 GiB)   ◀── 两缓存合计占 Executor 内存 10%
     └─ max_entry_bytes = max(max_total_bytes / 4, 16 MiB)          ◀── 单条不超过缓存总量的 25%
        例：512 MiB 容器 → 64/16 MiB；8 GiB Worker → 409/102 MiB；64 GiB Worker → 封顶 2 GiB / 512 MiB
```

**核心代码 Diff 精读（`crates/sail-common/src/config/application.rs` & `server.rs`）**：
```diff
 // crates/sail-common/src/config/application.rs
+ pub fn effective_sort_merge_join_threshold_bytes(&self) -> u64 {
+     const MIN_AUTO_SMJ_THRESHOLD_BYTES: u64 = 256 * 1024 * 1024;
+     if self.optimizer.sort_merge_join_threshold_bytes > 0 {
+         self.optimizer.sort_merge_join_threshold_bytes // ◀── 用户显式配置优先
+     } else {
+         (self.effective_cluster_memory_bytes() / 4).max(MIN_AUTO_SMJ_THRESHOLD_BYTES) // ◀── 默认取集群内存 25%
+     }
+ }
+
+ pub fn effective_worker_cache_budget(&self) -> (usize, usize) {
+     let raw_total = ((self.effective_executor_memory_bytes() as u128 * 5) / 100) as usize;
+     let max_total = raw_total.clamp(64 * 1024 * 1024, 2 * 1024 * 1024 * 1024); // ◀── 每缓存 5%，夹紧 [64 MiB, 2 GiB]
+     (max_total, (max_total / 4).max(16 * 1024 * 1024)) // ◀── 单条上限为总预算 25%
+ }

 // crates/sail-session/src/session_factory/server.rs
- sort_merge_join_threshold_bytes: self.config.optimizer.sort_merge_join_threshold_bytes,
+ sort_merge_join_threshold_bytes: self.config.effective_sort_merge_join_threshold_bytes(),
```

#### 测试覆盖
- `sail-common`: `auto_memory_budgets_scale_with_memory_pool_and_cluster_size` 验证 4×8 GiB 集群自动推导 8 GiB SMJ 阈值、用户显式覆盖优先、512 MiB 下限夹紧与 128 GiB 上限封顶；
- `sail-execution`: `stream::storage` 与 `prepared_build` 全部单测通过，且 `sail-session` 全量编译检查通过。

---

### 16. `SpillableHashJoinExec`：可落盘 Grace Hash Join 与单键倾斜外排兜底（2026-12-19）

- **状态**：已合入 `dev`（默认开启 `optimizer.enable_spillable_hash_join = true`）
- **详细设计文档**：[spillable_hash_join_design.md](./spillable_hash_join_design.md)
- **涉及文件**：`crates/sail-physical-plan/src/spillable_hash_join.rs`（新增）、`crates/sail-physical-optimizer/src/spillable_hash_join.rs`（新增）、`crates/sail-physical-optimizer/src/lib.rs`、`crates/sail-common/src/config/application.{rs,yaml}`、`crates/sail-session/src/session_factory/server.rs`、`crates/sail-execution/proto/sail/plan/physical.proto`、`crates/sail-execution/src/proto/codec.rs`、`crates/sail-execution/src/driver/job_scheduler/adaptive.rs`、`crates/sail-execution/src/dynamic_filter.rs`、`crates/sail-execution/src/job_graph/mod.rs`、`crates/sail-physical-plan/src/shared_cte/blocking.rs`

#### 先听一个 2 分钟的故事（假设听众完全不懂 Sail / DataFusion）

> **一句话定位**：DataFusion 原生 `HashJoin` 至今不支持落盘，只要 Build 表稍微超出内存就直接 OOM 崩溃；我们给它穿了一层零侵入的“防弹外衣”——**内存放得下时 0 开销直跑原生 HashJoin，放不下时自动拆成 16 路 Grace Hash Join 写磁盘、遇到极端单键倾斜自动退化外部排序归并，1 TB Q9 峰值内存狂降 10 倍以上（80 GiB OOM → 7.34 GiB 稳过）！**

1. **前置背景：为什么 HashJoin 容易 OOM，以及什么是 Grace Hash Join？**
   - HashJoin 要把小表（Build 侧）整张塞进内存哈希表。如果统计信息低估了小表大小（比如以为 100 MB 实际 20 GB），内存瞬间炸穿！
   - **Grace Hash Join 的经典思路（分而治之）**：既然一整锅饭吃不下，就用**全新的二级 Hash 种子**把小表和大表同时切分成 `K = 16` 个小桶写到临时磁盘文件里；接着**每次只把 1 个小桶读回内存**做 HashJoin，算完立刻删临时文件再算下一个桶——内存占用直接除以 16（还不够就递归再切 16 桶）！
   - **万一遇到极端数据倾斜怎么办？**（比如 98% 的行 Key 都是 `NULL` 或同一个热点 ID，怎么 Hash 都落进同一个桶！）——检测到单桶占比 >90% 或达到最大递归深度时，自动只对该热点桶退化为单分区**外部 SortMergeJoin**，彻底杜绝死循环与 OOM！
2. **工程上最漂亮的 3 个设计**：
   - **零侵入放优化器末尾**：把改写规则放在物理优化器最末尾，前面几十条 DataFusion 原生规则看到的依然是标准 `HashJoinExec`，升级上游零冲突；
   - **热路径零开销 + `ReclaimableStreamExec` 救火**：正常能放进内存的 Join 直接走原生 `HashJoinExec`（0 磁盘 I/O）；万一建表瞬间因并发抢内存突然报 `ResourcesExhausted`，靠延迟消费包装器把**尚未触碰的 Probe 流**无损收回，无缝切入 Grace Spill！
   - **正交 Hash 种子**：绝不能复用上游 Shuffle 的 Hash 种子（否则所有行落进同一个桶！），每层递归乘上黄金比例常数生成正交种子，保证 16 桶绝对均匀。

> **面试 30 秒口述版（STAR）**：
> “DataFusion 原生 `HashJoinExec` 不支持磁盘溢写，一旦统计低估就必现 OOM（1 TB TPC-H Q9 单机给 80 GiB 仍 OOM）。我设计并实现了非侵入式的 `SpillableHashJoinExec`：正常内存充裕时零开销直跑原生 `HashJoinExec`；触发内存上限时通过 `ReclaimableStreamExec` 无损收回 Probe 流，切换为正交二级种子的 16 路递归 Grace Hash Join 落盘分桶；检测到 >90% 单键倾斜时自动对该桶退化外部 SMJ。实测 1 TB Q9 在 16 GiB 内存池下一次稳过，峰值 RSS 仅 **7.34 GiB（降超 10×）**，全量 TPC-DS 99/99 零偏差。”

#### 核心架构与优化器位置（不看 diff 也能懂）
1. **非侵入式封装 + 放在优化器最末尾**：
   - `RewriteSpillableHashJoin` 紧跟在 `RewriteCollectLeftHashJoin` 之后执行，因此 `JoinSelection`、`FilterPushdown`、`ContextSafeProjectionPushdown`、`HashJoinBuffering`、`EnforceDistribution`、`EnforceSorting` 等所有 DataFusion 原生规则看到的依然是标准 `HashJoinExec`，零侵入、升级 DataFusion 零冲突；
   - 仅包装 `PartitionMode::Partitioned`、非 `null_aware` 且无上游依赖的 `output_ordering()` 的 `HashJoinExec`；并在 `PlanProperties` 中调用 `eq_props.clear_orderings()`——只清排序、完整保留 `left_key == right_key` 等值类，确保 `SanityCheckPlan` 分布校验 100% 通过。
2. **热路径零开销 + OOM 无缝切换 Grace Hash Join**：
   - 先用带 `.with_can_spill(true)` 的 `MemoryReservation` 缓冲当前分区的 Build 批次；若放得进内存，直接委托给单分区原生 `HashJoinExec` 跑完（0 磁盘 I/O，全 10 种 `JoinType` + `JoinFilter` + `projection` + `NullEquality` 100% 精确）；
   - 哪怕原生 `HashJoinExec` 建表瞬间因并发抢占仍报 `Shared(ResourcesExhausted)`，借助 `ReclaimableStreamExec`（直到第一次 `poll_next` 才取走 `probe_stream`），可零损收回未消费的 Probe 流，无缝转入 Grace Hash Join Spill！
3. **正交二级 Hash 种子 + 递归分桶 + 单键倾斜 SMJ 兜底**：
   - 每层递归用与上游 Shuffle 正交的 `RandomState::with_seed(0x517c_c1b7... + depth * GOLDEN_RATIO)` 将 Build/Probe 拆成 `K = 16` 个桶写入 `SpillManager`（尊重 Session 压缩配置），再逐桶回读、读完立刻 drop 删除临时文件；
   - 若递归达 `MAX_SPILL_DEPTH = 4` 或单桶占比 `> 90%`（且行数 `>= 256`）识别出极端单键倾斜，自动对该单桶退化为单分区外部 `SortExec` + `SortMergeJoinExec`（加原 `projection`），彻底杜绝死循环与 OOM。
4. **全链路集成**：Protobuf 仅需 1 个字段 `SpillableHashJoinExecNode { bytes inner = 1 }` 复用 `HashJoinExec` 编解码；AQE `adaptive.rs`、跨 Blocking Shuffle Bloom Filter `dynamic_filter.rs`、`job_graph::reads_inputs_in_fixed_order` 与 `shared_cte::blocking` 均透明识别 `SpillableHashJoinExec`。

**核心代码 Diff 精读（`SpillableHashJoinExec` 状态机 & `RewriteSpillableHashJoin`）**：
```diff
 // crates/sail-physical-plan/src/spillable_hash_join.rs
+ // 1. 保留等值类 (left_key == right_key) 但剥离 Probe 排序，防 Spill 破坏上游排序假设
+ let mut eq_props = inner.properties().eq_properties.clone();
+ eq_props.clear_orderings();
+
+ // 2. 多分区 Join 若带共享 DynamicFilter，直接 mark_complete() 放行，防止单分区覆写丢行
+ if partition_count > 1 && let Some(df) = self.inner.dynamic_filter_expr() {
+     let _ = df.mark_complete();
+ }
+
+ // 3. 热路径：Build 放得进 FairSpillPool（带 with_can_spill(true)）则直跑原生 HashJoinExec
+ //    若原生 HashJoinExec 建表期仍报 Shared(ResourcesExhausted)，从 ReclaimableStreamExec
+ //    收回未触碰的 probe_stream，无缝切入 Grace Hash Join Spill！
+ Some(Err(e)) if is_resources_exhausted(&e) => {
+     drop(hj_stream);
+     if let Some(reclaimed_right) = reclaimable_right.lock().ok().and_then(|mut g| g.take()) {
+         return spill_into_buckets(st, buffered_batches, None, empty_left, reclaimed_right, depth, ...).await;
+     }
+     return Err(e);
+ }
+
+ // 4. 正交二级 Hash 种子（绝不与上游 Shuffle 碰撞）+ 单键倾斜 >90% 自动退化外部 SMJ
+ let force_smj = next_depth >= MAX_SPILL_DEPTH || (is_skewed && build_rows[b] == max_bucket_rows);
```

#### 实测结果与回归验证
- **1 TB TPC-H SF1000 `q9` 单机 Local（核心极限靶子，刻意关闭 Auto-SMJ、仅给 16 GiB `FairSpillPool`）**：
  - **之前（原生 `HashJoinExec`）**：给 **80 GiB** 依然 OOM 失败；
  - **现在（`SpillableHashJoinExec`）**：**368.4 s 一次稳过**（`rows=175`，0 OOM，0 Swap），**峰值物理内存 Max RSS 仅 7.34 GiB（降低超 10×！）**，自动触发 2 级 16 路正交 Grace Hash Join Spill（2,176 次 spill 事件，0 次 SMJ 降级）。
- **TPC-DS SF100 全量 99q（4 Worker 集群，`SpillableHashJoinExec` + `BloomFilter` + `AQE` 同开）**：**99/99 全部通过，与参考结果 0 行数偏差**。
- **单元测试 & 交叉审查**：`sail-physical-plan` 7/7（含全 10 种 `JoinType` × 双 `NullEquality` × `JoinFilter` × 投影差分测试、512 KiB 紧内存强制 Spill 对比原生 OOM、98% 单键倾斜 SMJ Fallback、`fetch` 提前截断、多分区动态过滤安全、排序剥离与等值类保留）+ `sail-physical-optimizer` 187/187 + `sail-execution` 48/48（含 Protobuf 往返）全部通过，经 Claude Opus 5.5 两轮交叉审查并逐条修复。

---

### 17. Q18 逻辑优化攻关：`PushLeftSemiLeftAntiThroughJoin` 与 1 TB TPC-H SF1000 22/22 全量通关

#### 先听一个 2 分钟的故事（假设听众完全不懂 Sail / DataFusion）

> **一句话定位**：1 TB TPC-H 22 条查询里唯独 Q18 卡死 600 秒超时——因为它先傻傻把 **1.5 亿 + 15 亿 + 60 亿行三张超大表全连完**，最后才拿一个只命中 **5.7 万行**的 `IN` 子查询把 99.996% 的结果全扔掉！把这层过滤下推到最底层 `orders` 上后，Q18 从超时直接降到 281 秒，**1 TB 22/22 全量通关！**

1. **前置背景：Q18 为什么会 600 秒超时？**
   - Q18 的 SQL 是三张超大表内连接（`customer` 1.5 亿行 ⋈ `orders` 15 亿行 ⋈ `lineitem` 60 亿行），外加一个超级挑剔的条件：
     ```sql
     o_orderkey IN (SELECT l_orderkey FROM lineitem GROUP BY l_orderkey HAVING SUM(l_quantity) > 313)
     ```
     在 1 TB 数据里，这个 `IN` 子查询只命中约 **5.7 万个订单（过滤掉 99.996%！）**。
   - **问题出在哪（过滤放到了最后一步）**：优化器把 `IN` 改写成了一个 `LeftSemiJoin`（半连接），但它**悬停在整个三表 Join 树的最顶端**：
     ```text
     LeftSemiJoin(o_orderkey = s_orderkey)         ◀── 只留 5.7 万行，却排在最后才执行！
       ├── InnerJoin(o_orderkey = l_orderkey)
       │     ├── InnerJoin(c_custkey = o_custkey)
       │     │     ├── customer (1.5 亿行)
       │     │     └── orders   (15 亿行)          ◀── 应该直接把 LeftSemi 贴到这里！
       │     └── lineitem       (60 亿行)
       └── Subquery (HAVING SUM > 313, ~5.7 万行)
     ```
   - 原本只要先过滤 `orders`（15 亿 → 5.7 万行），后面连 `customer` 和 `lineitem` 都是毫秒级小表连接；结果 DataFusion 缺少 Spark Catalyst 里的经典规则 `PushLeftSemiLeftAntiThroughJoin`，导致引擎先拿 76.5 亿行做两轮全量 Shuffle 和超大外部排序，最后才丢掉 99.996%，直接 600s 超时！
2. **怎么修的？（自顶向下穿透下推 + 外连接语义守卫 + 防自连接回退护栏）**
   - 新增逻辑优化规则 `PushLeftSemiLeftAntiThroughJoin`（紧跟在子查询去相关之后）：只要顶层 `LeftSemi`/`LeftAnti` 引用的列全属于下层 Join 的某一侧，就自顶向下连续穿透下推；
   - **严格守卫外连接语义**：`Inner` 两侧皆可推、`Left` 只推左保留侧、`Right` 只推右保留侧、`Full` 严禁推；遇易变函数、歧义列、跨子表过滤一律跳过；
   - **实测抓出的进阶护栏（防大表自连接倒退）**：在 TPC-DS 99q 回归中发现，若右侧是**未聚合大表**（如 `catalog_sales` 自半连接）而兄弟分支带高选择性维度过滤，无脑下推反而会先做未过滤大表自连接；加上“未聚合右侧不穿透带过滤兄弟”护栏后，既保住 Q18/TPC-DS `q24`/`q84` 的巨幅提速，又彻底消除了 `q16`/`q94`/`q95` 回退！

> **面试 30 秒口述版（STAR）**：
> “在 1 TB TPC-H SF1000 全量压测中，21/22 查询均已通过，唯独 Q18 600s 超时。剖析计划发现 DataFusion 缺少 Spark Catalyst 的 `PushLeftSemiLeftAntiThroughJoin` 规则，导致高选择性 `IN` 子查询（过滤率 >99.996%）悬停在三表 76 亿行 Join 顶端。我实现了该逻辑优化规则，严格校验了 `Inner/Left/Right/Full` 外连接语义和易变表达式边界，并通过 TPC-DS 99q 回归补齐了防未聚合大表自连接穿透维度过滤的选择性护栏。最终 Q18 从 **600s 超时降至 281.4s**（Shuffle 仅 4.6 MiB），达成 **1 TB TPC-H 22/22 全量通关**，且 TPC-DS 99q 整体提速 **8.5%（-50s，`q24` -87%、`q84` -92%）**。”

#### 核心修复方案与规则编排位置
我们在 `crates/sail-logical-optimizer/src/push_down_semi_anti_join.rs` 实现了 `PushLeftSemiLeftAntiThroughJoin`，并将其注册在 `default_optimizer_rules()` 中紧随 `DecorrelatePredicateSubquery` 之后：
- **前序规则**：`DecorrelatePredicateSubquery` 把 `IN` / `NOT IN` / `EXISTS` / `NOT EXISTS` 去相关为 `LeftSemi` / `LeftAnti` Join；
- **本规则（`PushLeftSemiLeftAntiThroughJoin`）**：采用 `ApplyOrder::TopDown` + 优化器不动点迭代，只要顶层 `LeftSemi`/`LeftAnti` 在左子树中引用的所有列都**严格归属于下层 Join 的某一侧**，就按外连接语义安全下推：
  - 下层为 `Inner`：`left` / `right` 任一侧均可下推；
  - 下层为 `Left` 外连接：仅允许下推到**左（保留）侧**，严禁下推到右（补 NULL）侧；
  - 下层为 `Right` 外连接：仅允许下推到**右（保留）侧**，严禁下推到左（补 NULL）侧；
  - 下层为 `Full` 外连接：禁止下推；
  - 若 `outer` 或 `inner` 含易变（`is_volatile()`）表达式、无连接条件、存在歧义列或未解析外层关联列，一律保守跳过。
- **后序效果**：在 Q18 中，`LeftSemiJoin` 连续穿透 `lineitem` 和 `customer` 直接贴到 `orders` 上，`orders` 瞬间被压成几万行的小表，上游与 `customer` 和 `lineitem` 的两次 Join 随即自动退化为极小广播连接，全量 Shuffle 与磁盘 Spill 几乎归零！

#### 核心代码改动与内联解析

```diff
 // crates/sail-logical-optimizer/src/lib.rs
          if rule.name() == DecorrelatePredicateSubquery::new().name() {
              custom.push(Arc::new(correlated_limit::DecorrelateLimit));
              custom.push(Arc::new(RestorePredicateSubqueryCastKeys));
              custom.push(rule);
+             custom.push(Arc::new(PushLeftSemiLeftAntiThroughJoin)); // ◀── 紧随去相关后立刻把 LeftSemi/LeftAnti 下推穿透 Join 树
              continue;
          }
```

```diff
 // crates/sail-logical-optimizer/src/push_down_semi_anti_join.rs
+ impl OptimizerRule for PushLeftSemiLeftAntiThroughJoin {
+     fn apply_order(&self) -> Option<ApplyOrder> {
+         Some(ApplyOrder::TopDown) // ◀── 自顶向下 + 优化器不动点循环，支持多层连续穿透（如 Q18 三表 Join）
+     }
+
+     fn rewrite(&self, plan: LogicalPlan, _config: &dyn OptimizerConfig) -> Result<Transformed<LogicalPlan>> {
+         let LogicalPlan::Join(outer) = plan else { return Ok(Transformed::no(plan)); };
+         if !matches!(outer.join_type, JoinType::LeftSemi | JoinType::LeftAnti)
+             || (outer.on.is_empty() && outer.filter.is_none())
+             || !is_join_deterministic(&outer)
+         {
+             return Ok(Transformed::no(LogicalPlan::Join(outer)));
+         }
+
+         let LogicalPlan::Join(inner) = outer.left.as_ref() else {
+             return Ok(Transformed::no(LogicalPlan::Join(outer)));
+         };
+         if !matches!(inner.join_type, JoinType::Inner | JoinType::Left | JoinType::Right)
+             || !is_join_deterministic(inner) // ◀── 内层 Join 含易变表达式时同样保守跳过
+         {
+             return Ok(Transformed::no(LogicalPlan::Join(outer)));
+         }
+
+         // 收集 outer.on 左表达式 + outer.filter 中来自 outer.left 的所有引用列
+         // 若 filter 中某列在 outer.left 与 outer.right 同时存在（歧义）或同时不存在（外层关联列），直接跳过
+         if in_left == in_right {
+             return Ok(Transformed::no(LogicalPlan::Join(outer)));
+         }
+
+         // 严格遵守外连接语义：Left 只推左（保留侧），Right 只推右（保留侧），Inner 两侧皆可
+         let push_to_left = matches!(inner.join_type, JoinType::Inner | JoinType::Left) && all_in_inner_left;
+         let push_to_right = matches!(inner.join_type, JoinType::Inner | JoinType::Right) && all_in_inner_right;
+         if !push_to_left && !push_to_right {
+             return Ok(Transformed::no(LogicalPlan::Join(outer)));
+         }
+
+         // 把 outer(LeftSemi/LeftAnti) 套到 target_slot (inner.left 或 inner.right) 上，并重建 schema
+         let mut new_inner = inner.clone();
+         let target_slot = if push_to_left { &mut new_inner.left } else { &mut new_inner.right };
+         let new_semi_schema = Arc::new(build_join_schema(target_slot.schema(), outer.right.schema(), &outer.join_type)?);
+         *target_slot = Arc::new(LogicalPlan::Join(Join { left: Arc::clone(target_slot), schema: new_semi_schema, ..outer }));
+         Ok(Transformed::yes(LogicalPlan::Join(new_inner)))
+     }
+ }
```

#### 实测结果：1 TB TPC-H SF1000 全量 22 / 22 通关！（100% 通过，0 OOM，0 Swap）
测试环境：4 Worker × 256 Slots，单机 cgroup 硬上限 `MemoryMax=64G` + `MemorySwapMax=0`，**全程零手动 SMJ 阈值配置**（完全由自动内存感知策略 + AQE + Bloom Filter + `SpillableHashJoinExec` + `PushLeftSemiLeftAntiThroughJoin` 协同驱动）：

| Query | 耗时 (s) | 状态 | Query | 耗时 (s) | 状态 |
| :--- | ---: | :---: | :--- | ---: | :---: |
| **q1** | 102.9 s | PASS | **q12** | 114.4 s | PASS |
| **q2** | 75.4 s | PASS | **q13** | 78.0 s | PASS |
| **q3** | 205.8 s | PASS | **q14** | 118.7 s | PASS |
| **q4** | 90.3 s | PASS | **q15** | 164.3 s | PASS |
| **q5** | 179.3 s | PASS | **q16** | 86.7 s | PASS |
| **q6** | 97.9 s | PASS | **q17** | **109.0 s** *(Bloom 穿透聚合剪枝，原 230.0s，-52.6%!)* | **PASS** |
| **q7** | 188.8 s | PASS | **q18** | **192.7 s** *(原 600s 超时 → 281.4s → 192.7s!)* | **PASS** |
| **q8** | 210.3 s | PASS | **q19** | 112.9 s | PASS |
| **q9** | **285.9 s** *(原 537.2s → 342.4s → 306.5s → 285.9s!)* | **PASS** | **q20** | 137.8 s | PASS |
| **q10** | 153.7 s | PASS | **q21** | **266.7 s** *(Bloom 穿透 LeftSemi 剪枝 l1，原 279.6s)* | **PASS** |
| **q11** | 35.6 s | PASS | **q22** | 25.2 s | PASS |

- **q17 专项指标**：**230.0 s → 109.0 s（-121.0 s / -52.6%，2.11× 提速，`rows=1`）**——Bloom Filter 穿透单分组 `AggregateExec(GROUP BY l_partkey)` + `RightSemiJoin`，让 0.1% 选择性的 `part` 同时剪枝外层与内层 60 亿行 `lineitem` 扫描，直接砍掉 99.9% 的内层 2 亿分组哈希聚合！
- **q18 专项指标**：**600 s TIMEOUT → 281.4 s → 192.7 s（`rows=100`，累计省 >407 s！）**，结合 `SpillableHashJoin` 感知的自动 SMJ 阈值（`3× cluster_mem`）与 `HAVING` 聚合侧免强制 SMJ 豁免，彻底省掉 `stage 6` 对 78 GiB `orders` 的外部排序！
- **q9 & q21 专项指标**：`q9` **537.2 s → 342.4 s → 306.5 s → 285.9 s（-46.8%，`rows=175`）**；`q21` 穿透 `LeftSemiJoin` 用 `supplier('ARGENTINA')` 提前 25× 剪枝 `l1`，**279.6 s → 266.7 s（-13 s，`rows=100`）**。
- **TPC-DS SF100 全量 99q 回归**：**99/99 全部通过，0 行数偏差，总耗时 585.17 s → 535.26 s（-8.5%，净省 50 s）**；其中 `q24` -87.2%（76.3 s → 9.7 s）、`q84` -91.8%（11.3 s → 0.32 s），并通过选择性护栏消除了大表自连接查询 `q16`/`q94`/`q95` 的回退。
- **单测 & 交叉审查**：`sail-logical-optimizer` 118/118 + `sail-execution::dynamic_filter` 30/30 全部通过，`clippy -- -D warnings` 0 告警，经 Claude Opus 5.5 交叉审查并逐条修复。

---

### 15. `ParquetSource` Bloom Filter 下推 + Late Materialization（`a05ec43c`）

- **状态**：已合入 `dev`（`a05ec43c`），严格尊重用户 `parquet.pushdown_filters` 开关（关闭时零行为变化）。
- **改动文件与行数**：`crates/sail-execution/src/dynamic_filter.rs`（`+452 / -16`）。

#### 先听一个 2 分钟的故事（假设听众完全不懂 Sail / DataFusion）

> **一句话定位**：把跨 Stage 的 Bloom Filter 从 Parquet 扫描**外面**（`FilterExec`）推进 Parquet 解码器**里面**（`RowFilter`），从“先把 60 亿行快递的 6 个箱子全拆开再扔掉 99.5%”变成“先只看面单列，对不上直接跳页不拆箱”。

1. **改之前为什么浪费？**
   - 原来我们的 Bloom Filter 是套在 `DataSourceExec(ParquetSource)` 外层的 `FilterExec`。
   - 扫描 60 亿行 `lineitem` 时，Parquet 解码器会先把查询需要的 6 列（`l_partkey`, `l_quantity`, `l_extendedprice`, `l_discount`, ...）全部解压+解码成 Arrow RecordBatch，再交给外层 `FilterExec` 用 Bloom Filter 扔掉 95%～99.5% 的行——另外 5 列的解码 CPU 全白费了！
2. **改之后怎么干的？**
   - 当 `ParquetSource` 开启了 `pushdown_filters = true`（Late Materialization）且没有下推 `LIMIT` 时，我们通过 **`ParquetSource::projection()`** 把投影列号精确反查回原始 `table_schema` 的文件列号（彻底免疫 `AS` 别名和 Sail 内部的 `#16`/`#26` 匿名列名），然后把 `DynamicFilterPhysicalExpr` 与已有静态谓词 `AND` 塞进 `ParquetSource::with_predicate`。
   - Arrow Parquet 解码器先仅读/解码连接键这 **1 列**跑 Bloom Filter（DataFusion 56 的 `DynamicFilterPhysicalExpr::current_cache` 自动零拷贝重映射列索引为 `@0`），生成稀疏行掩码后再只解码命中的 0.5%～5% 行的其余列。
   - 对 `pushdown_filters = false`、带 `LIMIT` 扫描、Hive 分区列或类型不匹配自动回退到外层 `FilterExec`。

#### 面试 30 秒口述版（STAR）
> “在 1 TB TPC-H 压测中，跨 Stage Bloom Filter 原先挂在 `DataSourceExec` 外层的 `FilterExec` 上，导致 60 亿行大表的非键列全量解压解码后才被丢弃。我将其推进 `ParquetSource::with_predicate` 接入 Arrow `RowFilter` 延迟物化，并通过 `ParquetSource::projection()` 索引反查解决别名与内部匿名列（`#16`/`#26`）映射问题，同时保留 `LIMIT`/分区列/关闭开关时的安全回退。配合 `pushdown_filters + reorder_filters`，1 TB TPC-H 6 条核心大表查询全线再提速 **7.2%～17.9%**（`q9` 285.9s→255.6s、`q8` 210.3s→178.4s、`q5` 172.0s→150.5s、`q17` 109.0s→101.2s、`q6` 97.9s→80.4s），全套 22/22 最慢单条压进 **267 秒**以内。”

#### 核心代码 Diff 与逐行中文解读（`crates/sail-execution/src/dynamic_filter.rs`）

```diff
+fn try_push_filter_into_parquet_source(
+    plan: Arc<dyn ExecutionPlan>,
+    probe_col_idx: usize,
+    probe_col_type: &DataType,
+) -> Option<ParquetFilterPushdown> {
+    let mut pushdown_meta = None;
+    let transformed = plan
+        .transform_up(|node| {
+            if pushdown_meta.is_none()
+                && let Some(ds) = node.downcast_ref::<DataSourceExec>()
+                // ① 有下推 LIMIT 时绝不推进 ParquetSource（否则会在截断前过滤改变结果），回退外层 FilterExec
+                && ds.fetch().is_none()
+                && let Some((file_scan, parquet)) = ds.downcast_to_file_source::<ParquetSource>()
+                // ② 严格尊重用户的 pushdown_filters 开关；关闭时保持原外层 FilterExec
+                && parquet.table_parquet_options().global.pushdown_filters
+                // ③ 通过 ParquetSource::projection() 按索引反查原始文件列，免疫 AS 别名与 Sail `#16` 内部名
+                && let Some(proj_expr) = parquet
+                    .projection()
+                    .and_then(|proj| proj.iter().nth(probe_col_idx))
+                && let Some(table_col) = proj_expr.expr.downcast_ref::<Column>()
+            {
+                let table_col_idx = table_col.index();
+                let file_col_count = parquet.table_schema().file_schema().fields().len();
+                let table_schema = Arc::clone(parquet.table_schema().table_schema());
+                // ④ 确保是物理文件列（非 Hive 分区列/虚拟列）且类型完全一致
+                if table_col_idx < file_col_count
+                    && let Some(table_field) = table_schema.fields().get(table_col_idx)
+                    && table_field.data_type() == probe_col_type
+                {
+                    let key_expr: Arc<dyn PhysicalExpr> =
+                        Arc::new(Column::new(table_field.name(), table_col_idx));
+                    let dynamic_filter = Arc::new(DynamicFilterPhysicalExpr::new(
+                        vec![Arc::clone(&key_expr)],
+                        lit(true),
+                    ));
+                    if let Some(filter_id) = dynamic_filter.expression_id() {
+                        // ⑤ 与已有静态谓词 AND 合并（绝不覆盖原有 WHERE 过滤条件！）
+                        let new_predicate: Arc<dyn PhysicalExpr> = match parquet.filter() {
+                            Some(existing) => Arc::new(BinaryExpr::new(
+                                existing,
+                                Operator::And,
+                                Arc::clone(&dynamic_filter) as Arc<dyn PhysicalExpr>,
+                            )),
+                            None => Arc::clone(&dynamic_filter) as Arc<dyn PhysicalExpr>,
+                        };
+                        let mut new_file_scan = file_scan.clone();
+                        new_file_scan.file_source = Arc::new(parquet.with_predicate(new_predicate));
+                        let new_ds = DataSourceExec::from_data_source(new_file_scan);
+                        pushdown_meta = Some((key_expr, table_schema, dynamic_filter, filter_id));
+                        return Ok(Transformed::yes(new_ds));
+                    }
+                }
+            }
+            Ok(Transformed::no(node))
+        })
+        .ok()?;
+    let (probe_key_expr, probe_schema, dynamic_filter, filter_id) = pushdown_meta?;
+    Some(ParquetFilterPushdown { plan: transformed.data, probe_key_expr, probe_schema, dynamic_filter, filter_id })
+}
```

#### 1 TB TPC-H SF1000 实测对比（`SAIL_PARQUET__PUSHDOWN_FILTERS=true SAIL_PARQUET__REORDER_FILTERS=true`）

| Query | 之前（外层 `FilterExec`） | 现在（`ParquetSource` RowFilter + Late Mat） | 变化 |
| :--- | ---: | ---: | ---: |
| **q6** | 97.9 s | **80.4 s** (`rows=1`) | **-17.5 s (-17.9%)** |
| **q8** | 210.3 s | **178.4 s** (`rows=2`) | **-31.9 s (-15.2%)** |
| **q5** | 172.0 s | **150.5 s** (`rows=5`) | **-21.5 s (-12.5%)** |
| **q9** | 285.9 s | **255.6 s** (`rows=175`) | **-30.3 s (-10.6%)** |
| **q3** | 205.8 s | **185.0 s** (`rows=10`) | **-20.8 s (-10.1%)** |
| **q17** | 109.0 s | **101.2 s** (`rows=1`) | **-7.8 s (-7.2%，较最初 230s 快 2.27×)** |

- 15/15 条跨 Stage Bloom Filter 全部命中 `parquet_pushdown=true`（含 `q17` 的 `#16 -> #26/#1` 内部匿名列），Driver 峰值 RSS 仅 **2.39 GiB**。

---

## 第四部分：暂缓独立提上游 PR 的项

1. **PR 2（`local-process-cluster` 默认 `task_stream_memory_limit`，原 commit `3c9858f`）**
   - **原因**：`ExecutionMode::LocalProcessCluster` 仅存在于 `dev`，尚未合入 `upstream/main`，无法独立开 PR，随 `local-process-cluster` 特性一起保留在 `dev`。

---

## 附录：全部 PR 的标准 PR Description 汇总（便于直接 Review）

> 本节集中列出**已发（8 个）+ 已三模型复核就绪待发（2 个新 PR + 1 个 #3376 增量更新）**的完整 PR Description、依赖顺序与精确 `git show` 命令，方便直接审阅。

---

### A. 已发 PR（8 个，均在 `lakehq/sail` 上跑 CI）

#### A1. PR #3323 — Storage Shuffle 写缓冲纳入 `MemoryPool`
- **PR 链接**：`https://github.com/lakehq/sail/pull/3323` | **Commit**：`git show 10fbc61` | **依赖**：独立
- **PR Title**：`fix(sail-execution): track storage shuffle write buffers in MemoryPool`
- **PR Description**：将 `StorageStreamSink` 的 Arrow IPC 写缓冲区（`Vec<u8>`）按真实 `capacity()` 纳入 DataFusion `MemoryReservation` 记账，覆盖 `write()`、`finish()` 扩容以及错误/abort/Drop 归零释放，消除高并发写通道悄悄吃光内存触发 Linux OOM Killer 的问题。

#### A2. PR #3360 — Storage Shuffle 流式读写（Multipart + `StreamDecoder`）
- **PR 链接**：`https://github.com/lakehq/sail/pull/3360` | **Commit**：`git show f7218211`（已瘦身并 force-push） | **依赖**：独立
- **PR Title**：`perf: stream storage shuffle writes via multipart and reads via Arrow StreamDecoder`
- **PR Description**：写端超过 5 MiB 自动切换对象存储 Multipart 流式分片上传（≤5 MiB 走单次 `put`），读端用 Arrow `StreamDecoder` 分块增量解码替代整文件 `get()` 读入内存；本地磁盘直接走标准文件流式读写并修复了 range seek + `read_exact` 提前 EOF 问题。实测 1 TB 峰值 RSS 降低 ~37%，零新配置、纯标准 Arrow IPC 格式。

#### A3. PR #3375 — Worker 级 Storage Broadcast Cache
- **PR 链接**：`https://github.com/lakehq/sail/pull/3375` | **Commit**：`git show 0ab6e00f`（已瘦身并 force-push） | **依赖**：独立
- **PR Title**：`perf: add worker-level broadcast cache for replicated storage shuffle streams`
- **PR Description**：在 Worker 内为 replicated（广播）Storage Shuffle 流新增基于单调 `u64` generation ID 的并发单飞缓存（消除 `Arc` 循环引用及陈旧失败误删问题），避免同 Worker 上 64 个并发 Task 对同一广播流重复发起 `LIST/GET` 和重复解码。

#### A4. PR #3376 — `PushLeftSemiLeftAntiThroughJoin`（16/16 CI ALL GREEN）
- **PR 链接**：`https://github.com/lakehq/sail/pull/3376` | **最新 Commit**：`git show ce76a69d`（含 `PushDownFilter` 顺序修复 + `_dev/spark` 与 Spark 4.3 `scalar_subquery.yaml` 全量 snapshot 刷新，16/16 CI 全绿） | **依赖**：独立
- **PR Title**：`perf: add PushLeftSemiLeftAntiThroughJoin logical optimizer rule`
- **PR Description**：对标 Spark Catalyst 经典规则，将只引用 Join 单侧列的 `LeftSemi`/`LeftAnti` 下推到目标子表，把 1 TB TPC-H Q18 从 600s 超时拉进 281s。增量更新将规则调整到 `PushDownFilter` 之后执行，确保选择性维度过滤先下推到扫描节点，并同步刷新了 `spark/` 与 `_dev/spark/` 全部 plan snapshot。

#### A5. PR #3381 — 超大 Partitioned Join 自动切 `SortMergeJoinExec`
- **PR 链接**：`https://github.com/lakehq/sail/pull/3381` | **Commit**：`git show 03231f0c`（CI ALL GREEN） | **依赖**：独立
- **PR Title**：`feat: add SelectLargeSortMergeJoin rule for large partitioned joins`
- **PR Description**：新增 `SelectLargeSortMergeJoin` 物理优化规则与实验性配置 `optimizer.sort_merge_join_threshold_bytes`（默认 `0` 关闭）。当 Partitioned `HashJoinExec` 估算 build 侧总字节数达到阈值且键类型受 `SortMergeJoinExec` 支持时，自动转为可落盘的 `SortMergeJoinExec`（保留 projection、filter、null_equality，并由下游自动补齐排序与重分区）。

#### A6. PR #3382 — `SpillableHashJoinExec`（Grace Hash Join 落盘 + SMJ 倾斜兜底）
- **PR 链接**：`https://github.com/lakehq/sail/pull/3382` | **Commit**：`git show a7d2301d`（已 rebase 最新 `upstream/main` + 修复 `nightly fmt`，CI ALL GREEN） | **依赖**：独立
- **PR Title**：`feat: add SpillableHashJoinExec with Grace Hash Join spill and SMJ skew fallback`
- **PR Description**：新增 `SpillableHashJoinExec` 与默认关闭开关 `optimizer.enable_spillable_hash_join`。三段式自适应执行：内存充足走原生 `HashJoinExec` 快路径；build 侧 OOM 自动切 Grace Hash Join 分桶落盘（对标 DuckDB / Velox / Trino）；极端单 key 倾斜递归分桶仍放不下时自动回退外部 `SortMergeJoinExec`（对标 Spark / Velox）。实测 1 TB TPC-H Q9 峰值内存从 **80 GiB OOM 降至 7.34 GiB 通过（>10× 下降）**。

#### A7. PR #3383 — Worker 级共享 `PreparedHashJoinBuild`
- **PR 链接**：`https://github.com/lakehq/sail/pull/3383` | **Commit**：`git show 6a9b3591`（CI ALL GREEN） | **依赖**：独立
- **PR Title**：`perf: share PreparedHashJoinBuild across tasks on the same worker`
- **PR Description**：对标 Spark `BroadcastExchangeExec` 和 Trino `LookupSourceFactory`，在同 Worker 并发 sibling task 之间通过 `OnceCell` 共享同一份 `JoinLeftData`（复用 DataFusion `HashJoinExec::with_prepared_build`），按 `JobId` 回收并受单条/总字节 FIFO 预算保护（`cluster.prepared_hash_build_cache_max_entry_bytes` / `max_total_bytes`），仅对 replicated `StageInputExec` 白名单生效。TPC-DS SF100 实测触发共享复用 **83 次**。

#### A8. PR #3384 — `join_reorder` 支持 `SortMergeJoinExec`
- **PR 链接**：`https://github.com/lakehq/sail/pull/3384` | **Commit**：`git show d40e29b7`（CI ALL GREEN） | **依赖**：独立
- **PR Title**：`feat: support SortMergeJoinExec in join_reorder`
- **PR Description**：扩展 `JoinReorder` 复用原有 `HashJoinExec` 构图与 DP 重排逻辑以同时支持 `SortMergeJoinExec`，修补 `prefer_hash_join = false` 时多表 Join 重排失效的缺口，并严格保留 `projection`、`filter` 和 `null_equality`（117/117 单测 + 0 clippy 警告）。

---

### B. 新增已复核瘦身、待确认发 PR（7 个本地独立/堆叠分支，均未 push）

#### B1. `pr/reuse-blocking-shuffle-stage` — 分布式 CTE / 子查询相同 Blocking Stage 复用（含 Q15 `DataSourceExec` 别名修复）
- **分支 / Commit**：`pr/reuse-blocking-shuffle-stage` (`git show 0824d8ef` + `git show 948ba9e4`) | **依赖**：完全独立（基于 `upstream/main`）
- **PR Title（英文）**：`perf: deduplicate identical blocking storage shuffle stages in JobGraph`
- **PR Description（中文，英文版对应提交）**：
  - **做什么**：在 Storage Shuffle 模式下，于 `JobGraph` 层自动识别并合并结构完全相同的 `Blocking` Stage（例如 SQL 中的重复 CTE 或相同子查询扫描/聚合，如 TPC-H Q15、TPC-DS Q4/Q11/Q31/Q74），让多个下游消费者直接共享同一份已落盘的 Shuffle 输出，避免重复扫表和重复 Shuffle。`948ba9e4` 补上了 `collect_stage_defined_aliases` 对 `DataSourceExec` 投影出的 `#<digits>` 匿名别名的收集，实测 **1 TB TPC-H Q15 直接从 `196.8s` 降至 `99.9s`（-96.9s / -49.2% / 1.97×）**。
  - **为什么需要**：Storage Shuffle 产出的中间文件会持久化到整个 Job 结束，天然支持多消费者复用；但此前 `JobGraph` 对每处 CTE 引用都会重复生成并执行整条上游扫描/聚合 Stage 链。
  - **核心设计与业界参照**：对标 Spark 的 `ReuseExchange`，采用严格白名单（仅允许确定性、无副作用、无动态过滤器、无 volatile UDAF、仅含安全 `ParquetScanMetadata` 的 `ParquetSource` 与核心算子）+ 结构化签名，自动忽略 Sail 匿名列别名 `#<digits>` 并在消费者侧插入轻量重命名 `ProjectionExec` 同时保留排序与哈希分区属性。

#### B2. `pr/auto-smj-threshold` — 单 Worker 内存自动推导 SMJ 阈值（Hybrid Option C）
- **分支 / Commit**：`pr/auto-smj-threshold` (`git show d0579e28`) | **依赖**：**基于 PR #3381（`pr/select-large-sort-merge-join`）**，等 #3381 合入后提交
- **PR Title（英文）**：`perf: derive auto SMJ threshold from per-worker memory and target_partitions`
- **PR Description（中文，英文版对应提交）**：
  - **做什么**：将 `SelectLargeSortMergeJoin` 的固定字节阈值升级为 `SortMergeJoinThreshold::{Disabled, Fixed(u64), Auto { executor_memory_bytes, worker_task_slots }}`。基于单 Worker 内存 `M`、并发槽位 `S` 与查询分区数 `P` 自动推导阈值，不依赖集群总节点数。
  - **核心公式（Hybrid Option C）**：取 `min(M * P / (5 * S), 3 * M * P / (P + 9 * S))` 并带下限保护 `min(256 MiB, M/4).max(1)`。

#### B3. `pr/reuse-semi-join-aggregate` — `ReuseSemiJoinAggregate` 逻辑优化规则（攻克 Q18 二次扫表）
- **分支 / Commit**：`pr/reuse-semi-join-aggregate` (`git show c16b8ec0`) | **依赖**：完全独立（基于 `upstream/main`）
- **PR Title（英文）**：`perf: add ReuseSemiJoinAggregate logical optimizer rule to eliminate redundant self-join scans`
- **PR Description（中文，英文版对应提交）**：
  - **做什么**：当外层 `Aggregate` 对 `TableScan(L)` 做内连接、另一侧已与同表同过滤的 `LeftSemi` 单键聚合子查询相连且外层仅消费匹配的 `SUM/MIN/MAX` 时，将 `LeftSemi` 转为 `Inner` 透传预聚合列并直接消除冗余的外层 `TableScan(L)`。
  - **严谨性保护（经 Claude Opus 5.5 交叉 review 加固）**：拦截外层非 `L` 的重数敏感聚合（如 `COUNT(*)`、`SUM(o_totalprice)`），仅允许 `MIN`/`MAX`/`DISTINCT`；校验 `TableSource` 身份与 schema、输出 schema 含 `is_nullable`/`metadata` 与 `Decimal128` 精度不变性；所有 builder 错误优雅降级为 `Ok(None)`。
  - **验证**：1 TB TPC-H SF1000 **`q18` 从 `179.2s` 降至 `117.1s`（-62.1s）**；`sail-logical-optimizer` 126/126 全绿 + `clippy` 0 警告。

#### B4. `pr/push-down-projection-expr` — `PushDownProjectionExpressionsThroughJoin` 逻辑优化规则（攻克 Q9 宽表 Shuffle）
- **分支 / Commit**：`pr/push-down-projection-expr` (`git show 83445cd1`) | **依赖**：完全独立（基于 `upstream/main`）
- **PR Title（英文）**：`perf: add PushDownProjectionExpressionsThroughJoin logical optimizer rule`
- **PR Description（中文，英文版对应提交）**：
  - **做什么**：将 `Inner Join` 上方安全、确定性、非抛错的标量表达式（`+`/`-`/`*`、无损数值拓宽 `Cast`、以及 `date_part`/`year`/`month`/`day`/`quarter`）自顶向下下推到覆盖其全部引用列的单个 Join 子节点，前提是能严格缩减列数（丢弃 ≥2 列换 1 列，如 Q9 将 4 个 `Decimal128` 压成 1 个 `amount`）或将日期压为极低基数年份整数便于 Zstd 压缩。
  - **严谨性保护（经 Claude Opus 5.5 交叉 review 加固）**：拦截可能抛错的窄化/字符串 `Cast`（如 `CAST(utf8 AS INT)`）、除法/取模、共享列及歧义/未解析列。
  - **验证**：1 TB TPC-H SF1000 **`q9` 从 `277.9s` 降至 `253.7s`（-24.2s）**；`sail-logical-optimizer` 126/126 全绿 + `clippy` 0 警告。

#### B5. `pr/infer-join-filters` — `InferEquijoinConstantFilters` 等值连接常量过滤推导（攻克 TPC-DS `q80` / `q78` / `q40` / `q25`）
- **分支 / Commit**：`pr/infer-join-filters` (`git show 99748a9a`) | **依赖**：完全独立（基于 `upstream/main`）
- **PR Title（英文）**：`perf: add InferEquijoinConstantFilters logical optimizer rule`
- **PR Description（中文，英文版对应提交）**：
  - **做什么**：对标 Spark Catalyst `InferFiltersFromConstraints`，当 `Inner` / `Left` / `Right` / `LeftSemi` / `RightSemi` 等值连接（`a = b`）的一侧存在常量/范围/列表谓词（`=`, `<`, `<=`, `>`, `>=`, `BETWEEN`, `IN (...)`）且对侧尚未覆盖相同约束时，自动向对侧注入等价 `Filter`（再由 `PushDownFilter` 下推到 Parquet 扫描与外连接保留侧）。
  - **严谨性保护（经 Claude Opus 5.5 交叉 review 加固）**：严格遵守外连接语义（`Left` 仅由左推右、`Right` 仅由右推左、`Full` 与 `NullEqualsNull` 禁止推导）；补齐 `Sort` / `Repartition` / `Limit` / `Distinct` 透传与 `Union` 交集，彻底消除固定点不收敛风险；增加 `MAX_INFERRED_IN_LIST_LEN` 上限保护；注册在 `PushLeftSemiLeftAntiThroughJoin` 之后满足规则顺序不变量。
  - **验证**：`sail-logical-optimizer` **129/129 全绿 + `clippy` 0 警告**；叠加 `dev` 外连接保留侧 Bloom Filter 穿透后，TPC-DS SF100 全量 99/99（`LTO=on`）总耗时从 **`532.09s` 降至 `416.68s`（-115.41s / -21.7%）**，几何平均 **`2442.2ms → 1984.0ms`（-18.8%）**，0 行数偏差。

#### B6. `pr/small-table-string-selectivity` — 小表字符串等值选择性估计
- **分支 / Commit**：`pr/small-table-string-selectivity` (`git show 1dc17ce2`) | **依赖**：完全独立（基于 `upstream/main`）
- **PR Title（英文）**：`perf: estimate equality selectivity on small string dimension tables`
- **PR Description（中文，英文版对应提交）**：改善低基数/小维度表上字符串等值谓词（如 `n_name = 'ARGENTINA'`）的基数估算，让 `JoinReorder` 与 `JoinSelection` 更准确地把过滤后的小维度表排到最内层做 Build 侧。

#### B7. `pr/defer-ensure-cooperative` — 延迟 `EnsureCooperative` 至物理优化末尾
- **分支 / Commit**：`pr/defer-ensure-cooperative` (`git show abd25459`) | **依赖**：完全独立（基于 `upstream/main`）
- **PR Title（英文）**：`perf: defer EnsureCooperative wrapping until the end of physical optimization`
- **PR Description（中文，英文版对应提交）**：将 DataFusion 透明包装算子 `CooperativeExec` 的插入延迟到所有自定义物理优化规则完成之后，彻底消除透明包装节点阻断上游规则模式匹配的问题。

---

### C. 最新全量基准实测汇总（2026-12-22，`dev` @ `2c69f459`）

#### C1. TPC-DS SF100 全量 99/99（`LTO=on`，4 Worker × 128 Slots，`FairSpillPool=8 GiB/worker`，0 行数偏差）
- **上一轮 `LTO=on`（含 Stage 复用 + Bloom Filter + AQE）**：`99/99 PASS`，总耗时 **`532.09s`**，geomean **`2442.2ms`**
- **本轮 `LTO=on`（新增 `InferEquijoinConstantFilters` + 外连接保留侧 Bloom Filter 穿透）**：`99/99 PASS`，总耗时 **`416.68s`（-115.41s / -21.7% / 1.28×）**，geomean **`1984.0ms`（-18.8%，首次跌破 2 秒！）**

| Query | 之前 (`LTO=on`) | 现在 (`LTO=on`) | 提速 |
| :--- | ---: | ---: | ---: |
| **q80** | 27.37 s | **3.53 s** | **-23.85 s (7.76×)** |
| **q40** | 5.29 s | **0.62 s** | **-4.67 s (8.52×)** |
| **q78** | 33.58 s | **12.89 s** | **-20.69 s (2.60×)** |
| **q25** | 7.04 s | **2.24 s** | **-4.80 s (3.14×)** |
| **q68** | 4.57 s | **1.67 s** | **-2.90 s (2.73×)** |
| **q82** | 4.29 s | **1.71 s** | **-2.58 s (2.51×)** |
| **q18** | 3.02 s | **1.27 s** | **-1.75 s (2.38×)** |
| **q22** | 11.25 s | **5.85 s** | **-5.40 s (1.92×)** |
| **q17** | 36.64 s | **23.19 s** | **-13.45 s (1.58×)** |
| **q23** | 44.84 s | **35.03 s** | **-9.81 s (1.28×)** |

- **剩余 Top-3 最慢查询剖析**：`q23` (`35.03s`，2 条语句各触发 6 个 Stage 复用)、`q50` (`34.45s`)、`q67` (`33.42s`，8 列 `ROLLUP` 9× 展开 57M→513M 行)，均已无遗漏的裁剪或重复扫描。

#### C2. 1 TB TPC-H SF1000（4 Worker，`MemoryMax=64G` + `MemorySwapMax=0`）
- **全量 22/22（`LTO=off`）**：**22/22 PASS, 0 failed**，总耗时 **`~2879.6s`**（含 Q15 `196.8s → 99.9s` 修复）。
- **Top-5 重型查询（`LTO=on`）**：**5/5 PASS**，合计 **`893.01s`**——`q15=103.5s`、`q17=108.3s`、`q18=112.3s`、`q9=275.0s`、`q21=293.9s`（已逼近宿主机 PersistentDisk ~245 MB/s 物理读带宽极限）。

---

## 第五部分：终端审阅 Diff 命令速查

```bash
# 已发 PR（8/8 全部 CI ALL GREEN）
git show 10fbc61   # PR #3323: Storage Shuffle 写缓冲纳入 MemoryPool
git show f7218211  # PR #3360: Storage Shuffle 流式读写 (Multipart + StreamDecoder)
git show 0ab6e00f  # PR #3375: Worker 级 Storage Broadcast Cache
git show ce76a69d  # PR #3376: PushLeftSemiLeftAntiThroughJoin（含 PushDownFilter 顺序修复 + 全量 snapshot，16/16 CI 全绿）
git show 03231f0c  # PR #3381: SelectLargeSortMergeJoin
git show a7d2301d  # PR #3382: SpillableHashJoinExec (Grace Hash Join + SMJ 倾斜兜底)
git show 6a9b3591  # PR #3383: Worker 级共享 PreparedHashJoinBuild
git show d40e29b7  # PR #3384: join_reorder 支持 SortMergeJoinExec

# 本地已交叉复核就绪、待确认发 PR（7 个分支，均未 push）
git show 948ba9e4  # pr/reuse-blocking-shuffle-stage: 分布式 CTE/子查询 Blocking Stage 复用 + Q15 别名修复（独立）
git show c16b8ec0  # pr/reuse-semi-join-aggregate: 复用 LeftSemi 聚合消除自连接重扫（独立，Q18 -62s）
git show 83445cd1  # pr/push-down-projection-expr: 减宽/降基数投影表达式下推 Join 下方（独立，Q9 -24s）
git show 99748a9a  # pr/infer-join-filters: InferEquijoinConstantFilters 等值连接常量过滤推导（独立，TPC-DS 99q -21.7%）
git show 1dc17ce2  # pr/small-table-string-selectivity: 小表字符串等值选择性估计（独立）
git show abd25459  # pr/defer-ensure-cooperative: 延迟 EnsureCooperative 至物理优化末尾（独立）
git show d0579e28  # pr/auto-smj-threshold: 单 Worker 内存自动推导 SMJ 阈值（依赖 #3381）

# dev 上最新优化 commit（HEAD 2c69f459）
git show 5c1d9415  # 合并包含关系 Parquet Blocking Stage（Q21 307.4s -> 242.6s）+ 小表等值选择性
git show 08c18119  # 延迟 EnsureCooperative 到物理优化末尾 / Worker 任务执行前
git show 03ed6177  # 不重叠 RowGroup 折叠 HAVING 聚合 + 稀疏 Bloom Filter 无损对折（Q18 257.5s -> 179.2s）
git show 41282623  # ReuseSemiJoinAggregate 逻辑优化（Q18 179.2s -> 117.1s）
git show 06bceecd  # 跳过大型未过滤 build 侧的无用跨 stage Bloom filter（Q18 -> 108.8s, Q9 -> 277.9s）
git show bf547b5a  # PushDownProjectionExpressionsThroughJoin（Q9 277.9s -> 253.7s）
git show d46236b4  # 复用匹配 Parquet Blocking Shuffle 消除 Partial+FinalPartitioned 重扫（Q17 175.0s -> 109.4s）
git show 5c9a9a0f  # 修复 DataSourceExec 匿名别名收集（Q15 196.8s -> 99.9s）
git show 616ee442  # Claude Opus 5.5 交叉 review 边界 bug 加固（全量单测 + clippy 0 警告）
git show 21e942f2  # InferEquijoinConstantFilters + 外连接保留侧 Bloom Filter 穿透 + FilterExec 投影重映射
git show 2c69f459  # Claude Opus 5.5 交叉 review 加固 InferEquijoinConstantFilters（129/129 单测 + 0 clippy 警告）
```
