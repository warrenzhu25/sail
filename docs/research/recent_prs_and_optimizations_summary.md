# Sail 近期 PR 与性能优化全景深度解析（技术博客 / Kindle 阅读版）

> 本文面向希望**不翻原始 `git diff` 就能彻底读懂每一项优化的设计动机、前置背景、核心代码改动、组件协作流程与实测收益**的读者，将截至 2026-12-19 在 `warrenzhu25/sail` 上完成的 17 项核心 PR 与分布式性能优化整理成一篇自洽的技术长文。每一项均经过**跨模型（Gemini 4 Neon / Gemini 4 Hydrogen / Claude Opus 5.5）逐行对照源码与 git diff 交叉验证**。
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

## 全景状态总览

| 编号 | 主题 | 状态 | 分支 / Commit / PR | 改动规模 |
|---|---|---|---|---|
| **1a** | Storage Shuffle 写缓冲纳入 `MemoryPool` | **已发 PR（18/18 CI 全绿 + Copilot 🟢 Approval）** | `lakehq/sail#3323` (`10fbc61`) | 1 file, `+326 / -29` |
| **1b** | Storage Shuffle 文件 CRC32 完整性校验帧 | **已主动关闭（按 `@linhr` 架构反馈）** | `lakehq/sail#3324` (`bfcdc50`, Closed) | 3 files, `+364 / -9` |
| **3** | `sail-cache` 动态 Limit & TTL 热更新 | **本地独立 PR 就绪** | `pr/sail-cache-dynamic-limit-ttl-rebase` (`b1430ff`) | 6 files, `+826 / -189` |
| **4** | `join_reorder` 支持 `SortMergeJoinExec` | **本地独立 PR 就绪** | `pr/join-reorder-smj-rebase` (`8ca6d3e`) | 3 files, `+447 / -84` |
| **5** | Q14 分布式 Dynamic Filter 死锁修复 | **保留在 `dev`**（依赖 `dev` 动态过滤） | `377ca81` | 1 file, `+125 / -1` |
| **6** | AQE Broadcast Join 放大门槛修复 | **保留在 `dev`**（依赖 `adaptive.rs`） | `2e97189` | 1 file, `+57 / -1` |
| **7** | Worker 级 Storage Broadcast Cache（PR 7） | **本地独立 PR 就绪** | `pr/storage-shuffle-broadcast-cache` (`819a4e0`) | 5 files, `+629 / -5` |
| **8** | AQE `SMJ → BHJ` 转换与 `SortExec` 消除 | **保留在 `dev`**（依赖 `adaptive.rs`） | `9206e33` / `d5048db`（99/99 TPC-DS SF100 `-21.9%`） | 1 file, `+347 / -70` |
| **9** | Worker 级共享 `PreparedHashJoinBuild`（PR 6） | **本地独立 PR 就绪** | `pr/shared-prepared-hash-join-build` (`c3dbc62`) | 6 files, `+853 / -11` |
| **10** | 超大 Partitioned Join 自动切 SMJ（PR 8） | **本地独立 PR 就绪** | `pr/select-large-sort-merge-join` (`305c1b6`, `dev`: `af6e483`) | 5 files, `+644 / -0` |
| **11** | Delta Lake `.files` 元数据表（PR 5） | **本地独立 PR 就绪** | `pr/delta-files-rebase` (`acb1fa5`) | 4 files, `+921 / -7` |
| **12** | Storage Shuffle 流式读写（Multipart + `StreamDecoder`，PR 9） | **本地独立 PR 就绪** | `pr/storage-shuffle-streaming-io` (`b6974cc`, `dev`: `aafec1e`) | 1 file, `+546 / -69` |
| **13** | AQE Worker 级广播放大核算 + SMJ Skew 单测 | **已合入 `dev`**（依赖 `adaptive.rs`） | `1ab2eff`（17/17 单测） | 4 files, `+162 / -10` |
| **14** | 跨 Blocking Shuffle 分布式 Semi-Join Bloom Filter 剪枝 | **已合入 `dev`**（45/45 单测 + Claude 复核 + SF1000/SF100 实测） | `ca34e67`（SF1000 `q5 -43%`/`q8 -65%`/`q9 -32%`，TPC-DS 99/99） | 19 files（含 2 个新模块） |
| **15** | 零魔数自动内存感知：SMJ 阈值与 Worker 缓存动态预算 | **已合入 `dev`**（基于 cgroup/物理内存 + `MemoryPool` 自动推导） | `dev` | 11 files |

### 上游可提交性分级（维护者视角需求体检，2026-12-17）

吸取 PR #3324 被 `@linhr` 询问 concrete use case 的经验，并对照 `lakehq/sail` Open Issues，将 7 个本地独立 PR 分支按「需求真实性 & 上游接受度」分为三档，审阅与发 PR 时按梯队筛选：

- **第一档（真实硬需求 / 直接命中上游 Issue 或维护者公开方向，优先发）**：
  - **PR 9**（`pr/storage-shuffle-streaming-io`）：直接命中上游 **Issue #2987** + `@linhr` 在 #3324 亲口提出的 streaming shuffle 路线图；零新配置、纯标准 Arrow IPC、1 TB 峰值 RSS 降 ~37%。
  - **PR 7**（`pr/storage-shuffle-broadcast-cache`）：纯内部性能优化、零新配置，直接消除同 Worker 多 Task 重复 `LIST/GET`（呼应 **Issue #3083**）。
  - **PR 6**（`pr/shared-prepared-hash-join-build`）：硬核性能优化（TPC-DS SF100 真实触发 83 次），但改动较大（+853 行），发前建议评估是否补一个简洁开关。
- **第二档（合理补缺 / 存在设计权衡，挑着发或先讨论）**：
  - **PR 4**（`pr/join-reorder-smj-rebase`）：修补 Sail 已有配置 `prefer_hash_join = false` 时 `join_reorder` 失效的缺口，零新配置，说服力强。
  - **PR 8**（`pr/select-large-sort-merge-join`）：新增用户配置项且依赖静态估算（阈值敏感），维护者可能倾向由运行时 AQE 或 DataFusion HashJoin spill 解决——**建议先留本地 `dev` 或先开 Issue 讨论**。
- **第三档（偏超前/自设需求或易与上游撞车，暂不直接发 PR）**：
  - **PR 3**（`pr/sail-cache-dynamic-limit-ttl-rebase`）：目前尚无明确上游 Issue 或用户 `SET` 调用方要求热更新缓存，直接发 +826 行极易被问 use case——**留作本地储备**。
  - **PR 5**（`pr/delta-files-rebase`）：上游近期密集改动 Delta Lake（`#3334`/`#3327`/`#3328`），且同时开启 `.detail`/`.history`/`.files` 三个新表名后缀，属于产品面 Feature——**建议先开 Feature Issue 确认语法再发 PR**。

---

## 第一部分：已提交到上游 `lakehq/sail` 的 PR

### 1. PR #3323：Storage Shuffle 写缓冲纳入 DataFusion `MemoryPool`

- **PR 链接**：`https://github.com/lakehq/sail/pull/3323`
- **分支 / Commit**：`pr/storage-shuffle-memory-pool`（`10fbc61`, 基于 `upstream/main` `fa5bf37`）
- **最新状态（2026-12-16）**：**18/18 CI Checks 全绿通过**（Rust Lint/Build/Tests、Spark 3.5.9 & 4.3.0、Python 4.1.4/4.2.1/4.3.0、Docs、Codecov），**Copilot 复审给出 🟢 Approval recommended（0 open issues）**。
- **改动文件与行数**：
  - `crates/sail-execution/src/stream/storage/core.rs`：**`+326 / -29`**（核心实现 ~75 行 + 回归单测 ~250 行）

#### 问题是什么 & Root Cause
在使用 Storage Shuffle（把 Shuffle 中间数据写入本地盘或 S3/GCS 对象存储）时，`StorageStreamSink` 会把 `RecordBatch` 通过 Arrow IPC `StreamWriter` 编码到内存里的 `Vec<u8>` 缓冲区，直到达到 `max_file_size` 才 flush 到对象存储。

问题在于：这个 `Vec<u8>` 缓冲**完全没有向 DataFusion 的 `MemoryPool` 申请预留（`MemoryReservation`）**。在高并发多分区（例如 64 个输出 channel 同时写，每个缓冲数 MB）或者单批非常大时，Shuffle 写缓冲会在 `MemoryPool` 毫不知情的情况下悄悄吃掉大量堆内存，绕过内存限额与 spill 机制，最终直接触发 OS OOM Killer。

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

### 2. PR #3324：Storage Shuffle 文件 CRC32 完整性校验帧（已按维护者反馈关闭）

- **PR 链接**：`https://github.com/lakehq/sail/pull/3324`（**Closed**）
- **维护者 `@linhr` 架构反馈与关闭结论（2026-12-16）**：
  - `@linhr` 指出：内嵌自定义 CRC32 帧头会破坏标准 Arrow IPC 格式（不利于外部工具分析/监控），且会**妨碍未来支持 shuffle 文件的 streaming read/write**；数据完整性更适合放在**存储层**（例如对接 S3 原生 object metadata checksum），而非 shuffle 文件格式内部。
  - 已回复认同并主动关闭 #3324，聚焦推进其他高收益 PR。
- **分支 / Commit**：`pr/storage-shuffle-crc32-checksum` (`bfcdc50`, 基于 `upstream/main` `fa5bf37`)
- **改动文件与行数**：
  - `crates/sail-execution/src/stream/storage/core.rs`：**`+362 / -9`**（其中 ~287 行为单测，核心实现约 75 行）
  - `crates/sail-execution/Cargo.toml`：**`+1`**（引入 `crc32fast`）
  - `Cargo.lock`：**`+1`**

#### 问题是什么 & Root Cause
Storage Shuffle 将 Arrow IPC 数据落盘/写入对象存储后，读端直接把字节交给 `StreamReader::try_new` 解码。如果底层磁盘、网络或对象存储出现**静默位翻转（silent bit-flip）或截断**：
1. 发生在数据载荷（如 `Int32Array` 原始数值字节）里的位翻转，Arrow IPC 解码器**完全不会报错**，会悄无声息地产生错误查询结果；
2. 即便触发 Arrow 格式错误，它会被包装成普通的 `ArrowError`（不可重试），导致整个 Query 直接失败，而无法触发 Sail 调度器的 Stage/Task 重试机制。

#### 怎么修复的
1. 定义 12 字节完整性帧头：8 字节魔数 `b"SAILSHF1"` + 4 字节小端 CRC32（`crc32fast::hash(payload)`），紧跟完整 Arrow IPC 字节流。
2. 写端在 `flush` 时为每个 `part-*.arrow` 加上帧头；读端读取完整对象后：
   - 若以 `SAILSHF1` 开头：校验长度至少 12 字节且 CRC32 一致，不一致则通过 `invalid_storage_frame_error` 返回 `CommonErrorCause::Io(...)`（**可重试错误**），让调度器自动重算上游或重试拉取。
   - **向后兼容旧文件**：若对象不以 `SAILSHF1` 开头，进一步显式检查前 4 字节是否为 Arrow IPC 合法续传标记 `[0xFF, 0xFF, 0xFF, 0xFF]`，只有合法旧格式才走 legacy 解码；0 字节空文件会被直接拒绝并报可重试 `Io` 错误（正常空流在 `commit()` 时不产生任何对象文件），防止帧头损坏或空文件被误当成旧格式静默吞掉。

#### 双模型交叉验证发现了什么
- 发现初版“不以 `SAILSHF1` 开头就当作 legacy IPC”存在漏洞：如果 `SAILSHF1` 魔数本身发生位翻转，就会绕过 CRC 校验！因此补上了 `[0xFF; 4]` 的正向 Arrow IPC 校验；
- 抽出 `invalid_storage_frame_error` 辅助函数消除重复错误构造；
- 补全单测断言校验失败返回的确实是 `CommonErrorCause::Io(_)` 且 `is_retryable() == true`，并同步更新了 `Cargo.lock`。

#### 怎么测试的
- `cargo test -p sail-execution stream::storage`：**7/7 passed**
- `cargo clippy -p sail-execution --tests -- -D warnings`：**0 warnings**
- 覆盖场景：`None / Lz4 / Zstd` 三种压缩往返、数据区单 bit 翻转（`300 -> 301`，Arrow IPC 本身会静默通过但 CRC32 捕获）、CRC 校验字段 `[8..12]` 位翻转、payload 截断、截断帧头、`< 8` 字节文件、0 字节空文件、魔数损坏、legacy 无帧头 Arrow IPC 文件兼容。

#### 风险与缓解
- **风险 1（滚动升级兼容性）**：老版本 Worker 无法读取新版本写出的带 `SAILSHF1` 帧头的文件。
  - **缓解**：Shuffle 文件是单次 Job 生命周期内的临时数据，不存在跨集群版本共享；新版本同时兼容读老格式文件。
- **风险 2（CPU 开销）**：每个 Shuffle 文件多做一次 CRC32 计算。
  - **缓解**：`crc32fast` 在 x86_64/ARM64 上自动走硬件 SIMD/CRC 指令，吞吐可达 10+ GB/s，相对 Arrow IPC 编解码与网络/磁盘 I/O 开销可以忽略（< 0.5%）。

---

## 第二部分：本地已完成双模型交叉验证与单测、待确认发 PR

### 3. PR 3：`sail-cache` 动态 Limit & TTL 热更新

- **本地分支 / Commit**：`pr/sail-cache-dynamic-limit-ttl-rebase` (`b1430ff`, 基于 `upstream/main` `fa5bf37`)
- **改动文件与行数**：
  - `crates/sail-cache/src/dynamic.rs`：**`+488`**（新增统一泛型组件 `DynamicMokaCache`）
  - `crates/sail-cache/src/file_listing_cache.rs`：**`+110 / -66`**
  - `crates/sail-cache/src/file_metadata_cache.rs`：**`+74 / -45`**
  - `crates/sail-cache/src/file_range_cache.rs`：**`+74 / -28`**
  - `crates/sail-cache/src/file_statistics_cache.rs`：**`+79 / -50`**
  - `crates/sail-cache/src/lib.rs`：**`+1`**
  - 合计：6 files, **`+826 / -189`**（4 个业务 cache 的**生产代码**大幅瘦身，文件总行数净增是因为各文件补充了动态 limit/TTL 单测）

#### 问题是什么 & Root Cause
`sail-cache` 中的 4 个核心缓存（`MokaFileListingCache`、`MokaFileMetadataCache`、`MokaFileRangeCache`、`MokaFileStatisticsCache`）均基于 `moka::sync::Cache`。Moka 的 `max_capacity` 和 `time_to_live` 只能在构建时设定，无法在运行时热更新（例如用户通过 `SET` 动态调整缓存大小或 TTL 时，原先要么不生效，要么需要整机重启）。

#### 修复前 vs 修复后：核心代码改动精讲
**修复前**：4 个缓存类（Listing / Metadata / Range / Statistics）各自持有独立的 `moka::sync::Cache`，构建时把 `max_capacity` 和 `time_to_live` 写死。若要热更新，早期初版在 4 个文件里各自复制了 ~100 行加锁与迁移代码，且 `limit`、`ttl`、`cache` 分开加锁存在竞态窗口。

**修复后**：抽出单一泛型引擎 `DynamicMokaCache<K, V>`（`crates/sail-cache/src/dynamic.rs`），4 个业务缓存全部瘦身为薄封装直接委托给它：
```text
DynamicMokaCache<K, V>
  └─ state: RwLock<CacheState<K, V>>          ◀── 单把读写锁原子管理三者，彻底消除多锁竞态
       ├─ limit: u64                          (0 = 禁用缓存并清空)
       ├─ ttl: Option<Duration>               (None = 永不过期; Some(0) = 立即过期)
       └─ cache: moka::sync::Cache<K, TimedEntry<V>>
            └─ TimedEntry { value: V, inserted_at: Instant, weight: u32 }
            └─ TimedExpiry(ttl): 实现 Moka Expiry trait，重建后保留每条记录的剩余 TTL

常规读/写路径（get / put / contains_key）：仅拿读锁，无重建开销；读路径同步校验 inserted_at + ttl。
热更新路径（update_cache_limit / update_cache_ttl）：
  拿写锁 → rebuild_locked():
    1. 过滤掉在新 ttl 下已过期的条目
    2. 若新 limit 变小：按 inserted_at 降序选出最新的存活集，再以 .rev()（先老后新）插回新 Moka 缓存
       （确保最新条目留在 Moka LRU 的 MRU 端，不被优先淘汰）
    3. 原子替换 state.cache
```

#### 双模型交叉验证发现了什么
初版（`dev` 上原始实现）4 个文件各自复制粘贴了 ~100 行锁与迁移逻辑，且双模型审出 4 个实质问题，现已全部修复：
- **消除 4× 代码重复**：抽成共享 `DynamicMokaCache`；
- **修复多锁竞态**：原先 `limit`、`ttl`、`cache` 分开加锁导致不一致窗口，改为单一 `RwLock<CacheState>`；
- **修复缩容写回顺序反转 bug**：`retained` 按 `Reverse(inserted_at)`（最新在前）排序，若不加 `.rev()` 会先把最新的插进去、把较老的放在 LRU 尾端；改为 `.rev()` 后先插较早条目、后插最新条目，保证最新条目位于 MRU 端；
- **修复 0 权重条目导致容量计算异常**：对条目 weight 做合理钳制。

#### 怎么测试的
- `cargo test -p sail-cache`：**39/39 passed**（较 `upstream/main` 新增 **10 个测试**：`dynamic.rs` 5 个 + `file_listing_cache.rs` 2 个 + 其余 3 个业务 cache 各 1 个，覆盖动态扩容/缩容、动态 TTL 缩短/延长/禁用、limit=0 禁用与恢复）
- `cargo clippy -p sail-cache --tests -- -D warnings`：**0 warnings**

#### 风险与缓解
- **风险 1（修改 `limit` 或 `ttl` 时重建缓存的瞬时写锁）**：`update_cache_limit` 和 `update_cache_ttl` 都会获取写锁并调用 `rebuild_locked` 遍历迁移存活条目，若缓存条目数极大（数十万条）会有毫秒级 STW 停顿。
  - **缓解**：配置更新属于极低频控制面操作；常规 `get`/`put` 只拿读锁，无重建开销。
- **风险 2（缩容按插入时间而非访问频次筛选）**：因为 Moka 不暴露条目的最后访问时间，缩容时极老但高频访问的热点条目可能排在刚插入的冷条目之后被淘汰。
  - **缓解**：缩容后热点条目会在下次查询自动回填，属于一次性冷启动抖动。

---

### 4. PR 4：`join_reorder` 支持 `SortMergeJoinExec`

- **本地分支 / Commit**：`pr/join-reorder-smj-rebase` (`8ca6d3e`, 基于 `upstream/main` `fa5bf37`)
- **改动文件与行数**：
  - `crates/sail-physical-optimizer/src/join_reorder/builder.rs`：**`+178 / -66`**
  - `crates/sail-physical-optimizer/src/join_reorder/mod.rs`：**`+228 / -5`**
  - `crates/sail-physical-optimizer/src/join_reorder/reconstructor.rs`：**`+41 / -13`**
  - 合计：3 files, **`+447 / -84`**

#### 问题是什么 & Root Cause
Sail 的基于代价的 DP Join Reorder 优化器（`crates/sail-physical-optimizer/src/join_reorder/`）之前在构建 Join Graph 时，**只识别 `HashJoinExec`**。

当用户关闭 `prefer_hash_join`（`prefer_hash_join = false`）或计划中出现 `SortMergeJoinExec` 时，`GraphBuilder` 会把 `SortMergeJoinExec` 当成不透明的边界叶子（region boundary），导致整个多表 Join 区域完全无法重排，严重劣化多表大查询的执行计划。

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

#### 问题是什么 & Root Cause
在 TPC-DS SF100 的 `q14` 上，只要开启分布式 Dynamic Filter（无论是 Flight Shuffle 还是 Storage Shuffle + AQE），查询在 Job 27 Stage 27 会**永久死锁（无限挂起）**。

**根本原因**：
DataFusion 56 的 `HashJoinExec(Partitioned)` 在启用 Dynamic Filter 时，内部使用 `SharedBoundsAccumulator`，要求该算子的**全部 `P` 个分区都向同一个 accumulator 汇报完成**后才会释放动态过滤器。
在 Sail 分布式执行中，每个 Task 只运行 1 个分区，因此 `preparation.rs` 中的模块级函数 `rewrite_single_partition_dynamic_filter_joins_for_partition` 会把 Stage 内的 `HashJoinExec(Partitioned)` 改写为 1 分区（让 `SharedBoundsAccumulator` 只需要 `1/1` 即可完成）。

但原函数的遍历条件是：只要遇到某个节点的任意子算子分区数 != 父节点分区数，就立刻停止向下递归！
而 `q14` 的 Stage 27 里存在 `ScalarSubqueryExec`（主输入 child 0 是 64 分区，而挂在后面的 3 个标量子查询 child 1..3 是 1 分区广播输入），导致递归在 `ScalarSubqueryExec` 处**直接中断**！其下方的 `HashJoinExec(Partitioned)` 保留了 64 分区声明，单个 Task 执行完自己的 1 个分区后，`SharedBoundsAccumulator` 永远卡在 `1/64` 死锁！同样的结构也会出现在 `CrossJoinExec`（child 0 为 1 分区广播，child 1 为 64 分区主输入）和 `NestedLoopJoinExec` 上。

#### 修复前 vs 修复后：核心代码改动精讲
在 Sail 分布式执行中，Worker 每次执行 Task 之前都会在 `crates/sail-execution/src/task_runner/preparation.rs` 调用 `rewrite_single_partition_dynamic_filter_joins_for_partition`，把当前 Stage 内的 `HashJoinExec(Partitioned)` 从声明的 64 分区改写为 1 分区（因为每个分布式 Task 只跑 1 个分区，不改的话 DataFusion 内部的 `SharedBoundsAccumulator` 会傻等 `64/64` 分区汇报，永远卡在 `1/64` 死锁）。

**修复前**：递归遍历算子树时，只要某个节点的**任意子算子分区数 ≠ 父节点分区数**，就直接 `return` 终止向下递归！
在 TPC-DS `q14` Stage 27 里，算子树长这样：
```text
ScalarSubqueryExec (64 分区)
  ├── child 0 (主输入, 64 分区) ──> HashJoinExec(Partitioned, 64 分区)  ◀── 必须改写成 1 分区！
  └── child 1..3 (标量子查询广播输入, 1 分区)                             ◀── 触发了“子分区数≠父分区数”，导致整棵子树被跳过！
```
**修复后**：放开对非对称多子节点算子的精准白名单下探：
- `ScalarSubqueryExec` → 沿主输入 **child 0** 继续递归改写（不碰 1 分区标量子查询分支）；
- `CrossJoinExec` / `NestedLoopJoinExec` → 沿 probe 主输入 **child 1** 继续递归改写（不碰 1 分区广播 build 分支）；
- 其他算子保持原有严格分区匹配校验不变。

**核心代码 Diff 精读（`crates/sail-execution/src/task_runner/preparation.rs`）**：
```diff
     if children.iter().any(|child| {
         child.output_partitioning().partition_count() != parent_partitions
     }) {
+        // ◀── ScalarSubqueryExec 主输入 child 0 是 64 分区，child 1..N 是 1 分区标量广播；
+        //     只沿 child 0 继续下探改写内部 HashJoinExec(Partitioned) 为单分区，彻底破除 1/64 死锁
+        if node.downcast_ref::<ScalarSubqueryExec>().is_some() && !children.is_empty() {
+            let mut new_children: Vec<_> = children.into_iter().cloned().collect();
+            new_children[0] = rewrite_single_partition_dynamic_filter_joins_for_partition(
+                partition, Arc::clone(&new_children[0]),
+            )?;
+            return Ok(node.with_new_children(new_children)?);
+        }
+        // ◀── CrossJoinExec / NestedLoopJoinExec 沿 probe 主分支 child 1 下探
+        if (node.downcast_ref::<CrossJoinExec>().is_some()
+            || node.downcast_ref::<NestedLoopJoinExec>().is_some())
+            && children.len() == 2
+        {
+            let right = rewrite_single_partition_dynamic_filter_joins_for_partition(
+                partition, Arc::clone(children[1]),
+            )?;
+            return Ok(node.with_new_children(vec![Arc::clone(children[0]), right])?);
+        }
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

#### 问题是什么 & Root Cause（Slot 配置与 AQE 的隐蔽耦合）
在 TPC-DS SF100 的 Storage Shuffle + AQE 基准测试中，开启 AQE 后 `q15`、`q31`、`q23`、`q67`、`q68` 等 5 条查询反而比不开 AQE **慢了 46%**（总耗时从 57.12s 劣化到 83.46s）。

**核心工作流与两层叠加根因**：
在 Storage Shuffle 下，当 Join 两侧的上游 Blocking Merge Stage 全部落盘后，Driver 的 `adaptive.rs` 会依次执行：① **Coalesce（合并小分区）** → 把 probe 侧原本 `partitions = 64` 个小分区合并成更少的 `n` 个分区；② **Convert to Broadcast Join** → 若一侧小表很小，把 `HashJoinExec(Partitioned)` 动态改写成 `HashJoinExec(CollectLeft)` 广播 Join。
问题出在两层叠加：
1. **高 Slot 导致 Coalesce 失效**：在高槽位配置下（如 `4 Workers × 256 Slots = 1024 总槽位`），AQE 默认 `adaptive_coalesce_min_partitions = 1024`，为了保住分区数不被合得太少，`effective_target_partition_bytes` 被硬压到 `1 MiB`，导致 `q15`/`q31` 的 probe 侧一个分区都合并不动，依然保持 `n = 64` 个任务；
2. **原地转广播引发 64× 读/建表放大**：即便 probe 侧根本没合并（`n == 64`），`convert_to_broadcast_join` 依然只判断 `small_total <= broadcast_join_threshold_bytes`（例如小表 5 MB <= 10 MB），强行把已经 Hash 分区好的 `Partitioned` 改成 `CollectLeft` 广播！
   - **原来（Partitioned）**：64 个任务各自只读小表的 **1/64**（总计 64 次 GET，建 1 份总哈希表）；
   - **错误转成广播后（CollectLeft）**：64 个任务每个都要去对象存储读完整小表的**全部 64 个分区**（`64 × 64 = 4,096` 次 LIST + >= 4,096 次 GET）并建 64 份完整哈希表——**任务数零减少，却凭空制造 64 倍读放大与建表放大**！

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

#### 问题是什么 & Root Cause
当一个 Broadcast Join Stage 在单个 Worker 上并发运行 `T` 个 Task（例如 16 个 probe 分区跑在同一个 Worker 进程内）时，原先每个 Task 都独立调用 `StorageStreamManager::fetch_stream`，导致同一个 Worker 对同一份只读广播流重复执行 **`T` 次 `LIST` + `T` 次 `GET` + `T` 次 Arrow IPC 解码**，在 S3/GCS 对象存储上既拖慢延迟又容易撞到 API QPS 限流。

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

#### 问题是什么 & Root Cause
`adaptive.rs` 之前只识别 `HashJoinExec(Partitioned)`。当查询使用 `SortMergeJoinExec`（例如设置 `optimizer.prefer_hash_join = false` 或未来由代价模型为大表 Join 选择 SMJ）时：
1. 即使运行时经过过滤后某一侧 Shuffle 输出只有几百 KB，AQE 也无法把它转成 Broadcast HashJoin；
2. `SortMergeJoinExec` 两侧还挂着 `EnsureRequirements` 插入的 `SortExec`，白白支付 O(N log N) 的排序开销；
3. AQE 的 Skew Join 拆分也无法作用于 `SortMergeJoinExec`。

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

#### 问题是什么 & Root Cause
即便有了 Worker 级 Broadcast Cache（消除了重复对象存储 I/O 与 Arrow 解码），同 Worker 上并发执行 `T` 个 probe 分区任务时，DataFusion 的 `HashJoinExec(CollectLeft)` 仍会在每个 Task 内**各自把相同的广播表重新构建 `T` 份完整的内存哈希表**，既浪费 `T` 倍 CPU，又占用 `T` 倍 `MemoryPool` 内存。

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

#### 问题是什么 & Root Cause
之前只能二选一：全局 `prefer_hash_join=true`（中小查询快 2×，但 1 TB 级大表 Join 极易 OOM）或全局 `prefer_hash_join=false`（全走 SMJ，安全但中小查询慢 2×）。缺少按单个 Join 估算 build 侧字节数自动切换的机制。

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

### 11. PR 5（本地独立 PR 就绪，建议先开 Issue 确认语法）：Delta Lake `.files` 元数据检查表

- **本地独立 PR 分支 / Commit**：`pr/delta-files-rebase`（`acb1fa5`, 基于 `upstream/main` `fa5bf37`）
#### 背景与核心代码改动精讲（不看 diff 也能懂）
Delta Lake 把表的每次提交记录在 `_delta_log/*.json` 事务日志里，通过重放日志得到某一版本的活跃文件快照（`DeltaSnapshot`）。用户在排查小文件、数据倾斜、分区分布或审计历史版本时，经常需要像查普通 SQL 表一样直接 `SELECT * FROM my_table.files VERSION AS OF 3` 查看活跃 Parquet 文件清单，而 Sail 此前只支持 `.detail` 与 `.history` 两种元数据后缀（且都未支持 Time Travel）。

**完整调用链（4 个文件如何串联）**：
```text
SQL: SELECT path, size, numRecords FROM my_table.files VERSION AS OF 2
  │
  ▼
1. LakeRelationProvider (crates/sail-delta-lake/src/lake_source.rs)
   注册 .detail / .history / .files 三个元数据后缀；仅 .files 声明支持 Time Travel（VERSION/TIMESTAMP AS OF）
  │
  ▼
2. DeltaInspectionType & files_schema() (crates/sail-delta-lake/src/spec/inspection.rs)
   新增枚举分支 Files，定义输出表结构：
   [path, partitionValues, size, modificationTime, dataChange, stats, numRecords, ...]
  │
  ▼
3. inspection/mod.rs
   路由到 DeltaInspectionType::Files 分支，加载指定版本的 DeltaSnapshot
   （同时保留 .detail / .history 显式拒绝 Time Travel 的校验）
  │
  ▼
4. inspection/files.rs (新增 +58 行)
   遍历已对账（reconciled，已排除被 Remove 的文件）的 DeltaSnapshot 活跃 Add 列表，
   将元数据直接组装为 Arrow RecordBatch 返回给查询引擎
```

#### 跨模型复核与测试增删明细
- **Claude 跨模型复核修复**：
  - 将 `TableProvider` 导入移出非测试作用域（消除 `--lib` 构建 `unused_imports` 报错）；
  - 将 `history_schema`、`detail_schema`、`DeltaInspectionType::{parse,name}` 收窄回 `pub(crate)`，不扩大公开 API。
- **新增测试（无删减旧测试）**：
  - `inspection_history_detail_and_files_against_local_delta_table`：搭建多版本提交本地 Delta 表，端到端验证 `.history` / `.detail` / `.files` 建表、`.files` `versionAsOf` Time Travel、`.detail`/`.history` 拒绝 Time Travel，以及 `DeltaLakeSource` 关系解析；
  - `test_files_inspection_edge_cases`：验证空表、分区值、删除文件后 snapshot 过滤等边界。
- **验证**：`cargo test -p sail-delta-lake inspection` **4/4 passed**；`cargo clippy --no-deps -p sail-delta-lake --lib` 与 `--tests` 双路 `-D warnings` **0 warnings**。

---

### 12. PR 9（本地独立 PR 就绪，第一梯队推荐发）：Storage Shuffle 流式读写（Multipart 写 + Arrow `StreamDecoder` 读）

- **本地独立 PR 分支 / Commit**：`pr/storage-shuffle-streaming-io`（`b6974cc`, 基于最新 `upstream/main` `62a53f7`；`dev` 上 commit `aafec1e`）
- **改动文件与行数**：
  - `crates/sail-execution/src/stream/storage/core.rs`：**`+546 / -69`**（单文件独立 PR，与 #3323 解耦，直接呼应上游 **Issue #2987** 及 `@linhr` 在 #3324 提出的 streaming read/write 方向）

#### 问题是什么 & Root Cause
1. **写端**：`StorageStreamSink` 原先在内存 `Vec<u8>` 中把所有 Arrow IPC 数据攒满 `max_file_size`（默认 128 MiB）后才整块 `store.put()`；64 个输出 channel 并发写时仅写缓冲峰值就可能占掉数 GB 堆内存。
2. **读端**：`fetch_stream` 原先对每个 `part-*.arrow` 调用 `store.get(&location).await?.bytes().await?`，一次性把整个 128 MiB 对象全读入内存再交给 `StreamReader::try_new(Cursor::new(bytes), None)` 解码。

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
- **风险 1（非 S3 兼容存储的等长分片限制）**：部分小众对象存储（如 Cloudflare R2）要求 multipart 除最后一片外其余分片严格等长；当前每批超过 5 MiB 即触发 flush，各分片大小可能略有差异。
  - **缓解**：S3 / GCS / Azure Blob / 本地盘均无等长分片要求；若未来需兼容 R2，只需在 `flush_multipart_chunk` 中按固定 `chunk_size` 切片即可。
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

#### 为什么需要这一步 & 核心代码改动（串联第 6、7、9 节的最后一块拼图）
回顾前面三步的演进故事：
- **第 6 节**为了防止 64 个 probe 任务把小表放大 64 倍，加了保守门槛 `small_total * n <= threshold`（按 Task 数 `n` 算）；
- **第 7 节（Broadcast Cache）+ 第 9 节（共享 `PreparedHashJoinBuild`）**落地后，同一个 Worker 进程上无论跑 16 个还是 64 个 probe Task，广播表都**只从对象存储读 1 次、只在内存里建 1 份哈希表**！
- 因此真实放大系数不再是任务数 `n`，而是集群里的 **Worker 数**！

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

#### 问题背景：优化前是怎么工作的？为什么会失效？
1. **旧机制（仅适用于 Pipelined Flight Shuffle）**：
   - DataFusion 原生的 Join Dynamic Filter 由**下游 Join Stage（Stage C）的 `HashJoinExec`** 在建完哈希表后产出 `DynamicFilterPhysicalExpr`（通常是 Join Key 的 Min/Max 范围），再由 Sail 的 `DynamicFilterCoordinator` 通过 gRPC 反向推送给上游大表扫描 Stage（Stage B）的 `ParquetSource`。
   - 这种「下游反推上游」只在 **Pipelined Shuffle** 下有效（Stage B 和 Stage C 并发运行，边扫边收过滤器）。
2. **在 Blocking Storage Shuffle 下的两大硬伤**：
   - **硬伤 1（阻塞屏障死锁/失效）**：在 Storage Shuffle 模式下，Sail 会在 Scan Stage 与 Join Stage 之间插入 `OutputMode::Blocking` 的 **Merge Stage**（落盘合并分区文件）。因此 Stage C（`HashJoinExec`）**必须等 Stage A（Build 端）和 Stage B（Probe 大表扫描）全部落盘完成后才能启动**！结果是 Stage B 在 Stage C 还没启动时就把 60 亿行 `lineitem` 全量扫完并写出 **101.9 GiB** 中间文件；同时旧协调器仍注册了这些跨 Blocking 不可达的过滤器，在 SF1000 `q5` 上直接引发 **600s 超时**。
   - **硬伤 2（Min/Max 对均匀分布 Key 剪枝率为 0%）**：在 TPC-H 中，`o_orderdate` 与 `o_orderkey` 统计独立，`s_suppkey` / `p_partkey` 过滤后也均匀散落在全值域，单纯 Min/Max 几乎跳不过任何 Parquet RowGroup；但真正匹配的键往往只占 **0.7%–20%**（如 `q8` 的 `part` 仅 0.7%、`q5` 的 `supplier('AFRICA')` 仅 20%）。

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

#### 为什么做这件事？（痛点与优化前的问题）
此前有两处关键阈值需要拍脑袋写死或让用户手工填字节数：
1. **HashJoin vs SortMergeJoin 切换阈值（第 10 节）**：`optimizer.sort_merge_join_threshold_bytes` 默认 `0`（关闭），用户根本不知道该设 `2 GiB`、`8 GiB` 还是 `20 GiB`——设小了中小查询变慢 2×，设大了大查询照样 OOM；
2. **Worker 级广播缓存 & 共享哈希表缓存上限（第 7、9 节）**：`StorageBroadcastCache` 和 `PreparedHashBuildCache` 分别硬编码 `64 MiB` 单条 / `256 MiB` 总量，在 512 MiB 小容器里可能偏大，在 32–64 GiB 大内存 Worker 上又浪费了大量可用缓存空间。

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

#### 为什么做这件事？（痛点与优化前的问题）
DataFusion 56.0.0 的 `HashJoinExec` 至今不支持磁盘溢写（只有 `SortExec` 和 `GroupedHashAggregate` 支持 Spill）。即使我们已有第 10/15 节的自动 SMJ 切换，但在统计信息缺失或严重低估的场景（或单机 Local 跑 1 TB TPC-H SF1000 `q9` 时 8 亿行 `partsupp` 建表），一旦优化器选了 `HashJoinExec` 且 Build 端超过 `FairSpillPool` 配额，任务会直接报 `ResourcesExhausted` OOM 失败（此前 SF1000 `q9` 单机给到 **80 GiB** 仍然 OOM）。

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

#### 为什么之前 Q18 是唯一一个 600 s 超时的查询？
在 1 TB TPC-H SF1000 集群压测中，前面 21 条查询全部顺利跑通，唯独 **`q18` 每次都卡死在 600 s 超时**。拆开它的逻辑计划，根因一目了然：
- **Q18 的 SQL 结构**：三张超大表做内连接（`customer` 1.5 亿行 ⋈ `orders` 15 亿行 ⋈ `lineitem` 60 亿行），外加一个极高选择性的 `IN` 子查询：
  ```sql
  o_orderkey IN (SELECT l_orderkey FROM lineitem GROUP BY l_orderkey HAVING SUM(l_quantity) > 300)
  ```
  在 SF1000 下，这个子查询只命中约 5.7 万个订单（过滤率 **>99.996%**）。
- **之前发生了什么**：DataFusion 的 `DecorrelatePredicateSubquery` 把 `IN` 子查询去相关为一个 `LeftSemiJoin`，但这个 `LeftSemiJoin` **悬停在三表 Join 树的最顶端**：
  ```text
  LeftSemiJoin(o_orderkey = s_orderkey)
    ├── InnerJoin(o_orderkey = l_orderkey)
    │     ├── InnerJoin(c_custkey = o_custkey)
    │     │     ├── TableScan: customer   (150M rows)
    │     │     └── TableScan: orders     (1.5B rows)
    │     └── TableScan: lineitem         (6.0B rows)
    └── Subquery (HAVING SUM(l_quantity) > 300)  (~57K rows)
  ```
- 由于 DataFusion 缺少 Spark Catalyst 中的 **`PushLeftSemiLeftAntiThroughJoin`** 规则，优化器无法把顶层的 `LeftSemiJoin` 穿透两个 `InnerJoin` 下推到 `orders` 上！结果执行引擎不得不先对 1.5 亿 + 15 亿 + 60 亿行做两轮全量 Shuffle 和超大 Sort-Merge Join，最后才把 99.996% 的行全部丢弃，直接 600 s 超时。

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
| **q6** | 97.9 s | PASS | **q17** | 230.0 s | PASS |
| **q7** | 188.8 s | PASS | **q18** | **281.4 s** *(原 600s TIMEOUT!)* | **PASS** |
| **q8** | 210.3 s | PASS | **q19** | 112.9 s | PASS |
| **q9** | 342.4 s | PASS | **q20** | 137.8 s | PASS |
| **q10** | 153.7 s | PASS | **q21** | 279.6 s | PASS |
| **q11** | 35.6 s | PASS | **q22** | 25.2 s | PASS |

- **q18 专项指标**：**600 s TIMEOUT → 281.4 s（`rows=100`）**，总 Shuffle 体积仅 **4.6 MiB**、Spill 体积仅 **100 KiB**！
- **单测 & 交叉审查**：`sail-logical-optimizer` 117/117 通过（含 Q18 嵌套 Inner 穿透、Left/Right/Full 外连接边界、跨子表过滤、歧义列、易变过滤、空条件与完整 `default_optimizer_rules()` Schema 不变性验证），`clippy -- -D warnings` 0 告警，经 Claude Opus 5.5 交叉审查 `PASS`。

---

## 第四部分：暂缓独立提上游 PR 的项

1. **PR 2（`local-process-cluster` 默认 `task_stream_memory_limit`，原 commit `3c9858f`）**
   - **原因**：`ExecutionMode::LocalProcessCluster` 仅存在于 `dev`，尚未合入 `upstream/main`，无法独立开 PR，随 `local-process-cluster` 特性一起保留在 `dev`。
2. **PR 5（`delta-lake` `.files` 表）**：已于 2026-12-16 完成 rebase、Claude 跨模型复核与 `--lib`/`--tests` 双路 `clippy -D warnings` 验收（见第 11 节，`pr/delta-files-rebase` `acb1fa5`），已移入「本地独立 PR 就绪」队列。

---

## 第五部分：终端审阅 Diff 命令速查

```bash
# 已发 PR 1a (#3323, 18/18 CI 全绿 + Copilot Approval)
git diff upstream/main...pr/storage-shuffle-memory-pool

# 已关闭 PR 1b (#3324, 按 @linhr 反馈关闭)
git diff upstream/main...pr/storage-shuffle-crc32-checksum

# 待审阅/待发 PR 3 (sail-cache 动态 limit/TTL)
git diff upstream/main...pr/sail-cache-dynamic-limit-ttl-rebase

# 待审阅/待发 PR 4 (join_reorder 支持 SMJ)
git diff upstream/main...pr/join-reorder-smj-rebase

# 待审阅/待发 PR 5 (Delta Lake .files 元数据表)
git diff upstream/main...pr/delta-files-rebase

# 待审阅/待发 PR 6 (Worker 级共享 PreparedHashJoinBuild)
git diff upstream/main...pr/shared-prepared-hash-join-build

# 待审阅/待发 PR 7 (Worker 级 Storage Broadcast Cache)
git diff upstream/main...pr/storage-shuffle-broadcast-cache

# 待审阅/待发 PR 8 (超大 Partitioned Join 自动切 SMJ)
git diff upstream/main...pr/select-large-sort-merge-join

# 待审阅/待发 PR 9 (Storage Shuffle 流式读写: Multipart + StreamDecoder)
git diff upstream/main...pr/storage-shuffle-streaming-io

# dev 上最新优化 commit
git show 377ca81   # Q14 Dynamic Filter 死锁修复
git show 2e97189   # AQE Broadcast Join 放大门槛修复
git show 9206e33   # AQE SMJ -> BHJ 转换与 SortExec 消除
git show aafec1e   # Storage Shuffle 流式读写 (Multipart + StreamDecoder)
git show 1ab2eff   # AQE Worker 级广播放大核算 + SMJ Skew 单测
git show ca34e67   # 跨 Blocking Shuffle 分布式 Semi-Join Bloom Filter 剪枝
```
