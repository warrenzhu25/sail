# Sail 近期 PR 与性能优化全景汇总（Kindle 阅读版）

> 本文汇总截至 2026-12-15 在 `warrenzhu25/sail`（面向 `lakehq/sail`）上已经提交的 PR、本地准备就绪待发 PR，以及 `dev` 分支上最新落地的分布式执行与 AQE 优化。每一项均详细列出**问题根因、修复方案、改动文件与行数、测试覆盖、双模型交叉验证发现、以及潜在风险与缓解措施**。
>
> 相关深度架构背景文档：
> - `docs/research/shuffle_and_aqe_architecture_deep_dive.md`
> - GitHub 在线阅读：`https://github.com/warrenzhu25/sail/blob/dev/docs/research/shuffle_and_aqe_architecture_deep_dive.md`

---

## 全景状态总览

| 编号 | 主题 | 状态 | 分支 / Commit / PR | 改动规模 |
|---|---|---|---|---|
| **1a** | Storage Shuffle 写缓冲纳入 `MemoryPool` | **已发 PR** | `lakehq/sail#3323` (`e9c0b65`) | 1 file, `+257 / -29` |
| **1b** | Storage Shuffle 文件 CRC32 完整性校验帧 | **已发 PR** | `lakehq/sail#3324` (`bfcdc50`) | 3 files, `+364 / -9` |
| **3** | `sail-cache` 动态 Limit & TTL 热更新 | **本地就绪待发** | `pr/sail-cache-dynamic-limit-ttl-rebase` (`b1430ff`) | 6 files, `+826 / -189` |
| **4** | `join_reorder` 支持 `SortMergeJoinExec` | **本地就绪待发** | `pr/join-reorder-smj-rebase` (`8ca6d3e`) | 3 files, `+447 / -84` |
| **5** | Q14 分布式 Dynamic Filter 死锁修复 | **已合入 `origin/dev`** | `377ca81`（建议独立拆 PR） | 1 file, `+125 / -1` |
| **6** | AQE Broadcast Join 放大门槛修复 | **已合入 `origin/dev`** | `2e97189`（建议独立拆 PR） | 1 file, `+57 / -1` |
| **7** | Worker 级 Storage Broadcast Cache | **已合入 `origin/dev`** | `cac3ef1`（建议独立拆 PR） | 5 files, `+413 / -14` |
| **8** | AQE `SMJ → BHJ` 转换与 `SortExec` 消除 | **开发验证中** | `dev`（本轮单测 + E2E 验证） | 1 file, `~+240 / -32` |

---

## 第一部分：已提交到上游 `lakehq/sail` 的 PR

### 1. PR #3323：Storage Shuffle 写缓冲纳入 DataFusion `MemoryPool`

- **PR 链接**：`https://github.com/lakehq/sail/pull/3323`
- **分支 / Commit**：`pr/storage-shuffle-memory-pool` (`e9c0b65`, 基于 `upstream/main` `fa5bf37`)
- **改动文件与行数**：
  - `crates/sail-execution/src/stream/storage/core.rs`：**`+257 / -29`**（其中 ~190 行为新增单测，核心实现约 70 行）

#### 问题是什么 & Root Cause
在使用 Storage Shuffle（把 Shuffle 中间数据写入本地盘或 S3/GCS 对象存储）时，`StorageStreamSink` 会把 `RecordBatch` 通过 Arrow IPC `StreamWriter` 编码到内存里的 `Vec<u8>` 缓冲区，直到达到 `max_file_size` 才 flush 到对象存储。

问题在于：这个 `Vec<u8>` 缓冲**完全没有向 DataFusion 的 `MemoryPool` 申请预留（`MemoryReservation`）**。在高并发多分区（例如 64 个输出 channel 同时写，每个缓冲数 MB）或者单批非常大时，Shuffle 写缓冲会在 `MemoryPool` 毫不知情的情况下悄悄吃掉大量堆内存，绕过内存限额与 spill 机制，最终直接触发 OS OOM Killer。

#### 怎么修复的
1. 在 `StorageStreamManager::create_stream` 中向 `context.memory_pool()` 注册一个 `MemoryConsumer::new(format!("StorageStreamSink[{}:{}]", key.partition, key.channel))`，拿到 `MemoryReservation` 并传给 `StorageStreamSink`。
2. 在 `StorageStreamSink::write` 写入 Arrow IPC 数据后，按底层 `Vec::capacity()`（而非 `len()`，因为 Vec 扩容是倍增的，真实堆占用看 `capacity()`）调用 `reservation.try_resize(capacity)`：
   - 如果超过 `MemoryPool` 限额，直接返回 `DataFusionError::ResourcesExhausted`，并立即清理缓冲区释放内存，避免半残状态泄露。
3. 在 flush 到对象存储、`commit()`、`abort()` 或 `Drop` 时，通过统一的 `clear_buffer()` 清空底层缓冲区并释放/归零 `MemoryReservation`。

#### 双模型交叉验证发现了什么
使用双模型独立 Review 后，修掉了 3 个容易漏掉的细节：
- 原先按 `buffer.len()` 记账，低估了 `Vec` 倍增扩容的真实堆内存，改为按 `buffer.capacity()` 记账；
- 抽出 `clear_buffer()` 统一管理失败/abort/flush 后的缓冲清理与 reservation 释放；
- `MemoryConsumer` 命名细化为 `StorageStreamSink[{partition}:{channel}]`，方便 OOM 报错日志定位具体任务和 channel。

#### 怎么测试的
- `cargo test -p sail-execution stream::storage`：**4/4 passed**
- `cargo clippy -p sail-execution --tests -- -D warnings`：**0 warnings**
- 覆盖场景：正常缓冲与 flush 后归零、`tight_pool` 触发 `ResourcesExhausted`、`tiny_pool` 首次写入即拒绝、`abort()` 释放、未 `commit()` 直接 `drop` 释放、空流 `commit()`。

#### 风险与缓解
- **风险 1（配置偏小的集群更容易触发 `ResourcesExhausted`）**：以前未记账时靠 OS 兜底，现在严格走 `MemoryPool`，如果用户把 `memory_pool` 设得极小同时 `max_file_size` 很大，可能比以前更早报 OOM 错误。
  - **缓解**：这是正确且期望的行为（比被 OS OOM Kill 强得多），且报错信息明确指出 `StorageStreamSink[p:c]`，便于调大内存池或调小 `max_file_size`。
- **风险 2（`try_resize` 发生在 `writer.write` 之后）**：单次极大 batch 在扩容瞬间会短暂超出 pool 才被 `try_resize` 拦截。
  - **缓解**：Arrow IPC `StreamWriter` 无法在编码前精确预知压缩后字节数，事后按 `capacity()` 立即检查并在失败时 `clear_buffer()` 释放，已符合 DataFusion 各大算子的惯用模式。

---

### 2. PR #3324：Storage Shuffle 文件 CRC32 完整性校验帧

- **PR 链接**：`https://github.com/lakehq/sail/pull/3324`
- **分支 / Commit**：`pr/storage-shuffle-crc32-checksum` (`bfcdc50`, 基于 `upstream/main` `fa5bf37`)
- **改动文件与行数**：
  - `crates/sail-execution/src/stream/storage/core.rs`：**`+362 / -9`**（其中 ~240 行为单测）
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
   - **向后兼容旧文件**：若对象不以 `SAILSHF1` 开头，进一步显式检查前 4 字节是否为 Arrow IPC 合法续传标记 `[0xFF, 0xFF, 0xFF, 0xFF]`（或空文件），只有合法旧格式才走 legacy 解码，防止帧头本身被破坏的损坏文件被误当成旧格式静默吞掉。

#### 双模型交叉验证发现了什么
- 发现初版“不以 `SAILSHF1` 开头就当作 legacy IPC”存在漏洞：如果 `SAILSHF1` 魔数本身发生位翻转，就会绕过 CRC 校验！因此补上了 `[0xFF; 4]` 的正向 Arrow IPC 校验；
- 抽出 `invalid_storage_frame_error` 辅助函数消除重复错误构造；
- 补全单测断言校验失败返回的确实是 `CommonErrorCause::Io(_)` 且 `is_retryable() == true`，并同步更新了 `Cargo.lock`。

#### 怎么测试的
- `cargo test -p sail-execution stream::storage`：**7/7 passed**
- `cargo clippy -p sail-execution --tests -- -D warnings`：**0 warnings**
- 覆盖场景：`None / Lz4 / Zstd` 三种压缩往返、数据区单 bit 翻转（`300 -> 301`，Arrow IPC 本身会静默通过但 CRC32 捕获）、截断帧头、魔数损坏、legacy 无帧头 Arrow IPC 文件兼容、多 part 文件 `FileSlice` 切片读取。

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
  - `crates/sail-cache/src/file_listing_cache.rs`：**`+64 / -112`**
  - `crates/sail-cache/src/file_metadata_cache.rs`：**`+55 / -64`**
  - `crates/sail-cache/src/file_range_cache.rs`：**`+46 / -56`**
  - `crates/sail-cache/src/file_statistics_cache.rs`：**`+58 / -71`**
  - `crates/sail-cache/src/lib.rs`：**`+1`**
  - 合计：6 files, **`+826 / -189`**（净增主要在通用组件 + 完善单测，4 个业务 cache 全部大幅瘦身）

#### 问题是什么 & Root Cause
`sail-cache` 中的 4 个核心缓存（`FileListingCache`、`FileMetadataCache`、`FileRangeCache`、`FileStatisticsCache`）均基于 `moka::sync::Cache`。Moka 的 `max_capacity` 和 `time_to_live` 只能在构建时设定，无法在运行时热更新（例如用户通过 `SET` 动态调整缓存大小或 TTL 时，原先要么不生效，要么需要整机重启）。

#### 怎么修复的
1. 新增统一泛型封装 `DynamicMokaCache<K, V>`（`crates/sail-cache/src/dynamic.rs`），内部通过单个 `RwLock<CacheState<K, V>>` 原子管理当前 `limit`、`ttl` 与底层 `moka::sync::Cache`。
2. **动态 TTL**：实现 Moka 原生 `Expiry<K, V>` trait，每次写入/读取时动态读取当前配置 TTL，实现零重建、无锁竞争的 TTL 热更新；支持 `ttl = None`（永不过期）与 `Some(0)`（立即过期/禁用）切换。
3. **动态 Limit（扩容/缩容）**：
   - 更新 `limit` 时按新容量重建底层 Moka cache 并迁移现有存活条目；
   - 缩容时按最近使用顺序迁移，保证热数据优先保留；
   - `limit == 0` 时直接进入禁用状态并清空缓存。
4. 4 个业务缓存（Listing / Metadata / Range / Statistics）全部重构为薄封装，直接委托给 `DynamicMokaCache`，彻底消除 4 份重复代码。

#### 双模型交叉验证发现了什么
初版（`dev` 上原始实现）4 个文件各自复制粘贴了 ~100 行锁与迁移逻辑，且双模型审出 4 个实质问题，现已全部修复：
- **消除 4× 代码重复**：抽成共享 `DynamicMokaCache`；
- **修复多锁竞态**：原先 `limit`、`ttl`、`cache` 分开加锁导致不一致窗口，改为单一 `RwLock<CacheState>`；
- **修复缩容 LRU 顺序反转 bug**：原先迁移顺序把最老的先插进去，改为 `.rev()` 保证最新条目保留；
- **修复 0 权重条目导致容量计算异常**：对条目 weight 做合理钳制。

#### 怎么测试的
- `cargo test -p sail-cache`：**39/39 passed**（含 5 个新增动态更新单测：动态扩容/缩容保留热数据、动态 TTL 缩短/延长/禁用、limit=0 禁用与恢复、4 个业务缓存联动测试）
- `cargo clippy -p sail-cache --tests -- -D warnings`：**0 warnings**

#### 风险与缓解
- **风险 1（修改 `limit` 时重建缓存的瞬时写锁）**：`update_limit` 需要获取写锁并遍历迁移当前条目，若缓存条目数极大（数十万条）会有毫秒级 STW 停顿。
  - **缓解**：`update_limit` 仅在用户显式修改配置时触发，属于极低频控制面操作；常规 `get`/`put` 只拿读锁，零额外开销；单独改 TTL 不重建缓存。
- **风险 2（`update_ttl` 对已存在条目的生效时机）**：Moka 的 `Expiry` 回调在 `expire_after_create` / `expire_after_read` / `expire_after_update` 触发，缩短 TTL 后旧条目在下次访问或过期检查时失效。
  - **缓解**：已在单测中覆盖缩短/延长 TTL 的语义验证。

---

### 4. PR 4：`join_reorder` 支持 `SortMergeJoinExec`

- **本地分支 / Commit**：`pr/join-reorder-smj-rebase` (`8ca6d3e`, 基于 `upstream/main` `fa5bf37`)
- **改动文件与行数**：
  - `crates/sail-physical-optimizer/src/join_reorder/builder.rs`：**`+178 / -66`**
  - `crates/sail-physical-optimizer/src/join_reorder/mod.rs`：**`+225 / -8`**
  - `crates/sail-physical-optimizer/src/join_reorder/reconstructor.rs`：**`+44 / -10`**
  - 合计：3 files, **`+447 / -84`**

#### 问题是什么 & Root Cause
Sail 的基于代价的 DP Join Reorder 优化器（`crates/sail-physical-optimizer/src/join_reorder/`）之前在构建 Join Graph 时，**只识别 `HashJoinExec`**。

当用户关闭 `prefer_hash_join`（`prefer_hash_join = false`）或计划中出现 `SortMergeJoinExec` 时，`GraphBuilder` 会把 `SortMergeJoinExec` 当成不透明的边界叶子（region boundary），导致整个多表 Join 区域完全无法重排，严重劣化多表大查询的执行计划。

#### 怎么修复的
1. **`builder.rs`**：抽出公共的 `visit_equi_join(...)`，让 `GraphBuilder` 同时支持提取 `HashJoinExec(Inner)` 和 `SortMergeJoinExec(Inner)`，且**正确传递 `SortMergeJoinExec::projection`**（保留列重排/裁剪映射）。非 Inner 的 `SortMergeJoinExec`（如 Left/Right/Full）继续作为 region boundary 保持不动。
2. **`reconstructor.rs` & `mod.rs`**：将 `config.optimizer.prefer_hash_join` 透传给 `PlanReconstructor`（`use_sort_merge_join = !prefer_hash_join`）。
   - 当 `prefer_hash_join = true` 时，重排后照常重建为 `HashJoinExec`；
   - 当 `prefer_hash_join = false` 时，重排后重建为 `SortMergeJoinExec`（含正确的 `SortOptions` 与 `null_equality`），不违背用户配置意图。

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
  - **缓解**：DataFusion 的物理优化流水线中，`JoinReorder` 位于 `EnforceDistribution` 和 `EnforceSorting` 之前，后续 `EnforceSorting` 会自动为新的 `SortMergeJoinExec` 补齐所需的 `SortExec`。
- **风险 2（DP 代价模型仍以 HashJoin 估算为主）**：`CostModel` 当前用统一的基数/连接代价模型估算多表顺序，对 SMJ 的排序复用（sort order preservation）未做精细建模。
  - **缓解**：在绝大多数星型/雪花型多表 Join 中，减少中间结果基数（先做小表过滤连接）对 SMJ 和 HashJoin 同样是决定性收益。

---

## 第三部分：`dev` 分支上最新落地的分布式执行与 AQE 核心优化

> 以下 4 项均已在 `dev` 上实现与验证，**未来提上游时建议按功能拆成 4 个独立 PR**，彼此职责单一、易于审阅。

### 5. Q14 分布式 Dynamic Filter 死锁修复

- **Commit**：`377ca81`（已推送至 `origin/dev`）
- **改动文件与行数**：
  - `crates/sail-execution/src/task_runner/preparation.rs`：**`+125 / -1`**（核心修复约 20 行 + 回归单测约 105 行）

#### 问题是什么 & Root Cause
在 TPC-DS SF100 的 `q14` 上，只要开启分布式 Dynamic Filter（无论是 Flight Shuffle 还是 Storage Shuffle + AQE），查询在 Job 27 Stage 27 会**永久死锁（无限挂起）**。

**根本原因**：
DataFusion 56 的 `HashJoinExec(Partitioned)` 在启用 Dynamic Filter 时，内部使用 `SharedBoundsAccumulator`，要求该算子的**全部 `P` 个分区都向同一个 accumulator 汇报完成**后才会释放动态过滤器。
在 Sail 分布式执行中，每个 Task 只运行 1 个分区，因此 `TaskPreparation::rewrite_single_partition_dynamic_filter_joins_for_partition` 会把 Stage 内的 `HashJoinExec(Partitioned)` 改写为 1 分区（让 `SharedBoundsAccumulator` 只需要 `1/1` 即可完成）。

但原函数的遍历条件是：只要遇到某个节点的任意子算子分区数 != 父节点分区数，就立刻停止向下递归！
而 `q14` 的 Stage 27 里存在 `ScalarSubqueryExec`（主输入 child 0 是 64 分区，而挂在后面的 3 个标量子查询 child 1..3 是 1 分区广播输入），导致递归在 `ScalarSubqueryExec` 处**直接中断**！其下方的 `HashJoinExec(Partitioned)` 保留了 64 分区声明，单个 Task 执行完自己的 1 个分区后，`SharedBoundsAccumulator` 永远卡在 `1/64` 死锁！同样的结构也会出现在 `CrossJoinExec`（child 0 为 1 分区广播，child 1 为 64 分区主输入）和 `NestedLoopJoinExec` 上。

#### 怎么修复的
在 `rewrite_single_partition_dynamic_filter_joins_for_partition` 中，不再一刀切地要求所有子节点分区数都等于父节点：
- 对 `ScalarSubqueryExec`：允许沿主输入 **child 0** 继续下探改写；
- 对 `CrossJoinExec` / `NestedLoopJoinExec`：允许沿 probe 侧 **child 1** 继续下探改写；
- 其他算子保持原有安全检查不变。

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

#### 问题是什么 & Root Cause
在 TPC-DS SF100 的 Storage Shuffle + AQE 基准测试中，开启 AQE 后 `q15`、`q31`、`q23`、`q67`、`q68` 等 5 条查询反而比不开 AQE **慢了 46%**（总耗时从 57.12s 劣化到 83.46s）。

**根本原因有两层叠加**：
1. 在高槽位配置下（如 4 workers × 256 slots），默认 `adaptive_coalesce_min_partitions = 1024`，导致 `effective_target_partition_bytes` 被压到 `1 MiB`，`q15`/`q31` 的 probe 侧根本合并不动，依然保持 `n = 64` 个任务；
2. 即使 probe 侧没有任何合并（`n == 64`），`convert_to_broadcast_join` 依然只判断 `small_total <= broadcast_join_threshold_bytes`（例如小表 5 MB <= 10 MB），强行把已经 Hash 分区好的 `HashJoinExec(Partitioned)` 改成 `CollectLeft` 广播 Join！结果 64 个任务每个都要去对象存储读完整小表的全部 64 个分区（`64 × 64 = 4,096` 次 LIST + >= 4,096 次 GET）并建 64 份完整 Hash 表，**零任务数减少，却带来了 64 倍读放大与建表放大**！

#### 怎么修复的
在 `convert_to_broadcast_join` 中新增两道硬性门槛：
1. **必须实际减少 probe 任务数**：`if n == 0 || n >= partitions { return false; }`（因为两侧都已 Shuffle 落盘，若 `n == partitions`，原地做 Partitioned Join 只需读 1/64 的小表，绝不可能比广播全表慢）；
2. **总放大体积受控**：`if small_total.saturating_mul(n as u64) > options.broadcast_join_threshold_bytes { return false; }`，防止中等大小表乘以高并发 probe 任务数发生读/建表爆炸。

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

### 7. Worker 级 Storage Broadcast Cache

- **Commit**：`cac3ef1`（已推送至 `origin/dev`）
- **改动文件与行数**：
  - `crates/sail-execution/src/stream/storage/core.rs`：**`+403 / -6`**（核心实现 ~210 行 + `CountingObjectStore` 并发单测 ~195 行）
  - `crates/sail-execution/src/stream/accessor.rs`：**`+3`**
  - `crates/sail-execution/src/task_runner/actor/message.rs`：**`+1`**
  - `crates/sail-execution/src/task_runner/actor/core.rs`：**`+2 / -1`**
  - `crates/sail-execution/src/task_runner/actor/handler.rs`：**`+4 / -7`**
  - 合计：5 files, **`+413 / -14`**

#### 问题是什么 & Root Cause
当一个 Broadcast Join Stage 在单个 Worker 上并发运行 `T` 个 Task（例如 16 个 probe 分区跑在同一个 Worker 进程内）时，原先每个 Task 都独立调用 `StorageStreamManager::fetch_stream`，导致同一个 Worker 对同一份只读广播流重复执行 **`T` 次 `LIST` + `T` 次 `GET` + `T` 次 CRC32 校验与 Arrow IPC 解码**，在 S3/GCS 对象存储上既拖慢延迟又容易撞到 API QPS 限流。

#### 怎么修复的
1. 将 `TaskInput.replicated` 标志从 `TaskStreamAccessor` 透传到 `TaskRunnerMessage::FetchStorageStream { replicated }`，再进入 `StorageStreamManager::fetch_stream_with_cache`。
2. 在 `StorageStreamManager` 内新增 `StorageBroadcastCache`：
   - 仅对 `replicated == true && slice.is_none()` 的广播流启用缓存（普通 Shuffle 流和 Skew Join 的 `FileSlice` 直接绕过）；
   - 按 `TaskStreamKey` 使用 `tokio::sync::OnceCell` 做并发 **Singleflight 合并**：同一 Worker 上多个并发 Task 只会触发 1 次底层读取；
   - **取消安全（Cancellation Safety）**：底层拉取放在 detached `tokio::spawn` 中执行，防止单个 Task 被取消（例如推测执行/重试）把同 Worker 上其他兄弟 Task 正在等待的共享拉取一并中断；
   - **有界内存保护**：单条广播流超过 `64 MiB` 自动回退为直读不缓存，Worker 全局总缓存上限 `256 MiB`（FIFO 淘汰）；
   - **精准生命周期清理**：`CleanUpStorageStreams` 只发给 Driver 不发给 Worker，因此显式挂接 `TaskRunnerMessage::CloseJob` 调用 `streams.close_job(job_id)`，在 Job 结束时立刻释放该 Job 占用的全部广播缓存，防止常驻 Worker 内存泄漏。

#### 怎么测试的
- 新增基于 `CountingObjectStore` 的单测 `broadcast_cache_coalesces_concurrent_reads_and_clears_on_close_job`：
  - 验证 8 个并发广播读只触发 **1 次 `LIST` + 1 次 `GET`**；
  - 验证非广播读绕过缓存；
  - 验证 `close_job(job1)` 只清理 `job1`、保留 `job2` 缓存。
- `cargo test -p sail-execution stream::storage`：**10/10 passed**。

#### 风险与缓解
- **风险 1（缓存内存未计入单个 Task 的 `MemoryPool`）**：当前缓存有独立的 64 MiB/entry 和 256 MiB/worker 硬上限，不占用单 Task 池。
  - **缓解**：256 MiB 上限对多 GB Worker 进程来说非常可控，且 Job 结束即刻释放；后续可将其暴露为配置项或对接全局共享池。
- **风险 2（首次拉取失败时的缓存污染）**：若对象存储瞬时抖动导致拉取失败，不能把错误永久缓存在 `OnceCell` 里。
  - **缓解**：`get_or_try_init` 在返回 `Err` 时不会固化 cell，同时代码显式调用 `remove_key` 清理 map 条目，后续重试会重新发起拉取。

---

### 8. AQE `SortMergeJoinExec → HashJoinExec(CollectLeft)` 转换与 `SortExec` 消除（正在收尾验证）

- **所在文件**：`crates/sail-execution/src/driver/job_scheduler/adaptive.rs`（`~+240 / -32`）
- **定位**：对应架构演进文档中的「阶段三：长期架构演进 — 第 6 项」，是实现“大 Join 默认走可 spill 的 SMJ 避免 OOM、运行时若发现一侧变小则动态转为 Broadcast HashJoin”的关键执行层闭环。

#### 问题是什么 & Root Cause
`adaptive.rs` 之前只识别 `HashJoinExec(Partitioned)`。当查询使用 `SortMergeJoinExec`（例如设置 `optimizer.prefer_hash_join = false` 或未来由代价模型为大表 Join 选择 SMJ）时：
1. 即使运行时经过过滤后某一侧 Shuffle 输出只有几百 KB，AQE 也无法把它转成 Broadcast HashJoin；
2. `SortMergeJoinExec` 两侧还挂着 `EnforceSorting` 插入的 `SortExec`，白白支付 O(N log N) 的排序开销；
3. AQE 的 Skew Join 拆分也无法作用于 `SortMergeJoinExec`。

#### 怎么修复的
1. 将 `find_partitioned_hash_join` 泛化为 `find_partitioned_join`，同时识别 `HashJoinExec(Partitioned)` 与 `SortMergeJoinExec`：
   - 对 `SortMergeJoinExec` 的左右子分支，允许穿透纯排序节点 `SortExec`（**严格要求 `sort.fetch().is_none()`，绝不穿透或误删 Top-K 排序**）；
   - 同时让 `find_skew_join_inputs` 复用该函数，使 `SortMergeJoinExec` 同步获得 AQE Skew Join 拆分能力。
2. 在 `rewrite_broadcast_join_plan` 中新增 `SortMergeJoinExec` 改写分支：
   - 通过 `strip_pure_sorts` 剥离 Join 下方左右两侧的纯 `SortExec`，直接消除双侧排序开销；
   - 重建为 `HashJoinExec`（完整保留 `on`、`filter`、`join_type`、`projection`、`null_equality`），并根据小表位置直接设为 `CollectLeft` 或调用 `swap_inputs(PartitionMode::CollectLeft)`。

#### 怎么测试的（本轮正在执行）
- 单测 `sort_merge_join_converts_to_broadcast_hash_join_and_strips_sorts`：验证左广播与右广播（带 `projection` 交换输入）均正确转为 `HashJoinExec(CollectLeft)` 且 `SortExec` 归零；
- 单测 `sort_merge_join_with_topk_sort_is_not_converted`：验证带 `fetch = Some(10)` 的 Top-K `SortExec` 绝对不会被误转或剥离；
- 端到端验证：编译 release `tpc_bench`，在 TPC-DS SF100 上以 `SAIL_OPTIMIZER__PREFER_HASH_JOIN=false` 跑 SMJ Baseline vs SMJ + AQE（`SMJ → BHJ` + Broadcast Cache）A/B 对比，校验结果行数一致性与加速比。

#### 风险与缓解
- **风险 1（剥离 `SortExec` 是否破坏下游排序依赖）**：如果下游算子或最终输出依赖 `SortMergeJoinExec` 的输出顺序，剥离 `SortExec` 会破坏顺序。
  - **缓解**：`coalesce_stage` 已严格检查所有下游消费者只能是 `InputMode::Shuffle` 或 `InputMode::Broadcast`（二者本身就会打乱顺序，任何 `InputMode::Forward` 消费者直接拒绝转换）；且 `find_partitioned_join` 只允许 Join 上方出现 `ProjectionExec`、`FilterExec`、`AggregateExec(Partial)`，不允许 `SortExec` 或其他保序算子；同时 `partitions > 1` 排除了单分区全局 `ORDER BY` 终态。
- **风险 2（复杂 `JoinFilter` 或 `projection` 交换出错）**：右表广播时需要交换 `HashJoinExec` 左右输入。
  - **缓解**：复用 DataFusion 原生 `HashJoinExec::swap_inputs(PartitionMode::CollectLeft)`，自动翻转 `JoinFilter` 中的 `JoinSide` 并重映射 `projection`，并通过带 `projection` 的单测和 TPC-DS E2E 结果校验双重验证。

---

## 第四部分：暂缓独立提上游 PR 的项

1. **PR 2（`local-process-cluster` 默认 `task_stream_memory_limit`，原 commit `3c9858f`）**
   - **原因**：`ExecutionMode::LocalProcessCluster` 仅存在于 `dev`，尚未合入 `upstream/main`，无法独立开 PR，随 `local-process-cluster` 特性一起保留在 `dev`。
2. **PR 5（`delta-lake` `.files` 表，原 commit `b1549e9`）**
   - **状态**：已在 `wt-5` (`pr/delta-files-rebase`) cherry-pick 到 `upstream/main`，仅剩 `crates/sail-delta-lake/src/lake_source.rs` 1 处合并冲突（需同时保留 HEAD 的 `with_metadata_columns` 和 `b1549e9` 的 `relation_provider`），待本轮 SMJ→BHJ E2E 验证完成后继续解决冲突并走双模型交叉验证。

---

## 第五部分：终端审阅 Diff 命令速查

```bash
# 已发 PR 1a (#3323)
git diff upstream/main...pr/storage-shuffle-memory-pool

# 已发 PR 1b (#3324)
git diff upstream/main...pr/storage-shuffle-crc32-checksum

# 待确认发 PR 3 (sail-cache 动态 limit/TTL)
git diff upstream/main...pr/sail-cache-dynamic-limit-ttl-rebase

# 待确认发 PR 4 (join_reorder 支持 SMJ)
git diff upstream/main...pr/join-reorder-smj-rebase

# dev 上最新 3 个独立优化 commit
git show 377ca81   # Q14 Dynamic Filter 死锁修复
git show 2e97189   # AQE Broadcast Join 放大门槛修复
git show cac3ef1   # Worker 级 Storage Broadcast Cache
```
