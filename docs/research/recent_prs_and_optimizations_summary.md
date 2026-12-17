# Sail 近期 PR 与性能优化全景汇总（Kindle 阅读版）

> 本文汇总截至 2026-12-16 在 `warrenzhu25/sail`（面向 `lakehq/sail`）上已经提交的 PR、本地基于 `upstream/main`（`fa5bf37`）准备就绪待发 PR，以及 `dev` 分支上最新落地的分布式执行与 AQE 优化。每一项均经过**跨模型（Gemini 4 Neon / Gemini 4 Hydrogen / Claude Opus）逐行对照源码与 git diff 交叉验证**，详细列出**问题根因、修复方案、改动文件与行数、测试覆盖、交叉验证发现、以及潜在风险与缓解措施**。
>
> 相关深度架构背景文档：
> - `docs/research/shuffle_and_aqe_architecture_deep_dive.md`
> - GitHub 在线阅读：`https://github.com/warrenzhu25/sail/blob/dev/docs/research/shuffle_and_aqe_architecture_deep_dive.md`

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

#### 怎么修复的
1. 在 `StorageStreamManager::create_stream` 中向 `context.memory_pool()` 注册一个 `MemoryConsumer::new(format!("StorageStreamSink[{}:{}]", key.partition, key.channel))`，拿到 `MemoryReservation` 并传给 `StorageStreamSink`。
2. 在 `StorageStreamSink::write` 写入 Arrow IPC 数据后，按底层 `Vec::capacity()`（而非 `len()`，因为 Vec 扩容是倍增的，真实堆占用看 `capacity()`）调用 `reservation.try_resize(capacity)`：
   - 如果超过 `MemoryPool` 限额，直接返回 `DataFusionError::ResourcesExhausted`，并立即清理缓冲区释放内存，避免半残状态泄露。
3. `StorageStreamSink` 采用延迟初始化（首次 `write` 时才创建 `StreamWriter`）：正常非空 `flush_file()` 路径通过 `self.writer.take()` 写出对象并直接调用 `self.reservation.free()`；空 flush、写入/预留失败、`abort()` 和 `Drop` 则通过统一的 `clear_buffer()` 清空缓冲区并归零 `MemoryReservation`。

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

#### 怎么修复的
1. 新增统一泛型封装 `DynamicMokaCache<K, V>`（`crates/sail-cache/src/dynamic.rs`），内部通过单个 `RwLock<CacheState<K, V>>` 原子管理当前 `limit`、`ttl` 与底层 `moka::sync::Cache`。
2. **动态 TTL**：实现 Moka 原生 `Expiry<K, V>` trait（`TimedExpiry(Option<Duration>)`，实现 `expire_after_create` 与 `expire_after_update`，依据 `TimedEntry.inserted_at` 在重建后保留每条记录的剩余 TTL）。调用 `update_cache_ttl` 时获取写锁并执行 `rebuild_locked`，立即过滤掉在新 TTL 下已过期的条目并重建底层 Moka 缓存；同时在 `get` / `contains_key` / `len` 时在读锁下按 `inserted_at` 与 `state.ttl` 做过期检查；支持 `ttl = None`（永不过期）与 `Some(0)`（立即过期/禁用）切换。
3. **动态 Limit（扩容/缩容）**：
   - 更新 `limit` 时获取写锁并调用 `rebuild_locked` 按新容量重建底层 Moka cache 并迁移现有存活条目；
   - 缩容时按**插入时间（`inserted_at` 降序，新插入优先）**筛选保留集（Moka 的 `iter()` 不暴露最后访问时间），再以 `.rev()`（先插较早条目、后插最新条目）写回新缓存，确保最新插入的条目位于 Moka LRU 尾端优先保留；
   - `limit == 0` 时直接进入禁用状态并清空缓存。
4. 4 个业务缓存（Listing / Metadata / Range / Statistics）全部重构为薄封装，直接委托给 `DynamicMokaCache`，彻底消除 4 份重复逻辑。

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

#### 怎么修复的
1. **`builder.rs`**：抽出公共的 `visit_equi_join(...)`，让 `GraphBuilder` 同时支持提取 `HashJoinExec(Inner)` 和 `SortMergeJoinExec(Inner)`，且**正确传递 `SortMergeJoinExec::projection`**（保留列重排/裁剪映射）。非 Inner 的 `SortMergeJoinExec`（如 Left/Right/Full）继续作为 region boundary 保持不动。
2. **`reconstructor.rs` & `mod.rs`**：将 `use_sort_merge_join = !config.optimizer.prefer_hash_join && config.execution.target_partitions > 1 && config.optimizer.repartition_joins` 透传给 `PlanReconstructor`。
   - 当 `use_sort_merge_join = false` 时，重排后照常重建为 `HashJoinExec`；
   - 当 `use_sort_merge_join = true` 时，重排后重建为 `SortMergeJoinExec`（使用 `SortOptions::default()` 与原始 `null_equality`），不违背用户配置意图。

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

#### 怎么修复的
1. 将 `TaskInput.replicated` 标志从 `TaskStreamAccessor` 透传到 `TaskRunnerMessage::FetchStorageStream { replicated }`，直接进入 `StorageStreamManager::fetch_stream(..., replicated, ...)`。
2. 在 `StorageStreamManager` 内新增 `StorageBroadcastCache`：
   - 仅对 `replicated == true` 的广播流启用缓存（普通 Shuffle 流直接绕过）；
   - **真正取消隔离的 Singleflight（2026-12-16 Claude 复核加固）**：改用 `futures::future::Shared<BoxFuture<...>>` 包装 detached `tokio::spawn` 拉取任务，并用 `Weak::ptr_eq` / `Arc::ptr_eq` 校验 entry 身份：
     - 同一 Worker 上多个并发 Task 只会触发 **1 次 `LIST` + 1 次 `GET`**；
     - 即使首个 consumer 被取消（如推测执行/重试），detached 任务仍继续完成，兄弟 Task 直接复用同一结果（**不再丢弃 `JoinHandle` 导致重复拉取**）；
     - 淘汰或 `close_job` 后的陈旧任务完成/失败不会误删或误计新 entry；
   - **有界内存保护**：单条广播流超过 `64 MiB` 时负缓存 `Ok(None)`（后续同 Worker Task 直接流式直读，直至 `close_job` 清理）；Worker 全局总缓存上限 `256 MiB`（FIFO 淘汰旧条目）；
   - **精准生命周期清理**：挂接 `TaskRunnerMessage::CloseJob` 调用 `streams.close_job(job_id)`，在 Job 结束时立刻释放该 Job 占用的全部广播缓存。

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

#### 怎么修复的
1. 将 `find_partitioned_hash_join` 泛化为 `find_partitioned_join`，同时识别 `HashJoinExec(Partitioned)` 与 `SortMergeJoinExec`：
   - 对 Join 上方的 `AggregateExec(Partial)`，**严格要求 `required_input_ordering().iter().all(Option::is_none)`**（即仅允许 `InputOrderMode::Linear`，绝不误转依赖 SMJ 排序输出的 `Sorted` / `PartiallySorted` 流式有序聚合，这是双模型交叉验证直接捕获的严重正确性隐患！）；
   - 对 `SortMergeJoinExec` 的左右子分支，允许穿透纯排序节点 `SortExec`（**严格要求 `sort.fetch().is_none()`，绝不穿透或误删 Top-K 排序**）；
   - 在 `convert_to_broadcast_join` 中，若为 `SortMergeJoinExec` 且处于无下游消费者的终态 Stage（`consumers.is_empty()`）且存在非空 `output_ordering()`（例如 Spark SQL `SORT BY`），拒绝剥离排序；
   - 同时让 `find_skew_join_inputs` 复用该函数，使 `SortMergeJoinExec` 同步获得 AQE Skew Join 拆分能力（Skew 路径保留 `SortExec`，确保每个切片依然有序）。
2. 在 `rewrite_broadcast_join_plan` 中新增 `SortMergeJoinExec` 改写分支：
   - 通过 `strip_pure_sorts` 剥离 Join 下方左右两侧的纯 `SortExec`，直接消除双侧排序开销；
   - 重建为 `HashJoinExec`（完整保留 `on`、`filter`、`join_type`、`projection`、`null_equality`），并根据小表位置直接设为 `CollectLeft` 或调用 `swap_inputs(PartitionMode::CollectLeft)`。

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

---

### 9. PR 6（本地独立 PR 就绪）：Worker 级共享 `PreparedHashJoinBuild`（Step 4b）

- **本地独立 PR 分支 / Commit**：`pr/shared-prepared-hash-join-build`（`c3dbc62`, 基于 `upstream/main` `fa5bf37`；`dev` 上原 commit `a81cf13`）
- **改动文件与行数**：
  - `crates/sail-execution/src/task_runner/prepared_build.rs`：**`+754`**（新增 `PreparedHashBuildCache`、`collect_eligible_prepared_builds`、`attach_prepared_hash_builds` 及并发/Tracing 回归单测）
  - `crates/sail-execution/src/task_runner/preparation.rs`：**`+94 / -11`**（两阶段 `preparation_stream_async` + `PendingReads` Drop 守卫）
  - `crates/sail-execution/src/task_runner/actor/{mod,core,handler}.rs` + `task_runner/mod.rs`：**`+8`**
  - 合计：6 files, **`+853 / -11`**

#### 问题是什么 & Root Cause
即便有了 Worker 级 Broadcast Cache（消除了重复对象存储 I/O 与 Arrow 解码），同 Worker 上并发执行 `T` 个 probe 分区任务时，DataFusion 的 `HashJoinExec(CollectLeft)` 仍会在每个 Task 内**各自把相同的广播表重新构建 `T` 份完整的内存哈希表**，既浪费 `T` 倍 CPU，又占用 `T` 倍 `MemoryPool` 内存。

#### 怎么修复的
1. 复用 DataFusion 56 新增的 `HashJoinExec::prepare_build(...)` + `with_prepared_build(...)` API：
   - 在 `prepare_plan`（`rewrite_shuffle` 之前）识别符合条件的 `HashJoinExec`（`Inner`、`CollectLeft`、非 `null_aware`、1 分区 build 侧、纯 replicated stage input 且无不支持类型），生成 `PreparedBuildKey`；
   - 先执行 `trace_execution_plan`（因为 DataFusion 在挂载 `PreparedHashJoinBuild` 后禁止 `with_new_children` 替换 `left`），再在异步阶段通过 `PreparedHashBuildCache`（Singleflight `OnceCell` + 64 MiB 单条 / 256 MiB 总量 FIFO 上限 + `close_job` 精准清理）只构建一次哈希表并共享给同 Worker 全部兄弟 Task。
2. **2026-12-16 Claude 跨模型复核加固**：
   - 将 `PendingReads` 守卫直接放入 `PreparedTaskPlan`（在 `prepare_plan` 中构造），确保即使任务在 `spawn_blocking` 返回与 async `execute` 启动之间被 drop/取消，所有未执行的 `ShuffleReadExec` 也会通过 `Drop` 释放，彻底杜绝 shuffle read 泄漏；
   - 在 `attach_prepared_hash_builds` 挂载前二次校验 `is_prepared_build_eligible(join)`。

#### 怎么测试的
- `cargo test -p sail-execution prepared_build` + `task_runner::preparation`：**5/5 passed**
- `cargo clippy --no-deps -p sail-execution --tests -- -D warnings`：**0 warnings**
- 全量 99 条 TPC-DS SF100 端到端实测中真实触发共享构建 **83 次**，0 报错、99/99 行数一致。

---

### 10. PR 8（本地独立 PR 就绪）：超大 Partitioned Join 自动切 `SortMergeJoinExec`

- **本地独立 PR 分支 / Commit**：`pr/select-large-sort-merge-join`（`305c1b6`, 基于 `upstream/main` `fa5bf37`；`dev` 上 commit `af6e483`）
- **改动文件与行数**：
  - `crates/sail-physical-optimizer/src/sort_merge_join.rs`：**`+621`**（核心规则 ~115 行 + 9 项单元/全流水线回归测试 ~505 行）
  - `crates/sail-common/src/config/application.{rs,yaml}`：**`+11`**（新增 `optimizer.sort_merge_join_threshold_bytes`，默认 `0` 关闭）
  - `crates/sail-physical-optimizer/src/lib.rs`：**`+8`**
  - `crates/sail-session/src/session_factory/server.rs`：**`+4`**
  - 合计：5 files, **`+644 / -0`**

#### 问题是什么 & Root Cause
之前只能二选一：全局 `prefer_hash_join=true`（中小查询快 2×，但 1 TB 级大表 Join 极易 OOM）或全局 `prefer_hash_join=false`（全走 SMJ，安全但中小查询慢 2×）。缺少基于估算 build 侧字节数的按 Join 粒度自动切换机制。

#### 怎么修复的
1. 新增物理优化规则 `SelectLargeSortMergeJoin`（注册在 `JoinSelection` + `SelectSemiJoinBuildSide` 之后、`FilterPushdown` / `EnsureRequirements` 之前）：
   - 当 `optimizer.sort_merge_join_threshold_bytes > 0`、`target_partitions > 1` 且 `repartition_joins == true` 时，检查每个 `HashJoinExec(Partitioned)` 的左表（build 侧）统计字节数；
   - 若 `left_bytes >= threshold`，自动转换为可 spill 落盘的 `SortMergeJoinExec`（后续 `EnsureRequirements` 自动补齐 Hash 重分区与 `SortExec`），小表 `CollectLeft` 广播 Join 完全不受影响。
2. **2026-12-16 Claude 跨模型复核加固**：
   - `SortMergeJoinExec::try_new` 或 `with_projection` 若因特殊 `JoinFilter`/投影组合返回 `Err`，优雅回退保留原 `HashJoinExec`（打 `debug!` 日志），绝不导致查询规划失败；
   - 补齐 9 项回归测试：精确边界 `left_bytes == threshold`、`target_partitions <= 1`、`repartition_joins = false`、缺失统计 `Precision::Absent`、`null_aware`、`LeftMark`、8 种 JoinType + `JoinFilter`、以及完整 `get_physical_optimizers` 流水线验证 `RepartitionExec` + `SortExec` 插入且执行结果与 `HashJoinExec` 完全一致。

#### 怎么测试的
- `cargo test -p sail-physical-optimizer sort_merge_join` + `test_optimizer_rules` + `cargo test -p sail-common config`：**全部通过**；`clippy --no-deps --tests -- -D warnings` **0 warnings**。
- **1 TB TPC-H SF1000 端到端实测与瓶颈优化**（2026-12-16，独立 `systemd-run --user --scope -p MemoryMax=64G -p MemorySwapMax=0` + `FairSpillPool=32 GiB` + Storage Shuffle `lz4`）：
  - 全量验证（`sort_merge_join_threshold_bytes=2 GiB`）：**`q5` 468.9 s (`rows=5`) / `q8` 537.8 s (`rows=2`) / `q9` 537.2 s (`rows=175`)**，**3/3 全部通过，0 OOM、0 超时**（注：必须开启 `SAIL_RUNTIME__MEMORY_POOL__TYPE=fair` 有界内存池，`SortExec` 才会触发落盘）。
  - 结合 **Storage Shuffle 流式读写（`aafec1e`）+ Worker 级 AQE（`1ab2eff`）+ 调优阈值（`SMJ>=10 GiB`, `AQE Bcast<=64 MiB`）** 对 `q5` 做 `/usr/bin/time -v` 前后对比：
    - 峰值 RSS：从流式前的 ~38 GiB 降至 **23.67–24.07 GiB**（`Swaps: 0`，`Major page faults: 0`）；
    - 耗时：**485.1 s → 384.5 s（-20.8%，省 100.7 s）**；
    - 写盘量：**206.3 GiB → 114.0 GiB（-44.7%，省 92.3 GiB）**；读盘量：**361.6 GiB → 285.9 GiB（-20.9%）**；用户态 CPU **-36.6%**（避免对 3.4 GiB 的过滤后 `orders` 错切 SMJ 导致 60 亿行 `lineitem` 全量外排）。

---

### 11. PR 5（本地独立 PR 就绪）：Delta Lake `.files` 元数据检查表

- **本地独立 PR 分支 / Commit**：`pr/delta-files-rebase`（`acb1fa5`, 基于 `upstream/main` `fa5bf37`）
- **改动文件与行数**：`crates/sail-delta-lake/src/inspection/{files,mod}.rs`、`lake_source.rs`、`spec/inspection.rs`（4 files, `+921 / -7`）
- **验证与 Claude 复核**：已修复 `TableProvider` 非测试 build 未用导入与 `pub(crate)` 可见性收窄；`cargo clippy --no-deps -p sail-delta-lake --lib -- -D warnings` 与 `--tests` 双路 **0 warnings**，4/4 inspection 单测通过。

---

### 12. PR 9（本地独立 PR 就绪）：Storage Shuffle 流式读写（Multipart 写 + Arrow `StreamDecoder` 读）

- **本地独立 PR 分支 / Commit**：`pr/storage-shuffle-streaming-io`（`b6974cc`, 基于最新 `upstream/main` `62a53f7`；`dev` 上 commit `aafec1e`），完全独立于 #3323，1 file `+546 / -69`，直接呼应 `@linhr` 在 #3324 提到的标准 Arrow IPC + streaming read/write 路线图。
- **核心改动**（`crates/sail-execution/src/stream/storage/core.rs`）：
  - **写端**：输出纯标准 Arrow IPC 流；小文件（`< 5 MiB`）保持单次 `put()` 零额外 RPC 开销，大文件自动升级 `store.put_multipart()` 按 **5 MiB** 分块流式上传；`complete()` 失败与 `Drop` 时均自动取消在途 multipart upload 防止孤儿分片泄漏。
  - **读端**：改为 `GetResult::into_stream()` + `arrow::ipc::reader::StreamDecoder` + 零拷贝 `Buffer::from(chunk)` 增量解码，不再一次性把 128 MiB 对象全读入内存。
- **验证**：`cargo test -p sail-execution stream::storage` 全部通过（含 17 字节非对齐分块流式读、`CountingUpload` multipart 分片/`abort`/`Drop` 计数与截断流测试）；`cargo clippy --no-deps -p sail-execution --lib` 与 `--tests` 双路 `-D warnings` **0 warnings**；1 TB SF1000 `q5` 峰值 RSS 从 ~38 GiB 降至 **23.67 GiB（-37%）**。
- **附：1 TB SF1000 `q5` 分布式 Dynamic Filter 压测结论（2026-12-17）**：在 Blocking Storage Shuffle 下，下游 Stage 12（`orders ⋈ lineitem`）无法在阻塞边界前将动态过滤器推给上游 Stage 10（`lineitem` scan），`lineitem` 写盘量仍为 114.0 GiB 且因无效 bounds 同步超时（600s）。后续需补 DAG Blocking 拓扑检查跳过无效注册，并考虑从 `orders` 侧提前生成 Semi-Join Runtime Filter。

---

### 13. AQE Worker 级广播放大核算 + SMJ Skew Join 回归测试

- **Commit**：`1ab2eff`（已合入 `dev`）
- **核心改动**：在 `AdaptiveCoalesceOptions` 增加 `broadcast_workers`（取集群 Worker 上限），`convert_to_broadcast_join` 的广播放大系数从 `n` 升级为 `min(n, broadcast_workers)`（反映 4a Broadcast Cache + 4b 共享 `PreparedHashJoinBuild` 的真实每 Worker 一次读/建成本）；补充 `sort_merge_join_skew_join_splits_skewed_partition` 与 `adaptive_broadcast_join_uses_worker_amplification_factor` 回归测试。
- **验证**：`cargo test -p sail-execution driver::job_scheduler::adaptive` **17/17 passed**。

#### 风险与缓解
- **风险 1（剥离 `SortExec` 破坏有序聚合或下游排序依赖）**：双模型交叉验证明确指出了 `AggregateExec(Partial)` 的 `InputOrderMode::Sorted/PartiallySorted` 和终态 `SORT BY` 两个隐患。
  - **缓解**：已在代码中加上两道硬保护（`InputOrderMode::Linear` 检查 + 无下游终态 `output_ordering().is_some()` 拒绝转换）并补齐回归单测；有下游消费者时 `coalesce_stage` 已要求消费者只能是 `Shuffle` 或 `Broadcast`。
- **风险 2（SMJ Skew Join 路径尚缺独立单测）**：`find_skew_join_inputs` 复用 `find_partitioned_join` 后支持 SMJ 切片，但目前尚未添加专门的 SMJ Skew Join 单测。
  - **缓解**：后续拆上游 PR 前补齐 SMJ Skew Join 与非 Inner JoinType 转换单测。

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
```
