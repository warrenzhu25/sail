# Sail Spark Structured Streaming 架构评估与分阶段演进路线图

> **编写日期**：2026-12-22  
> **调研基准**：`lakehq/sail` `upstream/main`（`0fd02d9a`）流式子系统源码与 Open PR `#2846`，并经 **Claude Opus 5.5 (High) / Gemini 4 Neon (High) / GPT-6.3 Astra (High)** 三方模型独立交叉评审收敛而成。

---

## 1. Sail 当前流式子系统摸底（事实基线）

Sail **并非从零开始**，也**不是**传统的 Spark 纯微批循环，而是已经搭好了一套类似 Flink / RisingWave 的 **连续流 `FlowMarker` + Retraction（回撤/Changelog）** 骨架：

| 层级 | 已实现部分 | 空白 / `not_impl_err!` 部分 |
|---|---|---|
| **流式协议** | `FlowMarker`（`LatencyTracker` / `Watermark` / `Checkpoint{id}` / `EndOfData`）Protobuf 编解码；Flow Event Schema（`MARKER_FIELD_NAME`, `RETRACTED_FIELD_NAME`） | 仅定义了消息格式，**尚无** Checkpoint 协调器、Barrier 对齐协议、Watermark 推进协议 |
| **逻辑/物理算子** | 无状态算子：`Projection`, `StreamFilter`, `StreamLimit`, `Union`, `SubqueryAlias`, `StreamSourceWrapper`, `StreamSourceAdapter`, `StreamCollector` | `Join` / `AsOfJoin`、`Aggregate`、`Window`、`Repartition`、`Unnest` 均为 `not_impl_err!` |
| **在途冲突区** | **`#2846` (`@lonless9`)**：Delta Lake CDC 流式聚合（`crates/sail-physical-plan/src/streaming/{aggregate,accumulator,state}.rs` + `sail-delta-lake/src/streaming.rs`） | **严禁另写一套聚合状态抽象**，所有有状态聚合扩展须在 `#2846` 合入后或与其协同 |
| **Source / Sink** | Source：`rate`, `socket`, Python `kafka`；Sink：`console`, `noop`, `file` | 无 Iceberg Streaming Source/Sink、无原生 Rust Kafka Source/Sink、无事务性 Lakehouse Sink |
| **Spark Connect API** | `StreamingQueryManager`（`start`, `stop`, `status`, `awaitTermination`） | `foreachBatch` / `foreach`（显式 unsupported）、`Trigger(availableNow/once/processingTime)`、详细 Progress/Metrics |

---

## 2. 核心架构批判：连续流内核 vs Spark API 语义的 5 大阻抗失配

三方模型达成**高度一致的核心判断**：
> **保留 Sail 现有的 Continuous Data Plane（`FlowMarker` + Retraction），切忌推倒重写，也绝对不要一上来就陷入“重写半个 Flink”（分布式 Chandy-Lamport + RocksDB/SlateDB 状态后端）的一年期深坑！**  
> 正确的解法是在连续数据面之上补一层轻量的 **Epoch Control Plane**——把相邻两个 `Checkpoint { id }` 之间定义为一个逻辑 Epoch（`batchId = checkpoint_id`），以此低成本桥接 Spark Structured Streaming 的全部用户语义。

```text
           Spark Structured Streaming API
        Trigger / OutputMode / foreachBatch
                         │
                         ▼
              Epoch Control Plane
        Offsets · Progress · Commit · Recovery
                         │
                         ▼
              Continuous Data Plane
       FlowMarker · Retraction · Operators
                         │
                         ▼
              Transactional Lakehouse
```

在动工前，必须在 **Phase 0 RFC** 中明确契约的 **5 大阻抗失配**：

| 失配点 | 冲突本质 | 推荐契约与工程解法 |
|---|---|---|
| **1. `batchId` 与 `Trigger.AvailableNow` / `Once`** | 连续流没有天然微批边界 | 定义 `epoch = 相邻 Checkpoint{id} 区间`。`AvailableNow` 启动时固定 Source 的 offset/snapshot 上限（frontier），读完发最终 `Checkpoint` + `EndOfData` 退出——与现有 `EndOfData` 完美契合！ |
| **2. Retraction 流 vs Spark `OutputMode`** | 内部靠 `RETRACTED_FIELD_NAME` 表达 `-D/+U`，但 Spark 用户与 Iceberg/Parquet append sink 都不认识回撤标记（直接写入会静默污染数据！） | 建立 **`operator × outputMode × sink` 能力校验矩阵**与 **Retraction 适配层**：`append` 遇未定稿回撤在规划期直接报错；`update` 转 upsert；`complete` 在 epoch 末全量输出。Phase 1 聚焦 **insert-only** 流。 |
| **3. 湖仓 Sink 提交频率与 Exactly-Once** | 连续流无法逐行提交 Iceberg/Delta（会引发元数据与小文件爆炸）；且仅靠 Barrier 不能解决“表提交成功但 offset 未落盘前崩溃”的双写窗口 | **只在 Checkpoint 完成时提交**（`processingTime` 映射为 Checkpoint 间隔）。两阶段幂等提交：**Iceberg** 在 Snapshot Summary 记录 `(query_id, max_committed_epoch)`；**Delta** 复用原生 `txn` action（`appId`/`version`）。必须通过故障注入测试后才能宣称 Exactly-Once。 |
| **4. `Watermark` 语义与空闲分区卡死** | Spark 是全局 Watermark（滞后 1 个 batch）；连续 `FlowMarker::Watermark` 多输入取 `min`，单个空闲 Kafka 分区会彻底拖死全局 Watermark 导致状态 OOM | 明确声明“最终结果等价，不保证逐批输出与 Spark 一一相同”；设计 Watermark 第一天即纳入 **Idle-Source Timeout** 机制；明确文档声明 **不兼容 Spark Checkpoint 目录格式**。 |
| **5. `foreachBatch` 物化与反压** | 用户期望拿到有界 `DataFrame` + 稳定 `batch_id` 做任意 SQL / `MERGE INTO` / 多次 action | 在 Sink 侧按 Epoch 缓冲/Spill 物化为临时 Relation，回调 Python worker 中的用户函数；回调期间必须对上游施加反压或暂停注入下一个 Barrier。**不建议作为第一个 PR，待 Epoch 契约稳定后再做。** |

---

## 3. 分阶段演进路线图（严格避开 `#2846` 冲突区）

### Phase 0（第 1–2 周）：1 页纸 RFC + 维护者边界对齐
在写大量代码前，在 GitHub 发起精炼 RFC，与 `@linhr` / `@lonless9` 对齐 4 件事：
1. `FlowMarker` 的顺序、传播与 `EndOfData` 终止契约；
2. Epoch Control Plane（`batchId = checkpoint_id`）与 `outputMode` / Retraction 能力矩阵；
3. Stream-Static Join 的静态维表 Snapshot 固定与刷新契约；
4. 确认 `#2846` 的 `state.rs` 范围以及 `sail-delta-lake/src/streaming.rs` 是否已覆盖 Delta Sink，避免撞车。

---

### Phase 1（MVP，6–10 周）：无状态实时关联 + 可恢复湖仓增量 ETL
**核心目标**：**零重型状态后端、零分布式流式 Shuffle、与 `#2846` 零冲突**，直接吃下生产环境 **70%+** 的真实 Spark Streaming 场景（实时流关联维表、Bronze → Silver → Gold 增量入湖）。

按三方综合 ROI 排定 **3 个核心交付件**（可并行/串联交付）：

1. **🥇 Stream-Static Broadcast Hash Join（单人最快出彩、零冲突首选）**
   - **定位**：打通 `LogicalPlan::Join` 的 `not_impl_err!`，支持「流（Kafka / Rate / CDC / Iceberg 增量）⋈ 有界静态维表（Iceberg / Delta）」。
   - **首版边界**：仅支持 `Inner` 与流在左侧的 `Left Outer` 等值连接；Static 侧在查询启动时固定单一 Snapshot 构建一次哈希表（直接复用我们已有的 Broadcast Cache / `PreparedHashJoinBuild` 经验！）；严格透传 `FlowMarker` 顺序；首版显式拒绝未验证语义的 Retracting 输入。
   - **收益**：实时数仓最普遍的宽表补全场景，代码边界干净（`StreamingRewriter` + `StreamStaticJoinExec`），完全不碰 `#2846`。

2. **🥈 `Trigger.AvailableNow` + 轻量 Epoch Offset Log + 事务性 Iceberg Sink（Track 1 × Track 2 黄金交汇点）**
   - **定位**：直接复用 Track 1 的 **Iceberg 增量快照扫描（`start-snapshot-id`/`end-snapshot-id`）** 作为首个湖仓 Streaming Source。
   - **最小恢复协议**：无需算子状态后端，仅在对象存储持久化轻量 Epoch 记录（`query_id`, `epoch_id`, `source_offsets`, `pinned_dim_snapshots`, `sink_commit_id`, `status: Planned → Writing → Prepared → Committed`）。
   - **事务性 Sink**：首版只做 **1 个**事务型 Sink（优先 Iceberg，在 Snapshot Summary 写入 `sail.streaming.epoch_id` 实现幂等提交；Delta Sink 待确认 `#2846` 范围后再补）。
   - **验收红线**：必须通过完整 **故障注入测试**（写文件中崩溃、提交前崩溃、提交成功但进度未落盘前崩溃、双实例并发恢复 fencing、源 snapshot 过期报错）。

3. **🥉 基础观测与逃生通道：Progress/Metrics + `foreachBatch`**
   - 先补齐轻量基础 PR：`StreamingQueryProgress`（输入/输出行数、吞吐、Source Offsets、`EndOfData` 优雅排空）；
   - 待 Epoch 边界稳定后交付 **`foreachBatch`**（按 Epoch 物化后回调 Python），解锁用户自定义 `MERGE INTO` / JDBC / 多 Sink 写入的万能逃生通道。

---

### Phase 2（第 3–5 个月，待 `#2846` 合入后启动）：事件时间有状态计算 + 原生 Rust Kafka
- **Watermark 与事件时间算子**（按依赖严格排序）：
  1. `withWatermark` 生成器与传播（含 Idle-Source Timeout）
  2. Tumbling 窗口聚合（`append` 模式靠 Watermark 定稿淘汰）
  3. `dropDuplicatesWithinWatermark`
  4. Sliding 窗口聚合
- **状态快照与重启恢复（MVP 版）**：先复用 `#2846` 的状态抽象，在 Checkpoint Barrier 处将算子状态以 Arrow IPC 全量快照写到对象存储，暂不承诺在线扩缩容（固定并行度）。
- **原生 Rust Kafka Source**：**三方中有两方明确建议优先评估纯 Rust `rskafka` 而非 `rdkafka`**——原因：① Spark Kafka Source 本身手动分配分区、在自己的 Checkpoint 里管 Offset，不需要 Kafka Consumer Group 协议；② 免去把 C 库 `librdkafka` 打进 `maturin` Python wheel 的构建维护噩梦。待 Source Offset Contract 稳定后替换现有 Python Kafka Datasource。

---

### Phase 3（第 6 个月+，多季度/团队级工程）：分布式流式引擎完全体
- **分布式流式 Shuffle（`LogicalPlan::Repartition`）**：需长驻流水线 Channel、保序、Barrier 不越过数据、背压与 Worker 故障恢复——涉及 Sail 核心执行引擎，必须与 `@linhr` 共同设计。
- **云原生增量持久化状态后端**：优先调研 **SlateDB（基于对象存储的 LSM）** 或本地 LSM + 对象存储异步增量快照，契合 Sail 云原生无状态计算定位。
- **高阶算子**：Session Window、**Stream-Stream Interval Join**（毕业级项目，依赖双侧状态 + 多输入 Watermark + Outer Join Finalization + 完整恢复协议）、Kafka 事务 Sink、`transformWithState`。

---

## 4. 跨 Track 12 周总节奏建议（单名资深工程师视角）

| 周期 | Track 1（Iceberg / Data Lake） | Track 2（Structured Streaming） |
|---|---|---|
| **Week 1–2** | 消化存量 SQL PR；速胜 `#3310` + `#3162`；发 **PR-A（不可变 Manifest 缓存）** | 发 **Phase 0 Streaming RFC**；找 `@lonless9` 对齐 `#2563`/`#1360` 与 `#2846` 边界 |
| **Week 3–5** | 交付 **PR-B（REST `loadTable` 缓存 + Vended Credential TTL + Generation Fencing）** | 根据维护者反馈定稿 RFC；补齐 Progress / `EndOfData` 基础 PR |
| **Week 5–8** | 交付 **Iceberg 增量快照扫描（桥）** + 协调后的 `#2731` / `#2563` | 启动 **Stream-Static Broadcast Hash Join**（若 `#2563` 有协调等待则提前切入） |
| **Week 8–12** | 转入维护与按需迭代 | 交付 **Iceberg 增量 Source + `Trigger.AvailableNow` + 幂等 Iceberg Sink**（含故障注入测试），随后推进 `foreachBatch` |

> **一句话战略底线**：先用 Track 1 的高确定性 PR（缓存 + 兼容性 + 增量扫描）建立 Lakehouse 核心 ownership，再用 **Stream-Static Join + `AvailableNow` 增量湖仓闭环** 轻装切入 Structured Streaming，绝不在维护者共识未达成前空投数千行重型分布式状态基础设施。
