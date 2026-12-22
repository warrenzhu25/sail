# Sail 数据湖（Iceberg & Delta Lake）底层原理、源码全景与可发 PR 深度指南

> **写给读者的定位**：本文面向“做过一点 Iceberg/Delta 但对 Sail 内部实现还不熟”的读者，采用和 [sail_streaming_architecture_and_rfc_zh.md](./sail_streaming_architecture_and_rfc_zh.md) 一致的自洽写法，带你一次性搞懂：
> 1. **Iceberg 和 Delta Lake 的核心原理与差异**（三层不可变元数据树 vs 事务日志、CoW vs MoR、Hidden Partitioning、Vended Credentials、Deletion Vector）；
> 2. **Sail 源码里是怎么实现 Iceberg 和 Delta Lake 的**（真实 crate 结构、核心算子与关键词逐一拆解）；
> 3. **上游维护者的施工边界 + 最值得发的 6 个高价值 PR**（附源码痛点定位、三方模型揪出的隐藏陷阱、以及与 Structured Streaming 路线的联动关系）。
>
> 配套精简决策版路线图：[iceberg_datalake_roadmap.md](./iceberg_datalake_roadmap.md)

---

## 第一章：湖仓一体（Lakehouse）核心原理速成

传统数据湖（直接把一堆 Parquet 文件扔进 S3/GCS 目录）有三大硬伤：
1. **没有 ACID 事务**：写到一半崩溃会留下半截脏文件，并发读写会看到不一致的数据；
2. **列举文件极慢**：查询时要对对象存储发成千上万次 `LIST` 请求找文件；
3. **无法高效做行级 `UPDATE` / `DELETE` / `MERGE`**，也无法做安全的 Schema 变更与分区演进。

**Apache Iceberg** 和 **Delta Lake** 就是为了解决这三大问题而生的两种开放表格式（Open Table Format），但它们的元数据组织方式截然不同：

### 1.1 Apache Iceberg vs Delta Lake 核心架构对照

| 维度 | Apache Iceberg | Delta Lake |
|---|---|---|
| **元数据组织** | **三层不可变元数据树**：`Catalog 指针` → `vN.metadata.json`（表结构/快照历史）→ `Manifest List`（Avro，记录每个 Manifest 的分区范围）→ `Manifest File`（Avro，记录每个 Parquet 数据文件的路径、行数、列级 Min/Max/Null/NaN 统计）→ `Data/Delete Files` | **顺序事务日志（`_delta_log/`）**：`000000.json`, `000001.json`, ...（每条日志是一组 `Add` / `Remove` / `Metadata` / `Protocol` / `Txn` JSON Action），每隔 N 个版本合并成一份 **Checkpoint Parquet** 加速日志回放（Log Replay） |
| **并发提交与原子性** | 由 **Catalog**（REST / Glue / Hive / Nessie / Polaris）负责原子 CAS（Compare-And-Swap）切换当前 `metadata.json` 指针 | 依赖底层存储原子 `PutIfAbsent`（如 S3 `If-None-Match: *`）或 Catalog Coordinator 抢占下一个版本号 `00000N.json` |
| **分区机制** | **Hidden Partitioning（隐藏分区）**：表里只有 `event_time` 列，分区定义为变换函数 `days(event_time)` / `bucket(32, id)`，用户查 `WHERE event_time >= ...` 自动推导分区裁剪，支持分区演进 | 传统 Hive 风格目录分区，新一代主推 **Liquid Clustering**（基于 **Hilbert 空间填充曲线** 的多维聚类，免去手动选分区列） |
| **行级删除（MoR）** | **Position Delete File**（记录 `(file_path, row_pos)`）或 **Equality Delete File**（记录删除键值）；V3 引入 Puffin Deletion Vector | **Deletion Vector (DV)**：用压缩的 **Roaring Bitmap**（Z85 编码存盘）标记某 Parquet 文件中哪几行已逻辑删除 |
| **统计扩展** | **Puffin 文件**（存 Theta Sketch NDV 近似去重基数等高阶统计信息） | Version Checksum（`*.crc`）记录文件数、总字节数、直方图与 DV 指标 |
| **云上权限体系** | REST Catalog 原生支持 **Vended Credentials**（服务端通过 `X-Iceberg-Access-Delegation` 临时下发短期 STS/GCS 凭证给客户端直连对象存储） | Unity Catalog / OneLake 等由 Catalog 托管临时凭证 |

### 1.2 一图看懂 Copy-on-Write (CoW) vs Merge-on-Read (MoR)
做行级 `DELETE` / `UPDATE` / `MERGE` 时，湖仓引擎有两种策略：
- **Copy-on-Write（写时复制）**：哪怕一个 256 MB 的 Parquet 文件里只删了 1 行，也把整个文件读出来过滤掉那 1 行，重写一份全新的 256 MB Parquet 文件。**写慢、读快**。
- **Merge-on-Read（读时合并）**：不重写原 256 MB 文件，只写一个几 KB 的“删除补丁”（Iceberg 的 Position Delete File / Delta 的 Deletion Vector Roaring Bitmap）；查询读的时候再把补丁合并进去跳过被删行，后台再异步做 Compaction（文件合并）。**写极快、读略慢**。

---

## 第二章：Sail 源码里的 Iceberg 与 Delta Lake 全景拆解

Sail 在这两个格式上都是**纯 Rust 原生深度集成**（不是简单套壳），核心代码分布在 3 个主 crate：

### 2.1 Iceberg 在 Sail 中的完整链路（`sail-catalog-iceberg` + `sail-iceberg`）

```text
SQL 查询 / 写入
  │
  ▼
[1. Catalog 层: crates/sail-catalog-iceberg/src/provider.rs]
  • REST Catalog 客户端：loadTable / listTables / commitTable / /credentials 刷新
  • 支持 SigV4 签名 (sigv4_state.rs)、Vended Credentials (X-Iceberg-Access-Delegation)
  • 已有轻量 TableS3DefaultsCache（仅缓存 S3 endpoint 配置），但尚无 loadTable 响应缓存！
  │
  ▼
[2. 读取规划与扫描: crates/sail-iceberg/src/physical_plan/]
  • discovery_exec.rs / manifest_scan_exec.rs  ◀── 读取 Manifest List & Manifest Avro 文件，做分区/列 Min-Max 裁剪
  • file_tasks_exec.rs                         ◀── 把命中的 DataFile + 关联的 DeleteFile 打包成 FileScanTask
  • scan_by_data_files_exec.rs                 ◀── 调 DataFusion Parquet 扫描读取数据文件
  • delete_apply_exec.rs                       ◀── MoR 路径：合并 Position / Equality Delete File
  │
  ▼
[3. 写入与提交: crates/sail-iceberg/src/physical_plan/ & operations/]
  • writer_exec.rs (IcebergWriterExec)         ◀── 物理写算子（⚠️ 普通分区写 distribution_keys: None！）
  • operations/write/table_writer.rs           ◀── IcebergTableWriter（⚠️ writers: HashMap 无打开文件数上限！）
  • partition_transform_expr.rs                ◀── 计算 Iceberg Hidden Partition Transform（days/bucket/truncate）
  • commit/commit_exec.rs                      ◀── 汇总所有写入的 DataFile，生成新 Manifest + Snapshot，CAS 提交
```

**源码里的 3 个关键实情（直接决定了我们要做什么 PR）**：
1. **`crates/sail-catalog-iceberg/src/provider.rs`**：每次 SQL 引用表都会调一次 REST `loadTable`（现有 `table_cache` 只缓 `list_tables`），而且每次规划都重新下载并解码 Avro Manifest 文件；此外多层 Namespace URL 拼接默认用 `"\x1F"`（Unit Separator）。
2. **`crates/sail-iceberg/src/physical_plan/writer_exec.rs`（第 114 行）**：`IcebergWriterExec::new(...)`（普通 `INSERT` / `write.partitionBy`）把 `distribution_keys` 硬编码成了 **`None`**（只有 `new_merge` 才传了 `distribution_keys`）！导致普通分区写完全保不住 Hash 分布。
3. **`crates/sail-iceberg/src/operations/write/table_writer.rs`（第 52 行）**：`IcebergTableWriter` 内部用 `writers: HashMap<Vec<Option<Literal>>, PartitionWriter>` 保存所有见过的分区 Writer，**没有任何 `max_open_files` 上限或内存驱逐机制**！

### 2.2 Delta Lake 在 Sail 中的完整链路（`crates/sail-delta-lake`）

```text
crates/sail-delta-lake/src/
  ├── delta_log/          # _delta_log/*.json 列举 (listing.rs)、日志回放 (replay.rs)、分段加载 (segment.rs)
  ├── checkpoint/         # Delta Checkpoint Parquet 读写与遗留 INT96 兼容
  ├── deletion_vector/    # Roaring Bitmap 删除向量解析 (bitmap.rs)、Z85 编解码 (z85.rs)、存储读写
  ├── clustering/         # Liquid Clustering 的 Hilbert 曲线排序 (hilbert.rs)
  ├── logical/            # UPDATE / DELETE / MERGE / 元数据聚合逻辑计划
  ├── physical_plan/      # discovery_exec / log_replay_exec / dv_writer_exec / commit_exec
  ├── change_data_feed.rs # CDF (_change_data_feed) 变更流读取
  └── inspection/         # DESCRIBE DETAIL / HISTORY / .files 元数据表
```

### 2.3 上游核心维护者施工区（避坑地图）
核心维护者 `@lonless9` 在 Delta Lake 和 Iceberg 上火力非常猛，以下在途 PR **切忌撞车**：
- **`#3188`**：Lakehouse 两层动态裁剪（Delta/Iceberg）+ 流式 Iceberg MoR 读取
- **`#2674`**：本地模式 Delta / Iceberg DPP（动态分区裁剪）
- **`#2553`**：Iceberg Range Partitioning
- **`#1360`**：Delta Lake 分区并发写编排与 Adaptive Demux
- **`#3289`**：已修复 `#2735`（412 重试误删自身 snapshot）
- **`#2846`**：Delta Lake CDC 流式聚合

---

## 第三章：最值得发的 6 个 PR 深度拆解（三方模型交叉验证版）

按 **「上手门槛 × 上游合入概率 × 性能/业务价值」** 排序，每个 PR 都标清了要改哪、为什么值、以及最容易踩的坑：

### PR 1（P0 速胜热身）：多层嵌套 Namespace 修复（`#3310`）+ AWS Glue REST 定界（`#3162`）
- **为什么最适合先做**：改动小、风险低、极易合入，能帮你在 1 周内迅速摸熟 Sail 的 Catalog / Namespace 解析代码，同时为后面的 `loadTable` 缓存理清 Cache Key 设计。
- **`#3310` 复现与根因**：
  ```sql
  CREATE NAMESPACE sail.a;
  CREATE NAMESPACE sail.a.b;
  USE sail.a.b;
  CREATE TABLE t (v INT) USING parquet;
  SELECT * FROM sail.a.b.t; -- 报错 'table reference'！
  ```
  需要排查两处：① SQL 解析层对 `catalog.ns1.ns2.table` 与 `table.struct_col.field` 的消歧；② Iceberg REST 协议中多层 Namespace 路径的 `%1F` 编码与反解码，确保 Memory Catalog 与 Iceberg REST Catalog 行为一致。
- **`#3162`（AWS Glue Iceberg REST）**：Glue REST 端点在 `rest.signing-name=glue`（SigV4）、`prefix`/`warehouse` 约定及响应可选字段上有非标细节。先限时复现定界：若是局部解析/签名适配就录好真实 JSON payload 回归单测发 PR；若范围过大则独立拆单。

---

### PR 2（P0 主力 A）：Iceberg 不可变元数据文件缓存（`#1017`）
- **为什么三方模型一致排第一主力**：
  - 交互式 SQL / BI 场景下，执行时间压到秒级后，**规划期反复从 S3 下载 + 解码 Avro Manifest List / Manifest File** 成为头号延迟来源；
  - Iceberg 规范保证 `metadata.json`、Manifest List、Manifest File 和 Puffin 文件**一旦写出永不修改（Immutable）**——按 `(store_id, path)` 做 Key 即可，**零缓存失效一致性风险**，上游维护者最容易放心合入！
- **设计要点**：
  - **缓存解码后的结构体，别只缓存原始字节**（否则每次查询还要重跑 Avro 反序列化 CPU）；
  - **按字节权重（weighted LRU）封顶内存**（如默认 `256 MiB`，可配置），大表单个 Manifest 可达数十 MB，绝不能按条目数限制；
  - **并发 Miss 做 Singleflight 合并**（类似你刚在 PR `#3375` 做的 Broadcast Cache！）；
  - **分布式注意**：Manifest 在 Driver 侧规划解析，缓存放 Driver 侧，别让每个 Worker 各缓存一份浪费内存。

---

### PR 3（P0 主力 B）：Iceberg REST `loadTable` 缓存（`#2629`）— `@linhr` 已亲自点赞
- **痛点**：`table_cache` 目前只缓存 `list_tables` 列表，每条 SQL 每次引用表都发一次完整 REST `loadTable` 网络请求。维护者 `@linhr` 已在 `#2629` 明确背书此需求。
- **必须堵死的 5 个致命陷阱**（三方模型一致预警）：
  1. **Vended Credentials 提前过期（最隐蔽！）**：`loadTable` 返回的临时 STS/GCS 凭证有有效期，缓存条目过期时间必须裁剪为 **`min(ttl, credential_expiry - safety_margin)`**，否则随机报 `403`。
  2. **并发回填污染（Stale Backfill Race）**：Reader A 查 `loadTable(S1)` 在途 → Writer B 提交 `S2` 并调用 `invalidate()` → Reader A 返回后把旧 `S1` 写回缓存！必须用 **generation / epoch fencing** 拦截旧请求回填。
  3. **Commit 冲突重试必须绕过缓存**：冲突重试若读到缓存里的旧 metadata，会拿旧 snapshot ID 构造请求导致无限 `409` 死循环；提交成功后可将响应里的新 metadata 原子写回缓存。
  4. **Read-Your-Own-Writes & `REFRESH TABLE`**：本进程执行写/DDL 后立即失效缓存，`REFRESH TABLE` 强制清缓存；参数命名对齐 Iceberg Java `CachingCatalog`。
  5. **多租户安全隔离**：Key 必须包含 `(catalog_endpoint, warehouse, auth_principal, full_namespace, table)`；`404` 绝不做长负缓存。
- **验收基准**：TPC-H 测不出规划期缓存收益，需用 Docker 起一个真实 REST Catalog（Polaris 或 Lakekeeper）跑「N 条高频小查询」，汇报冷/热规划 P50/P99 延迟与 REST RPC 次数对比。

---

### PR 4（P0/P1 黄金桥梁）：Iceberg 增量快照扫描（`start-snapshot-id` / `end-snapshot-id`）
- **为什么强烈推荐**：这是三方模型一致帮我们补出来的“一鱼两吃”神级项目：
  - **在 Data Lake 侧**：它是生产级批处理增量 ETL（dbt / Airflow / Spark）的刚需读能力；
  - **在 Streaming 侧**：它直接就是 **Structured Streaming Phase 1（PR 3：`Iceberg Incremental Source` + `Trigger.AvailableNow`）的执行底座**！
- **首版边界（保持干净、零坑）**：
  - 严格沿 **Snapshot 父子祖先链（ancestry）** 遍历 `(start_snapshot_exclusive, end_snapshot_inclusive]`，绝不按 Snapshot ID 数值比大小；
  - 首版仅支持 **append-only** 增量快照；遇到 `overwrite` / `delete` / 历史 snapshot 已过期 / 非祖先关系直接显式报错，绝不静默跳过数据。

---

### PR 5（P1 性能大招，动工前必先找 `@lonless9` 对齐）：Iceberg 分区写入扇出治理（`#2563`）+ `partitionBy` 向量化 Demux（`#2731`）
- **痛点直击源码**：
  - **`#2563`**：`writer_exec.rs:114` 普通写设了 `distribution_keys: None` → 每个 Task 收到全部分区的数据 → 写出 **`tasks × partitions` 个小文件**；同时 `table_writer.rs:52` 的 `writers: HashMap` 无上限打开 Parquet Writer → 高基数分区直接 OOM。
  - **`#2731`**：底层 Hive-style `partitionBy` demux 单任务串行 + 每行把分区值格式化成 `String` + 分配 `Vec<String>` 当 HashMap Key，1000 个分区值下比普通写慢 **45 倍**！
- **核心设计要点**：
  1. **必须先在 Issue 里找 `@lonless9` 划清边界**（避免和他的 `#1360` Delta Adaptive Demux、`#2553` Iceberg Range Partitioning 撞车）。
  2. **按 Transform 结果 Hash，而非原始列 Hash**：`PARTITIONED BY (days(event_time), bucket(32, user_id))` 必须对 `IcebergPartitionTransformExpr` 算出的分区元组做 Hash 分发，否则同一逻辑分区依然散落所有 Task。
  3. **尊重 `write.distribution-mode` + 单 Task 有界 Writer**：Hash 分布解决不了单 Task 内有上万个不同分区的问题；给 `IcebergTableWriter` 增加活跃 Writer 上限（`max_open_files` / 内存预算）+ 按 `write.target-file-size-bytes` 滚动切文件，超限时转为 **Task 内局部排序（Clustered Writer，同一时刻只开 1 个 Parquet Writer）**。
  4. **`#2731` 向量化提速**：用 Arrow `RowConverter` / 字典编码批量算分区 ID + `take` 切分批次，每个 distinct partition 只格式化 1 次路径字符串。
- **对抗性测试必须覆盖**：低基数均匀、高基数随机（验峰值 RSS 与活跃 Writer 数）、99% 单热分区倾斜、NULL/隐藏变换、Task 失败重试无脏提交。

---

### PR 6（P2 后置/按需）：Delta Lake 专项（`#1472`、`#2671`）
- **`#1472`（Delta 非分区 `UPDATE`/`DELETE` 两阶段文件裁剪）**：
  - 现状：非分区谓词的 `UPDATE`/`DELETE` 可能把 0 行命中的候选文件整批重写。
  - 为什么放 P2：① 处于 `@lonless9` 高频施工区；② 表开启 **Deletion Vector** 后本身只写小位图不重写全文件，收益会收窄；③ 两遍扫描在高命中率下反而变慢，需锁定同一 Snapshot、排除已删 DV 行、保留完整冲突 read set。
- **`#2671`（Iceberg/Delta 扫描保留 Bitmap `RowSelection`）**：
  - 现状：碎片化删除（隔行删）把位图展开成 `select/skip` 游程触达 4096-run 上限，退化为全量解码后再做 batch filter。
  - 为什么放 P2：受上游 `parquet` / `DataFusion` crate 版本阻塞且撞 `#3188`；若做过渡方案，可在超 4096 runs 时按 Page/RowGroup 粒度合并成超集区间解码后再用 bitmap 批内过滤，先拿回一半以上收益。

---

## 第四章：给你的零痛感上手路线（如何和 Streaming 无缝衔接）

如果你对 Streaming 更感兴趣、对 Iceberg/Delta 想边做边熟，最舒服的切入路径其实是**把两者串成一条线**：

1. **先用 1 个极小 PR 热身摸熟 Iceberg Catalog 代码**：修 **`#3310`**（多层嵌套 Namespace，顺带熟悉 `sail-catalog-iceberg`）。
2. **顺手拿下高确定性 PR-A（不可变 Manifest 缓存）**：逻辑纯粹（就像你刚做过的 Broadcast Cache），快速攒下 Lakehouse 领域合并记录。
3. **打通两轨的黄金桥梁——Iceberg 增量快照扫描**：搞懂 Iceberg Snapshot 祖先链和 Manifest 扫描后，你对 Iceberg 的核心就完全通透了。
4. **带着这座桥，直接杀入你最感兴趣的 Structured Streaming Phase 1**：
   - 发英文 RFC（[rfc_structured_streaming_phase1.md](./rfc_structured_streaming_phase1.md)）对齐 `@linhr` / `@lonless9`；
   - 落地 **Stream-Static Broadcast Hash Join** + **`Trigger.AvailableNow` + Iceberg 增量 Source & 幂等 Sink**！

这样既不用啃 Delta Lake 最复杂且容易撞车的施工区，又能用最小学习成本把 **Iceberg 核心机制 + Structured Streaming** 全部打通。
