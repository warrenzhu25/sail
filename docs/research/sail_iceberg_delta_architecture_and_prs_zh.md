# Sail 数据湖（Iceberg & Delta Lake）大白话原理课 + 7 个候选 PR 源码实查与可行性决策手册

> **写给读者的定位**：这是一篇**零门槛大白话 + 源码实查体检**的决策手册。假设你熟悉 Spark SQL / 分布式执行引擎，但对 Iceberg 和 Delta Lake 的内部机制还不算特别熟——本文会先把所有关键概念用“仓库台账”的通俗比喻讲透，再结合我们**刚刚在 `lakehq/sail` 源码里实查到的真实代码位置**，逐一拆解 7 个候选 PR：**到底为什么出问题、大概怎么修、现在能不能做（红绿灯可行性结论）、有哪些坑**，帮你 10 分钟内做出最明智的投入决策。

---

## 第零章：零基础大白话入门——Iceberg 和 Delta Lake 到底在干嘛？

如果你只用过传统的 Hive / Parquet 目录（把一堆 `.parquet` 文件直接扔进 S3 文件夹），你一定见过它的三大痛点：
1. **写一半挂了留垃圾**：作业写到第 50 个文件崩了，下游查表会读到一半旧数据、一半脏数据（没有数据库事务 ACID）。
2. **找文件慢如蜗牛**：查一张大表前，引擎得对 S3 疯狂发成千上万次 `LIST` 请求把所有文件名列出来。
3. **改一行要重写整张表**：想 `DELETE` 删掉某 1 个用户的数据，基本只能把整个分区重算覆盖。

**Apache Iceberg** 和 **Delta Lake** 就是给对象存储上的 Parquet 文件加上一套**“事务账本 + 高速索引”**的两大主流方案。它们解决的问题一样，但**记账方式完全不同**：

### 0.1 用“大型仓库记账”秒懂两者区别

#### Apache Iceberg：**三层不可变目录树（像图书馆的层层索引卡）**
Iceberg 从来不靠 `LIST` S3 目录找文件，而是维护一棵**只新增、永不修改旧文件**的三层树：
```text
[Catalog 指针]（存在 REST 服务 / AWS Glue / Hive 里，只记一句话：“当前最新台账是 v42.metadata.json”）
      │
      ▼
[1. v42.metadata.json]（表结构 Schema、分区规则、以及历史上所有版本 Snapshot 列表）
      │  指向当前 Snapshot S42
      ▼
[2. Manifest List (.avro)]（总目录：列出这个快照包含哪几个“分册 Manifest”，以及每个分册里日期/ID 的最小最大值）
      │  裁剪掉 95% 不相干的分册！
      ▼
[3. Manifest File (.avro)]（分册明细：列出每个 Parquet 文件的路径、行数、每一列的 Min/Max/Null/NaN 统计）
      │  裁剪掉 99% 不相干的数据文件！
      ▼
[4. Parquet 数据文件 + Delete 删除补丁文件]
```
- **核心亮点（记住这 4 个词，后面看 PR 全靠它们）**：
  1. **不可变（Immutable）**：除了最顶层 Catalog 里那个“当前指向 `v42`”的指针会变，底下的 `metadata.json`、`Manifest List`、`Manifest File`、**Puffin**（存列去重基数 NDV 的高阶统计文件）**一旦写盘就永远不会被修改**！——这就是为什么给它们加缓存几乎零风险。
  2. **Hidden Partitioning（隐藏分区 & Transform）**：传统 Hive 表你得手工多建一列 `dt='2026-12-22'` 当分区列；Iceberg 允许表里只有原始时间戳列 `event_time`，然后在建表时声明分区变换规则 `PARTITIONED BY (days(event_time), bucket(32, user_id))`。查询时用户只写 `WHERE event_time >= '2026-12-01'`，引擎自动套用 `days()` 算分区裁剪！
  3. **Snapshot Ancestry（快照血缘链）**：每次提交产生一个新的 Snapshot（类似 Git Commit），每个 Snapshot 里都有 `parent-snapshot-id` 指向前一个版本。找增量数据必须顺着父子指针爬链，**绝不能按 Snapshot ID 数字大小排序**（ID 可能是随机生成的）。
  4. **REST Catalog & Vended Credentials（临时通行证）**：现代云上 Iceberg 流行用 **REST Catalog**（一个标准 HTTP 服务，如 Polaris / Lakekeeper / OneLake / AWS Glue Iceberg REST）。客户端调 `GET /tables/{table}`（即 **`loadTable`**）拿表元数据；为了不让客户端硬编码 S3 密钥，服务端往往会在 `loadTable` 响应里通过 `X-Iceberg-Access-Delegation` 顺带塞一张**限时 15–60 分钟的临时 S3/GCS 凭证（Vended Credentials）**。而像 AWS Glue 这类服务还要求 HTTP 请求带 **SigV4** 签名，多层目录名（**Namespace**，如 `a.b`）在 URL 里要按规范用特殊分隔符 `%1F` 拼起来。

#### Delta Lake：**顺序流水账本（像银行存折 + 月结单）**
Delta Lake 不靠外部树，而是在表目录下建一个 `_delta_log/` 文件夹：
```text
table_root/_delta_log/
  ├── 00000000000000000000.json   # 流水账 0：Add file_1, Add file_2
  ├── 00000000000000000001.json   # 流水账 1：Remove file_1, Add file_3, Txn(appId, version)
  ...
  ├── 00000000000000000010.checkpoint.parquet  # 月结单：把 0~10 号流水账合并成一份当前存活文件清单
  └── 00000000000000000011.json   # 后续增量流水账
```
- 查表时先读最新的 `checkpoint.parquet`，再把后面的几个 `.json` 增量回放一遍（**Log Replay**），就知道当前表里有哪些活文件了。

### 0.2 必懂概念：Copy-on-Write (CoW) vs Merge-on-Read (MoR) & 删除向量
假设一个 256 MB 的 Parquet 文件里有 100 万行，你执行 `DELETE FROM t WHERE id = 42` 只删了 1 行：
- **Copy-on-Write（写时复制）**：把整个 256 MB 文件读出来，踢掉那 1 行，再重写一个新的 256 MB Parquet 文件。**写放大巨大，但读起来最快**。
- **Merge-on-Read（读时合并）**：原文件动都不动，只写一个几 KB 的“黑名单补丁”：
  - **Iceberg** 叫 **Position Delete File**（记着“文件 A 的第 8821 行删了”）；
  - **Delta Lake** 叫 **Deletion Vector（DV，删除向量）**，底层是一个超省内存的压缩位图 **Roaring Bitmap**（用 Z85 编码存盘，每行只占不到 1 bit）。
  - 下次查表读 Parquet 时，引擎把黑名单传给 Parquet 解码器（DataFusion 里叫 **`RowSelection`**），让解码器直接跳过被删掉的行！

---

## 第一章：7 个候选 PR 源码实查体检总表（红绿灯可行性结论）

我们逐个去 `lakehq/sail` 源码里核实了现状（含 `Cargo.toml` 依赖版本与 `@lonless9` 在途 PR 冲突面），结论一目了然：

| 候选 PR | 红绿灯 | 源码实查结论 | 预估工作量 | 上游合入把握 |
|---|:---:|---|---:|:---:|
| **PR 1：`#3310` 多层 Namespace + `#3162` Glue REST** | 🟢 **立刻可做** | **已抓到现行！** `schema.rs:14-33` 写死只匹配 1/2/3 段表名，4 段 `sail.a.b.t` 直接报错 | 3–5 天 | 极高 |
| **PR 2：`#1017` Iceberg 不可变元数据文件缓存** | 🟢 **立刻可做** | Delta 已有 `snapshot/cache.rs`，Iceberg 尚无；`moka` 已在依赖里，零过期风险 | 1–1.5 周 | 极高 |
| **PR 3：`#2629` Iceberg REST `loadTable` 缓存** | 🟢 **立刻可做** | **已抓到现行！** `cache.rs:33` 已有 `moka` 但只缓了 `list_tables`，`@linhr` 已亲自点赞 | 1.5–2 周 | 极高 |
| **PR 4：Iceberg 增量快照扫描（连 Streaming 的桥）** | 🟢 **立刻可做** | `options.rs` 已有 `snapshot-id` 时间旅行解析，扩展 `(start, end]` 增量读边界极干净 | 1.5–2 周 | 高 |
| **PR 5：`#2563` 分区写扇出 + `#2731` `partitionBy` 慢** | 🟡 **先聊再干** | **已抓到现行！** `writer_exec.rs:114` 普通写设了 `distribution_keys: None`；但需先和 `@lonless9` 对齐 `#1360`/`#2553` | 2–3 周 | 高（对齐后） |
| **PR 6：`#1472` Delta 非分区 `UPDATE`/`DELETE` 两遍裁剪** | 🔴 **建议暂缓** | `@lonless9` 在 `#2846` 正改 `op_delete.rs`；且 Delta 开 Deletion Vector 后收益变薄 | 2 周 | 中 |
| **PR 7：`#2671` 扫描保留 Bitmap `RowSelection`** | 🔴 **建议暂缓** | **实查被上游卡住！** `Cargo.toml` 为 DataFusion `56.0.0`，且直接撞车 `@lonless9` 的 `#3188` | 依赖上游 | 低 |

---

## 第二章：逐个 PR 的大白话深度拆解（故事 + 源码现场 + 怎么修 + 坑在哪）

---

### PR 1（🟢 热身速胜）：多层嵌套 Namespace 报错（`#3310`）+ AWS Glue REST 定界（`#3162`）

#### 1. 大白话背景：发生了什么尴尬事？
在企业级数仓里，大家习惯按“公司.部门.业务线.表名”建多层目录（Namespace），比如 `sail.finance.risk.orders`（4 段名字）。Iceberg REST Catalog 原生支持任意层级的嵌套 Namespace。
结果用户在 Sail 里写了最简单的 5 行 SQL：
```sql
CREATE NAMESPACE sail.a;
CREATE NAMESPACE sail.a.b;
USE sail.a.b;
CREATE TABLE t (v INT) USING parquet;
SELECT * FROM sail.a.b.t;  -- 直接炸了：Invalid table reference: ["sail", "a", "b", "t"]！
```
建表明明成功了，一用全路径查表就报错！

#### 2. 源码实查现场（抓到现行！）
打开 `crates/sail-plan/src/resolver/schema.rs` 第 14–33 行，一眼破案：
```rust
match names {
    [a]       => Ok(TableReference::Bare { table: a }),
    [a, b]    => Ok(TableReference::Partial { schema: a, table: b }),
    [a, b, c] => Ok(TableReference::Full { catalog: a, schema: b, table: c }),
    _         => Err(PlanError::invalid(format!("table reference: {names:?}"))), // ◀── 超过 3 段直接报错！
}
```
因为底层 DataFusion 的 `TableReference` 结构体天生只有 3 个格子（`catalog`, `schema`, `table`），Sail 偷懒只匹配了 1/2/3 段，遇到 4 段以上的 `sail.a.b.t` 直接拒之门外！

#### 3. 大概怎么修？可行性如何？
- **可行性**：**🟢 100% 可行，最稳的入门 PR**。
- **大致改法**：
  1. 排查所有调用 `resolve_table_reference` 的地方，在走 `CatalogManager` 查表时直接保留完整的多段 `spec::ObjectName`（或把 `a.b` 规范打包进多级 `Namespace`），同时小心区分 `catalog.ns1.ns2.table` 与 `table.struct_col.field`；
  2. 核查 `crates/sail-catalog-iceberg/src/provider.rs` 对多层 Namespace 在 URL 中的 `%1F` 编码/解码是否完全闭环；
  3. 补齐 Memory Catalog 和 Iceberg REST Catalog 的多层 Namespace 回归测试。
- **顺带看 `#3162`（AWS Glue Iceberg REST）**：Glue 的 Iceberg REST 端点在 `SigV4` 签名（`rest.signing-name=glue`）、`warehouse`/`prefix` 路径和 JSON 可选字段上有非标写法。建议先花 1 天复现定界：如果是局部小修就顺手拿下；如果牵扯一整套云适配就单独拆单。

---

### PR 2（🟢 主力首选 A）：Iceberg 不可变元数据文件缓存（`#1017`）

#### 1. 大白话背景：为什么 SQL 算得飞快，用户还是觉得慢？
我们前一阵把 1 TB TPC-H / TPC-DS 的执行引擎优化到了物理磁盘极限。但在真实的 BI 看板或交互式分析里，很多查询真正算数据只要 **0.1 秒**，但用户等了 **1.5 秒**——多出来的 **1.4 秒全花在“查表前找文件”上！**
每来一条 SQL，Iceberg 都要：
1. 去 S3 下载 `v42.metadata.json` 并解析 JSON；
2. 去 S3 下载 `Manifest List (.avro)` 并反序列化 Avro；
3. 去 S3 下载几十个 `Manifest File (.avro)` 并逐个反序列化 Avro。
下一秒钟，同一个用户再查同一张表，Sail 又把刚才那几十个**一字未改的文件**重新从 S3 下载、解压、反序列化一遍！

#### 2. 源码实查现场
- 我们在源码里发现：**Delta Lake 早就已经自己写了快照缓存**（`crates/sail-delta-lake/src/snapshot/cache.rs`）！
- 而 `crates/sail-iceberg/` 下解析 `ManifestList::parse_with_version`（`spec/manifest_list.rs`）与 Manifest 读取目前**没有任何缓存层**；而且 `moka`（Rust 业界最好的并发 LRU 缓存库）**已经在 Sail 的 `Cargo.toml` 依赖里了**！

#### 3. 大概怎么修？为什么它是“零风险王牌 PR”？
- **可行性**：**🟢 100% 可行，零缓存失效风险**（类似你刚做过且 CI 全绿的 PR `#3375` Broadcast Cache！）。
- **核心思路**：
  1. 因为 Iceberg 的 `metadata.json`、`Manifest List`、`Manifest File`、`Puffin` 文件**天生不可变**，只要按 `(store_id, file_path)` 当 Key 缓存，**永远不会读到过期的脏文件**！
  2. **存“解码后的 Rust 结构体”而不是原始字节**：这样连 Avro/JSON 反序列化的 CPU 也一并省掉。
  3. **按字节大小加权（Weighted LRU）设内存上限**（如默认 `256 MiB`，可配置），绝不能按条目数限制（大表单个 Manifest 解码后可能有几十 MB，按条数会 OOM）。
  4. **并发请求做 Singleflight 合并**：10 个并发查询同时第一次访问同一份 Manifest，只发 1 次 S3 `GET`，其余 9 个等结果复用。
  5. **放 Driver 侧**：分布式模式下 Manifest 规划发生在 Driver，别在每个 Worker 上重复缓存。

---

### PR 3（🟢 主力首选 B）：Iceberg REST `loadTable` 缓存（`#2629`）— 维护者 `@linhr` 已背书

#### 1. 大白话背景：跟 PR 2 有什么区别？
打个比方：
- **PR 2** 缓存的是“书架上的书（不可变的 Manifest 文件）”；
- **PR 3** 缓存的是“前台图书管理员告诉你最新一版是第 42 卷（REST `loadTable` HTTP 请求）”。
现在 Sail 哪怕配了 `table_cache_ttl_secs = 900`，跑两轮 TPC-H（44 条语句）依然对 REST Catalog 发了 **44 次完整 `loadTable` 远程网络请求**！社区用户报了 `#2629`，维护者 `@linhr` 亲自回复认可说“单表 `loadTable` 缓存确实很有必要”。

#### 2. 源码实查现场（抓到现行！）
打开 `crates/sail-catalog/src/provider/cache.rs` 第 33 行：
```rust
pub struct CatalogCacheBundle {
    pub database_cache: Option<Cache<Option<Namespace>, Vec<DatabaseStatus>>>,
    pub table_cache: Option<Cache<Namespace, Vec<TableStatus>>>, // ◀── 只缓存了 list_tables（整库列表）！
    pub view_cache: Option<Cache<Namespace, Vec<TableStatus>>>,
}
```
怪不得配了 `table_cache` 没用——它只缓存了 `SHOW TABLES`（`list_tables`），而每条 SQL 真正查表调的是单表 `get_table` / `resolve_lakehouse_table`，完全绕过了缓存！

#### 3. 大概怎么修？为什么必须和 PR 2 拆开（5 个隐藏大坑）？
- **可行性**：**🟢 100% 可行**，复用现有 `moka::future::Cache`，但因为 `loadTable` 指向的是**会变化的最新指针**，三方模型一致提醒必须堵死以下 **5 个坑**：
  1. **临时通行证（Vended Credentials）提前过期坑**：`loadTable` 响应里常带有效期仅 15 分钟的临时 S3 凭证。如果你把缓存 TTL 设成 30 分钟，后 15 分钟拿着过期凭证去读 S3 会随机报 `403`！**解法**：缓存过期时间必须取 `min(用户 TTL, 凭证剩余有效期 - 安全余量)`。
  2. **并发回填污染（经典并发坑）**：
     - 线程 A 发起 `loadTable`，拿到旧版本 `S1` 正在路上；
     - 线程 B 写入提交了新版本 `S2`，并调用 `cache.invalidate()` 清空缓存；
     - 线程 A 姗姗来迟，把旧版本 `S1` 写回了缓存——之后所有人全都读到旧数据！
     - **解法**：给每个表维护一个单调递增的 `generation` 版本号，写入缓存前核对 `generation` 没变才允许回填。
  3. **写提交冲突重试必须绕过缓存**：写入提交撞冲突（`409`/`412`）重试时，必须直连 REST Catalog 拿最新元数据，绝不能读缓存里的旧版本，否则无限死循环；提交成功后把响应里的新元数据直接写回缓存（Read-Your-Own-Writes）。
  4. **多租户安全隔离**：Cache Key 必须包含 `(catalog_endpoint, warehouse, 认证身份, 完整 namespace, table)`，不能让 A 用户读到 B 用户的表元数据；`404 Not Found` 绝不长缓存（防建表后立刻查不到）。
  5. **显式刷新**：`REFRESH TABLE` 必须立刻清空对应缓存。

---

### PR 4（🟢 黄金桥梁，直连 Streaming）：Iceberg 增量快照扫描（`start-snapshot-id` / `end-snapshot-id`）

#### 1. 大白话背景：为什么三方模型一致强推这个？
在实际数仓里，每天晚上（或每 5 分钟）上游往 Iceberg 表追加 1000 万行新数据。下游做 ETL 加工时，**不可能每次把历史 100 亿行全重算一遍**——而是只想读“从上次处理的快照 `S10` 到最新快照 `S15` 之间**新增的那部分数据**”：
```python
spark.read.format("iceberg") \
    .option("start-snapshot-id", "10") \
    .option("end-snapshot-id", "15") \
    .load("my_table")
```
**最妙的是**：你不是最想做 **Structured Streaming** 吗？这个增量快照扫描在 Batch 里本身就是刚需功能，到了 Streaming Phase 1 里**直接原封不动就是 Iceberg Streaming Source + `Trigger.AvailableNow` 的执行底座**——做一次、两边通用！

#### 2. 源码实查现场
打开 `crates/sail-iceberg/src/options.rs` 第 94–125 行：Sail **已经**实现了 `snapshot-id` / `snapshotId` 的单快照时间旅行选项解析与互斥校验！只是还没有 `start-snapshot-id` / `end-snapshot-id` 区间增量读。

#### 3. 大概怎么修？可行性如何？
- **可行性**：**🟢 100% 可行，边界极干净，与 `@lonless9` 零冲突**。
- **大致改法**：
  1. 在 `options.rs` 解析 `start-snapshot-id`（不包含）和 `end-snapshot-id`（包含，可省默认最新）；
  2. 顺着 `parent-snapshot-id` 血缘链从 `end` 往回走到 `start`，校验 `start` 确实是 `end` 的祖先且未过期；
  3. **首版严格限定 `append-only`（纯追加快照）**：收集这段链上每个 Snapshot 新增的 Manifest/DataFile（去掉重复），遇到 `overwrite` / `delete` / 非祖先 / 已过期快照直接清晰报错，绝不静默丢数据！

---

### PR 5（🟡 性能核弹，动工前必先找 `@lonless9` 对齐）：Iceberg 分区写扇出爆炸（`#2563`）+ `partitionBy` 慢 5–45×（`#2731`）

#### 1. 大白话背景：为什么往分区表写数据会 OOM + 小文件爆炸？
假设一张 Iceberg 表按 `dt` 分了 1,000 个日期分区，集群有 64 个并发写任务（Task）：
- **理想情况**：先把数据按 `dt` 做一次 Hash 洗牌（Shuffle），每个日期分区只落到某 1 个固定 Task 上 → 总共只写出 **1,000 个文件**，每个 Task 最多同时处理 ~16 个分区。
- **Sail 现在的灾难现场（`#2563`）**：这 64 个 Task 根本没按分区洗牌，每个 Task 都收到了全部 1,000 个日期的数据！
  - 每个 Task 都在内存里同时打开 **1,000 个 Parquet Writer**（每个 Writer 都要占几十 MB 行组缓冲 → **直接 OOM 爆内存！**）；
  - 写完一共吐出 **`64 × 1,000 = 64,000` 个碎片小文件**，直接把后续查表拖垮！
- **雪上加霜（`#2731`）**：底层 DataFusion 的普通 `partitionBy` 写路径是单任务串行拆批，而且**每一行都要把分区列格式化成 `String`、拼成 `Vec<String>` 去查 HashMap**，1,000 个分区值下比普通写慢 **45 倍**！

#### 2. 源码实查现场（抓到现行！）
- 打开 `crates/sail-iceberg/src/physical_plan/writer_exec.rs` 第 114 行和第 187 行：
  - `IcebergWriterExec::new(...)`（普通 `INSERT` / `write`）把 `distribution_keys` 硬编码成了 **`None`**！
  - 而同一个文件里的 `Self::data_partition_keys(...)`（第 187 行）**其实早就写好了**计算 `IcebergPartitionTransformExpr`（`days(ts)` / `bucket(32, id)`）的逻辑，只是只用在了 `new_merge` 和 `copy_on_write_partitioning` 上！
  - 甚至 `crates/sail-iceberg/src/physical/row_level_planner.rs:184` 也早就读取了表属性 `write.distribution-mode`！
- 打开 `crates/sail-iceberg/src/operations/write/table_writer.rs` 第 52 行：
  - `writers: HashMap<Vec<Option<Literal>>, PartitionWriter>` — 果然没有任何打开文件数上限！
- 打开 `crates/sail-data-source/src/listing/source.rs`：`#2731` 的普通文件写直接把 `FileSinkConfig` 委托给了 DataFusion 56 内置的 Hive Demuxer。

#### 3. 为什么标 🟡（先聊再干）？大概怎么修？
- **风险点**：核心维护者 `@lonless9` 手头正挂着 `#1360`（Delta 分区并发写编排与 Adaptive Demux）和 `#2553`（Iceberg Range Partitioning）。**千万别埋头写完撞车！** 必须先在 `#2563` 里留言跟 `@lonless9` 确认分工。
- **大致改法（一旦对齐，技术上非常清晰）**：
  1. **`#2563` 分布契约**：在 `IcebergWriterExec::new` 中读取 `write.distribution-mode`（`none` / `hash` / `range`，`range` 留给 `#2553`），分区表默认启用 `hash` 并复用现成的 `Self::data_partition_keys`（**切记必须按 Transform 后的分区元组 Hash，绝不能按原始列 Hash！**）。
  2. **`#2563` 有界 Writer 防 OOM**：就算按 Hash 分布了，单 Task 依然可能分到上万个高基数分区。给 `IcebergTableWriter` 加上活跃 Writer 上限（`max_open_files` / 内存预算），按 `write.target-file-size-bytes` 滚动切文件；超限时切入 **Task 内局部排序（Clustered Writer，同一时刻只开 1 个 Parquet Writer）** 彻底根治 OOM！
  3. **`#2731` 向量化 Demux**：用 Arrow `RowConverter` / 字典编码批量算分组 ID + `take` 切批，每个不同分区只做 1 次路径字符串格式化。

---

### PR 6（🔴 建议暂缓）：Delta Lake 非分区 `UPDATE` / `DELETE` 两阶段文件裁剪（`#1472`）

#### 1. 大白话背景：是什么问题？
假设 Delta 表按日期分区，现在你执行 `DELETE FROM orders WHERE user_id = 999`（按非分区列删 1 个人）。
- 靠 Parquet 文件里的 `user_id` Min/Max 统计，可能粗筛出 50 个候选文件（它们的 `[min, max]` 范围都包含 `999`），但实际上只有 1 个文件里真的有 `user_id = 999`。
- 如果直接把这 50 个文件全重写一遍（CoW），49 个文件都是白写的！两阶段裁剪就是先轻扫一遍只读 `user_id` 列找出真正命中的那 1 个文件（`touched files`），第二遍只重写这 1 个文件。

#### 2. 源码实查与为什么建议暂缓（🔴）
1. **严重撞车风险**：我们在 PR `#2846` 文件列表里看到，`@lonless9` **正在修改 `crates/sail-delta-lake/src/physical_plan/planner/op_delete.rs`**！Delta Lake 是 `@lonless9` 的核心高频施工区。
2. **收益随 Deletion Vector 衰减**：当表开启了 Delta Deletion Vector（MoR）后，删 1 行本来就只写一个几 KB 的位图，不再重写 256 MB 文件，这个优化的价值会明显缩小。
3. **负向风险**：如果条件命中了 80% 的文件，扫两遍反而比扫一遍更慢；且必须锁定同一 Snapshot、排除 DV 已删行、并保住冲突检测的完整 read set。

---

### PR 7（🔴 建议暂缓）：Iceberg / Delta 扫描保留 Bitmap `RowSelection`（`#2671`）

#### 1. 大白话背景：是什么问题？
MoR 读表时（Iceberg Position Delete / Delta Deletion Vector），假设一个 100 万行的文件里**隔一行删一行**（`1 0 1 0 1 0 ...` 碎片化删除）：
- 用位图（Bitmap）存这个掩码只要 **`100万 / 8 ≈ 125 KB`**；
- 但 DataFusion 传给 Parquet 解码器的 `RowSelection` 目前是用**游程（Run-Length）**表示的：`[保留1行, 跳过1行, 保留1行, 跳过1行, ...]`——碎片化时数组会膨胀到 100 万个对象！
- 为了防内存爆炸，Sail 源码里（`delete_apply_exec.rs:54` 和 `deletion_vector.rs:34`）都写了硬保护 `const MAX_SELECTION_RUNS: usize = 4096;`——一旦超过 4096 段，直接放弃 Parquet 下推，退化成**把 100 万行全解码出来再在外面过滤**！

#### 2. 源码实查与为什么建议暂缓（🔴）
- 实查 `Cargo.toml`：Sail 当前锁定在 **`datafusion = "56.0.0"`**，底层 `parquet` / `DataFusion` 原生透传 Bitmap-backed `RowSelection` 还没合入/升级，你无法在 Sail 里单方面改上游接口；
- 而且 `@lonless9` 的 **`#3188`** 正在大改 Iceberg MoR 读路径，此时碰 `delete_apply_exec.rs` 必撞车！
- *(备选过渡思路)*：如果未来真的遇到碎片删除瓶颈，可以在超过 4096 段时按 Page/RowGroup 粒度合并成“超集区间”先跳过整块死数据，解码后再用 Bitmap 批内过滤。

---

## 第三章：结合你的兴趣（更偏爱 Streaming），最舒服的决策建议

你提到**自己对 Spark Streaming 更感兴趣、对 Iceberg/Delta 相对没那么熟**——结合上面的源码体检，我帮你把最省力、最高 ROI 的组合直接画出来：

### 推荐路径：**“1 个热身 + 2 个无痛缓存/桥梁 → 直接杀入 Streaming 主战场！”**

1. **不想碰复杂 Delta 施工区**：直接把 **PR 6 (`#1472`)** 和 **PR 7 (`#2671`)** 划掉，完全不碰。
2. **用 1–2 周拿稳 Iceberg 的“最小闭环”**（既学透了 Iceberg 核心，又攒足上游信任，还给 Streaming 铺好地基）：
   - **第一步（3–5 天热身）**：修 **`#3310`**（`schema.rs` 4 段表名解析）——代码极少、零门槛摸熟 Sail Catalog；
   - **第二步（1 周高确定性 PR）**：做 **PR 2（`#1017` 不可变 Manifest 缓存）**——和你刚做完且全绿的 Broadcast Cache 如出一辙，零一致性坑；
   - **第三步（1.5 周黄金桥梁）**：做 **PR 4（Iceberg 增量快照扫描）**——搞懂 Snapshot 血缘链和 Manifest 扫描，**同时直接完成 Streaming Phase 1 的 Iceberg Source 底座！**
   - *(PR 3 `#2629` `loadTable` 缓存同样很稳，`@linhr` 已点赞，如果想把 Iceberg 缓存做圆满可以紧跟 PR 2 一起收尾；PR 5 `#2563` 性能很大但只需先发一条留言问 `@lonless9` 边界即可。)*
3. **同期立刻推进你最喜欢的 Structured Streaming**：
   - 现在就可以把英文 RFC（[rfc_structured_streaming_phase1.md](./rfc_structured_streaming_phase1.md)）发到 `lakehq/sail` Discussion 征求 `@linhr` / `@lonless9` 意见；
   - 等他们回复的这 1–2 周正好做上面的热身/桥梁 PR；一旦 RFC 拍板，立刻动手 **Stream-Static Broadcast Hash Join**（直接复用你最熟的 DataFusion Join / Broadcast 功底！）+ **`Trigger.AvailableNow` + Iceberg 增量 Source & 幂等 Sink**！
