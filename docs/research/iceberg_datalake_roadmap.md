# Sail Data Lake / Apache Iceberg（及 Delta Lake）后续演进与性能优化路线图

> **编写日期**：2026-12-22  
> **调研基准**：`lakehq/sail` `upstream/main`（`0fd02d9a`）源码、Open Issues 与 Open PRs，并经 **Claude Opus 5.5 (High) / Gemini 4 Neon (High) / GPT-6.3 Astra (High)** 三方模型独立交叉评审收敛而成。

---

## 1. 上游现状与“避坑地图”（避免与核心维护者撞车）

`lakehq/sail` 近期在 Iceberg 与 Delta Lake 上推进非常密集：
- **已合入 `upstream/main`**：Iceberg Puffin NDV & 分区统计（`#3358`）、文件裁剪增强（`#3359`）、分布式统计计算与维护过程（`#3379`）、Manifest 合并（`#3344`）、部分进度重写（`#3345`）、带 Delete File 的 Overwrite（`#3355`/`#3356`）、OAuth2 REST Catalog（`#3331`）；Delta Lake 校验和直方图/DV 指标、Row Tracking、VACUUM LITE、REPLACE ON/USING、REORG PURGE 等。
- **核心维护者在途 PR（严格避开重叠区域）**：

| 在途 PR / 作者 | 范围 | 我们的边界策略 |
|---|---|---|
| `#3188` (`@lonless9`) | Lakehouse 两层动态裁剪 + 流式 Iceberg MoR 读取 | 不碰 MoR 扫描数据路径，专注 Manifest 加载缓存 |
| `#2674` (`@lonless9`) | 本地模式 Delta / Iceberg DPP | 不碰 DPP 规则 |
| `#2553` (`@lonless9`) | Iceberg Range Partitioning | 不另起炉灶做 Range 分布，`#2563` 聚焦 Hash 分布与 Writer 预算 |
| `#1360` (`@lonless9`) | Delta 分区并发写编排与 Adaptive Demux | 动 `#2563`/`#2731` 前**必须先与 `@lonless9` 对齐边界** |
| `#3289` (`@lonless9`) | 修复 `#2735`（412 重试误删自身 snapshot） | 复用其重试语义，做好缓存绕过与失效 |

---

## 2. 优先级总览（三方模型交叉评审共识）

排序口径：**上游合入概率 × 用户/性能收益 ÷ 工程与冲突风险**

| 优先级 | 工作流 | 对应 Issue | 三方共识 | 核心价值 |
|---|---|---|---|---|
| **P0-1（主力首选）** | **Iceberg 不可变 Manifest / Metadata 缓存 + REST `loadTable` 缓存** | `#1017`, `#2629` | **3/3 排第一主力**（`@linhr` 已背书） | 交互式/BI/重复查询规划延迟与 REST/S3 请求量断崖下降，与 `@lonless9` 零冲突 |
| **P0-2（快速破局）** | **多层嵌套 Namespace 修复 + AWS Glue REST 兼容定界** | `#3310`, `#3162` | **3/3 推荐首周速胜** | 打通企业多级 Namespace 与 AWS Glue 接入硬门槛，顺带明确 `#2629` 缓存键 |
| **P0/P1（新增黄金桥）** | **Iceberg 增量快照扫描（`start-snapshot-id` / `end-snapshot-id`）** | 新增（三方一致补齐） | **3/3 强烈推荐** | 独立的高价值 Batch 增量读能力，同时直接作为 **Track 2 Iceberg Streaming Source** 的底座 |
| **P1（协调后攻坚）** | **Iceberg 分区写入扇出治理 + `partitionBy` 向量化 Demux** | `#2563`, `#2731` | **3/3 认可收益最大，但须先对齐 `#1360`/`#2553`** | 根治 `tasks × partitions` 小文件爆炸、Writer OOM 以及分区写慢 5–45× |
| **P1（进阶增益）** | **Metadata-Only 聚合下推（`COUNT(*)`/`MIN`/`MAX`）& 规划并发/可观测性** | 衍生优化 | 2/3 推荐 | 无活跃 Delete File 时毫秒级直出结果，与 Manifest 缓存形成乘数效应 |
| **P2（后置）** | **Delta 非分区 `UPDATE`/`DELETE` 两阶段文件裁剪** | `#1472` | **3/3 放 P2** | 处于 Delta 高频施工区，且开启 Deletion Vector 后收益收窄 |
| **P2（暂缓/机动）** | **Iceberg/Delta 扫描保留 Bitmap `RowSelection`** | `#2671` | **3/3 建议暂缓** | 受上游 DataFusion/`parquet` crate 版本阻塞且撞 `#3188`；仅可做超集区间合并过渡方案 |

---

## 3. 各方向深度设计与关键避坑指南

### 3.1 P0-1：Iceberg Metadata / Manifest 缓存与 REST `loadTable` 缓存（`#1017` + `#2629`）

**架构铁律：严格区分「不可变文件内容」与「可变 Catalog 指针」，拆成独立 PR 分批合入！**

| 层级 | 缓存内容 | 一致性策略 | 建议 PR |
|---|---|---|---|
| **L2–L4（不可变）** | Metadata JSON、Manifest List、**解码后的 Manifest 结构体**、Puffin 元数据 | 按 `(store_id, path)` 寻址；Iceberg 规范保证写入后不可变，零过期风险 | **PR-A（先发）** |
| **L1（可变）** | REST `loadTable` 响应 | TTL（对齐 Iceberg Java `CachingCatalog`）+ Read-Your-Writes 主动失效 + `REFRESH TABLE` | **PR-B（后发）** |

**三方模型共同揪出的 6 个致命陷阱（必须在设计时全部堵死）**：
1. **Vended Credentials 提前过期（最隐蔽！）**：REST `loadTable` 返回的 `config` 常带短期 STS/GCS 临时凭证（`X-Iceberg-Access-Delegation`）。缓存有效时间必须裁剪为 `min(ttl, credential_expiry - safety_margin)`，否则查询会随机报 `403`。
2. **并发回填污染（Stale Backfill Race）**：Reader A 发起 `loadTable(S1)` → Writer B 提交 `S2` 并调用 `invalidate()` → Reader A 返回并把旧的 `S1` 写回缓存！必须引入 **generation / epoch fencing**（或等价版本门控）拦截陈旧回填。
3. **Commit 冲突重试必须绕过缓存**：重试路径如果读到缓存的旧 metadata，构造的 `assert-ref-snapshot-id` 会必现 409 死循环。写路径/重试路径强制直连源站，提交成功后可将新 metadata 原子写回缓存。
4. **单查询内多引用一致性**：Self-join / 子查询多次引用同一张表必须在规划期固定到同一 snapshot，不依赖缓存碰巧一致。
5. **多租户安全隔离**：Cache Key 必须包含 `(catalog_endpoint, warehouse, principal/auth_context, full_namespace, table)`，严禁跨凭证共享；`404` 绝不做长负缓存。
6. **内存预算与 Singleflight**：按**字节权重（weighted LRU）**而非条目数封顶（默认如 `256 MiB`，可配置）；并发 miss 必须做 Singleflight 合并；注意分布式下 Manifest 仅在 Driver 侧解析缓存，避免每个 Worker 冗余缓存；缓存**与查询无关的解码结果**（避免省不掉 Avro 解析或误缓存带剪枝上下文的计划）。

**验收基准**：搭建 `N 条小查询 × 真实 REST Catalog`（如 Docker 运行 Polaris / Lakekeeper），度量冷/热规划延迟（P50/P99）、每查询 REST RPC 次数、S3 `GET` 次数、并发回填与外部写入正确性。

---

### 3.2 P0-2：生态兼容速胜（`#3310` + `#3162`）

- **`#3310`（多层嵌套 Namespace）**：极简 5 行复现（`SELECT * FROM sail.a.b.t`）。需系统排查两处：① SQL 标识符解析中 `catalog.ns1.ns2.table` 与 `table.struct_col.field` 的消歧；② Iceberg REST URL Path 中多层 Namespace 必须按规范用 `%1F`（Unit Separator）拼接。同时覆盖 Memory Catalog 与 Iceberg REST Catalog 一致性测试。
- **`#3162`（AWS Glue Iceberg REST）**：先做限时定界调研（SigV4 签名 `rest.signing-name=glue`、非标 prefix/warehouse、响应可选字段省略）。若为局部适配则录制真实 payload 做回归单测合入；若演变为大型云 Catalog 适配工程则独立立项。

---

### 3.3 P0/P1（新增桥梁）：Iceberg 增量快照扫描（Incremental Snapshot Scan）

**三方模型一致指出这是连接 Track 1 与 Track 2 最有价值的桥梁：**
- **接口契约**：支持 Batch 读选项 `start-snapshot-id`（exclusive）与 `end-snapshot-id`（inclusive），输出有界增量 `RecordBatch` 流。
- **首版边界**：严格校验 **snapshot 祖先链（ancestry）**（绝不按 snapshot ID 数值比较）；首版明确仅支持 **append-only** 增量，遇到 overwrite / delete / 历史 snapshot 过期 / 非祖先关系显式报错，绝不静默丢数据。
- **价值**：既是批处理增量 ETL 刚需，又直接成为 Track 2 **Iceberg Streaming Source** 与 `Trigger.AvailableNow` 的执行底座。

---

### 3.4 P1：Iceberg 分区写入扇出爆炸与 `partitionBy` 5–45× 退化（`#2563` + `#2731`）

**前置动作（第一周必做）**：在 Issue 中找 `@lonless9` 明确与 `#1360`（Delta Adaptive Demux）和 `#2553`（Iceberg Range Partitioning）的分工边界，避免重复造公共 Demux 框架。

**分两步拆开落地**：
1. **分布契约与 Writer 有界化（`#2563`）**：
   - **关键点**：必须按 **Iceberg Partition Transform 后的结果元组**（如 `days(event_time), bucket(32, user_id)`）做 Hash 分布，而不能按原始列 Hash（否则同一逻辑分区仍会被打散到所有 Task）。
   - 尊重 Iceberg 表属性 `write.distribution-mode`（`none` / `hash` / `range`，Range 留给 `#2553`）。
   - **Hash ≠ 内存有界**：单 Task 仍可能同时落入上万个不同分区。必须为 `IcebergTableWriter` 增加活跃 Writer 上限（`max_open_files` / 内存预算）+ 按 `write.target-file-size-bytes` 滚动切文件；超限时切换为 **Task 内局部排序（Clustered Writer）**，同时只开 1 个活跃 Parquet Writer，彻底根治 OOM。
2. **向量化 Partition Demux（`#2731`）**：
   - 消除 DataFusion Hive-style demux 的单任务串行与逐行 `String` / `Vec<String>` 分配：改用 Arrow 原生类型键（`RowConverter` / 字典分组）批量计算 partition ID，按组调用 `take` 切分批次，每个 distinct partition 仅格式化一次路径字符串。
3. **对抗性验收矩阵**：必须同时测「低基数均匀」「高基数随机（验证峰值 RSS 与活跃 Writer 数）」「99% 单热分区倾斜」「NULL / Hidden Transform」「Task 重试失败无脏提交」。

---

### 3.5 P2：后置项（`#1472`、`#2671`）与进阶增益

- **`#1472`（Delta 非分区 `UPDATE`/`DELETE` 两阶段裁剪）**：两遍扫描并非总是更快（高命中率或全列谓词反而增加 I/O），且开启 Deletion Vector 后收益大幅减弱。需锁定同一 snapshot、正确排除已删除 DV 行、保留完整冲突检测 read set，放 P2 按需做。
- **`#2671`（Bitmap `RowSelection`）**：被上游 `parquet` / `DataFusion` 版本卡住且与 `#3188` 重叠。若暂不等上游，可作为机动项实现过渡方案——超过 4096 runs 时按 Page/RowGroup 合并为超集区间解码后再做 bitmap 批内过滤，可先拿回一半以上收益。
- **进阶衍生**：基于缓存 Manifest 的 **Metadata-Only 聚合（`COUNT(*)`/`MIN`/`MAX`）**、**`write.sort-order` 写入遵循**、以及 **REST Catalog 兼容性测试矩阵**（Polaris / Lakekeeper / Nessie / Glue）。

---

## 4. 建议落地顺序（与 Track 2 联动）

1. **Week 1–2**：消化存量 SQL PR；速胜 **`#3310` + `#3162`（定界）**；发出 **PR-A（不可变 Manifest/Metadata 缓存）**；向 `@lonless9` 对齐 `#2563`/`#1360` 边界。
2. **Week 3–5**：交付 **PR-B（REST `loadTable` 缓存，含 Vended Credential TTL + Generation Fencing）** + 真实 REST Catalog 基准。
3. **Week 5–8**：交付 **Iceberg 增量快照扫描（衔接 Track 2）**，以及经协调后的 **`#2731` 向量化 Demux / `#2563` 分区分布与有界 Writer**。
