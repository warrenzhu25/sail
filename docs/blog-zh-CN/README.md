> **在线阅读**：[单页完整版 Markdown（浏览器直接预览）](sail-blog-full.md) · [Kindle EPUB 下载](sail-blog-zh-CN.epub) · [进阶：源码导读系列（仅网页版）](../study-guide/README.md)

# LakeSail（Sail）原理与架构设计：告别 JVM 与 JNI，纯 Rust 重写分布式 Spark 的终极路线

> 本书是一部面向软件工程师、数据平台架构师与基础设施开发者的 **独立完整技术专著**（以 LakeSail `0.8.0` 架构为基准，基于 Rust 2024 Edition、Apache DataFusion `56.0.0`、Apache Arrow `60.2.0`、PyO3 `0.29.0`）。
>
> **零门槛独立成书**：你不需要事先懂 Rust、Spark Connect gRPC 协议、解析器组合子、Actor 并发模型、Arrow Flight、Apache Celeborn 或 DataFusion 源码——只凭阅读本书（或导出的 Kindle EPUB），无需翻阅源代码仓库，即可系统掌握 LakeSail 从前端编译、分布式调度、三引擎 Shuffle、零拷贝 Python UDF、全算子化湖仓存储，到容错边界与生产部署调优的全部底层细节。

---

## 这本书能帮你彻底搞懂什么？

如果你在日常工作里写过 PySpark、维护过 Spark 集群，或者正在评估新一代云原生大数据引擎，这本书将用第一性原理、定量内存/延迟账本和内部结构拆解，正面回答以下核心问题：

- **路线之争**：既然已有 Comet、Auron、Gluten 这类 JVM + JNI 混合加速器，为什么 LakeSail 坚持 100% 纯 Rust 重写？告别 JVM 和 JNI 后，TPC-H 100GB 提速 10 倍、内存降 64%、Shuffle 零落盘的物理账本究竟怎么算出来的？
- **零修改兼容**：用户一行 PySpark 代码都不改，只改 `remote("sc://...")` 连接串，Sail 如何通过 `SparkConnectServer`、`ExecutorBuffer` 环形缓冲、`SessionManagerActor`、自研 `chumsky` 解析器、统一中间表示 `spec::Plan`、Spark `TypeCoercion` 和 30 余条物理优化规则（含自研 DP `JoinReorder`）精准对齐 Spark 语义？
- **分布式调度与三引擎 Shuffle**：Apache DataFusion 本身只是单机引擎，Sail 如何用不到 700 行的有界邮箱 Actor 框架、`JobGraph` + `TaskRegion` 成组调度、运行时动态 `RangeShuffle`，以及 Arrow Flight / 对象存储 / 纯 Rust Celeborn 三套 Shuffle 后端，实现单机到 K8s 弹性集群的自由伸缩？
- **终结 PySpark UDF 噩梦**：传统 PySpark 每 640 MB 数据因往返多次内核/用户态拷贝与编解码，会产生约 8 倍（超 5 GB）的跨进程序列化流量（详见第 03 篇），Sail 如何用进程内 PyO3 + Arrow C Data Interface 零拷贝、`PySparkUdfPayload` 跨版本反序列化与 `PyMapStream`（专用 OS 线程 + `py.detach` 释放 GIL）彻底破局？
- **纯 Rust 湖仓与四层缓存**：全算子化分布式 Delta Lake（Deletion Vector / MOR / OCC）与 Apache Iceberg、七种内置 Catalog 实现、分布式 Vended Credentials 路由以及四层 `Moka` 缓存如何将 S3 元数据延迟压到亚秒级？
- **理性选型与生产落地**：坦诚剖析 Sail 在运行时 AQE、数据倾斜、容错粒度与有状态流计算上的真实短板；给出三大生产拓扑、Driver/Worker 内存规划公式、25 个核对自源码的 `SAIL_*` 调优参数、五大排障剧本与 Top 10 架构面试级 FAQ。

---

## 全书阅读路线图（7 章 + 核心术语表）

| 章节 | 文件 | 核心主题 | 你将彻底掌握的核心内容 |
| :--- | :--- | :--- | :--- |
| 第 00 篇 | [00-why-lakesail.md](00-why-lakesail.md) | 为什么需要 LakeSail | JVM 内存税、JNI 回退悬崖、三大路线全景对比、40 个 Crate 分层、`RUN_PYTHON` 与 `mimalloc` 设计、TPC-H 定量账本 |
| 第 01 篇 | [01-spark-connect-and-sql-planning.md](01-spark-connect-and-sql-planning.md) | Spark Connect 与统一编译前端 | `ExecutorBuffer` 断线重连、`SessionManagerActor`、`chumsky` Spark SQL 解析、`spec::Plan`、`NamedPlan` 重名列隔离、共享 CTE、DP `JoinReorder` 与 `WindowTopN` |
| 第 02 篇 | [02-actor-distributed-execution-and-shuffle.md](02-actor-distributed-execution-and-shuffle.md) | Actor 分布式调度与三引擎 Shuffle | 轻量 Actor 与三运行时隔离、`JobGraph` 切分、动态 `RangeShuffle`、`TaskRegion` 防死锁算法、K8s 弹性 Worker、Flight / Storage / 纯 Rust Celeborn 深度拆解 |
| 第 03 篇 | [03-python-udf-and-zero-copy-arrow.md](03-python-udf-and-zero-copy-arrow.md) | 零拷贝进程内 Python UDF | 跨进程序列化带宽账、Arrow C Data Interface、`PySparkUdfPayload` 跨版本兼容、`PyMapStream` 与 `py.detach` 破解 Tokio/GIL 死锁、K8s 多 Pod 绕过 GIL 并发 |
| 第 04 篇 | [04-lakehouse-catalogs-delta-iceberg-cache.md](04-lakehouse-catalogs-delta-iceberg-cache.md) | 统一 Lakehouse 生态与四层缓存 | 七种 Catalog 抽象、全算子化分布式 Delta Lake 与 Iceberg、分布式 Vended Credentials 前缀路由、四层 `Moka` 缓存防污染机制与一致边界 |
| 第 05 篇 | [05-fault-tolerance-gaps-and-roadmap.md](05-fault-tolerance-gaps-and-roadmap.md) | 容错现状、短板与五大演进方向 | 客观拆解运行时 AQE、自动 Skew Join、Pipelined 故障半径、Driver HA、有状态流与极限 Spill 现状，给出五大高红利二次开发蓝图 |
| 第 06 篇 | [06-production-tuning-pitfalls-and-faq.md](06-production-tuning-pitfalls-and-faq.md) | 生产部署、调优矩阵、排障与 FAQ | 三大拓扑与 Driver/Worker 内存预算公式、25 个 `SAIL_*` 核心调优参数、OTLP/`system.*` 观测、五大高频故障排障剧本与 Top 10 深度 FAQ |
| 术语表 | [glossary.md](glossary.md) | 全书核心术语速查表 | 按 6 大架构分层整理的 32 个核心名词（中英文 + 通俗解释 + 工程示例 + 章节索引） |

---

## 全链路架构全景图（先建立直觉）

贯穿全书的核心主线，是一条 PySpark / Spark SQL / BI 查询如何 **彻底绕开 JVM 与 JNI**，在纯 Rust 分布式集群中高速流转并安全读写多云湖仓的完整旅程：

```text
  PySpark / Spark SQL / BI 工具（用户代码零修改）
                       |
                       v  [第 01 篇] Spark Connect gRPC / Flight SQL
  +------------------------------------------------------------------+
  | Sail Driver（纯 Rust：Chumsky SQL 解析 -> spec::Plan 统一 IR）    |
  |  -> SessionManagerActor -> PlanResolver -> Spark 逻辑/物理优化    |
  +------------------------------------------------------------------+
                       |
                       v  [第 02 篇] JobGraph -> Stage / TaskRegion
  +------------------------------------------------------------------+
  | Actor 分布式调度（DriverActor -> Local / K8s 弹性 Worker 池）     |
  +------------------------------------------------------------------+
                       |
           +-----------+-----------+
           v                       v
  [第 02 篇] 三引擎 Shuffle     [第 03 篇] 零拷贝 Python UDF
  Flight (零落盘内存流)         进程内 PyO3 + Arrow C Data Interface
  Storage (对象存储文件)        PyMapStream (OS 线程 + py.detach)
  Celeborn (纯 Rust RSS)        全家族 Scalar/Pandas/Arrow/UDTF
           |                       |
           +-----------+-----------+
                       v  [第 04 篇] 全算子化湖仓与四层 Moka 缓存
  Delta Lake / Iceberg + 7 种 Catalog + Vended Credentials + S3/GCS/HF
                       |
                       v  [第 05~06 篇] 容错边界、OTLP 观测与调优
```

翻开 [第 00 篇：为什么需要 LakeSail](00-why-lakesail.md)，开始你的纯 Rust 分布式 Spark 引擎架构之旅。
