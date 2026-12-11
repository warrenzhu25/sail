> **在线阅读**：[单页完整版 Markdown（浏览器直接预览）](sail-blog-full.md) · [Kindle EPUB 下载（2:1 等宽字体）](sail-blog-zh-CN.epub) · [进阶：源码导读系列](../study-guide/README.md)

> **延伸阅读**：[进阶：源码导读系列](../study-guide/README.md)

# LakeSail（Sail）原理与架构设计：告别 JVM 与 JNI，纯 Rust 重写分布式 Spark 的终极路线

> 面向普通软件工程师的原理与架构设计系列。不需要懂 Rust、Spark Connect gRPC 协议、Actor 并发模型、Arrow Flight、Celeborn 或 DataFusion 源码——在打开代码仓库之前，先把 LakeSail 每一层的来龙去脉与工程权衡彻底讲透。

---

## 为什么要先看这组原理博客？

如果你在日常工作里写过 PySpark 或 Spark SQL，大概率对这几个问题深有体会：

- 同样是跑几十 GB 到 TB 级的 Parquet 分析，为什么 Spark 集群启动慢、内存吃得惊人、调优参数动辄上百个，云账单居高不下？
- 既然有了 Comet、Auron、Gluten 这类 **JVM + JNI + 原生引擎** 混合加速器，为什么 LakeSail（Sail）还要走一条更激进的路——**彻底干掉 JVM 和 JNI，用 100% 纯 Rust 重写分布式 Spark 引擎**？
- 用户一行 PySpark 代码都不改，Sail 凭什么能无缝接管 Spark SQL 和 DataFrame API？
- 没有了 JVM 和 YARN/Spark Executor，Sail 是如何靠 Actor 模型、Arrow Flight 和 Celeborn 在单机多线程与 Kubernetes 弹性集群之间自由伸缩的？
- PySpark 最臭名昭著的 Python UDF 序列化性能灾难，为什么在 Sail 里能变成 **零拷贝内存共享**？
- 作为一个快速演进的开源引擎，Sail 在容错、自适应查询优化（AQE）和流计算上还有哪些真实短板？如果你打算基于 Sail 二次开发，哪些方向最具技术红利？

直接扎进包含四十多个 Rust Crate 的大型分布式引擎源码仓库，很容易迷失在协议转换、异步调度和算子实现里。本系列博客旨在充当 **源码前的原理导游**：用通俗的类比、清晰的 ASCII 架构图和横向竞品对比，先把 **零 JVM、零 JNI、Spark Connect 原生兼容** 这套纯 Rust 分布式引擎的底层设计彻底讲明白。

---

## 阅读路线图

本系列共 6 篇，每篇都严格遵循同一条认知路径：零门槛前置背景 → 现有方案痛点与竞品对比 → 核心设计原理与架构权衡 → 性能收益与适用边界 → 下一步源码入口。

| 章节 | 文件 | 核心主题 | 你将搞懂的问题 |
| :--- | :--- | :--- | :--- |
| 第 00 篇 | [00-why-lakesail.md](00-why-lakesail.md) | 为什么需要 LakeSail | Spark JVM 与混合加速器（Comet/Auron/Gluten）的天花板在哪里？纯 Rust 路线为何成为终极解 |
| 第 01 篇 | [01-spark-connect-and-sql-planning.md](01-spark-connect-and-sql-planning.md) | Spark Connect 与统一计划翻译 | PySpark 与 Spark SQL 如何通过 gRPC 无痛进入 Sail，统一编译成 DataFusion 逻辑与物理计划 |
| 第 02 篇 | [02-actor-distributed-execution-and-shuffle.md](02-actor-distributed-execution-and-shuffle.md) | Actor 分布式调度与 Shuffle | 轻量级 Actor 如何驱动单机到 K8s 弹性集群？流水线 vs 阻塞 Shuffle、Arrow Flight 与 Celeborn RSS 如何选型 |
| 第 03 篇 | [03-python-udf-and-zero-copy-arrow.md](03-python-udf-and-zero-copy-arrow.md) | 告别 PySpark 序列化噩梦 | 传统 PySpark UDF 的跨进程序列化税有多重？Rust 嵌入 Python 与 Arrow 零拷贝如何破局 |
| 第 04 篇 | [04-lakehouse-catalogs-delta-iceberg-cache.md](04-lakehouse-catalogs-delta-iceberg-cache.md) | 统一 Lakehouse 生态与缓存 | 原生 Delta Lake 与 Iceberg 读写、五大主流 Catalog 统一接入，以及四层对象存储缓存架构 |
| 第 05 篇 | [05-fault-tolerance-gaps-and-roadmap.md](05-fault-tolerance-gaps-and-roadmap.md) | 容错现状、短板与演进路线 | 坦诚拆解 Sail 在 AQE、倾斜处理、细粒度容错、有状态流计算上的现状，以及五大二次开发高价值方向 |

---

## 全链路全景图（先建立直觉）

贯穿整个系列的核心主线，是一条普通 PySpark 查询如何 **完全绕开 JVM**，在纯 Rust 分布式集群中高速流转的完整旅程：

```text
  PySpark / Spark SQL / BI 工具（用户代码零修改）
                      │
                      ▼  [第 01 篇] Spark Connect gRPC / Arrow Flight SQL
  Sail Driver（纯 Rust：自定义 Spark SQL 解析 + 统一计划翻译 + 逻辑/物理优化）
                      │
                      ▼  [第 02 篇] JobGraph 切分 Stage 与 TaskRegion
  Actor 分布式调度器（DriverActor ──► Local / Kubernetes 弹性 Worker 池）
                      │
         ┌────────────┴────────────┐
         ▼                         ▼
  [第 02 篇] 分布式 Shuffle     [第 03 篇] Rust + Arrow 零拷贝 Python UDF
  (Arrow Flight / Storage /      (进程内 PyO3 + Arrow C Data Interface)
   Celeborn RSS 远程 Shuffle)
                      │
                      ▼  [第 04 篇] Lakehouse 存储与四层对象存储缓存
  Delta Lake / Iceberg + Glue / HMS / Unity / OneLake + S3 / GCS / HDFS
```

读完这 6 篇后，你可以无缝衔接配套的源码精读指南 [../study-guide/README.md](../study-guide/README.md)，带着清晰的全局架构地图逐层验证每一处 Rust 工程实现。
