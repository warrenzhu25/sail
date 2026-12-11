# 00 为什么需要 LakeSail：干掉 JVM 与 JNI，纯 Rust 重写分布式 Spark 的终极路线

如果你在公司里维护过 Apache Spark 集群，大概率见过这样一幅令人头疼的画面：为了跑一段几十行 PySpark 代码，你得先起一个沉重的 JVM Driver、拉起一堆各占十几 GB 堆内存的 JVM Executor，再为每个 Executor 挂载一堆 Python 子进程；作业跑起来之后，一半时间花在垃圾回收（GC）和跨进程序列化上，另一半时间花在云主机空转等资源启动上。

近年来，社区推出了 DataFusion Comet、Auron、Gluten 等原生加速器插件来给 Spark 续命。但 LakeSail（开源项目名 `sail`）提出了一个更彻底的问题：**既然底层计算已经换成 Rust 和 Apache Arrow 了，为什么还要把沉重的 JVM 外壳留在那里**？

---

## 一、前置背景知识（零门槛）

在比较各种技术路线之前，我们先用最通俗的语言搞懂三个核心概念：**Spark 传统紧耦合架构**、**Spark Connect 协议**，以及 **JNI 跨语言调用税**。

### 1. 传统 Spark 为什么离不开 JVM？

Apache Spark 诞生于 2009 年，用 Scala 编写并运行在 JVM 上。在传统模式下，哪怕你写的是 Python（PySpark），你的 Python 客户端也必须在本地先启动一个完整的 JVM 进程，通过 Py4J 网关把每一行 Python 代码翻译成 Java 对象调用，再由 JVM Driver 去调度远端的 JVM Executor。这导致 **客户端、调度器、执行引擎、生态插件全部死死绑在 JVM 上**。

### 2. 什么是 Spark Connect？

从 Spark 3.4 开始，Apache Spark 官方推出了 **Spark Connect** 架构。它把客户端和服务端彻底解耦：

- 你的 PySpark 程序不再需要在本地启动 JVM，变成了一个极轻量的纯 Python 客户端（`pyspark-client`）。
- 当你写 `df.filter(...).groupBy(...).count()` 时，客户端只把操作意图打包成标准的 **Protobuf 逻辑计划**，通过 **gRPC** 网络协议发给远端服务器。
- 关键转折点就在这里：**只要一个服务端能听懂 Spark Connect 的 gRPC 协议，并返回符合 Spark 语义的结果，它底层根本不需要是 JVM**！

### 3. 什么是 JNI 跨语言桥接？

JNI（Java Native Interface）是 Java 代码调用 C/C++ 或 Rust 原生动态库的官方桥梁。像 Comet、Gluten、Auron 这类加速器插件，都是通过 JNI 把数据从 JVM 传给原生引擎计算，算完再传回 JVM。虽然借助 Apache Arrow 可以减少数据拷贝，但只要系统里同时存在 JVM 和原生引擎两套运行时，就绕不开 **双内存管理、跨界状态同步、算子回退抖动** 这些架构包袱。

---

## 二、现有方案的痛点与竞品对比

围绕如何让 Spark 跑得更快、更省钱，目前大数据领域形成了三条截然不同的路线：

### 1. 原生 Apache Spark（纯 JVM）

原生 Spark 的优势是生态无敌、历经十余年生产验证，但痛点同样根深蒂固：
- **JVM 内存与 GC 税**：对象头开销大、Full GC 停顿不可预测，为了防 OOM 往往需要给 Executor 预留 30% 到 50% 的冗余内存。
- **启动慢、弹性差**：一个 JVM Executor 拉起、预热 JIT 往往需要几十秒，很难适应云原生短作业与秒级扩缩容。
- **PySpark 性能断层**：Python 与 JVM 之间反复跨进程序列化，导致 Python UDF 慢如蜗牛。

### 2. 混合原生加速器（Comet / Auron / Gluten）

Comet（Rust DataFusion）、Auron（Rust DataFusion）和 Gluten（C++ Velox）选择了 **保留 Spark 外壳、替换计算心脏** 的改良路线。它们在存量 Spark 集群上能带来 2 倍到 4 倍的提速，但依然背负着“双引擎混合体”的先天包袱：
- **JVM 外壳仍在**：Driver 和 Executor 依然要吃掉大量 JVM 内存，冷启动慢和运维复杂（上百个 Spark + JVM 参数）的问题没有根治。
- **回退悬崖**（Fallback Cliff）：一旦遇到插件不支持的算子或表达式，数据就必须跨越 JNI 边界退回 JVM，列式转行式、行式再转列式，来回折腾反而可能比原生 Spark 更慢。
- **双内存池博弈**：必须小心翼翼地协调 Spark `TaskMemoryManager` 与原生内存池，稍有不慎就会触发容器被操作系统 OOM Killer 强杀。

### 3. LakeSail（Sail）：100% 纯 Rust 重写

LakeSail 走了最彻底的 **原生替代路线**：基于 **Rust + Apache DataFusion + Apache Arrow** 从零构建分布式计算引擎，通过 **Spark Connect gRPC 协议** 直接兼容 PySpark 和 Spark SQL。

| 对比维度 | 原生 Apache Spark | 混合加速器（Comet / Auron / Gluten） | LakeSail（Sail） |
| :--- | :--- | :--- | :--- |
| 运行时架构 | 纯 JVM（Scala / Java） | JVM 外壳 + JNI + Rust/C++ 内核 | 100% 纯 Rust（零 JVM、零 JNI） |
| 内存管理 | JVM 堆 + 堆外 UnsafeRow | JVM 堆 + 原生内存池双轨协同 | 统一 Rust 原生内存（mimalloc） |
| Worker 启动与闲置开销 | 启动几十秒，闲置占数 GB | 仍受 JVM 启动与基础内存拖累 | 秒级启动，闲置仅数十 MB |
| 算子回退问题 | 无 | 不支持时需跨 JNI 回退 JVM | 无 JVM 可退，原生补齐 Spark 语义 |
| Python UDF 通信 | JVM ↔ Python 子进程 Socket 序列化 | 仍走 Spark 原有 Python Worker 链路 | 进程内嵌入 Python + Arrow 零拷贝 |
| 存量代码迁移成本 | 零 | 零（加 JAR 包和配置） | 极低（改一行 `remote("sc://...")` 连接串） |
| 生态成熟度与容错 | 极高（AQE、流计算、Hive UDF 全覆盖） | 高（借助 Spark 调度与容错） | 快速成长中（批处理强，部分高级特性演进中） |

---

## 三、核心设计原理与架构权衡

LakeSail 的核心架构可以用一句话概括：**对外讲 Spark 的语言（Spark Connect 与 Spark SQL），对内跑纯 Rust 的分布式向量化引擎**。

```text
  [ 用户侧：零修改 PySpark 代码 ]
    spark = SparkSession.builder.remote("sc://sail-host:50051").getOrCreate()
                                  │
                                  ▼  Spark Connect gRPC (Protobuf)
  [ Sail Driver（单个纯 Rust 二进制）]
    ├─ 自定义 Spark SQL 解析器 ──► 统一中间计划 (Spec Plan)
    ├─ Spark 语义翻译与优化器  ──► DataFusion 逻辑/物理计划
    └─ Actor 分布式调度器      ──► 切分 Stage / TaskRegion
                                  │
                    ┌─────────────┴─────────────┐
                    ▼                           ▼
  [ Sail Worker 1（纯 Rust）]      [ Sail Worker N（纯 Rust）]
    ├─ DataFusion SIMD 向量化执行    ├─ DataFusion SIMD 向量化执行
    ├─ 进程内零拷贝 Python UDF       ├─ 进程内零拷贝 Python UDF
    └─ Arrow Flight / Celeborn ◄──► └─ Arrow Flight / Celeborn
```

这一架构背后有三个极具魄力的工程权衡：

1. **为什么押注 Spark Connect，而不是去写 Spark 插件**？
   写插件可以白嫖 Spark 的调度器和容错机制，但也永远被锁死在 JVM 的启动延迟、内存膨胀和 JNI 边界里。押注 Spark Connect 意味着 Sail 必须自己补齐分布式调度、Shuffle、Catalog 和 Spark 函数库，前期工程量巨大；但一旦跨过门槛，就彻底甩掉了 JVM 历史包袱，换来 **轻量化二进制、极低内存占用、云原生秒级弹性** 的代际优势。
2. **为什么选择 Apache DataFusion 作为单机内核**？
   从零写一套完整的查询优化器和向量化算子需要数以百计的工程师年。Sail 站在 Apache DataFusion（Rust 生态最成熟的模块化查询引擎）和 Apache Arrow 的肩膀上，把精力集中在 **Spark 语义对齐、分布式 Actor 调度、Lakehouse 生态集成和零拷贝 Python UDF** 上，实现了极高的研发杠杆。
3. **为什么坚持单一 Rust 二进制覆盖单机到集群**？
   无论是在笔记本上 `pip install pysail` 跑单机本地模式，还是在 Kubernetes 上部署成百上千个 Worker 节点，Sail 运行的都是同一套 Rust 代码和同一套执行引擎，彻底消除了本地开发与线上集群行为不一致的隐患。

---

## 四、性能收益与适用边界

卸下 JVM 和 JNI 的包袱后，LakeSail 带来的性能与成本收益非常直观。根据官方公开的 TPC-H 100GB（Parquet 格式）基准测试数据，Sail 相比原生 Apache Spark 取得了约 **10 倍的总查询加速**（534 秒降至 52 秒），峰值内存从 72 GB 骤降至 26 GB，且 **Shuffle 落盘溢写量从 115 GB 降为 0 GB**，综合云硬件成本可降低一个数量级。在 ClickBench 基准测试中，Sail 同样大幅领先传统 Spark 及多款商业数仓。

但作为理性架构师，也必须看清 LakeSail 当前的 **适用边界**：

- **最适合的场景**：以 PySpark DataFrame、Spark SQL、Parquet/Delta/Iceberg 批处理分析、以及高频 Python/Pandas/Arrow UDF 计算为主的云原生（尤其是 Kubernetes）工作负载；以及希望用极低硬件成本替代昂贵 Spark 集群的团队。
- **暂不适合直接替换的场景**：重度依赖老旧 Scala/Java 自定义 UDF、依赖复杂 Hive SerDe 插件、需要超大规模生产级 AQE 倾斜自动治理、或者依赖复杂有状态 Structured Streaming（如长周期 Watermark 状态聚合）的核心作业。这些领域目前仍是原生 Spark 或混合加速器的主场。

---

## 五、下一步看源码

建立起纯 Rust 替代路线的全局直觉后，建议前往配套源码导读的第一章 [../study-guide/01-architecture-and-workspace.md](../study-guide/01-architecture-and-workspace.md)，对照 Sail 的四十余个 Cargo Crate 布局，看看这套架构在代码仓库里是如何分层组织的。
