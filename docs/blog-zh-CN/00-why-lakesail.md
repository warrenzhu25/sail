# 00 为什么需要 LakeSail：干掉 JVM 与 JNI，纯 Rust 重写分布式 Spark 的终极路线

如果你在公司里维护过 Apache Spark 集群，大概率见过这样一幅令人头疼的画面：为了跑一段几十行 PySpark 代码，你得先拉起一个沉重的 JVM Driver、启动一堆各占十几 GB 堆内存的 JVM Executor（Spark 集群中实际执行计算任务的工作节点），再为每个 Executor 挂载一堆 Python Worker 子进程；作业真正跑起来之后，相当一部分 CPU 时间花在垃圾回收（GC）和跨进程序列化上，还有大量云主机费用消耗在等待 JVM 冷启动和预留防 OOM（Out of Memory，内存溢出）的冗余内存上。

过去几年，大数据社区先后推出了 Apache DataFusion Comet、Auron、Apache Gluten 等原生加速器插件来给 Spark 续命。它们把热点算子从 JVM 挪到了 Rust 或 C++ 中，确实带来了显著提速。但 LakeSail（开源项目名 `sail`）提出了一个更彻底的架构问题：**既然底层计算已经换成 Rust 和 Apache Arrow 了，为什么还要把沉重的 JVM 外壳留在那里**？

本章从零开始，不假设你读过任何 Spark 或 Rust 源码，用清晰的底层原理、定量内存与延迟账本、以及横向竞品剖析，带你彻底搞懂 LakeSail 的存在理由、核心架构哲学与真实适用边界。

---

## 一、前置背景知识：先建立四个底层直觉

在比较三条大数据引擎路线之前，我们先用最朴素的工程语言，把四个决定性能上限的底层概念讲透。

### 1. 传统 Spark 为什么被死死锁在 JVM 上？

Apache Spark 诞生于 2009 年，用 Scala 编写并运行在 JVM（Java 虚拟机）上。在经典的紧耦合架构中，即便你只写 Python（PySpark），你的脚本在本地启动时也必须先拉起一个完整的 JVM 进程，通过 **Py4J**（Python 与 JVM 之间的进程通信网关）把每一行 Python 方法调用（如 `df.filter(...)`）逐次翻译成 Java 对象的反射调用；然后由这个本地 JVM Driver 通过 Netty RPC（基于 Java 网络库 Netty 的远程过程调用）去调度远端成百上千个 JVM Executor。

这种设计带来了一个历史性的耦合：**客户端 API、查询规划器（Catalyst）、分布式调度器（DAGScheduler，有向无环图调度器）、计算引擎（Tungsten）、生态插件（Hive/Iceberg/Delta JAR [Java 归档代码包]）全部绑定在同一个 JVM 运行时里**。只要你想复用 Spark 的编程接口，就绕不开 JVM 进程。

### 2. Spark Connect 带来的架构拐点

从 Apache Spark 3.4 开始，社区正式推出了 **Spark Connect** 客户端-服务端解耦架构。你可以把它类比成数据库世界里早已普及的 JDBC（Java 数据库连接标准协议）/PostgreSQL 协议：

- **客户端极度轻量化**：PySpark 客户端不再需要在本地启动 JVM（Spark 3.4/3.5 使用 `pyspark[connect]` 连接模式即可跳过本地 JVM；Spark 4.0 起官方进一步推出纯 Python 的 `pyspark-client` 精简包）。
- **意图声明化与延迟传输**：当你链式调用 `df.filter("amount > 100").groupBy("uid").count()` 时，客户端并没有立刻执行任何计算，只是在内存里把这些操作拼成一棵标准的 **Protobuf**（Protocol Buffers，Google 开源的高效二进制序列化格式）逻辑计划树（`Plan`），然后通过 **gRPC** 一次性发给远端服务器。
- **结果列式流式回传**：远端服务器执行完毕后，把结果封装成 **Apache Arrow IPC**（Inter-Process Communication，进程间通信列式字节流格式），通过 gRPC 流式发回给客户端。

这一架构解耦撕开了一道历史性的口子：**既然客户端只认 Spark Connect 的 gRPC/Protobuf 协议和 Arrow 返回格式，那么服务端底层根本不需要是 JVM**！任何语言、任何执行内核，只要完整听懂 Spark Connect 协议并严格对齐 Spark SQL 语义，就能在用户业务代码几乎零修改的前提下，彻底接管 PySpark 与 Spark SQL 工作负载。

### 3. JVM 内存税、GC 停顿与列式向量化的物理鸿沟

为什么同样的 SQL，纯 Rust + Arrow 引擎往往比 JVM 引擎省内存得多、跑得快得多？这不是语言玄学，而是计算机体系结构层面的硬账本：

1. **对象头与指针膨胀**：在 64 位 JVM 中，哪怕一个只有 4 字节的 `Integer` 对象，加上对象头（12~16 字节）和对齐填充，实际也要占 16~24 字节。虽然 Spark Tungsten 引入了紧凑二进制行格式 `UnsafeRow`（默认存于堆内 `byte[]`，开启 `spark.memory.offHeap.enabled=true` 时才置于堆外）缓解了行存储开销，但查询计划节点、元数据、字符串解析、聚合中间容器及大量生态插件仍运行在 JVM 堆上。
2. **GC 安全垫（Headroom）与多层内存扣减**：以一台 64 GB 内存的云主机运行 Spark Executor 为例，按 Spark 默认配置扣除 `memoryOverhead`（默认 10% 且不低于 384 MB；在 K8s 上运行 PySpark 等非 JVM 负载时因子常调至 0.4）后，JVM 堆约 50~57 GB；堆内还要先扣除 300 MB 固定预留内存，再按 `spark.memory.fraction = 0.6` 切分，真正划给 Execution + Storage 计算池的通常只有 **30~35 GB**，其余留作用户对象与防 Full GC（触发全局计算停顿的完整垃圾回收）的安全垫。
3. **行式循环 vs SIMD 向量化**：传统 JVM 算子多采用火山模型（Volcano Model，经典的逐行拉取迭代器模型）或全阶段代码生成（Whole-Stage Codegen），本质仍是**逐行**处理，容易破坏 CPU L1/L2 高速缓存局部性。而 Apache Arrow 将同一列数据在物理内存中**连续紧密排列**（Columnar），Rust 编译器与 DataFusion 可以利用 CPU 的 **SIMD 指令**（Single Instruction, Multiple Data，单指令多数据并行指令集；例如 x86 的 AVX2/AVX-512 一条指令可同时处理 8 个或 16 个 32 位整数，ARM NEON 128-bit 可同时处理 4 个 32 位整数），大幅拉开吞吐量差距。
4. **进程冷启动与 JIT 预热**：在相同容器调度与镜像拉取耗时（通常数秒到数十秒，JVM 与 Rust Pod 均需承担）之外，进程本身的启动差距十分显著：JVM Executor 拉起、加载数百 MB 胖 JAR 包并完成 JIT（Just-In-Time，即时编译，运行时将热点字节码编成机器码）预热往往需要数秒到数十秒；而静态编译的纯 Rust 进程启动仅需几十到几百毫秒，空闲基础内存仅数十 MB。

### 4. JNI 跨语言桥接的隐藏成本

**JNI**（Java Native Interface）是 Java 调用 C/C++/Rust 动态库的官方接口。像 Comet、Auron、Gluten 这类混合加速器，就是通过 JNI 在 JVM Executor 内部挂接一个原生执行内核。

但 JNI 并不是免费的午餐：
- 每次跨越 Java 与 Native 边界都要保存/恢复调用帧并处理 GC 安全点（Safepoint）；
- 即使借助 Arrow C Data Interface 避免了部分数据拷贝，系统里依然同时存在 **两套独立的内存管理器**（JVM Heap/TaskMemoryManager + Native jemalloc [C/C++ 常用高性能内存分配器]/mimalloc），两者彼此看不见对方的真实内存峰值，极易导致容器总内存超标被 Linux OOM Killer（内存耗尽时内核强杀高内存进程的机制）强杀；
- 更致命的是 **回退悬崖**（Fallback Cliff）：一旦一条复杂查询里包含某个原生插件尚未支持的表达式、UDF 或数据源，数据就必须跨越 JNI 边界退回 JVM 执行，经历 **列式 → 行式 → 列式** 的反复格式转换，最终耗时甚至可能比不装插件的原生 Spark 还要慢。

---

## 二、三条技术路线的深度对比

围绕如何让 Spark 跑得更快、更省钱，当下大数据工程界分化出了三条路线，我们可以把它们的全貌放在一张架构对比表里看清楚：

| 对比维度 | 原生 Apache Spark（纯 JVM） | 混合加速器（Comet / Auron / Gluten） | LakeSail（Sail，100% 纯 Rust） |
| :--- | :--- | :--- | :--- |
| 运行时架构 | 纯 JVM（Scala / Java） | JVM 外壳 + JNI + DataFusion / Velox / ClickHouse | 100% 纯 Rust（零 JVM、零 JNI） |
| 查询前端 | Spark Catalyst（JVM） | 复用 Spark Catalyst（JVM Driver） | 自研 `chumsky` Spark SQL + 统一 `spec::Plan` |
| 内存管理 | JVM 堆 + Tungsten（默认堆内） | JVM 内存池 + 原生内存池双轨博弈 | 单进程 `mimalloc` v3（但嵌入式 Python 堆不受 DataFusion `MemoryPool` 统计） |
| 进程启动与底座开销 | JVM 启动与 JIT 预热需数秒~数十秒，空闲占数 GB | 仍受 JVM 进程与基础内存拖累 | 进程毫秒级启动，纯 Rust 底座空闲仅数十 MB（K8s Pod 调度另计） |
| 算子回退权衡 | 无 | 存在回退悬崖（列转行再转列） | 无 JVM 可退：未实现的算子/函数直接报错（需提前做兼容性扫描） |
| Python UDF 链路 | JVM ↔ Socket ↔ Python 子进程 | 仍走 JVM ↔ Socket ↔ Python 子进程 | 进程内 PyO3 嵌入 + Arrow 零拷贝 |
| 分布式调度与 Shuffle | JVM DAGScheduler + Netty | 复用 Spark 调度 + 原生列式 Shuffle | 纯 Rust Actor + Flight / Storage / Celeborn |
| 迁移成本 | 零 | 极低（加 JAR 包与 Spark 配置） | 极低（改一行 `remote("sc://...")`） |
| 成熟度与生态 | 极高（AQE/流/Hive UDF 全覆盖） | 高（直接复用 Spark 调度与容错） | 快速演进（批处理与湖仓强，部分特性补齐中） |

> 注：混合加速器中，Auron（前身为 Blaze）与 Comet 均基于 Rust DataFusion，Gluten 则支持 C++ Velox（Meta 开源的向量化执行库）与 ClickHouse（开源高性能列式分析数据库）两种原生后端。

### 为什么还要区分 LakeSail 与 DuckDB / Polars？

很多工程师会问：如果只是为了告别 JVM，为什么不直接用 DuckDB 或 Polars？

核心区别在两个维度：**生态协议兼容性** 与 **分布式水平扩展能力**。
- DuckDB 和 Polars 都是极其优秀的**单机**向量化引擎，但它们不理解 Spark Connect 协议，也不原生兼容数百个 Spark SQL 函数与语法特性及 PySpark DataFrame API。把公司存量几千个 PySpark ETL（数据抽取、转换与加载）脚本全部重写成 Polars 或 DuckDB SQL，迁移成本几乎不可接受。
- 更关键的是，当单表规模达到数 TB、中间 Shuffle 达到数百 GB 甚至数 TB 时，单机内存和磁盘都会撞墙。LakeSail 从第一天起就内置了 **单机多线程 → 本地伪集群 → Kubernetes 分布式弹性集群** 的无缝伸缩能力，并通过纯 Rust 原生实现了 Arrow Flight 与 Apache Celeborn 远程 Shuffle。

---

## 三、LakeSail 的全景架构与核心工程权衡

LakeSail（以 `0.8.0` 架构为基准，基于 Rust 2024 Edition、Apache DataFusion `56.0.0`、Apache Arrow `60.2.0`、PyO3 `0.29.0`）的核心设计哲学可以用一句话概括：**对外严格讲 Spark 的语言（Spark Connect、Spark SQL、Arrow Flight SQL），对内跑 100% 纯 Rust 的分布式向量化内核**。

```text
  [ 用户侧：零修改 PySpark / Spark SQL / BI 客户端 ]
    SparkSession.builder.remote("sc://sail:50051").getOrCreate()
                                 |
                                 v  Spark Connect gRPC / Flight SQL
  +-----------------------------------------------------------------+
  | Sail Driver（纯 Rust 单二进制，全局 mimalloc v3 内存分配器）    |
  | 1. 协议与会话: SparkConnectServer / SessionManagerActor         |
  | 2. 统一前端:   sail-sql-parser(Chumsky) -> spec::Plan           |
  | 3. 计划优化:   PlanResolver -> Spark 逻辑优化 -> 物理优化       |
  | 4. 分布式调度: JobGraph 切分 Stage/TaskRegion -> DriverActor    |
  +-----------------------------------------------------------------+
                                 |
                  +--------------+--------------+
                  v                             v
  +-----------------------------+       +-----------------------------+
  | Sail Worker 1（纯 Rust）    |       | Sail Worker N（纯 Rust）    |
  | - WorkerActor / TaskRunner  |       | - WorkerActor / TaskRunner  |
  | - DataFusion SIMD 向量化    |       | - DataFusion SIMD 向量化    |
  | - 进程内 PyO3 零拷贝 UDF    |       | - 进程内 PyO3 零拷贝 UDF    |
  | - Arrow Flight / Celeborn   | <===> | - Arrow Flight / Celeborn   |
  +-----------------------------+       +-----------------------------+
                  |                             |
                  +--------------+--------------+
                                 v
  +-----------------------------------------------------------------+
  | 统一 Lakehouse 与缓存底座                                       |
  | Delta / Iceberg + 7 大 Catalog + 4 层 Moka 缓存 + 对象存储      |
  +-----------------------------------------------------------------+
```

### 1. 40 个 Cargo Crate 的清晰分层边界

整个 LakeSail 代码库通过根目录 `Cargo.toml` 纳管了整整 **40 个职责单一的 Rust Crate**，绝不是一锅大杂烩，而是按照清晰的分层架构逐级解耦：

- **入口与协议层**（4 个）：`sail-cli`（主二进制，内嵌 CPython [官方 C 语言版 Python 解释器] 与 `mimalloc`）、`sail-spark-connect`（Spark Connect gRPC 服务端）、`sail-flight`（Arrow Flight SQL 服务端）、`sail-python`（面向 `pip install pysail` 的 Python 扩展包）。
- **会话与编排层**（1 个）：`sail-session`（`SessionManagerActor`、`ServerSessionFactory`、`ExtensionQueryPlanner`）。
- **SQL 与计划前端**（4 个）：`sail-sql-parser`、`sail-sql-macro`、`sail-sql-analyzer`、`sail-plan`。
- **逻辑与物理内核**（5 个）：`sail-logical-plan`、`sail-logical-optimizer`、`sail-physical-plan`、`sail-physical-optimizer`、`sail-function`。
- **分布式执行层**（2 个）：`sail-execution`、`sail-celeborn`。
- **湖仓与数据源层**（3 个）：`sail-data-source`、`sail-delta-lake`、`sail-iceberg`。
- **多 Catalog 层**（8 个）：`sail-catalog` 统一抽象，外加 `memory`、`system`、`glue`、`hms`、`iceberg`、`unity`、`onelake` 七大实现。
- **存储、缓存与 UDF**（3 个）：`sail-object-store`、`sail-cache`、`sail-python-udf`。
- **公共与基础设施**（10 个）：`sail-common`（轻量 Actor 框架、`spec` IR、`AppConfig`）、`sail-common-datafusion`、`sail-common-spark`、`sail-common-hms`、`sail-telemetry`（OpenTelemetry [开源云原生可观测性标准] + `fastrace`）、`sail-system-store`（内存与 `fjall` [Rust 嵌入式键值存储引擎] 磁盘后端）、`sail-thrift`、`sail-mimalloc`、`sail-build-scripts`、`sail-gold-test`。

在工程纪律上，LakeSail 在根目录 `[workspace.lints.clippy]`（Clippy 为 Rust 官方静态检查工具）将 `unwrap_used`、`expect_used`、`panic`（Rust 运行时不可恢复的线程崩溃）、`dbg_macro`、`todo` 全部设为 `deny`。这虽不能杜绝数组越界或第三方依赖（如 DataFusion / PyO3）内部的潜在 panic，但大幅减少了业务代码中的意外崩溃；同时 Tokio 运行时会捕获异步任务内的 panic（返回 `JoinError`）并转为 Spark 错误上报，避免单条异常查询轻易拖垮服务。

### 2. 三个决定命运的架构权衡

LakeSail 在立项之初做出了三个极富魄力的工程取舍：

1. **为什么押注 Spark Connect，而不是做 Spark 插件？**
   做插件可以立刻白嫖 Spark 十五年打磨的调度器、AQE 和血缘容错，但也永远被锁死在 JVM 的启动延迟、双内存池和 JNI 回退悬崖里。押注 Spark Connect 意味着必须亲手重写 SQL 解析器、优化器、调度器、Shuffle、Catalog 和数百个 Spark 函数，前期爬坡极陡；但一旦越过门槛，就彻底摆脱了 JVM 历史包袱，换来了 **单机秒启、内存减半、云原生 K8s 秒级弹性** 的代际红利。
2. **为什么站在 Apache DataFusion 的肩膀上，而不是从零造执行算子？**
   现代向量化查询引擎最耗费人力的部分，是 Parquet（大数据主流列式磁盘文件格式）编解码、SIMD 表达式求值、HashJoin/HashAggregate/Sort 算子以及完善的 Arrow 内存格式生态。Apache DataFusion 是 Rust 生态最成熟的模块化查询引擎内核，且天然提供 `AnalyzerRule`、`OptimizerRule`、`PhysicalOptimizerRule`、`ExtensionPlanner`、`ObjectStoreRegistry` 等全套扩展点。Sail 将 80% 的研发精力聚焦在 **Spark 语义对齐、分布式 Actor 调度、湖仓全算子化引擎、进程内零拷贝 Python UDF** 这些高壁垒差异化能力上，实现了极高的研发杠杆。
3. **为什么坚持同一套 Rust 代码覆盖单机到集群？**
   无论是数据科学家在笔记本上通过 `pip install pysail`（`sail-python` 编译的 Python 扩展模块 `cdylib` [供外部语言加载的动态链接库]）跑 `local` 模式，还是平台团队在 Kubernetes 上用独立 `sail` CLI（命令行工具）二进制部署成百上千个 Pod 跑 `kubernetes-cluster` 模式，底层复用的都是**完全相同的 Rust Crate 与执行语义**。甚至 `local-cluster` 模式还能在单进程内用多线程模拟完整的 Driver-Worker RPC 集群，让本地调试分布式 Bug 像调试单元测试一样简单。

### 3. 一个极巧的工程细节：独立二进制内嵌 Python 后的 `RUN_PYTHON` 戏法

当以独立 `sail` CLI 二进制分发并直接内嵌 CPython 时（`pip install pysail` 走宿主 Python 解释器，不涉及此问题），会立刻遇到一个隐蔽的操作系统级难题：Python 标准库里的 `multiprocessing` 等模块在派生子进程时，会读取 `sys.executable` 来启动新的 Python 解释器。而此时 `sys.executable` 指向的并不是 `/usr/bin/python3`，而是 `/usr/local/bin/sail` 自己！如果子进程启动后又去走 Sail 服务器启动逻辑，就会陷入无限递归或报错。

Sail 在 `sail-cli` 入口用了一个四两拨千斤的设计：
1. `sail` 进程启动的第一步（在单线程阶段、任何 Tokio 运行时和 CPython 初始化之前，以满足 Rust 2024 对 `unsafe std::env::set_var` 的并发安全要求），先检查环境变量 `RUN_PYTHON`；
2. 如果未设置（或不为 `true`，即首次正常启动），先将当前进程环境变量 `RUN_PYTHON` 设为 `true`，再初始化内嵌的 CPython 解释器，然后进入正常的 `sail spark server` / `flight server` / `worker` 路由；
3. 此后，任何由内嵌 Python 代码通过 `sys.executable` 派生出来的子进程，都会自动继承 `RUN_PYTHON=true`；子进程再次进入 `sail` 入口时，就会直接调用 `Py_Main()`，无缝伪装成一台标准的 Python 解释器。

同时，进程入口直接声明 `#[global_allocator] static GLOBAL: sail_mimalloc::MiMalloc`，用微软的 **mimalloc v3** 替换掉系统默认的 glibc（Linux 标准 C 运行库）`malloc`。在高频多线程并发分配/释放 Arrow `RecordBatch` 缓冲区的场景下，mimalloc 极低的锁竞争与优秀的跨线程释放性能，避免了 glibc 常见的内存碎片膨胀（操作系统常驻内存 RSS [Resident Set Size] 居高不下不归还操作系统）问题。

---

## 四、定量收益账本与适用边界

卸下 JVM 和 JNI 的包袱后，性能与成本收益可以用具体的基准测试数据来量化。

### 1. TPC-H 100GB（Parquet）定量对比

根据 LakeSail 官方博客发布的同硬件 TPC-H 100GB（Parquet 格式，Spark 与 Sail 均在同等计算资源下执行 22 条标准分析查询）公开对比数据，核心观测指标如下：

| 评测指标 | 原生 Apache Spark | LakeSail（Sail） | 改进幅度 |
| :--- | :--- | :--- | :--- |
| 22 条查询总耗时 | 534 秒 | 52 秒 | 约 **10.3 倍** 加速 |
| 峰值内存占用 | 72 GB | 26 GB | 降低约 **64%** |
| 磁盘写入/溢写量（含本地 Shuffle 写盘） | 115 GB | 0 GB | 彻底 **零落盘** |

> 注：原生 Spark 默认采用阻塞式本地磁盘 Shuffle，因此 115 GB 磁盘写入既包含必然发生的 Shuffle 写盘，也包含内存吃紧时的算子 Spill。

从架构原理推断，这组数字背后的收益来自三层叠加的复利效应：
1. **更紧凑的列式内存布局与零 GC 安全垫**：去掉 JVM 对象头与堆内冗余预留后，相同中间状态在 Rust + Arrow 连续内存中的驻留体积远低于 JVM。
2. **内存充裕带来零落盘**：单机模式下内存直通多线程、集群模式下默认走 **Pipelined + Arrow Flight** 内存流，免去了传统 Spark 的阻塞式本地 Shuffle 写盘与序列化。
3. **SIMD 向量化与低延迟规划**：DataFusion 向量化算子打满 CPU 吞吐，且纯 Rust 查询编译仅需毫秒级，消除了短查询的规划与调度尾延迟。

实际生产中的收益幅度高度依赖工作负载特征（I/O [磁盘或网络读写] 密集型扫描收益较小，CPU/Shuffle/Python UDF 密集型收益最大），建议在正式迁移前结合自身业务 SQL 做对照压测。

### 2. 理性评估适用边界

任何技术选型都不能只看跑分高光，必须看清真实生产边界：

- **最适合立刻落地的场景**：
  - 以 **PySpark DataFrame、Spark SQL** 为主体的批处理 ETL 与交互式 BI 分析（Parquet / Delta Lake / Apache Iceberg）；
  - 包含高频 **Pandas UDF / Arrow UDF / 特征工程推理** 的数据科学与 AI 预处理流水线；
  - 部署在 **Kubernetes** 上、希望通过秒级弹性扩缩和低内存密度大幅削减云账单的现代化数据平台；
  - 希望用同一份代码覆盖本地笔记本开发（`pysail`）与线上集群生产的团队。
- **当前暂不适合直接整库替换的场景**：
  - 重度依赖存量 **Scala/Java 自定义 UDF**、老旧 **RDD（弹性分布式数据集）算子** 或私有 **Hive SerDe（自定义序列化/反序列化插件）/ InputFormat JAR** 的历史作业（因为没有 JVM，无法直接加载 JAR 插件）；
  - 极度依赖成熟 **运行时 AQE 自动倾斜拆分** 的超大规模复杂 ETL（Sail 目前偏静态统计优化，运行时 AQE 仍在演进中，详见第 05 篇）；
  - 依赖复杂 **有状态 Structured Streaming（Spark 结构化流计算引擎）**（如长周期事件时间 Watermark [容忍乱序迟到数据的水位线]、RocksDB [嵌入式键值存储] 巨型状态聚合与精确一次检查点恢复）的核心实时链路。

---

## 五、本章小结与阅读导航

这一章我们算清了 LakeSail 的“总账”：
- Spark Connect gRPC/Protobuf 协议解耦了客户端与服务端，让“零修改 PySpark 代码 + 100% 纯 Rust 服务端”成为可能；
- 告别 JVM 与 JNI，同时消除了 GC 安全垫、双内存池博弈和算子回退悬崖，让 TPC-H 100GB 实现约 10 倍提速与 0 GB 溢写；
- Sail 用 40 个边界清晰的 Rust Crate、严格的零 `panic/unwrap` 工程纪律和 `mimalloc` 全局分配器，在 DataFusion 之上搭起了一座完整的云原生分布式湖仓引擎。

接下来在 [第 01 篇](01-spark-connect-and-sql-planning.md) 中，我们将深入查询编译的前半段：看看一条 PySpark DataFrame 链式调用和一条充满方言细节的 Spark SQL 字符串，是如何通过 `SparkConnectServer`、自研 `chumsky` 解析器和统一中间表示 `spec::Plan` 殊途同归，经过重名列隔离、Spark 隐式类型转换和 30 余条物理优化规则（含自研动态规划 `JoinReorder`），最终变成高效可执行物理计划的。
