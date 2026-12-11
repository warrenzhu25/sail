# 02 Actor 分布式调度与 Arrow Flight Shuffle：从单机多线程到 K8s 弹性集群与 Celeborn

Apache DataFusion 天生是一台极其强悍的 **单机多核向量化引擎**，但它自己并不知道怎么把一条大查询拆开、发到几十台机器上并行计算，并在节点之间高速交换数据。LakeSail 最核心的分布式架构创新，就藏在 `sail-execution` 与 `sail-celeborn` 这两层里：**用轻量级 Actor 模型做分布式调度，用可插拔的 Arrow Flight / 存储 / Celeborn 架构解决跨节点 Shuffle 难题**。

---

## 一、前置背景知识（零门槛）

在拆解 Sail 的调度器之前，先花两分钟掌握四个分布式计算引擎里的关键概念：**Actor 模型**、**流水线（Pipelined）与阻塞（Blocking）Shuffle**、**Arrow Flight**，以及 **Celeborn 远程 Shuffle 服务**（RSS）。

### 1. 什么是 Actor 并发模型？

写分布式调度器最容易掉进“多线程锁地狱”——调度器一边要接收用户的新任务，一边要处理几百个 Worker 的心跳，一边还要响应某个任务失败重试或扩容缩容。如果全部靠共享内存加互斥锁，很快就会死锁或状态错乱。

**Actor 模型** 的思路极其优雅：把系统里的每个角色（如调度中心、工作节点、任务执行器）都封装成一个独立的 **Actor**（演员）。每个 Actor 拥有自己的私有状态和一个收件箱（Mailbox），外界不能直接改它的变量，只能给它发异步消息；Actor 一次只处理一条消息。这样一来，状态变更天然串行、零数据竞争，而且给本机 Actor 发消息和跨网络给远端机器的 Actor 发消息，在代码逻辑上几乎完全一致。

### 2. Pipelined（流水线）Shuffle vs Blocking（阻塞）Shuffle

分布式计算中，当数据需要按 Key 重新洗牌（比如 `GROUP BY` 或 `JOIN`）时，上下游阶段（Stage）之间有两种衔接方式：
- **阻塞式 Shuffle**（Blocking）：上游把所有数据算完、按分区写到磁盘或远端存储里，等上游全部干完，下游才开始读取。优点是容错简单、内存占用低（不用同时跑上下游）；缺点是必须落盘，延迟高。
- **流水线 Shuffle**（Pipelined）：上下游同时启动，上游每算出一批数据（比如 8192 行），立刻通过网络推给下游实时消费，全程不落盘。优点是速度极快、零磁盘 IO；缺点是上下游绑在一起跑，一旦中间某个节点宕机，整条流水线都需要重试。

### 3. 什么是 Arrow Flight？

传统的 RPC 框架（如普通 REST 或未优化的 gRPC）在传输大数据表时，必须把内存里的数据一条条序列化成字节流，收到后再反序列化成对象，极其消耗 CPU。**Apache Arrow Flight** 是基于 gRPC 和 HTTP/2 的高性能列式数据传输协议：发送方直接把内存中连续排列的 **Arrow 列式数据块**（RecordBatch） 通过网络流式发出去，接收方直接映射到内存即可参与计算，几乎省掉了所有行式编解码开销。

### 4. 什么是 Celeborn 远程 Shuffle 服务（RSS）？

在云原生 Kubernetes 集群里，计算节点经常使用便宜的抢占式实例（Spot Instance），随时可能被回收，而且本地 SSD 磁盘空间很小。如果 Shuffle 文件都写在计算节点本地盘上，节点一缩容或宕机，Shuffle 数据就丢了，整个作业被迫重算。**Apache Celeborn**（Remote Shuffle Service） 把 Shuffle 数据彻底剥离出来，交给独立的远程存储集群托管：计算节点只管把数据异步推送给 Celeborn，下游直接从 Celeborn 拉取，从而实现 **计算节点完全无状态化**。

---

## 二、现有方案的痛点与竞品对比

传统 Spark 和混合加速器在分布式调度与 Shuffle 上各有局限，而 Sail 的设计针对云原生环境做了彻底重构：

| 对比维度 | 原生 Apache Spark | 混合加速器（Comet / Auron） | LakeSail（Sail） |
| :--- | :--- | :--- | :--- |
| 调度器架构 | JVM DAGScheduler + TaskScheduler | 复用 Spark 现有 JVM 调度器 | 纯 Rust 轻量级 Actor 系统（基于 Tokio） |
| Shuffle 执行模式 | 几乎全为 Blocking 落盘 Shuffle | 默认沿用 Blocking 落盘（列式格式） | 支持 Pipelined 内存流水线与 Blocking 混合调度 |
| 跨节点传输协议 | Netty + 行式/列式块拉取 | Netty + 原生列式块 | 原生 Arrow Flight gRPC（支持 LZ4 / Zstd） |
| 远程 Shuffle（RSS） | 需加载 Java Celeborn/Uniffle 插件 | 需通过 JNI 对接 Java RSS 客户端 | 纯 Rust 原生 Celeborn 客户端（`sail-celeborn`） |
| 集群弹性与部署 | 依赖 YARN 或较重的 K8s Operator | 同 Spark（JVM Pod 启动慢） | 原生 `kube-rs` 直连 K8s，秒级弹性扩缩 Worker |

---

## 三、核心设计原理与架构权衡

Sail 的分布式执行引擎由 **JobGraph 切分、Actor 集群协同、多后端 Shuffle 抽象** 三大支柱构成：

```text
                       DataFusion ExecutionPlan（完整物理计划）
                                          │
                                          ▼  [ JobGraph Planner ]
                  按 Shuffle 边界切分为 DAG Stage（标记 Pipelined / Blocking）
                                          │
                                          ▼  [ JobTopology ]
                  将 Pipelined 连通的 Stage 聚合成 TaskRegion（调度单元）
                                          │
        ┌─────────────────────────────────┴─────────────────────────────────┐
        ▼                                                                   ▼
  [ Sail Driver 进程 ]                                          [ Sail Worker 集群 ]
    DriverActor                                                   WorkerActor (每个 Pod/节点)
    ├─ JobScheduler（按 TaskRegion 推进）                         ├─ TaskRunnerActor（运行具体 Task）
    ├─ TaskAssigner（为任务匹配 Worker 槽位）                      ├─ PeerTracker（维护节点通信地址）
    ├─ WorkerPool（管理在线节点心跳与状态）                        └─ TaskStreamFactory（统一读写抽象）
    └─ WorkerScaler（按需驱动 Local 或 K8s 扩缩容）                        │
                                                       ┌───────────────────┼───────────────────┐
                                                       ▼                   ▼                   ▼
                                                [ Arrow Flight ]    [ Storage 落盘 ]    [ Celeborn RSS ]
                                                点对点流式内存传输    本地/对象存储文件    推模式远程 Shuffle 集群
```

这套设计里有四个极具巧思的工程决策：

1. **用 `WorkerManager` 统一单机多线程与 K8s 集群**
   在 Sail 眼里，单机模式和 Kubernetes 集群模式并不是两套代码。`WorkerManager` 抽象了两种实现：本地模式（`local`）直接在当前进程内用 Tokio 异步任务拉起轻量 Worker；集群模式（`kubernetes`）直接通过 Rust 的 `kube` 客户端调用 Kubernetes API 动态创建和销毁 Worker Pod。配合 `WorkerScaler`，当查询并发飙升时自动按需扩容，空闲后自动回收，实现真正的云原生弹性。
2. **用 TaskRegion 统一管理流水线与阻塞边界**
   Sail 的 `JobTopology` 会分析所有 Stage 之间的依赖关系：凡是通过 **Pipelined** 连接的上下游 Stage，会被自动打包成一个 **TaskRegion**，调度器会保证同一个 Region 里的所有任务同时获得计算槽位并一起启动，避免上下游互相死等；而遇到需要物化屏障的场景——比如 **RangeShuffle**（全局排序 `ORDER BY` 需要先采样算出分位点 `split_points`，再动态调整下游分区数）或配置了阻塞 Shuffle——系统会自动切开 Region，先跑完上游再启动下游。
3. **三套 Shuffle 后端自由切换，各司其职**
   通过 `TaskStreamFactory` 统一读写接口，Sail 支持在同一套计算引擎下无缝切换三种 Shuffle 后端：
   - **Flight 模式**（默认高性能）：Worker 之间直接建立多路 Arrow Flight gRPC 流（支持配置并发连接数、HTTP/2 流控窗口及 LZ4/Zstd 压缩），数据在内存里直接流向下一阶段，延迟最低。
   - **Storage 模式**（低内存兜底）：当集群资源紧张、无法同时运行上下游流水线时，将 Shuffle 数据分片写入本地盘或对象存储，用时间换内存稳定性。
   - **Celeborn 模式**（大规模云原生生产）：`sail-celeborn` 用纯 Rust 实现了 Apache Celeborn 协议（包括 Master 交互、心跳、软/硬分区切分 `Soft`/`Hard` Split Mode 和推送写入）。在 Blocking 阶段自动把 Shuffle 数据推向独立的 Celeborn 集群，让 Sail Worker 彻底成为无状态、可随时被云厂商回收的计算沙箱。
4. **纯异步运行时隔离控制面与计算面**
   Sail 在内部精心隔离了控制面与计算面的 Tokio 运行时资源，确保哪怕计算线程被繁重的 Hash Join 或 Parquet 解码跑满，Driver 与 Worker 之间的心跳、取消指令和状态汇报依然能够毫秒级响应，避免假死误判。

---

## 四、性能收益与适用边界

这套 Actor + Arrow Flight / Celeborn 架构带来了三个显著优势：
- **极致低延迟的交互与批处理**：在内存充足的场景下，Pipelined + Arrow Flight 让大量中小规模 Shuffle 实现了 **零落盘**（0 GB Spill），这也是 Sail 在 TPC-H 100GB 基准测试中比 Spark 快 10 倍的核心原因之一。
- **极低的资源碎片与启动成本**：纯 Rust Worker 二进制体积小、无 JVM 预热，在 Kubernetes 上几秒钟即可就绪接单，非常适合按需启停的 Serverless 数据平台。
- **架构演进弹性大**：借助纯 Rust Celeborn 客户端，Sail 已经具备向超大规模（数十 TB 级 Shuffle）平滑演进的存储底座。

同时，我们也要清醒地认识到它的 **适用边界**：
- **流水线模式的资源占用**：当一条 SQL 包含多层复杂 Join 且全部走 Pipelined 模式时，一个 TaskRegion 内的所有 Stage 需要同时占用 Worker 槽位；如果集群规模很小而并发分区数很高，可能出现槽位紧张，此时需要切换为 Blocking + Storage 或 Celeborn 模式。
- **极端高并发下的网络流控调优**：Arrow Flight 点对点全互联在成百上千个并发分区时，容易产生海量并发 TCP/HTTP2 连接（即经典的“小包风暴”），因此大规模集群强烈建议配合 Celeborn 远程 Shuffle 使用。

---

## 五、下一步看源码

理清了 Actor 调度、TaskRegion 和三种 Shuffle 后端的来龙去脉后，建议打开配套源码导读的第三章 [../study-guide/03-distributed-execution-and-shuffle.md](../study-guide/03-distributed-execution-and-shuffle.md)，顺着 `sail-execution` 与 `sail-celeborn` 亲眼看看 `DriverActor`、`JobGraph` 和 `TaskStreamFactory` 是如何协同运转的。
