# 02 Actor 分布式调度与三引擎 Shuffle：从单机 DataFusion 到 K8s 弹性集群

Apache DataFusion 天生是一台极其强悍的 **单机多核向量化引擎**，但它自己并不知道怎么把一条 PB（拍字节，1 PB = 1024 TB）级查询拆成几十个分布式阶段、派发给 Kubernetes 上的上百个 Pod 并行执行，更不知道如何在节点之间高速交换数以百 GB 计的中间数据。

LakeSail 最硬核的系统工程创新，就藏在 `sail-common` 的轻量级 Actor 框架、`sail-execution` 的分布式调度内核，以及 `sail-celeborn` 的纯 Rust 远程 Shuffle 客户端里：**在不魔改 DataFusion 核心的前提下，用不到 700 行的 Actor 框架驾驭分布式状态机，用 `JobGraph` + `TaskRegion` 统一流水线与阻塞调度，用 Arrow Flight / 对象存储 / Celeborn 三套可插拔 Shuffle 后端通吃从交互式低延迟到云原生超大规模的所有战场**。

---

## 一、前置背景知识：四个分布式引擎的核心概念

### 1. Actor 模型：为什么分布式调度器最怕“共享内存 + 互斥锁”？

写一个分布式调度器，同时要应付几十种异步事件：新查询提交、上百个 Worker 周期心跳、某个 Task（单个数据分区的最小执行任务）失败重试、Kubernetes Pod 拉起超时、下游拉流取消、用户发来停机信号……如果用传统多线程共享状态加 `Mutex`（互斥锁，同一时刻仅允许单线程访问） / `RwLock`，很快就会掉进两个深渊：
- **死锁地狱**：协程 A 拿着 WorkerPool 锁去查 JobScheduler，协程 B 拿着 JobScheduler 锁去通知 WorkerPool，系统瞬间卡死。
- **状态撕裂**：一个回调刚改完任务状态为成功，另一个超时定时器又把它标成失败，并发竞态极难复现。

**Actor 模型** 给出了极其干净的解药：系统里的每个独立角色（会话管理器、Driver 调度器、Worker 节点、任务执行器）都被封装成一个 **Actor**。每个 Actor 拥有：
- 完全私有的内部状态（外界无法直接访问，彻底零锁、零数据竞争）；
- 一个异步收件箱（Mailbox），外界只能通过发消息（Message）与它通信；
- 串行的消息循环——一次只处理一条消息，状态转移天然原子化。

### 2. Pipelined（流水线）Shuffle vs Blocking（阻塞）Shuffle

当分布式查询遇到 `GROUP BY`、`JOIN` 或 `ORDER BY` 需要按 Key 跨节点重新洗牌（Shuffle）时，上下游两个阶段（Stage）之间有两种衔接模式：
- **Blocking（阻塞式）Shuffle**：上游 Stage 必须把全部数据算完、按目标分区落盘（本地 SSD [固态硬盘]、对象存储或远程 Shuffle 服务）；等上游所有 Task 全部成功后，下游 Stage 才启动拉取数据。优点是容错粒度细、上下游不同时占计算槽位、天然可收集全局统计信息；缺点是存在磁盘/存储物化延迟。
- **Pipelined（流水线）Shuffle**：上下游 Stage **同时启动**，上游每攒够一小批列式数据（RecordBatch），立刻通过内存队列与网络流推给下游实时消费，全程零落盘。优点是延迟极低、吞吐拉满；缺点是上下游绑定占槽，且中途任一节点故障通常需要重跑整条流水线。

### 3. Arrow Flight：为什么比行式序列化 RPC 快？

传统分布式引擎传输中间数据时，往往要经历“内存对象 → 行式序列化成字节 → 网络发送 → 反序列化重建内存对象”的沉重 CPU 税。**Apache Arrow Flight** 本身也是基于 gRPC 与 HTTP/2（支持单连接多路复用的第二代超文本传输协议）的高性能列式流传输协议：发送方直接将内存中连续排列的 **Arrow 列式批次**（RecordBatch）按 Arrow IPC 帧发送，彻底省去行式对象编解码；无压缩时接收方在读出网络帧后可近零拷贝解码进入 SIMD 算子，而在 Sail 默认开启 `zstd` 压缩时，仅需一次高效列式解压拷贝即可参与计算。

### 4. Celeborn 远程 Shuffle 服务（RSS）：云原生 Spot 节点的救星

在 Kubernetes 云原生集群里，为了省钱（云厂商 Spot 价格通常比按需实例低 60%~90%），计算 Worker 经常跑在随时可能被云厂商回收的 **抢占式实例**（Spot / Preemptible Instance）上，而且容器本地盘很小。如果 Shuffle 文件写在 Worker 本地盘上，一旦某个 Worker 被回收或缩容，它上面存着的几十 GB 上游 Shuffle 数据瞬间蒸发，导致下游全军覆没、被迫从头重算。

**Apache Celeborn**（Remote Shuffle Service，RSS）把 Shuffle 存储从计算节点彻底剥离：上游 Worker 把分片数据以 **Push 模式** 异步推送到独立的 Celeborn 存储集群（按 Reduce [下游汇聚阶段] 分区聚合写入，可选开启双副本容错，默认关闭；读取时按需排序），下游直接从 Celeborn 拉取。计算 Worker 由此变成 **100% 无状态沙箱**，缩容或被抢占再也不会引发雪崩重算。

---

## 二、极简而硬核的 Actor 底座与三运行时隔离

### 1. 不到 700 行的自研 Actor 框架

Sail 没有引入沉重的第三方 Actor 框架，而是在 `sail-common/src/actor.rs` 里用约 680 行纯 Rust + Tokio 代码实现了一套专门为分布式查询引擎量身定制的 Actor 体系，包含四个精妙设计：

1. **有界背压邮箱（`BoundedMailbox`）与防循环死锁**：`Actor<Q = BoundedMailbox>` 默认使用容量仅为 `ACTOR_CHANNEL_SIZE = 8` 的有界通道（必要时可选 `UnboundedMailbox`）。容量小是有意为之——一旦某个 Actor 消费不过来，上游发送方会立刻感知到异步背压，避免消息在内存里无限堆积。为防止两个有界邮箱 Actor 互相 `send().await` 引发循环死锁，Sail 严格要求不在 `receive()` 内部同步等待对方回复，而是将跨 Actor 异步发送和远程 RPC 全部放进 `ctx.spawn(...)` 后台任务中执行。
2. **极简三段生命周期**：每个 Actor 只需实现三个异步方法：`start(&mut self, ctx)`（初始化资源）、`receive(&mut self, ctx, msg) -> ActorAction`（处理消息并返回 `Continue` 或 `Stop`）、`stop(self, ctx)`（优雅清理）。
3. **结构化并发与级联取消（`ActorContext`）**：每个 Actor 内部持有后台任务集合 `tasks: JoinSet<()>` 和子系统 `children: ActorSystem`。规则极其严苛：**绝不在 `receive()` 里直接做阻塞 I/O 或长耗时 RPC**，而是通过 `ctx.spawn(fut)` 丢给后台任务，完成后再发一条回调消息给自己。当父 Actor 停止或 Drop 时，所有派生的后台任务和子 Actor 会自动级联取消并干净回收，彻底杜绝孤儿协程泄漏。
4. **全链路自动追踪（`SpanAssociation`）**：所有发往邮箱的消息都被 `MessageEnvelope<M>` 包裹，要求消息实现 `SpanAssociation`，跨异步通道自动透传 `fastrace::SpanContext`。一条 SQL 从客户端 gRPC 进入 `SessionManagerActor`，流经 `DriverActor`、`WorkerActor` 到 `TaskRunnerActor`，在 OpenTelemetry 链路追踪图里会自动串联成一棵完整的父子 Span（单个操作的时间跨度单元）树。

### 2. 三套隔离的 Tokio 运行时

在异步 Rust 引擎里，一个常见致命事故是：重型 CPU 计算（如 Parquet 解压、HashJoin 探查）把所有 Tokio 线程占满，导致网络心跳发不出去、Driver 误判 Worker 宕机而把正常节点踢出集群。

Sail 通过 `RuntimeHandle` 强制隔离了三类调度域：
- **`primary`（控制面运行时）**：专跑 Actor 事件循环、心跳探测、取消指令和流查询控制命令，保证哪怕计算 CPU 打到 100%，控制面依然毫秒级响应；
- **`compute`（计算面运行时）**：专跑 DataFusion 物理算子、Hash/Sort/Aggregate 向量化计算与流式数据拉取；
- **`io`（存储 I/O 运行时）**：配合 `RuntimeAwareObjectStore` 专跑 S3/GCS/Azure/HDFS（Hadoop 分布式文件系统）等远程对象存储网络读写。

整个分布式集群由此组织成一棵层次分明的 Actor 树：

```text
  [ Driver 进程 ]
  SessionManagerActor
    +-- DriverActor (每个 Session 独立一个实例)
          |-- TaskRunnerActor       (Driver 本地执行单分区/采样)
          |-- LifecycleManagerActor (可选, 对接 Celeborn Master)
          +-- ShuffleClientActor    (可选, Driver 拉取 Celeborn 结果)

  [ Worker 进程 (每个 K8s Pod 或本地 Worker 一个) ]
  WorkerActor
    |-- TaskRunnerActor    (反序列化 ExecutionPlan 并执行分区任务)
    |-- PeerTracker (内部状态结构体, 维护其他 Worker 最新通信地址)
    +-- ShuffleClientActor (可选, 直连 Celeborn Worker 推/拉数据)
```

---

## 三、从单机 `ExecutionPlan` 到分布式 `JobGraph` 与 `TaskRegion`

这是整个分布式执行引擎最核心的算法层：如何把第 01 篇产出的单机 DataFusion 物理计划树，全自动切分成可在集群并行执行的 DAG（有向无环图，表达计算阶段间的依赖关系）？

### 1. Stage 切分与 Shuffle 算子注入

`JobGraph` 自底向上遍历单机 `ExecutionPlan` 树，每当遇到需要**跨节点重分布数据**或**全局同步**的算子边界时，就在此处“剪一刀”，拆出上游和下游两个 `Stage`：

- **典型切分边界**：`RepartitionExec`（Hash / Round-Robin 重分区）、`CoalescePartitionsExec`（多分区汇聚到单分区）、`CollectLeft` 模式的 `HashJoinExec`（小表广播）、`CrossJoinExec`（笛卡尔积广播）、`BarrierExec`（写后读同步屏障）以及 `RangeRepartitionExec`（全局排序区间重分区）。
- **注入读写胶水算子**：
  - 在上游 Stage 的顶部挂载 **`ShuffleWriteExec`**，按 `ShufflePartitioning` 规则把上游产出的数据路由分发到对应的下游 `Channel`；
  - 在下游 Stage 的底部挂载 **`StageInputExec`**（占位符）；等到 Driver 真正把任务派发给 Worker 时，再结合上游实际落地的 Worker 地址或存储路径，动态替换成具体的 **`ShuffleReadExec`**。

每个 `Stage` 包含若干个并行 `partition`（分区）；某个分区的每一次执行叫一个 `Task`；如果失败重试，则递增 `Attempt` 编号；每个 Task 的输出按目标分区拆成多个 `Channel`。

### 2. 动态区间 Shuffle（`RangeShuffle`）：破解全局 `ORDER BY` 难题

在分布式 `ORDER BY` 或 `repartitionByRange` 中，数据必须按值域范围有序分配给各个分区（比如分区 0 放 `0~100`，分区 1 放 `101~200`）。问题在于：**编译期根本不知道数据的值域分布，万一数据严重偏斜怎么办**？

Sail 在 `JobGraph` 里原生设计了 **`RangeShuffle`** 运行时动态改写机制：
1. **水塘采样阶段**：上游 Stage 执行 `RangePartitionSampleExec`，对每个分区按水塘采样（Reservoir Sampling，流式均匀抽取固定大小样本的经典算法）抽取代表性样本；
2. **Driver 算切分点**：所有样本汇聚到 Driver 本地的一个 `split_points` Stage，排序并计算出等频分位点（`split_points`）以及合理的最终分区数；
3. **动态重塑下游拓扑**：Driver 拿到 `split_points` 后，调用 **`JobGraph::resize_range_shuffle(shuffle, partitions)`**，在运行时动态改写 Writer Stage 及所有下游 Stage 的分区数与 Channel 拓扑，随后才解锁下游 Stage 进入调度队列。

这套机制不仅完美解决了全局排序的分布均衡问题，也为未来演进出通用运行时 AQE（自适应查询执行）埋下了关键骨架。

### 3. `JobTopology` 与 `TaskRegion`：防死锁的原子调度单元

切出 Stage 之后，调度器面临一个经典分布式死锁陷阱：假设 Stage 0 和 Stage 1 之间是 **Pipelined（流水线）** 连接，各自需要 8 个任务槽位，但集群当前只剩 8 个空闲槽位。如果调度器天真地先把 Stage 0 的 8 个任务全派上去跑满槽位，Stage 0 很快就会把内存缓冲区写满、停下来等 Stage 1 来读；而 Stage 1 因为抢不到槽位永远起不来——**死锁**！

Sail 的 `JobTopology`（`driver/job_scheduler/topology.rs`）用 **`TaskRegionTopology`** 优雅根治了这个问题，算法分三步：

1. **构建流水线无向连通分量**：遍历所有 Stage 依赖边。凡是上游输出模式为 `OutputMode::Pipelined` **且** 不跨越 `RangeShuffle` 切分点屏障（`!reads_after_range_split_points`）的边，都视为流水线强耦合边，通过 BFS（广度优先搜索）找出所有连通分量（Component）。遇到 Blocking 边或 `RangeShuffle` 屏障时，自然断开成不同的上游/下游分量。
2. **判断分量内是否全为 `Forward`（一对一前向）连接**：
   - **情况 A（全为 Forward 一对一）**：如果分量内所有 Stage 分区数相同且分区 `p` 只消费上游分区 `p`（例如连续的窄依赖流水线），则按分区切片，把分量拆成 `P` 个彼此独立的 `TaskRegion`（每个 Region 仅包含同一分区 `p` 的各 Stage 任务）。这样哪怕集群只剩 **`S` 个空闲槽位**（`S` 为分量内 Stage 数），就能先跑完一个分区的全链路！
   - **情况 B（包含 All-to-All Shuffle 宽依赖）**：例如 Hash 重分区或 Broadcast 连接，所有分区互相依赖，因此把该连通分量内所有 Stage 的所有分区打包成 **唯一一个原子 `TaskRegion`**。
3. **成组调度边界**：`JobScheduler` 以 `TaskRegion` 为最小就绪与扩容单位——只有当依赖的上游 Region 全部完成时，才启动当前 Region 并协调槽位，从而**消除了部分槽位分配导致的上下游互等死锁**。需注意：如果单个 `TaskRegion` 所需的任务总数超过了集群上限（`worker_max_count × worker_task_slots`），任务会因容量不足而长期排队饥饿，此时必须调高上限、降低并行度，或改用 Blocking Shuffle（Storage/Celeborn）。

```text
  示例: 含 Broadcast Join + 全局 ORDER BY 的 JobGraph 切分

  [Stage 0: 扫描小表 users] (2 分区) --(Pipelined Broadcast)-+
                                                             v
  [Stage 1: 扫描 orders + HashJoin + 采样] (8 分区) <--------+
     |  (Stage 0 与 Stage 1 合并为 TaskRegion A: 共 10 个 Task)
     +--(样本流, Blocking)---> [Stage 2: Driver 算 split_points]
     |                         (1 分区 -> Region B)
     |                              |
     | (数据流, 暂存于上游          v (resize_range_shuffle
     |  LocalStream/Storage)        动态确定下游分区数, 如 8)
     +----------------------------> [Stage 3: 区间重分区 + 排序]
                                    (8 分区 -> TaskRegion C)
```

### 4. 跨节点物理计划序列化

单机 `ExecutionPlan` 是内存里的 Rust Trait 对象，无法直接跨网络发给远端 Worker。Sail 在 `sail-execution/src/proto/` 中扩展了 `datafusion-proto`，为全部自定义物理算子（`ShuffleWriteExec`、`ShuffleReadExec`、`RangeRepartitionExec`、Delta/Iceberg 算子、Python UDF 算子、`BarrierExec` 等）编写了 Protobuf 编解码器。Driver 把每个 Stage 的计划树编码为紧凑字节流，随任务派发 RPC 发给 Worker，Worker 侧再瞬间还原为可执行的 DataFusion 算子树。

---

## 四、Driver 与 Worker 集群协同：从单机多线程到 K8s 秒级弹性

### 1. `DriverActor` 的四大纯状态机模块

在 `DriverActor` 内部，调度逻辑被拆成了四个高内聚、低耦合的纯状态机模块，全部由 Actor 主循环串行驱动：

1. **`JobScheduler`**：持有所有活跃作业的 `JobGraph` 与 `JobTopology`，追踪每个 `TaskRegion`、`Stage` 和 `Task` 的状态迁移（Pending → Scheduled → Running → Succeeded / Failed）。当上游 Region 结束或 `RangeShuffle` 算出切分点时，立刻解锁下游待调度任务。
2. **`TaskAssigner`**：将就绪的 Task 匹配到空闲的 Worker Slot（默认每个 Worker 提供 `cluster.worker_task_slots = 8` 个槽位），同时处理任务失败重试（默认最多 `cluster.task_max_attempts = 3` 次）、超时检测（`cluster.task_launch_timeout_secs = 120` 秒）与故障节点规避。
3. **`WorkerPool` 与 `WorkerManager`**：统一管理 Worker 的注册、周期心跳（默认每 10 秒一次、120 秒超时失联）和优雅下线。底层通过 `WorkerManager` Trait 抹平了本地与云原生的差异：
   - **`LocalWorkerManager`**（`local-cluster` 模式）：在当前进程内直接用 Tokio 异步任务拉起多个 `WorkerActor`，走真实 RPC 和 Shuffle 协议，零运维即可在笔记本上复现并验证全套分布式行为；
   - **`KubernetesWorkerManager`**（`kubernetes-cluster` 模式）：直接通过 Rust 的 `kube` + `k8s-openapi` 客户端调用 Kubernetes API，按配置的镜像（`kubernetes.image`）、ServiceAccount（K8s 供 Pod 访问集群 API 的服务账号）与自定义 `PodTemplateSpec`（`kubernetes.worker_pod_template`）动态创建和清理 Worker Pod，并在同一命名空间内绑定 Driver Pod 的 `ownerReferences`（K8s 资源属主引用，父删子随）——当 Driver Pod 对象被删除时，Kubernetes 垃圾回收器会自动清理关联的 Worker Pod。
4. **`WorkerScaler`**：实时观测待调度 Task 积压量与活跃槽位利用率，在 `cluster.worker_initial_count`（默认 4）与 `cluster.worker_max_count`（默认 `0` 表示不设上限）之间按需触发扩容；当 Worker 连续空闲超过 `cluster.worker_max_idle_time_secs`（默认 60 秒）时自动缩容销毁，大幅削减云上闲置算力账单。需注意：虽然 Rust 进程自身启动仅需毫秒级，但在 K8s 上扩容仍需承担正常的 Pod 调度与镜像拉取耗时（通常数秒到数十秒，建议镜像预热）。此外，生产跨节点通信与临时凭证传输可开启 `cluster.enable_tls = true` 保护控制面与 Shuffle 链路。

### 2. `WorkerActor` 与 `TaskRunnerActor` 执行闭环

每个 Worker 节点启动后，运行流程极度简洁：
1. `WorkerActor` 通过 `DriverClientSet`（带可配置固定/指数退避 RPC 重试策略）向 Driver 注册自身监听地址与 Slot 数量，同时注册指标上报通道，定期把 Worker 侧的 OpenTelemetry 指标回传给 Driver 汇总；
2. 收到 Driver 派发的 Task 后，创建或复用子 Actor **`TaskRunnerActor`**，反序列化物理计划，将 `StageInputExec` 绑定为对应 Shuffle 后端的 `ShuffleReadExec`，随后在 `compute` 运行时上驱动 DataFusion 异步流执行；
3. `PeerTracker` 动态缓存集群内其他 Worker 的外部地址，供 Arrow Flight 点对点拉流使用；
4. 任务执行成功、失败或被取消时，实时向 Driver 汇报状态与输出 Channel 元信息，触发下游流消费或故障重试。

---

## 五、三套可插拔 Shuffle 后端的深度拆解与定量对比

通过 `ShuffleBackendKind` 统一抽象，Sail 允许运维人员只需改一个环境变量 `SAIL_CLUSTER__SHUFFLE_BACKEND__TYPE`，就能在三套截然不同的 Shuffle 引擎之间无缝切换：

```text
                    ShuffleWriteExec (Task 输出)
                                |
      +-------------------------+-------------------------+
      v                         v                         v
 [1] Flight (默认)        [2] Storage               [3] Celeborn
  Pipelined 内存流         Blocking 对象存储         Blocking 推模式
  LocalStreamManager       StorageStreamManager      ShuffleClient
  TaskStreamFlightServer   写 Arrow IPC 到 S3/GCS    PushData 到 RSS
  DoGet(Ticket) 直拉       单文件上限 128 MiB        Driver 托管 Master
  零落盘, 极低延迟         Worker 无状态, 抗抢占     TB 级大 Shuffle
```

### 1. Flight 模式（默认高性能）：内存流控与 HTTP/2 防饿死细节

Flight 模式是 Sail 在内存充裕批处理场景下实现零落盘低延迟的核心。其内部链路包含 **三层精巧保护**（需注意 Flight 后端本身**不支持磁盘溢写**，所有中间流均驻留内存）：

- **定位票据 `TaskStreamTicket`**：上游 Task 产出的数据先经 `ShuffleBuffer` 和 `ShuffleCompact` 合并成合适大小的列式批次（避免把成千上万个只有几行的碎批次直接发上网络），写入本机 `LocalStreamManager`。下游 `TaskStreamFlightClient` 携带编码了 `(job_id, stage, partition, attempt, channel, release)` 的 `TaskStreamTicket` 向源 Worker 的 `TaskStreamFlightServer` 发起标准 Arrow Flight `DoGet` 请求，以流式拉取（默认启用 `zstd` 压缩，也可选 `lz4` [极速轻量压缩算法] 或 `none`）。当 `release = true` 且只有一个消费者时，数据被消费后立即释放内存。
- **精细化内存背压与死锁逃生阀**：如果上游产得比下游快，内存里的未消费数据会越积越多。Sail 通过三个核心参数实施尽力而为的（best-effort）内存防线：
  - `cluster.task_stream_memory_limit`（默认 `0`）：设为 `0` 时自动取当前容器内存上限（Linux cgroup [内核级容器资源配额隔离机制] limit）或物理机内存的 **1/3** 作为本 Worker 所有任务流的内存红线；
  - `cluster.shuffle_write_buffer_size`（默认 **32 MiB** = `33554432` 字节）：即便总内存触达红线，每个 Task 依然被允许保有 32 MiB 的保底输出额度，防止所有任务因互相卡死而彻底停摆；超过后上游挂起等待下游消费。
  - **死锁逃生阀**：若某个 Task 在内存红线处苦等超过 `cluster.task_stream_stall_timeout_secs`（默认 **300 秒**）仍无消费者取走数据（同时它还有下游读不到数据），说明发生了极端依赖死锁，该 Task 会打一条警告日志并**解除该任务的内存上限**强行推进——这意味着背压防 OOM 是尽力而为的，遇到超大阻塞边或极端死锁时仍存在触发 OOM 的风险。
- **HTTP/2 窗口防队头阻塞**：在同一个 HTTP/2 TCP（传输控制协议）连接上复用多条 Flight 流时，如果共享连接接收窗口太小，几条暂时没被下游读取的流就能把连接窗口吃光，导致同连接上其他活跃流全部饿死（即队头阻塞）！因此 Sail 默认把 `cluster.shuffle_backend.flight.initial_connection_window_size` 直接拉满到 HTTP/2 协议允许的最大值 **`2147483647`（约 2 GiB）**，并支持通过 `flight.connection_count` 为每对 Worker 之间建立多条并行 HTTP/2 连接做轮询分发。需注意接收侧已到达但尚未被下游消费的在途网络缓冲不受 `task_stream_memory_limit` 约束，因此也应纳入 Worker 内存余量考量。

> **注意区分 Sail 里的两个 Flight**：`sail-flight` 中的 `SailFlightSqlService` 是面向外部 BI/JDBC/ADBC（Arrow Database Connectivity，基于 Arrow 的数据库连接标准）客户端的 **SQL 前端接入服务**；而 `sail-execution` 中的 `TaskStreamFlightServer` 是集群内部 Worker 之间高速倒腾中间数据的 **Shuffle 传输通道**。

### 2. Storage 模式（无外部依赖的云原生兜底）

当集群运行在廉价 Spot 节点上、没有部署独立 Celeborn 集群，或者某个超大查询的流水线并发分区数远超集群内存时，可以切换为 `storage` 模式：
- `StorageStreamManager` 在上游完成时将每个分区的 Shuffle 数据压缩写成标准 Arrow IPC 文件（默认 `zstd` 压缩、单文件上限 `max_file_size = 128 MiB`）存入共享对象存储（`cluster.shuffle_backend.storage.path`，如 `s3://bucket/sail-shuffle/`）；
- 上下游退化为 Blocking 屏障，上游全部落盘后再释放槽位给下游按路径并行读取。
- 优势是 **零额外运维组件**，只要已有 S3/GCS/HDFS 就能跑，且 Worker 随时宕机不丢已完成的 Shuffle；代价是多了对象存储的读写延迟与 API 费用。

### 3. Celeborn 模式（超大规模生产首选）：纯 Rust 原生客户端

对于中间 Shuffle 达到数百 GB 甚至数十 TB 的重型数仓作业，Arrow Flight 点对点全互联会产生 `M × N` 条并发逻辑流（例如 200 个 Map [上游生产] 分区 × 200 个 Reduce 分区 = 40,000 条 Shuffle 流），即便复用连接，内存缓冲与小包调度压力依然巨大。

Sail 在 `sail-celeborn` 中用 **100% 纯 Rust** 原生实现了 Apache Celeborn 通信协议（彻底无需 JVM 客户端）：
- **主从协同架构**：`DriverActor` 内部挂载 `LifecycleManagerActor`，集中与 Celeborn Master（支持配置多个 `master_endpoints` 实现 Master HA）通信，负责申请 Shuffle Slot、维护应用心跳（默认 10 秒）以及处理分区切分协调；各 `WorkerActor` 上只挂载轻量的 `RemoteLifecycleManager`（通过 Driver gRPC 转发控制请求）和 `ShuffleClientActor`（直连 Celeborn Worker 进行高吞吐 `PushData` 和 `FetchChunk`）。
- **默认 LZ4 压缩与分区自动切分**：Push 批次默认采用高吞吐 `lz4` 压缩（也可选 `zstd(level)`）。当单个 Shuffle 分区写入量超过 `partition_split_threshold`（默认 **1 GiB**）时，Celeborn Worker 会触发分区切分，避免单文件过大或磁盘热点；支持两种切分策略：
  - `soft`（默认）：允许当前跨越阈值的批次先写入旧分区，下一批再切到新 Epoch（分区切分后的逻辑代际编号），延迟更低；
  - `hard`：立刻拒绝当前批次并重试写入新 Epoch，严格控制单分片体积上限。

### 三套 Shuffle 后端选型决策表

| 对比维度 | Flight（默认） | Storage（对象存储） | Celeborn（RSS） |
| :--- | :--- | :--- | :--- |
| 调度模式 | Pipelined 流水线为主 | Blocking 阻塞 | Blocking 阻塞 |
| Shuffle 数据落点 | Worker 内存队列 | S3 / GCS / HDFS 文件 | 独立 Celeborn 集群 |
| 延迟与吞吐 | 极致低延迟（零落盘） | 中等（受对象存储 RTT [网络往返延迟] 限制） | 高吞吐、低尾延迟 |
| 最佳 Shuffle 规模 | MB 级 ~ 数十 GB 级 | 数十 GB ~ 数百 GB（无 RSS 时） | 数百 GB ~ 数十 TB 级 |
| 抗 Spot 节点抢占能力 | 弱（节点挂则重跑 Region） | 强（已完成 Stage 不丢） | 强（Worker 无状态；开启副本后极强） |
| 额外运维成本 | 零 | 零（复用现有对象存储） | 需运维 Celeborn 集群 |

---

## 六、定量直觉：并发槽位与网络流规模怎么算？

理解了 `TaskRegion` 和 Shuffle 后，我们可以用两道简单的算术题，提前看清分布式调度里的资源账：

1. **Pipelined 槽位占用账**：
   假设集群有 4 个 Worker，每个 Worker `worker_task_slots = 8`，总计 **32 个槽位**。如果一条 SQL 包含 3 个通过 Hash Join 串联的 Pipelined Stage，且 `execution.default_parallelism = 16`，那么这 3 个 Stage 会被打包进同一个 `TaskRegion`，总共需要 `3 × 16 = 48` 个任务。若总槽位只有 32，虽然 `WorkerScaler` 会尝试扩容 Worker，但如果设置了 `worker_max_count = 4`（锁死上限），这个 48 任务的 Region 就会因为凑不齐并发槽位而出现排队等待甚至阻塞。此时要么调高 `worker_max_count`，要么降低 `default_parallelism` 到 8（`3 × 8 = 24 ≤ 32`），要么切换到 Blocking 模式（Storage/Celeborn）让每个 Stage 逐个复用全部 32 个槽位！
2. **Flight 内存预算账**：
   假设单个 Worker Pod 分配 16 GiB 内存，运行 `worker_task_slots = 8` 个并发 Task：
   - `task_stream_memory_limit` 自动取 `16 GiB ÷ 3 ≈ 5.33 GiB`；
   - 8 个 Task 各自的保底写缓冲总计 `8 × 32 MiB = 256 MiB`（极端情况下与总红线叠加约 `5.58 GiB`，若触发 300 秒逃生阀则可能进一步突破）；
   - 剩余约 10 GiB 留给 DataFusion 的 HashJoin/聚合表、Parquet 解码、网络接收缓冲和进程基础开销，结构相对稳健。

---

## 七、本章小结与阅读导航

这一章我们把 LakeSail 如何把单机 DataFusion 变成云原生分布式引擎的核心机密完全拆解了：
- **Actor 底座**：不到 700 行的有界邮箱 Actor 框架 + 结构化并发级联取消 + `fastrace` 链路透传 + `primary`/`compute`/`io` 三运行时隔离。
- **拓扑规划**：`JobGraph` 自动按 Shuffle 边界切分 Stage，原生支持运行时动态采样改写的 `RangeShuffle`；`JobTopology` 用 `TaskRegion` 精准切分窄依赖流水线与宽依赖成组调度，杜绝流水线死锁。
- **弹性调度与三引擎 Shuffle**：`DriverActor` 四大状态机配合 Local / K8s `WorkerManager` 实现秒级弹性；Arrow Flight（零落盘极致延迟）、Storage（零运维无状态兜底）与纯 Rust Celeborn（TB 级超大规模）三套后端按需切换。

解决完分布式调度与节点间高速数据传输后，PySpark 世界里还有最后一只拖垮无数作业的“拦路虎”——Python UDF。下一章 [第 03 篇](03-python-udf-and-zero-copy-arrow.md)，我们将深入 `sail-python-udf`，看看 Sail 如何把 CPython 直接请进 Rust Worker 进程内部，用 Arrow C Data Interface 零拷贝和 `PyMapStream` 彻底终结延续十年的跨进程序列化噩梦，并直面 CPython GIL 并发限制的工程破局之道。
