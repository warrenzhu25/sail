# 第 04 篇：分布式执行核心——Actor 框架、Driver/Worker、Flight 与 Celeborn

> Apache DataFusion 本身是单机多线程引擎，Sail 如何在不魔改 DataFusion 内核的前提下，把它扩展成支持 Local Cluster 与 Kubernetes 集群的分布式引擎？本篇深入 `sail-common/src/actor.rs`、`sail-execution`、`sail-flight` 与 `sail-celeborn`。

---

## 1. 极简而优雅的 Actor 框架：`sail-common/src/actor.rs`

分布式调度系统充满异步事件（心跳、任务状态回调、Worker 上下线、Shuffle 完成通知、优雅停机）。如果用满屏的 `Arc<Mutex<State>>`，极易产生死锁与状态竞态。Sail 在 `crates/sail-common/src/actor.rs` 中仅用 680 行代码就写出了一个与 Tokio 深度融合的轻量级 Actor 框架：

- **核心抽象 `Actor<Q = BoundedMailbox>`**：
  - 支持 `BoundedMailbox`（默认容量 `ACTOR_CHANNEL_SIZE = 8`，自带背压）与 `UnboundedMailbox`；
  - 生命周期只有 3 个异步方法：`start(&mut self, ctx)`、`receive(&mut self, ctx, msg) -> ActorAction`（返回 `Continue` 或 `Stop`）、`stop(self, ctx)`。
- **结构化并发与级联清理 `ActorContext`**：
  - 持有 `tasks: JoinSet<()>` 与 `children: ActorSystem`；
  - 当 Actor 需要在不阻塞事件循环的前提下做耗时 I/O 时，调用 `ctx.spawn(fut)`；当父 Actor 退出或 Drop 时，所有派生的后台任务与子 Actor 会自动被取消和回收。
- **原生分布式链路追踪**：消息外层包裹 `MessageEnvelope<M>`，要求 `Message: SpanAssociation`，自动跨异步通道传递 `fastrace::SpanContext`，让一条 SQL 从 gRPC 到 Driver 再到 Worker 的全链路耗时在 OpenTelemetry 中一目了然。

整个 Sail 集群就是一棵清晰的 Actor 树：

```text
SessionManagerActor (crates/sail-session)
   └── DriverActor (每 Session 一个, crates/sail-execution/src/driver/)
         ├── TaskRunnerActor (Driver 本地执行单分区/收集阶段)
         ├── LifecycleManagerActor (可选, Celeborn 模式下管理 Shuffle 生命周期)
         └── ShuffleClientActor (可选, Celeborn 客户端)

WorkerActor (每 Worker 进程一个, crates/sail-execution/src/worker/)
   ├── TaskRunnerActor (真正执行 DataFusion ExecutionPlan 分区)
   ├── PeerTracker (跟踪集群内其他 Worker 地址)
   └── ShuffleClientActor (可选, Celeborn 客户端)
```

---

## 2. 从单机 `ExecutionPlan` 到分布式 `JobGraph`

当 `JobService` 收到物理计划并在集群模式下运行时，核心转换发生在 `crates/sail-execution/src/job_graph/mod.rs` 与 `planner.rs`。

**`JobGraph`** 将一棵单机 DataFusion 物理计划树切割成拓扑有序的多个 **`Stage`**（每个 Stage 包含若干个 `partition`，每个 partition 的一次运行就是一个 `Task` 及若干重试 `Attempt`，Task 输出按路由拆分为多个 `Channel`）：

1. **Stage 切分边界**：遇到需要跨节点重分布数据的算子（如 `RepartitionExec`、`CoalescePartitionsExec`、`CollectLeft` 的 `HashJoinExec`、`CrossJoinExec`、`BarrierExec`、`RangeRepartitionExec` 等），`JobGraph` 在此处“剪开”计划树：
   - 上游 Stage 顶部插入 **`ShuffleWriteExec`**（`crates/sail-execution/src/plan/shuffle_write.rs`），按 `ShufflePartitioning` 把数据路由写入下游 Channel；
   - 下游 Stage 底部插入 **`StageInputExec`**（`crates/sail-execution/src/plan/stage_input.rs`），在实际派发任务时替换为具体的 **`ShuffleReadExec`**（`crates/sail-execution/src/plan/shuffle_read.rs`）。
2. **动态区间 Shuffle**（`RangeShuffle`）：对于 `ORDER BY` 或 `repartitionByRange`，切分点在编译期是未知的。`JobGraph` 专门维护了 `range_shuffles: Vec<RangeShuffle>`：
   - 先由上游采样 Stage 算出样本，再在 Driver 本地运行 `split_points` Stage 确定区间切分点与最终分区数；
   - 随后 Driver 调用 `JobGraph::resize_range_shuffle(shuffle, partitions)` 动态调整 writer Stage 及其所有下游 Stage 的 Channel 与分区数，再解锁下游 Stage 调度。
3. **跨节点物理计划序列化**：`crates/sail-execution/src/proto/`（`codec.rs`、`encode.rs`、`decode.rs`、`converter.rs`）基于 `datafusion-proto` 扩展了自定义编解码器，把 Sail 所有自定义物理算子（包括 Delta/Iceberg/Python UDF/Shuffle 节点）序列化为 Protobuf 字节流，随任务定义发给远程 Worker。

---

## 3. Driver 与 Worker 的调度协作

### Driver 侧四大组件

在 `crates/sail-execution/src/driver/actor/core.rs` 中，`DriverActor` 内部组合了四个职责纯粹的状态机模块：
- **`JobScheduler`**（`driver/job_scheduler/`）：维护所有 Job 的 Stage 拓扑图、依赖就绪状态（`topology.rs`）与 `RangeShuffle` 屏障，决定哪些 Task 可以进入可调度队列；
- **`TaskAssigner`**（`driver/task_assigner/`）：将待执行 Task 分配给空闲的 Worker Slot（考虑本地性、重试次数与失败隔离）；
- **`WorkerPool`**（`driver/worker_pool/`）：管理 Worker 生命周期（启动、注册、心跳、下线），底层通过 `WorkerManager` Trait 抽象两种部署模式：
  - `LocalWorkerManager`（`worker_manager/local.rs`）：在本机以独立 Tokio Task 或进程启动多个 Worker，零运维体验分布式；
  - `KubernetesWorkerManager`（`worker_manager/kubernetes.rs`）：直接通过 `kube` + `k8s-openapi` 动态创建和回收 Worker Pod。
- **`WorkerScaler`**（`driver/worker_scaler/`）：根据积压任务量动态决定扩容或缩容 Worker 数量。

### Worker 侧执行闭环

`WorkerActor`（`crates/sail-execution/src/worker/actor/core.rs`）启动后：
1. 通过 `DriverClientSet` 连接 Driver 注册自身地址与 Slot 容量，并注入 `set_metric_sender` 把 Worker 侧的 OpenTelemetry 指标周期性回传给 Driver；
2. 收到 Driver 派发的任务后，交由子 Actor **`TaskRunnerActor`**（`crates/sail-execution/src/task_runner/`）反序列化物理计划并在 Worker 的 `SessionContext` 中驱动 DataFusion 异步流执行；
3. 执行状态（Running / Succeeded / Failed）与输出流定位信息实时上报 Driver，Driver 随之解锁下游 Stage 或触发失败重试。

---

## 4. 三套 Shuffle 后端与 Arrow Flight 双重角色

Sail 在 `crates/sail-execution/src/shuffle.rs` 中抽象了 **`ShuffleBackendKind`**，支持三种可插拔的 Shuffle 传输后端：

```text
ShuffleWriteExec (Task 输出)
       |
       +---> [1] Flight 模式 (默认)
       |         LocalStreamManager (内存队列 + 溢写)
       |         下游通过 TaskStreamFlightClient --(Arrow Flight DoGet + TaskStreamTicket)--> 上游 TaskStreamFlightServer
       |
       +---> [2] Storage 模式
       |         StorageStreamManager 直接将 Shuffle 数据压缩写入共享对象存储 (S3/GCS/HDFS 等)
       |         下游按路径拉取，适合无状态弹性 Spot Worker 场景
       |
       +---> [3] Celeborn 模式
                 sail-celeborn: Push-based 远程 Shuffle 服务
                 Driver 托管 LifecycleManagerActor，Worker 通过 ShuffleClientActor 推送/拉取分区数据
```

### 4.1 Arrow Flight Shuffle 细节

在 `crates/sail-execution/src/stream/service/server.rs` 中，`TaskStreamFlightServer<K>` 实现了标准 `arrow_flight::flight_service_server::FlightService`：
- 下游拉取数据时发送包含 `TaskStreamTicket`（编码了 `job_id`、`stage`、`partition`、`attempt`、`channel` 以及是否消费即释放 `release` 标志）的 `DoGet` 请求；
- 上游通过 `TaskStreamFetcher` 从 `LocalStreamManager` 获取对应的 `TaskStreamSource`，再用 `FlightDataEncoderBuilder` 将 Arrow `RecordBatch` 编码为 FlightData 流（支持配置 Shuffle 压缩算法）发回下游；
- `ShuffleBuffer` 与 `ShuffleCompact`（`crates/sail-execution/src/plan/shuffle_buffer.rs`、`shuffle_compact.rs`）负责小批次合并，避免网络帧碎片化。

> **区分 `sail-flight` 与 `sail-execution` 的 Flight**：`crates/sail-flight/src/service.rs` 中的 `SailFlightSqlService` 是面向外部 BI/JDBC 客户端的 **Arrow Flight SQL 前端服务**（接收 SQL 字符串，走 `parse_one_statement` -> `from_ast_statement` -> `resolve_and_execute_plan`）；而 `sail-execution/src/stream/service/` 是集群内部节点间传输中间数据的 **Arrow Flight Shuffle 通道**。

### 4.2 原生 Rust 实现 Apache Celeborn 客户端：`sail-celeborn`

对于超大规模 Shuffle，Sail 在 `crates/sail-celeborn` 中用纯 Rust 实现了 Apache Celeborn 协议客户端：
- `protocol/transport.rs`：直接兼容 Celeborn 的底层帧传输协议；
- `master/client.rs` 与 `worker/client.rs`：分别与 Celeborn Master（申请 Shuffle Slot、心跳、分区切分）和 Celeborn Worker（PushData / FetchChunk）通信；
- `lifecycle/actor/`：**`LifecycleManagerActor`** 运行在 `DriverActor` 内部，集中与 Celeborn Master 交互；而各 `WorkerActor` 上只挂载轻量的 `RemoteLifecycleManager`（通过 Driver gRPC 转发控制请求）与 `ShuffleClientActor`（直连 Celeborn Worker 读写数据），完美复用 Celeborn 的主从分工模型。

---

## 本篇小结

- Sail 自研的 `sail-common/src/actor.rs` 用极小的代码量实现了带背压、结构化并发与 `fastrace` 链路追踪的 Actor 体系。
- `JobGraph` 将 DataFusion 物理计划自动切分为分布式 Stage，并原生支持需要运行时采样的动态 `RangeShuffle`。
- `DriverActor` + `WorkerActor` + `TaskRunnerActor` 配合本地/K8s `WorkerManager`，以及 Flight / Storage / Celeborn 三套 Shuffle 后端，构建出了生产级的云原生分布式执行内核。

下一篇，我们将深入湖仓与存储层：原生 Delta Lake、Apache Iceberg、7 种 Catalog 抽象与多层缓存架构。
