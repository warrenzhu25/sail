# 05 分布式容错、AQE 现状与架构演进蓝图：坦诚拆解短板与五大深耕方向

前面五章，我们系统领略了 LakeSail 彻底告别 JVM 与 JNI 后带来的极致性能、极低云成本、零拷贝 Python UDF 以及原生湖仓生态。但任何成熟的架构师在做技术选型或决定投入研发力量之前，绝不会只听“跑分快十倍”的高光故事——**同样甚至更重要的是，彻底看清它今天没做完什么、在什么极端负载下会撞墙，以及如果你要基于它做二次开发，最具技术红利的金矿藏在哪里**。

本章卸下所有滤镜，以 LakeSail `0.8.0` 架构为基准，坦诚剖析它在 **分布式容错粒度、运行时 AQE 与数据倾斜、有状态流计算、以及极限内存溢写** 上的真实现状，并为你勾勒出五条极具工程含金量的架构演进路线。

---

## 一、前置背景知识：分布式大数据的三块“硬骨头”

要把原生 Spark 十五年打磨的防御装甲与年轻精悍的 Sail 放在同一杆秤上衡量，先用通俗语言和具体数字讲透三个高阶概念。

### 1. 静态 CBO vs 运行时 AQE（自适应查询执行）

- **静态代价优化器（Static CBO）** 就像出发前离线规划好的导航路线：它依赖表里提前收集好的统计信息（总行数、列极值、基数估算）来猜“表 A 过滤完大概只剩 10 MB，所以走 Broadcast Join”。但现实业务里经常出现强相关组合条件（如 `WHERE city = 'Beijing' AND province = 'Beijing'`，优化器按独立性假设将选择率相乘导致严重低估）或复杂 UDF 过滤，估算偏差达 **1000 倍** 并不罕见——本来以为 10 MB，一跑起来其实是 10 GB，直接把广播端内存撑爆。
- **AQE（Adaptive Query Execution）** 则是 **实时路况导航**：它在每个阻塞式 Shuffle 阶段跑完之后 **短暂停顿，统计上游实际产出的精确字节数与行数**，然后动态改写尚未执行的后半段物理计划——比如把原本计划的慢速 Sort-Merge Join 临时切换成极速 Broadcast Join，或者把 200 个各只有 50 KB（合计仅 10 MB）的碎片分区自动合并（Coalesce）成 1 个分区（按 64 MiB 目标块），大幅削减调度和网络小包开销。

### 2. 数据倾斜（Data Skew）：99 人看戏、1 人过劳死

想象一次 100 并发分区的 `orders LEFT JOIN users ON orders.user_id = users.id`（总数据量 50 GB）：
- 正常情况下，100 个 Task 每人分到 500 MB 数据，各自 3 秒跑完，整条查询 **3 秒** 结束。
- 但如果订单表里某个超级大客户（或外连接中大量 `user_id = NULL` 的游客订单；注：内等值连接通常会自动推导 `IS NOT NULL` 滤除空键）占了全站 **40%** 的记录，哈希路由会把这 **约 20 GB** 热点数据全部砸向 **同一个分区（比如分区 17）**。结果 99 个 Task 很快完工闲置，唯独分区 17 的那个 Worker 要单枪匹马吞下 20 GB 数据，跑十来分钟甚至直接 OOM 崩溃。这就是数据倾斜。

### 3. 容错光谱：从任务重试到状态检查点

在几百台云主机构成的大集群里（尤其是使用抢占式 Spot 实例时），单机宕机、网络抖动、磁盘坏道不是“小概率事故”，而是每天都在发生的常态。分布式引擎的防御能力分五个层级：
1. **Task 级重试**：单个 Task 因临时错误失败，换一台 Worker 重跑该分片。
2. **Stage 级血缘重算**：某台 Worker 宕机导致它本地保存的上游 Shuffle 文件丢失，调度器沿着 DAG 血缘图只精准重算缺失的那几个上游分区。
3. **推测执行（Speculative Execution）**：某个“慢节点（Straggler）”因为宿主机邻居抢占 CPU 或坏盘跑得比同批任务慢 5 倍，调度器在另一台健康机器上起一个“影子副本”赛跑，谁先算完取谁。
4. **Driver 高可用（Driver HA）**：控制中心本身宕机后，能从持久化状态恢复作业而不中断长周期任务。
5. **流计算状态检查点（Stateful Checkpointing）**：永不停机的流作业定期把聚合中间状态（如过去 7 天的去重 UV [独立访客数]）增量持久化到对象存储，重启后精确从断点续跑，保证端到端 **Exactly-Once（精确一次）**。

---

## 二、真实现状全景对照：LakeSail `0.8.0` vs 原生 Apache Spark

把两代引擎放在一张客观的能力矩阵里，优势与短板一目了然：

| 生产级高阶能力 | 原生 Apache Spark（及 Comet/Auron） | LakeSail（Sail `0.8.0` 现状） | 差距本质与现状定位 |
| :--- | :--- | :--- | :--- |
| **运行时 AQE** | 极成熟（动态合分区、切 Broadcast、自动拆倾斜） | 偏静态 CBO（DP `JoinReorder` + 统计估算）+ `RangeShuffle` 运行时调分区 | 缺乏跨所有阻塞 Shuffle 的通用运行时重规划闭环 |
| **数据倾斜治理** | AQE 自动探测大分区并拆分并行 Join | 无自动 Skew Join 拆分，需业务手动加盐或过滤热点 Key | 缺少运行时单分片字节探测与倾斜路由改写 |
| **Task / Stage 容错** | Task 重试 + 精细 Stage 血缘重算 + 推测执行 | 支持 Task 最多尝试 3 次（首次 + 2 次重试）、心跳摘除、RPC/Pod 退避重试；可配 Celeborn/Storage 抗抢占 | Pipelined Region 耦合较紧；尚无慢节点推测执行 |
| **Driver 高可用** | 支持集群托管重启与外部状态持久化 | 单点会话控制器（`DriverActor` 状态纯内存；Driver Pod 删除时靠 K8s `ownerReferences` 回收 Worker） | Driver Pod 重启会中断当前会话与在途作业 |
| **有状态流计算** | 成熟 Structured Streaming（Watermark + RocksDB + 精确一次） | `StreamingQuery` 封装异步流拉取，适合轻量无状态流式管道 | 缺乏事件时间水位线、分布式状态存储与检查点恢复 |
| **内存池与磁盘溢写** | 历经十余年极限 Spill 压测，全算子稳健 | 默认 `unbounded`；提供实验性 `greedy`/`fair` 内存池与 Arrow IPC 磁盘溢写 | 极端多 TB 复杂 Join/窗口（如 `WindowTopN` 不支持 Spill）仍需加固 |

---

## 三、深度拆解 Sail 当前设计的底层逻辑与真实边界

为什么 Sail 在 `0.8.0` 阶段没有把 Spark 的全部重型机制照搬过来？理解这背后的 **架构演进节奏**，比简单贴一个“缺功能”标签更有价值。

### 1. 容错机制的真实能力与短板

先看 Sail **已经做得很扎实** 的防线：
- **三层重试与超时防线**：任务级默认最多尝试 `cluster.task_max_attempts = 3` 次（首次运行 + 2 次重试）、启动超时 120 秒；Worker 心跳每 10 秒上报一次、120 秒失联自动摘除；Worker Pod 拉起支持指数退避重试（`exponential_backoff`，默认最多 5 次重试，间隔 1s → 2s → 4s → 8s → 16s，上限配置为 30 秒）；Driver 与 Worker 之间的控制面 RPC 也内置了固定/指数退避重试策略。
- **远程 Checkpoint 截断血缘**：通过配置 `execution.checkpoint.path`（共享对象存储路径），用户可调用 `df.checkpoint()` 将超长迭代计算的中间结果物化到 S3/GCS，截断血缘并防范重复重算。
- **借力 Celeborn / Storage 解耦 Shuffle 耐久**：与其在计算引擎内部重写一套复杂的本地 Shuffle 磁盘管理与 External Shuffle Service，Sail 优先用纯 Rust 原生实现了 `sail-celeborn` 和 `StorageStreamManager`，把最脆弱的中间数据容错交给专业远程存储层。

再看当前的 **真实短板**：
- **Pipelined Flight 模式的故障放大**：在默认的 Pipelined + Flight 模式下，多个 Stage 被打包成同一个 `TaskRegion` 在内存中直连流转。如果某个 Worker 在中途意外宕机，内存队列里尚未消费完的流数据会直接丢失，往往牵连整个相连的 `TaskRegion` 需要重跑。因此在 Spot 抢占频发的集群上，生产大作业必须切到 **Celeborn** 或 **Storage** 后端。
- **无推测执行（Speculative Execution）**：如果某台宿主机出现硬件降频或网络微丢包，导致单个 Task 比同伴慢 10 倍，Sail 目前不会自动启动影子副本去赛跑。
- **Driver 单点性**：每个会话的 `DriverActor` 运行在 Driver Pod 内存中。当 Driver Pod 对象被删除或替换时，Kubernetes 垃圾回收器会依据 `ownerReferences` 清理同命名空间下的 Worker Pod（若发生宿主机宕机，需等待 K8s 约 5 分钟的节点驱逐超时后才会触发删除；而容器 OOM 原地重启时 Pod 对象未被删除，不会触发 GC，需依赖清理逻辑）。无论哪种情况，用户侧都必须重新建立会话并重提交未完成的作业。

### 2. AQE 与数据倾斜：已经埋下的动态重规划种子

Sail 并非完全“静态死板”。在第 02 篇中我们看到，为了解决全局 `ORDER BY` 排序，`JobGraph` 已经原生实现了 **`RangeShuffle`** 动态拓扑改写：先执行采样 Stage → Driver 汇总算出真实分位点 `split_points` → 调用 `JobGraph::resize_range_shuffle` **在运行时动态修改下游尚未启动 Stage 的分区数与 Channel 拓扑**。

这个机制证明 `DriverActor` 与 `JobScheduler` 已经具备运行时调整分区拓扑的能力——距离完整的运行时 AQE，还需进一步引入跨 Stage 的算子级动态重写（如将 Sort-Merge Join 切换为 Broadcast Join 并重新编码物理计划）以及通用的统计收集与倾斜拆分规则。

在完整 AQE 到来之前，遇到严重数据倾斜时的实用缓解手段非常明确：
- 在 Join 前主动过滤或单独路由 `NULL` 键；
- 对已知超级热点 Key 采用经典“加盐（Salting）打散 + 维度表扩容”策略；
- 显式调节 `execution.default_parallelism` 避免分区过少，或在内存吃紧的超大双表 Join 中将 `optimizer.prefer_hash_join` 设为 `false` 切回 Sort-Merge Join。

### 3. 流计算现状：`SendableRecordBatchStream` 的批流一体基因

打开 `crates/sail-spark-connect/src/streaming.rs`，可以看到 Sail 当前对 Spark Structured Streaming 的实现非常克制：
- `StreamingQuery` 把后台监控挂在 `runtime.primary()`（保证随时能毫秒级响应 `stop()` 和 `status()` 控制命令），把实际数据拉取循环挂在 `runtime.compute()` 上，不断轮询 `SendableRecordBatchStream` 并把异常通过 `watch::channel`（Tokio 状态广播通道，读取端总能获取最新状态）暴露给客户端；
- 配合 `sail-logical-plan/src/streaming/` 中的流适配节点（`StreamSourceAdapterNode`、`StreamFilterNode`、`StreamLimitNode`、`StreamCollectorNode`），目前已经可以流畅运行无状态流式过滤、投影、Socket/Rate/Console 管道测试以及轻量流式写入。

但要真正胜任生产级实时数仓，还缺少最硬核的 **分布式有状态流计算底座**：事件时间水位线（Watermark）、滚动/滑动/会话窗口状态聚合、流流 Join、增量状态检查点（State Checkpointing）以及支持幂等/两阶段提交的端到端精确一次 Sink（流管道的最终数据输出端）。

好消息是，因为整个 DataFusion 和 Sail 执行内核底层天然就是 **异步拉取式记录批次流（`SendableRecordBatchStream`）**，而非仅围绕传统微批 RDD 构建的批执行模型，未来在其上嫁接低延迟持续流或微批状态机，架构阻力相对较小！

### 4. 内存池与极限 Spill 的演进阶段

Sail 在 `runtime.memory_pool` 中提供了三种模式：
- **`unbounded`（当前默认）**：不做硬上限拦截，性能最高，适合内存充裕、作业规模可控的环境；
- **`greedy`（实验性，默认上限 64 GiB）**：先到先得，达到上限后触发算子磁盘溢写或报错；
- **`fair`（实验性，默认上限 64 GiB）**：在并发算子间公平切分内存预算，防止单个贪婪算子饿死同进程内的其他算子。

当触发磁盘溢写时，临时文件以 Arrow IPC 流格式写入 `runtime.temporary_files.paths`（支持多块本地 NVMe [基于高速通道的超低延迟] SSD 目录条带化打散，默认总上限 64 GiB，支持 `uncompressed`、`lz4_frame`、`zstd` 压缩）。

但必须诚实指出两点限制：
1. 内存池和临时文件溢写目前仍标记为 `experimental: true`；
2. 并非所有算子都支持溢写——例如 `optimizer.enable_window_topn` 开启后的分区 Top-K 算子明确不支持磁盘溢写；极端超大基数的多表 Hash Join 在内存极度受限时，溢写稳定性仍在随上游 DataFusion 持续打磨中。

---

## 四、面向系统工程师：基于 Sail 深耕的五大高价值架构方向

如果你正在评估基于 LakeSail 做企业内部二次开发，或者希望向开源社区贡献具有里程碑意义的 PR（Pull Request，代码合并请求），下面这 **五个架构方向** 不仅痛点最真实、技术壁垒最高，而且在 Sail 现有代码库里都能找到非常清晰的切入骨架：

```text
  [ 基于 LakeSail 继续深耕的五大高价值架构方向 ]

  方向 1: 运行时 AQE 与自动 Skew Join
    -> 复用 RangeShuffle 骨架, 在 Blocking 屏障汇总真实统计并重规划
  方向 2: 细粒度血缘容错、推测执行与 Driver HA
    -> 自适应退化检查点 + TaskAssigner 慢节点探测 + Driver 状态持久化
  方向 3: 工业级有状态 Structured Streaming
    -> 依托内置 fjall LSM + 对象存储快照实现 Watermark 与精确一次
  方向 4: 突破进程内 Python UDF 的 GIL 天花板
    -> 适配 Python 3.13+/3.14 无锁自由线程或 PEP 684 独立子解释器
  方向 5: 全算子极限内存 Spill 与长尾 Spark 语义对齐
    -> 加固 fair 内存池下多 TB 溢写 + 兼容性扫描器补齐长尾语法/函数
```

### 方向 1：基于真实 Shuffle 统计的运行时 AQE 与自动倾斜拆分

- **核心设计蓝图**：
  1. 在 `ShuffleWriteExec`（Blocking / Storage / Celeborn 模式下）写完每个输出 Channel 后，将各目标分区的精确行数与压缩前字节数随任务完成消息上报给 `DriverActor`；
  2. 在 `JobScheduler` 解锁下游 Stage 之前插入一轮 **Runtime Replan Hook**：
     - **动态合并小分区（Coalesce）**：将连续相邻且总字节数小于目标块（如 64 MiB）的稀疏分区合并为单个上游读取区间；
     - **动态切换 Broadcast Join**：如果发现 Join 一侧实际输出字节数低于广播阈值（如 32 MiB），动态重写下游物理计划为 `CollectLeft` 广播 Join（若右表偏小则同步交换左右输入）；
     - **自动 Skew Join 拆分**：识别出字节数超过中位数 5 倍且大于 256 MiB 的倾斜分区，按合法连接类型方向拆分成 `K` 个子任务并行读取（左表仅限 Inner / Left Outer / Semi / Anti，右表仅限 Inner / Right Outer），并将 Join 另一侧对应分区复制 `K` 份。
- **落地价值**：直接帮 Sail 拿下超大规模、统计信息不准、数据严重倾斜的企业核心数仓 ETL 场景。

### 方向 2：细粒度 Stage 血缘容错、推测执行与 Driver 高可用

- **核心设计蓝图**：
  1. **自适应检查点退化**：当集群检测到 Spot 节点回收率升高或作业预估耗时超过阈值时，自动在长链条 `TaskRegion` 的关键中间 Stage 插入 Storage / Celeborn 阻塞屏障，把故障重算半径从“整条流水线”缩小到“单个 Stage”；
  2. **慢节点推测执行**：在 `TaskAssigner` 中统计同 Stage 已完成分区的 P75（第 75 百分位数）耗时；当剩余极少数 Task 耗时超过 P75 的 2~3 倍且集群有空闲槽位时，在其他健康 Worker 上启动推测 Attempt，先完成者采纳结果并取消慢副本；
  3. **Driver 状态持久化**：将 `JobGraph` 与已完成 Stage 的 Shuffle 元信息定期快照到外部轻量存储，允许新拉起的 Driver Pod 接管长周期作业。

### 方向 3：构建纯 Rust 工业级有状态 Structured Streaming

- **核心设计蓝图**：
  一个极有意思的细节是，Sail 根目录 `Cargo.toml` 已经引入了纯 Rust 嵌入式 LSM-Tree 存储引擎 **`fjall = "3.1.12"`**（目前用于 `sail-system-store` 的磁盘持久化后端）！
  以单机嵌入式 LSM 引擎 `fjall` 替代 RocksDB，再结合 **Key-Group 状态分区**（确保流作业扩缩容时状态可按 Key-Group 在新旧 Worker 间重新路由）与对象存储增量 Checkpoint（定时将 SSTable [LSM 树持久化磁盘的有序键值文件] 增量上传至 S3/GCS），即可在 `sail-execution` 与 `sail-logical-plan/src/streaming/` 之上补齐：
  - 事件时间 Watermark 传播与迟到数据丢弃；
  - 分布式键控状态算子（窗口聚合、流式去重、流流 Join）；
  - 与 `sail-delta-lake` / `sail-iceberg` 事务日志联动的两阶段提交（2PC）精确一次 Sink。
- **落地价值**：真正兑现 LakeSail“纯 Rust 统一批处理、流处理与 AI 计算”的终极愿景，正面挑战 Flink 与 Spark Streaming。

### 方向 4：彻底解放嵌入式 Python UDF 的多核并发（突破 GIL）

- **核心设计蓝图**：
  Python 社区目前围绕无锁并发有两条演进路线，各有现实约束：
  - **自由线程模式（Free-Threaded / No-GIL，PEP 703 / PEP 779）**：Python 3.13t 为实验性，3.14t 转为正式支持；在 `sail-python-udf` 与 `PyO3` 中适配自由线程构建（需要生态提供对应的 `cp313t` / `cp314t` 二进制 wheel [Python 预编译二进制安装包]），是最具前景的主流方向；
  - **独立子解释器（PEP 684 / PEP 734）**：虽可实现每分区独立 GIL，但目前 NumPy、PyArrow 和 Pandas 等主流 C 扩展普遍尚不支持多子解释器，工程落地受限较大。
  一旦自由线程生态成熟，单台多核 Worker 即可在保留 Arrow 零拷贝的前提下，让纯 Python UDF 也跑满全部 CPU 核心。

### 方向 5：全算子极限内存 Spill 加固与长尾 Spark 语义收敛

- **核心设计蓝图**：
  - 在 `fair` 内存池约束下，针对多 TB 级外部排序、溢写 Hash Join、外部聚合以及分区 Top-K 算子做高强度混沌压测，把所有可能逃逸内存池统计的大对象分配（如超大字符串列、复杂嵌套 Struct/Map 拼接）全部纳入统一预算管理；
  - 配合 Spark-to-Sail 兼容性扫描工具和 `sail-gold-test`（基于 `insta` 的黄金快照测试），持续收敛企业存量 SQL 中的长尾 ANSI 边界、冷门日期格式与高阶表达式细节。

---

## 五、务实选型指南：今天就能上生产，还是再观望半年？

| 业务场景画像 | 当前建议 | 核心理由 |
| :--- | :--- | :--- |
| 交互式 BI / Ad-hoc SQL（临时即席探索查询；Flight SQL / Spark SQL） | **立刻落地** | 几毫秒规划延迟 + 四维缓存 + 零 JVM 冷启动，体验降维打击 |
| 中大规模 Parquet / Delta / Iceberg 批处理 ETL（几十 GB ~ 数 TB） | **立刻试点并逐步切流** | 显著的算力与成本优势（视负载可达数倍级降本）；大 Shuffle 搭配 Celeborn / Storage 稳健运行 |
| 特征工程、Pandas / Arrow UDF、批量 AI 推理 | **强烈推荐落地** | 进程内零拷贝彻底消除序列化瓶颈，K8s 弹性极佳 |
| 重度依赖 Java/Scala UDF 或老旧 Hive SerDe 的遗留数仓 | **暂不替换（或先解耦改造）** | 无 JVM 无法加载 JAR 插件，需先转为 SQL 或 Python UDF |
| 超复杂倾斜 ETL + 强依赖有状态 Structured Streaming 实时主链路 | **持续跟进（或投入二次开发）** | 待运行时 AQE、自动 Skew Join 与有状态流检查点完善后切入 |

---

## 六、本章小结与阅读导航

这一章我们把 LakeSail 当前的真实边界摊开在了阳光下：
- Sail 在静态 CBO、全算子湖仓、零拷贝 UDF 和云原生弹性上已经具备代际领先优势，且通过任务重试、远程 Checkpoint 和纯 Rust Celeborn 建立了务实的云原生容错防线；
- 它在 **通用运行时 AQE、自动 Skew Join、慢节点推测执行、Driver HA、有状态流计算以及极限全算子 Spill** 上仍有清晰的演进空间——而这五大方向恰好也是系统工程师参与共建或做内部深度定制最具红利的切入点。

纸上得来终觉浅。当你真正准备把 LakeSail 部署到自己的笔记本、K8s 生产集群或 BI 服务上时，究竟该怎么选部署拓扑？Driver 和 Worker 的 CPU/内存怎么算？上百个 `SAIL_*` 环境变量里哪十几个最关键？遇到 OOM、Shuffle 卡顿、UDF 变慢或 Catalog 鉴权失败怎么一步步排障？最后还有哪些架构与面试级灵魂拷问？请翻开最后一章实战手册：[第 06 篇 生产部署、调优矩阵、排障实战与 Top 10 深度 FAQ](06-production-tuning-pitfalls-and-faq.md)。
