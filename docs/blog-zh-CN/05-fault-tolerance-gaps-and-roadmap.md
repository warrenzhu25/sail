# 05 分布式容错、AQE 优化现状与架构演进空间：基于 Sail 深耕的五大方向

前面五篇，我们完整领略了 LakeSail 彻底抛弃 JVM 和 JNI 之后带来的惊人速度、极低云成本与丝滑开发体验。但任何优秀的架构师在评估一项新技术时，绝不会只看它的高光时刻——**同样重要的是看清它目前没做完什么、在哪里会撞墙，以及如果我们要基于它做二次开发，最有价值的金矿藏在哪里**。

这一篇我们卸下滤镜，坦诚剖析 Sail（以 2026 年 `0.8.x` 架构为基准）在分布式容错、自适应优化和流计算上的真实现状，并为你勾勒出五条极具工程含金量的演进方向。

---

## 一、前置背景知识（零门槛）

为了看懂这些高阶分布式系统的“硬骨头”，我们先用通俗语言解释三个资深大数据工程师天天挂在嘴边的词：**AQE**（自适应查询执行）、**数据倾斜**（Data Skew），以及 **血缘容错**（Lineage Fault Tolerance）。

### 1. 什么是 AQE（Adaptive Query Execution）？

传统的查询优化器像一个“盲人导航仪”：在出发前，它只能根据历史统计信息猜哪条路不堵车（比如猜某张表过滤后很小，决定用广播 Join）。可一旦上了路（真正开始跑任务），经常发现过滤后的数据比猜的大了一百倍，结果直接把内存撑爆。

**AQE**（自适应查询执行） 就像“实时路况导航”：它在每个 Shuffle 阶段跑完之后 **暂停一下，看看实际算出来的真实数据量大小**，然后动态修改还没跑的后半段执行计划——比如把本来要走慢速 Sort-Merge Join 的计划临时改成极速 Broadcast Join，或者把几百个空荡荡的小分区合并成几个大分区。

### 2. 什么是数据倾斜（Data Skew）？

做 `JOIN` 或 `GROUP BY` 时，按 Key 哈希分给 100 个任务并行跑。如果 99 个任务各自只分到 10 MB 数据，唯独 1 个任务因为某个热点 Key（比如 `user_id = NULL` 或某位顶级大 V）分到了 50 GB 数据，那么整个集群就会出现 **99 个工人喝茶看戏、1 个工人加班到天亮甚至直接 OOM 崩溃** 的惨剧。这就是数据倾斜。

### 3. 什么是血缘容错与检查点？

在几百台机器的大集群里，硬件故障或云上 Spot 实例被回收是家常便饭。如果一个跑了 1 小时的任务在第 59 分钟死了一台机器，怎么保证不用全部从头重算？
- **Task 级重试**：单任务失败，换台机器重跑这个小分片。
- **Stage 级血缘重算**：如果某台机器上的上游 Shuffle 文件丢了，调度器顺着 DAG 依赖图（血缘）只重算丢失的那一小部分上游任务。
- **状态检查点**（Checkpointing）：对于永不停止的流计算，定期把内存里的聚合中间状态持久化到对象存储，重启后从最近的检查点无缝续跑。

---

## 二、现有方案的痛点与竞品对比

把原生 Spark 历经十五年打磨的企业级防御装甲，和年轻精悍的 LakeSail 放在同一张桌子上对比，差距与优势一目了然：

| 生产级高阶能力 | 原生 Apache Spark（及 Comet / Auron） | LakeSail（Sail 当前现状） | 差距本质 |
| :--- | :--- | :--- | :--- |
| 运行时 AQE | 极成熟（动态合分区、动态切 Join、自动拆倾斜） | 偏静态优化（`join_reorder`、统计估算 + `RangeShuffle` 动态调分区） | 缺乏基于 Shuffle 真实统计的通用运行时重规划循环 |
| 数据倾斜治理 | AQE 自动识别倾斜分片并拆分并行 Join | 无自动 Skew Join 拆分，需用户手动加盐或调参 | 缺少运行时分片大小探测与倾斜路由改写 |
| 分布式容错粒度 | Task 重试 + 精细 Stage 血缘重算 + 推测执行 | 支持 Task 最大重试次数与超时控制，搭配 Celeborn 提升 Shuffle 耐久 | Pipelined Region 耦合较紧，Driver 单点高可用仍待补强 |
| 有状态流计算 | 成熟 Structured Streaming（Watermark + RocksDB 状态 + 精确一次） | `StreamingQuery` 封装异步流执行，偏向轻量流式管道 | 缺乏分布式状态存储、事件时间水位线与端到端检查点恢复 |
| 内存溢写完备度 | 几乎所有重算子均经过十年极限 Spill 压测 | 依托 DataFusion 内存池与部分算子 Spill，持续演进中 | 极端超大状态 Join/聚合下的磁盘溢写稳定性仍需打磨 |

---

## 三、核心设计原理与架构权衡

为什么 Sail 在 0.8 阶段没有把 Spark 的这些重量级机制全部一次性搬过来？这背后有着非常理性的 **演进节奏与架构权衡**：

1. **先打通静态极速路径，再叠加动态复杂度**
   AQE 依赖阻塞式 Shuffle 屏障来收集真实统计信息，而 Sail 早期为了榨干云原生批处理的极致延迟，重点打磨了 **Pipelined 流水线 + Arrow Flight 零落盘** 路径。不过，Sail 已经在 `JobGraph` 的 `RangeShuffle` 里埋下了 **运行时动态重塑后续阶段** 的种子——Driver 先跑完采样阶段拿到 `split_points`，再动态调用 `resize_range_shuffle` 改写下游分区数。这套机制正是未来演进出完整 AQE 的天然骨架。
2. **用云原生外部基础设施解耦容错压力**
   与其在计算引擎内部重写一套复杂的本地 Shuffle 磁盘管理与推测执行系统，Sail 优先选择了对接 **Apache Celeborn 远程 Shuffle 服务**。把最脆弱的 Shuffle 持久化与副本容错交给专业外部存储层，让 Sail Worker 保持极致轻量化和无状态，这是非常聪明的云原生杠杆。
3. **以 `SendableRecordBatchStream` 统一批流底层抽象**
   虽然目前 `sail-spark-connect/src/streaming.rs` 只是把流式查询封装成后台异步轮询任务，但因为整个 DataFusion 和 Sail 执行引擎底层天然就是 **异步拉取式记录批次流**（Stream），未来在其上嫁接增量微批或持续流状态机，架构阻力比传统阻塞式批引擎小得多。

---

## 四、性能收益与架构演进空间：值得深耕的五大方向

如果你是一名希望基于 LakeSail 做深度定制、或者想在开源社区贡献高影响力核心特性的系统工程师，以下 **五大演进方向** 拥有极高的技术红利与落地价值：

```text
  [ 基于 LakeSail 继续深耕的五大高价值架构方向 ]
  
  方向 1：运行时 AQE 与自动 Skew Join ──► 收集阻塞 Shuffle 统计，动态合分区、切 Broadcast、拆热点 Key
  方向 2：细粒度血缘容错与 Driver HA  ──► 细化 Stage 级故障重算、引入推测执行、持久化 Driver 作业状态
  方向 3：工业级有状态流计算引擎       ──► 依托内置 Fjall/LSM 存储实现 Watermark、状态检查点与精确一次语义
  方向 4：突破 Python UDF 的 GIL 瓶颈 ──► 探索 Python 3.13+ 无锁自由线程、多子解释器或混合隔离 Worker 池
  方向 5：长尾 Spark 语义与极限 Spill  ──► 补齐 ANSI/复杂嵌套边界兼容，加固全算子极限内存溢写与防 OOM
```

具体来说，这五个方向各自对应着真实生产环境里最痛的刚需：

1. **方向一：基于真实 Shuffle 统计的运行时 AQE 与自动倾斜拆分**
   在 Blocking 或 Celeborn Shuffle 边界汇报各分区的真实字节数与行数给 `DriverActor`，在 `JobScheduler` 调度下游 Stage 之前插入一轮运行时物理计划改写（Coalesce 合并小分区、动态切换 Hash/Broadcast Join、对超大倾斜分区执行拆片并行 Join）。这能直接帮 Sail 拿下超大规模复杂数仓 ETL 场景。
2. **方向二：细粒度 Stage 血缘容错、推测执行与 Driver 高可用**
   目前如果 Pipelined TaskRegion 中某个 Worker 意外被抢占，整个连通 Region 需要重跑；同时 Driver 仍是单点会话控制器。引入自适应“流水线退化为阻塞检查点”机制、慢节点推测执行（Speculative Execution）以及可恢复的 Driver 状态快照，能让 Sail 在廉价 Spot 实例集群上跑通数小时的长周期大作业。
3. **方向三：构建纯 Rust 有状态 Structured Streaming**
   有趣的是，Sail 的依赖树里已经引入了纯 Rust 嵌入式 LSM-Tree 存储引擎 `fjall`。以此为底座，结合对象存储增量快照，补齐事件时间 Watermark、窗口状态管理、流流 Join 和两阶段提交 Sink，就能让 Sail 真正兑现“统一批处理与流处理”的终极愿景，正面挑战 Flink 与 Spark Streaming。
4. **方向四：彻底解放嵌入式 Python UDF 的多核并发**（突破 GIL）
   随着 Python 3.13/3.14 自由线程（Free-threaded / No-GIL）与 PEP 684 独立子解释器（Per-Interpreter GIL）逐步成熟，在 `sail-python-udf` 中适配多子解释器或无锁运行时，既能保留 Arrow 零拷贝的极致速度，又能让单台多核 Worker 把纯 Python 逻辑跑满全部 CPU 核心。
5. **方向五：全算子极限内存 Spill 与 Spark 长尾语义对齐**
   在内存受限的容器里跑数十 TB 数据时，任何一处未受控的内存分配都会触发 OOM Kill。持续配合上游 DataFusion 打磨外部排序、磁盘溢写 Hash Join 与聚合算子，同时借助兼容性扫描器持续补齐企业存量 SQL 里的长尾函数与边缘类型行为，是推动 Sail 进入核心金融与互联网大厂主战场的最后一公里。

---

## 五、下一步看源码

至此，你已经完整掌握了 LakeSail 从协议入口、计划翻译、Actor 分布式调度、零拷贝 Python UDF 到 Lakehouse 生态与演进蓝图的全部原理。现在，请推开配套源码导读最后一章 [../study-guide/06-streaming-fault-tolerance-and-extensions.md](../study-guide/06-streaming-fault-tolerance-and-extensions.md) 的大门，结合代码仓库里的真实实现，开启你的二次开发与架构深耕之旅吧！
