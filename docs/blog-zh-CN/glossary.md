# 核心术语表（Glossary）

> 本术语表按架构分层整理了阅读本书及评估/运维 LakeSail（Sail）过程中最常遇到的核心概念、协议名词与内部组件。每个词条均提供 **中文名称 + 英文原名 + 通俗原理解释 + 具体工程示例 + 对应章节索引**，方便随时速查。

---

## 一、架构与协议接入层（Spark Connect / 会话 / 运行时）

### 1. Spark Connect（Spark 解耦客户端-服务端协议）
- **通俗解释**：Apache Spark 3.4 引入的远程访问协议。PySpark 客户端不再在本地启动沉重的 JVM，而是将 DataFrame 操作和 SQL 命令打包成标准 Protobuf 逻辑计划树，通过 gRPC 发给远端服务端，服务端算完后以 Apache Arrow IPC 列式流返回结果。
- **具体示例**：用户只需把连接串改为 `SparkSession.builder.remote("sc://sail-host:50051").getOrCreate()`，即可零代码修改地将作业路由到纯 Rust 的 Sail 服务端。
- **对应章节**：[第 00 篇](00-why-lakesail.md)、[第 01 篇](01-spark-connect-and-sql-planning.md)

### 2. Arrow Flight SQL（列式 SQL 网络传输协议）
- **通俗解释**：基于 Apache Arrow Flight 和 gRPC 的高性能数据库访问协议，用于替代传统的行式 JDBC/ODBC 协议。BI 工具发送 SQL 后，服务端直接以列式 Arrow 数据块流式回传结果，大幅削减序列化延迟。
- **具体示例**：Sail 通过 `sail-flight` 中的 `SailFlightSqlService` 对外提供 Flight SQL 端口，供 Tableau、Superset 或 Python ADBC 客户端直连查询。
- **对应章节**：[第 01 篇](01-spark-connect-and-sql-planning.md)、[第 06 篇](06-production-tuning-pitfalls-and-faq.md)

### 3. 回退悬崖（Fallback Cliff）
- **通俗解释**：混合原生加速器（如 Comet / Auron / Gluten）特有的性能退化现象。当查询包含原生插件尚未支持的算子或表达式时，数据被迫跨 JNI 边界退回 JVM 执行，经历“列式 → 行式 → 列式”的反复拷贝转换，导致整体耗时反而慢于原生 Spark。
- **具体示例**：某查询前段用 Velox 向量化扫描，中段因含一个不支持的表达式退回 JVM，触发全量列转行。Sail 因彻底无 JVM，从根本上消除了该问题。
- **对应章节**：[第 00 篇](00-why-lakesail.md)

### 4. 可重连执行与环形缓冲（Reattachable Execute / `ExecutorBuffer`）
- **通俗解释**：Spark Connect 协议定义的容错断线续传机制。Sail 为每个查询响应赋予唯一 UUID 并暂存在默认容量为 128 的 `ExecutorBuffer`（`VecDeque`）中；网络闪断后客户端可凭上次收到的 UUID 调用 `ReattachExecute` 断点重放，确认消费后发 `ReleaseUntil` 释放内存。
- **具体示例**：Notebook 浏览器断网 10 秒后自动重连，无需重新执行已经跑了 5 分钟的大查询。
- **对应章节**：[第 01 篇](01-spark-connect-and-sql-planning.md)

### 5. `SessionManagerActor` 与 `ServerSessionFactory`
- **通俗解释**：`SessionManagerActor` 是用 Actor 模型串行管理所有多租户会话生命周期（创建、空闲超时探测、Driver 绑定与优雅停机）的顶层状态机；`ServerSessionFactory` 负责关闭 DataFusion 默认 Catalog 与函数，并为其注入 Sail 的 10 余项扩展与优化流水线。
- **具体示例**：当 Spark Connect 空闲会话超过 `spark.session_timeout_secs`（默认 900 秒）或 Flight SQL 会话超过 `flight.session_timeout_secs`（默认 3600 秒）时，`SessionManagerActor` 收到 `ProbeIdleSession` 消息后自动清理其临时视图和分布式 Driver。
- **对应章节**：[第 01 篇](01-spark-connect-and-sql-planning.md)

### 6. `mimalloc`（微软高性能内存分配器）
- **通俗解释**：一种专为多线程高频分配与跨线程释放优化的现代 C/Rust 内存分配器。Sail 通过 `sail-mimalloc` 将其设为全局分配器（v3 版本），替代默认 glibc `malloc`，显著降低高频创建/销毁 Arrow 列式缓冲区时的锁竞争与内存碎片。
- **具体示例**：在 K8s 容器内设置 `MIMALLOC_PURGE_DELAY=10`，使大查询结束后的空闲内存页在 10 毫秒内归还操作系统，避免 RSS 虚高。
- **对应章节**：[第 00 篇](00-why-lakesail.md)、[第 06 篇](06-production-tuning-pitfalls-and-faq.md)

---

## 二、SQL 解析、计划翻译与优化器层

### 7. 解析器组合子与 Pratt Parsing（Parser Combinators / `chumsky`）
- **通俗解释**：一种直接在宿主编程语言（Rust）中用高阶函数拼装语法规则的解析技术，无需像 ANTLR 那样维护外部语法文件和生成代码；Pratt Parsing 则是专门高效处理算术/逻辑运算符优先级与结合性的解析算法。
- **具体示例**：`sail-sql-parser` 基于 `chumsky` 和 `sail-sql-macro` 自研 Spark SQL 解析器，原生支持反引号标识符、嵌套多行注释 `/* /* ... */ */` 与无损 SQL 文本还原（`TreeText`）。
- **对应章节**：[第 01 篇](01-spark-connect-and-sql-planning.md)

### 8. 统一中间表示（`spec::Plan`）
- **通俗解释**：Sail 前端的核心枢纽数据结构（位于 `sail-common`）。无论请求来自 Spark Connect Protobuf、PySpark `spark.sql()` 还是 Arrow Flight SQL，都会先被翻译成同一套纯 Rust 的 `spec::Plan`，从而让后续的表绑定、函数路由与优化器只需维护唯一一套代码。
- **具体示例**：`df.filter(...)` 的 Protobuf 与 `SELECT ... WHERE ...` 的 SQL AST 最终都汇聚为 `spec::Plan::Query`。
- **对应章节**：[第 01 篇](01-spark-connect-and-sql-planning.md)

### 9. `PlanResolver` 与 `NamedPlan`
- **通俗解释**：`PlanResolver` 负责将 `spec::Plan` 翻译为 DataFusion `LogicalPlan`。由于 DataFusion 禁止同层出现重名列，Sail 在翻译期为每列分配唯一内部隐藏 ID，同时把 Spark 原始输出列名保存在 `NamedPlan` 中，直到物理计划生成完毕后由 `rename_physical_plan` 在最顶层还原。
- **具体示例**：执行 `SELECT a, a FROM t` 时，内部计划按 `#0, #1` 流转不报错，最终返回给客户端的两列依然精准叫 `a` 和 `a`。
- **对应章节**：[第 01 篇](01-spark-connect-and-sql-planning.md)

### 10. 隐式类型转换（Type Coercion）
- **通俗解释**：当 SQL 表达式两侧的数据类型不一致时，引擎自动将其中一侧或两侧提升为公共兼容类型的规则。Spark 的隐式转换规则与标准 SQL/DataFusion 差异极大，因此 Sail 在 `sail-logical-optimizer` 中彻底替换了 DataFusion 默认规则。
- **具体示例**：在 Spark SQL 中写 `WHERE amount > '100'`（浮点列与字符串比较），Sail 的 `TypeCoercion` 会自动将 `'100'` 转为数值 `100.0` 而不是报类型错误。
- **对应章节**：[第 01 篇](01-spark-connect-and-sql-planning.md)

### 11. 共享 CTE（Shared CTE）
- **通俗解释**：当一条 SQL 的 `WITH` 子句（公共表表达式）被主查询多次引用时，避免重复扫描和重复计算的优化机制。Sail 的 `ExtensionQueryPlanner` 会分析依赖与阻塞死锁风险，安全时只计算一次并通过 `tee` 扇出给多个消费者，有死锁风险则自动回退独立求值。
- **具体示例**：`WITH agg AS (SELECT uid, SUM(amt) s FROM orders GROUP BY uid) SELECT * FROM agg a JOIN agg b ON ...` 只需扫描聚合一次 `orders`。
- **对应章节**：[第 01 篇](01-spark-connect-and-sql-planning.md)

### 12. 代价驱动多表连接重排（DP `JoinReorder`）
- **通俗解释**：Sail 在 `sail-physical-optimizer` 中自研的动态规划（DP）物理优化规则。它从物理计划树提取连续多表 Join，利用表统计信息估算中间基数，通过位图 `JoinSet` 枚举最优连接顺序与 Hash Join 构建侧（小表放 Build 侧），避免中间结果爆炸。
- **具体示例**：三表连接时，自动优先将大事实表与过滤后仅剩 1 万行的小维度表关联，而不是先与另一张亿级大表做笛卡尔式膨胀。
- **对应章节**：[第 01 篇](01-spark-connect-and-sql-planning.md)

### 13. 窗口 Top-N 优化（`WindowTopN`）
- **通俗解释**：针对 `ROW_NUMBER() / RANK() / DENSE_RANK() OVER (PARTITION BY ... ORDER BY ...) WHERE rn <= K` 模式的高频优化，将全量 `O(N log N)` 排序替换为为每个窗口分组维护大小为 `K` 的堆排算子（时间 `O(N log K)`，内存约 `O(G × K)`，其中 `G` 为分组数；`RANK`/`DENSE_RANK` 遇大量并列值时可能略超 `K`）。注意该算子不支持磁盘溢写，高基数分组或超大 `K` 时仍可能触发 OOM。
- **具体示例**：按每个城市取销售额前 10 的门店时，每个城市分组内存中只需维护约 10 行，无需对该城市全部记录做全排序。
- **对应章节**：[第 01 篇](01-spark-connect-and-sql-planning.md)、[第 06 篇](06-production-tuning-pitfalls-and-faq.md)

---

## 三、分布式调度与 Shuffle 执行层

### 14. Actor 模型与有界背压邮箱（Actor / `BoundedMailbox`）
- **通俗解释**：一种消除共享内存互斥锁死锁的并发架构模型。每个系统角色（Driver、Worker、TaskRunner）独占私有状态并通过异步收件箱（Mailbox）串行处理消息。Sail 自研的 Actor 框架默认邮箱容量为 8，自带背压并支持父退出时子任务级联取消与 `fastrace` 链路追踪透传；为避免有界邮箱相互同步发送引发循环死锁，Sail 将跨 Actor 发送与 RPC 放进 `ctx.spawn` 异步任务执行。
- **具体示例**：`DriverActor` 同时接收数十个 Worker 心跳与任务状态回调，全部串行进入 `receive()` 状态机，无需任何 `Mutex` 锁。
- **对应章节**：[第 02 篇](02-actor-distributed-execution-and-shuffle.md)

### 15. `JobGraph` 与 `Stage`
- **通俗解释**：`JobGraph` 负责把一棵单机 DataFusion `ExecutionPlan` 在需要跨节点重分布数据的算子（如 `RepartitionExec`、`CollectLeft` HashJoin、`RangeRepartitionExec`、`BarrierExec`）处剪开，切分成拓扑有序的多个分布式 `Stage`，并在切口处自动注入 `ShuffleWriteExec` 与 `StageInputExec` / `ShuffleReadExec`。
- **具体示例**：一次 `GROUP BY` 查询被切成 2 个 Stage：Stage 0 并行扫描 Parquet 并做局部聚合写入 Shuffle，Stage 1 拉取按 Key 哈希后的分片做最终聚合。
- **对应章节**：[第 02 篇](02-actor-distributed-execution-and-shuffle.md)

### 16. `TaskRegion`（任务调度域）
- **通俗解释**：`JobTopology` 计算出的最小原子调度单元。通过流水线（Pipelined）宽依赖相连的多个 Stage 会被打包成同一个 `TaskRegion`，调度器采用成组调度确保它们共同获得槽位并推进，避免上游写满缓冲而下游抢不到槽位的死锁；若分量内全为一对一前向（Forward）连接，则按分区切片成多个独立 Region。
- **具体示例**：3 个由 Pipelined Hash Shuffle 相连、各有 8 个分区的 Stage 被聚合成 1 个含 24 个 Task 的 `TaskRegion`。
- **对应章节**：[第 02 篇](02-actor-distributed-execution-and-shuffle.md)

### 17. 动态区间重分区（`RangeShuffle`）
- **通俗解释**：解决全局 `ORDER BY` 或 `repartitionByRange` 在编译期不知道数据分布的动态机制。上游先水塘采样，Driver 本地计算等频分位点 `split_points`，再通过 `JobGraph::resize_range_shuffle` 在运行时动态改写下游 Stage 的分区数与路由拓扑。
- **具体示例**：对 10 亿条时间戳做全局排序时，先采样算出 16 个等量时间切分点，确保 16 个排序分区负载均衡。
- **对应章节**：[第 02 篇](02-actor-distributed-execution-and-shuffle.md)、[第 05 篇](05-fault-tolerance-gaps-and-roadmap.md)

### 18. 流水线 Shuffle vs 阻塞 Shuffle（Pipelined vs Blocking Shuffle）
- **通俗解释**：流水线 Shuffle 让上下游 Stage 同时运行，上游产出的数据直接通过内存和 Arrow Flight 流给下游，零落盘、极低延迟；阻塞 Shuffle 要求上游全部写完到共享存储或 Celeborn 后才启动下游，容错粒度细、不抢占双倍槽位。
- **具体示例**：默认 `flight` 后端走流水线零落盘，适合在途数据可容纳于集群内存的低延迟场景；`storage` 和 `celeborn` 后端走阻塞屏障，适合大体积 Shuffle 与 Spot 抢占节点。
- **对应章节**：[第 02 篇](02-actor-distributed-execution-and-shuffle.md)

### 19. Arrow Flight Shuffle 与 `TaskStreamTicket`
- **通俗解释**：集群内部 Worker 之间点对点传输列式中间数据的通道。下游 `TaskStreamFlightClient` 携带编码了 `(job_id, stage, partition, attempt, channel, release)` 的 `TaskStreamTicket` 向源 Worker 的 `TaskStreamFlightServer` 发起 `DoGet` 请求，以 Zstd/LZ4 压缩的 Arrow 列式流直拉数据。
- **具体示例**：Worker B 的 Join 任务凭 Ticket 直接从 Worker A 内存的 `LocalStreamManager` 拉取分区 3 的 Arrow 批次流，全程零行式编解码。
- **对应章节**：[第 02 篇](02-actor-distributed-execution-and-shuffle.md)

### 20. Apache Celeborn（远程 Shuffle 服务 / RSS）
- **通俗解释**：将中间 Shuffle 数据的持久化、按 Reduce 分区聚合与可选双副本容错（默认关闭）剥离到独立存储集群的云原生服务。Sail 在 `sail-celeborn` 中用纯 Rust 原生实现了 Celeborn 协议（Driver 跑 `LifecycleManagerActor`，Worker 跑 `ShuffleClientActor`），使计算 Worker 彻底无状态化，可放心部署在廉价 Spot 实例上。
- **具体示例**：设置 `SAIL_CLUSTER__SHUFFLE_BACKEND__TYPE=celeborn` 并配置 Master 地址，单分区写满 1 GiB 自动触发 `soft`/`hard` 切分。
- **对应章节**：[第 02 篇](02-actor-distributed-execution-and-shuffle.md)、[第 06 篇](06-production-tuning-pitfalls-and-faq.md)

---

## 四、Python UDF 与零拷贝层

### 21. Arrow C Data Interface（零拷贝跨语言内存标准）
- **通俗解释**：Apache Arrow 定义的极简 C 语言 ABI 规范，包含 `ArrowSchema`（72 字节）和 `ArrowArray`（80 字节）两个结构体（64 位平台每列一对共约 152 字节），通过传递物理内存起始指针与释放回调，让同一进程内的 Rust 和 Python（PyArrow）直接共享同一块列式内存，实现跨语言移交零拷贝。
- **具体示例**：Rust Worker 将 100 万行 Float64 数据移交给 Python PyArrow 时，移交本身耗时微秒级、零额外拷贝（后续 NumPy 读取计算仍需正常访存，且无空值原始数值列 `to_numpy()` 才保持零拷贝）。
- **对应章节**：[第 03 篇](03-python-udf-and-zero-copy-arrow.md)

### 22. PyO3 与 CPython GIL（全局解释器锁）
- **通俗解释**：PyO3 是 Rust 与 Python 互操作库，Sail 用它在 Rust Worker 进程内直接嵌入 CPython；GIL 是 CPython 的进程级互斥锁，同一时刻仅允许一个线程执行纯 Python 字节码，但 NumPy/PyArrow/PyTorch 等底层 C 扩展会在计算时主动释放 GIL。
- **具体示例**：纯 Python 循环 UDF 在单进程 16 核 Worker 上会被 GIL 锁在 1 核，改写为 `@arrow_udf` / `@pandas_udf` 或在 K8s 上拆成多个 1~2 vCPU 小 Pod（按 Pod/GIL 数量线性扩展）即可突破瓶颈。
- **对应章节**：[第 03 篇](03-python-udf-and-zero-copy-arrow.md)、[第 06 篇](06-production-tuning-pitfalls-and-faq.md)

### 23. `PyMapStream` 与 `py.detach`
- **通俗解释**：Sail 桥接异步 Tokio 数据流与同步 Python 迭代器 UDF 的核心机制。它在独立 OS 线程（`std::thread::spawn`）中运行 Python 防止饿死 Tokio 线程，每次等待上游批次时调用 `py.detach` 主动释放 GIL 防止死锁，输出端用容量为 16 的有界通道实施背压。
- **具体示例**：执行 `SELECT my_udf(x) FROM big_table LIMIT 10` 时，下游拿满 10 行立刻通过 `oneshot` 信号中断并干净回收 Python 线程。
- **对应章节**：[第 03 篇](03-python-udf-and-zero-copy-arrow.md)

### 24. `PySparkUdfPayload`（跨版本 UDF 反序列化桥）
- **通俗解释**：`sail-python-udf` 内部自动探测 PySpark 运行时版本（3.x 至 4.3），将客户端发来的 `cloudpickle` 字节流重组为目标版本原厂 `pyspark.worker.read_udfs` 期望的二进制帧，并借助 `LazyPyObject` 懒加载缓存可调用对象。
- **具体示例**：用户升级本地 PySpark 从 3.5 到 4.1 时，无需担心 Sail 反序列化协议不兼容。
- **对应章节**：[第 03 篇](03-python-udf-and-zero-copy-arrow.md)

---

## 五、Lakehouse 表格式、Catalog 与缓存层

### 25. 全算子化湖仓引擎（Operatorized Delta / Iceberg）
- **通俗解释**：Sail 没有在单台 Driver 内存里重放 Delta 日志或扫描 Iceberg Manifest，而是将元数据发现（`*DiscoveryExec`）、日志/清单重放（`DeltaLogReplayExec` / `IcebergManifestScanExec`）、行级删除合并与 OCC 原子提交全部做成了可分布式并行执行的 DataFusion 物理算子。
- **具体示例**：读取一张拥有 50 万个 Parquet 文件的 Delta 表时，日志重放与统计剪枝自动分布到所有 Worker 并行执行，Driver 彻底告别 OOM。
- **对应章节**：[第 04 篇](04-lakehouse-catalogs-delta-iceberg-cache.md)

### 26. Deletion Vector（删除向量）与 COW / MOR
- **通俗解释**：Delta Lake（及类似理念的 Iceberg Positional/Equality Delete）的行级删除优化。COW（Copy-on-Write）修改 1 行需重写整个 Parquet 文件；MOR（Merge-on-Read）只需写出一个极小的 Roaring Bitmap 删除向量文件标记已删行号，读取时动态过滤，大幅降低写放大。
- **具体示例**：执行 `DELETE FROM orders WHERE order_id = 42` 时，`sail-delta-lake` 的 `DeletionVectorRowsWriterExec` 仅写入几 KB 位图文件，秒级完成。
- **对应章节**：[第 04 篇](04-lakehouse-catalogs-delta-iceberg-cache.md)

### 27. Vended Credentials（临时存储凭证分发）与 `PrefixRoutingObjectStore`
- **通俗解释**：由 Unity Catalog 或 Iceberg REST Catalog 在鉴权后按表动态下发短时效、最小权限的云存储凭证（如 AWS STS / Azure SAS）。Sail 用 `PrefixRoutingObjectStore` 在同一 Bucket 内按表路径前缀路由凭证，集群模式下 Worker 按需向 Driver 动态拉取和续期，无需在 Worker 环境变量里存放任何永久密钥。
- **具体示例**：同一 `s3://corp-lake` 桶下的财务表与市场表自动使用不同临时 STS Token 访问，互不越权。
- **对应章节**：[第 04 篇](04-lakehouse-catalogs-delta-iceberg-cache.md)

### 28. 四层 `Moka` 对象存储缓存（`sail-cache`）
- **通俗解释**：基于高并发缓存库 `moka` 构建的四层精细缓存：目录列举缓存（默认关）、Parquet 元数据 Footer 缓存（默认全局）、列统计信息缓存（默认全局）和热点字节区间缓存（默认全局上限 256 MiB，单条上限 16 MiB 防大扫描污染）。
- **具体示例**：BI 看板反复查询同一张 5,000 文件的裸 Parquet 表时，第二次查询的 S3 Footer `GET` 次数从上万次降至 0 次（裸目录 `LIST` 仍会发生，除非手动开启 `file_listing_cache`）。
- **对应章节**：[第 04 篇](04-lakehouse-catalogs-delta-iceberg-cache.md)、[第 06 篇](06-production-tuning-pitfalls-and-faq.md)

---

## 六、容错、优化演进与运维监控层

### 29. AQE（自适应查询执行，Adaptive Query Execution）
- **通俗解释**：在分布式查询运行期间，根据每个阻塞 Shuffle 阶段实际产出的真实字节数和行数，动态调整尚未执行的后半段物理计划（如合并小分区、动态切换 Broadcast Join、自动拆分数据倾斜分区）。Sail `0.8.0` 目前偏静态 CBO，但已在 `RangeShuffle` 中具备运行时拓扑改写雏形。
- **具体示例**：某表静态估算 10 GB，实际过滤后仅剩 5 MB，成熟 AQE 会在运行时将其自动切为 Broadcast Join。
- **对应章节**：[第 05 篇](05-fault-tolerance-gaps-and-roadmap.md)

### 30. 数据倾斜（Data Skew）与加盐（Salting）
- **通俗解释**：哈希重分区时某个热点 Key（如 `NULL` 或大 V 账号）汇聚了远超平均值的海量数据，导致 99 个 Task 秒完而 1 个 Task 长时间卡死或 OOM。在自动 Skew Join 落地前，常用工程解法是在 Join 键上拼接随机盐前缀（如 `0~15`）将热点打散到多个分区并行计算。
- **具体示例**：将倾斜订单表的 `user_id` 拼接随机后缀 `0..9`，同时将对应小维表复制 10 份匹配关联，消除单点瓶颈。
- **对应章节**：[第 05 篇](05-fault-tolerance-gaps-and-roadmap.md)、[第 06 篇](06-production-tuning-pitfalls-and-faq.md)

### 31. `MemoryPool`（算子内存池）与磁盘溢写（Spill）
- **通俗解释**：限制单个进程内 DataFusion 算子总内存占用的预算机制，Sail 支持 `unbounded`（默认）、`greedy`（先到先得）和 `fair`（多算子公平分配）三种模式；当内存触及上限时，支持溢写的算子会将中间状态以 Arrow IPC 流（可选 `lz4_frame` / `zstd` 压缩）暂存到 `runtime.temporary_files.paths` 指定的本地 SSD 目录。
- **具体示例**：为 32 GiB 的 K8s Worker 开启 `fair` 内存池（上限 16 GiB）并挂载本地 NVMe 盘，防止单条大排序把同容器内其他租户查询一起拉入 OOMKilled。
- **对应章节**：[第 05 篇](05-fault-tolerance-gaps-and-roadmap.md)、[第 06 篇](06-production-tuning-pitfalls-and-faq.md)

### 32. `system.*` 系统表与 `fjall` 嵌入式存储
- **通俗解释**：Sail 通过 `sail-catalog-system` 暴露的只读内部观测表，可直接用标准 SQL 查询活跃会话、作业事件、配置变更与指标采样；底层 `sail-system-store` 支持纯内存模式，也支持基于纯 Rust LSM-Tree 引擎 `fjall` 的磁盘持久化模式。
- **具体示例**：配置 `SAIL_CATALOG__SYSTEM__STORE=disk` 与磁盘路径后，即使长时间运行高并发 BI 服务，系统事件也不会吃光 Driver 内存。
- **对应章节**：[第 04 篇](04-lakehouse-catalogs-delta-iceberg-cache.md)、[第 05 篇](05-fault-tolerance-gaps-and-roadmap.md)、[第 06 篇](06-production-tuning-pitfalls-and-faq.md)
