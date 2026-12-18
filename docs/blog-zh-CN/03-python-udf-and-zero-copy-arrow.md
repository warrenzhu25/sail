# 03 告别 PySpark 序列化噩梦：Rust 进程内嵌入 Python 与 Arrow 零拷贝深度解析

在真实的数仓清洗、特征工程与 AI 批量推理场景中，纯 SQL 永远不可能包打天下：你经常需要用 Python 正则清洗半结构化文本、调用 NumPy / SciPy 计算统计特征、或者在分布式数据流里批量运行一个轻量级 ONNX（开放神经网络交换模型格式） / PyTorch（主流开源深度学习框架）模型。

但在传统 PySpark 工程师的记忆里，有一条流传十年的血泪铁律：**“能用内置 SQL 表达的，绝对不要写 Python UDF，一写就慢十倍。”**

LakeSail 在 `sail-python-udf` 中彻底重写了这条规则——把 CPython 解释器直接搬进 Rust Worker 进程内部，用 **Arrow C Data Interface 零拷贝** 打通内存边界，并用一套教科书级的 **`PyMapStream` 异步-同步解耦架构** 同时避开了 Tokio 线程饿死与 GIL 死锁陷阱。本章带你把这套机制的底层原理、跨版本反序列化细节、并发账本与工程边界彻底吃透。

---

## 一、前置背景知识：四个底层概念算清性能账

### 1. 跨进程序列化税有多重？（一道直观的带宽算术题）

假设你要用 Python 对 **1000 万行**数据做特征转换，每行占 64 字节，总数据量约 **640 MB**。

在传统 PySpark 中，JVM Executor 和 Python Worker 是两个完全隔离的操作系统进程，只能通过本地 Loopback Socket（本机回环网络套接字）或 Pipe（操作系统进程间管道）通信：
1. **数据拷贝与编解码**：JVM 需要把 640 MB 数据序列化成字节流（约写入 640 MB），经由内核 Socket 缓冲区拷贝到内核态（+640 MB），再由 Python 进程从内核态拷贝到用户态（+640 MB），再反序列化重建 Python/PyArrow 对象（+640 MB）；
2. **结果回传**：算完之后，同样的 4 步再原路倒腾回来。

算下来，仅仅为了让 Python 摸到这 640 MB 数据并还回来，操作系统和 CPU 就要额外吞吐 **超过 5 GB（约 8 倍放大）的内存拷贝流量**，外加沉重的系统调用上下文切换（`write`/`read`）与 Pickle（Python 内置对象序列化协议） / IPC 编解码开销。如果走传统行式 Pickle UDF，大量 CPU 时间全耗在“抄纸条递窗口”上，真正执行业务逻辑的占比极低。

### 2. Apache Arrow C Data Interface：152 字节/列的零拷贝契约

如果 Rust 和 Python 运行在 **同一个操作系统的虚拟地址空间（同一进程）** 里，且双方底层都采用 **完全相同的 Apache Arrow 列式内存布局**，情况会发生质变。

**Arrow C Data Interface** 是 Apache Arrow 定义的一套跨语言 ABI（二进制级接口规范，约定结构体内存布局与调用规则）标准，核心只有两个固定大小的 C 结构体（在 64 位平台上每列一对共 **152 字节**，与数据行数完全无关）：
- **`ArrowSchema`**（**72 字节**，含 `format`、`name`、`metadata`、`flags`、`n_children`、`children`、`dictionary`、`release`、`private_data`）；
- **`ArrowArray`**（**80 字节**，含 `length`、`null_count`、`offset`、`n_buffers`、`n_children`、`buffers`、`children`、`dictionary`、`release`、`private_data`）。

当 Rust 要把内存中那 640 MB（1000 万行）数据交给 Python 的 `pyarrow` 处理时，**不需要拷贝哪怕一个业务字节**：Rust 只需在堆上分配这对描述结构体（若是多列 `RecordBatch`，则按 StructArray 导出，每子列各附一对结构体）交给 `pyarrow`，并把底层 Arrow Buffer 的引用计数加一。Python 拿到指针后直接原地读取同一块物理内存；用完后调用 `release` 回调通知 Rust 归还引用计数。整套跨语言移交耗时在 **微秒级**，移交本身的内存带宽开销趋近于 **0**。

### 3. PyO3：把 CPython 直接嵌进 Rust 二进制

**PyO3**（Sail `0.8.0` 使用 `0.29.0`）是 Rust 生态最成熟的 Python 双向绑定库。它不仅能把 Rust 编译成给 Python 调用的 `.so` 扩展包，还能反向运行——让一个纯 Rust 可执行文件（`sail`）在启动时直接链接 `libpython`、在自己进程内部初始化完整的 CPython 解释器，像调用普通函数一样直接执行用户的 Python 代码，并配合 `arrow-pyarrow` 无缝传递 Arrow C Data Interface 指针。

### 4. Python GIL：进程内嵌入必须直面的物理墙

**GIL**（Global Interpreter Lock，全局解释器锁）是标准 CPython 解释器的一把进程级全局互斥锁：同一时刻，同一个 CPython 进程内只能有一个 OS 线程执行 Python 字节码。

但关键细节在于 **C 扩展会主动释放 GIL**：
- 如果你的 UDF 写的是纯 Python `for` 循环逐行拼接字符串，GIL 会全程被锁死，单进程多核无法并行；
- 如果你的 UDF 调用的是 **PyArrow、NumPy、Pandas 向量化算子、SciPy、ONNX Runtime 或 PyTorch**，这些库的底层 C/C++/Rust 代码在进入密集计算前都会释放 GIL，多个线程可以在同一进程内真正打满全部 CPU 核心！

理解这一点，是后面用好 LakeSail Python UDF 并发调优的关键前提（未来 Python 3.13t/3.14t 的自由线程 PEP 703 [Python 增强提案，支持可选关闭 GIL] 也在逐步松绑这一限制，详见第 05 篇）。

---

## 二、四类方案横向对比：为什么混合加速器救不了 Python UDF？

过去十年，Spark 社区为了缓解 Python UDF 性能灾难做了多轮演进，但只要 JVM 外壳还在，就始终跨不过进程隔离的鸿沟：

| 方案 | 进程拓扑与传输路径 | 拷贝与并发特征 |
| :--- | :--- | :--- |
| **传统 PySpark 行式 UDF** | JVM + 外部 Python 子进程；Socket + Pickle 行式序列化 | 极多次拷贝；多进程独立 GIL，但需维护易泄漏的 Python Daemon（常驻后台守护进程）池 |
| **PySpark Pandas / Arrow UDF** | JVM + 外部 Python 子进程；Socket + Arrow IPC 流 | 至少 4 次往返跨界拷贝；多进程独立 GIL，仍需外部 Daemon 池 |
| **混合加速器（Comet / Auron / Gluten）** | 原生库 → JNI → JVM → Socket → 外部 Python 子进程 | 多一道 JNI 回退桥接，链条反而更长；多进程独立 GIL |
| **LakeSail（`sail-python-udf`）** | **单一 Rust Worker 内嵌 CPython**；Arrow C Data Interface 指针移交 | **跨语言边界零拷贝**（Arrow→pandas 在含空值/字符串时仍有进程内拷贝）；单进程共享 GIL（向量化 C 扩展释放 GIL），无外部子进程 |

特别值得留意混合加速器的尴尬之处：即便你给 Spark 装了 Comet 或 Auron，因为 Python Worker 进程池的生命周期牢牢绑在 JVM 侧，一旦 SQL/DataFrame 里夹了一个 Python UDF，原生内核不得不先通过 JNI 把数据退回给 JVM，再由 JVM 通过 Socket 发给 Python 子进程——链条不但没缩短，反而多了一道折腾。

---

## 三、全谱系 UDF 支持与跨版本反序列化黑科技

### 1. 覆盖 PySpark 全家族 UDF 形态

LakeSail 在 `sail-python-udf` 中把 PySpark 五花八门的 UDF 全部做成了一等公民算子，直接嵌入 DataFusion 的表达式求值与物理计划执行中：

| 内部核心结构体 | 对应 PySpark API | 执行与接入方式 |
| :--- | :--- | :--- |
| `PySparkUDF` | `@udf`、`@pandas_udf`、Spark 4.0/4.1 `@arrow_udf` | 实现 DataFusion `ScalarUDFImpl`（通过 `with_blocking_python` 内的 `tokio::task::block_in_place` 调用，避免饿死 Tokio 线程池） |
| `PySparkScalarIterUDF` | 迭代器型 `@pandas_udf(Iterator[Series])` / `@arrow_udf` | 在逻辑分析阶段由 `ExtractScalarIteratorUDF` 提取为独立分区流算子，跨批次复用初始化状态（如只加载一次 ML [机器学习] 模型权重） |
| `PySparkMapIterUDF` | `df.mapInPandas()` / `df.mapInArrow()` | 通过 `MapPartitionsExec` 驱动，整分区流式映射，支持任意改变行数与输出 Schema |
| `PySparkGroupMapUDF` | `df.groupBy().applyInPandas()` / `applyInArrow()` | DataFusion 先做高速分布式分组，再将每个分组的 Arrow 批次零拷贝交给 Python |
| `PySparkCoGroupMapUDF` | `df1.groupBy().cogroup(df2.groupBy()).applyInPandas()` | 双流协同分组后同时零拷贝传入两组数据 |
| `PySparkUDAF` | 聚合型 Pandas / Arrow UDF | 配合自定义 `accumulator.rs` 接入 DataFusion 聚合算子框架 |
| `PySparkUDTF` | Spark 3.5+ 表值函数 `@udtf` | 实现 `TableFunction`，支持单行输入吐出多行多列结果 |

### 2. 跨版本 CloudPickle 反序列化：`PySparkUdfPayload`

当用户在 PySpark 客户端写下一个 `@pandas_udf` 时，客户端并不是把 Python 源码发给服务端，而是用 **`cloudpickle`**（支持序列化函数闭包与动态对象的增强版 Pickle 库）把函数闭包（连同引用的外部变量）序列化成一坨二进制 `command` 字节流，塞进 Spark Connect 的 Protobuf 里发过来。

这里藏着一个极其棘手的工程雷区：**不同版本的 PySpark（3.5、4.0、4.1、4.2、4.3）在 `pyspark.worker.read_udfs` 里约定的二进制帧头格式是不一样的**！如果用 Rust 从头手写一个 `cloudpickle` 解析器，不仅工作量堪比重写半个 Python 解释器，而且 PySpark 每发一个新小版本就会炸。

Sail 在 `cereal/pyspark_udf.rs` 中的 **`PySparkUdfPayload`** 用了一个极聪明的“借力打力”方案：
1. **运行时版本自动探测**：自动探测当前嵌入环境里的 `PySparkVersion`（枚举覆盖 `V3`（3.x）、`V4_0`、`V4_1`、`V4_2`、`V4_3`）；
2. **标准帧重组**：`PySparkUdfPayload::build` 将 `eval_type`、Spark 配置键值对、`input_types` Schema JSON 与原始 `command` 字节，严格按照目标版本 `pyspark.worker` 期望的二进制协议重新拼装成内存帧；
3. **懒加载原厂反序列化**：借助 `LazyPyObject`（按算子实例首次执行时懒加载并缓存，避免每个批次重复反序列化），把内存帧包装成 `io.BytesIO`，直接调用 Python 原厂的 `pyspark.worker.read_udfs(CPickleSerializer(), ...)`，原汁原味还原出可调用的 Python 函数对象！

> **生产部署须知（Python 版本与依赖对齐）**：由于 `cloudpickle` 字节码强绑定 Python 次版本号，**客户端与 Sail Worker 的 Python 次版本（如均为 3.11 或 3.12）必须一致**，且 UDF 依赖的第三方包（如 `scikit-learn`、`torch`、`pyarrow`、`pandas`）需预先打入 Sail Worker 镜像中。

这种做法既实现了 100% 兼容用户复杂的闭包捕获与多版本 PySpark 客户端，又把维护成本降到了最低。

### 3. Arrow 类型规范化与攒批摊薄开销

虽然 Rust 的 `arrow-rs` 与 Python 的 `pyarrow` 都遵守 Apache Arrow 标准，但细节仍有微妙出入：
- **视图类型与大字符串**：Sail 读取 Parquet 默认启用 `parquet.schema_force_view_types = true`（将字符串读为 `Utf8View` 以加速 Rust 侧过滤），但部分旧版 PyArrow/Pandas 算子对 `Utf8View` 兼容不佳，需要通过 `conversion.rs` 和 `normalize_array` 做最小限度的规范化转换；常规数值（Int/Float/Decimal）、定长数组和标准字符串则严格走零拷贝通道。
- **攒批平摊 GIL 切换成本**：即使零拷贝，每次获取 GIL 并进入 Python 调用栈仍有几微秒的固定开销。对于行式或零碎小批次输入，Sail 通过 `PySparkBatchCollectorUDF` 将碎片批次合并成合适大小的 Arrow 批次（默认对齐 `execution.batch_size = 8192` 行）再一次性递给 Python，把跨语言调用开销平摊到几乎不可见。

---

## 四、核心架构解密：`PyMapStream` 如何根治 Tokio 阻塞与 GIL 死锁？

在异步 Rust 计算引擎里直接嵌入同步的 CPython，是系统编程里出了名的“深水雷区”。新手最容易踩中两个致命炸弹：

- **炸弹 1：在 Tokio 工作线程里直接跑 Python**。Tokio 的异步工作线程数通常等于 CPU 核数（如 8 个）。如果直接在 `tokio::spawn` 里跑一个耗时 2 秒的同步 Python UDF，或者在等待 Python 获取 GIL 时阻塞线程，很快就能把全部 8 个 Tokio 线程堵死，导致整个 Worker 的心跳、Shuffle 网络收发全部假死。
- **炸弹 2：拿着 GIL 去等上游异步流（死锁）**。假设分区 A 的 Python 迭代器正拿着 GIL，在 `__next__()` 里阻塞等待上游 DataFusion 吐出下一批数据；而上游 DataFusion 的某个算子本身又包含另一个需要抢 GIL 的 Python UDF——分区 A 占着 GIL 等上游，上游等 GIL 才能产数据，**瞬间死锁**！

Sail 在 `sail-python-udf` 中针对两类 UDF 分别设计了安全的运行时隔离：
- **标量 UDF（`PySparkUDF`）**：通过 `with_blocking_python` 调用 **`tokio::task::block_in_place(|| Python::attach(f))`**，通知 Tokio 多线程运行时在 Python 执行期间将其他异步任务迁移到备用线程，防止饿死调度器；
- **流式/迭代器 UDF（`PySparkMapIterUDF`、`PySparkScalarIterUDF`、`PySparkGroupMapUDF`、`PySparkCoGroupMapUDF`）**：在 `stream.rs` 中通过 **`PyMapStream`** 与 **`PyInputStream`** 实现彻底解耦：

```text
  [ Rust Worker 单一进程地址空间 ]

  DataFusion 上游 SendableRecordBatchStream (compute Tokio 运行时)
                           |
                           |  异步数据流 + oneshot 取消信号
                           v
  +------------------------------------------------------------------
  | 专用 OS 线程 (std::thread::spawn, 隔离于 Tokio 线程池之外)
  |
  | PyInputStream::__next__()
  |   Step 1: py.detach(|| handle.block_on(select! {
  |             batch = upstream.next() => ...,
  |             _ = stop_rx => 立即退出
  |           }))
  |           -> 主动释放 Python GIL 后再等待上游批次 (防死锁)
  |
  |   Step 2: 重拿 GIL, batch.try_to_py(py)
  |           -> Arrow C Data Interface 零拷贝移交指针给 PyArrow
  |
  | 用户 Python UDF (PyArrow / Pandas / NumPy / 模型推理)
  |           -> 向量化 C 扩展内部自动释放 GIL 并行计算
  |
  | 产出结果 -> RecordBatch::from_pyarrow_bound() (零拷贝回传)
  | 推送下游 -> py.detach(|| sender.blocking_send(batch)) (释放 GIL!)
  +------------------------------------------------------------------
                           |
                           v  tokio::sync::mpsc::channel(16)
                              (有界背压通道 OUTPUT_CHANNEL_BUFFER=16)
  DataFusion 下游算子 (ReceiverStream<Result<RecordBatch>>)
```

> **图注（首次出现术语速览）**：`oneshot` 是一种只能发送一次单值的异步通知通道，常用于传递取消信号。

请仔细品味这套设计里环环相扣的四个工程细节：

1. **专用 OS 线程隔离（`std::thread::spawn`）**：每个流式 Python UDF 实例在独立的操作系统线程中驱动 Python 迭代器，并捕获当前 `compute` Tokio 运行时的 `Handle::current()` 用于拉取上游。哪怕 Python 代码里写了 `time.sleep(10)` 或做重型同步计算，也不会饿死 Tokio 核心调度线程。
2. **双向 `py.detach(...)` 释放 GIL 防死锁**：不仅在 `PyInputStream::__next__()` 等待上游批次前主动调用 `py.detach` 归还 GIL，在向下游有界通道执行 `sender.blocking_send(batch)` 时也同样包裹在 `py.detach(...)` 中！这使得无论是上游慢还是下游满，当前线程在阻塞等待期间都不会占着 GIL，彻底杜绝了“持锁互等”死锁。
3. **16 批次有界背压通道**：Python 算出的结果不是无限塞进内存，而是推送到一个容量严格限制为 **`OUTPUT_CHANNEL_BUFFER = 16`** 的 `tokio::sync::mpsc::channel`。当下游消费变慢（如正在写磁盘或等网络 Shuffle）导致通道写满时，Python 线程会释放 GIL 并自然阻塞减速，限制在途批次数量以防内存失控。
4. **`oneshot` 瞬时取消机制**：如果用户的 SQL 写了 `SELECT my_udf(x) FROM billion_rows LIMIT 10`，下游拿满 10 行后立刻 Drop 掉 `PyMapStream`。Drop 钩子会先关闭输出通道再触发 `oneshot` 停止信号，正在等待上游的 `select!` 瞬间中断，干净优雅地终止专用 OS 线程，绝不浪费算力去跑完剩下的十亿行。

### 顺带一提：Python 自定义数据源（Python Data Source）

除了 UDF，Spark 4.0 还引入了用 Python 编写自定义数据源（`DataSourceReader` / `DataSourceWriter`）的能力。Sail 通过 `PythonPhysicalPlanner` 同样将其原生接入了进程内零拷贝管道，并提供了细粒度的背压与慢诊断配置：
- `python.data_source_write_channel_capacity`（默认 `8`）：控制写路径向 Python 推送 `RecordBatch` 的通道缓冲容量；
- `python.data_source_slow_read_warn_ms` / `python.data_source_slow_write_warn_ms`（默认均为 `30000` 毫秒）：当 Python 数据源单次读写超过 30 秒时自动输出告警日志，提醒开发者排查阻塞 I/O 或改用子进程隔离。

---

## 五、端到端追踪：一次向量化 Arrow / Pandas UDF 的内存轨迹

假设你在 PySpark 里写了这样一段原生 Arrow 批量打分代码，跑在 100 万行订单数据上：

```python
@arrow_udf("double")
def score_orders(amount: pa.Array, qty: pa.Array) -> pa.Array:
    return pc.multiply(pc.ln1p(amount), qty)
```

它在 Sail Worker 内部的完整轨迹如下：
1. **编译绑定**：Spark Connect 把 `score_orders` 的 `cloudpickle` 字节流发给 Driver；Driver 构造包含 `PySparkUDF(ScalarArrow)` 的物理计划，随任务 Protobuf 分发到 Worker。
2. **首次反序列化**：Worker 首次调用该算子时，`LazyPyObject` 通过 `PySparkUdfPayload::load` 调用 `pyspark.worker.read_udfs` 还原出 Python 函数对象并缓存；后续 122 个批次（`1,000,000 ÷ 8,192 ≈ 122`）零反序列化开销。
3. **跨语言零拷贝入参**：DataFusion 扫描 Parquet 解码出 8192 行的 `amount`（Float64）和 `qty`（Int64）连续内存数组，通过 `with_blocking_python` 切出 Tokio 调度并借助 `arrow-pyarrow` 导出两对 152 字节的 C Data Interface 结构体交给 `pyarrow.Array`，底层直接指向 Rust 堆上的同一块物理页。（若使用 `@pandas_udf`，跨语言到 PyArrow 同样零拷贝，但 `Arrow → pandas` 在列含空值或字符串时仍会产生一次进程内拷贝；纯数值无空值列可零拷贝转 NumPy。）
4. **释放 GIL 的向量化计算**：进入 `pyarrow.compute`（或 NumPy）C++ 内核后主动释放 GIL，在 SIMD 向量寄存器上高速算完 8192 个双精度浮点数。
5. **零拷贝回传**：结果数组通过 Arrow C Data Interface 包装回 Rust `Arc<dyn Array>`，无缝交回下游 DataFusion 算子继续过滤、聚合或写回 Delta 表。全程 **0 次 Socket 系统调用、0 次 Pickle 编解码、0 次跨进程拷贝**。

---

## 六、权衡、局限与生产最佳实践

把 Python 放进 Rust 进程内部，带来了极致的零拷贝吞吐，但也必须清醒地面对两个物理权衡，并掌握对应的工程对策：

### 1. CPython GIL 并发瓶颈与 K8s 进程级并行解法

假设你有一台 **16 核** 服务器，要跑一个无法向量化的**纯 Python 循环** UDF（比如用纯 Python 写复杂状态机解析专有日志格式）：
- **反面做法**：起 1 个 16 核的 Sail Worker Pod，设置 `worker_task_slots = 16`。结果 16 个分区线程同时争抢同一把 GIL，实际 CPU 利用率只能打到 **1 核（约 6%）**，剩下 15 核全部在空转等锁！
- **正确解法**：
  1. **首选算法向量化**：优先把 `@udf` 改写成 `@arrow_udf` 或 `@pandas_udf`，利用 PyArrow / NumPy / SciPy / 正则 C 扩展在底层自动释放 GIL；
  2. **K8s 拆分小核多 Pod**：对于确实无法释放 GIL 的纯 Python UDF，由于每个 Worker Pod 内只有 1 把 GIL，应拆分为 **小核数多 Pod**（例如 **1~2 vCPU [虚拟 CPU 核心] 的小 Pod**，使 Pod 数量接近目标并发度，吞吐随 Pod/GIL 数量线性扩展；若拆成 4 个 4 核 Pod，纯 Python 仍只能跑满约 4 核）。需注意拆分多 Pod 并非零成本：每个 Pod 会独立加载一份 CPython + PyArrow/Pandas（约 100~300 MB）以及业务模型权重（若有 GB 级 ML 模型需格外核算内存）。

### 2. 错误隔离边界变薄与崩溃爆炸半径

由于 Python 和 Rust 共享同一个进程地址空间，普通的 Python 异常（如 `ZeroDivisionError`、`ValueError`）会被 `PyErrExtractor` 安全捕获并转成标准 Spark 异常返回客户端，绝不会弄崩 Worker；但如果用户 UDF 引入了某个存在内存越界 Bug 的第三方 C/C++ 扩展并触发了 **段错误（Segfault / SIGSEGV，非法内存访问导致内核强行终止进程）**，整个 Rust Worker 进程会立即崩溃退出：
- **本地模式（`local`）**：Segfault 会连带杀死 Driver 与整个 Spark Connect 服务进程；
- **集群模式（`kubernetes-cluster`）**：崩溃会波及该 Worker 上正在同时运行的所有其他任务；若网络未立刻断开，Driver 最长可能等待心跳超时（默认 `worker_heartbeat_timeout_secs = 120` 秒）才摘除故障节点，且一条“毒药 UDF”在触发 `task_max_attempts = 3` 次尝试期间最多可能连续击倒 3 个 Worker。因此引入非托管 C 扩展 UDF 时，建议先在独立环境充分压测，并在集群内隔离专用 Worker 池。

---

## 七、本章小结与阅读导航

这一章我们完整拆解了 LakeSail 终结 PySpark Python UDF 性能噩梦的底层工程：
- **零拷贝底座**：单一 Rust 进程内通过 `PyO3` 嵌入 CPython，借助 Arrow C Data Interface（每列一对 72 B + 80 B = 152 B 的指针结构体）实现跨语言零拷贝移交，彻底消灭了传统 PySpark 约 8 倍放大的跨进程序列化流量。
- **全家族兼容与版本适配**：完整覆盖 Scalar、ScalarIter、MapIter、GroupMap、CoGroupMap、UDAF、UDTF，并通过 `PySparkUdfPayload` 动态对齐 PySpark 3.x 到 4.3 的原厂反序列化帧格式。
- **并发安全隔离**：标量 UDF 通过 `tokio::task::block_in_place` 防止饿死 Tokio；流式 UDF 通过 `PyMapStream` 的“专用 OS 线程 + 上下游双向 `py.detach` 释放 GIL + 16 批次有界背压通道 + `oneshot` 瞬时取消”化解 Tokio 阻塞与 GIL 死锁。

算子算得再快、UDF 零拷贝再爽，如果连不上公司的 Delta Lake、Apache Iceberg、AWS Glue 或 Unity Catalog，或者每次查 S3 都要花好几秒列目录和拉 Parquet Footer，整条查询依然快不起来。下一章 [第 04 篇](04-lakehouse-catalogs-delta-iceberg-cache.md)，我们将深入 Sail 的湖仓存储栈，看看纯 Rust 是如何把 Delta/Iceberg 彻底算子化、用七种 Catalog 和 Vended Credentials 打通多云安全访问，并用四层 `Moka` 缓存把对象存储尾延迟压到极限的。
