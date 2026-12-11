# 03 告别 PySpark 序列化噩梦：Rust 与 Arrow 零拷贝 Python UDF 原理

在实际的数据工程和 AI 特征工程里，纯 SQL 往往解决不了所有问题：你可能需要用 Python 调一段正则清洗文本、用 NumPy/SciPy 算一个统计特征，或者在分布式数据流里批量跑一个轻量级机器学习推理模型。在传统 PySpark 里，只要写了一个 Python UDF，作业速度就会断崖式暴跌。而 LakeSail 通过 **Rust 进程内嵌入 Python + Apache Arrow 零拷贝内存共享**，从根源上终结了这场延续十余年的序列化噩梦。

---

## 一、前置背景知识（零门槛）

要看懂 Sail 在 Python UDF 上的降维打击，先理解三个非常接地气的概念：**跨进程序列化税**、**Arrow C Data Interface**，以及 **PyO3 进程内嵌入**。

### 1. 什么是跨进程序列化税？

想象你（JVM 进程）和你的同事（Python 进程）坐在两间完全隔开的屋子里，只能通过墙壁上一个小窗口递纸条交流。你想让同事帮你算 100 万个数字的平方：
- 你必须先把内存里排好队的 100 万个数字，逐个翻译成纸条上的文字格式（序列化），塞过窗口（Socket / Pipe 进程间通信，产生内核态数据拷贝）。
- 同事收到纸条后，再逐个翻译回自己的草稿本（反序列化），算完平方，再重新写成纸条塞回窗口。
- 你收到后再翻译回自己的内存格式。

你会发现，真正算平方可能只花了 1 毫秒，但 **来回抄纸条和递窗口花了 99 毫秒**。这就是大数据领域臭名昭著的 **序列化税**。

### 2. 什么是 Arrow C Data Interface（零拷贝标准）？

如果两套系统都在 **同一个进程** 里，而且大家约定使用 **完全相同的列式内存排版**（Apache Arrow），那就根本不需要抄纸条了。**Arrow C Data Interface** 定义了两个极简的 C 语言结构体（`ArrowArray` 和 `ArrowSchema`），里面只存着 **数据在内存里的起始地址指针、长度和数据类型描述**。

Rust 要把 100 万行数据交给 Python（PyArrow）处理时，只需要把这两个不到 100 字节的指针结构体递过去，Python 就能直接读取同一块物理内存——**零序列化、零内存拷贝、耗时在微秒级**。

### 3. 什么是 PyO3？

PyO3 是 Rust 生态里最成熟的 Python 互操作库。它既可以让 Rust 代码编译成 Python 扩展包，也可以让 **一个 Rust 程序直接在自己的进程内部启动并嵌入 CPython 解释器**，像调用普通函数一样直接执行 Python 代码，同时把 Arrow 指针无缝交给 `pyarrow`。

---

## 二、现有方案的痛点与竞品对比

为了给 PySpark UDF 提速，业界过去十年做了不少努力，但受限于 JVM 的底层隔离，始终没能彻底消除跨进程鸿沟：

### 1. 传统 PySpark 普通 UDF（行式 Pickle 噩梦）

在经典 PySpark 中，JVM Executor 会通过操作系统 fork 出一堆独立的 Python Worker 子进程。数据从 JVM 堆外内存转换成行式对象，通过 **CloudPickle** 序列化后经由本地 Socket 发给 Python 进程，逐行算完再 Pickle 回来。吞吐量极低，CPU 大部分耗在编解码和系统调用上。

### 2. PySpark Pandas UDF / Arrow UDF（依然绕不开跨进程）

Spark 后来引入了基于 Arrow 的向量化 Pandas UDF 和 Arrow UDF，把传输格式从 Pickle 换成了 **Arrow IPC 字节流**，速度提升了好几倍。但是，**JVM 和 Python 依然是两个完全隔离的操作系统进程**！数据依然需要经历“JVM 内存 → 序列化为 Arrow IPC 字节流 → 操作系统 Socket 拷贝 → Python 进程反序列化”的往返折腾，而且还要额外运维一套脆弱的 Python Daemon 进程池。

### 3. 混合加速器（Comet / Auron / Gluten）

即便装上了 Comet 或 Auron，由于 Python Worker 调度牢牢掌握在 Spark JVM 手里，一旦查询里出现 Python UDF，原生引擎往往必须先通过 JNI 把数据交回 JVM，再由 JVM 通过 Socket 发给 Python 子进程——链条反而变得更长。

| 对比维度 | 传统 PySpark 行式 UDF | PySpark Pandas / Arrow UDF | LakeSail（Sail）Python UDF |
| :--- | :--- | :--- | :--- |
| 进程拓扑 | JVM 进程 + 独立 Python 子进程 | JVM 进程 + 独立 Python 子进程 | 单一 Rust Worker 进程内嵌入 Python |
| 跨语言传输方式 | 本地 Socket + Pickle 行式序列化 | 本地 Socket + Arrow IPC 流拷贝 | 进程内 Arrow C Data Interface（零拷贝） |
| 数据内存拷贝次数 | 多次（序列化 + 内核态拷贝 + 反序列化） | 至少两次（跨进程 Socket 往返拷贝） | 几乎为零（仅传递内存指针） |
| 运维与故障隔离 | 需管理外部 Python Daemon 池 | 需管理外部 Python Daemon 池 | 无外部子进程，随 Worker 统一生命周期 |
| 支持的 UDF 类型 | Scalar / UDTF | Scalar / Grouped Map / Agg / MapIter | 完整覆盖 Scalar、Pandas、Arrow、UDAF、UDTF |

---

## 三、核心设计原理与架构权衡

LakeSail 在 `sail-python-udf` 中把 Python UDF 做成了 DataFusion 的一等公民算子，整条数据流都在同一块物理内存上流转：

```text
  [ Rust Worker 进程（单一地址空间）]
  
    DataFusion 向量化算子（产出 Arrow RecordBatch，位于 Rust 堆内存）
                              │
                              ▼  [ 类型标准化：normalize_array / spark_arrow_array ]
                   对齐 Spark 与 PyArrow 类型规范
                              │
                              ▼  [ arrow-pyarrow + Arrow C Data Interface ]
                  仅传递 2 个指针结构体（零拷贝，零 Socket）
                              │
                              ▼  [ 进程内嵌入式 Python（PyO3）]
               执行用户函数：Scalar / Pandas / Arrow / UDAF / UDTF
                              │
                              ▼  [ Arrow C Data Interface 零拷贝回传 ]
                  将结果指针包装回 Rust Arrow ArrayRef
                              │
                              ▼
                  下游 DataFusion 算子继续 SIMD 向量化计算
```

这套看似简洁的架构背后，藏着三个非常扎实的工程设计：

1. **全谱系 PySpark UDF 语义覆盖**
   用户习惯了 PySpark 里五花八门的 UDF 写法，Sail 在 `sail-python-udf` 里对它们做了系统级映射：
   - **标量与迭代标量 UDF**（`PySparkUDF`、`PySparkScalarIterUDF`）：支持普通 Python 标量函数、Pandas Series 向量化函数和 PyArrow Array 函数。
   - **分组聚合与分组映射**（`PySparkGroupAggregateUDF`、`PySparkGroupMapUDF`、`PySparkCoGroupMapUDF`）：直接对接 `groupBy().applyInPandas()`、`applyInArrow()` 和 `cogroup().applyInPandas()`，由 DataFusion 先做好高速分组，再把整组 Arrow 内存块零拷贝交给 Python。
   - **分区级流式映射与表函数**（`PySparkMapIterUDF`、`PySparkUDTF`）：完整支持 `mapInPandas`、`mapInArrow` 以及返回多行多列的 Python UDTF。
2. **细致的 Arrow 类型桥接层**
   虽然 Rust 的 `arrow-rs` 和 Python 的 `pyarrow` 都遵循 Apache Arrow 规范，但细节上仍有差异（例如 `Utf8` 与 `LargeUtf8`、`Utf8View`、Spark 特有的时间戳精度与时区约定）。Sail 专门构建了 `conversion.rs` 和 `normalize_array` 转换层，只在类型不完全一致时做最小限度的轻量规范化，保证常规列式数据（如数值、基础字符串、定长数组）严格走零拷贝通道。
3. **批处理攒批（Batching）平摊 Python 解释器开销**
   即使数据零拷贝，频繁获取 Python 全局解释器锁（GIL）并进入 Python 函数调用栈依然有固定开销。Sail 在执行链路中借助 `PySparkBatchCollectorUDF` 与流式缓冲机制，将零碎的小批次合并成合适大小的 Arrow 批次再一次性交给 Python，大幅摊薄跨语言切换成本。

---

## 四、性能收益与适用边界

把 Python 搬进 Rust 进程内部并用 Arrow 零拷贝对接后，带来的收益是颠覆性的：
- **消除 I/O 与序列化瓶颈**：对于 Pandas UDF 和 Arrow UDF，数据传输开销几乎归零，用户代码的执行速度直接逼近纯单机 PyArrow / NumPy 的极限。
- **架构极简、内存可控**：告别了 PySpark 里经常出现的“JVM 活着但 Python Worker 僵尸进程泄漏内存”的运维噩梦，一个 Worker 容器里只有干净的统一内存视图。

但工程世界没有银弹，进程内嵌入 Python 也有两个非常明确的 **权衡与边界**：

- **CPython GIL 并发锁竞争**：这是进程内嵌入 Python 最大的物理限制。在传统多进程 PySpark 里，每个 Python 子进程有独立的 GIL，互不干扰；而在 Sail 单个 Rust Worker 进程内，如果同时有 16 个 Tokio 线程都在跑重度纯 Python 循环（而非释放了 GIL 的 NumPy/PyArrow C 扩展），它们就会在同一个 GIL 上排队竞争。因此，在 Sail 中编写 Python UDF 时，**强烈推荐使用 Pandas / PyArrow 向量化 UDF**（底层 C/C++ 计算会自动释放 GIL），或者在 K8s 上部署更多小核数的 Worker Pod 来换取进程级并行度。
- **错误隔离边界变薄**：由于 Python 和 Rust 共享进程地址空间，如果用户 UDF 里调用了某个带严重 Bug 的 C 扩展触发了段错误（Segfault），可能会连带导致整个 Rust Worker 进程崩溃（好在 K8s 与调度器可将其隔离并重启，不会污染其他节点）。

---

## 五、下一步看源码

理解了 Rust 嵌入 Python 与 Arrow 零拷贝的底层原理后，可以继续阅读配套源码导读的第四章 [../study-guide/04-python-udf-and-arrow-ffi.md](../study-guide/04-python-udf-and-arrow-ffi.md)，进入 `sail-python-udf` 看看 `TryToPy`、`arrow-pyarrow` 桥接以及各类 PySpark UDF 是如何封装成 DataFusion 扩展算子的。
