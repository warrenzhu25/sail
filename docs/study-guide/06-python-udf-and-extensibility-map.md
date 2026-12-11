# 第 06 篇：Python UDF 执行机制与二次开发实战切入点

> 在 PySpark 生态中，Python UDF 往往是性能黑洞。Sail 选择用 `PyO3` 在 Rust 进程内直接嵌入 CPython 并借助 Arrow 零拷贝交互，彻底重塑了 UDF 执行路径。本篇前半段深入 `sail-python-udf` 源码，后半段则为你整理一份清晰的“改代码实战地图”。

---

## 1. 进程内 Python UDF 架构：`sail-python-udf`

传统 Apache Spark 执行 Python UDF 时，JVM Executor 必须通过本地 Socket 连接独立的 Python Worker 子进程，将数据序列化过去、算完再序列化回来。而 Sail 本身是原生 Rust 进程，直接在进程内通过 `PyO3` 初始化 CPython，并借助 `arrow-pyarrow` 实现 Rust Arrow `Array` / `RecordBatch` 与 Python `pyarrow.Array` / `pyarrow.RecordBatch` 之间的 C Data Interface 零拷贝交换。

### 1.1 覆盖全家族的 PySpark UDF 形态

打开 `crates/sail-python-udf/src/udf/`，可以看到 Sail 针对 PySpark 不同粒度的 UDF 实现了完整适配：

| 实现文件 | 核心结构体 / 类型 | 对应 PySpark API 与执行方式 |
| :--- | :--- | :--- |
| `pyspark_udf.rs` | `PySparkUDF` (`Batch` / `ArrowBatch` / `ScalarPandas` / `ScalarArrow`) | 普通标量 `@udf`、`@pandas_udf` 与 Spark 4.0 原生 `@arrow_udf`，实现 DataFusion `ScalarUDFImpl` |
| `pyspark_scalar_iter_udf.rs` | `PySparkScalarIterUDF` (`ScalarPandasIter` / `ScalarArrowIter`) | 迭代器标量 UDF，在逻辑分析阶段被 `ExtractScalarIteratorUDF` 提取为分区流算子 |
| `pyspark_map_iter_udf.rs` | `PySparkMapIterUDF` | `df.mapInPandas()` / `df.mapInArrow()`，通过 `MapPartitionsExec` 驱动 |
| `pyspark_group_map_udf.rs` | `PySparkGroupMapUDF` | `df.groupby(...).applyInPandas()` / `applyInArrow()` |
| `pyspark_cogroup_map_udf.rs` | `PySparkCogroupMapUDF` | `df1.groupby(...).cogroup(df2.groupby(...)).applyInPandas()` |
| `pyspark_udaf.rs` | `PySparkUDAF` | 聚合型 Pandas/Arrow UDF（配合 `accumulator.rs`） |
| `pyspark_udtf.rs` | `PySparkUDTF` | Spark 3.5+ 表值函数 `@udtf`（`TableFunction`） |

### 1.2 跨版本反序列化兼容：`cereal/pyspark_udf.rs`

PySpark 客户端通过 Spark Connect 发过来的 UDF `command` 字段，本质上是 `cloudpickle` 序列化后的字节流，而且不同版本的 PySpark（3.x、4.0、4.1、4.2、4.3）对 `pyspark.worker.read_udfs` 的流式帧头格式要求各不相同。

`crates/sail-python-udf/src/cereal/pyspark_udf.rs` 中的 **`PySparkUdfPayload`** 非常聪明地复用了 Python 侧原生反序列化器：
1. `PySparkUdfPayload::build` 根据探测到的运行时 `PySparkVersion`（`V3` / `V4_0` / `V4_1` / `V4_2` / `V4_3`），将 `eval_type`、配置键值对、`input_types` Schema JSON 与 `command` 字节重新封装成目标版本 `pyspark.worker` 期望的标准二进制帧；
2. `PySparkUdfPayload::load` 在首次执行时（通过 `LazyPyObject` 懒加载缓存，见 `crates/sail-python-udf/src/lazy.rs`）把字节包裹进 `io.BytesIO`，直接调用 `pyspark.worker.read_udfs(CPickleSerializer(), ...)` 还原出可调用的 Python 函数对象。

这样既无需用 Rust 重写复杂的 `cloudpickle` 解析器，又能自动跟进 PySpark 多版本演进。

### 1.3 GIL、Tokio 与背压的精妙解耦：`PyMapStream`

在 Rust 异步引擎里内嵌同步的 Python 解释器，最容易踩的坑是**在 Tokio 工作线程里直接拿 GIL 阻塞整个异步执行器，或者在持有 GIL 时同步等待下游导致死锁**。

`crates/sail-python-udf/src/stream.rs` 中的 **`PyMapStream`** 与 **`PyInputStream`** 给出了教科书级的解法：

```text
DataFusion 上游 SendableRecordBatchStream (Tokio 异步流)
        |
        v  (在专用 OS 线程 std::thread::spawn 中运行 Python)
PyInputStream::__next__()
   ├── 1. py.detach(|| handle.block_on(state.lock().await.next()))
   │      -> 主动释放 Python GIL，阻塞等待 Tokio 上游吐出下一个 RecordBatch
   │      -> 同时 select! 监听 oneshot 停止信号，下游取消时立即退出
   └── 2. batch.try_to_py(py, large_var_types)
          -> 重新拿回 GIL，通过 arrow-pyarrow 零拷贝转成 PyArrow RecordBatch 交给 Python 迭代器
        |
        v  Python UDF 迭代产出结果批次 -> RecordBatch::from_pyarrow_bound()
tokio::sync::mpsc::channel(16)  (带背压的有界通道 OUTPUT_CHANNEL_BUFFER = 16)
        |
        v
ReceiverStream<Result<RecordBatch>> ---> DataFusion 下游算子
```

注意几个极其关键的工程细节：
- **专用 OS 线程而非 `tokio::spawn`**：源码注释明确写着，由于 Python 迭代器内部存在阻塞拉取，必须用 `std::thread::spawn` 隔离，防止饿死 Tokio 核心调度线程；
- **`py.detach(...)` 释放 GIL**：在等待上游 I/O 或计算数据时释放 GIL，允许同进程内其他分区的 Python UDF 线程并行推进；
- **有界背压与取消信号**：输出端使用容量为 16 的有界 `mpsc::channel`，配合 `oneshot` 停止信号，如果下游触发 `LIMIT 10` 提前终止，Drop `PyMapStream` 时会立刻唤醒并优雅回收 Python 线程。

---

## 2. 二次开发切入点与改代码实战指南

读完前五篇与本篇，如果你想基于 Sail 做定制开发或向社区提 PR，下面这份“按需定位”的实战地图能帮你迅速找到修改入口与验证方法。

### 场景 A：新增一个 Spark 兼容内置函数

1. **先查上游**：检查 `datafusion-functions` 和 `datafusion-spark` 是否已有完全等价实现；若语义一致，只需在 `crates/sail-plan/src/function/scalar/`（或 `aggregate.rs` / `window.rs`）中添加路由映射即可。
2. **需要自研实现**：
   - 在 `crates/sail-function/src/{scalar,aggregate,window}/` 下新建模块，实现 `ScalarUDFImpl` / `AggregateUDFImpl` / `WindowUDFImpl`；
   - 在 `crates/sail-plan/src/function/` 对应分类模块中注册函数名及参数类型适配（注意 Spark 隐式类型转换与 `NULL` 处理）。
3. **验证**：编写单元测试，并在 `crates/sail-gold-test`（基于 `insta` 快照测试框架）或 Python 端 PySpark 兼容性测试集中补充用例。

### 场景 B：新增一条逻辑或物理优化规则

1. **逻辑层**：
   - 在 `crates/sail-logical-optimizer/src/` 下新增实现 `AnalyzerRule` 或 `OptimizerRule` 的结构体；
   - 在 `crates/sail-logical-optimizer/src/lib.rs` 的 `default_analyzer_rules()` 或 `default_optimizer_rules()` 中按依赖顺序插入（注意与 `TypeCoercion`、子查询去关联规则的先后关系）。
2. **物理层**：
   - 在 `crates/sail-physical-optimizer/src/` 下实现 `PhysicalOptimizerRule`；
   - 在 `crates/sail-physical-optimizer/src/lib.rs` 的 `get_physical_optimizers()` 中找到正确阶段挂载（如需要在 `JoinSelection` 之前还是在 `RewriteExplicitRepartition` 之后）。

### 场景 C：新增自定义逻辑/物理算子（支持分布式执行）

1. 在 `crates/sail-logical-plan/src/` 定义 `UserDefinedLogicalNodeCore`；
2. 在 `crates/sail-physical-plan/src/` 定义对应的 `ExecutionPlan`；
3. 在 `crates/sail-session/src/planner.rs` 的 `ExtensionPhysicalPlanner` 中添加逻辑节点到物理节点的翻译分支；
4. **切勿遗漏分布式序列化**：在 `crates/sail-execution/src/proto/`（`encode.rs`、`decode.rs`、`codec.rs` 及对应 `.proto` 文件）中为新物理算子补充编解码逻辑，否则在 Local Cluster / K8s 集群模式下派发任务到 Worker 时会报编解码错误！

### 场景 D：接入一个新的企业内部 Catalog

1. 参考 `crates/sail-catalog-memory` 或 `crates/sail-catalog-iceberg`，新建 `crates/sail-catalog-<name>`；
2. 实现 `crates/sail-catalog/src/provider/mod.rs` 中的 `CatalogProvider` Trait（按需覆写 `canonical_namespace`、`case_insensitive_identifiers`、`vended_credentials_enabled` 及湖仓提交钩子）；
3. 在 `crates/sail-common/src/config/` 添加对应配置项，并在 `crates/sail-session/src/catalog.rs` 的 `create_catalog_manager` 中注册构建逻辑。

### 场景 E：开发规范与防踩坑清单

- **严守 Workspace Clippy 红线**：切记根目录 `Cargo.toml` 禁用了 `unwrap_used`、`expect_used`、`panic`、`dbg_macro`、`todo`，提交代码前务必运行 `cargo clippy --workspace --all-targets`。
- **绝不在 Actor `receive()` 中长时间阻塞**：在 `DriverActor`、`WorkerActor`、`SessionManagerActor` 中修改代码时，任何网络 RPC 或重型 I/O 都应通过 `ctx.spawn(...)` 异步执行完成后再通过 `handle.send(...)` 回传消息，避免卡死整个 Actor 邮箱。
- **区分本地与集群测试**：修改 `sail-physical-optimizer`、`sail-delta-lake` 或 `sail-object-store` 时，除了单机模式，务必在 `LocalCluster` 模式下验证跨 Worker 计划序列化、Shuffle 与 Vended Credentials 拉取是否正常。

---

## 本篇小结

- `sail-python-udf` 通过进程内 `PyO3`、`arrow-pyarrow` 零拷贝、`PySparkUdfPayload` 跨版本帧封装，以及 `PyMapStream` 的“专用 OS 线程 + `py.detach` 释放 GIL + 有界背压通道”设计，兼顾了极致性能与异步运行时安全。
- 借助清晰的 Crate 分层，无论是加函数、加优化规则、加分布式物理算子还是接新 Catalog，都有唯一且可预测的代码切入点。

如果需要随时速查专业名词或 Crate 映射，请翻阅 [glossary.md](glossary.md)。
