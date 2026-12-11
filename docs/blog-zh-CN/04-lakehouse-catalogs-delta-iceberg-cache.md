# 04 统一 Lakehouse 生态：Delta Lake、Iceberg、五大 Catalog 与对象存储缓存

一个分布式计算引擎跑得再快，如果读不了公司数据湖里的 Delta Lake 和 Apache Iceberg 表，连不上 AWS Glue、Hive Metastore 或 Unity Catalog，或者每次查 S3 对象存储都要花几秒钟列目录和拉 Parquet 元数据，那它就只能停留在跑分玩具阶段。LakeSail 在这一层投入了极高的工程密度，用纯 Rust 打通了 **开放表格式 + 统一元数据目录 + 四层对象存储缓存** 的完整 Lakehouse 闭环。

---

## 一、前置背景知识（零门槛）

在进入架构拆解前，先用生活化的类比理清 Lakehouse 里的三个核心组件：**表格式**（Table Format）、**元数据目录**（Catalog），以及 **对象存储的延迟特性**。

### 1. 什么是 Delta Lake 和 Apache Iceberg？

过去，人们直接把一堆 Parquet 文件扔进 S3 或 HDFS 目录里当“表”用。但这样很快会出大问题：两个任务同时往里写怎么办？改了一行数据难道要把整个 10GB 的文件重写一遍吗？表结构加了一列怎么兼容老文件？

**Delta Lake** 和 **Apache Iceberg** 就是为了解决这些问题而诞生的 **湖仓表格式**。你可以把它们理解成“贴在 Parquet 文件堆外面的事务账本”：
- 每次写入、更新或删除，都会生成一条带版本号的元数据日志（Delta 的 `_delta_log` JSON/Checkpoint，Iceberg 的 Snapshot 与 Manifest 文件）。
- 它们让廉价的对象存储瞬间拥有了数据库的 **ACID 事务、时间旅行（Time Travel）、Schema 演进（加减改列）和行级删除**（Deletion Vector / Delete Files） 能力。

### 2. 什么是 Catalog（元数据目录）？

有了表格式之后，全公司可能有几万张表分布在几十个 S3 桶里。用户写 `SELECT * FROM prod.sales.orders` 时，引擎怎么知道 `orders` 这张表在哪个桶、当前最新版本号是多少、以及当前用户有没有权限读？这就是 **Catalog**（目录服务） 的职责。不同云厂商和历史架构各有自己的主流目录：AWS 有 **Glue**，传统 Hadoop 生态有 **Hive Metastore**（HMS），Databricks 有 **Unity Catalog**，微软有 **OneLake**，开源社区还有标准的 **Iceberg REST Catalog**。

### 3. 对象存储（S3 / GCS / R2）为什么极度需要缓存？

对象存储便宜且容量无限，但它不是本地硬盘：每次向 S3 发一次 `LIST` 列目录或 `GET` 请求，都要经历几十到上百毫秒的网络往返（RTT），而且云厂商按请求次数收费。查询一张有上万个文件的表时，如果每次都重新列目录、重新拉每个 Parquet 文件尾部的 Footer 元数据，光元数据开销就能把纯 Rust 引擎辛辛苦苦省下来的计算时间全部吃光。

---

## 二、现有方案的痛点与竞品对比

传统 Spark 和混合加速器在 Lakehouse 接入上，普遍依赖庞大的 Java 插件生态：

| 对比维度 | 原生 Spark / 混合加速器（Comet / Auron） | LakeSail（Sail） |
| :--- | :--- | :--- |
| Delta / Iceberg 读写 | 依赖各自的 Java JAR 插件（版本冲突频发） | 纯 Rust 原生实现（`sail-delta-lake`、`sail-iceberg`） |
| Catalog 接入方式 | 需分别打包 Glue / HMS / Unity 等 Java Connector | 统一 `sail-catalog` 抽象，开箱内置五大主流 Catalog |
| 对象存储访问层 | Hadoop FileSystem（S3A / ABFS / GCS Java SDK） | 纯 Rust `object_store`（零 JVM 依赖，原生异步 IO） |
| 跨云与 AI 数据源 | 主要聚焦传统云存储与 HDFS | 覆盖 S3、GCS、Azure、R2、HDFS、HTTP 及 Hugging Face |
| 元数据与数据缓存 | 依赖外部缓存层（如 Alluxio）或商用版特性 | 引擎内置四层对象存储缓存（`sail-cache`） |

在真实运维中，Spark 工程师最怕的就是“Jar Hell（依赖地狱）”——升级一个 Iceberg 插件，结果和 AWS SDK 或 Hadoop S3A 的 Guava/Jackson 版本打架报错。纯 Rust 原生集成直接把这整类运维噩梦扫进了历史。

---

## 三、核心设计原理与架构权衡

LakeSail 把 Lakehouse 生态清晰地拆成了三层：**统一目录抽象层、原生表格式引擎层、以及带四层缓存的对象存储底座**。

```text
  SQL / DataFrame: SELECT * FROM unity_cat.sales.orders WHERE dt = '2026-05-01'
                                     │
                                     ▼  [ 统一目录层：sail-catalog ]
        ┌──────────┬──────────┬──────────┬──────────┬──────────┐
        ▼          ▼          ▼          ▼          ▼          ▼
     Iceberg     AWS       Hive       Unity     Microsoft   Memory /
      REST       Glue     Metastore  Catalog     OneLake     System
        └──────────┴──────────┴────┬─────┴──────────┴──────────┘
                                   │  返回表位置、Schema 与临时存储凭证 (Credential Vending)
                                   ▼
                 [ 原生表格式层：无缝对接 DataFusion 逻辑/物理计划 ]
               ┌───────────────────┴───────────────────┐
               ▼                                       ▼
       [ sail-delta-lake ]                      [ sail-iceberg ]
       ├─ Delta Log & Checkpoint                ├─ Snapshot & Manifest
       ├─ Deletion Vectors（行级删除向量）       ├─ Positional / Equality Deletes
       ├─ Liquid Clustering & CDF               ├─ Schema Evolution & Row Lineage
       └─ 完整 DML / DDL / Clone                └─ WAP (Write-Audit-Publish) 事务
               └───────────────────┬───────────────────┘
                                   ▼
                     [ 四层缓存引擎：sail-cache ]
       File Listing ──► File Metadata ──► File Statistics ──► File Range
       (缓存目录列表)    (缓存 Parquet Footer)  (缓存列统计剪枝)   (缓存热点字节块)
                                   │
                                   ▼  [ 统一存储抽象：sail-object-store ]
               AWS S3 / GCS / Azure / Cloudflare R2 / HDFS / Hugging Face / Local
```

这三层设计背后有四个非常值得品味的工程权衡：

1. **同一套 Catalog 抽象层兼容五大异构生态与凭证分发**
   Sail 在 `sail-catalog` 里定义了统一的目录接口，并分别为 Iceberg REST、AWS Glue（通过 `aws-sdk-glue`）、Hive Metastore（通过纯 Rust Thrift 协议）、Unity Catalog 和 Microsoft OneLake 编写了原生 Provider。更关键的是，它原生支持 **存储凭证分发**（Storage Credential Vending）——用户只需向 Unity 或 Iceberg REST 目录认证，目录会自动下发短时效的云存储临时凭证，Worker 无需把写死的 AWS Secret Key 暴露在环境变量里，大幅提升了企业级安全性。
2. **深度原生实现 Delta Lake 与 Iceberg 的现代高级特性**
   Sail 并不是只做了一个“能读静态文件”的玩具封装。在 `sail-delta-lake` 中，它原生支持 Deletion Vectors（无需重写整个 Parquet 文件即可标记行级删除）、Change Data Feed（增量变更流）、Liquid Clustering 和表克隆；在 `sail-iceberg` 中，它原生支持 Schema 演进、行级元数据与血缘（Row Lineage）、位置删除与等值删除，以及数据工程中极受欢迎的 **WAP**（Write-Audit-Publish，先写入审计分支再原子发布） 流程。所有这些读写逻辑都直接编译成 DataFusion 的物理计划算子，全程享受向量化加速。
3. **四层精细化缓存直击对象存储痛点**
   与其粗暴地把整个大文件下载到本地盘，Sail 在 `sail-cache` 里针对分析型查询的真实访问模式设计了四把精准的手术刀：
   - **File Listing Cache**：缓存对象存储的目录列举结果，省掉反复 `LIST` 的高延迟。
   - **File Metadata Cache**：缓存 Parquet 文件的 Footer 元数据（包含 Schema 和 RowGroup 偏移量），省掉每次查询的尾部探测请求。
   - **File Statistics Cache**：缓存文件与分块的最小/最大值统计信息，让查询优化器在发网络请求前就把无关文件直接剪枝掉。
   - **File Range Cache**：按字节范围缓存热点数据块（基于高性能并发缓存库 `moka`），反复查询同一张维度表或热点列时直接命中内存。
4. **拥抱多模态与 AI 数据源**
   除了传统的云对象存储和通过纯 Rust `hdfs-native-object-store` 接入的 HDFS，Sail 还把 **Hugging Face Hub** 做成了一等公民数据源，让数据科学家可以用标准 Spark SQL 直接查询和分析 Hugging Face 上的开源数据集，呼应了其“统一批处理、流处理与 AI 计算”的定位。

---

## 四、性能收益与适用边界

这套纯 Rust Lakehouse 底座带来的收益非常务实：
- **冷热查询全链路提速**：四层缓存结合异步并发对象存储读取，大幅削减了云上 S3/GCS 的 API 请求次数和尾延迟；无须额外采购或维护一套复杂的独立缓存集群，就能在交互式 BI 和反复迭代的特征工程里获得亚秒级响应。
- **彻底告别依赖冲突**：单二进制开箱即用，同时跨查 Glue 里的 Iceberg 表和 Unity 里的 Delta 表，不再需要配置复杂的 Spark Classpath 和 JAR 包冲突排查。

同样需要留意的 **适用边界**：
- **极冷门表格式与私有存储插件**：如果你的老旧数仓重度依赖 Apache Hudi、老版本 Hive ACID 事务表、或者公司自研的私有 Java `InputFormat` / `SerDe`，纯 Rust 生态目前无法直接加载这些 Java 插件。
- **分布式缓存一致性边界**：缓存永远伴随着失效权衡。当外部引擎（比如另一个 Spark 集群）同时在后台疯狂修改同一张表的数据文件时，需要合理配置 Listing/Metadata 缓存的过期策略与作用域（`scope`），避免读到陈旧的目录视图（好在 Delta 和 Iceberg 的快照机制本身基于不可变文件，天然对数据块缓存极其友好）。

---

## 五、下一步看源码

建立起 Lakehouse 目录、表格式和四层缓存的全局图景后，建议前往配套源码导读的第五章 [../study-guide/05-lakehouse-catalogs-and-caching.md](../study-guide/05-lakehouse-catalogs-and-caching.md)，深入 `sail-catalog`、`sail-delta-lake`、`sail-iceberg` 和 `sail-cache` 探索具体的元数据解析与缓存淘汰实现。
