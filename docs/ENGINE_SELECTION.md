# TB/PB 级 Pipeline 的引擎选型

## 结论先行

TB/PB 是**数据规模单位，不是技术选型规则**。你需要先区分：

- **存量**：湖里累计 1 PB，但每天只新增 50 GB；
- **单次扫描量**：一次查询真的需要读多少列、多少分区；
- **速率**：每秒/每小时新增多少，是否出现峰值；
- **SLA**：结果允许 8 小时、10 分钟，还是 500 ms；
- **计算形态**：SQL 聚合、复杂有状态事件处理、Python 模型推理或 GPU 训练；
- **状态与恢复**：需要保留多少 key 的多久历史，失败时从哪里恢复；
- **提交语义**：下游是事务表、幂等 API，还是不可撤回的外部动作。

所以：

- 不必因为文件总量到了 1 TB 就立刻上 Spark；DuckDB/Polars、ClickHouse、BigQuery/Snowflake 等单机或托管系统在有裁剪、列式存储和合适 SLA 时可能更简单。
- 当单机在目标时限内无法完成，或可靠性/并发/弹性要求已经超出单机能力，再横向扩展。
- Spark 不是唯一答案。Flink 能运行有界和无界数据，适合事件时间、持续计算和大状态；Ray 能扩展任意 Python/AI 任务，尤其适合 CPU/GPU 混合流水线。
- 大厂常见做法是**多引擎平台**：Spark 做大批量 ETL/backfill，Flink 做低延迟有状态流，Ray 做训练/批推理/优化，编排器管理“作业之间”的依赖。

## 第一关：真的需要分布式吗

按以下顺序判断，而不是从框架名称出发。

### 1. 先减少必须处理的数据

- 只读需要的列（column pruning）。
- 用日期/业务键做分区裁剪。
- 用 Parquet/ORC 和统计信息做谓词下推。
- 增量读取变更，而不是每天全表重算。
- 在数据所在的仓库/湖仓中下推 SQL，避免搬运。
- 预聚合、compact 小文件，维持合理文件大小。

“1 PB 的表中读一天的两个字段”可能只是几十 GB；“800 GB 全量笛卡尔 join”反而可能把集群打爆。

### 2. 用实测吞吐反推资源

第一版估算：

```text
workers = ceil(
  input_MiB / (measured_worker_MiB_per_second * SLA_seconds)
  * safety_factor
)
partitions = ceil(input_MiB / target_partition_MiB)
```

仓库提供了可运行的估算器：

```bash
python3 tools/sizing.py \
  --input-tb 10 \
  --target-minutes 60 \
  --worker-throughput-mibps 80 \
  --safety-factor 1.5 \
  --cores-per-worker 4 \
  --partition-mib 256
```

`--input-tb` 使用十进制 TB（10^12 bytes），吞吐使用二进制 MiB/s，二者不可混淆。`80 MiB/s` 必须来自包含解压、反序列化、shuffle、join、序列化和 sink 的代表性 benchmark，不能使用磁盘厂商标称带宽。估算器只给起点；还要检查峰值内存、spill、网络、key 倾斜、文件数和下游限流。

### 3. 加上非性能条件

即使一台大机器勉强跑得完，以下要求也可能使分布式合理：

- 节点故障后自动恢复，不从头重跑数小时；
- 多租户并发和队列隔离；
- CPU/GPU 弹性、抢占式资源或跨可用区；
- 状态需要 checkpoint，输入需要 offset 管理；
- 需要在同一平台运行成百上千条任务并统一审计。

分布式也有成本：shuffle、网络放大、序列化、调度开销、状态兼容、版本升级和 24×7 运维。小任务上集群常常比单机更慢。

## 第二关：Spark、Flink 还是 Ray

| 维度 | Spark | Flink | Ray |
|---|---|---|---|
| 最自然的工作负载 | 大规模 SQL/DataFrame 批 ETL、湖仓维护、backfill；也支持微批流 | 原生有界/无界流、有状态事件处理、低延迟 SQL/CEP | Python/AI DAG、批推理、训练、调参、模拟、异构 CPU/GPU |
| 核心抽象 | DataFrame/Dataset、SQL，stage/task/shuffle | DataStream/Table/SQL，operator/subtask、keyed/operator state | task、actor、ObjectRef；Ray Data 的 block/operator |
| 流执行 | Structured Streaming 默认微批；吞吐高、与批 API 一致 | 记录级流水执行；事件时间、timer、state 表达力强 | Ray Data 的 streaming execution 是有界数据的流水化执行，不等于持续事件流引擎 |
| 状态 | 状态存储 + checkpoint；DataFrame API 简洁 | keyed state、timer、TTL、barrier/checkpoint/savepoint 成熟 | actor 可持久进程内状态，但业务需自行设计持久化/幂等；Ray Core retry 不是流式 exactly-once |
| 延迟取向 | 秒级/亚秒级微批常见，具体依版本和 sink | 毫秒到秒级持续处理 | task 调度/批处理/AI 吞吐，不主打 event-time 持续流语义 |
| Python 生态 | PySpark 强；任意 Python UDF 有序列化和优化边界 | PyFlink 可用，但生产中 Java/Scala/SQL 很常见 | Python 原生，任意函数、Pandas、PyTorch、XGBoost 容易扩展 |
| GPU/异构资源 | 可接 GPU，但不是最自然的应用控制模型 | 可异步调用模型服务，但不是通用训练编排器 | 一等资源声明、actor 生命周期、训练/推理库 |
| 湖仓/SQL 生态 | 最广，连接器和表格式生态成熟 | 流式 CDC、持续 ETL、动态表强 | 数据源/格式在增长，但通用 ETL SQL 广度通常不及 Spark |
| 团队运维门槛 | 中；生态成熟，批作业容易治理 | 中到高；长期作业、状态容量与升级要求强 | 中；Python 易上手，生产容错/对象内存/资源声明要专门治理 |

参考官方定位：[Spark Structured Streaming](https://spark.apache.org/streaming/) 强调批流统一的结构化 API；[Flink Applications](https://flink.apache.org/what-is-flink/flink-applications/) 明确同时处理有界/无界流并支持事件时间和大状态；[Ray Use Cases](https://docs.ray.io/en/latest/ray-overview/use-cases.html) 重点覆盖 AI、训练、批推理和服务。

## 快速决策树

```text
任务能否在一台合适机器/现有仓库中按 SLA 完成？
├─ 能：优先简单方案，先测再扩
└─ 不能 / 可靠性或并发要求必须横向扩展
   ├─ 无界事件 + 低延迟 + 复杂 event-time/state/timer？
   │  └─ Flink
   ├─ 大规模 SQL、湖仓 ETL、全量/增量批和 backfill 为主？
   │  └─ Spark
   ├─ 任意 Python、模型推理/训练、GPU、模拟/优化为主？
   │  └─ Ray
   └─ 同时具备多个形态？
      └─ 分层组合，不强求单引擎
```

这不是排他规则。例如 Spark Structured Streaming 能胜任大量生产流任务，Flink SQL 能跑有界批，Ray Data 能做通用 ETL。决策树选择的是“最自然的主场”，最终仍要用你自己的 workload 做基准测试。

## 典型场景

### 每日 20 TB 订单宽表，6 小时 SLA，大量 SQL join

首选 Spark 或云数仓。原因不是“20 TB”三个字，而是列式湖仓 + SQL + 大 shuffle + backfill 的生态匹配。若已有数仓且价格/并发合理，优先下推，不一定自建 Spark。

### Kafka 每秒 50 万事件，按用户维护 24 小时状态，5 秒 SLA

首选 Flink。必须认真设计 Kafka 分区、key 分布、watermark、state backend、checkpoint、sink 事务和反压。总存量即使只有几百 GB，速率和状态也已决定需要分布式流处理。

### 100 TB 图片做 GPU embedding，模型加载 20 秒

首选 Ray Data + actor pool：CPU 解码、GPU 推理和写出能流水并行，长寿命 actor 摊薄模型加载成本。元数据准备和湖仓 SQL 仍可由 Spark 完成。

### 每晚 300 GB Parquet 聚合，允许 2 小时

先试现有仓库、DuckDB/Polars 或单机高配。若稳定在 SLA 内且故障重跑可接受，集群的运营成本不一定值得。

### 同时需要实时指标与历史纠错

常见组合：Kafka → Flink 实时结果；对象存储/Iceberg 保存事实；Spark 定期 backfill/reconciliation；Ray 对特征做模型训练和批推理。用统一事件 ID、schema、窗口定义和表提交协议保证各路径可比较。

## 不应作为唯一理由的说法

- “PB 必须 Spark”：Flink、MPP 数据库、云数仓和专用系统同样可能处理；PB 存量也未必会被一次扫描。
- “Flink 只能流”：Flink 将有界数据视为有界流，Table/SQL 和 DataStream 都可运行 batch workload。
- “Spark 不能实时”：Structured Streaming 是成熟方案，只是默认执行模型和低延迟状态表达与 Flink 不同。
- “Ray 就是 Python 版 Spark”：Ray Core 调度任意 task/actor，Ray Data 面向 AI 数据流水；容错、SQL、流式状态语义不能直接类比。
- “开启 checkpoint 就 exactly-once”：必须同时有可重放 source、确定性/受控副作用和幂等或事务 sink，详见 [SEMANTICS.md](SEMANTICS.md)。

## 生产选型评分卡

让候选引擎用同一份代表性数据做小规模 benchmark，并记录：

| 指标 | 必填问题 |
|---|---|
| 正确性 | 重复、乱序、迟到、schema 演进、时区、失败重试后结果是否一致？ |
| 吞吐 | 稳态、峰值、backfill 吞吐分别多少？source/sink 是否才是瓶颈？ |
| 延迟 | p50/p95/p99；watermark 造成的完整性等待有多久？ |
| 资源 | CPU-hour、GPU-hour、峰值内存、shuffle/spill、网络和存储请求数？ |
| 恢复 | 杀 worker/driver/coordinator 后多久恢复？是否重复外部副作用？ |
| 扩缩容 | 并行度变化是否需要重分区/恢复状态？耗时和风险？ |
| 可运营性 | 指标、日志、血缘、数据质量、回放、灰度、升级、成本归属是否可管理？ |
| 人与生态 | 团队语言、连接器成熟度、托管服务、招聘和 on-call 能力？ |

把 correctness gate 放在性能排名之前。跑得最快但窗口或去重语义错了，不是可用的 Pipeline。
