# 先对齐语义，再比较性能

## 1. Pipeline、DAG 与执行计划

业务 Pipeline 是一组输入、变换、依赖与输出契约。本仓库的逻辑是：

```text
raw JSON → parse/validate ──非法──→ quarantine
                    │
                   有效
                    ↓
                 deduplicate
                    ↓
          enrich / model scoring
                    ↓
         window + group + aggregate
                    ↓
              committed output
```

逻辑 DAG 不等于物理计划：引擎会做算子融合、分区、shuffle、广播、物化和任务调度。一次 `groupBy` 可能意味着所有数据按 key 跨网络重分布。你要同时读业务 DAG 和物理计划/UI。

## 2. 本课程的共同数据契约

字段定义见 [`event-v1.schema.json`](../schemas/event-v1.schema.json)。需要特别注意：

- `event_id` 是事件身份，`user_id` 不是去重键。
- `event_time` 是业务事件发生时间；`ingest_time` 是这条记录进入采集链路的时间。两者不同于 worker 当下墙钟时间。
- 时间统一为带时区的 UTC ISO-8601；生成器输出毫秒精度 `Z`。
- 金额是整数分。`price_cents=1200, quantity=2, purchase` 的收入是 `2400` 分，而不是 `24.00` 浮点值。
- 整数也有范围：Spark/Flink 和向量化列常用 64 位整数。生产需约定单行与累计上限、检测溢出，必要时使用足够精度的 Decimal；本实验数据远小于这些上限。
- 窗口为 5 分钟、左闭右开。`00:04:59.999` 属于 `[00:00,00:05)`；`00:05:00.000` 属于下一个窗口。
- 非购买事件的收入是 0，但仍计入事件数/用户数。
- 风险评分只是可复现的 CPU/Python 计算替身，不是模型准确率实验。

## 3. 批处理与流处理不只是“数据多寡”

- **有界**：输入有确定终点，例如目录中的文件、Kafka 启动时捕获的 latest offsets。可以完成、产生最终结果后退出。
- **无界**：输入可能永远继续，必须决定何时输出、何时清理状态、如何对待晚到的更新。
- Spark `availableNow=True` 和 Ray `read_kafka(trigger="once")` 会停止；它们不是永久运行的服务。
- Flink Java 的 `--source file` 或 `--kafka-bounded` 走 BATCH；普通 `--source kafka` 走 STREAMING。

Ray Data 的“streaming execution”是 block 在一串算子之间流水传递，以提高内存效率和 CPU/GPU 重叠，不能据此推断它提供 Flink 式的 event-time watermark、无限 key state 和持续恢复协议。[Ray Data Key Concepts](https://docs.ray.io/en/latest/data/key-concepts.html)

## 4. Event time、watermark、迟到与状态

一个窗口要等多久才能认为数据大致齐了？等待越久越完整，延迟和状态越大。watermark 是引擎对事件时间进度的判断，不是“每条事件固定等待 10 分钟”的定时器。

本仓库 Flink 使用最大已观察事件时间减 10 分钟的 bounded-out-of-orderness 策略；多输入下，慢/空闲输入可能阻止下游 watermark 推进，因此还配置 60 秒 idleness。这里的 watermark 在 parse 后的 DataStream 算子中分配，idleness 是并行算子级，而不是 Kafka source 内部逐 split/partition 的独立策略；生产必须核对具体 source 分区策略。Spark 的 10 分钟 watermark 同样用于状态清理与迟到边界，但更新时点、多个 stateful operator 的传播和 trigger 行为不能与 Flink 逐条等同。

示例：

| 到达顺序 | event time | 已见最大 event time | 直观 watermark | 影响 |
|---:|---|---|---|---|
| 1 | 00:01 | 00:01 | 23:51 | `[00:00,00:05)` 还不能完成 |
| 2 | 00:08 | 00:08 | 23:58 | 仍等待更晚的事件时间进度 |
| 3 | 00:16 | 00:16 | 00:06 | Flink 可触发 `[00:00,00:05)` |
| 4 | 00:03 | 00:16 | 00:06 | 对已结束窗口属于迟到；是否接收取决于 allowed lateness |

这是教学时间线，真实 watermark 还受分区最小值、发射间隔和执行模式影响。

Flink 课程默认 `allowedLateness=0s`，窗口触发并关闭后，迟到数据进入 `late/`。高级实验设为 `60s` 时，窗口第一次触发后，在允许范围内的迟到记录可能引发**更新快照再次输出**。此时 `metrics/` 是窗口快照流，不能直接把同一窗口所有行累加。下游应按 `(window_start, window_end, region, category)` upsert；本实验只有正向计数时也可取该窗口 `event_count` 最大的快照。超过保留边界的数据进入 `late/`。有界 BATCH 模式在结束时完成全量窗口，不模拟持续流的迟到淘汰。

参考：[Flink 时间与状态介绍](https://flink.apache.org/what-is-flink/flink-applications/)、[Spark Structured Streaming 编程指南](https://spark.apache.org/docs/latest/streaming/index.html)。

## 5. 去重：latest 与 first-seen 不是同一件事

| 路径 | 去重规则 | 保留范围/限制 |
|---|---|---|
| Python reference | 每个 `event_id` 保留最大 `ingest_time` | 完整有界输入；本机内存 oracle |
| Spark batch | `row_number`，按 `ingest_ts DESC` | 完整有界输入 |
| Spark streaming | watermark 范围内 first-seen | 状态可被清理，不能无限期去重 |
| Flink DataStream | keyed state first-seen | STREAMING 中 24 小时 processing-time TTL；BATCH 按 key 处理，不启用该 TTL |
| Flink SQL companion | 有界 SQL 的 latest-ingest `ROW_NUMBER` | BATCH happy path |
| Ray Data | `groupby(event_id).map_groups(keep_latest)` | 每个 key 的 pandas group 必须放得下 |

生成器注入的重复只改变 `ingest_time`，不改变商品、金额等业务字段，因此 first-seen 与 latest 在该数据集上业务指标相同。若你把重复事件改为“订单金额修正”，两种规则就会分歧；必须设计 changelog/upsert/retraction，不能把 first-seen 去重伪装成 CDC 最新值处理。

## 6. 用户数也是契约

Spark batch、Flink、Ray/reference 使用精确 distinct；Spark streaming 用 `approx_count_distinct`。字段特意命名为 `approx_unique_users`，它是近似值。不要将它与精确用户数做逐位相等断言。

Flink 的教学聚合把用户 ID 放入集合，窗口高基数时会消耗大量状态。生产中可以选择近似 sketch、分层聚合或外部预处理，但必须明确误差预算。Ray 的每键 pandas 分组和 reference 的全量 list 也有教学规模边界。

## 7. Checkpoint 与 savepoint

| 机制 | 主要目的 | 谁管理生命周期 | 本实验观察点 |
|---|---|---|---|
| checkpoint | 意外故障后从一致状态恢复 | 引擎自动周期创建/清理；可配置保留 | source offset、算子 state、sink commit 协调 |
| savepoint | 计划内停机、升级、迁移、改并行度 | 操作者触发和保留 | operator UID、state schema、恢复路径 |

Flink barrier 让输入位置与各算子状态形成一致快照。checkpoint 完成不等于输入从未重放：失败后可以重读一些记录，但恢复后的逻辑状态与提交结果应等价于无故障执行。

本仓库为算子指定稳定 UID，是为了把旧状态映射到升级后的同一个算子。改 UID/类型/状态 schema 可能导致无法恢复，或错误地丢弃状态。不要把 `--allowNonRestoredState` 当成升级失败时的通用按钮。

参考：[Flink Checkpoints](https://nightlies.apache.org/flink/flink-docs-stable/docs/ops/state/checkpoints/)、[Flink Savepoints](https://nightlies.apache.org/flink/flink-docs-stable/docs/ops/state/savepoints/)。

## 8. Exactly-once 必须说清边界

“处理函数物理上执行一次”通常不是现实目标。分布式系统会重试，真正需要的是失败前后**提交的逻辑结果不丢不重**。

端到端通常需要：

1. source 可重放并能恢复确定的 offset/split；
2. 算子状态与输入位置一致；
3. 计算确定性，或把外部交互结果纳入受控状态；
4. sink 幂等、事务提交或支持协调的两阶段提交；
5. 业务 ID、提交 ID、重试窗口和下游读取语义一致。

本仓库的边界：

- Flink FileSink 在 checkpoint/有界完成时发布文件。它不是“把任意 HTTP 调用变成 exactly-once”。
- Spark 文件流依赖 checkpoint 和文件 sink 的提交日志；`foreachBatch` 写外部数据库时仍需利用 `batch_id`、业务键或事务去重。
- Ray task 允许 retry，同一函数可能多次执行。AuditActor 按文件路径覆盖记录，避免把重试记成两份；actor 的内存状态不是永久审计数据库。
- Ray Data 将一次 run 写到 staging，再在同一文件系统内 rename 发布；这只演示本地目录提交协议。对象存储的“rename”常为 copy/delete，不能直接套用。生产使用事务表、manifest + compare-and-swap 或专用 sink。
- 任何向支付、发邮件等不可撤回系统的副作用，都必须单独设计幂等键与状态机。

## 9. 跨引擎验证规则

运行 `make generate-exact`，随后 `make reference`。只把下列路径作为严格 oracle 比较：Spark batch、Flink bounded、Ray Data。对应 `make verify-spark`、`make verify-flink`、`make verify-ray`。

严格比较的是规范化后的窗口键、事件数、精确用户数和整数收入；Spark/Ray 还比较适用的质量/去重/风险计数。流处理实验单独验证：窗口何时输出、哪些事件进入 late、恢复后是否重复提交、lag 和 state 是否稳定。

不要拿“一个没有结束的流”的尾部未完成窗口，与“已知全部输入的批任务”做无条件相等比较。
