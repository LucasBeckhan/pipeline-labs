# Lab 03：Structured Streaming 的时间、状态与恢复

本章把 Lab 02 的解析、校验和增强逻辑迁移到 `readStream/writeStream`，并用文件流和 Kafka 两种 source 观察微批次、watermark、状态、checkpoint 和 AvailableNow。

预计用时：第一次 2.5–3.5 小时；复习 60 分钟。前置：完成 [Lab 02](../02-spark-batch/README.md)，能解释 DataFrame transformation/action 和 5 分钟窗口。

核心代码：

- [streaming_pipeline.py](../spark/streaming_pipeline.py)：文件 source 的 Structured Streaming 作业；
- [kafka_streaming_pipeline.py](../spark/kafka_streaming_pipeline.py)：Kafka source 版本；
- [pipeline.py](../spark/pipeline.py)：与批处理复用的解析和增强函数。

## 本章学习目标：完成后你应该会什么

1. 区分 event time、processing time、watermark 和 trigger；
2. 解释 `maxFilesPerTrigger=1` 为什么会产生多个 micro-batch；
3. 解释 append 模式为什么不能立即输出仍可能变化的窗口；
4. 说明流式去重为什么需要 watermark 来限制状态；
5. 用 checkpoint 继续处理新文件，并用新 checkpoint 从头重算；
6. 从 `lastProgress` 中定位输入、watermark、state 和延迟；
7. 解释文件 source 与 Kafka offsets 的恢复差异；
8. 说明“Spark exactly-once”为什么不自动等于任意外部数据库写入 exactly-once。

## 重点和难点地图

- **【重点】事件时间**：窗口按事件实际发生时间计算，而不是 Driver 收到数据的墙钟时间。
- **【难点】watermark**：它是引擎对“未来还可能收到多老的数据”的进度判断，不是定时器，也不是当前时间减 10 分钟。
- **【难点】append 输出**：只有引擎认为不会再更新的窗口才能追加到结果。
- **【重点】checkpoint**：保存已处理 source 进度、批次提交信息和有状态算子数据，是恢复身份的一部分。
- **【难点】去重语义**：本流作业在 watermark 状态范围内保留 first-seen，不是批处理的 latest-ingest。
- **【生产边界】双 query**：Quarantine 和 metrics 是两个独立查询，分别读取 source、分别维护 checkpoint，不是一份共享状态的原子事务。

## 先建立四个时间概念

| 概念 | 本章含义 | 不是什么 |
|---|---|---|
| event time | JSON 中的 `event_time`，业务事件发生时间 | 不是文件进入目录的时间 |
| processing time | Spark 实际处理该记录时的机器时间 | 不能决定本章的事件时间窗口 |
| watermark | 基于已观察最大 event time 和延迟阈值形成的进度边界 | 不会只因墙钟等待 10 分钟自动前进 |
| trigger | 引擎多久/以何种条件启动一次 micro-batch | 不决定允许迟到多久 |

本章使用 10 分钟 watermark 和 5 分钟 tumbling window。可以先用近似模型理解：

```text
watermark ≈ 当前已观察到的最大 event_time - 10 分钟

只有当 watermark 越过某窗口的结束时间，
append sink 才能把该窗口的最终结果写出并清理相应状态。
```

实际 watermark 以 query progress 为准，不要用肉眼猜测。

## 完整数据流和运行结构

```text
文件目录 / Kafka topic
       │ readStream，每次读取有限文件或 offsets
       ▼
parse_and_validate
       ├── 非法 ──► Query A ──► JSON quarantine + checkpoint A
       └── 合法
             │ enrich + event-time watermark
             │ dropDuplicatesWithinWatermark(event_id)
             │ 5 分钟 window + region + category
             ▼
          Query B ──► Parquet metrics + checkpoint B
```

**【重点】** 两次 `.start()` 创建两个独立 StreamingQuery。它们各自扫描输入、各自记录 source 进度。一个 query 成功不代表另一个也成功；两个 sink 也没有自动跨目录事务。

## 第 0 步：确认环境并恢复统一输入

### 执行

```bash
cd /path/to/pipline  # 替换成你电脑上的实际仓库路径
make doctor
make generate-exact EVENTS=2000 SEED=7 FILE_PARTITIONS=8
make reference
make spark-up WORKERS=1
make status
```

### 目的

使用没有人为迟到注入的统一文件，先排除旧数据和集群问题。`reference` 是批式全量真值，本章不会要求流式 metrics 在任意时刻行数都等于它。

### 预期结果

- generation manifest 为 2,000 个逻辑事件、2,063 条物理记录、8 个 JSONL 文件；
- Spark Master UI <http://localhost:18080> 能看到一个 Worker；
- 此时没有运行中的 Application 也正常，因为流作业还未提交。

### 如何分析

环境层失败先参考 [排错手册](../../docs/TROUBLESHOOTING.md)。如果镜像下载超时，代码还没有执行；如果 Master 正常但 Worker 没注册，查看 `make logs-spark`。

## 第 1 步：为本次实验准备全新的输入、输出和 checkpoint

不要把不确定的旧目录直接复用。下面用时间戳创建一个新的实验 ID；本节后续命令要在同一个终端执行。

### 执行

```bash
export LAB03_ID="file-$(date +%Y%m%d-%H%M%S)"
mkdir -p "data/stream/${LAB03_ID}/inbox"
cp data/generated/*.jsonl "data/stream/${LAB03_ID}/inbox/"
echo "LAB03_ID=${LAB03_ID}"
find "data/stream/${LAB03_ID}/inbox" -name '*.jsonl' -print | sort
wc -l "data/stream/${LAB03_ID}/inbox"/*.jsonl
```

### 目的

文件流把“新出现的不可变文件”当作输入。全新的 inbox、输出和 checkpoint 能避免以前的 flush 文件、已消费文件和旧结果影响观察。

仓库也提供 `make spark-stream-stage`，它把生成文件复制到默认 `data/stream/inbox`；初学阶段使用本节的独立 run 目录更容易区分多次实验。

### 预期结果

- 打印一个类似 `file-20260905-103000` 的 ID；
- inbox 中有 8 个 JSONL 文件；
- 总行数为 2,063。

### 如何分析

`FILE_PARTITIONS=8` 表示 8 个输入文件。代码配置 `maxFilesPerTrigger=1`，所以 metrics query 需要多个 micro-batch 才能消费完；这不代表最终一定只有或恰好有 8 个 task。

## 第 2 步：第一次运行 AvailableNow 文件流

### 执行

```bash
make spark-stream \
  SPARK_STREAM_INPUT="/workspace/data/stream/${LAB03_ID}/inbox" \
  SPARK_STREAM_OUTPUT="/workspace/output/spark/${LAB03_ID}" \
  SPARK_STREAM_CHECKPOINT="/workspace/checkpoints/spark/${LAB03_ID}"
```

### 目的

启动两个 `availableNow=True` 查询：处理本次启动时及运行期间可见的全部输入，然后自动退出。它适合定期增量批次和可重复实验，不是永久等待消息的常驻服务。

### 预期结果

日志末尾打印：

```text
streaming_output=/workspace/output/spark/<你的 LAB03_ID>
checkpoint=/workspace/checkpoints/spark/<你的 LAB03_ID>
```

并输出两个 query 的 progress JSON。宿主机目录中应出现：

```text
output/spark/<LAB03_ID>/quarantine
output/spark/<LAB03_ID>/metrics
checkpoints/spark/<LAB03_ID>/quarantine
checkpoints/spark/<LAB03_ID>/metrics
```

### 如何分析 progress

重点找这些字段；不同 Spark 版本可能增加其他字段：

| 字段 | 应如何解释 |
|---|---|
| `batchId` | 当前 query 的微批次编号，不是全项目共享编号 |
| `numInputRows` | 当前这一个 progress 批次消费的输入数；不是历次累计总数 |
| `eventTime.watermark` | 引擎当前事件时间进度边界 |
| `stateOperators.numRowsTotal` | 有状态算子当前持有的状态规模线索 |
| `stateOperators.numRowsUpdated` | 当前批次更新的状态行数 |
| `stateOperators.numRowsDroppedByWatermark` | 因 watermark 清理/丢弃的状态或行数线索 |
| `durationMs` | 获取数据、执行、提交等阶段的耗时 |

**【难点】** 脚本只打印 `lastProgress`，它可能是最后一个数据批次，也可能是用于推进 watermark 的无数据批次。不能把某一条 `numInputRows` 当成 2,063 条输入的总计。

## 第 3 步：读取结果，而不是数 Parquet 文件

### 执行

```bash
make spark-shell
```

进入 PySpark 后，把下面的 `<LAB03_ID>` 换成终端刚打印的真实值：

```python
run_id = '<LAB03_ID>'

quarantine = spark.read.json(f'/workspace/output/spark/{run_id}/quarantine')
metrics = spark.read.parquet(f'/workspace/output/spark/{run_id}/metrics')

print('quarantine_rows=', quarantine.count())
print('metric_groups_emitted=', metrics.count())
metrics.orderBy('window_start', 'region', 'category').show(20, truncate=False)
print('metric_events_emitted=', metrics.agg({'event_count': 'sum'}).first()[0])
```

退出：

```python
exit()
```

### 目的

一个 Parquet 文件可以包含很多行，也可能没有对应一个业务窗口。业务验证必须读取数据集，并检查 schema、行、聚合值和窗口边界。

### 预期结果

- Quarantine 应包含默认基线的非法记录；
- metrics 能看到许多已关闭的 5 分钟窗口；
- 流式字段名为 `approx_unique_users`，不是 batch 的 `unique_users`；
- metrics 的组数和事件数可能少于 reference 中的 321 和 1,961。

### 如何分析

**【难点】为什么尾部窗口没有输出？** append sink 只能输出已确定不再变化的窗口。最大 event time 附近约 10 分钟范围内的窗口尚未被 watermark 越过，因此会留在状态中。输入停止后，单纯等待墙钟 10 分钟不会让事件时间自动前进。

`approx_count_distinct` 的近似误差和 source/sink 的 exactly-once 是两个独立维度：一个描述指标算法精度，一个描述失败恢复与重复处理语义。

## 第 4 步：加入一条“推进时间”的教学事件

在任意编辑器中新建：

```text
data/stream/<LAB03_ID>/inbox/flush-01.jsonl
```

文件内容必须是一整行：

```json
{"schema_version":1,"event_id":"flush-01","user_id":"flush-user","event_type":"view","product_id":"flush-product","category":"books","price_cents":0,"quantity":1,"event_time":"2026-01-02T00:00:00.000Z","ingest_time":"2026-01-02T00:00:01.000Z","region":"ap-east"}
```

先检查 JSON 语法：

```bash
python3 -m json.tool "data/stream/${LAB03_ID}/inbox/flush-01.jsonl"
```

再使用**完全相同**的 checkpoint 运行：

```bash
make spark-stream \
  SPARK_STREAM_INPUT="/workspace/data/stream/${LAB03_ID}/inbox" \
  SPARK_STREAM_OUTPUT="/workspace/output/spark/${LAB03_ID}" \
  SPARK_STREAM_CHECKPOINT="/workspace/checkpoints/spark/${LAB03_ID}"
```

### 目的

checkpoint 已记录原 8 个文件，因此这次只把新文件作为新输入。新事件的 event time 明显更晚，会推动 watermark，使先前尾部窗口满足 append 输出条件。

### 预期结果与分析

- progress 中能看到新批次；
- 原来尚未输出的一部分窗口现在落入 metrics；
- flush 事件自己的窗口仍可能是新的尾部窗口，暂不输出；
- Quarantine 不会重复写原 40 条非法记录。

这是为了观察机制而注入的教学事件，会改变业务输入。**生产中不能为了“冲出结果”伪造业务事件**；应根据 source 空闲、作业完成边界、输出模式和业务 SLA 设计正确方案。

## 第 5 步：验证“同 checkpoint 重跑不是全量重算”

### 执行

不添加任何新文件，原样再运行一次第 4 步的命令。

### 目的

验证 checkpoint 保存已处理文件集合和 query 状态。恢复的身份由 query 逻辑、source、checkpoint 与 sink 共同构成。

### 预期结果

查询很快结束，没有把旧 9 个文件再次全量写入；可能没有可打印的 `lastProgress`，或显示无新输入的 progress。

### 如何分析

- 覆盖一个已经处理过的同名文件不是正确追加方式；文件流假设文件不可变并以新路径原子出现；
- 不要手工编辑 checkpoint 中的 offsets、commits 或 state 文件；
- 只删除 checkpoint 却保留原输出，随后从头读输入，可能向原输出追加重复结果。

## 第 6 步：用新 checkpoint 做一次真正的从头重算

### 执行

```bash
export LAB03_REPLAY_ID="${LAB03_ID}-replay"
make spark-stream \
  SPARK_STREAM_INPUT="/workspace/data/stream/${LAB03_ID}/inbox" \
  SPARK_STREAM_OUTPUT="/workspace/output/spark/${LAB03_REPLAY_ID}" \
  SPARK_STREAM_CHECKPOINT="/workspace/checkpoints/spark/${LAB03_REPLAY_ID}"
```

### 目的

新 checkpoint 没见过任何路径，所以会读取 inbox 中当前全部 9 个文件；新输出目录避免与原结果混写。

### 预期结果

新运行重新处理全部输入，并得到一份独立结果。它包含教学 flush 事件，所以不能再与原始 2,000 个逻辑事件的 reference 做逐项等价断言。

### 如何分析

**【重点】** checkpoint 不是普通缓存。它定义了流作业恢复到哪个 source 进度、哪些状态和哪些 sink 提交。生产部署变更时，某些查询计划或 state schema 改动与旧 checkpoint 不兼容，需要升级策略和回滚演练。

## 第 7 步：切换到 Kafka source

使用新 topic 名避免以前的消息积累影响本次观察。以下命令仍在同一终端执行：

```bash
export LAB03_TOPIC="spark-lab-$(date +%Y%m%d-%H%M%S)"
export LAB03_KAFKA_ID="kafka-$(date +%Y%m%d-%H%M%S)"

make kafka-up TOPIC="${LAB03_TOPIC}" KAFKA_PARTITIONS=4
make kafka-produce TOPIC="${LAB03_TOPIC}" EVENTS=2000 SEED=7 LATE_RATE=0
make kafka-topic-describe TOPIC="${LAB03_TOPIC}"
make kafka-consume TOPIC="${LAB03_TOPIC}" MAX_MESSAGES=3
```

然后运行 Spark：

```bash
make spark-kafka TOPIC="${LAB03_TOPIC}" \
  SPARK_KAFKA_OUTPUT="/workspace/output/spark/${LAB03_KAFKA_ID}" \
  SPARK_KAFKA_CHECKPOINT="/workspace/checkpoints/spark/${LAB03_KAFKA_ID}"
```

### 目的

业务转换仍然是解析、校验、first-seen 去重和窗口聚合，但 source 进度由每个 Kafka partition 的 offset 表示，而不是已发现文件路径。

### 预期结果

- topic 有 4 个 partition；
- `kafka-consume` 打印 3 条样本后退出，它不会删除消息；
- Spark AvailableNow 消费启动时可见的 offsets，写入独立 metrics/quarantine，然后退出；
- 第一次运行 `--packages` 可能下载与 Spark/Scala 匹配的 Kafka connector。

### 如何分析

- `startingOffsets=earliest` 只对没有 checkpoint 的新 query 生效；恢复时以 checkpoint offset 为准；
- Kafka 保留消息，普通 consumer 读取不会把消息从 broker 删除；
- `maxOffsetsPerTrigger=10000` 限制单批最大 offset 数，本次约 2,063 条可能在一个批次处理；
- connector 下载失败属于网络/依赖层，不等于业务代码失败；
- 本例同样是 AvailableNow，不是持续 7×24 小时在线服务。

## 第 8 步：按正确顺序阅读源码

### 第一遍：只看主干

1. [streaming_pipeline.py](../spark/streaming_pipeline.py) 的 `parse_args()`：找出 input、output、checkpoint 和单批文件上限；
2. `main()` 中 `readStream` 到 `checked`：确认它复用了哪个批处理函数；
3. 两个 `.writeStream...start()`：找出两个 sink 和两个 checkpoint；
4. `awaitTermination()` 与 `finally spark.stop()`：确认 AvailableNow 结束后的生命周期。

### 第二遍：理解状态链

按下面顺序定位代码：

```text
withWatermark(event_ts, 10 minutes)
→ dropDuplicatesWithinWatermark(event_id)
→ groupBy(window(event_ts, 5 minutes), region, category)
→ append Parquet
```

- watermark 为去重和窗口状态提供清理边界；
- first-seen 去重在状态范围内记住已经出现的 `event_id`；
- 窗口聚合保存尚未关闭窗口的 count、近似 UV 和收入；
- append 输出要求窗口成为最终结果。

### 第三遍：比较 Kafka 版本

阅读 [kafka_streaming_pipeline.py](../spark/kafka_streaming_pipeline.py)，列出只有 source 元数据不同的列：`topic/partition/offset/kafka_ingest_ts`。解释为什么 Quarantine 保存这些字段后更容易精确重放失败消息。

## 第 9 步：亲手改代码

以下练习都先使用新的 output/checkpoint，不要覆盖已经作为证据的运行。

### 题目 1：为 metrics 增加最大事件时间

在文件流作业的 `.agg(...)` 中增加 `max_event_ts`，并在 `.select(...)` 中保留它。先自己完成，再运行新实验并检查：`max_event_ts` 是否一定小于对应 `window_end`？

### 题目 2：把 watermark 从 10 分钟改为 20 分钟

预测相同输入下第一次 AvailableNow 会输出更多还是更少的窗口，状态保留会变大还是变小。用新的 run ID 验证，不要复用原 checkpoint。

### 题目 3：改成持续 trigger

将 `.trigger(availableNow=True)` 临时改为 `.trigger(processingTime='5 seconds')`，启动后再添加一个新文件，观察 query 不自动退出。最后在终端按 `Ctrl-C`，并恢复代码。

<details><summary>参考答案与关键代码（完成后再展开）</summary>

题目 1：

```python
.agg(
    F.count('*').alias('event_count'),
    F.approx_count_distinct('user_id').alias('approx_unique_users'),
    F.sum('revenue_cents').alias('gross_revenue_cents'),
    F.max('event_ts').alias('max_event_ts'),
)
```

并在后面的 `.select(...)` 添加 `'max_event_ts'`。tumbling window 是左闭右开，所以该窗口内合法记录满足 `window_start <= max_event_ts < window_end`。

题目 2：第一次输出通常更少。更大的允许乱序范围使 watermark 更保守、更靠后，更多窗口保持未完成，状态生命周期和资源压力通常变大。不要把“容忍更多迟到”误解成“更快输出”。

题目 3：processing-time trigger 控制每隔多久尝试一个 micro-batch；watermark 仍基于 event time 进度。停止后再次用原 checkpoint 启动，可以继续 source 进度；外部 side effect 是否幂等仍需单独设计。

</details>

## 常见错误与排查顺序

| 现象 | 最可能原因 | 先做什么 |
|---|---|---|
| metrics 少于 batch reference | 尾部窗口未越过 watermark | 看 `eventTime.watermark`，不要立即判错 |
| 等了 10 分钟仍无新窗口 | event time 没有推进 | 理解墙钟与 watermark 的区别 |
| 重跑没有重新读取旧文件 | checkpoint 已记录文件路径 | 这是正确恢复语义 |
| 删除 checkpoint 后结果重复 | 旧输出仍在，新 query 从头读 | output 和 checkpoint 必须成对管理 |
| `AnalysisException` 指向 checkpoint | 复用了不兼容 query 的 checkpoint | 使用新路径或按升级策略迁移 |
| 两个 query 数字/状态不同 | 它们是独立查询 | 分别看各自 progress 和 checkpoint |
| Kafka connector resolution 失败 | Maven/Ivy 下载或版本不匹配 | 检查网络、固定 package 坐标 |
| Kafka 新消息未被本次处理 | AvailableNow 已经退出 | 再运行同 checkpoint 或改持续 trigger |
| 输出目录存在但读不到完整结果 | query 失败或窗口未关闭 | 先看最早异常、query status、watermark |

## 面试高频追问

1. **watermark 等于 max event time 减固定值吗？** 可作为理解模型，但应以引擎报告进度和多 partition 行为为准；空闲/落后 partition 也会影响全局进度。
2. **watermark 会保证阈值内的迟到记录一定成功处理吗？** 它给出引擎的状态和结果边界；端到端还受 source、失败恢复、sink 和业务逻辑影响，不能只靠一句“10 分钟内一定”。
3. **为什么流式 latest 去重困难？** 无限流没有全局结束点，“最新”会持续变化，需要 changelog/upsert sink、版本规则和有界状态。
4. **checkpoint 与 WAL/offset 有什么关系？** 它把 source 进度、状态和批次提交协调起来；只保存 offset 不能恢复窗口/去重状态。
5. **改 checkpoint 路径会怎样？** 对引擎而言通常是一个新 query，会从配置的初始 source 位置开始。
6. **`foreachBatch` 会只执行一次吗？** 失败重试可能再次执行同一 batch；外部库写入要用稳定业务键、batch ID、upsert 或事务保证幂等。
7. **为什么两个 sink 不共享 checkpoint？** 每个 StreamingQuery 有自己的执行图、进度和 state store；checkpoint 目录不能在并发查询间共享。

## 本章的生产边界

- 本地 bind mount 不是多节点可靠存储；生产 checkpoint 应使用具备一致性和持久性的共享存储；
- 两个独立 query 对 Quarantine 和 metrics 没有跨 sink 原子提交；
- first-seen 只在 watermark 状态范围内去重，超出范围的重放可能再次被视为新数据；
- `approx_count_distinct` 有误差预算，不能和批式 exact UV 无条件逐值比较；
- 文件流要求不可变文件以新路径原子出现；
- 当前实验没有覆盖 checkpoint schema 迁移、故障注入、长期 state 增长和 sink 小文件治理。

## 完成与验收标准

只有同时做到以下事项，才算完成 Lab 03：

- 能用自己的话区分 event time、processing time、watermark 和 trigger；
- 能解释为什么第一次运行缺少尾部窗口；
- 能证明同 checkpoint 只处理新增文件、新 checkpoint 会从头处理；
- 能从 progress 中指出 input、watermark、state 和 duration；
- 能解释流式 first-seen 与批式 latest-ingest 的语义差别；
- 完成文件 source 和 Kafka source 两条路径；
- 完成至少一道代码修改题，并使用新 output/checkpoint 验证；
- 能说出两个 query、外部 sink 幂等和共享存储三个生产边界。

将 run ID、watermark、已输出窗口范围、checkpoint 路径和结论记录到 [实验报告模板](../../docs/LAB_REPORT_TEMPLATE.md)。结束时可运行 `make spark-down`；输入、输出和 checkpoint 会保留。下一步进入 [Lab 04](../04-spark-performance/README.md)。
