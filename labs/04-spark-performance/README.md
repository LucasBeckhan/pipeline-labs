# Lab 04：Shuffle、数据倾斜、AQE 与声明式 Pipeline

本章不再只问“作业有没有跑完”，而是学习如何用数据分布和执行计划解释“为什么某个 stage 特别慢”，再判断 salting、增加分区、AQE 或扩容是否真的对症。

预计用时：第一次 2.5–3 小时；复习 45–60 分钟。前置：完成 [Lab 02](../02-spark-batch/README.md)，知道 Driver、Executor、partition、task 和 `groupBy`。

核心代码：

- [skew_lab.py](../spark/skew_lab.py)：制造热点并用两阶段 salting 修复；
- [spark-pipeline.yml](../spark/declarative/spark-pipeline.yml)：Spark 声明式 Pipeline 配置；
- [events.py](../spark/declarative/transformations/events.py)：声明式数据集定义；
- [sizing.py](../../tools/sizing.py)：从数据量、吞吐和 SLA 推导初始资源量。

## 本章学习目标：完成后你应该会什么

1. 从分区行数、task duration、shuffle read/write 和 spill 判断数据倾斜；
2. 解释为什么平均值可能掩盖最慢 task；
3. 区分“分区数不足”和“单一 key 过热”，选择不同解决方法；
4. 解释 deterministic salting 的两次聚合和额外成本；
5. 判断 sum/count/avg/exact distinct 是否能安全两阶段合并；
6. 说明 AQE 能做什么、不能做什么；
7. 阅读声明式 Pipeline DAG，而不是把声明式理解为“无需管执行”；
8. 用实测吞吐和目标完成时间给出容量估算，而不是只看 TB/PB 标签。

## 重点和难点地图

- **【重点】先测分布再优化**：没有 key 频率、partition 分布和 stage 指标，不能仅凭“慢”就加盐。
- **【难点】一个热点 key 不会被普通 hash partitioning 自动拆开**：增加 shuffle 分区后，同一个 key 仍只映射到一个逻辑分区。
- **【难点】salting 必须保持业务语义**：先按 `(key, salt)` 局部聚合，再按原 key 合并；不是简单地改 key 后忘记合并。
- **【重点】AQE 有边界**：skew join 优化不是所有 groupBy 热点的万能修复。
- **【难点】性能证据**：单次墙钟耗时受镜像、JIT、缓存、同机资源竞争影响，不能作为唯一结论。
- **【生产边界】本地多 Worker**：多个容器仍共享同一台 Mac 的 CPU、内存和磁盘，不代表真实多机扩展效率。

## 初学者概念速查

| 概念 | 简单解释 | 本章如何观察 |
|---|---|---|
| partition | 一个 task 可处理的数据分片 | `spark_partition_id()` 后 count |
| narrow dependency | 下游分区只依赖少量固定上游分区 | 常见 select/filter/map |
| wide dependency | 相同 key 要跨分区重新聚集 | repartition/groupBy/join |
| shuffle | wide dependency 引起的网络/磁盘数据交换 | physical plan 的 `Exchange` |
| skew | 少数 partition/task 承担远多于其他任务的数据 | max 远大于 median |
| straggler | 拖慢整个 stage 的尾部 task | UI 中 task duration 长尾 |
| salting | 给热点 key 增加人工子 key 以拆分负载 | `(key, salt)` |
| partial aggregation | 先局部合并再按原 key 合并 | partial sum → final sum |
| AQE | 根据运行时统计调整部分物理计划 | `AdaptiveSparkPlan` |

## 脚本到底构造了什么

[skew_lab.py](../spark/skew_lab.py) 默认创建 `id=0..999999` 共 100 万行：

```python
when(id % 10 != 0, 'hot')
.otherwise(concat('cold-', id % 100))
```

因此：

- 90 万行的 key 是 `hot`；
- 10 万行分散到 `cold-0, cold-10, ..., cold-90` 这 10 个 key；
- 总共有 11 个业务 key；
- `repartition(8, "key")` 后，90 万行 `hot` 必须进入同一个 partition。

修复链路：

```text
原始 key
  │ xxhash64(id) % 16，产生确定性 salt
  ▼
(key, salt) 重分区
  │ 第一阶段：每个 (key,salt) 算 partial_sum
  ▼
较小的局部结果
  │ 第二阶段：按原 key 合并 partial_sum
  ▼
与 baseline 相同的 11 个 key 总和
```

## 第 0 步：确认环境

### 执行

```bash
cd /path/to/pipline  # 替换成你电脑上的实际仓库路径
make doctor
make spark-up WORKERS=1
make status
```

### 目的

先固定一个 Worker，避免“Worker 数变化”和“算法变化”同时发生。Spark Master UI 是 <http://localhost:18080>；运行中的 Driver UI 通常是 <http://localhost:14040>。

### 预期结果

一个 Spark Worker 注册，课程配置为 2 cores、2 GiB memory。尚未运行脚本时没有活跃 Application 是正常的。

### 如何分析

若这里失败属于环境/集群层。先查看 `make logs-spark`，不要修改 `skew_lab.py`。

## 第 1 步：运行前先预测

把下面答案写到实验报告，运行后不要覆盖原预测：

1. `repartition(8, "key")` 后，最大 partition 至少大约有多少行？
2. 平均每 partition 是 125,000 行，能否代表最慢 task 的负载？
3. 增加到 64 个普通 hash partition 能不能把 `hot` 拆成 64 份？
4. salting 后为什么还必须进行第二次 `groupBy("key")`？
5. 最终 `result_keys` 应是多少？

参考方向：热点 partition 至少承担约 90 万行，而平均数完全掩盖了这个长尾；普通 hash 分区仍把同一 key 放在一起；第二次聚合用于恢复原业务 key；最终应为 11 个 key。

## 第 2 步：运行默认倾斜与 salting 实验

### 执行

```bash
make spark-skew WORKERS=1
```

### 目的

同一个 Application 内依次观察：

1. 按原 key 重分区后的数据分布；
2. 增加 16 个 salt 后的数据分布；
3. 两阶段聚合的 physical plan；
4. salted 结果和 baseline 是否完全一致。

### 预期结果

日志中依次出现：

```text
skewed_partition_counts
salted_partition_counts
result_keys=11
salting_preserves_sums=True
```

第一张分布表中，一个 partition 通常接近或超过 90 万行，其余 partition 远少于平均值。第二张表明显更均衡，但不要求 8 个 partition 完全相等。

### 如何分析

至少记录两组指标：

```text
skew_ratio = 最大 partition 行数 / 中位数 partition 行数
max_share  = 最大 partition 行数 / 全部行数
```

对比 salting 前后，而不是只说“看起来均匀”。salt 只有 16 个，hash 到 8 个物理 partition 时仍可能碰撞；cold keys 也会参与分布，所以不可能严格每份 125,000。

**【重点】** `salting_preserves_sums=True` 是业务正确性证据，分区更均匀是性能证据，两者缺一不可。

## 第 3 步：读懂 physical plan

脚本会对 `two_stage` 打印 formatted plan。具体节点编号可能随 Spark 版本和 AQE 改变，重点寻找：

| 计划线索 | 对应代码 | 含义 |
|---|---|---|
| Range / Project | `spark.range(...).select(...)` | 在 Executor 端生成测试数据 |
| Exchange | `repartition(8, "key", "salt")` | 按 salted key 重分布 |
| HashAggregate | 第一段 `groupBy("key", "salt")` | 产生 partial sum |
| Exchange | 第二段 `groupBy("key")` | 将不同 salt 的 partial 结果按原 key 汇合 |
| HashAggregate | 最终 sum | 恢复每个业务 key 的总值 |
| AdaptiveSparkPlan | AQE 开启 | 运行时可能调整/coalesce 部分计划 |

### 必须回答的难点

1. **为什么 salting 增加了一次 shuffle/聚合仍可能更快？** 它用额外工作换掉单个超长 task；总工作可能增加，但 stage 尾部时间可能下降。
2. **为什么第一阶段聚合能减少第二次 shuffle 数据量？** 100 万原始行先压缩为至多 `业务 key × salt` 个局部结果，再传输较小的 partial 结果。
3. **是否所有操作都能这么做？** 不是。合并函数必须保留足够信息，并满足正确的代数语义。

## 第 4 步：亲手改变 salt 数，做控制变量

`make spark-skew` 使用脚本默认参数。要传 `--rows/--salts`，先确保集群已启动，再从仓库根目录执行下列完整命令。

### 4 个 salt

```bash
docker compose --env-file versions.env --file compose.yaml --profile spark exec -T spark-client \
  spark-submit --master spark://spark-master:7077 \
  --conf spark.driver.host=spark-client \
  --conf spark.driver.bindAddress=0.0.0.0 \
  labs/spark/skew_lab.py --rows 1000000 --salts 4
```

### 32 个 salt

```bash
docker compose --env-file versions.env --file compose.yaml --profile spark exec -T spark-client \
  spark-submit --master spark://spark-master:7077 \
  --conf spark.driver.host=spark-client \
  --conf spark.driver.bindAddress=0.0.0.0 \
  labs/spark/skew_lab.py --rows 1000000 --salts 32
```

### 目的

比较 `4 → 16 → 32` 时的最大 partition、分布、plan 和最终业务断言。

### 预期结果与分析

- salt 太少：热点仍集中；
- salt 增加：通常能提供更多可并行子 key，但它们最终仍 hash 到 8 个物理 shuffle partition；
- salt 过多：中间 key、调度和第二阶段合并成本上升；
- 三组都必须输出 `salting_preserves_sums=True`。

不存在脱离数据、资源和聚合类型的“最佳 salt 数”。通常结合热点行数、目标每 task 数据量、可用并行度和实测选择。

## 第 5 步：在 UI 中找 straggler 证据

运行 `make spark-skew` 时打开：

- Master UI：<http://localhost:18080>，确认 Application 和 Worker；
- Driver UI：<http://localhost:14040>，在 Jobs → Stages → Tasks 查看任务分布；
- Worker UI 地址：运行 `make spark-worker-ui WORKER_INDEX=1` 获得动态端口。

作业较短，Driver UI 只在作业运行时可用。可以先打开浏览器，再提交作业并刷新。

重点记录：

- task duration 的 max、median、p75/p95；
- input/shuffle read/shuffle write；
- memory/disk spill；
- GC time；
- 某个 task 是否远慢于同 stage 其他 task。

**【难点】** 只看整个作业总耗时无法判断慢在 source、shuffle、GC、sink 还是单一 straggler。

## 第 6 步：增加 Worker，验证“扩容不等于消除热点”

### 执行

```bash
make spark-scale WORKERS=2
make status
make spark-worker-ui WORKER_INDEX=1
make spark-worker-ui WORKER_INDEX=2
make spark-skew WORKERS=2
```

### 目的

观察相同 8 个 shuffle partition 如何分配给更多 Executor，同时验证原始 `hot` key 仍然只进入一个 partition。

### 预期结果

- Master UI 显示两个 Worker；
- Worker 总可用 cores/内存增加；
- 原始 skew 表仍有一个巨型 partition；
- salted 结果仍保持正确。

### 如何分析

扩容可以让不同 partition 并行，但不能把已经形成的一个热点 partition 自动拆成多份。整个 stage 仍要等待最慢 task 完成。

两个 Worker 容器共享同一台 Mac，因此 CPU、内存带宽和磁盘存在争用。不能把本地时间差外推成生产多机线性加速比。

## 第 7 步：理解 AQE 的能力边界

脚本开启：

```text
spark.sql.adaptive.enabled=true
spark.sql.adaptive.skewJoin.enabled=true
```

要区分：

- AQE 可以基于运行时统计合并小 shuffle partition、改变部分 join 策略，并在满足条件时拆分 skew join partition；
- `skewJoin` 针对 join 场景，不会自动重写任意 groupBy 的一个超热业务 key；
- AQE 可能让最终 partition 数不同于静态配置；
- AQE 不能修复 join fan-out、错误去重或错误聚合等业务 bug。

面试回答“开启 AQE 就解决倾斜”是不完整的。应先说明算子类型、热点 key、表大小、统计信息和实际 adaptive plan。

## 第 8 步：运行 Spark 声明式 Pipeline

### 先生成输入并只分析 DAG

```bash
make generate-exact
make spark-declarative-dry-run
```

### 目的

dry-run 读取 [spark-pipeline.yml](../spark/declarative/spark-pipeline.yml) 和 transformation 定义，分析数据集依赖，但不读取业务输入或写出最终数据。

### 预期结果

命令应成功识别：

```text
raw_events
    ▼
valid_events
    ▼
five_minute_metrics
```

### 再实际执行

```bash
make spark-declarative
```

配置文件指定项目名、代码发现目录、storage、warehouse 和 Spark 参数；[events.py](../spark/declarative/transformations/events.py) 中：

- `@dp.temporary_view` 定义临时中间数据集；
- `@dp.materialized_view` 定义需要物化的数据集；
- `spark.table("raw_events")` 声明依赖；
- Python 函数返回 DataFrame，框架据此构建 DAG。

### 如何分析

**【重点】声明式不等于无执行成本。** 你仍要理解 schema、filter、Window、groupBy、shuffle 和物化策略。数据集定义函数应该返回 DataFrame，不要在函数中手工 `collect()`、发送 HTTP 或任意写文件。

当前 companion 是简化 happy path：没有完整 raw malformed JSON 证据、Quarantine 和独立 verifier，不能替代 Lab 02 主作业。它依赖仓库固定的 Spark 4.2.0；旧版本可能没有 `pyspark.pipelines` / `spark-pipelines`。

## 第 9 步：从吞吐和 SLA 推导初始容量

### 执行 10 TB / 60 分钟

```bash
python3 tools/sizing.py \
  --input-tb 10 --target-minutes 60 \
  --worker-throughput-mibps 80 --safety-factor 1.5 \
  --cores-per-worker 4 --partition-mib 256
```

### 预期结果

```text
estimated_workers=50
estimated_cores=200
starting_partitions=37253
```

### 再改为 10 分钟 SLA

```bash
python3 tools/sizing.py \
  --input-tb 10 --target-minutes 10 \
  --worker-throughput-mibps 80 --safety-factor 1.5 \
  --cores-per-worker 4 --partition-mib 256
```

预期 worker 初估增至 299，而输入大小和 starting partitions 仍相同。

### 如何分析公式

```text
input_mib = 十进制 TB 转换为 MiB
workers = ceil(input_mib / (单 worker 实测 MiB/s × SLA 秒数) × 安全系数)
partitions = ceil(input_mib / 目标 partition MiB)
```

**【难点】** `80 MiB/s` 必须来自代表性格式、压缩、join、聚合和 sink 的端到端基准，不是云盘宣传带宽。估算只是起点，还要满足内存、CPU、shuffle、对象存储限流、失败重试和预算约束。

## 第 10 步：亲手做三道编码题

先做题，完成后再展开答案。

### 题目 1：把平均值改写为可合并的两阶段聚合

每个 `(key,salt)` 应保存什么，第二阶段才能得到正确全局 avg？为什么不能直接平均局部平均值？

### 题目 2：降低热点比例

临时把 `id % 10 != 0` 改成 `id % 2 != 0`，先预测热点比例和 partition 分布，再运行。完成后恢复源代码。

### 题目 3：为结果增加守恒断言

除了 `exceptAll` 比较总和，再断言 salted 聚合后的 `total` 之和等于原始 `value` 之和。思考浮点聚合顺序是否可能影响严格相等。

<details><summary>参考答案（完成后再展开）</summary>

题目 1：第一阶段保存 `partial_sum` 与 `partial_count`，第二阶段分别求和，最后 `sum_sum / sum_count`。

```python
partials = salted.groupBy('key', 'salt').agg(
    F.sum('value').alias('partial_sum'),
    F.count('*').alias('partial_count'),
)

averages = (
    partials.groupBy('key')
    .agg(
        F.sum('partial_sum').alias('total_sum'),
        F.sum('partial_count').alias('total_count'),
    )
    .withColumn('average', F.col('total_sum') / F.col('total_count'))
)
```

`(局部平均 A + 局部平均 B) / 2` 只有两个局部样本数相同时才正确。

题目 2：`id % 2 != 0` 使约 50% 行为 hot；热点 partition 仍明显偏大，但 max share 低于 90% 场景。这证明倾斜是连续程度，不是简单的有/无。

题目 3：概念代码如下：

```python
source_total = events.agg(F.sum('value')).first()[0]
result_total = two_stage.agg(F.sum('total')).first()[0]
assert result_total == source_total
```

当前 `value` 是较小整数转换的 double，总量仍能精确表示；一般浮点 sum 的结合顺序变化可能产生微小差异，生产测试应优先使用整数/DECIMAL，或定义合理 tolerance。

</details>

## 常见错误与定位

| 现象 | 最可能原因 | 正确分析 |
|---|---|---|
| 分区数增加但最慢 task 没改善 | 单个业务 key 仍过热 | 看 key 频率与最大 partition |
| salted 后结果 key 变多 | 忘了按原 key 第二次聚合 | salt 只能是内部执行细节 |
| salted 后总和变化 | partial/final 合并逻辑错误 | 先做业务等价断言 |
| 8 个分区没有 8 行统计 | AQE 合并、空 partition | 不要死记分区行数 |
| 增加 Worker 没有线性加速 | 热点、同机争用、串行阶段 | 看 task 与资源指标 |
| UI 404/连不上 | 短作业已结束 | 作业运行时打开 Driver UI |
| dry-run 成功但业务不正确 | DAG 可分析不等于业务验证 | 仍需契约、样本和 verifier |
| 容量估算很大 | SLA 很紧或吞吐假设很低 | 校准实测，不要任意改数字 |

## 面试高频追问

1. **如何判断数据倾斜？** 比较 key 频率、partition 大小、task duration/shuffle/spill 的分位数，找是否少数 task 长尾。
2. **增加 `spark.sql.shuffle.partitions` 能解决热点 key 吗？** 不能直接拆一个 key；它只提供更多 hash 桶。
3. **salting 的代价是什么？** 额外列、中间 key、一次聚合/可能的 shuffle、代码复杂度和参数调优。
4. **什么聚合适合两阶段？** sum/count/min/max，以及保存 sum+count 后的 avg；exact distinct 不能直接把局部 count 相加。
5. **广播能解决什么倾斜？** 若 join 一侧确实足够小，广播可避免大表按 join key shuffle；要评估 Executor 内存和广播超时。
6. **AQE 是否一定能修复 skew join？** 不一定，要满足 join 类型、统计阈值和计划条件，并检查最终 adaptive plan。
7. **为什么要看 p95/p99 而不是平均 task 时间？** stage 完成取决于尾部 task，平均值会掩盖 straggler。
8. **TB/PB 是否意味着必须 Spark？** 不能只看总量，要结合处理模型、SLA、吞吐、状态、生态和团队运维能力。

## 本章的生产边界

- 合成 100 万行只隔离一个变量，不能代表真实压缩文件、join、UDF、网络和 sink；
- 本地多 Worker 共享物理机，不能证明生产横向扩展；
- salting 适用于已确认热点且能正确合并的场景，不应默认加到所有 key；
- 声明式 companion 没有完整质量隔离和 verifier；
- 容量脚本不包含云服务配额、对象存储请求率、数据本地性、故障余量和成本优化；
- 可靠 benchmark 应固定输入/资源/版本，定义预热策略，至少多次运行并报告分位数。

## 完成与验收标准

只有同时做到以下事项，才算完成 Lab 04：

- 能从代码推导出 90 万 hot 行、10 个 cold key、11 个结果 key；
- 能用 max/median 和 max share 描述 salting 前后分布；
- 能从 physical plan 指出两阶段聚合的两个 Exchange/Aggregate；
- 三种 salt 数都保持 `salting_preserves_sums=True`；
- 能解释增加 Worker 为什么不自动拆热点 key；
- 能说明 AQE skew join 与 groupBy skew 的边界；
- 能画出声明式 `raw_events → valid_events → five_minute_metrics` DAG；
- 能复算 10 TB/60 分钟的容量估计，并指出假设；
- 完成至少一道编码题并恢复主实验代码。

将分区计数、max/median、physical plan 证据、Worker 数和容量假设记录到 [实验报告模板](../../docs/LAB_REPORT_TEMPLATE.md)。完成后运行 `make spark-down`；下一步进入 [Lab 05](../05-flink-bounded/README.md)。
