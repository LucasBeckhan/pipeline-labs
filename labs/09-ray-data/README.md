# Lab 09：Ray Data ETL、Actor Pool 批推理与安全发布

预计用时：90–120 分钟。先完成 [Lab 08](../08-ray-core/README.md)，理解 task、actor、ObjectRef 和 driver。

## 0. 本实验在课程中的位置

Lab 08 用 Ray Core 手写“每个文件一个 task”，并故意把全部记录拉回 driver，便于观察底层原语。本章改用 Ray Data 的分布式 Dataset，把以下步骤串成一条可执行 Pipeline：

```text
JSONL → 显式解析 → 校验/隔离 → event_id 去重 → 批增强
      → actor pool 模型评分 → 分组聚合 → staging → 原子目录发布
```

这条路径适合离线 ETL、Python 数据处理和批推理。它不提供 Flink continuous job 的 event-time watermark、无限输入 keyed state 或流 checkpoint 语义。

> **【重点】** `map_batches` 用批次摊薄 Python/模型调用成本；`ActorPoolStrategy` 让模型实例常驻并复用。
>
> **【难点】** Ray Data 的“streaming execution”表示有界 blocks 在算子间流水传递，不等于 Kafka 持续流、水位线和事件时间状态系统。

## 1. 学习目标

完成后应能：

1. 解释 Dataset、block、惰性执行和 materialize；
2. 找出 `map`、`filter`、`groupby/map_groups`、`map_batches` 和 aggregate 各自边界；
3. 解释为什么模型在 actor 构造函数加载、在 `__call__` 中批推理；
4. 调整 batch size 和 actor 数，并用资源/吞吐/内存证据分析；
5. 解释热点 `event_id` 为什么可能让 `map_groups` OOM；
6. 读懂 staging、manifest、`_SUCCESS` 和 rename 发布协议；
7. 运行独立 verifier，证明实际 Parquet/JSON 与共同 oracle 一致；
8. 说明 Ray Kafka `trigger="once"` 为什么不是实时流作业。

## 2. 前置条件与文件

### 2.1 环境检查

在仓库根目录：

```bash
test -f Makefile && echo "repository root: OK"
make doctor
make versions
```

建议 Docker 至少 4 CPU、8 GiB 内存。默认 Ray 集群有 head 1 CPU + worker 2 CPU；默认 2 个 scorer actors 各占 1 CPU，代码还要求至少留 1 CPU 给上游任务，所以总计 3 CPU 恰好满足。

若提示需要更多 CPU，不要强行删除保护：降低 `RAY_SCORER_ACTORS`，或 `make ray-scale WORKERS=2`。

### 2.2 本章代码

- 主 ETL：[data_pipeline.py](../ray/data_pipeline.py)
- Kafka 有界入口：[kafka_once_pipeline.py](../ray/kafka_once_pipeline.py)
- 可执行语义测试：[test_ray_pipeline.py](../../tests/test_ray_pipeline.py)
- 共同正确性规则：[event_model.py](../../common/event_model.py)
- 独立输出校验：[verify_outputs.py](../../tools/verify_outputs.py)
- Ray 服务资源：[compose.yaml](../../compose.yaml)

## 3. 实验一：跑通并严格验收 Ray Data Pipeline

### 步骤 1：生成共同输入和参考答案

```bash
make generate-exact
make reference
```

**目的：** 使用固定输入，并由不依赖 Ray 的 Python oracle 生成 `output/reference/manifest.json`。

**预期：** `data/generated/` 有 JSONL 分片；reference manifest 含物理数、非法数、去重后数、风险数和窗口指标。

**分析：** `generate-exact` 只关闭 late 注入，仍保留默认重复率和非法率，以便测试校验/去重。

### 步骤 2：运行唯一 run-id 的 Ray Data 作业

```bash
make ray-data RAY_RUN_ID=ray-data-01
```

这个 Make 目标会：构建镜像、启动 Ray head/worker/client，再在 client 执行 `data_pipeline.py`，输入 `/workspace/data/generated`，输出根目录 `/workspace/output/ray`。

**目的：** 运行完整 ETL、actor-pool 评分、聚合与提交。

**预期：** 控制台先打印 Ray Data `stats()`，最后显示：

```text
committed_output=/workspace/output/ray/ray-data-01
```

输出目录包含：

| 路径 | 内容 |
|---|---|
| `quarantine/` | 非法业务记录，JSON parts |
| `scored/` | 校验通过、按 ID 去重、增强并评分后的 Parquet |
| `metrics/` | 五分钟/地区/品类聚合 Parquet |
| `run-manifest.json` | run-id、版本、计数与指标摘要 |
| `_SUCCESS` | 该 run 已完成发布的标记 |

检查：

```bash
find output/ray/ray-data-01 -maxdepth 3 -type f -print
python3 -m json.tool output/ray/ray-data-01/run-manifest.json
```

**如何分析：** 相同 run-id 再运行会报 `output already exists`。这是防覆盖保护，不是 bug。新实验使用 `ray-data-02` 等新 ID；不要为了“变绿”随意删除仍被读取的生产输出。

### 步骤 3：用独立 verifier 验证实际文件

```bash
make verify-ray RAY_RUN_ID=ray-data-01
```

**目的：** verifier 实际读取 Parquet、quarantine、manifest 和 `_SUCCESS`，再与共同 oracle 比较，而不是相信作业自己打印的计数。

**预期：** 输出类似：

```json
{"status": "PASSED", "engine": "ray", "checked": [...]}
```

**如何分析失败：**

- `missing _SUCCESS`：run 未完成发布或路径指定错；
- manifest 与文件计数不一致：提交内容损坏或代码有错误；
- duplicate `event_id`：去重阶段失效；
- metrics differ：检查校验、去重版本、时间窗口、整数收入；
- reference 来自另一批输入：重新 `make generate-exact`、`make reference`、用新 run-id 重跑。

### 步骤 4：运行最小语义测试

```bash
make ray-test
```

**目的：** 在一个隔离的本地 Ray runtime 中，用 3 条可读小数据验证：时间字符串没有被 reader 自动转型、1 条非法被隔离、重复 ID 保留最新 ingest 版本、收入为 3000。

**预期：** pytest 通过。

**边界：** 该测试验证变换语义，不验证 Docker 多节点调度、Dashboard、Kafka 或大规模性能。`make ray-test` 显式取消 `RAY_ADDRESS`，不会依赖正在运行的集群。

## 4. 按执行顺序读源码

### 步骤 5：从 `main()` 找触发点

按下面顺序读 `data_pipeline.py`：

1. `parse_args()`：输入、output root、run-id、actor 数、batch size；
2. `ray.init()`：连接 compose Ray 集群；
3. `read_events()`：构建 Dataset；
4. `build_pipeline()`：返回 invalid、scored、metrics 三条 Dataset；
5. `materialize()` 与 `stats()`：触发/固定计算，输出执行统计；
6. `commit_outputs()`：写 staging、manifest、success 标记并发布；
7. `ray.shutdown()`：断开当前 client。

> **【重点】** Ray Data 变换通常是惰性的；定义 `map/filter` 不等于已完成全部计算。`materialize`、`count`、`take_all`、`write_*` 等动作会触发执行。反复 action 可能导致重复计算，所以要理解何处物化与复用。

### 步骤 6：读数据与保留字符串契约

`read_events()` 使用：

```text
read_text(file_extensions=["jsonl"]) → map(parse_json_line)
```

而不是直接 `read_json`，因为某些 reader/底层库会把 `*_time` 推断成 Timestamp。共同跨引擎 wire contract 要求 ISO-8601 字符串，所以这里显式 `json.loads`。

本数据只注入“JSON 语法合法但业务字段非法”的记录。真正破损 JSON 会在 `parse_json_line` 抛错并使 job 失败；若生产要隔离 malformed raw payload，需在解析层返回成功/失败联合结果并保留原文。

### 步骤 7：读校验与分支复用

`map(attach_validation)` 为每条记录附上错误码，随后分成 invalid/valid。`checked.materialize()` 是因为两个分支都会复用检查结果，避免分别重算。

代价是占用 object store。生产不能把所有中间 Dataset 都无脑 materialize；应在“重复计算成本”与“物化内存/磁盘成本”之间权衡。

### 步骤 8：读 Shuffle 去重

```python
valid.groupby("event_id").map_groups(keep_latest, batch_format="pandas")
```

含义：按 `event_id` 重分布，把相同 ID 放入同一个 pandas group，再按 `ingest_time` 稳定排序取最后一条。

**【难点】** 一个 key 的完整 group 必须能在单个 worker/批处理中处理。若一个热点 ID 有数千万版本，单 group 会 OOM。`groupby` 也意味着网络 shuffle，不能按普通逐行 map 的成本估算。

### 步骤 9：读向量化批增强

`map_batches(enrich_batch, batch_format="pandas")` 一批计算：

- event time 向下取整到五分钟；
- 得到 window start/end；
- 只有 purchase 计入 `price_cents * quantity`；
- 金额使用整数分，避免浮点误差。

批次过小会增加 Python 调用/调度开销；过大会增加单批内存和尾延迟。

### 步骤 10：读 Actor Pool 模型评分

`BatchRiskScorer` 是 callable class：

- `__init__` 模拟模型加载，只在 actor 创建时执行；
- `__call__` 接收 pandas batch 并评分；
- `ActorPoolStrategy(size=scorer_actors)` 固定 actor 数；
- `num_cpus=1` 表示每个 scorer actor 占 1 CPU；
- `scorer_local_batch` 只证明**该 actor 实例**被复用，不是全局序号或业务主键。

真实 GPU 模型还应配置 GPU 资源、模型版本、批大小、预热、显存和失败恢复，不能只替换函数体就算生产化。

### 步骤 11：读聚合与 Driver 边界

scored 按 `(window_start, window_end, region, category)` 分组，计算：

- `Count`：事件数；
- `CountDistinct(user_id)`：精确用户数；
- `Sum(revenue_cents)`：整数收入。

最后 manifest 使用 `metrics.take_all()` 把聚合结果收回 driver。课程维度低、结果小，做法合理；高基数维度下要分布式写摘要或单独元数据表，不能把全部指标拖回 driver。

## 5. 实验二：比较 Actor 数与 Batch Size

### 步骤 12：用不同 run-id 做三组实验

```bash
time make ray-data RAY_RUN_ID=actors-1-batch-128 \
  RAY_SCORER_ACTORS=1 RAY_BATCH_SIZE=128

time make ray-data RAY_RUN_ID=actors-2-batch-512 \
  RAY_SCORER_ACTORS=2 RAY_BATCH_SIZE=512

time make ray-data RAY_RUN_ID=actors-2-batch-2048 \
  RAY_SCORER_ACTORS=2 RAY_BATCH_SIZE=2048
```

**目的：** 建立“参数 → 调度/资源 → 性能”的证据，而不是背诵“越大越快”。

每组记录：总时长、`stats()` 各 operator 时间、Dashboard 活跃 actor/task、CPU、object store/spill、输出计数和 verifier。

**预期与分析：**

- batch 变大通常减少调用开销，但提高单批内存和尾部延迟；
- actor 更多只有在输入 blocks 与 CPU 足够时才增加并行，还会增加模型副本内存；
- 2,000 条数据太小，启动/调度噪声可能覆盖差异；
- 首次运行含镜像/worker/actor warm-up，不要只比较一次；
- 每组正确性必须相同，否则“更快”没有意义。

可在本机资源允许时扩大到 100,000 条：

```bash
make generate-exact EVENTS=100000
make reference
```

随后使用全新 run-id 重做三组。不要直接在笔记本生成 TB 数据；规模验证应使用分布式数据源、代表性分布和受控 benchmark。

## 6. 发布协议：结果何时可被消费

`commit_outputs()` 的顺序：

1. 校验 run-id 只含安全字符；
2. 若最终目录已存在则拒绝覆盖；
3. 建立唯一 `.staging-<run>-<uuid>`；
4. 写 quarantine/scored/metrics；
5. 从实际结果生成 `run-manifest.json`；
6. 写 `_SUCCESS`；
7. 同一文件系统内把 staging rename 为最终 run 目录。

读者只消费最终目录且要求 `_SUCCESS`，可避免读到半成品。

> **【难点】** 本地同文件系统目录 rename 的原子发布模式不能原样套到 S3 等对象存储。生产需使用对象存储/表格式支持的 commit protocol、事务元数据或版本化 manifest。相同 run-id 的并发 writer 还需外部协调。

失败 staging 会保留供诊断，代码不会递归删除用户给定路径。这是安全设计，也意味着要监控和治理废弃 staging。

## 7. 实验三：Ray 从 Kafka 读取一次

### 步骤 13：创建 topic 并生产数据

```bash
make kafka-up TOPIC=ray-once-lab KAFKA_PARTITIONS=4
make kafka-produce TOPIC=ray-once-lab KAFKA_PARTITIONS=4 \
  EVENTS=2000 LATE_RATE=0
```

**目的：** 准备一个可捕获 latest offsets 的 Kafka 快照。

### 步骤 14：运行 bounded once reader

```bash
make ray-kafka-once TOPIC=ray-once-lab \
  RAY_KAFKA_OUTPUT=/workspace/output/ray/kafka-once-01
```

**预期：** 作业读取启动时捕获的各分区 `[earliest, latest]` 范围并退出，打印 `bounded_records=...`，Parquet 在 `output/ray/kafka-once-01`。

**如何分析：** 退出后再向 topic 发消息，该作业不会自动处理。脚本只解码并落盘，没有复用完整 ETL/评分/去重链。它证明 Kafka 摄取能力，不证明 Ray 是 Flink 式持续流引擎。

同一输出路径会被拒绝覆盖，重跑必须换路径。脚本可选 `--timeout-ms`，但有限 timeout 可能在到达捕获 offsets 前返回部分结果；默认不设置才可声称读至捕获边界。

## 8. 生产常见问题与排障

| 现象 | 优先证据 | 常见原因/处理 |
|---|---|---|
| actor pool 提示 CPU 不足 | cluster CPU、actor 数 | 每 actor 1 CPU且预留上游 1 CPU；减 actor 或加 worker |
| object store/OOM | block/batch、materialize、spill、引用 | 批太大/物化太多/并发过高；缩批、限并发、释放引用 |
| `map_groups` 某 task OOM | key 频率和 group size | 热点 key 全量进单组；预聚合、改算法或限制版本 |
| actor 多但吞吐不升 | blocks、CPU/GPU、上游吞吐 | 并行度不足或瓶颈不在推理；用 timeline/stats 定位 |
| 输出目录已存在 | run-id 与最终目录 | 保护性失败；新 run-id，不无脑覆盖 |
| 有 staging 没最终目录 | 最早异常、worker/sink 日志 | 发布中途失败；保留诊断，重试用新 ID/协调恢复 |
| verifier metrics 不同 | 输入/reference、时间类型、去重 | 对齐输入，确认字符串时间、latest-ingest 和整数金额 |
| Kafka once 数少 | timeout、captured offsets、分区错误 | 不设有限 timeout，确认 topic/分区和生产完成时点 |

## 9. 面试高频题

### Q1：Ray Data 与 Ray Core 怎么选？

要点：规则化批数据 ETL/批推理优先 Data 的 block/operator、背压和执行优化；自定义任务 DAG/有状态服务用 Core。Data 底层仍使用 Core 原语。

### Q2：`map` 与 `map_batches` 有何区别？

要点：逐行函数简单但 Python 调用多；batch 可用 pandas/NumPy/模型向量化摊销开销，但批太大会增加内存和延迟。

### Q3：为什么 actor pool 适合模型推理？

要点：模型在 actor 构造时加载一次，多批复用；副本数受 CPU/GPU/显存约束，actor 故障仍需重建和结果幂等。

### Q4：Ray Data streaming execution 是流处理吗？

要点：是有界 block 的流水化执行；不自动提供 Flink 的长期 Kafka job、event-time watermark、keyed state/checkpoint。

### Q5：为什么发布需要 `_SUCCESS`/manifest？

要点：计算成功与数据对读者可见要有明确边界；manifest 记录版本和计数，success/事务元数据防止读半成品并支持审计。

## 10. 动手练习

1. 为什么不能对所有中间 Dataset 都调用 `materialize()`？
2. 一个 `event_id` 有一亿个版本，当前 `map_groups` 会发生什么？
3. 把伪模型换成真实模型，应在哪里加载？还需增加哪些生产控制？
4. 为什么不能把 `metrics.take_all()` 直接用于百万维度 manifest？
5. Kafka once 完成后继续生产，为什么旧 job 不消费？
6. 设计三组 actor/batch 实验时，为什么每组都要 verifier？

<details><summary>参考答案</summary>

1. 会占满 object store/磁盘并破坏流水优势；只物化确需复用或需要明确缓存边界的结果。
2. 同 key 的完整 pandas group 需单 worker 处理，可能 OOM；需限制版本、分层/增量去重或改状态/存储模型。
3. actor `__init__` 加载，`__call__` 批推理；还需模型版本、资源声明、预热、批策略、超时、重试、幂等和监控。
4. 全部聚合结果回 driver，会受 driver 内存/序列化限制；应分布式写结果并仅汇总小元数据。
5. `trigger="once"` 在启动时捕获 latest offsets，读到边界即结束，没有常驻轮询。
6. 参数可能引入漏数/重复或资源失败；只有业务结果一致，性能比较才有效。

</details>

## 11. 验收与清理

- [ ] `ray-data-01` 有五类预期产物；
- [ ] `make verify-ray` PASSED；
- [ ] `make ray-test` PASSED；
- [ ] 能沿源码解释 parse→validation→shuffle dedup→batch→actor pool→aggregate；
- [ ] 完成至少两组 batch/actor 对比并记录资源证据；
- [ ] 能解释 staging/manifest/`_SUCCESS`/rename 的边界；
- [ ] Kafka once 自动结束，且能解释它不是持续流；
- [ ] 实验报告写明数据量、run-id、参数、正确性与性能。

清理运行服务：

```bash
make ray-down
make kafka-down
```

这不会删除 `output/ray/`。保留通过 verifier 的 run、stats 和 Dashboard 截图；下一步：[Lab 10](../10-capstone/README.md)。
