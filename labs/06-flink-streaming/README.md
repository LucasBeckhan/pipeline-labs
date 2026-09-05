# Lab 06：Kafka + Flink 事件时间、Watermark 与迟到分流

预计用时：90–120 分钟。建议先完成 [Lab 05](../05-flink-bounded/README.md)。

## 0. 本实验在课程中的位置

Lab 05 已经用**有界文件**跑过同一条 Flink DataStream 业务链路。本实验把 source 换成**不会主动结束的 Kafka**，重点不再只是“能不能算出结果”，而是持续流问题：窗口何时结束、乱序怎样容忍、太晚的数据怎样分流，以及作业不结束时 FileSink 何时提交文件。

本章解决**事件时间正确性**；下一章 [Lab 07](../07-flink-recovery/README.md) 再解决 checkpoint、故障恢复、savepoint 和扩容。

## 1. 学习目标

完成后，不看文档也应该能够：

1. 区分 event time、processing time、ingest time 和 watermark；
2. 解释“10 分钟 watermark”为什么不是“每条数据等待 10 分钟”；
3. 在 Flink UI 中找到 source、watermark、窗口、checkpoint 和 backpressure；
4. 亲手让一条合法事件进入 `late/`，让一条非法事件进入 `quarantine/`；
5. 区分 watermark、allowed lateness、idle timeout、状态 TTL、checkpoint interval；
6. 说清 continuous Kafka 作业与 `flink-kafka-once` 的边界。

> **【重点】** 事件属于哪个窗口由 `event_time` 决定；窗口何时触发由 watermark 推进决定。
>
> **【难点】** “事件本身很旧”不足以证明它是 late。只有当记录到达算子时，当前 watermark 已越过该事件所属窗口的结束时间，它才会被判为迟到。

## 2. 前置知识、资源与文件

### 2.1 前置条件

- 终端位于仓库根目录，也就是能看到 `Makefile` 的目录；
- Docker Desktop 已启动，建议至少分配 4 CPU、8 GiB 内存；
- 已理解 Lab 01 的 `event_id`、`event_time`、`ingest_time`；
- 已完成 Lab 05，知道 `keyBy`、窗口和 side output 的基本含义。

先执行：

```bash
pwd
test -f Makefile && echo "repository root: OK"
make doctor
make versions
```

**目的：** 避免在 `~` 目录执行 `make`，同时确认 Docker、Compose、端口和固定版本。

**预期：** 出现 `repository root: OK`；`make versions` 显示固定的 Flink、Kafka、Java/Maven 镜像版本。若 Docker Hub 超时，先按 [故障排查手册](../../docs/TROUBLESHOOTING.md) 处理网络，不要把镜像下载失败误判成 Flink 代码错误。

### 2.2 本章源码入口

- 主入口：[FlinkPipelineJob.java](../flink/src/main/java/com/example/pipeline/FlinkPipelineJob.java)
- 校验旁路：[ParseAndValidateFunction.java](../flink/src/main/java/com/example/pipeline/ParseAndValidateFunction.java)
- 去重状态：[DeduplicateFunction.java](../flink/src/main/java/com/example/pipeline/DeduplicateFunction.java)
- 窗口聚合：[MetricAggregateFunction.java](../flink/src/main/java/com/example/pipeline/MetricAggregateFunction.java)
- 窗口元数据：[AddWindowMetadataFunction.java](../flink/src/main/java/com/example/pipeline/AddWindowMetadataFunction.java)
- 生成/发布数据：[generate_events.py](../../tools/generate_events.py)
- 命令和服务：[Makefile](../../Makefile)、[compose.yaml](../../compose.yaml)

### 2.3 三终端分工

三个终端都先进入仓库根目录：

| 终端 | 用途 | 原因 |
|---|---|---|
| A | 启动 Flink continuous 作业 | `make flink-kafka` 会一直等待，不自动结束 |
| B | 向 Kafka 生产数据 | 在作业运行时控制到达顺序 |
| C | 查询作业、检查输出、取消作业 | 不打断 A 的日志即可管理集群 |

## 3. 先建立正确的心智模型

一条 `event_time=00:01` 的事件属于 `[00:00, 00:05)` 五分钟窗口。若它到达时算子 watermark 已经是 `00:05:30`：

- 默认 `allowed lateness=0`，它进入 late side output；
- 若 `allowed lateness=60s`，窗口状态仍保留，事件可触发更新结果；
- 若 watermark 已超过 `00:06:00`，60 秒允许期也结束了。

本项目默认参数：

| 参数 | 默认值 | 真正作用 | 不等于什么 |
|---|---:|---|---|
| watermark out-of-orderness | 600 秒 | 最大已见事件时间减 10 分钟，估计时间进度 | 每条记录 sleep 10 分钟 |
| idle timeout | 60 秒 | 暂时忽略长期无数据的输入，避免其 watermark 永久拖后 | 删除 Kafka 分区 |
| allowed lateness | 0 秒 | 窗口首次触发后还保留多久接收更新 | watermark 延迟 |
| dedup TTL | 24 小时 processing time | 限制流式 `event_id` 去重状态的保留 | 按 event time 删除昨天数据 |
| checkpoint interval | 10 秒 | 拍一致快照并驱动 FileSink 提交 | 五分钟业务窗口 |

> **【重点】** watermark 是事件时间进度估计；checkpoint 是状态与输入位置的一致快照。二者解决不同问题。

## 4. 实验一：单分区、单并行度基线

为让时间顺序可复现，本节使用一个全新 topic、一个 Kafka 分区和一个 Flink 并行实例。不要复用已有旧数据的 `pipeline-events`。

### 步骤 1：启动 Kafka 并创建 topic

终端 A：

```bash
make kafka-up TOPIC=flink-time-lab KAFKA_PARTITIONS=1
make kafka-topic-describe TOPIC=flink-time-lab
```

**执行目的：** `kafka-up` 启动单节点 Kafka，并幂等创建 `flink-time-lab`；单分区可排除“多个活跃输入取最小 watermark”的干扰；describe 用来证明分区和 leader 已就绪。

**预期现象：** describe 结果包含 topic 名和 1 个 partition。第一次运行可能先拉取镜像。

**如何分析：** 如果分区数不是 1，说明同名 topic 以前已按其他分区数创建；创建命令不会缩减旧 topic。初学阶段换一个全新名字，例如 `flink-time-lab-02`，后续命令也全部换成该名字。

### 步骤 2：提交持续 Flink 作业

终端 A：

```bash
make flink-kafka TOPIC=flink-time-lab KAFKA_PARTITIONS=1 FLINK_PARALLELISM=1 \
  FLINK_GROUP_ID=flink-time-lab \
  FLINK_STREAM_OUTPUT=/workspace/output/flink/time-lab \
  FLINK_STREAM_CHECKPOINT=/workspace/checkpoints/flink/time-lab
```

这个 Make 目标实际会依次：

1. 确认 Kafka topic 存在；
2. 用 Maven 编译、测试并打出 `flink-pipeline-lab-1.0.0.jar`；
3. 启动 JobManager、TaskManager、client；
4. 在 `flink-client` 内执行 `flink run`，以 Kafka 为 source 提交 `FlinkPipelineJob`。

**执行目的：** 建立一个持续读取 Kafka、使用 event time、checkpoint 和 FileSink 的作业。

**预期现象：** 命令不会自动返回；Flink UI <http://localhost:18082> 出现名为 `pipeline-lab-flink` 的 RUNNING 作业。首次构建需下载 Maven 依赖。

**如何分析：** UI 没有 job 时，在终端 C 执行 `make status`，再用 `make logs-flink` 看最早错误（读到后 `Ctrl-C` 退出日志）。没有可用 slot 时确认 TaskManager 已启动。compose 中每个 TaskManager 有 2 个 slot，本实验只需 1 个并行实例。

### 步骤 3：发送正常事件流

终端 B：

```bash
make kafka-produce TOPIC=flink-time-lab KAFKA_PARTITIONS=1 \
  EVENTS=2000 KAFKA_RATE=50 LATE_RATE=0
```

**执行目的：** 生成 2,000 个逻辑事件，以每秒约 50 个发布；生成器仍按默认比例注入重复和业务非法记录。`LATE_RATE=0` 让第一轮先建立正常时间进度，后面再人工制造确定超迟到。

**预期现象：** 生产约持续 40 秒，物理消息略多于 2,000（重复副本也会发送）。UI 的 source、parse、dedup、window 计数增长。

**如何分析：** 不要期待每个算子的 records in/out 相等：

```text
Kafka 物理消息
  └─ parse-and-validate ──非法──> quarantine
             └─合法──> event-id-deduplicate ──重复被抑制
                              └─唯一合法事件──> 5 分钟窗口
```

因此 `source >= 合法记录 >= 去重后记录`，这是有意的质量和去重规则，不是数据无故丢失。

### 步骤 4：观察 DAG、watermark 与 checkpoint

打开 <http://localhost:18082>，进入 RUNNING job，按顺序看：

1. **Job Graph**：source、`parse-and-validate`、`event-time-and-watermarks`、`event-id-deduplicate`、窗口与三个 FileSink；
2. **Vertex/Subtask Metrics**：records in/out、current input watermark；
3. **Checkpoints**：确认大约每 10 秒触发并至少有一个 COMPLETED；
4. **Back Pressure**：小数据通常应低，持续高则检查 sink、CPU 和日志。

**目的：** 把代码算子链映射到实际运行的并行任务和指标。

**预期：** watermark 随最大 `event_time` 推进；checkpoint 周期完成；窗口越过结束时间后，`metrics/` 下逐步出现正式 part 文件。

**分析：** FileSink 在 checkpoint 成功后才将流式 in-progress 文件转为已提交文件。临时文件不代表业务结果已提交。checkpoint 连续失败时先看详情，不要只增大 timeout。

### 步骤 5：从宿主机检查输出

终端 C：

```bash
find output/flink/time-lab -maxdepth 3 -type f -print
```

**目的：** 理解容器内 `/workspace/output/...` 通过 bind mount 对应仓库的 `output/...`。

**预期：** `metrics/` 和 `quarantine/` 中出现 part 文件；此时 `late/` 可能没有正式内容。

**分析：** quarantine 有内容是因为默认 `INVALID_RATE=0.02`，不是作业失败。目录完全无正式文件时，先查成功 checkpoint 和窗口 watermark。

## 5. 实验二：人工制造“确定超迟到”

### 步骤 6：确认 watermark 已越过目标窗口

等步骤 3 生产结束，并在 UI 确认窗口算子的 watermark 已超过 `2026-01-01 00:05:00 UTC`。

即将发送的事件时间是 `00:01`，属于 `[00:00, 00:05)`。只有先做这个确认，后面的 late 结论才成立。

### 步骤 7：发送合法但超迟到的事件

终端 B：

```bash
docker compose --env-file versions.env --file compose.yaml exec kafka \
  /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server kafka:9092 --topic flink-time-lab
```

粘贴下面**完整一行**并回车：

```json
{"schema_version":1,"event_id":"manual-too-late-01","user_id":"manual-user","event_type":"purchase","product_id":"manual-product","category":"books","price_cents":1200,"quantity":2,"event_time":"2026-01-01T00:01:00.000Z","ingest_time":"2026-01-01T02:00:00.000Z","region":"ap-east"}
```

按 `Ctrl-C` 退出 producer，等待下一次成功 checkpoint。终端 C：

```bash
grep -R -n 'manual-too-late-01' output/flink/time-lab/late
```

**目的：** 发送业务合法、ID 全新、但所属窗口已关闭的事件。

**预期：** 在 `late/` 找到该事件，它不增加已关闭窗口收入。

**分析：** 故意使用全新的 `event_id`。重发已处理过的 ID 可能先被 dedup 过滤，根本到不了窗口的 late 判断。算子顺序会影响观察结果。

> **【难点】** 迟到与非法是两个正交维度。代码先校验，再分配 watermark、去重和开窗，所以非法记录不会进入 late 判断。

### 步骤 8：发送非法记录

再次启动同一个 console producer，粘贴：

```json
{"schema_version":1,"event_id":"manual-invalid-01","user_id":"manual-user","event_type":"purchase","product_id":"manual-product","category":"books","price_cents":1200,"quantity":0,"event_time":"2026-01-01T00:01:00.000Z","ingest_time":"2026-01-01T02:00:00.000Z","region":"ap-east"}
```

退出并等待 checkpoint，然后：

```bash
grep -R -n 'manual-invalid-01' output/flink/time-lab/quarantine
```

**预期：** 在 quarantine 找到它，在 late 中找不到。

**分析：** `quantity=0` 违反共同事件契约。`ParseAndValidateFunction` 在主流之前就把它分到 quarantine；时间语义仅作用于校验通过的事件。

## 6. 实验三：有界 Kafka 快照

### 步骤 9：先取消 continuous 作业

终端 C 列出作业：

```bash
docker compose --env-file versions.env --file compose.yaml exec -T flink-client \
  flink list --jobmanager flink-jobmanager:8081
```

复制真实 Job ID，再把占位符替换掉：

```bash
docker compose --env-file versions.env --file compose.yaml exec -T flink-client \
  flink cancel --jobmanager flink-jobmanager:8081 真实_JOB_ID
```

**目的：** 释放 slot并避免两个实验混淆输出。仅在终端 A 按 `Ctrl-C` 不能作为可靠取消；CLI 退出不等于集群 job 已取消。

**预期：** UI 中状态变为 CANCELED，终端 A 随后退出或报告作业结束。

### 步骤 10：运行 bounded Kafka 变体

```bash
make flink-kafka-once TOPIC=flink-time-lab KAFKA_PARTITIONS=1 FLINK_PARALLELISM=1 \
  FLINK_KAFKA_ONCE_OUTPUT=/workspace/output/flink/kafka-once-01 \
  FLINK_KAFKA_ONCE_CHECKPOINT=/workspace/checkpoints/flink/kafka-once-01
```

**目的：** 作业启动时捕获各分区 latest offset，只读到该边界后结束。

**预期：** 作业从 RUNNING 到 FINISHED，命令返回，结果在 `output/flink/kafka-once-01`。

**分析：** 这是 Kafka 的**有界快照/回放**，不是持续流。主类选择 BATCH 模式并禁用 streaming checkpoint；输入到终点后提交结果。它不会复现 continuous 作业中在线 watermark 的迟到淘汰，历史记录在有界计算中仍可进入窗口。

## 7. 选做：允许迟到更新

确保上一作业已结束，创建新 topic 和输出：

```bash
make kafka-up TOPIC=flink-allowed-late KAFKA_PARTITIONS=1
make flink-build
make flink-up WORKERS=1
docker compose --env-file versions.env --file compose.yaml exec flink-client \
  flink run --jobmanager flink-jobmanager:8081 --parallelism 1 \
  --class com.example.pipeline.FlinkPipelineJob \
  /workspace/labs/flink/target/flink-pipeline-lab-1.0.0.jar \
  --source kafka --brokers kafka:9092 --topic flink-allowed-late \
  --group-id flink-allowed-late \
  --output /workspace/output/flink/allowed-late-01 \
  --checkpoint /workspace/checkpoints/flink/allowed-late-01 \
  --parallelism 1 --allowed-lateness-seconds 60
```

用 console producer 按顺序发送三个**不同 event_id** 的合法事件：

1. `00:01:00`：给 `[00:00, 00:05)` 一条数据；
2. `00:15:30`：最大事件时间前推，使 10 分钟乱序 watermark 约为 `00:05:30`；
3. `00:02:00`：窗口已首次触发，但只超过窗口结束约 30 秒，仍在 60 秒允许期内。

等待 checkpoint 后检查 `metrics/`，相同窗口键可能出现多条累计快照。

> **【重点】** FileSink 是 append 文件 sink，不会自动 upsert。允许迟到更新后，不能把同一窗口的多条快照相加；本实验只正向累计时可按键取最大 `event_count`，但有撤回/负修正时也不成立。生产应使用支持 changelog/upsert/事务语义的 sink。

## 8. 源码阅读顺序

1. 在 `FlinkPipelineJob.main()` 先画主链：`source → parse → watermark → keyBy/dedup → keyBy/window → sinks`；
2. 读 `createSource()`：比较 Kafka continuous 与 `setBounded(OffsetsInitializer.latest())`；
3. 读 `ParseAndValidateFunction`：主输出和 quarantine side output；
4. 读 `DeduplicateFunction`：`ValueState<Boolean>`、按 `event_id` keyBy、24 小时 processing-time TTL；
5. 回主类看 `forBoundedOutOfOrderness`、`withIdleness`、五分钟窗口和 late `OutputTag`；
6. 读两个聚合类：一个增量维护状态，一个附加窗口边界；
7. 最后读 `configureCheckpoints()`、`sinkJson()`：continuous 才开启 EXACTLY_ONCE checkpoint，FileSink 按 checkpoint 提交。

```text
KafkaSource
  → parse-and-validate ───────────────→ quarantine FileSink
  → timestamps/watermarks
  → keyBy(event_id) + ValueState TTL
  → keyBy(region, category) + 5m event-time window
       ├─ 正常/允许迟到结果 ─────────→ metrics FileSink
       └─ 超过 allowed lateness ─────→ late FileSink
```

## 9. 生产常见问题与排障

| 现象 | 优先证据 | 常见原因 | 处理思路 |
|---|---|---|---|
| watermark 不动 | 各 source/subtask watermark、分区流量 | 活跃分区无数据、上游停滞、时间戳异常 | 合理 idleness；修复分区/时间戳，不盲目减延迟 |
| late 突增 | producer 延迟、event_time 分布 | 上游积压、时钟/字段错误、预算太小 | 定位来源，再调整预算或旁路补偿 |
| checkpoint 超时 | duration、alignment、state size、backpressure | 状态/下游/存储慢 | 沿 DAG 找反压源，评估状态与 I/O |
| 只有临时文件 | completed checkpoint、sink 日志 | checkpoint 未完成 | 修复 checkpoint，不把 `.inprogress` 当结果 |
| 旧 ID 不进 late | dedup records out、TTL | 在窗口前被去重 | 用全新 ID 验证，明确算子顺序 |
| 状态持续变大 | key 基数、TTL、精确 UV 集合 | 高基数、TTL 太长 | 估算上限，分层/近似聚合 |
| checkpoint 后仍有外部重复 | sink 提交协议 | 外部副作用不受状态快照自动保护 | 使用事务、幂等键或两阶段提交 |

本项目只有单 broker、单机 bind-mounted checkpoint 和本地 FileSink；它能验证语义，不能证明 JobManager HA、跨主机磁盘故障和对象存储提交已达生产要求。

## 10. 面试高频题

### Q1：Watermark 是什么？

要点：算子对事件时间进度的估计；下游通常受活跃输入最小值约束；用于触发 event-time timer/窗口，不是完整性证明或固定 sleep。

### Q2：乱序与迟到有何区别？

要点：乱序描述到达顺序；记录到达时 watermark 已越过相关窗口边界，才在该算子语义下成为 late。

### Q3：为什么要设置 idleness？

要点：无数据输入会拖住最小 watermark；标记 idle 可暂时排除。但 timeout 太短会让恢复来数的数据更易被判迟到。

### Q4：Checkpoint 是否保证任意 sink exactly-once？

要点：不能；还需可重放 source、可恢复计算和支持事务/幂等的 sink。HTTP 成功后、checkpoint 前崩溃仍可能重复。

### Q5：本项目去重 TTL 按什么时间？

要点：processing time；控制 `event_id` 状态保留，不是按 event time 清历史。到期后同 ID 重放会被视为新事件。

## 11. 动手练习

先做再展开答案。

1. topic 改成 4 个分区后，为什么 watermark 可能变慢？
2. 为什么重发旧 `event_id` 可能既不进 metrics，也不进 late？
3. 降低业务延迟，只把 checkpoint interval 从 10 秒降到 1 秒够吗？
4. allowed lateness 产生两条相同窗口记录，能直接相加吗？
5. 如何证明非法分流发生在迟到判断之前？

<details><summary>参考答案与提示</summary>

1. 下游取活跃输入最小 watermark；慢分区拖住整体，无数据分区需 idleness。
2. 去重在窗口前，旧 ID 可能已被 dedup 过滤。
3. 不够。checkpoint 主要影响快照和 FileSink 提交；延迟还受 source、watermark、窗口、反压和 sink 影响，过频 checkpoint 还增加 I/O。
4. 不能。它们是同一窗口的累计快照，直接相加重复计算；应用 upsert/changelog 语义。
5. watermark 越过窗口后发送 `event_time=00:01`、新 ID、`quantity=0` 的记录；它进 quarantine 而非 late。

</details>

## 12. 验收与清理

- [ ] topic 是 1 个分区；
- [ ] UI 中能指出主算子和三个 sink；
- [ ] 至少观察一个成功 checkpoint；
- [ ] 全新合法 ID 进入 `late/`；
- [ ] `quantity=0` 进入 `quarantine/`；
- [ ] 能口述五个时间参数区别；
- [ ] continuous job 已用真实 Job ID 取消；
- [ ] bounded Kafka job 自动结束；
- [ ] 命令、Job ID、watermark、checkpoint、输出已写入 [实验报告模板](../../docs/LAB_REPORT_TEMPLATE.md)。

若还有 RUNNING job，先用步骤 9 的真实 Job ID 取消，再执行：

```bash
make flink-down
make kafka-down
```

这会停止 Flink 计算容器和 Kafka，但不会自动删除 Kafka named volume、`output/` 或 `checkpoints/`。不要删除运行中 job 正在使用的 checkpoint。下一步：[Lab 07](../07-flink-recovery/README.md)。
