# Lab 07：Checkpoint、Savepoint、故障恢复与改并行度

预计用时：90–120 分钟。先完成 [Lab 06](../06-flink-streaming/README.md)，尤其要先会列出和取消 Flink job。

## 0. 本实验在课程中的位置

Lab 06 证明了正常运行时的 event time、watermark 和迟到分流。本章进一步回答生产系统更重要的问题：**TaskManager 进程突然消失时，输入位置、去重状态、窗口状态和 sink 提交状态能否一起恢复？计划升级或扩容时，怎样把状态带到新 job？**

你会做两种恢复：

```text
非计划故障：RUNNING → TaskManager 停止 → checkpoint 自动恢复 → RUNNING
计划变更：RUNNING → stop-with-savepoint → 改资源/并行度 → fromSavepoint → RUNNING
```

> **【重点】** checkpoint 面向自动故障恢复；savepoint 面向计划内停机、升级、迁移和改并行度。
>
> **【难点】** 恢复成功不只是“进程重新变绿”。还要证明 source 没从头乱读、状态没丢、sink 没把已提交窗口重复发布，并且新数据仍能继续处理。

## 1. 学习目标

完成后应能：

1. 解释 checkpoint 中为何不仅有业务 state，还有 source offset 与 sink 提交状态；
2. 停止并恢复 TaskManager，使用 UI/日志给出恢复证据；
3. 用 `stop-with-savepoint` 安全暂停 continuous job；
4. 增加 TaskManager 后，以并行度 4 从真实 savepoint 恢复；
5. 解释稳定 operator UID、key-group 和 max parallelism 对状态映射的意义；
6. 识别“多加 worker”与“改变运行中算子并行度”不是同一件事；
7. 说清本地单 JobManager 实验没有验证哪些生产高可用能力。

## 2. 前置条件、终端分工和代码

### 2.1 环境检查

在仓库根目录执行：

```bash
test -f Makefile && echo "repository root: OK"
make doctor
make status
```

**目的：** 确认目录、Docker 和端口正确，并检查 Lab 06 是否还留有 RUNNING job。

**预期：** 环境检查通过。若 Lab 06 作业仍在，先按其停止步骤用真实 Job ID 取消，避免两个作业共享 slots 和输出。

### 2.2 三终端分工

| 终端 | 用途 |
|---|---|
| A | 提交并保持 continuous Flink job |
| B | 持续向 Kafka 生产数据 |
| C | 故障注入、查询、savepoint、恢复和检查输出 |

### 2.3 重点源码

- [FlinkPipelineJob.java](../flink/src/main/java/com/example/pipeline/FlinkPipelineJob.java)：checkpoint 配置、稳定 UID、source/sink；
- [DeduplicateFunction.java](../flink/src/main/java/com/example/pipeline/DeduplicateFunction.java)：恢复的 keyed `ValueState` 与 TTL；
- [compose.yaml](../../compose.yaml)：1 个 JobManager、每个 TaskManager 2 slots、共享 bind mount；
- [cluster-up.sh](../../scripts/cluster-up.sh)：`make flink-up/scale` 如何启动和缩放 worker。

## 3. Checkpoint 与 Savepoint 的最小知识

| 对比项 | Checkpoint | Savepoint |
|---|---|---|
| 主要用途 | 意外故障后自动恢复 | 计划停机、升级、迁移、改并行度 |
| 触发方式 | 按 interval 自动触发 | 运维人员显式触发 |
| 生命周期 | 引擎按保留策略管理 | 操作者负责长期保存与治理 |
| 本章内容 | Kafka offsets、keyed/window state、FileSink pending commit | 同类一致状态，但用于新提交恢复 |

本项目 continuous 模式每 10 秒开启一次 EXACTLY_ONCE checkpoint，最大并发 checkpoint 为 1，超时 120 秒，并在取消后保留 externalized checkpoint。状态和 checkpoint 写在 bind-mounted `checkpoints/`，所有实验容器可见。

> **【重点】** EXACTLY_ONCE 不表示每条 `processElement` 只执行一次。恢复时允许重放和重新计算；目标是恢复后的 Flink 状态与支持一致提交的 sink 结果，等价于一次无故障执行。

## 4. 实验一：准备有状态持续作业

### 步骤 1：创建四分区 topic

终端 A：

```bash
make kafka-up TOPIC=flink-recovery-lab KAFKA_PARTITIONS=4
make kafka-topic-describe TOPIC=flink-recovery-lab
```

**目的：** 用多个 Kafka 分区制造更接近真实的并行 source，并使用新 topic 避免旧 offsets 干扰。

**预期：** describe 显示 4 个 partitions。若旧同名 topic 分区不符，换全新 topic 名并同步替换后续命令。

### 步骤 2：以一个 TaskManager、并行度 2 启动作业

终端 A：

```bash
make flink-kafka TOPIC=flink-recovery-lab WORKERS=1 FLINK_PARALLELISM=2 \
  FLINK_GROUP_ID=flink-recovery-lab \
  FLINK_STREAM_OUTPUT=/workspace/output/flink/recovery-lab \
  FLINK_STREAM_CHECKPOINT=/workspace/checkpoints/flink/recovery-lab
```

**目的：** 一个 TaskManager 提供 2 slots，恰好运行并行度 2 的主要算子；后续再扩成两个 TaskManager、并行度 4。

**预期：** 终端保持运行；<http://localhost:18082> 出现 RUNNING job；Overview 能看到 1 个 TaskManager 和可用/已用 slots。

**分析：** `WORKERS=1` 控制 TaskManager 容器数；`FLINK_PARALLELISM=2` 控制作业算子并行度。二者相关但不相等。

### 步骤 3：向 Kafka 持续发送数据

终端 B：

```bash
make kafka-produce TOPIC=flink-recovery-lab KAFKA_PARTITIONS=4 \
  EVENTS=10000 KAFKA_RATE=100 LATE_RATE=0
```

**目的：** 让 source offsets、去重状态、窗口状态和 sink 文件在故障前后都有可观察变化。

**预期：** 生产约 100 秒；Flink records in/out 增长。故障注入期间 producer 可以继续向 Kafka 写，这样恢复后能观察 lag 追赶。

### 步骤 4：记录故障前基线

至少等待一个 checkpoint 成功。在 UI 记录：

- 当前 Job ID；
- 最近一次 COMPLETED checkpoint 的 ID、duration、state size；
- source 已处理记录数或 offsets/lag 相关指标；
- watermark；
- 已经提交的 `metrics/` part 文件数和几个已关闭窗口键。

宿主机可执行：

```bash
find output/flink/recovery-lab -maxdepth 3 -type f -print
find checkpoints/flink/recovery-lab -maxdepth 3 -type f -print | head
```

**目的：** 没有故障前基线，就无法证明故障后是否正确恢复。

## 5. 实验二：停止 TaskManager 并自动恢复

### 步骤 5：只停止计算 worker

终端 C：

```bash
docker compose --env-file versions.env --file compose.yaml stop flink-taskmanager
```

**目的：** 模拟 TaskManager/worker 消失，同时保留 JobManager、Kafka、checkpoint 和输出目录。

**预期：** UI 中 TaskManager 数降为 0；job 进入 RESTARTING、FAILING、等待资源或重新部署相关状态，而不是继续正常吞吐。

**如何分析：**

- 若 JobManager 也消失，注入范围错了；本步骤只应停止 `flink-taskmanager`；
- producer 仍可写 Kafka，所以 lag 会增加；
- 此时不要删除 checkpoint 或输出临时文件。

### 步骤 6：重新启动 TaskManager

```bash
docker compose --env-file versions.env --file compose.yaml start flink-taskmanager
```

**预期：** TaskManager 重新注册，job 从最近可用 checkpoint 恢复，再次 RUNNING；随后出现新的 COMPLETED checkpoint，积压逐渐被消费。

**恢复验收必须同时检查：**

1. UI/日志明确显示 restart 与 restore 轨迹；
2. source 从恢复状态继续，而不是无理由重读整个 topic；
3. producer 在故障期间写入的记录最终被处理；
4. 已关闭窗口的**正式提交**文件没有因这次恢复产生业务重复；
5. `.inprogress`、pending 文件不当成 committed 结果；
6. 恢复后又有成功 checkpoint。

可用以下命令辅助取证，读到信息后用 `Ctrl-C` 退出日志：

```bash
make logs-flink
find output/flink/recovery-lab/metrics -type f -print
```

> **【难点】** 本实验使用 checkpoint-aware FileSink，能验证其提交边界。它不能推出“任意数据库或 HTTP sink 都 exactly-once”；外部系统必须另有事务或幂等协议。

## 6. 实验三：stop-with-savepoint 安全暂停

### 步骤 7：列出真实 Job ID

```bash
docker compose --env-file versions.env --file compose.yaml exec -T flink-client \
  flink list --jobmanager flink-jobmanager:8081
```

确认要停止的是 `pipeline-lab-flink`，复制它的 32 位 Job ID。

### 步骤 8：停止并创建 savepoint

仍在**同一个终端 C**设置变量；必须替换占位内容：

```bash
FLINK_JOB_ID='替换为真实32位JobID'
docker compose --env-file versions.env --file compose.yaml exec -T flink-client \
  flink stop --jobmanager flink-jobmanager:8081 \
  --savepointPath file:///workspace/checkpoints/flink/savepoints \
  "$FLINK_JOB_ID"
```

**目的：** 创建一致 savepoint，并让旧 job 停止，避免新旧两个 job 同时写同一 sink。

**预期：** CLI 输出成功的完整 savepoint URI，旧 job 状态变为 FINISHED。复制这条 URI，不能凭感觉拼路径。

在宿主机检查：

```bash
find checkpoints/flink/savepoints -maxdepth 3 -type f -print | head
```

**为什么不加 `--drain`：** drain 会发出最大 watermark 并触发尚未完成的 event-time timer/窗口，更适合终结输入。本实验是“暂停后继续”，默认不 drain，避免人为关闭尾部窗口。

**错误做法：** 原 job 仍 RUNNING 时，只拍一个 savepoint，再启动副本写相同 output。两份作业可能双写。

## 7. 实验四：扩容并从 Savepoint 改并行度恢复

### 步骤 9：增加 TaskManager

```bash
make flink-scale WORKERS=2
```

**目的：** 把 TaskManager 容器从 1 扩到 2。compose 中每个 TaskManager 有 2 slots，所以总计 4 slots。

**预期：** UI 显示 2 个 TaskManagers、4 个总 slots。此时还没有新 job；加 worker 本身不会修改已经停止/运行的算子并行度。

### 步骤 10：用真实 URI 恢复，并把并行度改为 4

把变量设置为步骤 8 CLI 返回的**完整 URI**：

```bash
FLINK_SAVEPOINT='file:/workspace/checkpoints/flink/savepoints/替换为实际savepoint目录'
docker compose --env-file versions.env --file compose.yaml exec -T flink-client \
  flink run --jobmanager flink-jobmanager:8081 \
  --detached --parallelism 4 \
  --fromSavepoint "$FLINK_SAVEPOINT" \
  --class com.example.pipeline.FlinkPipelineJob \
  /workspace/labs/flink/target/flink-pipeline-lab-1.0.0.jar \
  --source kafka --brokers kafka:9092 --topic flink-recovery-lab \
  --group-id flink-recovery-lab \
  --output /workspace/output/flink/recovery-lab \
  --checkpoint /workspace/checkpoints/flink/recovery-lab \
  --parallelism 4 --allowed-lateness-seconds 0
```

**目的：** 新 job 使用 4 个并行实例，并从旧 job 的 source、keyed/window 和 FileSink 状态继续。

**预期：** CLI 立即返回一个**新 Job ID**；UI 中 job RUNNING，相关算子 parallelism 为 4，状态恢复成功，后续 checkpoint 完成。

**如何分析：**

- Kafka source 从 savepoint 里的 offsets 继续，不由代码的 `earliest` 再读全量；
- keyed state 按 key-group 重新分配给 4 个 subtasks；
- sink 状态随之恢复；
- 同一 `group-id` 不是本次状态恢复的唯一依据，savepoint 中的 source state 才是关键；
- 如果提示资源不足，先确认 UI 有 4 个 slots；
- 若 restore 报未映射状态，先核对 JAR、UID、state 类型和 savepoint URI，不要直接使用 `--allowNonRestoredState`。

再发送一批“旧 ID 回放 + 少量全新尾部 ID”，同时验证去重状态和恢复后继续处理：

```bash
make kafka-produce TOPIC=flink-recovery-lab KAFKA_PARTITIONS=4 \
  EVENTS=10050 SEED=8 KAFKA_RATE=0 LATE_RATE=0
```

生成器即使换 seed，`event_id` 仍从 `evt-00000000` 开始。前 10,000 个 ID 应被恢复的 24 小时去重状态抑制，末尾 `evt-00010000` 至 `evt-00010049` 是全新 ID，应继续进入下游（非法样本除外）。因此 source records in 会增加很多，而 dedup records out 只增加少量；这恰好是 state 已恢复的证据，不要把较小输出误判为 source 没恢复。

## 8. 为什么稳定 UID 是升级契约

回到 `FlinkPipelineJob.java`，找到：

- `canonical-json-source-v1`；
- `parse-and-validate-v1`；
- `event-id-deduplicate-v1`；
- `five-minute-region-category-metrics-v1`；
- 三类 sink 的 UID。

Flink 使用稳定 UID 把 savepoint 中的 operator state 映射到新 job graph。改类名不一定等于改状态身份；随意改变 stateful UID 却可能让旧状态无法恢复。

> **【难点】** `--allowNonRestoredState` 的含义不是“自动兼容”。它允许丢弃无法映射的旧状态。若被丢掉的是 source offset、去重或窗口状态，就可能全量重读、重复或漏掉业务结果。使用前必须有业务影响评估和补数/回滚方案。

选做挑战：在单独 Git 分支中修改一个 stateful UID，打包后从旧 savepoint 恢复，记录失败证据；完成后恢复原代码。不要在没有备份的生产 savepoint 上试验。

## 9. 源码阅读顺序

1. `FlinkPipelineJob.configureCheckpoints()`：continuous 与 bounded 分支；
2. 主类开头的 checkpoint storage 配置：相对/绝对路径怎样变成 URI；
3. source、dedup、window、sink 的 `.uid(...)`；
4. `DeduplicateFunction.open()`：state descriptor、TTL、`ValueState`；
5. `sinkJson()`：FileSink 和 checkpoint rolling policy；
6. `compose.yaml` 的 TaskManager slots 与共享 `/workspace`；
7. `cluster-up.sh`：为何 `flink-scale` 只改变 worker 数。

读完画出恢复边界：

```text
Kafka offsets + keyed/window state + FileSink pending state
                    │
            completed checkpoint/savepoint
                    │
    新/重启的 tasks 重新分配 key-groups 并继续提交
```

## 10. 生产常见问题与排障

| 现象 | 关键证据 | 常见原因/处理 |
|---|---|---|
| TaskManager 回来但 job 不恢复 | restart 日志、可用 slots、checkpoint 路径 | 资源不足、checkpoint 不可读、restart strategy；先修根因 |
| checkpoint 越来越大/慢 | state size、duration、alignment、存储吞吐 | TTL/窗口/精确 UV 状态大或 sink 反压；先定位状态和 I/O |
| savepoint URI 本机存在但容器读不到 | URI、volume mount、权限 | 必须是所有 JobManager/TaskManager 可访问的持久路径 |
| 改并行度恢复失败 | UID、max parallelism、keyed state、JAR版本 | 并行度/最大并行度或状态 schema 不兼容；隔离验证迁移 |
| 恢复后重复写 | sink commit/事务日志、双 job | 旧 job 未停、sink 不幂等或提交协议不支持恢复 |
| 恢复后从头消费 | source UID/state 是否映射、是否真从 savepoint 启动 | source state 丢失，不能只看 Kafka group-id |
| `allowNonRestoredState` 后数据异常 | 被丢弃的 operator state | 回滚到旧 JAR/savepoint，按业务契约补数 |

本地实验边界：这里只有一个 JobManager 和一台物理机，checkpoint 也在本机 bind mount。它没有验证 JobManager HA、磁盘损坏、跨可用区恢复、远程持久状态存储或滚动升级控制面。

## 11. 面试高频题

### Q1：Checkpoint 与 Savepoint 有何区别？

要点：前者用于系统管理的自动故障恢复，后者由操作者触发并长期治理，常用于升级/迁移/改并行度；二者都依赖可兼容的 job graph、UID 和状态 schema。

### Q2：Checkpoint barrier 在做什么？

要点：让 source 位置和各有状态算子形成一致快照；aligned checkpoint 会等输入 barrier 对齐，反压时可能变慢。不能一句“barrier 会暂停全世界”概括。

### Q3：Flink exactly-once 为什么仍可能重复调用 HTTP？

要点：Flink 管理状态可恢复，但外部副作用若不参与事务/幂等提交，HTTP 成功而 checkpoint 未完成时失败，恢复后会重试。

### Q4：增加 TaskManager 会自动把并行度 2 改成 4 吗？

要点：不会；它只增加 slots。需要 rescale/redeploy，本章用 stop-with-savepoint + 新 parallelism 完成。

### Q5：operator UID 为什么重要？

要点：它是旧状态映射到新 job graph 的稳定身份。升级需保持有状态算子 UID 和兼容 state serializer/schema；随意允许未恢复状态等于接受丢状态。

## 12. 动手题

先独立回答，再展开。

1. 为什么必须等第一个 completed checkpoint 后再停止 TaskManager？
2. 故障恢复后看到部分 task 又执行了一次，是否说明 exactly-once 失效？
3. 只看到新 job RUNNING，为什么还不能宣布扩容恢复成功？
4. stop-with-savepoint 为什么通常比“触发 savepoint 后让旧 job 继续跑”安全？
5. 生产 checkpoint 存在本机磁盘，机器永久损坏会怎样？

<details><summary>参考答案</summary>

1. 没有可用一致快照，就无法验证从 checkpoint 恢复；可能只能从更早状态或无状态重启。
2. 不一定。恢复允许重放/重新计算；应检查恢复后状态和已提交 sink 结果是否等价。任意外部副作用仍需幂等/事务。
3. 还需验证正确 savepoint、source 位置、状态、并行度 4、sink、后续 checkpoint 和新数据处理。
4. 它把一致快照与旧 job 停止结合，避免旧 job 在 savepoint 之后继续推进并和新 job 双写。
5. checkpoint 一起丢失，不能恢复；生产需要独立、高可用、所有节点可访问的持久存储和恢复演练。

</details>

## 13. 验收与清理

- [ ] 故障前记录 completed checkpoint 基线；
- [ ] 只停止 TaskManager，并观察 job 状态变化；
- [ ] TaskManager 恢复后，job 继续并完成新 checkpoint；
- [ ] 核对 source、state、sink，而不只看绿色状态；
- [ ] stop-with-savepoint 成功并保存真实 URI；
- [ ] 两个 TaskManager 共 4 slots；
- [ ] 新 Job ID 从 savepoint 以并行度 4 恢复；
- [ ] 能指出主要稳定 UID 与乱改风险；
- [ ] 实验报告包含故障时间线、Job ID、checkpoint/savepoint 和输出证据。

先列出并取消新 job：

```bash
docker compose --env-file versions.env --file compose.yaml exec -T flink-client \
  flink list --jobmanager flink-jobmanager:8081
docker compose --env-file versions.env --file compose.yaml exec -T flink-client \
  flink cancel --jobmanager flink-jobmanager:8081 真实的新_JOB_ID
make flink-down
make kafka-down
```

保留 savepoint 和截图作为实验材料；不要删除仍被 job 使用的状态。下一步：[Lab 08](../08-ray-core/README.md)。官方延伸：[Flink Checkpoints](https://nightlies.apache.org/flink/flink-docs-stable/docs/ops/state/checkpoints/)、[Flink Savepoints](https://nightlies.apache.org/flink/flink-docs-stable/docs/ops/state/savepoints/)。
