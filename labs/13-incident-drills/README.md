# Lab 13：基于证据排障，而不是背参数

> 预计用时：120–180 分钟。A–D 是可手算的合成事故；E 复用 Lab 07 的容器恢复实验。不要在个人 Mac 上故意制造真实 OOM。

## 1. 本实验在课程中的位置

Lab 04、07、09、11、12 分别介绍了 Spark 性能、Flink 恢复、Ray 内存、Join 正确性和重试语义。本实验把知识组织成生产排障过程：

```text
业务影响 → 事实证据 → 可证伪假设 → 低风险止损 → 根因修复 → 数据回归
```

这里不会让你背“把某参数调大”。面试和生产更看重：你如何从现象缩小范围，如何排除一个看似合理但错误的方案，以及恢复后如何证明数据没错。

> **【重点】** 进程 `RUNNING`、Pod `Ready`、作业无异常，都不是业务正确性的充分证据。
>
> **【难点】** 反压、lag、task 长尾和 OOM 都可能是下游/上游问题传播后的表象。要结合时间线、分位数、分区/key 分布和资源指标定位因果方向。

## 2. 前置知识与资源

建议先完成：

- [Lab 04：Spark 性能](../04-spark-performance/README.md)；
- [Lab 07：Flink 恢复](../07-flink-recovery/README.md)；
- [Lab 09：Ray Data](../09-ray-data/README.md)；
- [Lab 11：Join 正确性](../11-spark-join/README.md)；
- [Lab 12：生产正确性](../12-production-correctness/README.md)。

写答案统一使用 [实验报告模板](../../docs/LAB_REPORT_TEMPLATE.md)。补充场景见 [生产问题手册](../../docs/PRODUCTION_PLAYBOOK.md)，最终口试见 [面试验收](../../docs/ASSESSMENT.md)。

## 3. 学习目标

完成后你应能：

1. 把一个模糊现象改写成至少两个可验证的假设；
2. 指出证明/否定每个假设所需的最少证据；
3. 正确计算 backlog 增长速度和理论最短追平时间；
4. 区分 Spark 倾斜与 Join 放大、Flink 反压与 checkpoint I/O、Ray heap 与 object store；
5. 为每次行动写明风险、回滚点和业务验收；
6. 在事故面试中用“现象—证据—动作—验证”的顺序回答。

## 4. 标准答题框架

每道题先不要展开参考答案，按以下顺序写：

1. **业务影响**：延迟、丢数、重复、金额错误还是 SLA 风险？范围多大？
2. **已知事实**：只抄题目给出的指标，不把猜测写成事实；
3. **假设 H1/H2**：每个假设必须能被某条新证据证伪；
4. **最少补查**：下一条最有信息量的日志/指标/样本是什么？
5. **临时止损**：动作影响什么，风险是什么，如何回滚？
6. **根因修复**：代码、数据、容量或配置的长期修改；
7. **恢复验收**：系统指标和业务数据各至少一条；
8. **防复发**：测试、告警、容量模型、runbook 或变更门禁。

常见不合格答案：

- “先加机器看看”——没有说明瓶颈能否并行；
- “把 timeout 调大”——没有证明根因只是短暂波动；
- “Pod 已恢复，所以关闭事故”——没有数据验收；
- “开启 exactly-once”——没有 source/state/sink 条件；
- “把 unknown 丢掉”——性能变好但业务数据丢失。

## 5. 实验顺序

### 第 0 步：建立报告和旧实验基线

```bash
cd /path/to/pipline  # 替换成你电脑上的实际仓库路径
sed -n '1,240p' docs/LAB_REPORT_TEMPLATE.md
make production-test
```

目的：先读报告字段，并确认 Lab 12 的正确性测试仍通过。A–D 不依赖 Docker；E 需要 Lab 07 环境。

预期：模板可读，`production-test` 以 `OK` 结束。

分析：若 Lab 12 基线失败，先修复，不要带着未知正确性问题进入事故演练。

### 第 1 步：独立完成 A–D

每题限时 15–20 分钟，只写自己的分析，不看 `<details>`。每题至少排除一个错误方案，并写一项业务结果验收。

### 第 2 步：展开参考诊断并做差异复盘

不要只把参考答案复制进报告。用三列记录：

| 你的判断 | 参考答案新增的证据/边界 | 下次答题要改什么 |
|---|---|---|
| 示例：直接增加 reader | Kafka partition 和热 key 限制 | 先定位 source/compute/sink，再谈并行度 |

### 第 3 步：完成 E 的真实恢复

严格复用 [Lab 07](../07-flink-recovery/README.md) 已定义的步骤和清理命令，不在这里发明新的生产 kill 命令。没有 Docker/镜像时，把 E 标记为“未完成：环境阻塞”，不要用纸面答案冒充实测。

### 第 4 步：做 10 分钟口头复盘

不看文档，依次说出 A–E 的“现象、首要证据、首个低风险动作、业务验收”。录音或让同伴追问“你怎么证明”。

## 6. 事故 A：Spark 最后一个 task 跑了 12 分钟

### 现场数据

同一个 Join stage 共 200 个 task：p50=8s，p95=11s，max=720s。绝大多数 task 的 shuffle read=80 MiB；一个 task=18 GiB、spill=35 GiB。该分区 key=`unknown` 占 92%。executor 没有整体掉线；输入事实表订单数不变。

### 你要回答

1. 第一优先查 GC、shuffle 分区数、Join 基数还是 key 分布？为什么？
2. 至少写两个假设和能证伪它们的证据；
3. 是否可以立刻广播维表？
4. 临时止损会不会改变业务结果？如何回归？

执行目的：区分 task 长尾的分布问题与 Join 结果放大的业务问题。

预期分析：必须用 `max ≫ p95`、单分区 18 GiB、`unknown=92%` 建立倾斜证据；同时仍检查维表唯一性，不能只调性能。

<details><summary>参考诊断</summary>

热 key 倾斜是优先假设，有 task 长尾和分区量证据；但还要查维表 key 是否唯一，避免把 Join 放大只当性能问题。先定位 `unknown` 来源/未匹配值，再评估过滤、旁路处理、预聚合、适用的 AQE skew join 或有正确性证明的 salting。

是否广播取决于维表解码后内存、executor 余量、超时和真实计划，不能从“大表任务慢”直接推出。验收除了 p95/max、spill 下降，还必须比较原始业务真值。直接丢弃 unknown 可能让任务变快，却丢掉收入。

对应动手：[Lab 04](../04-spark-performance/README.md)、[Lab 11](../11-spark-join/README.md)。

</details>

## 7. 事故 B：Flink checkpoint 超时，应该开 unaligned 吗？

### 现场数据

以下是同一观察窗口内的教学近似值，不要求阶段时长机械相加：

| 证据 | 现场 B1 | 现场 B2 |
|---|---:|---:|
| checkpoint 总时长 | 95s | 95s |
| start delay / alignment | 35s / 45s | 1s / 2s |
| async state 写入耗时 | 8s | 88s |
| state 存储请求错误 | 无 | 429 限流 |
| 上游 backpressured 时间占比 | 80% | 5% |
| sink p99 写入延迟 | 20ms → 900ms | 稳定 20ms |

### 你要回答

1. B1、B2 是否应使用同一种修复？
2. B1 的上游反压能否证明上游是瓶颈？
3. unaligned checkpoint 各自可能改善什么，又可能增加什么？
4. timeout 调大后 checkpoint 成功，是否证明根因已消失？

执行目的：学会拆分 checkpoint 的排队/对齐、同步/异步状态写入和下游反压。

预期分析：B1 优先沿数据链查 sink；B2 优先查 checkpoint 存储 429、状态体积和 I/O。不能因为总时长相同就给同一药方。

<details><summary>参考诊断</summary>

B1 优先看下游 sink 容量、连接池、批量写与限流；上游反压是下游阻塞传播的结果，不能直接给上游加 CPU。unaligned 可作为经测量的 checkpoint 对齐延迟缓解，但不会增加 sink 吞吐。

B2 优先查 checkpoint 存储限流、并发请求、带宽、状态体积和近期变更。unaligned 还要保存 in-flight buffers，可能增加 I/O，不是解决存储限流的通用药方。延长 timeout 只可能缓解短暂波动。

验收：连续多个 checkpoint 成功、存储错误下降、lag 导数变负、sink p99 回落，并检查重试是否放大下游流量。机制参考 [Flink checkpoint 与反压](https://nightlies.apache.org/flink/flink-docs-release-2.2/docs/ops/state/checkpointing_under_backpressure/)。

</details>

> **【难点】** Backpressure 是传播信号，不自带根因方向。需要从 sink 往上追每个 operator 的 busy/backpressured/idle 与外部依赖延迟。

## 8. 事故 C：加了消费者，lag 还是降不下来

### 现场数据与计算题

输入稳定 80,000 条/s，原处理能力 60,000 条/s，扩容后理论总能力 120,000 条/s；积压 24,000,000 条。忽略启动时间和速率波动。Kafka topic 有 8 个 partition，按用户 ID 分区，其中一个大客户占 50% 流量。

先在纸上填写：

```text
旧状态每秒新增 backlog = ______
旧状态每分钟新增 backlog = ______
扩容后净追赶速度 = ______
理论最短追平时间 = backlog / 净追赶速度 = ______
```

再回答为什么扩到 64 个 reader 仍可能无效，以及 source 并行度和下游 keyed operator 并行度是否是同一回事。

<details><summary>参考计算与诊断</summary>

- 原来每秒新增：`80000 - 60000 = 20000` 条；
- 每分钟新增：`20000 × 60 = 1200000` 条；
- 扩容后净追赶：`120000 - 80000 = 40000` 条/s；
- 最短追平：`24000000 / 40000 = 600s = 10 分钟`。

不能用 `24000000 / 120000 = 200s`，因为系统追 backlog 的同时还要处理每秒新来的 80,000 条。

Kafka source 有效 reader 受 partition 数和流量分布限制；下游 keyed operator 也可能受同一个热 key 限制。source 分区与下游 shuffle 后并行度不是一个概念。若处理能力≤输入速率，就没有有限追平时间。还应确认保留期大于停机+追赶+安全余量；扩 partition 也不会自动把历史数据均匀重排。参考 [Kafka 设计文档](https://kafka.apache.org/42/design/design/)。

</details>

## 9. 事故 D：Ray actor 越多，任务越慢

### 现场数据与估算

主机可用 16 GiB；每个 actor 模型私有内存约 2 GiB，同时处理的解码批次约 0.7 GiB；系统、运行时和其他对象实测约 4 GiB。actor 数从 2 增至 8 后反复 OOM kill，磁盘 spill 上升，吞吐下降。

先计算：

```text
2 actor 的简化下限 = 2 × (2 + 0.7) + 4 = ______ GiB
8 actor 的简化下限 = 8 × (2 + 0.7) + 4 = ______ GiB
```

再回答：调大 object store 能否解决全部问题？减小 `batch_size` 有什么收益和代价？如何限制在途任务？

<details><summary>参考答案</summary>

2 actor 约 9.4 GiB；8 actor 约 25.6 GiB，已经超过 16 GiB，且还没算峰值和复制。要区分 worker heap、object store、driver 持有引用、系统内存和显存，它们不能任意互换。

先减少 actor/批次、限制在途任务和对象引用，测吞吐—峰值内存曲线；batch 太小会增加调度和模型调用开销。调大 object store 可能反过来压缩 worker heap，不解决模型私有内存。不要关闭 OOM 保护当作修复，也不要在这台 Mac 上制造真实 OOM。对应 [Lab 09](../09-ray-data/README.md)，机制见 [Ray 内存管理](https://docs.ray.io/en/latest/ray-core/scheduling/memory-management.html)。

</details>

## 10. 事故 E：worker 恢复了，是否可以关闭事故？

复用 [Lab 07](../07-flink-recovery/README.md) 的受控容器恢复步骤，记录：

| 证据 | 故障前 | 故障中 | 恢复后 |
|---|---|---|---|
| Job ID / 状态 |  |  |  |
| 最近成功 checkpoint |  |  |  |
| lag / 吞吐 |  |  |  |
| 已提交窗口数 |  |  |  |
| 重复/丢失检查 |  |  |  |

目的：区分 Kubernetes/进程层恢复、Flink 状态恢复和业务结果恢复。

预期：worker/TaskManager 重启后作业可恢复，但只有消费连续性、重复/丢失、迟到补偿、结果新鲜度、checkpoint 再次稳定且 backlog 追平，才能关闭事故。

分析：`RUNNING` 只是调度状态。若暂时没有 Docker，把 E 标记为未完成并保存环境错误，不得拿 A–D 的纸面题替代真实恢复证据。

## 11. 生产常见问题速查

| 错误动作 | 为什么危险 | 更好的第一步 |
|---|---|---|
| 一看到 Spark 慢就增加 shuffle partitions | 若是单热 key，更多空/小分区不拆热点 | 查 task 分布、key 频次和 Join 基数 |
| 一看到 Flink 反压就扩上游 | 反压可能由 sink 传播 | 从 sink p99/限流向上定位 |
| 一看到 checkpoint 超时就调大 timeout | 可能掩盖持续 I/O 限流 | 拆 start/alignment/async 指标和存储错误 |
| 一看到 Kafka lag 就增加 reader 到 64 | 超过 partition 数可能空闲，热 key 仍不拆 | 查 partition 流量和各算子吞吐 |
| Ray OOM 就增 object store | 模型可能在 worker heap | 用内存摘要和引用/批次/actor 曲线定位 |
| 服务恢复就关闭事故 | 数据可能重复、丢失或仍在追赶 | 做业务对账、lag 追平与连续 checkpoint 验收 |

## 12. 面试高频题与参考答题要点

<details><summary>你如何排查一个 Spark stage 只有最后一个 task 很慢？</summary>

先比较 p50/p95/max、单 task 输入/shuffle read/spill/GC，再看该分区 key 分布；同时检查 Join 基数。提出热点 key、硬件/重试、分区文件等可证伪假设，依据证据选择 AQE、预聚合、拆 key 或 salting，最后用性能和业务真值双验收。

</details>

<details><summary>Flink 反压一定说明上游慢吗？</summary>

不是。反压会从慢的下游逆向传播。要沿拓扑看 busy/backpressured/idle、sink 外部延迟与限流、checkpoint alignment 和 state I/O，定位最先出现容量不足的位置。

</details>

<details><summary>如何计算流作业追平 backlog 的时间？</summary>

当处理能力 `C` 大于输入速率 `R` 时，净追赶速度是 `C-R`，时间为 `backlog/(C-R)`；若 `C≤R` 没有有限追平时间。实际还应加启动、波动、重试和限流余量。

</details>

<details><summary>事故恢复的关闭标准是什么？</summary>

控制面/进程恢复只是第一层；还要确认吞吐与延迟、backlog 追平、checkpoint/状态稳定，以及业务行数、金额、去重、窗口完整性和迟到补偿。最后记录根因、修复、回滚与防复发行动。

</details>

## 13. 验收清单

- [ ] A–D 每题写出至少两个可证伪假设；
- [ ] A 能同时讨论倾斜和 Join 基数；
- [ ] B 能区分 alignment 与 async state I/O；
- [ ] C 的答案是 10 分钟，并解释净追赶速度；
- [ ] D 算出 9.4 GiB 与 25.6 GiB，并区分 heap/object store；
- [ ] E 有真实日志，或明确标注环境阻塞而非伪造结果；
- [ ] 每题至少有一个低风险行动、回滚方式和业务验收；
- [ ] 能在 10 分钟内完成一次不看答案的口头复盘。

## 14. 清理

A–D 不创建资源，无需清理。E 使用 Lab 07 环境时，按该实验说明执行：

```bash
make flink-down
```

这只停止/删除本课程 Flink 容器，不删除源码和实验报告。不要对公司或非课程环境执行故障/删除操作。
