# Lab 10：跨引擎综合项目、容量估算与生产架构答辩

预计用时：2–4 小时。这是课程综合验收，建议完成 Lab 01–09、11–15 中与你学习路线相关的章节后再做。

## 0. 本实验在课程中的位置

前面每章分别学习 Spark、Flink、Ray 的 API、正确性、状态、性能与恢复。本章不再引入大量新算子，而是把能力串成完整工程闭环：

```text
同一输入/同一契约
  → 独立 oracle
  → Spark / Flink / Ray 分别运行
  → 读取实际输出严格对账
  → 多 worker 机制验证
  → 容量与瓶颈估算
  → 混合生产架构设计、故障与发布答辩
```

> **【重点】** 先证明结果正确，再比较性能和讨论扩容。不同业务步骤、输入、资源或 sink 下的“谁更快”没有公平含义。
>
> **【难点】** 本地容器跑通只能证明代码和分布式机制；不能把它包装成 TB/PB 生产经验。面试时应清楚区分“本实验实测”“容量推算”和“生产设计”。

## 1. 学习目标与最终交付物

完成后应能：

1. 解释 `make capstone` 实际依次调用的每个目标；
2. 用共同 oracle 严格验收三条有界链路；
3. 对失败结果按环境→source→质量→状态→sink→verifier 分层排查；
4. 用多个 worker 验证 task/subtask 分布，又不误称本机容器为真实横向扩展；
5. 基于输入规模、SLA、实测单 worker 吞吐与安全系数估算集群起点；
6. 找出 source、shuffle、热点、状态、模型、副作用和 sink 的非 CPU 瓶颈；
7. 设计 Flink 实时 + Spark 重算 + Ray 批推理的混合架构；
8. 在面试中给出契约、恢复、发布、监控、回滚和成本证据。

建议最终提交一个实验报告目录（无需新增到仓库也可以），至少包含：

- 三个 verifier 的 PASSED 输出；
- Spark/Flink/Ray UI 截图；
- 多 worker 资源与任务分布截图；
- benchmark 表和测试条件；
- `tools/sizing.py` 计算与手算说明；
- 一张生产架构图；
- 一份故障恢复/回滚清单；
- 10 分钟口头答辩提纲。

## 2. 前置检查

### 2.1 环境和资源

在仓库根目录执行：

```bash
test -f Makefile && echo "repository root: OK"
make doctor
make versions
make status
```

建议 Docker 至少 4 CPU、8 GiB 内存、12 GiB 可用磁盘。综合目标会**依次**运行引擎并在每个引擎验证后停止它，不会故意同时启动三套计算集群。

如果镜像尚未构建，首次运行还需要访问 Docker Hub、依赖源和 Maven Central。下载错误发生在计算之前，应先修网络/代理；参见 [故障排查手册](../../docs/TROUBLESHOOTING.md)。

### 2.2 先读哪些文件

不要从所有实现细节开始。按以下顺序：

1. [Makefile](../../Makefile) 的 `capstone`、`verify-*` 和引擎目标；
2. [generate_events.py](../../tools/generate_events.py)：输入和缺陷注入；
3. [reference_pipeline.py](../../tools/reference_pipeline.py)：独立 oracle；
4. 三个引擎入口：Spark [batch_pipeline.py](../spark/batch_pipeline.py)、Flink [FlinkPipelineJob.java](../flink/src/main/java/com/example/pipeline/FlinkPipelineJob.java)、Ray [data_pipeline.py](../ray/data_pipeline.py)；
5. [verify_outputs.py](../../tools/verify_outputs.py)：实际文件如何规范化对账；
6. [sizing.py](../../tools/sizing.py)：容量公式与单位；
7. [行业技术栈](../../docs/INDUSTRY_STACK.md) 和 [生产问题手册](../../docs/PRODUCTION_PLAYBOOK.md)。

## 3. 第一部分：三引擎严格验收

### 步骤 1：运行综合目标

```bash
make capstone EVENTS=2000 SEED=7
```

**执行目的：** 让三条有界 Pipeline 使用同一数据契约，并各自与独立参考结果对账。

`capstone` 在 Makefile 中依次执行：

| 顺序 | 实际子目标 | 作用 | 成功证据 |
|---:|---|---|---|
| 1 | `generate-exact` | 固定 seed 生成 JSONL，关闭 late 注入 | 生成 manifest 与分片 |
| 2 | `reference` | 标准库实现产生 oracle | reference manifest |
| 3 | `spark-batch` | 跑 Spark bronze/silver/gold | batch 输出目录 |
| 4 | `verify-spark` | 读取 Spark Parquet 对账 | `status: PASSED` |
| 5 | `spark-down` | 释放 Spark 容器资源 | Spark 集群停止 |
| 6 | `flink-run` | 跑 Flink bounded DataStream | timestamp 独立目录 |
| 7 | `verify-flink` | 读取 Flink JSON parts 对账 | `status: PASSED` |
| 8 | `flink-down` | 释放 Flink 容器资源 | Flink 集群停止 |
| 9 | `ray-data` | 跑 Ray Data ETL/评分/聚合 | timestamp run 目录与 `_SUCCESS` |
| 10 | `verify-ray` | 读取 Ray 文件和 manifest 对账 | `status: PASSED` |
| 11 | `ray-down` | 释放 Ray 容器资源 | Ray 集群停止 |

**预期：** 三次 verifier 都打印 PASSED，整个 Make 目标返回成功。任一步失败，Make 会停止后续步骤并保留现场。

**本地确定性 smoke 基线：** 当前生成器参数 `EVENTS=2000 SEED=7 DUPLICATE_RATE=0.03 INVALID_RATE=0.02 LATE_RATE=0` 的标准库结果为：2,063 物理行、40 非法行、2,023 去重前有效行、1,961 去重后事件、435 个高风险事件。这些数字是排查线索，不替代你机器上的容器 E2E 证据。

### 步骤 2：理解“严格比较”到底比较什么

verifier 读取真实输出后规范化：

- 五分钟 UTC 窗口 start/end；
- region/category；
- event count；
- 精确 unique users；
- 整数 `gross_revenue_cents`；
- 每条引擎路径支持的非法、去重后、风险计数；
- Ray 额外检查 `_SUCCESS`、manifest 与实际文件一致、scored 中无重复 ID。

它没有只比较“目录存在”或“job 显示 FINISHED”。因此 PASSED 同时验证业务规则和关键发布边界。

> **【重点】** 只对 Spark batch、Flink bounded、Ray Data 有界 run 做同一 oracle 的严格断言。Spark/Flink continuous 的尾部窗口受 watermark 和停止时机影响，不能直接混入这次比较。

### 步骤 3：失败时按层次诊断

不要立刻重跑覆盖证据。先执行：

```bash
make status
```

根据失败引擎选择：

```bash
make logs-spark
make logs-flink
make logs-ray
```

读到错误后按 `Ctrl-C` 退出日志。按顺序问：

1. 镜像/依赖是否构建成功？
2. source 是否读取预期目录和记录数？
3. reference 是否对应本次输入？
4. 质量隔离和去重前后计数是否合理？
5. shuffle/window/state 是否产生预期结果？
6. sink 是否完成提交，而非只留下临时文件？
7. verifier 参数是否指向本次真实输出？

可单独修复/重跑失败阶段。例如 Flink 输出路径必须与验证完全一致：

```bash
make flink-run FLINK_OUTPUT=/workspace/output/flink/capstone-retry-01
make verify-flink FLINK_OUTPUT=/workspace/output/flink/capstone-retry-01
make flink-down
```

Flink FileSink 不替你清空旧输出，重试使用新目录；Ray 也要求新 run-id；Spark batch 默认 overwrite 自己的 batch 输出。

## 4. 第二部分：多个 Worker 的机制验证

每次只运行一个引擎，并给 Flink/Ray 使用全新输出身份：

### 步骤 4：Spark 两个 worker

```bash
make spark-batch WORKERS=2
make verify-spark
make spark-down
```

**观察：** <http://localhost:18080> 的 workers 和 cores；作业运行时 <http://localhost:14040> 的 stages/tasks/shuffle；必要时 `make spark-worker-ui WORKER_INDEX=1` 查看动态 worker UI 端口。

**分析：** `WORKERS=2` 增加 executor 资源；真实并发还受输入分区、shuffle partitions、stage 和 task 数限制。

### 步骤 5：Flink 两个 TaskManager、并行度 4

```bash
make flink-run WORKERS=2 FLINK_PARALLELISM=4 \
  FLINK_OUTPUT=/workspace/output/flink/two-workers-01
make verify-flink FLINK_OUTPUT=/workspace/output/flink/two-workers-01
make flink-down
```

**观察：** <http://localhost:18082> 显示 2 个 TaskManagers；每个 2 slots，总共 4；job graph subtasks 的分布。

**分析：** worker 数与算子并行度要一起考虑。只加 TaskManager 不会自动改已有 job 的 parallelism。

### 步骤 6：Ray 两个 worker

```bash
make ray-data WORKERS=2 RAY_RUN_ID=two-workers-01
make verify-ray RAY_RUN_ID=two-workers-01
make ray-down
```

**观察：** <http://localhost:18265> 的 head/workers、tasks、actors、CPU 和 object store。

**分析：** actor 数默认仍是 2；加 worker 只提供资源，不保证 actor/task 足够多来使用全部 CPU。

> **【难点】** 多个容器仍共享同一台 Mac 的物理 CPU、内存、磁盘和网络。这里验证的是“控制面和 task/subtask 可以分布”，不是“worker 翻倍吞吐线性翻倍”。

## 5. 第三部分：设计可信的性能实验

### 步骤 7：先写实验控制变量

对每个实验固定并记录：代码 commit、镜像版本、输入 hash/规模/格式、压缩、分区、worker/CPU/内存、并行度、batch size、shuffle、warm-up、sink 和正确性结果。

建议每个组合至少 3 次，报告中位数和波动，不只选最快一次：

| 数据/资源 | 正确性 | 总时长 | 稳态吞吐 | p95/p99 | 峰值内存/spill | shuffle/网络 | 恢复时长 |
|---|---|---|---|---|---|---|---|
| Spark 1 worker | | | | 批 SLA/不适用 | | | |
| Spark 2 workers | | | | | | | |
| Flink bounded 1/2 workers | | | | 批 SLA | | | |
| Flink continuous | 流语义断言 | 持续 | | | | | |
| Ray Data 1/2 workers | | | | 批 SLA | | | |

### 步骤 8：逐级放大，不在笔记本伪造 TB

可从 2,000 → 100,000 → 1,000,000 条逐级测试，但每级先确认本机内存和磁盘：

```bash
make generate-exact EVENTS=100000 SEED=7
make reference
```

每次输入改变后必须重建 reference，并用新 Flink 路径/Ray run-id。生成器、reference 和 Lab 08 Ray Core 都有 driver/内存边界，不要直接生成 TB 数据压垮电脑。

生产 benchmark 应使用多主机、共享存储、代表性压缩/倾斜/Join/模型/sink，以及故障注入。不要把三条业务步骤不同的 Pipeline 做成无条件“速度排行榜”。

## 6. 第四部分：容量估算实验

### 步骤 9：运行给定容量题

题目：每天处理 10 TB（十进制），60 分钟内完成；代表性端到端实测每 worker 80 MiB/s；安全系数 1.5；每 worker 4 cores；起始分区 256 MiB。

```bash
python3 tools/sizing.py \
  --input-tb 10 --target-minutes 60 \
  --worker-throughput-mibps 80 --safety-factor 1.5 \
  --cores-per-worker 4 --partition-mib 256
```

**预期：**

```text
estimated_workers=50
estimated_cores=200
starting_partitions=37253
```

### 步骤 10：理解公式而不是背答案

```text
input_MiB = 10 × 10^12 / 1024^2
workers = ceil(input_MiB / (80 MiB/s × 3600 s) × 1.5)
partitions = ceil(input_MiB / 256 MiB)
cores = workers × 4
```

这是**集群起点**，不是最终规格。还要校准：压缩率、shuffle 放大、热点 key、Join 构建侧、对象/状态内存、source/sink 吞吐、故障冗余、启动时间和成本。

> **【重点】** 10 TB 是十进制字节，MiB 是二进制单位。TB/TiB、MB/s/MiB/s 混用会造成系统性估算偏差。

追问：SLA 改成 10 分钟，但 source 总带宽只有 2 GiB/s，多加 worker 是否解决？不能。source 的物理吞吐已经形成下限，需要提升 source、减少全量读取、使用增量/分区裁剪或调整 SLA。

## 7. 第五部分：混合生产架构设计

### 步骤 11：分析需求

- 事件持续到达，实时指标 SLA 5 秒；
- 每天重算历史事实，修正迟到/错误；
- 每晚对历史订单做 Python 模型评分；
- 支持 schema 升级、重放、审计和回滚。

一种合理起点：

```text
Kafka → Flink 实时校验/去重/窗口 → 支持 upsert/事务的 serving sink
   └──→ 不可变原始事实 + 事务湖仓表
                         ↓
                 Spark backfill/reconciliation
                         ↓
                  Ray Data 批推理
                         ↓
             版本化结果表 / 模型与特征产物

跨作业：Airflow / Flyte / Dagster / 自研控制面
资源层：Kubernetes / YARN；存储层：对象存储 + 表格式
```

这是设计题，不是仓库已经部署的完整湖仓/调度平台。当前可运行部分是三引擎对同一输入的有界对照。

### 步骤 12：逐项写清生产契约

没有回答以下问题，架构图就只是组件堆砌：

1. 三条链路统一哪个 event ID、schema version、UTC/时区、金额单位和窗口边界？
2. correction/delete 如何表达？first-seen 去重与 CDC latest version 如何区分？
3. 实时结果与 Spark backfill 冲突时谁覆盖？按 event version、run version 还是业务时间？
4. 新结果如何原子发布，读者怎样避免读半成品？
5. Flink checkpoint 与 sink transaction 如何协调？HTTP 等副作用如何幂等？
6. Kafka lag、watermark lag、late/quarantine、checkpoint、吞吐、数据新鲜度、成本监控什么？
7. 小文件、热点 key、高基数精确 UV、Ray 模型副本内存如何治理？
8. schema/state/model 升级如何灰度？savepoint 兼容、回放、对账和回滚怎样做？
9. 数据保留、权限、PII、审计和灾备由谁负责？

### 步骤 13：给出故障场景答辩

至少为下面四个场景各写“检测信号 → 止损 → 恢复 → 结果对账 → 防复发”：

- Flink sink 反压导致 checkpoint 超时；
- Spark Join 热点把少量 task 拖成 straggler；
- Ray actor pool 过大造成 object store/worker OOM；
- backfill 与实时 job 同时发布同一业务分区。

参考 [生产问题手册](../../docs/PRODUCTION_PLAYBOOK.md)，但必须用自己的话和本次实验参数回答。

## 8. 生产常见问题与排障

| 问题 | 关键证据 | 常见错误 | 正确方向 |
|---|---|---|---|
| 三引擎计数不一致 | 输入 hash、各阶段计数、verifier diff | 先调性能参数 | 对齐契约、校验、去重和窗口 |
| 加 worker 无收益 | task 数、CPU、I/O、shuffle、actor数 | 认定框架慢 | 找真正瓶颈和并行上限 |
| 结果目录存在但不可用 | commit log、`_SUCCESS`、临时文件 | 目录存在即成功 | 明确发布协议并读实际文件 |
| 重跑产生重复 | run-id、sink 模式、checkpoint/事务 | 所有引擎都当 overwrite | 按引擎设计幂等身份与 commit |
| 恢复后结果不一致 | source offset、state、sink commit | 只看 job 变绿 | 做业务键/窗口/总量对账 |
| 容量估算严重偏小 | 单 worker 吞吐测试条件 | 使用磁盘标称带宽 | 端到端代表数据实测 + 安全系数 |
| 成本失控 | 资源利用率、spill、模型副本、空闲集群 | 只追求低延迟 | SLA 分层、自动伸缩、限额与单位成本 |

## 9. 面试高频题与答题框架

### Q1：TB/PB 是否必须用 Spark？

要点：不由容量单独决定。离线 SQL/批重算常选 Spark；持续低延迟、event-time 大状态选 Flink；Python/AI/训练/批推理常选 Ray。生产通常多引擎，关键是 SLA、输入模式、状态、生态和团队能力。

### Q2：怎样公平比较三个引擎？

要点：对齐输入、业务步骤、格式/压缩、资源、并行度、warm-up、sink 和正确性；多次测量吞吐/延迟/内存/shuffle/恢复/成本，而不只看一次总时长。

### Q3：为什么 verifier 必须独立？

要点：若作业和验证复用同一错误逻辑，二者会一起错；独立 oracle 和真实文件读取可发现数量、类型、提交和重复问题。

### Q4：实时与离线结果冲突如何处理？

要点：预先定义统一主键/version/事件语义和发布优先级；使用版本化表、事务/upsert、对账与可回滚发布，不能依赖“后写覆盖”口头约定。

### Q5：容量估算为什么需要 benchmark？

要点：CPU 核数无法推导真实吞吐；序列化、压缩、shuffle、状态、倾斜、模型和 sink 都影响端到端速度。公式只是基于代表实测的起点。

## 10. 动手题

先独立完成，再展开参考。

1. `make capstone` 在 Flink 阶段失败，为什么不应立刻再跑整个目标？
2. Spark worker 从 1 变 2，总时长不变，列出至少四种可能原因。
3. 10 TB/60 分钟估算的 50 workers 为什么不能直接当采购单？
4. Flink 实时结果与 Spark 重算结果同时写同一分区，怎样避免互相覆盖？
5. Ray 评分已经完成但 manifest 未发布，消费者应怎样判断？
6. 请用 90 秒回答“为什么项目同时需要 Spark、Flink、Ray”。

<details><summary>参考答案要点</summary>

1. Make 已保留失败现场；先抓最早日志、Job ID、输出/checkpoint、输入/reference，定位后单独重跑失败引擎并用新路径验证。
2. 输入分区/task 不足；瓶颈在磁盘/source/sink；shuffle/热点 straggler；同机 CPU 已满；启动开销占比高；并行度/资源未真正应用。
3. 吞吐来自特定样本，尚未包含压缩、shuffle、倾斜、下游、故障冗余和成本；需多轮代表性 benchmark 校准。
4. 统一业务键和 version，使用事务表/upsert/分区级 compare-and-swap 或版本化快照；只有成功验证的 run 原子切换，并保留回滚版本。
5. 不消费。读者只接受最终目录且要求 `_SUCCESS`/事务元数据；staging 是未提交诊断现场。
6. Spark 负责高吞吐离线重算/SQL，Flink 负责持续事件时间和有状态低延迟，Ray 负责 Python/模型批推理；通过统一事件契约、事务存储和编排交接，避免一个框架硬扛所有工作负载。

</details>

## 11. 毕业验收清单

- [ ] 三个有界 verifier 都 PASSED；
- [ ] 保存每个引擎真实 UI/日志/输出证据；
- [ ] 多 worker 实验能证明任务分布，又没有声称本机线性扩展；
- [ ] benchmark 至少两档数据、两个资源组合、每组多次且正确性一致；
- [ ] 能手算并运行 10 TB 容量题，解释单位与安全系数；
- [ ] 能指出 source/sink/倾斜/状态/模型等非 CPU 瓶颈；
- [ ] 混合架构写清契约、发布、监控、恢复和回滚；
- [ ] 四个故障场景有证据和对账步骤；
- [ ] 能诚实说明本地实验与生产经验边界；
- [ ] 完成一份可复现实验报告和 10 分钟答辩。

## 12. 清理与保留成果

```bash
make down
```

该命令停止项目服务并移除孤立容器，但保留 Kafka named volume、生成数据、`output/`、`checkpoints/` 和依赖缓存。保留通过验证的 manifest、benchmark 表、恢复截图和架构设计作为作品集；如需清理大文件，先确认路径和是否仍被作业/报告引用，不要对仓库根目录执行递归删除。
