# Lab 15：Spark / Flink 常见算子动手题

这一章不是继续读完整 Pipeline，而是把常见算子拆成 12 道可以亲手补代码、立即获得测试反馈的题。题目文件只包含函数签名、要求和 TODO；参考实现与解释单独放置，避免一开始就看到答案。

建议分两次完成：完成 Lab 02 后做 Spark 六题；完成 Lab 05 后做 Flink 六题。总计约 3–5 小时。

## 本实验在课程中的位置

这是 Lab 01–14 的“编码肌肉训练”和面试收口：

- Lab 02 学完整 Spark batch pipeline 后，在这里把 Window、聚合、Top-N、Join 拆开手写；
- Lab 05/06 学 Flink DataStream 后，在这里手写 flatMap、filter、keyBy、state、window、union；
- Lab 11 的 Join 放大、Lab 12 的去重契约会在小题中再次出现；
- Lab 15 通过不等于完整 Pipeline 已掌握，仍要能解释输入契约、恢复和生产边界。

## 前置知识与环境

开始 Spark A 组前应完成 [Lab 02](../02-spark-batch/README.md)，开始 Flink B 组前应完成 [Lab 05](../05-flink-bounded/README.md)。需要 Docker Desktop；第一次运行会构建课程镜像并下载依赖，因此还需要 Docker Hub/Maven 网络可用。

请从仓库根目录执行：

```bash
cd /path/to/pipline  # 替换成你电脑上的实际仓库路径
make doctor
make versions
```

目的：确认 Makefile、Docker/Compose、端口和固定版本。预期 `doctor` 无阻断错误，`versions` 显示 Spark 4.2.0、Flink 2.2.1 等仓库版本。若报 `No rule to make target`，你通常还在 `~`；若访问 `auth.docker.io` 超时，题目代码尚未运行，应先处理 Docker Desktop 网络/代理。

## 学习目标

完成后你应能：

1. 不看答案实现 12 个 TODO，并用隔离测试逐题反馈；
2. 说出每个算子的输入/输出类型、输出基数、shuffle/state 和输出时机；
3. 区分 Spark 有界最终表与 Flink 持续更新流；
4. 为 latest、first-seen、窗口和 Join 写清业务契约；
5. 从失败测试判断是实现错误还是 Docker/Java/Maven 环境错误；
6. 回答算子面试题时同时说明语义、物理代价、边界和生产风险。

> **【重点】** 每题必须经历“自己预测 → TODO 失败 → 自己实现 → 测试通过 → 最后看答案”。不要复制 solution 覆盖 exercise。
>
> **【难点】** Spark 的 latest-ingest 与 Flink 的 first-seen 是刻意不同的去重语义；6,400 和 6,000 都可能与各自契约一致。先说业务规则，再谈引擎。

## 训练规则：先红、再绿、最后解释

每一道题都按同一个循环：

```text
读输入/输出契约
→ 预测结果与是否 shuffle/stateful
→ 只实现一个 TODO
→ 运行单题检查
→ 根据第一条失败信息修改
→ 全部变绿
→ 用原始 JSONL 跑完整链路
→ 最后才看答案并写出差异
```

不要把答案文件复制覆盖题目文件。即使代码相同，也必须能解释为什么、何时会错、是否产生 shuffle/state、数据量大时有什么代价。

## 文件地图

### Spark

- 题目：[operator_exercises.py](../spark/exercises/operator_exercises.py)
- 隔离检查：[operator_exercise_checks.py](../spark/checks/operator_exercise_checks.py)
- 原数据运行器：[operator_drill.py](../spark/operator_drill.py)
- 参考实现：[operator_solutions.py](../spark/solutions/operator_solutions.py)

### Flink

- 接口：[FlinkOperators.java](../flink/src/main/java/com/example/pipeline/exercises/FlinkOperators.java)
- 题目：[FlinkOperatorExercises.java](../flink/src/main/java/com/example/pipeline/exercises/FlinkOperatorExercises.java)
- 隔离检查：[FlinkOperatorExercisesCheck.java](../flink/src/test/java/com/example/pipeline/exercises/FlinkOperatorExercisesCheck.java)
- 原数据运行器：[FlinkOperatorDrillJob.java](../flink/src/main/java/com/example/pipeline/exercises/FlinkOperatorDrillJob.java)
- 参考实现：[FlinkOperatorSolutions.java](../flink/src/main/java/com/example/pipeline/exercises/FlinkOperatorSolutions.java)

共同小数据：[events.jsonl](data/events.jsonl)。共 8 条物理记录，其中 1 条非法、`e1` 有新旧两个版本。

## 源码阅读顺序

不要从参考答案开始。建议严格按下列顺序：

### Spark 阅读顺序

1. [events.jsonl](data/events.jsonl)：先识别 8 条原始记录；
2. [operator_exercises.py](../spark/exercises/operator_exercises.py)：只读函数签名、docstring 和 TODO；
3. [operator_exercise_checks.py](../spark/checks/operator_exercise_checks.py)：看每题输入、断言和输出契约；
4. 只在需要理解复用解析器时读 [pipeline.py](../spark/pipeline.py) 的 `parse_and_validate`；
5. [operator_drill.py](../spark/operator_drill.py)：看六个函数如何串成完整链路；
6. 全部通过后才读 [operator_solutions.py](../spark/solutions/operator_solutions.py) 和 [答案解释](ANSWERS.md)。

### Flink 阅读顺序

1. [FlinkOperators.java](../flink/src/main/java/com/example/pipeline/exercises/FlinkOperators.java)：先确定接口和类型；
2. [FlinkOperatorExercises.java](../flink/src/main/java/com/example/pipeline/exercises/FlinkOperatorExercises.java)：只读 TODO；
3. [FlinkOperatorExercisesCheck.java](../flink/src/test/java/com/example/pipeline/exercises/FlinkOperatorExercisesCheck.java)：逐题读输入和断言；
4. 按需读 `EventParser`、`DeduplicateFunction`、`MetricAggregateFunction`、`AddWindowMetadataFunction`；
5. [FlinkOperatorDrillJob.java](../flink/src/main/java/com/example/pipeline/exercises/FlinkOperatorDrillJob.java)：看 DataStream 拓扑；
6. 全部通过后才读 [FlinkOperatorSolutions.java](../flink/src/main/java/com/example/pipeline/exercises/FlinkOperatorSolutions.java) 和 [答案解释](ANSWERS.md)。

> **【重点】** 测试文件不是“偷看答案”：它描述可观察契约。参考实现才是答案。面试和生产都要求先读懂契约再实现。

## 第 0 步：先手算小数据

### 执行

```bash
cd /path/to/pipline  # 替换成你电脑上的实际仓库路径
nl -ba labs/15-operator-drills/data/events.jsonl
```

在运行任何答案前，写下预测：

| 指标 | 正确结果 |
|---|---:|
| 物理行 | 8 |
| 合法物理行 | 7 |
| latest-ingest 去重后事件 | 6 |
| latest 语义下 purchase | 4 |
| region/category 组合 | 5 |
| latest 语义总收入 | 6,400 分 |

`e1` 旧记录收入 2,000 分，新记录收入 2,400 分。Spark 题要求 latest-ingest，因此选 2,400；Flink 状态题刻意练 first-seen，因此选先到的 2,000。这个差异是面试重点：**“去重”不是完整业务定义。**

执行目的：建立不依赖 Spark/Flink 的人工真值。`nl -ba` 只读取并编号，不会修改数据。

预期现象：第 5 行在 JSON 语法上可解析，但 `event_type=mystery` 违反业务契约，因此会进入非法记录；`e1` 出现两次，第二次 ingest time 更新且 price 为 1,200、quantity 为 2。

如何分析：依次做“过滤非法 → 按契约去重 → 计算 purchase 收入 → 分组”。不要直接把 7 条合法物理行的收入相加，否则会把 `e1` 两个版本都计入。

## A. Spark 六题

### A1. 先运行一次失败检查

```bash
make spark-operator-check
```

第一次应失败，并分别指向 `TODO 1` 到 `TODO 6`。这是预期的 RED 状态，不是仓库损坏。检查文件为每题准备了独立输入，前一题没完成不会让后一题只能连锁失败。

如果失败发生在镜像拉取、Java gateway 或 Docker daemon，而不是 `NotImplementedError`，先修环境；此时题目测试还没开始。

执行目的：证明测试确实能发现未实现代码，也保存自己的第一份失败证据。预期 pytest 汇总为失败且 traceback 指向题目文件的 `NotImplementedError`。分析时先看失败测试名，例如 `test_02_latest_event_per_id` 表示当前检查的是 TODO 2，不要被前面的 Spark 日志淹没。

### A2. 按顺序实现

打开 [Spark 题目文件](../spark/exercises/operator_exercises.py)，一次只替换一个 `raise NotImplementedError`。

| 题 | 必用/建议算子 | 输出要求 | 高频追问 |
|---|---|---|---|
| 1 原始 JSON 过滤 | `from_json` 已封装在 `parse_and_validate`；`filter`、`size` | 只保留 errors 为空的 7 行 | 为什么不直接 `read.json`？null 条件如何影响 filter？ |
| 2 latest 去重 | `Window.partitionBy`、`orderBy`、`row_number` | 6 个 event_id，e1 保留 1,200×2 | `dropDuplicates` 为什么不等于 latest？哪里 shuffle？ |
| 3 purchase 收入 | `filter`、`withColumn`、`select` | 4 行，总收入 6,400 | 为什么内建表达式通常优于 Python UDF？ |
| 4 分组指标 | `groupBy`、`agg`、`countDistinct`、`when` | 5 组、6 个事件、收入 6,400 | view/cart 是否计数？精确 UV 成本是什么？ |
| 5 每地区 Top-N | 分区 Window、`row_number` | 每地区收入最高品类 | `rank`、`dense_rank`、`row_number` 如何处理并列？ |
| 6 维表 Join | 维表 latest 去重、`broadcast`、left join | 不放大事实行，p1 为 brand-new | left join 为什么仍会放大？广播大小看压缩还是解码后？ |

每完成一题都重新执行：

```bash
make spark-operator-check
```

预期变化：完成 TODO 1 后 `test_01` 变绿，其余题仍红；继续按序直到全部通过。若 TODO 1 的错误让所有测试都无法收集，先修语法/import，再分析算子逻辑。

可以只运行一个检查，加快反馈：

```bash
docker compose --env-file versions.env --file compose.yaml --profile spark run --rm --no-deps spark-client \
  env OPERATOR_IMPL=labs.spark.exercises.operator_exercises \
  pytest -q labs/spark/checks/operator_exercise_checks.py -k test_02
```

### A3. 全部通过后跑原数据链路

```bash
make spark-operator-run
```

执行目的：测试使用隔离小输入；runner 则把你的六个函数串起来，验证列契约能首尾衔接，并在 standalone 集群真正执行。

预期打印：

```text
valid=7 latest=6 purchases=4 metrics=5 expected_revenue=6400
```

并展示 purchase、region/category 聚合、Top-1 和维表 Join 结果。检查：

- p1 使用 `brand-new`，不是 brand-old；
- p3 等没有维表记录的事实仍保留，brand 为 null；
- ap-east/books 有 2 个事件、2 个用户、2,400 分收入；
- 所有 metrics 收入合计 6,400。

如果单题测试都绿而 runner 失败，优先检查返回列名/类型、临时 rank 列是否删除、函数是否偷偷依赖测试 fixture；这是组件测试与集成测试覆盖范围的差异。

### A4. 再看参考答案

```bash
make spark-operator-answer
make spark-operator-solution-run
```

两条命令只验证/运行独立答案，不会修改你的题目文件。然后执行：

```bash
diff -u labs/spark/exercises/operator_exercises.py \
  labs/spark/solutions/operator_solutions.py
```

不要追求 diff 完全相同。逐题记录：业务结果是否相同、计划是否相同、你的 tie-break 是否稳定、是否使用 collect/Python UDF、是否多做了 shuffle。

> **【难点】** “输出一样”仍不代表实现同样可扩展。大数据下 driver `collect()`、Python UDF、全局单分区 Window 或重复 shuffle 可能在小测试中通过，却在生产失败。

## B. Flink 六题

### B1. 理解与 Spark 不同的地方

Spark 题主要得到有界最终表；Flink 题强调记录随流经过算子，以及 key 后的状态和事件时间：

```text
DataStream<String>
  → flatMap(parse valid)
  → keyBy(eventId) + ValueState(first-seen)
  → filter(purchase)
  → map(region,revenue)
  → keyBy(region) + reduce(running total)

另一分支：timestamp/watermark
  → keyBy(region,category)
  → 5-minute event-time window
  → incremental aggregate
```

### B2. 先运行失败检查

```bash
make flink-operator-check
```

第一次应在六个 `UnsupportedOperationException: TODO ...` 处失败。普通的 `make flink-test` 不运行这些未完成题；只有显式的 `flink-operator-check` 才会检查它们。

执行目的：Maven 只选择 `FlinkOperatorExercisesCheck`，并使用题目实现而非答案实现。预期测试失败指向对应 TODO；若失败发生在 Maven 依赖下载、镜像拉取或 Java 版本，则还没执行到题目。

### B3. 按顺序实现

打开 [Flink 题目文件](../flink/src/main/java/com/example/pipeline/exercises/FlinkOperatorExercises.java)。方法签名由 [FlinkOperators 接口](../flink/src/main/java/com/example/pipeline/exercises/FlinkOperators.java) 固定。

| 题 | 必用/建议算子 | 输出要求 | 高频追问 |
|---|---|---|---|
| 1 解析合法原文 | `flatMap` + `EventParser` | malformed 或不合契约的原文不输出 Event | map 和 flatMap 的 0/1/N 输出差异？Quarantine 应放哪里？ |
| 2 筛选购买 | `filter` | 只保留 purchase | filter 是否改变类型？异常记录会怎样影响重启？ |
| 3 地区累计收入 | `map`、`keyBy`、`reduce` | 每个 region 的 running updates | keyBy 是物理分区还是 SQL groupBy？reduce 是否只输出最终值？ |
| 4 first-seen 去重 | `keyBy`、`KeyedProcessFunction`、`ValueState` | 相同 eventId 只放第一条 | TTL 使用 processing time 意味着什么？状态如何 checkpoint？ |
| 5 五分钟指标 | timestamp、watermark、`window`、`aggregate` | 窗口 count/UV/revenue | watermark 是时钟吗？窗口何时触发？精确 HashSet UV 会怎样增长？ |
| 6 合并数据源 | `union` | 两个相同类型流的全部事件 | union 与 join 有什么根本区别？并行度如何继承？ |

每次运行：

```bash
make flink-operator-check
```

预期变化：每完成一个方法，对应 `exercise0X...` 测试变绿。检查类为每题创建独立 execution environment；某题失败时先看该测试的小输入与断言，不要先修改完整 Pipeline。

### B4. 完成后运行小型原数据作业

```bash
make flink-operator-run
make logs-flink
```

`print` sink 的结果位于 TaskManager 日志；看到 `PURCHASE`、`RUNNING_REGION_REVENUE`、`WINDOW_METRIC` 后按 Ctrl-C 退出日志跟随，不会停止集群。

执行目的：`flink-operator-run` 会先编译/测试/shade JAR、启动 Flink，再提交 `FlinkOperatorDrillJob`；`make logs-flink` 只是跟随日志。预期作业成功结束或输出完成，日志包含三类前缀。由于多个算子并行输出，行的打印顺序不应被当作业务排序保证。

这个 Flink 练习使用 first-seen，所以 `e1` 收入是 2,000 分，最终总收入是 6,000 分；它故意不同于 Spark latest 语义的 6,400。面试时必须先说明业务选择，不能只说“两个引擎都去重了”。

### B5. 最后验证答案

```bash
make flink-operator-answer
make flink-operator-solution-run
```

答案不会覆盖你的实现。使用 IDE diff，或直接对照 [Flink 参考实现](../flink/src/main/java/com/example/pipeline/exercises/FlinkOperatorSolutions.java)，再读 [答案与原理](ANSWERS.md)。

分析时重点比较：你的 lambda/函数是否可序列化、是否在 `keyBy` 后使用 keyed state、watermark 是否在 window 前分配、精确 UV 集合会怎样增长、running update 会被下游当 append 还是 upsert。

## 核心概念对照

| 概念 | Spark 题中的表现 | Flink 题中的表现 | 生产风险 |
|---|---|---|---|
| 惰性执行 | transformation 建计划，count/show/collect 等 action 触发 | DataStream 构图，`execute`/提交后持续处理 | 只看代码不看实际 plan/topology |
| 分区 | groupBy/Window/Join 常产生 Exchange | keyBy 让同 key 路由到同一逻辑分区 | shuffle 网络、热 key、并行上限 |
| 状态 | batch Window/aggregation 为一次作业内中间状态 | ValueState、window state 跨记录存在并参与 checkpoint | 状态膨胀、TTL、恢复时间 |
| 去重 | latest-ingest 最终保留一行 | first-seen 先到先留 | 契约不清导致修订丢失或重复 |
| 输出 | 通常得到有界最终表 | reduce 会持续产生 running updates | 下游错误地再次累加完整累计值 |
| 时间 | Window 排序依据字段 | event time + watermark 决定窗口触发 | 迟到、空闲分区、时区、允许延迟 |
| Join/合并 | 按 key 关联，右侧重复会放大 | `union` 只把同类型记录合流 | 把 union 当 join，或广播错误维度 |

> **【重点】** `keyBy` 不是聚合结果，它是逻辑路由；后面仍需 reduce/aggregate/process。Spark `groupBy` 也不是一个廉价的本地字典操作，通常需要 Exchange。

## 高频细节速查：必须先口答再展开

### Spark

- transformation 为什么不立刻执行？哪些是 action？
- `select`、`withColumn`、`selectExpr` 如何影响列和计划？
- SQL null 下 `filter(col > 0)` 会保留 null 吗？
- `distinct`、`dropDuplicates(keys)`、latest Window 是否等价？
- `repartition` 和 `coalesce` 哪个通常产生全量 shuffle？
- groupBy、Window、Join 为什么可能产生 Exchange？
- broadcast 能否修复维表一键多行造成的业务放大？
- 为什么不能在大表上随意 `collect()`、`toPandas()`？

### Flink

- `map`、`flatMap`、`filter` 的输出基数区别？
- `keyBy` 后为什么才能访问 keyed state？
- `reduce`、`aggregate`、`process` 的状态和输出时机有何差别？
- event time、processing time、watermark、TTL 各解决什么问题？
- checkpoint 成功是否代表外部 HTTP 副作用 exactly-once？
- source partition、operator parallelism、slot 数谁限制并行度？
- union、connect、join 分别适合什么输入？
- 为什么 Pod/TaskManager 重启不自动证明业务状态正确恢复？

### 口答后的参考要点

<details><summary>Spark：transformation、action 与 Exchange 怎么回答？</summary>

transformation 构建逻辑计划，直到 `count/show/collect/write` 等 action 才触发 job。`groupBy`、按 key Window 和非广播 Join 需要把相同 key 放到相应分区，因此物理计划常出现 Exchange；是否真的发生、采用何策略要看 formatted plan，而不是只看 API 名。

</details>

<details><summary>Spark：三种去重为什么不等价？</summary>

`distinct` 按整行去重；`dropDuplicates(keys)` 每 key 任留一行；latest Window 按业务排序与 tie-break 选指定版本。只有最后一种表达“谁更新”的确定性契约。broadcast 只改 Join 策略，不能让右表一键多行变唯一。

</details>

<details><summary>Flink：map、flatMap、filter、keyBy 怎么回答？</summary>

map 通常一进一出并可改变类型；flatMap 可零到多出，适合解析并丢弃/分流；filter 输入输出类型相同，只选择记录；keyBy 按 key 重分区，形成 keyed stream，但不会自动聚合，后面才能用 keyed state/reduce/process。

</details>

<details><summary>Flink：event time、watermark、TTL 怎么回答？</summary>

event time 来自事件本身；watermark 是系统对“后续大概率不会再有更早事件”的进度估计，推动 event-time timer/window；processing time 是机器处理时钟；state TTL 管状态清理，常基于处理时间，不能自动替代窗口允许迟到规则。

</details>

<details><summary>checkpoint 成功是否等于 HTTP exactly-once？</summary>

不等于。checkpoint 只对参与一致快照与提交协议的 source/state/sink 提供相应保证。普通 HTTP 调用可能已成功但 ACK 丢失，恢复重试会再次调用；需远端幂等键、事务 sink、outbox 或补偿协议。

</details>

## 生产常见问题与排障

| 现象 | 先检查 | 典型原因 | 正确处理 |
|---|---|---|---|
| Spark 小测试过，大数据 OOM | 是否 `collect/toPandas`、Python UDF、单分区 | 把分布式数据拉到 driver | 保持 Column/DataFrame 表达式，分布式聚合并看计划 |
| latest 每次可能不同 | order 字段和 tie-break | 同时间记录无稳定全序 | 加业务版本/确定性并列规则和反例测试 |
| Join 后事件数变多 | 右表 key 频次、Join 前后 count | 维表一键多行 | Join 前按业务选 latest，并监控基数 |
| Flink 状态不断增长 | key 基数、TTL、window 生命周期 | 无界 first-seen、精确 UV Set | 定义保留期/TTL、状态 backend 与近似算法 |
| 窗口迟迟不输出 | watermark、空闲分区、时间戳单位 | watermark 不前进或毫秒/秒混淆 | 看各分区 watermark，配置 idleness/时间契约 |
| running revenue 被重复累计 | 下游 sink 语义 | 把完整累计值当新增 delta 再 sum | 使用 upsert/changelog key 或输出增量契约 |
| Maven/Spark 尚未跑到 TODO | Docker/Maven 网络、Java gateway | 环境依赖下载失败 | 先修环境，不能把构建失败当算子失败 |

统一排障顺序：**确认测试名和第一条异常 → 确认输入/输出契约 → 看 schema/type → 看 plan/topology → 检查 shuffle/state/time → 最后调资源**。

## 进阶动手题：题目先于提示

### 题 1：Spark latest 出现完全相同时间

给同一 `event_id` 添加 `ingest_ts`、`event_ts`、`product_id` 都相同但金额不同的两条记录。当前规则能稳定选择吗？请补测试并提出新字段。

<details><summary>提示/答案要点</summary>

不能。当前排序仍无法形成全序，需要源端单调 version、CDC LSN/offset 或其他稳定不可重复身份。不要用执行时生成的随机数作为 tie-break。

</details>

### 题 2：Flink first-seen 加 TTL

说明处理时间 TTL 到期后，同一个 `event_id` 再次到达会发生什么；它与“事件时间 1 小时窗口内去重”是否相同？

<details><summary>提示/答案要点</summary>

状态被清后记录会再次当作第一次并输出。processing-time TTL 取决于处理时钟和清理时机，不等于 event-time 窗口；业务必须明确可接受的重放/迟到边界。

</details>

### 题 3：Top-N 并列

让同地区两个 category 收入相同，分别推导 `row_number`、`rank`、`dense_rank` 在 N=1 时的输出行数。

<details><summary>提示/答案要点</summary>

若排序只含收入，`row_number` 任取一行且不稳定；`rank`/`dense_rank` 会把两个并列第一都返回。课程增加 category 升序，让 `row_number` 恰好返回一行且确定。

</details>

### 题 4：精确 UV 放大

估算单窗口 1,000 万用户时，把所有 user ID 保存在 HashSet 的风险，并提出替代方案。

<details><summary>提示/答案要点</summary>

对象/字符串和 hash table 开销远大于原始字符数，会放大 state、checkpoint 和恢复时间。根据允许误差可用 HyperLogLog/近似 distinct；若必须精确，应缩小窗口、分层聚合、外部去重并建立容量模型。

</details>

## 验收清单

- [ ] Spark 6 题和 Flink 6 题的个人实现全部通过；
- [ ] 两个小型原数据 runner 都实际运行；
- [ ] 不看答案写出每个算子的输入类型、输出类型、输出基数；
- [ ] 标出每题是否可能 shuffle、是否有状态、是否会持续输出更新；
- [ ] 能解释 Spark latest=6,400 与 Flink first-seen=6,000 的差异；
- [ ] 至少改一条输入：增加维表重复、同时间 tie 或迟到事件，并补测试；
- [ ] 最后才阅读 [答案与原理](ANSWERS.md)，写下个人实现与答案的差异；
- [ ] 能口答至少 8 个高频问题，并说出生产边界。

这组小题让你掌握算子，但不替代 Lab 02/05/06 的完整 Pipeline、恢复和业务对账实验。

## 清理

完成 Spark A 组后可执行：

```bash
make spark-down
```

完成 Flink B 组并退出 `make logs-flink` 后执行：

```bash
make flink-down
```

两条命令只停止/删除对应课程容器，不会覆盖你的 TODO 实现或答案文件。保留自己的第一次失败、最终通过和 runner 输出作为面试复盘证据。
