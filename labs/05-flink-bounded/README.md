# Lab 05：用 Flink DataStream 和 SQL 处理有界数据

Flink 不只可以做无限流。本章使用与 Spark Lab 02 相同的 8 个 JSONL 文件，运行一个会自然结束的 DataStream BATCH 作业，再用独立 reference 验证 Flink 结果。这样你可以先在有明确终点的数据上理解 source、operator、keyBy、managed state、window 和 sink，再进入 Lab 06 的持续流。

预计用时：第一次 2.5–3.5 小时；复习 60 分钟。前置：完成 [Lab 01](../01-contract/README.md)，理解合法事件、latest-ingest、5 分钟窗口和 oracle；会阅读基本 Java 类和方法即可，不要求有 Flink 经验。

核心代码：

- [FlinkPipelineJob.java](../flink/src/main/java/com/example/pipeline/FlinkPipelineJob.java)：作业入口、DAG、source、watermark 和 sinks；
- [EventParser.java](../flink/src/main/java/com/example/pipeline/EventParser.java)：JSON 解析及稳定错误码；
- [ParseAndValidateFunction.java](../flink/src/main/java/com/example/pipeline/ParseAndValidateFunction.java)：主输出与 Quarantine side output；
- [DeduplicateFunction.java](../flink/src/main/java/com/example/pipeline/DeduplicateFunction.java)：按 `event_id` 的 first-seen keyed state；
- [MetricAggregateFunction.java](../flink/src/main/java/com/example/pipeline/MetricAggregateFunction.java)：窗口增量聚合；
- [pipeline.sql](../flink/sql/pipeline.sql)：有界 Flink SQL companion；
- [EventParserTest.java](../flink/src/test/java/com/example/pipeline/EventParserTest.java) 和 [MetricAggregateFunctionTest.java](../flink/src/test/java/com/example/pipeline/MetricAggregateFunctionTest.java)：快速单元测试。

## 本章学习目标：完成后你应该会什么

1. 画出 Client、JobManager、TaskManager、slot、operator/subtask 的关系；
2. 区分 DataStream 的有界 BATCH 和持续 STREAMING；
3. 使用 `ProcessFunction` 把非法数据送到 side output；
4. 解释两次 `keyBy` 分别为何重分布、拥有何种 managed state；
5. 解释 event-time、watermark、window 和 bounded source 终点的关系；
6. 区分 first-seen 去重与 reference 的 latest-ingest 去重；
7. 理解增量 `AggregateFunction` 为什么比把整个窗口事件放进内存更节省；
8. 用测试、输出抽样和 verifier 三种证据确认结果；
9. 比较 DataStream API 和 SQL 的表达能力及质量隔离差异。

## 重点和难点地图

- **【重点】side output**：合法事件走主流，非法 raw JSON 和错误原因走 Quarantine，不让单条坏数据击穿整个作业。
- **【重点】keyBy 与 managed state**：`keyBy` 不只是 SQL `GROUP BY`；后续函数会获得按 key 隔离、可由 Flink 管理的状态。
- **【难点】first-seen 与 latest-ingest**：本 Java 作业保留第一条观察记录；只因生成器重复版本的业务字段相同，才与 reference 指标一致。
- **【难点】有界输入的最终 watermark**：source 到达终点后能推动窗口完成，所以所有窗口可以产生最终结果。
- **【难点】精确 UV 状态**：每个窗口累积 `HashSet<String>`，高基数时内存和序列化成本很高。
- **【生产边界】本地 FileSink**：唯一输出路径、原子发布、小文件和共享存储都需要生产级设计。

## 初学者概念速查

| 概念 | 本章中的解释 |
|---|---|
| JobManager | 协调作业、调度、checkpoint 和故障恢复的控制面 |
| TaskManager | 执行一个或多个 operator subtask 的工作进程 |
| slot | TaskManager 提供的资源调度槽；不简单等同于线程或 CPU core |
| operator | source、process、keyBy 后函数、window、sink 等逻辑节点 |
| subtask | operator 按并行度拆分后的一个并行实例 |
| operator chain | Flink 把可流水执行的相邻 operator 合并到同一 task 中减少开销 |
| keyBy | 让相同 key 的事件进入同一逻辑分区，后续可使用 keyed state |
| managed state | 由 Flink 管理、可参与 checkpoint/recovery 的状态 |
| side output | 从一个处理函数额外输出另一条有类型的数据流 |
| bounded source | 输入有明确终点，全部读完后作业可以 FINISHED |

## 先建立数据 DAG

```text
FileSource<String>：逐行读取 JSONL
       │
       ▼
ParseAndValidateFunction
       ├── side output ──► QuarantineRecord ──► JSON FileSink
       └── main output ──► Event
                              │ assignTimestampsAndWatermarks
                              ▼
                       keyBy(event_id)
                              │ ValueState<Boolean>：first-seen 去重
                              ▼
                       keyBy(region, category)
                              │ 5 分钟事件时间窗口
                              │ MetricAccumulator 增量聚合
                              ├── too late side output ──► late FileSink
                              ▼
                       WindowMetric ──► metrics FileSink
```

运行结构：

```text
Mac 的 make
   │ Maven 在临时 flink-client 容器中编译 shaded JAR
   │ flink run 从常驻 flink-client 提交 JAR
   ▼
JobManager：接收 JobGraph、调度 subtasks
   ▼
TaskManager：使用 slots 执行 source/operators/sinks
   ▼
bind mount：结果出现在 Mac 的 output/flink/...
```

## 第 0 步：确认环境和固定版本

### 执行

```bash
cd /path/to/pipline  # 替换成你电脑上的实际仓库路径
make doctor
make versions
```

### 目的

确认 Docker、Compose、端口和固定版本。当前项目使用 Flink 2.2.1、Java 17 和 Maven 3.9.9；connector 有独立版本，不应只看 Flink 核心版本。

### 预期结果

`make doctor` 不出现 fail；`make versions` 打印与 [pom.xml](../flink/pom.xml) 和镜像相符的版本。

### 如何分析

若 Docker Hub 或 Maven Central 超时，代码还没有进入编译/运行阶段。先解决网络或代理，不要把依赖下载失败归因于 Java 算子。

## 第 1 步：生成同一批输入和 reference

### 执行

```bash
make generate-exact EVENTS=2000 SEED=7 FILE_PARTITIONS=8
make reference
python3 -c "import json; m=json.load(open('output/reference/manifest.json')); print({k:m[k] for k in ('physical_records','valid_records_before_dedup','invalid_records','valid_records_after_dedup')}); print('groups=',len(m['metrics']))"
```

### 目的

让 Flink 与 Spark/Ray 使用完全相同的数据和独立答案。`generate-exact` 强制 `LATE_RATE=0`，避免本章的过迟数据实验干扰严格对账。

### 预期结果

```text
physical_records=2063
valid_records_before_dedup=2023
invalid_records=40
valid_records_after_dedup=1961
groups=321
```

### 如何分析

若数字不同，先看 `data/generated/_generation-manifest.json` 的 seed、events 和 rates。不要继续套用本文数字。

## 第 2 步：先运行 Java 单元测试

### 执行

```bash
make flink-test
```

### 目的

在启动集群前快速验证：

- 合法 JSON 能解析成 Event；
- 浮点金额不被悄悄强转成整数；
- 缺字段和非法字段产生稳定错误码；
- malformed JSON 进入 Quarantine；
- purchase-only 收入、精确用户数和 accumulator merge 正确。

`flink-test` 会先构建 Flink 镜像，再在临时 client 容器执行 Maven test。第一次运行需要下载 Maven 依赖，之后复用 `.cache/m2`。

### 预期结果

Maven 以 `BUILD SUCCESS` 结束，tests 没有 failures/errors。

### 如何分析

- `BUILD FAILURE` 上方第一条 compilation error/test failure 才是根因；
- `Could not resolve artifact` 多为网络、代理或版本仓库问题；
- `expected ... but was ...` 才表示测试发现业务行为变化；
- 具体测试数可能随课程扩展，不要把数量写死成验收逻辑。

## 第 3 步：为本次运行创建唯一输出 ID

### 执行

```bash
export FLINK_RUN_ID="bounded-$(date +%Y%m%d-%H%M%S)"
echo "FLINK_RUN_ID=${FLINK_RUN_ID}"
```

### 目的

FileSink 不负责清空旧目录。如果把第二次结果追加到已验证目录，重复行会让 verifier 失败。每次实验使用新输出路径，旧结果则自然保留为证据。

### 预期结果

打印类似 `bounded-20260905-110000` 的 ID。本章后续命令要在同一终端运行。

## 第 4 步：构建 JAR、启动 Flink 并提交作业

### 执行

```bash
make flink-run \
  FLINK_OUTPUT="/workspace/output/flink/${FLINK_RUN_ID}" \
  FLINK_PARALLELISM=2 \
  WORKERS=1
```

### 目的

这条命令的调用链是：

```text
flink-run
  ├── flink-build
  │     ├── build-flink
  │     └── mvn clean package：编译 + JUnit + shaded JAR
  ├── flink-up WORKERS=1
  │     └── JobManager + 1 TaskManager + flink-client
  └── flink run：提交 JAR 并等待 bounded job 结束
```

shaded JAR 位于：

```text
labs/flink/target/flink-pipeline-lab-1.0.0.jar
```

Flink 核心依赖在 Maven 中标记为 `provided`，由集群提供；Kafka connector 和 Jackson 被打入作业 JAR。理解 scope 能避免把整个 Flink runtime 重复塞进用户 JAR。

### 预期结果

- Flink UI <http://localhost:18082> 能看到作业；
- 作业状态从 CREATED/RUNNING 进入 FINISHED；
- `make` 命令返回成功；
- 宿主机出现 `output/flink/<FLINK_RUN_ID>/{metrics,quarantine,late}`；late 可能为空目录或没有最终数据文件。

### 如何分析

**【重点】** `FINISHED` 证明 JobGraph 完整执行，不证明业务指标正确。下一步仍要读取输出并与 oracle 对账。

UI 中观察：

- JobManager 是否识别一个 TaskManager；
- available slots 和配置并行度；
- JobGraph 中 source、解析、keyBy/window、sink 的链；
- 每个 vertex 的 records sent/received 和 bytes；
- 是否有 failed/restarted subtasks。

## 第 5 步：人工检查三条输出流

### 执行

```bash
find "output/flink/${FLINK_RUN_ID}" -maxdepth 2 -type f -print | sort

python3 -c "from pathlib import Path; root=Path('output/flink/${FLINK_RUN_ID}'); read=lambda name:[line for p in (root/name).rglob('*') if p.is_file() and not p.name.startswith(('.', '_')) for line in p.read_text().splitlines() if line.strip()]; print('metrics=',len(read('metrics')),'quarantine=',len(read('quarantine')),'late=',len(read('late'))); print('metric_sample=',read('metrics')[:1]); print('quarantine_sample=',read('quarantine')[:1])"
```

### 目的

确认 FileSink 输出是由多个 part 文件共同组成的数据集，并抽查 JSON，而不是只看目录是否存在。

### 预期结果

默认基线：

```text
metrics=321
quarantine=40
late=0
```

metrics 样本包含窗口开始/结束、region、category、`event_count`、`unique_users`、`gross_revenue_cents`；`JsonMapFunction` 将 Java camelCase 字段序列化为 snake_case。Quarantine 样本包含 `raw_json`、source 和 errors。

### 如何分析

- metrics 321 行是业务分组数，不是输入事件数；
- `sum(eventCount)` 应为 1,961；
- Quarantine 行数 40，但 errors 总数可能更大，因为一条记录可有多个错误码；
- part 文件数受 sink 并行度和执行计划影响，不等于 321；
- 默认没有人为迟到数据，所以 late 为 0。

## 第 6 步：用独立 verifier 做严格对账

### 执行

```bash
make verify-flink FLINK_OUTPUT="/workspace/output/flink/${FLINK_RUN_ID}"
```

### 目的

读取所有 Flink JSON part，规范化字段和 UTC 窗口，然后与 Python reference 比较 Quarantine 数、去重后事件数和全部 metrics。

### 预期结果

```json
{"status": "PASSED", "engine": "flink", "checked": ["invalid_records", "metrics", "valid_records_after_dedup"]}
```

### 如何分析

如果失败，按顺序检查：

1. Flink output 和 reference 是否来自同一批输入；
2. 输出目录是否被前一次作业追加过；
3. first difference 是窗口 key、event count、unique users 还是 revenue；
4. 是否改变 parallelism 时误用了旧目录；
5. Job 是否真的 FINISHED。

Verifier 没检查到的字段不代表自动正确，例如 source metadata、part 文件布局和 late side output 仍需单独检查。

## 第 7 步：理解 bounded 模式为什么会结束

`FlinkPipelineJob` 检测 `--source file` 后设置：

```java
env.setRuntimeMode(RuntimeExecutionMode.BATCH);
```

文件 source 有明确终点。读完所有 split 后，运行时知道不会再有新记录，并推进最终事件时间进度，使 5 分钟窗口全部触发；随后 FileSink 提交最终 part，作业变成 FINISHED。

**【难点】本章实际禁用了 streaming checkpoint。** `configureCheckpoints()` 在 bounded 模式调用 `disableCheckpointing()`。命令仍传入 `--checkpoint` 是为了统一参数接口，但 BATCH 恢复依赖批执行的物化 stage/region，而不是 Lab 06 那种周期性 streaming checkpoint。

因此不要在本章看到 `--checkpoint` 就断言“每 10 秒做一次 checkpoint”。判断行为必须沿代码分支看 runtime mode。

## 第 8 步：按调用顺序精读 Java 源码

### 第一层：构建和入口

1. [pom.xml](../flink/pom.xml)：识别 Java 17、Flink、connector、Jackson、JUnit 和 shade plugin；
2. [FlinkPipelineJob.java](../flink/src/main/java/com/example/pipeline/FlinkPipelineJob.java) 的 `Options.parse()`：找出 file/Kafka、parallelism、watermark、lateness 和 TTL 参数；
3. 同文件 `main()` 前半：环境、runtime mode、watermark 间隔和 source。

### 第二层：质量和事件对象

4. [EventParser.java](../flink/src/main/java/com/example/pipeline/EventParser.java)：语法损坏 JSON、缺字段、枚举、整数金额和时间如何校验；
5. [ParseAndValidateFunction.java](../flink/src/main/java/com/example/pipeline/ParseAndValidateFunction.java)：`out.collect()` 与 `context.output(QUARANTINE_TAG, ...)` 的分流；
6. [Event.java](../flink/src/main/java/com/example/pipeline/Event.java)：POJO 字段、预解析毫秒时间和 purchase-only 收入。

### 第三层：两次 keyBy 和状态

7. [EventIdKeySelector.java](../flink/src/main/java/com/example/pipeline/EventIdKeySelector.java)：第一次 key 是 `event_id`；
8. [DeduplicateFunction.java](../flink/src/main/java/com/example/pipeline/DeduplicateFunction.java)：每个 event_id 的 `ValueState<Boolean>`；
9. [MetricKeySelector.java](../flink/src/main/java/com/example/pipeline/MetricKeySelector.java) 与 [MetricKey.java](../flink/src/main/java/com/example/pipeline/MetricKey.java)：第二次 key 是 `(region, category)`；窗口边界再把状态隔离到具体窗口。

### 第四层：增量窗口和 sink

10. [MetricAccumulator.java](../flink/src/main/java/com/example/pipeline/MetricAccumulator.java)：事件数、收入和精确用户集合；
11. [MetricAggregateFunction.java](../flink/src/main/java/com/example/pipeline/MetricAggregateFunction.java)：`create/add/getResult/merge` 的职责；
12. [AddWindowMetadataFunction.java](../flink/src/main/java/com/example/pipeline/AddWindowMetadataFunction.java)：把 key 和 UTC window bounds 加到最终结果；
13. [WindowMetric.java](../flink/src/main/java/com/example/pipeline/WindowMetric.java)、[JsonMapFunction.java](../flink/src/main/java/com/example/pipeline/JsonMapFunction.java) 和 `sinkJson()`：序列化及 FileSink。

### 第五层：用测试反推契约

14. [EventParserTest.java](../flink/src/test/java/com/example/pipeline/EventParserTest.java)：每个测试对应哪个坏数据反例；
15. [MetricAggregateFunctionTest.java](../flink/src/test/java/com/example/pipeline/MetricAggregateFunctionTest.java)：为什么测试 `merge()`，它与并行 partial aggregation 有什么关系。

## 第 9 步：真正理解两次 keyBy

### 第一次：`keyBy(event_id)`

相同事件 ID 必须到同一 keyed function。`DeduplicateFunction` 为每个 key 维护 `ValueState<Boolean> seen`：第一次为 null，更新为 true 并输出；后续同 key 不输出。

在 BATCH 模式，Flink 可按 key 处理有界数据并在 key 生命周期结束时释放相应状态，所以代码不启用 processing-time TTL；在 STREAMING 模式才启用 24 小时 TTL 来限制无限增长。

### 第二次：`keyBy(region, category)`

相同地区、品类的事件进入同一逻辑 key，再由 5 分钟 window 隔离时间范围。每个 `key + window` 维护 MetricAccumulator。

### 普通 Java 字段为什么不等于 managed state

如果在函数对象上写一个普通 `HashSet`：

- 它属于某个并行实例，不自动按 key 隔离；
- Flink 不知道如何为每个 key 查询/清理；
- 不自动参与 checkpoint 一致性；
- rescale 后不能按 key-group 正确重新分配。

使用 ValueState/ListState/MapState 等描述符，运行时才能管理状态生命周期和恢复。

## 第 10 步：理解本章去重语义的边界

Java DataStream 示例是 **first-seen**，Python reference 是 **latest-ingest**。为什么默认 verifier 仍通过？生成器追加的重复只改变 `ingest_time`，业务字段和 event time 完全相同，所以保留哪一版都得到相同 metrics。

如果新版本把金额从 1,200 修正为 1,500：

- first-seen 可能保留 1,200；
- latest-ingest 应保留 1,500；
- 两者分歧是契约差异，不是简单的“Flink 算错”；
- 无限流的 latest 可能不断更新，需要 changelog/upsert sink、版本顺序和有界状态，不能只把比较符改成 `>`。

这是本章最重要的面试边界之一。

## 第 11 步：改变并行度但保持业务结果

先扩展到两个 TaskManager，再使用新输出目录：

```bash
make flink-scale WORKERS=2
export FLINK_RUN_P4="${FLINK_RUN_ID}-p4"
make flink-run \
  FLINK_OUTPUT="/workspace/output/flink/${FLINK_RUN_P4}" \
  FLINK_PARALLELISM=4 \
  WORKERS=2
make verify-flink FLINK_OUTPUT="/workspace/output/flink/${FLINK_RUN_P4}"
```

### 目的与预期

两个 TaskManager 默认各有 2 slots，共能支持 4 个并行 subtask。业务结果必须仍 PASSED；part 文件数、subtask 分布和局部执行细节可以变化。

### 如何分析

- parallelism 是 operator 并行实例数，不等于 TaskManager 数；
- slots 是调度资源，本地 CPU/内存仍共享；
- bounded 输入只有 8 个小文件，增加并行度不一定更快；
- 小数据墙钟差异不能证明生产扩容效率。

## 第 12 步：运行 SQL companion

### 执行前检查

[pipeline.sql](../flink/sql/pipeline.sql) 将输出路径固定为 `output/flink-sql`。先检查是否已有旧结果：

```bash
find output/flink-sql -maxdepth 2 -type f -print 2>/dev/null
```

如果已有需要保留的结果，先把整个 `output/flink-sql` 移到一个明确命名的备份目录，再运行；不要让新旧 part 混在一起。

### 执行

```bash
make flink-sql
```

### 目的

观察相同业务如何由声明式 SQL 表达：

```text
filesystem DDL
→ checked_events view
→ valid_events view
→ ROW_NUMBER latest-ingest
→ TUMBLE 5 分钟窗口
→ STATEMENT SET 同时写 metrics 和 quarantine
```

### 预期结果

有界 SQL 作业完成，在 `output/flink-sql/{metrics,quarantine}` 写出 JSON part。

### 如何分析

DataStream 与 SQL 各有侧重：

- SQL 适合常规关系变换、窗口聚合、血缘和治理；
- DataStream 更容易表达自定义 state/timer、typed side output 和复杂事件处理；
- SQL 设置 `json.ignore-parse-errors=true`，语法损坏 JSON 可能在格式层被忽略，不能像 Java 主路径一样完整保存 raw malformed payload；
- SQL 的 bounded `ROW_NUMBER` 能得到 latest-ingest；直接改成 streaming 可能持续产生 changelog，下游 sink 必须支持更新。

## 第 13 步：亲手写代码

先做题，再展开答案。修改前建议保存当前测试结果，修改后运行 `make flink-test`。

### 题目 1：补一个非 purchase 收入为 0 的测试

在 [MetricAggregateFunctionTest.java](../flink/src/test/java/com/example/pipeline/MetricAggregateFunctionTest.java) 新增测试：输入一个价格很高、数量为 4 的 cart，断言 eventCount 为 1、uniqueUsers 为 1、grossRevenueCents 为 0。

### 题目 2：增加 purchaseEventCount 指标

尝试让 accumulator 和最终 WindowMetric 多一个 `purchaseEventCount`，在 `add()` 和 `merge()` 中正确维护，再补测试。思考 verifier 为什么不会自动验证这个新增字段。

### 题目 3：制造 first-seen/latest 差异的单元测试

构造同一 event_id、金额不同、ingest time 不同的两条 Event，先写出你希望的业务契约，再判断当前 DeduplicateFunction 是否满足。这里的目标是识别契约差异，不要求强行把无限流改成 latest。

<details><summary>参考答案与实现要点（完成后再展开）</summary>

题目 1：

```java
@Test
void cartDoesNotAddRevenue() {
    MetricAccumulator result = aggregate.add(
            event("user-a", "cart", 99_999, 4),
            aggregate.createAccumulator());

    assertEquals(1L, result.eventCount);
    assertEquals(1, result.users().size());
    assertEquals(0L, result.grossRevenueCents);
}
```

题目 2 需要同步修改至少三处：

```java
// MetricAccumulator
public long purchaseEventCount;

// MetricAggregateFunction.add
if ("purchase".equals(event.eventType)) {
    accumulator.purchaseEventCount =
            Math.addExact(accumulator.purchaseEventCount, 1L);
}

// MetricAggregateFunction.merge
left.purchaseEventCount = Math.addExact(
        left.purchaseEventCount, right.purchaseEventCount);
```

并把字段复制到 `WindowMetric` 及 `AddWindowMetadataFunction`。现有 verifier 只规范化已声明的标准字段，不会自动检查新指标，所以必须扩展测试和验证契约。

题目 3：当前 ValueState 只记录“是否见过”，第一次输出后不比较 ingest time，所以它实现 first-seen。如果业务明确要求 latest，需要状态保存当前版本、处理乱序更新，并让下游支持撤回/upsert；仅改一行比较并不能完整解决。

</details>

## 常见错误与排查顺序

| 现象 | 最可能原因 | 先做什么 |
|---|---|---|
| Maven 下载超时 | registry/代理网络 | 区分下载层和编译层 |
| `BUILD FAILURE` | 编译或测试失败 | 找第一条 compilation/test error |
| Flink UI 没有 TaskManager | 集群启动/内存问题 | `make status`、查看 Flink 日志 |
| `NoResourceAvailableException` | parallelism 需要的 slots 超过资源 | 扩 TaskManager 或降低并行度 |
| 输出结果重复 | 复用了旧 FileSink 目录 | 每次使用唯一 FLINK_RUN_ID |
| verifier 指标翻倍 | 多次结果混在同目录 | 检查 part 文件创建时间和 run path |
| metrics 少于 321 | 输入不同、作业失败或窗口没最终触发 | 查 manifest、UI 状态和输出 |
| `late` 不存在/为空 | 默认没有过迟事件 | 这是正常结果 |
| 改 parallelism 后更慢 | 数据太小、调度/同机争用 | 不要用一次小样本下结论 |
| SQL 漏 malformed raw | format 层配置会忽略解析错误 | 认识 companion 的质量边界 |

## 面试高频追问

1. **Flink 的 keyBy 做什么？** 按 key 重分布记录，并让后续 keyed operator 使用按 key 隔离的 managed state。
2. **managed state 和普通成员变量的区别？** managed state 参与一致性快照、恢复、TTL 和 rescale；普通字段没有这些语义。
3. **AggregateFunction 为什么有 merge？** 会话窗口合并或局部 accumulator 合并时需要；即使当前 tumbling 路径不总触发，也必须给出正确代数语义。
4. **为什么精确 UV 很贵？** 每个 key/window 要保存所有不同 user ID，高基数和长窗口放大状态、checkpoint 与恢复成本。
5. **bounded DataStream 为什么不需要等待墙钟？** source 有终点，结束时最终 watermark 使窗口完成。
6. **BATCH 模式是否做 streaming checkpoint？** 本项目明确禁用；看代码分支，不能因为命令有 checkpoint 参数就断言开启。
7. **first-seen 和 latest 如何选？** 由业务契约和下游更新能力决定；latest 在无限流中通常需要版本状态和 changelog/upsert。
8. **DataStream 与 SQL 如何选择？** 常规 ETL/治理优先 SQL，复杂 state/timer/side output 使用 DataStream；实际系统可以组合。
9. **slot 等于 core 吗？** 不是严格等价；slot 是资源调度/共享边界，CPU 配额和 slot 配置需共同设计。

## 本章的生产边界

- FileSink 写本地 bind mount，不是多机可靠共享存储；
- 每次输出使用新目录，没有实现 catalog/table 的事务性 replace；
- exact distinct 使用 Java HashSet，生产高基数应评估 sketch、状态后端和误差预算；
- first-seen TTL 只在 streaming 模式启用，超出 TTL 的重复会被当成新记录；
- 本章没有故障注入、savepoint 升级、rescale 恢复或对象存储提交实验；
- SQL companion 的 malformed JSON 保留能力弱于 Java 主路径；
- 本地一个或两个 TaskManager 容器不能证明生产水平扩展。

## 完成与验收标准

只有同时做到以下事项，才算完成 Lab 05：

- `make flink-test` 为 `BUILD SUCCESS`；
- bounded Job 在 UI 中到达 FINISHED；
- 人工看到 metrics=321、quarantine=40、late=0；
- `make verify-flink ...` 返回 PASSED；
- 能画出两次 keyBy 及各自状态；
- 能解释 bounded 最终 watermark 与禁用 streaming checkpoint；
- 能解释 first-seen 为什么在当前数据上恰好与 latest reference 一致；
- 并行度 2 和 4 使用不同目录且都通过 verifier；
- 能说明 DataStream 和 SQL 的质量隔离差异；
- 完成至少一道 Java 编码题并让测试通过。

把 JAR、Job ID、parallelism/slots、三条输出流计数、verifier 和代码练习记录到 [实验报告模板](../../docs/LAB_REPORT_TEMPLATE.md)。结束时运行 `make flink-down`；输出会保留。下一步进入 [Lab 06](../06-flink-streaming/README.md)。
