# Lab 15 答案与原理

请在个人实现至少尝试一遍、保存第一次失败信息后再阅读。本页解释参考实现为什么成立；完整可运行代码在：

- [Spark 参考实现](../spark/solutions/operator_solutions.py)
- [Flink 参考实现](../flink/src/main/java/com/example/pipeline/exercises/FlinkOperatorSolutions.java)

先分别运行答案自检：

```bash
make spark-operator-answer
make flink-operator-answer
```

## 怎样使用这份答案

不要逐行抄写。每题按以下四步对照：

1. 先把自己的函数输入 schema、输出 schema 和行数写出来；
2. 对照测试断言，判断是业务结果错误还是类型/列契约错误；
3. 对照参考实现，标出 shuffle、排序、keyed state 和窗口的位置；
4. 用一个反例证明“更短的写法”是否真的等价。

快速契约：

| 题 | 输入 → 输出 | 基数/时机 | 主要代价 |
|---|---|---|---|
| Spark 1 | raw text → valid parsed rows | 8 → 7 | JSON 解析 |
| Spark 2 | valid rows → latest rows | 7 → 6 | Exchange + sort |
| Spark 3 | events → purchase revenue | 6 → 4 | 窄变换、列计算 |
| Spark 4 | events → grouped metrics | 6 → 5 组 | shuffle + distinct 聚合 |
| Spark 5 | metrics → regional Top-N | 每区最多 N | 分区排序/window |
| Spark 6 | events + dimension → enriched events | 事实行数守恒 | 维表去重、broadcast |
| Flink 1 | raw → valid Event | 每条 0/1 出 | 解析、错误分流 |
| Flink 2 | Event → purchase | 每条 0/1 出 | 谓词 |
| Flink 3 | purchase → region running total | 每条 purchase 产生更新 | keyBy + keyed reduce state |
| Flink 4 | Event → first-seen Event | 重复为 0，首次为 1 | keyed ValueState |
| Flink 5 | Event → window metric | watermark 触发窗口输出 | window state + 精确 UV |
| Flink 6 | 两个同类型流 → 一个流 | 所有输入都保留 | 合流，不做 key 匹配 |

## Spark 答案

### 1. 解析与过滤

参考实现复用 `parse_and_validate(raw_lines)`，再以 `size(errors) == 0` 过滤。DataFrame filter 遇到 false 或 null 都不会保留该行，所以校验函数必须保证 errors 数组语义明确。保留 raw_json/source_file 是为了让错误可追溯。

面试边界：直接 `spark.read.json` 可能让 malformed payload 的保留与错误原因不够明确；schema inference 还会随样本变化。生产通常显式 schema，并为无法解析的数据保留原文和来源。

### 2. latest-ingest 去重

答案按 `event_id` 建 Window，按 `ingest_ts DESC, event_ts DESC, product_id ASC` 排序，取 `row_number=1`。后两个字段是平局规则；没有稳定 tie-break 时，相同 ingest_ts 的选择可能随分区/运行变化。

这里通常发生 Exchange 和分区内 Sort。`dropDuplicates(["event_id"])` 只表达任取一条，不能替代 latest。

### 3. purchase 收入

先 filter purchase，再用 Column 乘法计算整数分，最后 select 输出契约。Spark 内建表达式能进入 Catalyst 计划，通常比逐行 Python UDF 少序列化边界，也更容易优化。

先 select 掉计算所需列会失败；`withColumn` 同名会替换列；金额使用整数分避免二进制浮点误差。

### 4. region/category 指标

先用 `when/otherwise` 让 purchase 贡献收入、view/cart 贡献 0，然后 groupBy 聚合 count、countDistinct 和 sum。不能先过滤 purchase 再计算所有事件的 event_count，否则浏览和加购会消失。

groupBy 产生按 key 重分布；精确 countDistinct 通常还有额外聚合阶段。超大用户基数应根据误差预算考虑近似 sketch，而不是悄悄替换指标含义。

### 5. 每地区 Top-N

答案以 region 分区，按收入倒序、category 升序，再取 `row_number <= limit`。升序 category 让收入相等时结果仍稳定。

- `row_number`：每行唯一序号，恰好 N 行；
- `rank`：并列共享名次并跳号，可能超过/少于直觉中的 N；
- `dense_rank`：并列共享名次但不跳号，Top-N 可能返回超过 N 行。

### 6. 最新维表 Join

先在维表内部按 product_id 选 latest，再 broadcast 后 left join。去重负责业务基数，broadcast 只改变执行策略；如果右表一键两行，广播照样把事实表放大。

left join 保留没有维度匹配的事实，因此 p3 的 brand 为 null。生产要监控未匹配率，并根据维表压缩后大小、解码内存和 executor 余量决定是否广播。

## Flink 答案

### 1. flatMap 解析

一个 raw string 可能输出一个合法 Event，也可能输出零个，所以使用 flatMap。参考函数调用 `EventParser.parse`，只 collect 合法事件。

教学题为了聚焦算子而丢弃非法结果；完整 Pipeline 应像 `ParseAndValidateFunction` 一样把 Quarantine 发到 side output，不能静默吞掉。

### 2. filter purchase

filter 的输入输出类型都为 Event，只改变记录基数。谓词中的异常会使 task 失败并按重启策略重试，因此解析/业务异常是否隔离必须显式设计。

### 3. map + keyBy + reduce

map 把 Event 变成 `(region, revenue)`，keyBy 让同一 region 路由到同一逻辑 key，reduce 保存并更新每个 key 的累计值。

在 Streaming 模式下 reduce 会产生 running updates，不只是作业结束时的一张最终表。下游若把每次完整累计值继续 sum，会重复计算；需要明确 append/upsert/changelog 语义。

### 4. keyed state first-seen

答案先按 eventId keyBy，再使用 ValueState 记录是否见过。只有第一次到达时输出。状态属于 key 和 operator 实例，并通过 checkpoint 参与恢复；它不是普通 Java 全局 Map。

课程练习关闭 TTL；持续流中开启 processing-time TTL 后，超时重放会再次被视为新事件。这与业务事件时间窗口不是同一个时钟。

### 5. watermark + window + aggregate

先分配 event timestamp 与 watermark，再按 region/category keyBy，进入 5 分钟事件时间窗口。`MetricAggregateFunction` 增量维护 count、收入和用户集合，`AddWindowMetadataFunction` 在触发时补窗口边界与 key。

watermark 是系统对事件时间进度的估计，不是当前墙上时钟。精确用户集合会随窗口基数增长；大状态还会放大 checkpoint 和恢复时间。

### 6. union

union 合并相同类型的多个流，不按 key 匹配，也不把左右记录拼成一行。它与 join 完全不同；如果要处理不同类型并共享状态，通常考虑 connect；如果要按时间和 key 关联，才考虑 interval/window join 等。

## 两个引擎答案为什么故意不同

Spark 题的 e1 选择 ingest_time 更晚的修正记录，收入为 2,400；Flink 状态题保留第一条到达记录，收入为 2,000。因此总收入分别为 6,400 和 6,000。

这不是“Flink 算错了”，而是两道题采用了不同去重契约。要让持续流支持 latest/CDC，不能简单丢弃后续同 key 事件；需要版本状态、旧值撤回/更新、下游 upsert 或 changelog，以及乱序版本冲突规则。

## 答案验收方式

正确答案不只看测试绿灯。逐题对照：

1. 小数据结果是否正确；
2. 输入/输出类型和基数是否符合契约；
3. 是否引入不必要的 driver collect、Python UDF 或全局状态；
4. shuffle/state 的位置是否能从计划或拓扑证明；
5. tie、null、重复维表、迟到和重启时是否仍有定义；
6. 数据量放大后，内存、网络和 checkpoint 代价在哪里。

## 常见“能过小样本但不合格”的写法

| 写法 | 问题 | 应怎样改 |
|---|---|---|
| Spark `collect()` 后用 Python dict 去重 | 把全部数据拉到 driver，失去分布式执行 | Window/aggregate 在 executor 侧完成 |
| `dropDuplicates(event_id)` 代替 latest | 没有指定保留哪个版本 | 用业务 version/time + 稳定 tie-break |
| Join 前不检查维表 key | broadcast 仍会放大事实 | 先按业务规则唯一化并做基数断言 |
| 指标先过滤 purchase | view/cart 的 event_count 被删 | 所有事件参与 count，条件计算收入 |
| Flink 用普通全局 `HashSet` 去重 | 不按 key 分区、不参与一致恢复，扩并行度会错 | keyBy 后使用托管 keyed state |
| 把 running total 当增量再 sum | 每次累计值被重复累计 | 下游使用 upsert/changelog 或改成 delta 契约 |
| 无 watermark 就等待 event-time window | 窗口不会按预期推进 | 分配 timestamp/watermark，并处理 idle source |
| 精确 UV Set 无容量边界 | state/checkpoint 随基数膨胀 | 定义窗口/TTL/容量，按误差预算选近似算法 |

最后把答案文件关掉，任选一题从空白重新写一次并口头解释。只有离开参考实现仍能完成，才算真正掌握。
