# Lab 11：Join 后收入为什么多了？——正确性先于调优

> 预计用时：90–120 分钟。请在包含 `Makefile` 的仓库根目录执行命令。

## 1. 本实验在课程中的位置

Lab 02 已经让你跑通 Spark 批处理，Lab 04 讨论了 shuffle 和数据倾斜。本实验把二者连接起来：先证明 Join 的**业务基数正确**，再谈 BroadcastHashJoin、SortMergeJoin 或 AQE。

生产事故中，“Join 很慢”和“Join 把金额算大”经常同时出现。后者更危险，因为任务可能成功、表也能产出，但数据已经错了。完成本实验后进入 [Lab 12](../12-production-correctness/README.md)，继续学习重试和 CDC 正确性。

## 2. 前置知识、资源与文件地图

开始前应完成：

- [Lab 02](../02-spark-batch/README.md)：知道 DataFrame transformation、action 和 `explain`；
- 建议完成 [Lab 04](../04-spark-performance/README.md)：知道 shuffle、分区和倾斜；
- Docker Desktop 已启动，`make doctor` 没有阻断性错误；第一次构建镜像需要能访问 Docker Hub。

| 文件 | 作用 | 建议何时读 |
|---|---|---|
| [join_lab.py](../spark/join_lab.py) | 构造事实表和重复维表、演示错误 Join、修复并比较物理策略 | 运行前先读 `exercise`，运行后再完整读 |
| [test_spark_join.py](../../tests/test_spark_join.py) | 验证 Join 的业务约束 | 看懂程序后读 |
| [Makefile](../../Makefile) | `spark-join`、`spark-test`、`spark-down` 的真实命令 | 命令行为不清楚时读 |

## 3. 学习目标

完成后，你应能：

1. 用“左表一行在右表最多匹配几行”判断 Join 是否会放大；
2. 区分**维表重复造成的正确性问题**与**热 key 造成的性能倾斜**；
3. 用 Window 按明确版本规则选最新维度，而不是随意 `dropDuplicates`；
4. 从 formatted plan 中找到 Join、Exchange、Sort 和 Broadcast；
5. 解释为什么行数、总金额相等仍不足以证明两份结果逐行相同；
6. 给出生产 Join 事故的证据链、修复和回归验收。

> **【重点】** Join 策略只决定“怎样算”，维表唯一性决定“算什么”。`broadcast` 不能修复一键多行。
>
> **【难点】** `left join` 只保证左侧没有匹配时仍保留，并不保证左侧每行只出现一次。右侧一个 key 有 N 行，左侧对应行就会复制 N 次。

## 4. 实验数据与手算

程序生成两张表：

- 事实表 `facts`：10,000 个订单，每单 100 分，`product_id` 为 0–9，均匀分布；
- 维表 `dimension`：每个商品原有 version=1 一行；商品 0 又有 version=2 一行，旧行没有删除。

业务要求是“按商品**最新分类**汇总当前订单”，不是“保留所有历史版本”，也不是“按交易时点查历史维度”。运行前先推导：

1. 商品 0 的事实行数：`10000 / 10 = 1000`；
2. 商品 0 每行匹配两条维度，因此额外产生 1000 行；
3. 错误 Join 行数：`10000 + 1000 = 11000`；
4. 错误收入：`11000 × 100 = 1100000` 分；
5. 正确 Join 应仍为 10,000 行、1,000,000 分。

不要跳过手算。它是判断程序结果是否可信的独立 oracle。

## 5. 按顺序完成实验

### 第 0 步：确认目录和环境

```bash
cd /path/to/pipline  # 替换成你电脑上的实际仓库路径
pwd
make doctor
make versions
```

目的：确保 `make` 读取项目根目录的 Makefile，并确认 Docker、Compose、端口和固定版本。

预期：`pwd` 末尾是 `/pipline`；`make doctor` 展示 Docker/Compose 与资源检查；`make versions` 显示课程固定版本。

分析：若出现 `No rule to make target`，通常是在 `~` 而非项目根目录执行；若 Docker daemon 不可用，先启动 Docker Desktop；若拉取镜像时访问 `auth.docker.io` 超时，实验代码尚未执行，应先处理 Docker Desktop 代理/网络。

### 第 1 步：只读源码，先找业务不变量

```bash
nl -ba labs/spark/join_lab.py
```

目的：在看运行结果前，找到输入构造、错误 Join、修复规则和断言。

预期结构：

```text
latest_dimension(...)  -> 验证版本唯一并按 version 选最新
totals(...)            -> 触发 action，计算行数和金额
exercise(...)          -> 构造数据、错误 Join、两种正确 Join、结果对账
main()                 -> 建 SparkSession、关闭 AQE/自动广播、解析 --rows
```

分析：把每个 `assert` 翻译成一句业务规则。特别注意 `facts.join(dimension, ..., "left")` 没有先让右表每个 `product_id` 唯一。

### 第 2 步：运行 Join 实验

```bash
make spark-join
```

目的：构建/启动 Spark standalone 容器，再由 `spark-client` 执行 `labs/spark/join_lab.py`。

依赖链：

```text
spark-join
└── spark-up
    └── build-spark
        └── prepare
```

第一次运行可能先创建目录、构建镜像、启动 master/worker/client，最后才提交代码。

预期末尾 JSON：

```json
{
  "fact": {"rows": 10000, "cents": 1000000},
  "broken_join": {"rows": 11000, "cents": 1100000},
  "sort_merge": {"rows": 10000, "cents": 1000000},
  "broadcast": {"rows": 10000, "cents": 1000000},
  "row_level_equal": true
}
```

你还会看到两段 physical plan。日志顺序可能夹杂 Spark INFO/WARN，以最后 JSON 与退出码为准。以上是代码定义的预期，不应在没有实际运行时写成“本机已验证”。

分析：

1. `broken_join.rows - fact.rows = 1000`，恰好等于商品 0 的事实行数；
2. `sort_merge` 与 `broadcast` 都回到业务基线，证明先去重再换执行策略；
3. `row_level_equal=true` 来自双向 `exceptAll`，比较的是多重集合；
4. 若断言失败，先读第一条 Python stack trace，不要先调 executor 内存。

### 第 3 步：读物理计划

在刚才输出中寻找：

```text
SortMergeJoin
BroadcastHashJoin
Exchange
Sort
BroadcastExchange
```

目的：把逻辑 Join 与实际执行代价对应起来。

分析方法：

- sort-merge 候选计划通常让两侧按 Join key 重分区并排序；
- broadcast 候选计划把小维表广播到执行端，事实表可避免按 Join key 的大规模 shuffle；
- `latest_dimension` 自己使用 Window，仍可能有 Exchange/Sort；
- 代码关闭 AQE 和自动 broadcast，并显式加 hint，是为了稳定教学对照，**不是生产默认配置建议**；
- hint 是建议，真正使用哪种策略仍以物理计划为准。

> **【难点】** “BroadcastHashJoin 更快”不是无条件结论。小数据会被启动、JIT 和缓存噪声支配；维表磁盘压缩大小也不等于构建 hash table 后的内存。

### 第 4 步：运行自动化测试

```bash
make spark-test
```

目的：在隔离的本地 Spark 模式中运行 `tests/test_spark_pipeline.py` 与 `tests/test_spark_join.py`，验证正常路径和反例。

预期：pytest 最终显示测试通过；测试数可能随课程增加而变化，不要死记数量。

分析：`AssertionError` 要看失败测试名和最小反例；`ModuleNotFoundError`、Java gateway 或镜像拉取失败通常是环境问题。“脚本跑通”和“测试通过”都需要，但都不能替代生产数据质量监控。

### 第 5 步：按调用链精读代码

1. `main()`：参数边界、SparkSession 配置和 `finally: spark.stop()`；
2. `exercise()` 输入构造：每列类型、分布和业务真值；
3. `wrong = ...` 与第一个断言：错误怎样被制造；
4. `latest_dimension()`：先验证 `(product_id, version)` 唯一，再按 version 降序取 `row_number=1`；
5. `merged` / `broadcasted`：同一正确结果的两种物理策略；
6. `totals()`：`agg(...).first()` 为什么触发 action；
7. 双向 `exceptAll`：为什么保留重复次数的逐行对账更严格；
8. [test_spark_join.py](../../tests/test_spark_join.py)：测试如何覆盖边界和重复版本。

## 6. 核心概念讲解

### 6.1 Join 基数

若左表某 key 有 `L` 行、右表同 key 有 `R` 行，inner join 对该 key 产生 `L × R` 行。left join 在 `R=0` 时产生 `L` 行，在 `R>0` 时同样产生 `L × R` 行。因此 left join 不等于“一行进、一行出”。

### 6.2 业务去重与物理优化

```text
每个 product_id 应选哪个版本？
    ↓
形成每 key 唯一的 latest_dimension
    ↓
再选择 sort-merge / broadcast / AQE
```

把顺序倒过来会得到“更快地算错”。

### 6.3 为什么不用 `dropDuplicates(["product_id"])`

它只表达“保留某一行”，没有表达“version 最大”。分区、计划或文件顺序变化后，被留下的可能是旧分类。Window 的 order 和 tie-break 才是完整规则。

### 6.4 为什么不能只比较 count/sum

结果 A 少一笔 100 分订单，同时多另一笔 100 分记录，count 和 sum 都可能相等。双向 `exceptAll` 保留重复次数，可以发现这种抵消。

## 7. 动手练习：先做题，再展开提示

### 练习 1：改变规模但保持分布

```bash
docker compose --env-file versions.env --file compose.yaml --profile spark exec -T spark-client \
  spark-submit --master spark://spark-master:7077 \
  --conf spark.driver.host=spark-client \
  --conf spark.driver.bindAddress=0.0.0.0 \
  labs/spark/join_lab.py --rows 1000
```

先预测错误/正确的行数与金额，再对照输出。

<details><summary>提示与参考结果</summary>

商品 0 有 100 行，所以错误结果 1,100 行、110,000 分；正确结果 1,000 行、100,000 分。

</details>

### 练习 2：让商品 0 占事实表的 90%

临时修改事实数据分布，先推导再运行。回答：结果放大与 task 长尾分别由什么证据证明？完成后恢复修改并重新跑 `make spark-test`。

<details><summary>答题要点</summary>

- 右表 product 0 有两个版本，证明正确性放大；
- 某 shuffle 分区远大于其他分区、单 task 长尾，证明热 key 倾斜；
- 二者可同时存在，但修复分别是维度唯一化与倾斜治理。

</details>

### 练习 3：故意改成 `dropDuplicates`

把最新维度选择临时改为随意去重，并补断言：商品 0 必须是 `new-0`。解释为什么“这次刚好通过”仍不构成正确性证明。

<details><summary>答题要点</summary>

无排序的去重没有指定保留 old 还是 new；稳定通过可能只是当前输入顺序固定。测试必须验证业务值，而非只看行数和金额。

</details>

### 练习 4：加入未知商品

给事实表加入维表不存在的商品，比较 inner 与 left join，设计 `unknown` 分类和未匹配率指标。不要直接删除旧断言，应重新定义新业务基线。

<details><summary>答题要点</summary>

inner join 会丢事实；left join 保留事实但维度列为 null。生产应同时监控事实行数守恒与维度未匹配率。

</details>

## 8. 生产常见问题与排障顺序

| 现象 | 优先证据 | 常见根因 | 修复与验收 |
|---|---|---|---|
| Join 后 count/sum 增大 | 左右 key 频次、Join 前后行数 | 维表一键多行、SCD 历史未按时点过滤 | 修复业务选择规则；逐行对账 |
| 最后少量 task 很慢 | task shuffle read、spill、key 分布 | 热 key、分区不均 | AQE skew、拆热点、预聚合或有证明的 salting；结果仍须对账 |
| 广播后 executor OOM | 广播解码后大小、executor 峰值 | 只看压缩文件大小 | 降广播规模/改 sort-merge/合理内存；看峰值与失败率 |
| hint 写了却不是预期 Join | formatted plan、统计、AQE 最终计划 | hint 不适用或被重写 | 以实际执行计划为证据 |
| 金额没变但分类错 | 按主键抽样、双向多重集合差异 | 随意去重、tie-break 不完整 | 明确版本/并列规则，增加反例测试 |

推荐顺序：**业务真值 → Join 基数 → key 分布 → 计划与 task 指标 → 参数/资源优化**。

## 9. 面试高频题与参考答题要点

<details><summary>为什么不能用 SUM(DISTINCT amount) 修复重复？</summary>

金额不是订单身份。两个合法订单可金额相同，`DISTINCT amount` 会误删。应按业务主键与版本修复 Join/去重契约。

</details>

<details><summary>Broadcast Join 与 Sort-Merge Join 如何选择？</summary>

先保证业务结果相同。维表可安全装入每个 executor、统计可靠且超时风险可控时，broadcast 可避免大表 shuffle；否则 sort-merge 更稳健。应提解码后内存、并发、AQE 和实际计划。

</details>

<details><summary>如果要求“交易发生时的分类”怎么办？</summary>

latest-row 已不正确。需要 SCD2 有效区间或 temporal/as-of join，以事实 `event_time` 匹配 `[valid_from, valid_to)`，并检查区间重叠、缺口、迟到修订和时区。

</details>

<details><summary>数据倾斜与 Join 放大有什么区别？</summary>

倾斜是数据集中到少数分区，表现为 task 长尾/大 spill；放大是多对多基数导致业务行数和指标错误。两者可能并存，但修复不同。

</details>

<details><summary>为什么一个 100 MB 文件仍可能不适合广播？</summary>

压缩大小不等于解码后的行/hash table 占用；还要考虑每 executor 一份、并发 task、缓存、GC 和超时。用统计和内存预算决定，并在计划与指标中验证。

</details>

## 10. 验收清单

- [ ] 运行前算出 11,000 行和 1,100,000 分；
- [ ] 实际执行 `make spark-join`，保存最后 JSON；
- [ ] 在两份计划中指出 Join、Exchange、Sort/BroadcastExchange；
- [ ] 解释 `latest_dimension` 的唯一性检查和排序规则；
- [ ] 解释双向 `exceptAll` 为什么比 count/sum 更严格；
- [ ] `make spark-test` 通过；
- [ ] 完成至少两个反例，并恢复代码后再次测试；
- [ ] 两分钟内回答“left join 为什么仍会放大”。

## 11. 清理

```bash
make spark-down
```

作用：停止并删除本课程的 Spark client/worker/master 容器，不删除源码、生成数据和课程输出。若接下来马上做其他 Spark Lab，可以暂不清理。
