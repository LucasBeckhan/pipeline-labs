# Lab 02：Spark 批处理按顺序学习指南

本实验不要从 `make spark-batch` 直接开始。正确顺序是：**先固定输入和正确答案，再预测四层数据量，然后运行 Spark，最后分别检查业务结果、物理计划和单元测试。**

目标不是只会写 `groupBy`，而是能够回答：一条原始记录经过 Bronze → Quarantine/Silver → Gold 后发生了什么；哪里会 shuffle；为什么结果可信；部署到生产还缺什么。

预计用时：第一次 2–3 小时；复习 45–60 分钟。前置：[Lab 01 数据契约](../01-contract/README.md)。

## 本章的学习目标、成果与前置知识

开始前只要求你完成 Lab 01，并知道 JSON 一行代表一条物理记录；**不要求你已经会 Spark**。遇到陌生 API 时，先根据本章的数据流图判断“这一行想把输入变成什么”，再查语法。

完成本章后，你应该能够：

1. 画出 Driver、Master、Worker、Executor 的关系，并指出代码实际运行在哪里；
2. 区分 DataFrame transformation、action、惰性执行和 lineage；
3. 实现并解释显式 schema、质量隔离、latest-ingest 去重和窗口聚合；
4. 从 physical plan 中识别 Filter、Window、Exchange、Aggregate 和 AQE；
5. 用样本、守恒关系、单元测试和独立 oracle 四类证据验证结果；
6. 说明 shuffle 分区、输出文件数和业务聚合组数为什么不是同一个概念。

本章标注约定：

- **【重点】** 是以后写 Pipeline 和参加面试都必须掌握的主线；
- **【难点】** 是最容易出现“代码能跑，但解释或结果不正确”的地方；
- **【生产边界】** 表示本地实验有意简化、上线前必须重新设计的部分。

本章最关键的四项内容是：

- **【重点】** 保留 raw JSON，再用显式 schema 解析并输出稳定错误码；
- **【难点】** `row_number()` + 明确排序表达的是 latest-ingest，`dropDuplicates()` 不能表达保留哪一版；
- **【难点】** 去重窗口和 Gold 聚合都会触发 shuffle，要能从 `Exchange` 找到证据；
- **【重点】** “作业成功”不等于“业务正确”，必须和独立 reference 对账。

## 先建立完整地图

数据变换链：

```text
8 个 JSONL 输入文件
        │ spark.read.text：每行先作为 value 字符串读取
        ▼
parse_and_validate
        │ 显式 schema、时间类型、errors 数组、保留 raw_json/source_file
        ▼
Bronze（所有物理记录）
        ├── errors 非空 ──► Quarantine（非法记录）
        └── errors 为空
                  │ enrich：收入、event_date
                  │ 按 event_id + ingest_ts 倒序取 row_number=1
                  ▼
             Silver（合法、latest-ingest 去重）
                  │ 5 分钟窗口 + region + category
                  ▼
             Gold（业务聚合指标）
```

运行进程：

```text
Mac 终端中的 make
        │ docker compose exec
        ▼
spark-client：运行 Python Driver / SparkSession
        │ 向 Master 申请资源
        ▼
spark-master：登记应用、分配 Worker
        │
        ▼
spark-worker：启动 Executor、执行 partitions/tasks
```

三个容器都通过 bind mount 看到仓库的 `/workspace`，所以输入和输出最终出现在 Mac 的 `data/`、`output/`。这只是本地教学结构；生产多机不能假设每个节点都能看到提交机本地目录。

## 初学者概念速查

| 概念 | 在本章中的含义 | 常见误解 |
|---|---|---|
| DataFrame | 一份带 schema 的分布式数据及其惰性计算计划 | 不是 Driver 内存中的普通 Python list |
| transformation | 返回新 DataFrame 的变换，如 `filter/groupBy/select` | 调用后通常还没有扫描全部数据 |
| action | 真正要求结果的操作，如 `count/write/show` | 一个脚本可能因为多个 action 重算同一 lineage |
| partition | 可由一个 task 处理的数据分片 | 不等于输入文件，也不等于业务分组 |
| shuffle | 数据跨 Executor/partition 重新分布 | 不是所有 transformation 都会 shuffle |
| lineage | 从 source 到当前 DataFrame 的计算依赖链 | DataFrame 变量本身通常没有保存完整结果 |
| physical plan | Spark 选择的实际执行算子图 | 不等于业务正确性证明 |
| AQE | 根据运行时统计调整物理计划 | 不会自动修复错误业务逻辑 |

## 全程只遵守三条规则

1. 所有 `make` 命令都在仓库根目录执行，不在 `~` 或 `labs/02-spark-batch` 中执行。
2. 每次改变输入参数后都重新运行 `make reference`，不能用旧答案验证新输入。
3. “容器正常”“Spark 作业成功”“业务结果正确”是三种不同证据，必须分别检查。

默认基线固定为 `EVENTS=2000 SEED=7 FILE_PARTITIONS=8 LATE_RATE=0`。只有使用这组参数时，本文列出的精确数字才成立。

## 第 0 步：确认位置和环境

### 执行

```bash
cd /path/to/pipline  # 替换成你电脑上的实际仓库路径
pwd
test -f Makefile && echo 'repository root OK'
make versions
make doctor
```

### 目的

- 防止在 `~` 目录运行 `make` 后出现 `No rule to make target`；
- 确认 Docker daemon、Compose、CPU/内存、端口和固定版本；
- 明确本实验使用 Spark 4.2.0、Python 3.11、JDK 17。

### 预期结果

- `pwd` 是你克隆这个仓库的实际绝对路径；
- `make versions` 包含 `SPARK_VERSION=4.2.0`；
- `make doctor` 以没有 `fail` 的检查结果结束。

### 如何分析

如果这里失败，先不要看 Spark 业务代码。环境层失败意味着作业还没有开始：

- `No rule to make target`：当前目录错误；
- `Cannot connect to the Docker daemon`：Docker Desktop 没启动或当前进程无权访问 socket；
- `auth.docker.io ... timeout`：镜像 registry 网络/代理问题，不能据此判断 Spark 代码错误；
- 端口冲突：检查已有课程容器，或按 [排错手册](../../docs/TROUBLESHOOTING.md)修改端口。

## 第 1 步：生成确定性输入

**【重点】先固定输入，否则后面的精确计数和性能比较都失去共同基线。**

### 执行

```bash
make generate-exact EVENTS=2000 SEED=7 FILE_PARTITIONS=8
python3 -m json.tool data/generated/_generation-manifest.json
find data/generated -maxdepth 1 -name '*.jsonl' -print | sort
wc -l data/generated/*.jsonl
```

### 目的

生成一份可重复的数据集。生成器会注入约 3% 重复记录和 2% 非法逻辑事件；`generate-exact` 强制 `LATE_RATE=0`，使三引擎的有界结果可以严格对账。

这个 Make 目标实际执行：

```text
generate-exact
  └── make generate LATE_RATE=0
        ├── build-common / prepare（镜像已存在时会复用缓存）
        └── common 容器运行 tools/generate_events.py
```

### 预期结果

生成 manifest 中应看到：

```text
logical_events   = 2000
physical_records = 2063
partitions       = 8
seed             = 7
late_rate        = 0.0
```

目录里有 8 个 `.jsonl` 文件和一个 `_generation-manifest.json`；`wc` 最后的总行数是 2,063。

### 如何分析

`logical_events=2000` 不是文件行数。生成器为一部分逻辑事件增加了重复物理行，所以 `physical_records=2063`。

`FILE_PARTITIONS=8` 只控制输入文件数量，不等于：

- Spark 最终一定有 8 个 task；
- shuffle 一定有 8 个有效分区；
- Gold 一定写出 8 个 Parquet 文件。

这些数字分别还会受到文件切分、`spark.sql.shuffle.partitions`、AQE 和写出分区影响。

## 第 2 步：先计算独立正确答案

**【重点】先有独立真值，再运行被测 Spark 实现。**

### 执行

```bash
make reference
python3 -c "import json; m=json.load(open('output/reference/manifest.json')); print({k:m[k] for k in ('physical_records','valid_records_before_dedup','invalid_records','valid_records_after_dedup')}); print('gold_groups=',len(m['metrics']),'gold_events=',sum(x['event_count'] for x in m['metrics']),'revenue_cents=',sum(x['gross_revenue_cents'] for x in m['metrics']))"
```

### 目的

用不依赖 Spark 的标准库实现建立 oracle（真值）。如果“被测 Spark 代码”和“正确答案”共用同一个转换函数，同一个 bug 可能在两边同时出现，测试仍然错误地通过。

### 预期结果

默认基线应为：

| 指标 | 数值 | 含义 |
|---|---:|---|
| physical_records | 2,063 | JSONL 物理行数 |
| invalid_records | 40 | 质量校验失败的物理行 |
| valid_records_before_dedup | 2,023 | 合法但尚未去重 |
| valid_records_after_dedup | 1,961 | 合法且按 latest-ingest 去重 |
| gold_groups | 321 | 5 分钟窗口 × 地区 × 品类组合数 |
| gold_events | 1,961 | Gold 的 `event_count` 总和 |
| revenue_cents | 12,920,301 | 所有 purchase 收入，单位为分 |

### 如何分析

先验证三个守恒关系：

```text
2063 = 2023 + 40                         输入 = 合法 + 非法
2023 - 1961 = 62                         去掉 62 条合法重复物理记录
sum(gold.event_count) = 1961             每条 Silver 记录进入一个窗口组
```

注意：总共增加了 63 条重复物理记录，但这里只去掉 62 条“合法重复”；有非法事件及其重复可能一起进入 Quarantine。不要用 `2063-2000` 直接断言 Silver 去重数。

## 第 3 步：运行前按调用顺序读代码

先读入口，不要从 `EVENT_SCHEMA` 第一行一路向下硬啃。

1. [batch_pipeline.py](../spark/batch_pipeline.py)：先读 `main()`，只回答输入从哪来、调用谁、写到哪、哪些语句触发执行。
2. [pipeline.py](../spark/pipeline.py)：按 `build_batch_tables()` → `parse_and_validate()` → `enrich()` 的调用关系阅读。
3. [test_spark_pipeline.py](../../tests/test_spark_pipeline.py)：用三条小数据确认质量、latest 去重和收入。
4. [inspect_batch.py](../spark/inspect_batch.py)：最后看它如何从已落盘结果建立证据。

运行前先把预测写在实验报告里：Bronze、Quarantine、Silver、Gold 各有多少行？哪两个步骤会出现 shuffle？如果预测错误，不要擦掉原答案，记录你混淆了哪个概念。

## 第 4 步：单独启动 Spark 集群

### 执行

```bash
make spark-up WORKERS=1
make status
```

然后打开 Spark Master UI：<http://localhost:18080>。

### 目的

把“集群能启动”和“业务作业能运行”分开验收。第一次执行还会构建 Spark 镜像；后续会复用镜像层。

`make spark-up WORKERS=1` 的主要调用链是：

```text
build-spark
  └── docker compose build spark-client
spark-up
  └── scripts/cluster-up.sh spark 1
        └── docker compose up --detach --wait --scale spark-worker=1
            spark-master spark-worker spark-client
```

### 预期结果

`make status` 中这三个服务应为 Up/Running：

- `spark-master`；
- 一个 `spark-worker`；
- `spark-client`。

Master UI 应显示一个 Worker，课程为该 Worker 配置 2 cores、2 GiB memory。此时可以没有正在运行的 Application，因为还没有提交业务作业。

### 如何分析

- Master 正常、Worker 未注册：优先看 `make logs-spark`，检查网络、内存和 worker 启动日志；
- 三个容器都正常但没有 Application：这是正常状态，不表示 Spark 没工作；
- UI 打不开而容器健康：检查 `SPARK_MASTER_UI_PORT` 和端口占用。

## 第 5 步：执行 Bronze → Silver → Gold

**【难点】这一条命令同时涉及容器、Spark 调度和业务转换，失败时必须先判断属于哪一层。**

### 执行

```bash
make spark-batch WORKERS=1
```

该目标会再次调用 `spark-up` 来确保集群存在，然后在 `spark-client` 中执行近似下面的命令：

```text
spark-submit --master spark://spark-master:7077 ...
  labs/spark/batch_pipeline.py
  --input /workspace/data/generated
  --output /workspace/output/spark/batch
  --shuffle-partitions 8
```

### 目的

真正提交分布式 Spark Application。Driver 在 `spark-client`，Executor 由 Worker 启动；Driver 读取输入、构建逻辑计划、请求资源并调度 task。

### 预期结果

日志中应出现以下核心计数，路径信息可以更长：

```text
bronze_rows=2063
quarantine_rows=40
silver_rows=1961
gold_rows=321
physical_plan_for_gold
```

随后会打印 Gold 的 formatted physical plan。输出目录包含四个 Parquet 数据集：

```text
output/spark/batch/bronze
output/spark/batch/quarantine
output/spark/batch/silver
output/spark/batch/gold
```

### 如何分析

| 输出层 | 应该检查什么 | 不能误解成什么 |
|---|---|---|
| Bronze | 2,063 行、显式字段、raw JSON、source、errors | 不一定等于所有公司的“原始不可变 Bronze”定义 |
| Quarantine | 40 行，每行至少一个稳定错误码 | 不是可以直接丢弃的数据；要可追溯和重放 |
| Silver | 1,961 行，每个 event_id 一行，purchase 收入已计算 | `dropDuplicates` 任取一行不等于 latest |
| Gold | 321 个组合，事件总数 1,961 | 行数不是输入数；一行代表一个聚合组 |

`tables[name].write...` 是 action，紧接着的 `tables[name].count()` 又是另一个 action。由于当前代码没有 cache，同一 lineage 可能被重复计算。课程这样写是为了把每层计数打印清楚；生产应根据复用次数、内存和重算成本决定 cache、落盘后读回或重构作业，不能无脑缓存所有层。

如果作业失败，只保留最早的真正异常，不要只复制最后的 `make: *** Error`：

- `ModuleNotFoundError: pyspark`：通常是错误地用宿主 Python 运行脚本；使用 Make 入口；
- 输入路径不存在：先完成第 1 步，并确认容器路径是 `/workspace/data/generated`；
- executor 无法连接 driver：检查 `spark.driver.host=spark-client` 和 Compose 网络；
- Java gateway/OOM：看最早 JVM 日志和 Docker 内存，不要先改业务代码。

## 第 6 步：用专门命令检查结果

### 执行

```bash
make spark-inspect
```

### 目的

把“看起来有几个 Parquet 文件”升级为可复核的业务证据。该命令读取已经落盘的四层结果，不修改它们。

### 预期结果

首先应看到一行：

```text
LAB02_SUMMARY {"duplicate_valid_records_removed": 62, "gold_event_count": 1961, "gold_groups": 321, "gold_revenue_cents": 12920301, "invalid_records": 40, "physical_records": 2063, "valid_records_after_dedup": 1961, "valid_records_before_dedup": 2023}
```

然后依次打印：

- `QUARANTINE_ERROR_COUNTS`：各错误码出现次数；
- `VALID_DUPLICATE_EVENT_IDS_BEFORE_DEDUP`：去重前的重复 event_id 样本；
- `PURCHASE_REVENUE_EXAMPLES_FROM_SILVER`：验证 `price_cents × quantity`；
- `FIRST_GOLD_GROUPS`：按窗口、地区、品类排序的前 10 个聚合组；
- 最后一行 `LAB02_CHECK PASSED`。

### 如何分析

看到 `PASSED` 后仍要人工抽查至少一条 purchase：例如价格 1,200 分、数量 2，收入应为 2,400 分。再选一个重复 event_id，比较两条记录的 `ingest_time`，确认 Silver 留下较晚版本。

如果 summary 计数正确但样本业务字段不合理，说明总量守恒不足以证明逐行语义正确；这正是还需要 verifier 和单元测试的原因。

## 第 7 步：严格对比独立 oracle

### 执行

```bash
make verify-spark
```

### 目的

逐项比较 Spark 结果与第 2 步的独立 reference。验证器不只比较总行数，还规范化并比较所有 Gold 指标行。

### 预期结果

```json
{"status": "PASSED", "engine": "spark", "checked": ["invalid_records", "metrics", "physical_records", "valid_records_after_dedup", "valid_records_before_dedup"]}
```

### 如何分析

验证失败时先检查 reference 和 Spark 是否来自同一批输入：

1. 是否在 Spark 运行后又重新生成了数据；
2. 是否改变 `EVENTS`/`SEED` 却没有重新运行 `make reference`；
3. 是否通过 `SPARK_BATCH_OUTPUT` 写到了另一个目录；
4. 第一处差异是计数还是某个 Gold group。

Verifier 证明的是当前小型确定数据集上的业务一致性，不证明 TB/PB 性能、生产事务发布或所有畸形 JSON 都已覆盖。

## 第 8 步：运行只属于 Lab 02 的小测试

### 执行

```bash
make spark-batch-test
```

### 目的

用 3 条手写输入快速定位转换逻辑，而不是每次都启动完整数据实验。这个目标只运行 `tests/test_spark_pipeline.py`；`make spark-test` 还会额外运行 Lab 11 的 Join 测试。

### 预期结果

```text
1 passed
```

### 如何分析测试

测试中的三条主要记录表达一个最小反例：

- `e1` 旧版本：1,000 × 2；
- `e1` 新版本：1,200 × 2，ingest_time 更晚；
- `bad`：非法 event_type。

因此 Quarantine 是 1 行，Silver 是 1 行，Gold 收入必须是 2,400，而不是 2,000、4,400 或 0。测试还验证非法时间在 Spark 4 ANSI mode 下进入 Quarantine，而不是使整个作业崩溃。

## 第 9 步：读懂 physical plan，而不是背算子名

**【难点】计划节点会随版本、统计信息和 AQE 改变；面试需要解释机制，而不是背某次运行的节点编号。**

`make spark-batch` 最后打印 `tables["gold"].explain(mode="formatted")`。从下向上找这些节点；Spark 版本和 AQE 可能改变具体编号与局部形态，不要背 plan ID。

| 计划线索 | 对应源码 | 需要解释的机制 |
|---|---|---|
| Scan / text | `spark.read.text(args.input)` | 输入文件被切成 partitions |
| Project / from_json | `parse_and_validate()` | 显式 schema、列裁剪和表达式计算 |
| Filter | 合法过滤、`row_number == 1` | 尽早减少后续数据量的意义 |
| Exchange + Sort + Window | 按 event_id 的 latest 去重 | 相同 key 必须重分布并按 ingest_ts 排序 |
| Exchange + HashAggregate | 5 分钟 + region + category | 聚合 key 相同的记录必须到同一分区 |
| 多阶段 Aggregate | `countDistinct(user_id)` | 精确 UV 比普通 count/sum 更昂贵 |
| AdaptiveSparkPlan | `spark.sql.adaptive.enabled=true` | 运行时统计可能合并/调整 shuffle 分区 |

至少指出两处潜在 shuffle：

1. `Window.partitionBy("event_id")` 的去重；
2. `groupBy(window, region, category)` 的 Gold 聚合。

`explain()` 只展示计划，本身不等于业务 action；本脚本此前的 write/count 已经执行过计划。

## 第 10 步：按知识点精读源码

**【重点】阅读顺序是“入口和生命周期 → 业务转换 → 测试反例 → 结果证据”，不要只逐行翻译语法。**

### `batch_pipeline.py`：作业生命周期

- `parse_args()`：把输入、输出和 shuffle 分区变成部署参数，而不是写死在业务函数里；
- `SparkSession.builder`：设置应用名、UTC session timezone、shuffle partitions 和 AQE；
- `spark.read.text()`：先保留原始字符串，避免 malformed JSON 在读取时无证据消失；
- `build_batch_tables(raw)`：业务变换与部署/写出解耦，便于单测复用；
- `write.mode("overwrite").parquet()`：每个层目录独立覆盖；四层不是一个原子事务；
- `try/finally spark.stop()`：异常时也释放 Driver 资源。

### `pipeline.py`：业务语义

- `EVENT_SCHEMA`：显式类型避免 schema inference 随样本变化；金额用整数分；
- `_reason()`：把布尔条件映射为稳定错误码；
- `from_json()`：解析结果放进 struct，再展开为业务列；
- `try_to_timestamp()`：非法时间返回 null，再产生错误码，适配 Spark 4 默认 ANSI mode；
- `F.array + F.filter`：一行可以同时保存多个错误，而不是只报告第一个；这里的 lambda 是 Spark 高阶列函数，不是把每行送进 Python UDF；
- `enrich()`：只让 purchase 产生收入，并用内建表达式避免 Python UDF 序列化；
- `row_number()`：明确选择 ingest_time 最新记录；`dropDuplicates(["event_id"])` 不能表达保留哪条；
- `F.window("event_ts", "5 minutes")`：按事件时间建立 5 分钟窗口；
- `countDistinct(user_id)`：计算精确 UV，有额外 shuffle/state 成本；
- 返回字典：每层是一个惰性 DataFrame 计划，直到 action 才执行。

### 当前实现必须主动说明的边界

下面均属于 **【生产边界】**：

- ingest_time 完全相同时没有第二排序键，latest 选择可能不稳定；真实 CDC 应使用业务版本、source offset/sequence 等稳定规则；
- 四个目录逐个 overwrite，中途失败可能留下新旧层混合，不是事务性多表发布；
- 本地 bind mount 不等于多机共享存储；
- 精确 UV 在超大基数下成本高，需要根据业务误差预算考虑 sketch；
- 小数据正确不代表生产资源、倾斜、spill 和对象存储提交已经验证。

## 第 11 步：只改 shuffle 分区，观察“性能参数不应改变业务结果”

### 执行第一组

```bash
make spark-batch SPARK_SHUFFLE_PARTITIONS=2
make spark-inspect
make verify-spark
find output/spark/batch/gold -name '*.parquet' | wc -l
```

### 执行第二组

```bash
make spark-batch SPARK_SHUFFLE_PARTITIONS=8
make spark-inspect
make verify-spark
find output/spark/batch/gold -name '*.parquet' | wc -l
```

### 目的与分析

两组的业务计数、收入和 verifier 都必须相同；task 数、Exchange 的 partition 参数和实际输出文件数则可能不同。因为启用了 AQE，即使配置为 8，Spark 也可能在运行时合并小 shuffle partitions，所以不要把输出文件数机械等同于配置值。

本地 2,063 行数据不能用于判断“2 还是 8 更快”。这一步学习的是控制变量和证据类型，不是做性能排行榜。

## 第 12 步：换数据重跑，证明代码没有背答案

### 执行

```bash
make generate-exact EVENTS=100 SEED=19 FILE_PARTITIONS=3
make reference
make spark-batch SPARK_SHUFFLE_PARTITIONS=2
make spark-inspect
make verify-spark
```

### 目的与预期

新的精确计数会改变，因此不要套用 2,063/40/1,961/321；以新 reference 为准。最后仍应得到：

```text
LAB02_CHECK PASSED
status: PASSED
```

这一步比重复跑同一份数据更能证明 Pipeline 使用了契约，而不是偶然匹配一组常量。

完成后恢复课程统一基线，方便后续 Lab 03/Flink/Ray 共用输入：

```bash
make generate-exact EVENTS=2000 SEED=7 FILE_PARTITIONS=8
make reference
make spark-batch SPARK_SHUFFLE_PARTITIONS=8
make verify-spark
```

## 第 13 步：可选编码题——增加每日地区收入表

先只看题目：请从 `silver` 生成按 `event_date, region` 聚合的 `daily_region` 表，至少包含事件数和总收入；然后补上写出和测试。自己尝试 20 分钟后，再用下面的代码对照。不要从 Gold 反推，因为 Gold 已丢失单条事件粒度。

不要直接在 Gold 上重新推导原始业务。应从已经清洗、去重、增强的 `silver` 构建：

```python
daily_region = (
    silver.groupBy("event_date", "region")
    .agg(
        F.count("*").alias("event_count"),
        F.sum("revenue_cents").alias("gross_revenue_cents"),
    )
)
```

你还需要同步完成三处改动：

1. 在 `build_batch_tables()` 返回字典中加入 `"daily_region"`；
2. 在 `batch_pipeline.py` 写出循环中加入 `daily_region`；
3. 在测试里验证行数、事件总数和收入总数，而不是只验证“目录存在”。

默认基线预期有 5 个 `(event_date, region)` 组合：跨 UTC 午夜的 1 条事件属于 2025-12-31/ap-east，其余四个地区属于 2026-01-01。所有组的 `event_count` 仍合计 1,961，收入仍合计 12,920,301 分。

完成后运行：

```bash
make spark-batch-test
make spark-batch
make verify-spark
```

原 verifier 暂时不会检查新增表，所以新增表的断言必须进入测试或扩展 verifier；“原 verifier 仍通过”不能证明新需求正确。

## 第 13A 步：再做三道先题目、后答案的实操题

### 题目 1：自己统计每种错误码出现次数

在 `make spark-shell` 中读取 Quarantine。注意 `errors` 是数组，一条记录可能贡献多个错误码；请得到 `error_code, count` 两列并按数量倒序显示。

### 题目 2：证明 latest-ingest 不能换成任意去重

阅读 [test_spark_pipeline.py](../../tests/test_spark_pipeline.py)，先把 latest window 逻辑在纸上临时替换成 `dropDuplicates(["event_id"])`。预测测试是否能稳定保证收入为 2,400，并解释原因。无需真的破坏主代码。

### 题目 3：解释窄依赖和宽依赖

从 `parse_and_validate → filter → enrich → latest window → Gold groupBy` 中找出可以在原 partition 内完成的步骤，以及需要重分布数据的步骤。最后用 formatted physical plan 验证。

<details><summary>参考答案（完成后再展开）</summary>

题目 1：

```python
from pyspark.sql import functions as F

quarantine = spark.read.parquet('/workspace/output/spark/batch/quarantine')
(
    quarantine
    .select(F.explode('errors').alias('error_code'))
    .groupBy('error_code')
    .count()
    .orderBy(F.desc('count'), 'error_code')
    .show(truncate=False)
)
```

关键点是 `explode`：先把一行中的错误码数组展开为多行，再分组计数。因此各错误码 count 的总和可能大于 Quarantine 行数。

题目 2：不能稳定保证。`dropDuplicates(["event_id"])` 只声明 key 唯一，没有声明保留较早还是较晚版本；重分区、输入顺序或执行计划变化后结果可能改变。业务需要的是 `Window.partitionBy("event_id").orderBy(ingest_ts.desc(), 稳定第二排序键)`。

题目 3：解析、列计算、filter 通常属于窄依赖，可以在当前 partition 内流水执行；按 `event_id` 的 Window 和按窗口/地区/品类的 groupBy 需要相同 key 汇聚，是宽依赖，对应 physical plan 中的 `Exchange`。具体计划可能还包含精确 distinct 的额外聚合阶段。

</details>

退出交互 shell：

```python
exit()
```

## 第 14 步：结束与保留证据

### 执行

```bash
make spark-down
make status
```

### 结果

Spark 的 client/master/worker 容器会停止并移除；以下内容会保留：

- `data/generated` 输入；
- `output/reference/manifest.json`；
- `output/spark/batch` Parquet 结果；
- 本机依赖缓存。

`spark-down` 不是清空实验。不要为了“重来”手工递归删除不确定的目录。

## 完成与验收标准

只有同时做到以下事项，才把 Lab 02 标记为“完成”：

- 能画出 Host → Driver → Master → Worker/Executor；
- 能解释 Bronze 2,063、Quarantine 40、Silver 1,961、Gold 321；
- 能说明为什么合法重复删除数是 62，而不是直接用 63；
- 能从 physical plan 找到去重和聚合的 Exchange；
- 能解释 transformation、action、惰性执行与重复计算；
- `make spark-inspect` 和 `make verify-spark` 通过；
- `make spark-batch-test` 通过；
- 换一组 seed 后仍能以新 reference 通过；
- 能说出 overwrite 非原子、同 ingest_time 平局、精确 UV 和本地存储四个生产边界。

建议把命令、预测、实际数字、第一处错误和 physical plan 证据填入 [实验报告模板](../../docs/LAB_REPORT_TEMPLATE.md)。

## 常见错误速查

| 现象 | 先检查 | 原因分类 |
|---|---|---|
| Master UI 能开但没有 Worker | `make status`、`make logs-spark` | 集群层 |
| 容器健康但没有 Application | 是否已经执行 `make spark-batch` | 可能完全正常 |
| `ModuleNotFoundError: pyspark` | 是否误用宿主 `python3` 启动作业 | 运行入口 |
| 找不到 `/workspace/data/generated` | 是否先生成数据、bind mount 是否存在 | 输入/路径 |
| 数字和本文不同 | generation manifest 的参数与 seed | 输入基线 |
| verifier 失败 | reference 与 Spark 是否来自同一批输入 | 正确性 |
| 输出文件数不是 8 | AQE、空分区、写出分区 | 不等于业务错误 |
| OOM 或 Java gateway 退出 | 第一条 JVM/Executor 异常、Docker 内存 | 资源层 |

## 90 秒面试回答模板

“我先用固定 seed 生成 2,063 条物理记录，并用独立 Python oracle 定义正确结果。Spark 从文本读取以保留 malformed payload，通过显式 schema 和 errors 数组把 40 条非法记录隔离；对 2,023 条合法记录按 event_id 分区、ingest_time 倒序用 row_number 取最新版本，得到 1,961 条 Silver。然后按 5 分钟事件时间窗口、地区和品类聚合成 321 组，事件数守恒、总收入为 12,920,301 分，并逐行与 oracle 对账。物理计划里 latest window 和 Gold groupBy 都有 Exchange。最后我改变 shuffle 分区和输入 seed，业务结果仍通过。当前边界是本地单 Worker、目录分层非事务发布，未证明 TB/PB 性能和多机共享存储。”

下一步建议先做 [Lab 11 Spark Join](../11-spark-join/README.md)，再做 [Lab 04 Spark 性能](../04-spark-performance/README.md)，最后进入 [Lab 03 Structured Streaming](../03-spark-streaming/README.md)。
