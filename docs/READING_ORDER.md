# 文件夹与文档阅读顺序

第一次打开仓库，只按这一页走即可。**不要按文件夹名称逐个读完，也不要先把所有理论文档读完才运行代码。**

编号是实验索引，不是严格的先修顺序：Lab 11 紧接 Spark 批处理，Lab 12 可提前练通用正确性，Lab 10 综合项目放最后。这里按“基础 → 正确性 → 三引擎 → 排障 → 综合面试”排列。

## 1. 先读这几份文档（约 30–45 分钟）

1. [根 README](../README.md)：只看总览、选型表、运行入口和验收状态，先知道仓库解决什么问题。
2. [初学者使用手册](BEGINNER_GUIDE.md)：第一次接触本项目时完整读一遍，理解命令、证据层次、源码阅读和验收方法。
3. [面试学习路线](INTERVIEW_PATH.md)：看学习闭环、能力层级和每章必须提交的证据；具体逐文件顺序以本页为准。
4. [学习验收](ASSESSMENT.md)：此时只做“课前测”，保存答案，不看课后参考。
5. [引擎选型](ENGINE_SELECTION.md)：理解 Spark / Flink / Ray 的分工，先不背参数。
6. [验证记录](VALIDATION.md)：快速确认哪些已测试、哪些仍待运行，避免把预期现象当作实测。

然后直接进入 Lab 00。遇到去重、迟到、checkpoint 等概念，再按需翻 [共同语义](SEMANTICS.md)，无需第一天通读。

## 2. 文件夹应该怎么用

| 目录/文件 | 用途 | 什么时候打开 |
|---|---|---|
| [docs](.) | 总览、概念、面试与排障手册 | 先读上面 6 份，其余随实验查阅 |
| [labs](../labs) 下带数字的目录 | 每一课的操作说明，主要文件是 README.md | 每节课的第一入口 |
| [schemas](../schemas)、[common](../common) | 业务契约与引擎无关的正确性规则 | Lab 01，读引擎代码之前 |
| [tools](../tools) | 生成数据、参考结果、校验、容量计算 | 随对应实验读，不必一次读完 |
| [labs/production](../labs/production) | 不需要 Docker 的重试/CDC 示例 | Lab 12 |
| [labs/spark](../labs/spark) | Spark 实际代码 | Lab 02、11、04、03 |
| [labs/flink](../labs/flink) | Flink Java / SQL 工程与 Java 测试 | Lab 05–07 |
| [labs/ray](../labs/ray) | Ray Core / Data 实际代码 | Lab 08–09 |
| [tests](../tests) | Python 测试，也是业务规则的可执行说明 | 与对应源码一起读，不能最后才看 |
| [Makefile](../Makefile)、[compose.yaml](../compose.yaml)、[versions.env](../versions.env) | 命令入口、服务关系、固定版本 | Lab 00 先知道用途，运行时只追当前命令 |
| [docker](../docker)、[scripts](../scripts)、[requirements](../requirements) | 构建与环境支撑 | 下载、依赖或启动排障时深入 |
| [data](../data) | 输入样本/生成数据 | Lab 01 观察几条记录，不把它当代码目录 |

运行后出现的 output、checkpoints、.cache 是结果、恢复状态和缓存，不是下一批要通读的教材，也不要为了“重新开始”直接删除。

## 3. 实验主顺序

**00 → 01 → 12 → 02 → 15A → 11 → 04 → 03 → 05 → 15B → 06 → 07 → 08 → 09 → 13 → 14 → 10**

| 顺序 | 先读的实验文档 | 然后看什么 | 这一站要回答什么 |
|---|---|---|---|
| 1 | [00 环境](../labs/00-environment/README.md) | Makefile 中当前目标、compose.yaml 的对应服务 | 代码在哪个进程/容器执行？ |
| 2 | [01 契约](../labs/01-contract/README.md) | schema → event_model → reference → 测试 | 正确结果到底是什么？ |
| 3 | [12 生产正确性](../labs/12-production-correctness/README.md) | correctness_lab → 对应测试 | 重试、修正、删除为何不能只靠去重？ |
| 4 | [02 Spark 批处理](../labs/02-spark-batch/README.md) | 按 0–14 步执行；batch_pipeline → pipeline → 测试 → inspect | 如何把规则变成 DataFrame 计算并用证据验收？ |
| 5 | [15A Spark 算子题](../labs/15-operator-drills/README.md#a-spark-六题) | 只做 Spark TODO、检查与答案对比 | 能否自己写 Window、聚合、Top-N、广播 Join？ |
| 6 | [11 Spark Join](../labs/11-spark-join/README.md) | join_lab → Join 测试 | Join 为何把收入放大？ |
| 7 | [04 Spark 性能](../labs/04-spark-performance/README.md) | skew_lab；声明式部分第二遍再看 | 倾斜如何用证据发现并验证修复？ |
| 8 | [03 Spark 流处理](../labs/03-spark-streaming/README.md) | streaming_pipeline → kafka_streaming_pipeline | 为什么不能把批处理语义直接照搬到流？ |
| 9 | [05 Flink 有界](../labs/05-flink-bounded/README.md) | 主作业结构 → 解析/聚合类 → SQL | 同一业务在 Flink 中如何表达？ |
| 10 | [15B Flink 算子题](../labs/15-operator-drills/README.md#b-flink-六题) | 只做 Flink TODO、检查与答案对比 | 能否自己写 keyBy/state/window/aggregate？ |
| 11 | [06 Flink 流处理](../labs/06-flink-streaming/README.md) | watermark、去重、窗口与 side output 所在代码 | 乱序、迟到和状态清理怎么处理？ |
| 12 | [07 Flink 恢复](../labs/07-flink-recovery/README.md) | 主作业 checkpoint/UID；真实恢复日志 | 恢复的不只是进程，还包括什么？ |
| 13 | [08 Ray Core](../labs/08-ray-core/README.md) | core_pipeline | task / actor / retry 如何分工？ |
| 14 | [09 Ray Data](../labs/09-ray-data/README.md) | data_pipeline → kafka_once_pipeline → 测试 | 模型常驻、批处理、内存和发布如何协调？ |
| 15 | [13 故障诊断](../labs/13-incident-drills/README.md) | 生产问题手册；自己之前保存的计划/日志 | 能否根据证据排除错误方案？ |
| 16 | [14 Kubernetes](../labs/14-kubernetes/README.md) | RBAC、Spark native K8s、Flink Native/Operator、KubeRay | 引擎控制面如何映射到 Pod？ |
| 17 | [10 综合项目](../labs/10-capstone/README.md) | 行业架构、sizing、跨引擎 verifier，并选择部署模型 | 能否设计并验收完整 Pipeline？ |

如果镜像下载暂时受阻，就先完成 00 的检查、01 的标准库基线、12 的完整实验，以及 13 的纸面诊断。其余引擎实验保留“未运行”标记，不拿阅读代替执行。

## 4. 每个源码文件夹内部怎么读

### 共同业务：先知道真值

[event-v1.schema.json](../schemas/event-v1.schema.json) → [event_model.py](../common/event_model.py) → [reference_pipeline.py](../tools/reference_pipeline.py) → [test_event_model.py](../tests/test_event_model.py)。

先看一条输入和一个正确输出，再看字段校验、去重与汇总函数。[generate_events.py](../tools/generate_events.py) 用于理解数据如何注入重复/非法/迟到；[verify_outputs.py](../tools/verify_outputs.py) 在第一次引擎结果对账时再深入。

### 标准库正确性实验

[correctness_lab.py](../labs/production/correctness_lab.py)：先读 run_demo 的事件顺序，再读 Change、apply_batch 的事务边界，最后看 [test_production_correctness.py](../tests/test_production_correctness.py) 并补一个新反例。

### Spark

1. [batch_pipeline.py](../labs/spark/batch_pipeline.py)：先看 main，找到输入、调用的转换、输出。
2. [pipeline.py](../labs/spark/pipeline.py)：再沿调用读解析/校验、去重、计算和聚合；对照 [批处理测试](../tests/test_spark_pipeline.py)。
3. [join_lab.py](../labs/spark/join_lab.py) 与 [Join 测试](../tests/test_spark_join.py)：先看错误计数，再看修复与计划。
4. [skew_lab.py](../labs/spark/skew_lab.py)：看分布→salt→二次合并→真值断言。
5. [streaming_pipeline.py](../labs/spark/streaming_pipeline.py) → [kafka_streaming_pipeline.py](../labs/spark/kafka_streaming_pipeline.py)：重点比较 source、checkpoint、watermark、输出。
6. 第二遍进阶再读 [声明式配置](../labs/spark/declarative/spark-pipeline.yml) 与 [声明式转换](../labs/spark/declarative/transformations/events.py)，不作为第一轮必读。

### Flink：不要一口气逐个 Java 文件读完

1. [FlinkPipelineJob.java](../labs/flink/src/main/java/com/example/pipeline/FlinkPipelineJob.java)：第一遍只抓 source→parse→keyBy→dedup→window→sink 的主链，暂时跳过部署参数细节。
2. [Event.java](../labs/flink/src/main/java/com/example/pipeline/Event.java) → [EventParser.java](../labs/flink/src/main/java/com/example/pipeline/EventParser.java) → [ParseAndValidateFunction.java](../labs/flink/src/main/java/com/example/pipeline/ParseAndValidateFunction.java)：理解数据类型、解析和非法侧输出。
3. [DeduplicateFunction.java](../labs/flink/src/main/java/com/example/pipeline/DeduplicateFunction.java)：理解 keyed state 与 TTL，和 Lab 12 的版本更新区别在哪里。
4. [MetricAccumulator.java](../labs/flink/src/main/java/com/example/pipeline/MetricAccumulator.java) → [MetricAggregateFunction.java](../labs/flink/src/main/java/com/example/pipeline/MetricAggregateFunction.java) → [AddWindowMetadataFunction.java](../labs/flink/src/main/java/com/example/pipeline/AddWindowMetadataFunction.java)：沿一个窗口看状态如何累积与输出。
5. [Java 测试目录](../labs/flink/src/test/java/com/example/pipeline)：先看 EventParserTest，再看 MetricAggregateFunctionTest。
6. 回到主作业读 watermark、checkpoint、稳定 UID 和 sink，配合 Lab 06–07。
7. [pipeline.sql](../labs/flink/sql/pipeline.sql) 与 Java 实现对照；[pom.xml](../labs/flink/pom.xml) 最后看依赖版本，需要排 Maven 错误时提前查。

Java 不熟时可以先浏览 SQL 理解业务，但不能用“SQL 看懂了”代替状态/恢复部分。其余 KeySelector、结果类型与 JSON 映射类，在主链调用到时再看。

### Ray

[core_pipeline.py](../labs/ray/core_pipeline.py) → [data_pipeline.py](../labs/ray/data_pipeline.py) → [test_ray_pipeline.py](../tests/test_ray_pipeline.py) → [kafka_once_pipeline.py](../labs/ray/kafka_once_pipeline.py)。

每个脚本都先看 main/主流程，再追 task、actor 或 map_batches 使用的函数；重点找到“并行从哪里开始、状态在哪、何时触发执行、失败后谁重试、结果何时发布”。

## 5. 哪些文档放到后面

- [共同语义](SEMANTICS.md)：边做边查，完成 Spark/Flink 流处理后再通读一次。
- [故障排查](TROUBLESHOOTING.md)：遇到具体错误查，不必背全文。
- [生产问题手册](PRODUCTION_PLAYBOOK.md)：对应引擎完成后看相关案例，Lab 13 时整体复习。
- [面试题](INTERVIEW_QUESTIONS.md)：每个模块结束抽对应题，先答再看参考，不要先背答案。
- [行业架构](INDUSTRY_STACK.md)：Lab 10 综合设计前通读。
- [课程审阅](COURSE_AUDIT.md)：开头可快速浏览，结课再核对自己的能力边界。
- [实验报告模板](LAB_REPORT_TEMPLATE.md)：每章都用，不是最后补作业。
- [学习验收](ASSESSMENT.md)：完成实验后再做后半部分的 90 分钟测试。
- [docs/README](README.md)：是完整课程索引，迷路时查目录，无需重复逐页阅读。

## 6. 每一课都按同一个小顺序

**读实验 README → 预测输入/输出 → 读入口代码 → 跑基线 → 对照测试与计划 → 自己改一处 → 写报告 → 闭卷答题。**

不要在某个辅助函数上卡一整天。先能说出主链每一步的输入、输出与副作用，再回头深入。第一天做到“知道真值是什么，并能解释一次失败后的重试”就已经有明确收获。
