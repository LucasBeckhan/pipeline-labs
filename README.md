# Spark / Flink / Ray：Pipeline 实战与面试训练

这是一套可在个人电脑上逐步练习的中文实验仓库：完整源码、固定依赖、Docker Compose、Make 命令、独立参考答案、自动校验，以及 Lab 00–15 的操作说明与思考题。

## 面试版：先看这里

第一次打开仓库，先用 [文件夹与文档阅读顺序](docs/READING_ORDER.md)：它明确列出先读哪些文档、实验的先修顺序，以及 Spark/Flink/Ray 源码分别从哪个文件开始。如果你刚接触 Make、Docker 或分布式作业，再同时打开 [初学者使用手册](docs/BEGINNER_GUIDE.md)，其中逐项解释命令、证据、源码阅读法和完成标准。

面向数据工程 / 大数据开发 / 数据平台岗位，保留原有基础实验，增加 Join 正确性、持久重试/CDC、证据驱动排障、三引擎 Kubernetes 部署和算子编码题。配套 34 道面试追问、13 类生产问题和 90 分钟验收。

- [面试学习路线](docs/INTERVIEW_PATH.md)：每章要会什么、必须改什么、交什么证据。
- [课程审阅与能力边界](docs/COURSE_AUDIT.md)：哪些能学到，哪些还没验证，哪些不是本课程范围。
- [面试题与追问](docs/INTERVIEW_QUESTIONS.md) · [生产问题手册](docs/PRODUCTION_PLAYBOOK.md) · [课前/课后验收](docs/ASSESSMENT.md)。

不必等 Docker 才开始：在仓库根目录运行 `make production-demo production-test`，完成 [Lab 12](labs/12-production-correctness/README.md)。仅 Python 标准库，即可观察提交前/后失败、幂等重试、金额修正与删除后旧消息重放。运行成功不是学习完成：还需自己补反例、闭卷解释并保存 [实验报告](docs/LAB_REPORT_TEMPLATE.md)。

## 先回答你的三个问题

**TB/PB 级数据不意味着必须用 Spark，Flink 完全能用。** 先分清“历史总存量”“本次实际扫描量”“每秒增量”和“多久必须算完”。例如 PB 级湖中只读取一天的两列，和每分钟全表重算，是完全不同的任务。是否分布式，要由实测吞吐、SLA、状态规模、并发和容错要求决定。

| 主要需求 | 优先评估 | 原因 |
|---|---|---|
| 大规模 SQL、复杂 join、离线 ETL、历史补数 | Spark / 现有数仓 | SQL 优化、列式数据、shuffle 与湖仓生态 |
| 持续事件、CDC、低延迟、事件时间窗口、大状态 | Flink | 有界/无界统一模型、state、timer、watermark、checkpoint |
| Python 算法、模型批推理、训练、CPU/GPU 混合任务 | Ray | task/actor、模型常驻、异构资源与 AI 数据流水线 |
| 数据裁剪后单机或现有仓库已能满足 SLA | 先不自建集群 | 简化依赖、调度和运维；用 benchmark 决定何时扩展 |

这是工作负载的匹配，不是互斥分类：Spark 也能流处理，Flink 也能批处理，Ray Data 也能 ETL。特别注意：**Ray Data 的 streaming execution 指有界数据的流水化执行，不等于 Flink 的持续事件流语义。** 参见 [Spark 官方定位](https://spark.apache.org/index.html)、[Flink 架构](https://flink.apache.org/what-is-flink/flink-architecture/)、[Ray Data](https://docs.ray.io/en/latest/data/data.html)。

**互联网大厂通常是分层、多引擎平台，没有统一的“全厂只用某一种”答案。** 例如 Uber 公开了 PB 级 Kafka → Flink → Hudi 入湖，以及 Spark 准备数据、Ray 执行 Python/优化算法的组合。作业之间再由 Airflow、Flyte 或自研平台编排；Kubernetes/YARN 管资源；表格式和对象存储管持久化。[Uber IngestionNext](https://www.uber.com/us/en/blog/from-batch-to-streaming-accelerating-data-freshness-in-ubers-data-lake/)、[Uber Spark + Ray](https://www.uber.com/us/en/blog/how-uber-uses-ray-to-optimize-the-rides-business/)。这些是公开案例，不是市场份额调查。

完整讨论：[选型指南](docs/ENGINE_SELECTION.md) · [大厂公开案例与分层架构](docs/INDUSTRY_STACK.md) · [批流、去重与 exactly-once 语义](docs/SEMANTICS.md)。

## 从哪里开始

所有命令都在本仓库根目录执行。推荐先完成 [Lab 00](labs/00-environment/README.md)，再按 [阅读与实验顺序](docs/READING_ORDER.md) 推进；[课程目录](docs/README.md)用于查章节。不要第一天同时启动全部服务。

### 没装 Docker，也能先动手

下面两个命令只用 Python 标准库：

```bash
python3 tools/generate_events.py --events 2000 --seed 7 --late-rate 0
python3 tools/reference_pipeline.py
```

生成器写入 `data/generated`，参考答案位于 `output/reference/manifest.json`。默认参数的实际基线是：2,063 条物理记录，40 条非法记录，有效记录去重前 2,023 条、去重后 1,961 条，其中 435 条高风险记录。改变参数后数字会变化，应以本次 manifest 为准。

生成器只覆盖自己带 manifest 的生成目录；发现无关文件会拒绝。参考实现把全部数据放进本机内存，仅用于小规模真值校验，**不是 TB/PB 处理方案**。

### 固定环境运行三个引擎

需要 Docker Engine/Desktop 与 Compose v2.20+、GNU Make、Bash。建议 Docker 可用 4+ CPU、8+ GiB 内存、12+ GiB 空闲磁盘，按引擎依次启动；首次构建会下载较大的镜像、Python 包和 Maven 依赖。

2026-09-04 复查：当前机器为 Apple Silicon、macOS 26.6.2；Docker 29.7.2、Compose 5.5.0 与守护进程均已可用，Compose 配置校验通过。经授权读取到 Docker 资源为 8 CPU、8,215,117,824 bytes（约 7.65 GiB）内存；接近课程建议下限，应逐个引擎运行。普通沙箱会拒绝 socket 访问，不能把它误判为 Docker 未启动。请在自己的终端按 [Lab 00](labs/00-environment/README.md) 执行 `make doctor`；宿主机不需额外安装 JDK。Docker 支持策略见 [官方安装说明](https://docs.docker.com/desktop/setup/install/mac-install/)。

```bash
make doctor
make build-common
make generate-exact
make reference
make test

# 1. Spark 批处理 + 真值验收
make spark-batch
make verify-spark
make spark-down

# 2. Flink 有界处理 + 同一份真值验收
make flink-run FLINK_OUTPUT=/workspace/output/flink/first
make verify-flink FLINK_OUTPUT=/workspace/output/flink/first
make flink-down

# 3. Ray Data 清洗、去重、actor 批推理 + 真值验收
make ray-data RAY_RUN_ID=first
make verify-ray RAY_RUN_ID=first
make ray-down
```

预期每个 verifier 打印 `"status": "PASSED"`。首次建环境时，`make flink-run` 也会编译并测试 Java 项目，不需要在宿主机安装 Java/Maven；PySpark 与 Ray 的 Python 依赖也相互隔离。

重跑时请给 Flink 换一个新的输出目录、给 Ray 换一个 `RAY_RUN_ID`；Flink FileSink 是追加文件，Ray 则明确拒绝覆盖已发布 run。Spark 批任务会覆盖其指定的四个输出子目录，所以不要指向生产或无关数据。

入门验收也可以一条命令完成：

```bash
make capstone EVENTS=2000
```

它生成共同数据，依次运行和验证三个引擎，每个引擎验证完再停止。中途失败会停止后续步骤，保留现场供排查；用 `make down` 停止实验服务，不会删除 Kafka volume、本机输出或 checkpoint。

## 你会亲手完成什么

| 实验 | 学习重点 | 入口 |
|---|---|---|
| 00 | 容器、driver/worker、环境和路径 | [环境准备](labs/00-environment/README.md) |
| 01 | 契约、重复、脏数据、独立真值 | [数据契约](labs/01-contract/README.md) |
| 02 | Spark DataFrame、Bronze/Silver/Gold、shuffle | [Spark 批处理](labs/02-spark-batch/README.md) |
| 03 | 文件/Kafka、watermark、checkpoint、恢复 | [Spark 流处理](labs/03-spark-streaming/README.md) |
| 04 | 倾斜、salt、AQE、声明式 Pipeline | [Spark 性能与声明式 DAG](labs/04-spark-performance/README.md) |
| 05 | Flink 有界 DataStream、SQL 与批流区别 | [Flink 批处理](labs/05-flink-bounded/README.md) |
| 06 | Kafka、事件时间、state、TTL、迟到侧输出 | [Flink 持续流](labs/06-flink-streaming/README.md) |
| 07 | 杀 worker、checkpoint、savepoint、改并行度 | [Flink 恢复](labs/07-flink-recovery/README.md) |
| 08 | Ray task、ObjectRef、actor、调度、重试 | [Ray Core](labs/08-ray-core/README.md) |
| 09 | Ray Data、分组、actor pool 批推理、提交 | [Ray Data](labs/09-ray-data/README.md) |
| 10 | 混合架构、容量估算、跨引擎验收 | [综合项目](labs/10-capstone/README.md) |
| 11 | Join 放大、维表版本、sort-merge / broadcast | [Spark Join 面试实验](labs/11-spark-join/README.md) |
| 12 | COMMIT 故障、幂等批次、CDC 修正/墓碑 | [生产正确性实验，无需 Docker](labs/12-production-correctness/README.md) |
| 13 | 倾斜、反压、checkpoint、lag、Ray OOM | [证据诊断与恢复验收](labs/13-incident-drills/README.md) |
| 14 | Spark/Flink/Ray on Kubernetes、Operator、RBAC、Pod/状态边界 | [Kubernetes 部署实验](labs/14-kubernetes/README.md) |
| 15 | Spark/Flink 常用算子 TODO、隔离测试、原数据运行与独立答案 | [算子动手题](labs/15-operator-drills/README.md) |

基础引擎章节使用同一个电商事件问题，便于比较。新增 Lab 11 使用订单/维表，Lab 12 使用版本化订单快照，Lab 13 的 A–D 是合成指标分析题、E 复用真实 Flink 恢复实验；这些不是三引擎等价性测试。

共同业务：JSONL → 校验/隔离 → 按事件 ID 去重 → 购买金额计算 → 五分钟窗口内的地区/品类指标；Ray 再增加一个确定性的伪模型评分。所有金额用整数分；输入同时包含正常、重复、非法和可选的迟到事件。

## 代码在哪里

- `common/`、`schemas/`：共同业务规则、事件契约。
- `tools/`：数据生成、参考答案、落盘结果校验、容量估算。
- `labs/spark/`：批处理、Structured Streaming、Kafka、倾斜、Join、声明式 Pipeline。
- `labs/flink/`：完整 Maven/Java 工程、单元测试、有界 SQL。
- `labs/ray/`：Core task/actor、Data actor pool、Kafka 有界读取。
- `labs/14-kubernetes/`：Spark/Flink/Ray on Kubernetes 教程、RBAC 与 Operator/CR 示例。
- `labs/15-operator-drills/`：Spark/Flink 算子题目索引、小型原数据和答案讲解。
- `labs/production/`：不依赖 Docker 的事务重试与 CDC 版本化快照代码。
- `tests/`：契约/校验器测试，以及依赖各引擎的转换测试。
- `compose.yaml`、`docker/`、`requirements/`、`versions.env`：运行环境与版本。
- `Makefile`、`scripts/`：统一运行入口和环境检查。

`make help` 列出所有命令。UI 默认：Spark Master `localhost:18080`、Spark Driver `localhost:14040`（作业运行时）、Flink `localhost:18082`、Ray `localhost:18265`。Kafka 宿主机端口是 `localhost:29092`，容器内用 `kafka:9092`。

## 为什么固定这些版本

本课程固定 Spark 4.2.0、Flink 2.2.1、Kafka connector 5.0.0-2.2、Ray 2.58.0、Kafka broker 4.2.1、Flink Kubernetes Operator 1.16.0、KubeRay 1.7.0、Python 3.11、JDK 17。精确 pins 见配置文件。

选择一组兼容版本，比每个组件分别追最新更重要。Flink 主版本、Kafka connector、Scala binary version、表格式 runtime JAR 都有各自的兼容矩阵。基础实验使用 JSONL/Parquet 与文件 sink，不把多个尚未确认兼容的最新湖仓连接器强行拼在一起；Spark Declarative Pipelines 作为 Spark 4.2 的独立进阶实验。[Flink 下载/连接器兼容](https://flink.apache.org/downloads/)、[Spark Declarative Pipelines](https://spark.apache.org/docs/4.2.0/declarative-pipelines-programming-guide.html)。

## 验收状态与边界

截至 **2026-09-05**，在当前这台机器上实际完成：

- Python 回归：**31 passed，3 skipped**；跳过的是两个 Spark 测试模块和一个 Ray 模块（缺少引擎依赖）。
- 新增标准库重试/CDC demo 本机运行通过，11 项持久事务/版本/墓碑测试全部通过（包含在上述 31 项中）。
- GitHub Actions 的 `Course quality checks` 只运行 Python/文档/配置的快速检查；绿色状态不代表 Spark、Flink、Ray 容器集成已经通过。
- 2,000 事件生成 → 独立参考 Pipeline 的本机冒烟测试。
- Python 语法编译、Compose YAML/依赖结构、Shell/Make 静态检查。
- Docker/Compose/守护进程已验证；首次 `make spark-test` 在 Docker Hub 认证请求超时处中断，尚未执行 Spark 测试。

**Docker 守护进程已确认可用，但镜像构建、Maven 测试和三个引擎的端到端验证需分别完成。** 最新构建状态见 [验证记录](docs/VALIDATION.md)；“预期输出”不代表已经在容器中观察到。

本仓库是教学多进程/多容器集群，不是多主机高可用生产部署，也没有声称完成 TB/PB 压测。参考实现、验证器、Ray Core 的 driver 汇总、Flink 的精确用户集合都刻意用于小数据教学。生产需要共享持久存储、事务/幂等 sink、状态容量管理、HA、监控、权限和工作流编排，见 [生产化清单](docs/INDUSTRY_STACK.md)。

批任务严格比较业务真值；持续流单独验证 watermark、late data 和恢复语义。**未关闭的窗口、first-seen 与 latest 去重、精确与近似 UV，不能混为一个相等断言。** 遇到问题先查 [排错手册](docs/TROUBLESHOOTING.md)。
