# 互联网公司一般怎样构建 Pipeline

以下是截至 2026-09-03 查阅的公开官方资料。公司博客描述的是特定时期、特定团队的生产实践，不能推断为该公司所有业务的唯一技术栈；公开案例也不是市场份额统计。

## 先区分三层“Pipeline”

| 层 | 解决的问题 | 常见实现 |
|---|---|---|
| 单作业内的数据 DAG | 分区数据怎样 read → filter → join → aggregate → write | Spark DataFrame/SQL、Flink DataStream/Table/SQL、Ray Data/Core |
| 多作业工作流 | A 成功才运行 B；调度、重试、参数、补数、依赖、SLA | Airflow、Dagster、Flyte、Argo Workflows、企业自研平台 |
| 整个平台 | 用户提交、资源隔离、权限、schema、血缘、指标、成本、升级、灾备 | Kubernetes/YARN、catalog、CI/CD、OpenLineage、Prometheus/Grafana、企业控制面 |

Airflow 不会替 Spark 执行一次 shuffle；Spark 也不会自然替代“每天等上游 20 个数据集成功后再训练”的工作流编排。Airflow 官方将其定位为有限批工作流的编排平台，而不是无限事件流的处理器。[Airflow 官方介绍](https://airflow.apache.org/docs/apache-airflow/stable/index.html)

## 常见生产组合

```text
业务数据库 / App 埋点 / 日志 / 文件
             │
      CDC / Kafka Connect / SDK
             │
     Kafka / Pulsar / 日志总线
        ┌────┴─────────────┐
        │                 │
   Flink 实时清洗/聚合      原始事实入湖
        │                 │
  Pinot/ClickHouse/Redis   对象存储/HDFS + Parquet
  在线特征/告警            + Iceberg/Hudi/Delta 表层
                          │
                   Spark SQL/ETL/backfill
                          │
                  Ray 训练/批推理/优化
                          │
                  模型/特征/分析结果

上层：Airflow/Flyte/Dagster 或自研控制面编排跨作业依赖
横切：schema、质量、血缘、权限、成本、监控、CI/CD、回放与灾备
```

这是归纳出的常见分层思路，不是一套每家公司必须照搬的清单。中小团队常用托管数仓/流服务省去大部分控制面建设；有成熟平台的大厂也常保留大量自研组件。

### 各层为什么分开

- **消息总线**保存可重放日志并解耦生产者/消费者。Kafka 同时提供发布订阅、持久存储和流处理相关能力。[Kafka 官方介绍](https://kafka.apache.org/documentation/)
- **计算引擎**负责任务/算子执行和容错；不同 workload 选择不同主场。
- **文件格式**如 Parquet 负责列式编码与统计信息；**表格式**如 Iceberg/Hudi/Delta 管理 snapshot、commit、schema/partition 演进。Parquet 文件夹并不自动等于有事务的湖仓表。[Iceberg 规范](https://iceberg.apache.org/spec/)
- **Serving 系统**面向查询或在线读写 SLA。Flink 计算窗口，并不意味着它本身就是一个通用低延迟分析数据库。
- **编排/控制面**管理版本、参数、依赖和生命周期，不应将全部业务逻辑塞进调度器 task。

## 可核对的公开案例

### Uber：Spark、Flink、Ray 同时存在

2024 年的 Sparkle 文章描述了 Kafka 摄取、Flink 实时计算、Pinot 实时分析、Spark/Presto 批处理及多种存储共同构成的数据平台，并报告其在 2023 年将批工作负载迁到 Spark，关键 Pipeline/数据集超过 20,000 个。这个案例直接说明：“大厂用什么”通常不是单一引擎，而是标准化平台上的多种引擎。[Uber Sparkle，2024-08-15](https://www.uber.com/en-LK/blog/sparkle-modular-etl/)

2025 年的 IngestionNext 文章描述 Kafka → Flink → Hudi 的 PB 级入湖路径，同时建设了管理成千上万个作业的控制面，并处理小文件、分区倾斜、checkpoint 与 Hudi commit 对齐问题。它展示了 Flink 不仅能做“秒级小指标”，也能承担大规模数据湖摄取。[Uber IngestionNext，2025-12-11](https://www.uber.com/us/en/blog/from-batch-to-streaming-accelerating-data-freshness-in-ubers-data-lake/)

2025 年的 Ray 文章解释：Spark 继续处理特征数据准备，Ray 处理更自然的 Python/Pandas、模型和优化算法，并通过 Parquet 等格式交接；Ray on Kubernetes 的平台层屏蔽资源选择与集群生命周期。[Uber 使用 Ray，2025-01-09](https://www.uber.com/us/en/blog/how-uber-uses-ray-to-optimize-the-rides-business/)、[Uber Ray on Kubernetes，2025-04-03](https://www.uber.com/us/en/blog/ubers-journey-to-ray-on-kubernetes-ray-setup/)

### LinkedIn：模型、运行引擎和工作流也可以分层

LinkedIn 的统一批流文章介绍了 Apache Beam 编程模型与 Samza/Spark runner 的组合，并说明 Spark 用于复杂批处理和 PB 级数据，Samza 处理持续流。统一的编程模型不代表底层必须只有一种引擎。[LinkedIn 统一批流 Pipeline，2023](https://www.linkedin.com/blog/engineering/data-streaming-processing/unified-streaming-and-batch-pipelines-at-linkedin-reducing-proc)

其较新的增量/在线训练平台文章列出了 Flink、Spark、Kafka、Flyte、Airflow、HDFS/OpenHouse、MLflow 和模型服务等组件：Flink 生成近线训练数据，Spark 做 ETL，工作流和存储分别由其他系统承担。[LinkedIn 增量与在线训练平台，2025](https://www.linkedin.com/blog/engineering/infrastructure/incremental-and-online-training-platform-at-linkedin)

### 国内公司公开信息如何看

Flink 官方用户页列举阿里、滴滴、快手、腾讯、小米、OPPO 等采用者及实时推荐、监控、ETL、实时数仓等用途；Spark 官方采用者页也列举阿里、百度、腾讯、美团点评等组织。这些页面是可核对的采用证据，但名单不是完整样本，也不足以断言某公司 2026 年的所有任务都采用某引擎。[Flink 官方采用者](https://flink.apache.org/what-is-flink/powered-by/)、[Spark 官方采用者](https://spark.apache.org/powered-by.html)

## “现在一般用什么”的实用答案

对于学习路线，优先掌握下面的组合，比背某厂内部平台名更可迁移：

1. SQL + 数据建模 + Parquet + 分区/增量；
2. Kafka 基础：topic、partition、offset、consumer group、重放；
3. Spark DataFrame/SQL 和 Structured Streaming；
4. Flink DataStream/SQL、event time、state、checkpoint/savepoint；
5. Ray Core/Data 与 Python/AI batch inference；
6. 一种编排器 + Kubernetes/YARN 基础；
7. 数据契约、测试、质量、幂等、事务提交、血缘、观测与成本。

本仓库不安装 Airflow、Iceberg、监控栈等所有系统，是为了让你先看清三种执行引擎的本质。Lab 10 会给出接入这些组件的生产化验收清单。不要把教学仓库里共享本机目录、单 Kafka broker、单 worker 的布局直接部署到生产。

## 生产化需要补齐什么

| 教学仓库 | 生产替换/补强 |
|---|---|
| 本机 bind mount | 对象存储/HDFS/持久卷，所有 worker 可访问 |
| 单 Kafka broker，replication factor 1 | 多 broker、多副本、认证授权、容量与保留策略 |
| 本地 checkpoint | 高可用持久存储、备份、恢复演练 |
| FileSink / Parquet 目录 | 事务表、upsert sink 或明确的 commit protocol |
| Makefile 串行执行 | 工作流编排、运行清单、重试策略、补数/回滚 |
| 本地 stdout | 集中日志、lag、watermark、checkpoint、吞吐、延迟、质量与成本指标 |
| 简单 schema | schema registry、兼容性策略、数据契约与敏感字段治理 |
| 手工启动 | 不可变镜像、CI/CD、灰度、权限与配额、作业控制面 |

这些能力通常比“换一个更快引擎”更决定一条 Pipeline 能否长期可靠运行。
