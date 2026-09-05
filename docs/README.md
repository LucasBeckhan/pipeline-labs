# 分布式 Pipeline 实战课程

第一次学习请先看 [文件夹与文档阅读顺序](READING_ORDER.md)。完全没有 Make、Docker 或分布式计算经验时，同时使用 [初学者使用手册](BEGINNER_GUIDE.md)。本页按编号列出所有实验；推荐学习顺序会把通用正确性与 Spark Join 提前，把综合项目放最后。

这套课程先回答一个常见误区：**数据到了 TB/PB，并不等于“必须用 Spark”**。是否需要分布式、选择 Spark/Flink/Ray 中的哪一个，取决于单位时间需要处理的数据量、延迟目标、状态规模、算子形态、团队技能、上下游提交语义和运维能力。Flink 完全可以处理 TB/PB 级有界数据，也更擅长长期运行的有状态流；Ray 更适合 Python/AI/异构资源流水线；很多离线 SQL 场景甚至应优先让数仓或湖仓查询引擎完成。

本仓库把同一份电商事件依次交给参考实现、Spark、Flink 和 Ray。目标不仅是 API，还包括分区、shuffle、水位线、迟到数据、状态、checkpoint、重试、幂等提交和故障恢复。面试能力需要通过改需求、排障和闭卷解释来验收，不能只靠命令跑通。

新增面试入口：[学习路线](INTERVIEW_PATH.md) · [课程审阅](COURSE_AUDIT.md) · [34 道追问题](INTERVIEW_QUESTIONS.md) · [生产问题手册](PRODUCTION_PLAYBOOK.md) · [学习验收](ASSESSMENT.md)。建议先做课前测，再按岗位主线选章。

## 先读什么

1. [文件夹与文档阅读顺序](READING_ORDER.md)：先确定路线，不要一次通读所有文件。
2. [初学者使用手册](BEGINNER_GUIDE.md)：学会拆 Make 命令、分层观察证据和沿主链读代码。
3. [引擎选型](ENGINE_SELECTION.md)：回答“何时分布式、为何选 Spark/Flink/Ray”。
4. [互联网公司的常见技术栈](INDUSTRY_STACK.md)：生产架构、公开案例与常见组件。
5. [共同概念与语义](SEMANTICS.md)：事件时间、watermark、去重与 exactly-once。
6. 按下表完成 Lab 00–15；没有 Docker 可以先做 Lab 12。
7. 卡住时查 [故障排查手册](TROUBLESHOOTING.md)。

## 实验路线

| Lab | 主题 | 主要入口 | 建议时长 |
|---|---|---|---:|
| [00](../labs/00-environment/README.md) | 环境、容器、分布式进程与基线 | `make doctor` | 30–45 分钟 |
| [01](../labs/01-contract/README.md) | 数据契约、脏数据、重复与参考答案 | `make generate-exact reference test` | 45–60 分钟 |
| [02](../labs/02-spark-batch/README.md) | Spark Bronze/Silver/Gold 批处理 | `make spark-batch`、`make spark-inspect` | 首次 2–3 小时 |
| [03](../labs/03-spark-streaming/README.md) | Structured Streaming、watermark、checkpoint | `make spark-stream` | 90 分钟 |
| [04](../labs/04-spark-performance/README.md) | 数据倾斜、salt、AQE、声明式 Pipeline | `make spark-skew`、`make spark-declarative` | 90–120 分钟 |
| [05](../labs/05-flink-bounded/README.md) | Flink 有界流与 SQL | `make flink-run`、`make flink-sql` | 75–90 分钟 |
| [06](../labs/06-flink-streaming/README.md) | Kafka、事件时间、迟到 side output | `make flink-kafka`、`make flink-kafka-once` | 90–120 分钟 |
| [07](../labs/07-flink-recovery/README.md) | checkpoint、savepoint、故障恢复 | Flink CLI + Web UI | 90–120 分钟 |
| [08](../labs/08-ray-core/README.md) | Ray task、ObjectRef、actor、调度与 retry | `make ray-core` | 60–90 分钟 |
| [09](../labs/09-ray-data/README.md) | Ray Data、actor pool 推理、提交协议 | `make ray-data`、`make ray-kafka-once` | 90–120 分钟 |
| [10](../labs/10-capstone/README.md) | 混合架构、容量估算、跨引擎验收 | 多引擎 | 2–4 小时 |
| [11](../labs/11-spark-join/README.md) | Join 放大、维表版本与执行策略 | `make spark-join` | 60–90 分钟 |
| [12](../labs/12-production-correctness/README.md) | 提交失败、幂等、CDC 修正/墓碑 | `make production-demo production-test` | 90 分钟 |
| [13](../labs/13-incident-drills/README.md) | 合成现场诊断 + Flink 真实恢复验收 | 指标推理、复用 Lab 07 | 90–120 分钟 |
| [14](../labs/14-kubernetes/README.md) | Spark/Flink/Ray on Kubernetes、Operator、RBAC | `make k8s-doctor` + kubectl | 4–6 小时 |
| [15](../labs/15-operator-drills/README.md) | Spark/Flink 常见算子 TODO 与答案 | `make *-operator-check` | 3–5 小时，分两次 |

## 运行环境与验证标记

课程的标准路径是 Docker Compose。它固定 Python/JDK 和各引擎依赖，避免本机 Java、Python 包互相污染。预期运行时版本以仓库的 `compose.yaml` 和镜像构建文件为准；课程编写时的设计版本是 Python 3.11、JDK 17、Spark 4.2.0、Flink 2.2.1、Ray 2.58.0、Kafka 4.2.1。

截至 2026-09-05，macOS 26.6.2、Docker 29.7.2 / Compose 5.5.0 已可用；授权检查确认守护进程正常。普通沙箱访问 socket 仍受限，不能据此判断服务未启动。各层验证分别记录：

- 本机 Python 测试为 31 passed、3 skipped（两个 Spark 模块、一个 Ray 模块缺依赖）；标准库生成器/reference smoke 和新 retry/CDC demo 已通过，新增 11 项正确性测试包含在总数中；
- Compose 实际配置校验通过；Spark、Flink、Ray、Kafka 集成验证状态见 [验证记录](VALIDATION.md)，不能把静态核对等同于实际运行；
- 每个实验用“预期观察”描述你在安装 Docker 的机器上应看到的现象。行数受生成参数影响，不应死记固定数字；应与参考 manifest 比较。

先运行：

```bash
make doctor
make build
make generate-exact
make reference
make test
```

若 `make doctor` 报 Docker 不存在或守护进程不可用，这不是引擎故障；先安装并启动 Docker Desktop（或兼容的 Docker Engine + Compose v2）。

当前主机已升级 macOS 26.6.2，旧系统限制已解除，Docker CLI 29.7.2 / Compose 5.5.0 已可用；先按 [Lab 00](../labs/00-environment/README.md) 在可访问 Docker 的终端检查守护进程。JDK 17 已包含在镜像中，不要求宿主机安装；宿主机升级不需要无理由更新三引擎 pins。

## 统一业务问题

输入是 JSON Lines 电商事件。共同规则如下：

- `event_id` 是幂等键；参考批处理规范保留 `ingest_time` 最大的有效记录。Flink Java 教学实现使用 first-seen，生成重复的业务字段相同使其可比较；金额修正场景必须按 [语义说明](SEMANTICS.md) 另行设计。
- 金额始终用整数分 `price_cents` / `revenue_cents`，避免浮点舍入。
- 仅 `purchase` 产生收入，值为 `price_cents * quantity`。
- 以 `event_time` 落入 `[start, end)` 的 5 分钟滚动窗口。
- 按 `window + region + category` 计算事件数、用户数和收入。
- 非法记录进入 quarantine，不应悄悄丢弃。
- 风险分数是确定性的伪模型，便于验证分布式 Python 推理，不代表真实风控模型。

完整契约见 [`schemas/event-v1.schema.json`](../schemas/event-v1.schema.json)，独立 oracle 见 [`common/event_model.py`](../common/event_model.py)。

## 两阶段验证法

第一阶段验证“相同输入能否产生相同业务结果”，仅比较 Spark batch、Flink bounded 和 Ray Data。先关闭人为迟到来减少实验变量；这三个有界路径本身都应处理全部有效历史，迟到比例为 0 并不是批处理正确性的前提。

使用 `make generate-exact`，等价于 `make generate LATE_RATE=0`；生成器的关键参数是：

```text
--late-rate 0
```

第二阶段再单独打开迟到数据，观察 Spark/Flink 流任务的 watermark 行为。Flink 提供明确的 late side output；Spark 示例通过 query progress 观察丢弃/状态统计。不要把流任务与全量批处理做无条件相等比较，也不要把 quarantine 与 late 混为一类。

## 完成标准

完成课程后，你应能不看答案解释并演示：

- 为什么 10 TB 有时单机/数仓就够，1 TB/h 却可能必须流式横向扩展；
- Spark batch 与 Structured Streaming 如何共享 DataFrame 思维，但去重语义为何仍可能不同；
- Flink 的 barrier/checkpoint、watermark、keyed state、TTL、side output 各解决什么问题；
- Ray task、actor、ObjectRef、Ray Data actor pool 何时优于 Spark UDF；
- “exactly-once 状态”为什么不自动等于“端到端业务只发生一次”；
- 如何用吞吐实测、SLA、安全系数和分区大小做第一版容量估算；
- 如何把 Spark + Flink + Ray 组合成一条可运营的生产 Pipeline，而不是强迫一个引擎包办全部工作。

最后按 [面试验收](ASSESSMENT.md) 检查能否在陌生输入上写测试、根据证据排障，并提交自己的 [实验报告](LAB_REPORT_TEMPLATE.md)；“完成标准”是学习目标，不是已经掌握的声明。
