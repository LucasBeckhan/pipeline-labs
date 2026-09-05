# 实验故障排查手册

先定位层次：环境 → source → 解析/质量 → 计算 → state/checkpoint → sink → 验证。不要一看到“输出为空”就增加内存。

## 统一诊断入口

```bash
make doctor
make versions
make status
make logs-kafka
make logs-spark
make logs-flink
make logs-ray
```

日志命令会持续跟随，读到信息后按 Ctrl-C 退出日志，不会停止服务。所有手动 Compose 命令都建议使用同一前缀：

```bash
docker compose --env-file versions.env --file compose.yaml ps --all
```

| UI/端口 | 地址 | 用途 |
|---|---|---|
| Spark Master | <http://localhost:18080> | worker、应用、资源 |
| Spark Driver | <http://localhost:14040> | 作业运行时的 stages、tasks、shuffle |
| Spark Worker | `make spark-worker-ui WORKER_INDEX=1` | 查询 Docker 动态端口，再查看 executor/日志 |
| Flink | <http://localhost:18082> | job graph、checkpoint、backpressure、watermark |
| Ray Dashboard | <http://localhost:18265> | nodes、tasks、actors、对象内存 |
| Kafka host listener | `localhost:29092` | 本机 Kafka client |
| Kafka container listener | `kafka:9092` | 本仓库容器中的 client |

## 环境问题

### Docker 不存在或 daemon 未启动

`command not found: docker` 表示没有 CLI；`Cannot connect to the Docker daemon` 表示 CLI 存在但服务不可用。安装/启动 Docker Desktop 或 Docker Engine + Compose v2，重新运行 `make doctor`。本课程编写机器未安装 Docker，因此容器集成结果需要在你的机器上实际验收。

Compose 至少 2.20，脚本使用 health-aware `up --wait`。建议 Docker 分配 4+ CPU、8+ GiB RAM、12+ GiB 可用磁盘；同时启动所有引擎可能需要更多。内存紧张时一章只启一个引擎，用 `make spark-down` / `make flink-down` / `make ray-down` 释放计算容器。

2026-09-03 主机复查已是 macOS 26.6.2，Docker CLI 29.7.2 / Compose 5.5.0 已可用。若出现 socket permission denied，先区分沙箱权限与服务未启动；在自己的终端运行 docker info 对照，不要通过 chmod 777 放开 socket。检查步骤见 [Lab 00](../labs/00-environment/README.md)，支持策略见 [Docker 官方安装说明](https://docs.docker.com/desktop/setup/install/mac-install/)。

### 镜像/依赖下载失败

首次构建需要访问镜像仓库、Maven Central、Python 包源和 Spark 下载站。先区分 DNS/代理/证书/限流与版本不存在，保留最早的失败日志。不要只看最后一行 `make: *** Error`。如替换镜像源，保持版本固定，不要随意用 `latest`。

本机首次 Spark 镜像构建实际遇到 Docker Hub `auth.docker.io/token` 请求 i/o timeout，发生在基础镜像 metadata 阶段，尚未进入 Spark 安装/测试。先在自己的终端检查网络，并核对 Docker Desktop 的网络/代理是否与宿主一致；Docker daemon 正常不保证能访问远程 registry。不要关闭 TLS 校验或盲目信任第三方镜像源。最新执行边界见 [验证记录](VALIDATION.md)。

Apple Silicon 和 x86_64 的镜像架构必须匹配。若某个固定镜像不提供当前架构，可在确认性能影响后启用受支持的模拟架构，但模拟性能不能用于正式 benchmark。

### 端口被占用

先查是否已有本实验容器。需要改端口时修改 `versions.env` 中对应变量，再停止并重新创建服务。Kafka 外部 listener 还必须与广告地址一致，不能只改 `ports` 左边数字。

## 数据与状态问题

### 更换输入后验证失败

`make generate` 会替换由生成器 manifest 标记管理的 `data/generated` 文件，且默认包含迟到数据；若目录混入无关文件会拒绝覆盖，需选择干净的新目录或先自行保存无关文件。严格比较请用 `make generate-exact` 并重新运行 `make reference`。旧 Flink 输出会追加、旧 Ray run-id 会拒绝覆盖、Spark batch 会 overwrite——三者重跑行为不同。

最稳妥的方式是为新 run 使用新输出路径和新的流 checkpoint 路径：

```bash
make flink-run FLINK_OUTPUT=/workspace/output/flink/run-02
make ray-data RAY_RUN_ID=run-02
make spark-stream \
  SPARK_STREAM_OUTPUT=/workspace/output/spark/stream-run-02 \
  SPARK_STREAM_CHECKPOINT=/workspace/checkpoints/spark/stream-run-02
```

不要删除正在运行作业的 checkpoint；不要把生产数据放在本仓库默认生成/输出路径中。`make down` 保留 Kafka volume 和本机输出；`make kafka-topic-delete TOPIC=...` 会删除指定 topic 的数据，执行前确认它只是本实验 topic。

### Kafka 数据越来越多

同一个 topic 连续运行 `make kafka-produce` 会追加，生成器默认 ID 从 `evt-00000000` 开始。重复发布不是新一批唯一订单。用不同 topic 隔离实验；需要清空时显式删除并重建该实验 topic，不要期待 `make kafka-down` 清数据。

### JSON schema 与 oracle 不完全一样

JSON Schema 是契约说明；各引擎实现自己的解析/校验。生成器只注入四种缺陷，不能覆盖所有脏数据。扩展测试时要加入缺失字段、未知字段、空白 ID、布尔金额、溢出值、无时区时间和 malformed JSON，并明确解析失败保留策略。不要误以为“当前测试绿”就等于所有输入类型完全等价。

## Spark

| 现象 | 优先检查 |
|---|---|
| `ModuleNotFoundError: pyspark` | 用 Spark 镜像/`make spark-*`，不要用系统 Python 直接跑引擎脚本 |
| Java gateway 退出 | JDK 版本、内存、最早的 JVM 异常；课程固定 JDK 17 |
| executor 连不上 driver | `spark.driver.host=spark-client` 与容器网络；不要在容器内发布 `localhost` 给别的容器 |
| streaming metrics 为空 | 先看输入数、quarantine；append 窗口要等 watermark 越过窗口结束，尾部窗口可能尚未发布 |
| 第二次 file-stream 不处理输入 | 同一个 checkpoint 已记住文件；覆盖同名文件不是新事件。用新文件名追加，或隔离的新实验 checkpoint |
| checkpoint 不兼容 | 是否修改了 source、状态算子、schema、shuffle 分区或查询结构；新实验用新 checkpoint |
| 单个 task 特别慢 | 热 key/大分区、spill、GC、sink；看 task 分位数而非平均 CPU |
| Kafka source 找不到 | Kafka connector Maven 坐标要匹配 Spark/Scala 二进制版本；看依赖下载日志 |

`approx_unique_users` 与精确 UV 不相等不是必然 bug。先确认你比较的是同一指标。

## Flink

| 现象 | 优先检查 |
|---|---|
| 作业停在 CREATED/SCHEDULED | TaskManager 是否注册、总 slot 是否满足并行度、内存是否够 |
| Kafka/文件 connector 不存在 | shaded JAR 构建是否成功、SQL Client 是否加载 connector JAR、版本是否匹配 |
| 目录有 `.inprogress` 但没有最终文件 | FileSink 等 checkpoint 或有界作业结束后提交；先查 checkpoint 成功数 |
| 窗口长时间不输出 | watermark、空闲分区、事件时间格式、持续流是否真的有足够新的 event time |
| `late/` 为空 | 生成“旧时间”不保证到达时已越过 watermark；要控制到达顺序和 watermark 推进 |
| 同窗口多行 | allowed lateness 允许更新快照；按窗口键 upsert，不能直接把所有行求和 |
| savepoint 恢复失败 | URI 是否所有节点可读、UID/state 类型/并行度/max parallelism 是否兼容 |
| 杀 TaskManager 后不恢复 | JobManager 还活着吗、restart strategy/slot/持久 checkpoint 是否可用 |

Flink CLI 前台运行时 Ctrl-C 可能只是退出客户端，不保证取消集群作业。先 `flink list`，再按真实 Job ID `flink cancel`。连续提交同一作业会导致多个作业同时向相同输出写入。

## Ray

| 现象 | 优先检查 |
|---|---|
| task 一直 pending | CPU/GPU/custom resource 声明与可用资源是否匹配；hard node affinity 的节点是否存活 |
| actor pool 报 CPU 不足 | 每 actor 保留 1 CPU，且代码为上游至少留 1 CPU；减 `RAY_SCORER_ACTORS` 或 `make ray-scale WORKERS=2` |
| object store/OOM | block/batch 太大、并发太高、`materialize()` 太多、driver `take_all()`/`ray.get()` 收集全量 |
| `/dev/shm` 太小 | Compose 为 Ray 配置共享内存；不要把默认小 shm 的容器 benchmark 当生产结果 |
| actor 无法反序列化 | 类/依赖是否所有节点都有、是否闭包捕获了不能序列化的句柄 |
| retry 后副作用重复 | retry 是至少一次执行可能性；输出/外部调用需幂等键，actor 内存也不等于持久事务 |
| `output already exists` | Ray Data 故意拒绝覆盖 run-id；换 `RAY_RUN_ID`，不要直接覆盖成功结果 |
| core 能跑，数据量大就 driver OOM | Core 练习会收集所有分区，这是教学 fan-in，不是 PB 架构；改用 Ray Data 分布式聚合/写出 |
| Kafka once 已退出却未看到后续消息 | 它捕获启动时终点，是有界摄取，不是持续流订阅 |

## 向同事求助时带什么

提供版本、目标命令、输入参数/seed、Job ID、输出与 checkpoint 路径、最早异常、source/processed/sink 计数、预期语义以及复现步骤。不要发送凭据、真实用户数据或整个生产日志目录。能用本仓库 20 条合成事件重现的问题，通常比 PB 级现场截图更容易定位。
