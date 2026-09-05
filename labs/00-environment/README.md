# Lab 00：环境与第一条可验证 Pipeline

目标：理解本机、容器、driver/coordinator、worker 的区别，跑通不依赖引擎的参考链路。预计 30–45 分钟。所有命令都在仓库根目录运行。

## 1. 检查与构建

```bash
make help
make versions
make doctor
make build-common
make generate-exact
make reference
make test
```

预期观察：`doctor` 检查 Docker/Compose、CPU/内存、磁盘、端口及 Compose 配置；生成器输出逻辑事件数与物理记录数；reference 生成 `output/reference/manifest.json`；测试通过。

`make generate-exact` 默认生成 2,000 个逻辑事件、8 个文件，注入重复与非法记录，但关闭迟到。物理行数通常大于 2,000。不要用 `wc` 行数充当最终业务事件数。

本课程尚未在当前机器完成容器集成验证。即使暂时不能使用 Docker，也可先运行纯 Python 基线：

```bash
python3 tools/generate_events.py --events 2000 --late-rate 0
python3 tools/reference_pipeline.py
```

引擎实验请用 Docker 的固定环境，不要为了绕过环境检查在系统 Python 里混装所有依赖。参考实现使用标准库；Spark/Ray 脚本不是标准库脚本。

### 系统升级后的 Mac 安装检查（2026-09-03）

当前主机是 arm64、macOS 26.6.2（25G83），旧版本兼容门槛已解除。Docker.app 已安装；Docker 29.7.2、Compose 5.5.0、守护进程已确认可用，分配 8 CPU、约 7.65 GiB 内存。沙箱访问 socket 返回 permission denied，而授权只读检查成功，说明这是执行权限与服务状态的区别。[Docker 官方安装要求与 Apple Silicon 下载入口](https://docs.docker.com/desktop/setup/install/mac-install/)。

1. 若你已安装 Docker.app，跳过重复安装；否则从官方页面下载 Apple Silicon 安装器，按说明安装到 Applications。
2. 启动 Docker Desktop，需要时自己确认许可与安装权限，等引擎启动完成。
3. 在新终端运行下列只读检查，三个版本/信息命令都应该成功，再做镜像构建：

```bash
sw_vers
uname -m
docker --version
docker compose version
docker info
make doctor
```

建议 Docker 可用 4+ CPU、8+ GiB 内存，并按引擎依次启动。官方对 macOS 的支持随时间滚动，doctor 中旧系统最低版本检查不是完整的官方认证。

如果提示 command not found，检查 Docker Desktop 的 CLI 工具设置与 PATH；若提示 socket permission denied，检查当前执行环境权限，不能只反复重启 Docker，更不要用 chmod 777 放开 socket。不要盲目删除系统目录或旧链接。若切到 Linux，把仓库复制到 Linux 再运行；远程 Docker context 不会自动传送本机 bind mount。本课程不自动安装全局软件；JDK/Maven 放在镜像内。

等待安装时可先做 [Lab 12](../12-production-correctness/README.md)：`make production-demo production-test` 只需要 Python 标准库。

## 2. 看清进程

按顺序启动一个引擎即可：

```bash
make spark-up
make status
make spark-down
make flink-up
make status
make flink-down
make ray-up
make status
make ray-down
```

| 引擎 | 控制/协调 | 执行数据任务 | 本实验提交者 |
|---|---|---|---|
| Spark | master 分配资源；driver 构建与调度 DAG | worker 容器中的 executor | `spark-client` 中的 driver |
| Flink | JobManager 协调 job、checkpoint、恢复 | TaskManager 的 slots/subtasks | `flink-client` |
| Ray | head 上的集群服务 + 分布式调度组件 | head/worker 上的 task、actor | `ray-client` 经 Ray Client 连接 |

默认 Spark/Flink 都只有一个 worker 容器，但作业仍经网络交给独立进程执行；Ray head 也提供 CPU，默认还带一个 worker。它们是教学多进程/多容器集群，不是生产多主机高可用集群。

UI：Spark Master <http://localhost:18080>；Spark Driver <http://localhost:14040>（作业运行时）；Flink <http://localhost:18082>；Ray <http://localhost:18265>。Spark Worker 的 host 端口由 Docker 动态分配：

```bash
docker compose --env-file versions.env --file compose.yaml port --index 1 spark-worker 8081
```

所有已发布端口只绑定 `127.0.0.1`。教学集群没有配置认证/TLS，尤其 Ray Client 能提交执行代码；不要把这些端口直接开放到公网或不可信局域网。

## 3. 路径约定

仓库通过 bind mount 在所有容器中成为 `/workspace`。本机 `data/generated` 对应容器 `/workspace/data/generated`；`output` 和 `checkpoints` 同理。

这很方便，但不代表普通本地路径可跨真实机器共享。生产需要对象存储、HDFS 或正确配置的共享/持久卷。把 `/tmp/data` 只放在 driver 上，是最常见的“本机能跑、集群找不到文件”原因之一。

## 4. 资源与清理

建议 Docker 分配 4+ CPU、8+ GiB RAM、12+ GiB 磁盘。`make build` 一次构建全部镜像；内存有限时按章节使用 `build-spark` / `build-flink` / `build-ray`。

```bash
make down
```

此命令停止实验服务，保留 Kafka 的 named volume 和本机数据/输出。它不是清空实验数据的命令。不要对工作区根目录运行递归删除。

## 自测

1. `spark-client` 挂掉和 `spark-worker` 挂掉有什么区别？
2. 为什么所有 worker 都需要相同代码、依赖和数据访问权限？
3. 8 个 JSONL 文件是否一定等于 8 个最终 shuffle 分区？

<details><summary>参考答案</summary>

1. 前者是本实验 driver，可能终止整个应用；后者使 executor/task 丢失，driver 可重新调度任务。
2. 任务在 worker 执行，不能依赖仅在提交机存在的包、文件或凭据。
3. 不是。读取分区、算子并行度、shuffle 分区和输出文件数是不同层次，会受引擎优化影响。

</details>

完成标准：能够生成 reference manifest，说明每个容器职责，并知道输出与状态保留在哪里。下一步：[Lab 01](../01-contract/README.md)。
