# 2026-09-05 验证记录

此页区分环境、静态检查、真实执行和学习者验收。版本可运行与业务正确是两项不同的检查。

## 已完成

- 宿主机：macOS 26.6.2（25G83）、arm64。
- Docker CLI / Server：29.7.2；Compose：5.5.0；授权 docker info 成功。
- Docker 分配 8 CPU、8,215,117,824 bytes 内存，约 7.65 GiB；建议逐个运行引擎，不同时满载。
- docker compose config 实际校验通过。
- 本机 Python 回归：31 passed，3 skipped。跳过两个 Spark 模块、一个 Ray 模块，原因是宿主 Python 没有相应依赖。
- 新增标准库 demo 与 11 项事务/CDC 测试实际运行通过，已包含在上面的 31 项中。
- Python 语法编译、Shell 语法、Compose 配置、Make 命令展开与本地 Markdown 链接检查通过。
- Lab 01–15 均通过初学者文档结构检查：学习目标、【重点】、【难点】、预期、分析、面试和验收标记齐全；文档中的具体 Make 目标也会与真实 Makefile 自动对照。
- `.github/workflows/quality.yml` 只安装 engine-neutral 依赖并运行快速检查；Spark/Ray 测试会按设计跳过，Flink Maven 测试不在该 job 中，因此不能把 CI 绿色解释为全引擎集成通过。
- Lab 02 新增的 `spark-inspect` / `spark-batch-test` Make 展开与检查脚本语法通过；由于 Spark 镜像尚未成功拉取，检查脚本的真实 Spark 执行仍待用户网络恢复后验收。
- Lab 15 的小型 JSONL 已用独立 Python 规则核对为 8 physical / 7 valid / 6 latest / 4 purchases / 5 groups / 6,400 cents；Spark 题目、答案、检查和 runner 通过 Python 语法检查，所有新 Make 目标可正确展开。
- 尝试构建 Flink 2.2.1/JDK 17 镜像来编译 Lab 15 Java 代码，但仍在 Docker Hub 获取 `maven:3.9.9-eclipse-temurin-17` OAuth token 时网络超时，尚未进入 Java 编译；宿主机只有 Java 8，不能用它替代课程固定的 JDK 17 验证。Flink API 签名已按 2.2 官方文档静态核对，真实 Maven 编译仍待网络恢复。
- Lab 14 的 namespace/RBAC、FlinkDeployment、RayCluster、RayJob YAML 均通过本地解析；版本绑定与文档链接回归通过。
- Kubernetes 客户端为 kubectl 1.36.1；当前没有 context，API 不可达，且未安装 Helm、kind/minikube。因此 Operator、CRD 和 Pod 尚未在真实集群执行，不能将静态 YAML 校验记作 K8s 集成通过。

## 构建与集成

`make spark-test` 已在允许访问 Docker 的环境尝试，**首次镜像构建失败，测试未执行**。失败发生在拉取基础镜像 metadata 的认证阶段：

```text
python:3.11.14-slim-bookworm
failed to fetch oauth token:
Post "https://auth.docker.io/token": dial tcp ...:443: i/o timeout
```

此时尚未执行 apt/pip 安装或 Spark 作业。证据只支持 Docker Hub 认证网络请求超时，不能据此判断 Spark 代码有误、镜像 tag 不存在或 macOS 不兼容。未擅自切换镜像源/代理，未操作原有非课程容器。

进一步在授权的宿主环境执行 `curl -I --connect-timeout 10 --max-time 20 https://auth.docker.io/token`，同样在连接阶段超时（exit 28）。这说明本次问题不只出现在 Docker 构建内部；具体是 DNS、路由、防火墙还是代理，需要结合用户网络配置进一步诊断，当前证据不够区分。

在 Docker Desktop 与宿主网络能访问 Docker Hub 后，从仓库根目录重试：

```bash
make spark-test
make spark-join
make spark-down
```

前者验证本地模式转换测试，第二条才是课程 standalone 多进程 Join 实验；两者不能相互代替。

Flink Maven、Ray 容器测试、Kafka 与三引擎完整 Pipeline，以及故障恢复/扩缩容未在本轮完成。后续按章节执行并保留实际输出；不要把“有 Docker”写成“所有实验已通过”。

## 没有验证的内容

- Lab 13 A–D 是合成故障指标，不是本机采样。
- SQLite demo 使用异常注入与关闭重开数据库，不是断电、kill -9 或分布式故障测试。
- 未做 TB/PB 压测、多机 HA、真实 CDC 连接器/事务湖表集成。
- Lab 14 尚未创建本地集群，也未实际安装 Flink/KubeRay Operator 或提交 Spark native K8s 作业。
- 未收到学习者实验报告与闭卷作答，尚不能判断个人掌握程度。
