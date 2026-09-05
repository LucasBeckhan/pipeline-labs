# Lab 14：Spark、Flink、Ray on Kubernetes

> 预计用时：4–6 小时。默认目标是你自己创建的本地 kind 或 minikube 集群。本课程**不假设当前 Mac 已安装 Helm/kind/minikube，也不假设已有可用 Kubernetes context**。

## 1. 本实验在课程中的位置

Lab 02、05、08 分别让你在 Docker Compose 环境运行 Spark、Flink、Ray。本实验不重写计算逻辑，而是学习它们映射到 Kubernetes 后的控制面、执行 Pod、RBAC、镜像、资源和状态恢复。

建议先完成：

- [Lab 02](../02-spark-batch/README.md)：Spark Driver/Executor 基础；
- [Lab 05](../05-flink-bounded/README.md)：Flink JobManager/TaskManager 基础；
- [Lab 08](../08-ray-core/README.md)：Ray Head/Worker、task/actor 基础；
- 故障部分建议先完成 [Lab 07](../07-flink-recovery/README.md) 和 [Lab 12](../12-production-correctness/README.md)。

**结论：Ray 可以运行在 Kubernetes 上，常见方式是 KubeRay。** Spark 自带 Kubernetes backend；Flink 可用 Native Kubernetes，也可用 Flink Kubernetes Operator；RayCluster/RayJob/RayService 由 KubeRay Operator 管理。

> **【重点】** Kubernetes 负责调度/重建 Pod；Spark/Flink/Ray 仍负责 DAG、task、计算状态和引擎级容错。Pod Ready 不等于作业正确。
>
> **【难点】** 要把三层证据分开：Kubernetes 资源状态、引擎作业/状态恢复、最终业务输出。只看其中一层会误判。

课程固定版本以 [versions.env](../../versions.env) 为准。官方入口：[Spark on Kubernetes](https://spark.apache.org/docs/4.2.0/running-on-kubernetes.html) · [Flink Native Kubernetes](https://nightlies.apache.org/flink/flink-docs-release-2.2/docs/deployment/resource-providers/native_kubernetes/) · [Flink Kubernetes Operator](https://nightlies.apache.org/flink/flink-kubernetes-operator-docs-release-1.16/) · [Ray on Kubernetes](https://docs.ray.io/en/latest/cluster/kubernetes/index.html)

## 2. 学习目标

完成后你应能：

1. 画出三种引擎的控制进程、执行进程和 Pod 创建者；
2. 用 namespace + ServiceAccount + Role/RoleBinding 解释最小权限；
3. 区分 Native 提交与 Operator 声明式 reconcile；
4. 解释镜像、`local://`、PVC/对象存储与 Mac bind mount 的边界；
5. 从 events/describe/logs 区分 Pending、ImagePullBackOff、RBAC Forbidden 和 OOMKilled；
6. 解释 requests/limits 与引擎内部 CPU/slot/resource 声明不一致的后果；
7. 安全创建、观察并清理本地实验资源，不误操作其他 context。

## 3. 文件地图与阅读顺序

| 顺序 | 文件 | 作用 |
|---:|---|---|
| 1 | [k8s-doctor.sh](../../scripts/k8s-doctor.sh) | 只读检查 kubectl、context、API、节点、可选 CRD 和本地工具 |
| 2 | [namespace-rbac.yaml](manifests/namespace-rbac.yaml) | namespace、ServiceAccount、namespaced Role/RoleBinding |
| 3 | [flinkdeployment.yaml](manifests/flinkdeployment.yaml) | Flink Operator 的 `FlinkDeployment` 示例 |
| 4 | [raycluster.yaml](manifests/raycluster.yaml) | KubeRay 的常驻 RayCluster 示例 |
| 5 | [rayjob.yaml](manifests/rayjob.yaml) | KubeRay 的临时 RayJob 示例 |
| 6 | [Makefile](../../Makefile) 的 `k8s-doctor` | 脚本入口；本实验没有隐藏的一键安装/删除目标 |

先读 YAML 的 `kind/metadata/spec`，再执行；不要在不理解 context、namespace 和镜像来源时直接 apply。

## 4. 两条学习路径

如果当前没有集群或镜像网络受阻，可以先完成路径 A，不要伪造运行结果：

- **路径 A（设计与只读）**：运行 doctor、阅读 manifests、手画控制面、完成资源/排障题；
- **路径 B（完整动手）**：创建本地集群，安装 Operator，实际 apply/观察/清理。

Spark Native 和 Flink Native 章节还需要宿主机相应 CLI/发行包与可用镜像；仓库的 Compose client 默认没有挂载 kubeconfig，不能直接假定是 K8s 提交客户端。Operator/KubeRay 章节更适合第一次本地实操。

## 5. 第 0 阶段：只读检查，绝不先创建资源

### 第 0.1 步：确认目录和固定版本

```bash
cd /path/to/pipline  # 替换成你电脑上的实际仓库路径
make versions
```

目的：确认使用仓库固定的 Spark/Flink/Ray/Operator 版本，而不是把不同版本的文档字段混用。

预期：看到 `SPARK_VERSION`、`FLINK_VERSION`、`RAY_VERSION`、`FLINK_KUBERNETES_OPERATOR_VERSION`、`KUBERAY_OPERATOR_VERSION`。

分析：版本变化会影响 CRD 字段、镜像 tag 和命令。遇到 schema 拒绝时先对照实际 CRD 的 `kubectl explain`，不要凭记忆改字段。

### 第 0.2 步：运行只读 doctor

```bash
make k8s-doctor
```

目的：脚本只检查，不安装 Operator、不创建 namespace、不改变 context。实际运行文件是 `scripts/k8s-doctor.sh`。

可能出现的正常分支：

- `fail kubectl is required`：尚未安装 kubectl；
- `fail no current Kubernetes context`：客户端存在，但没有选中集群；
- `fail Kubernetes API is not reachable`：context 指向的集群未启动、网络不可达或凭据失效；
- `info helm/kind/minikube is not installed`：可选工具缺失；
- `ok Kubernetes API is reachable`：才可以继续资源操作。

如何分析：doctor 非零退出不等于课程代码坏了。按输出区分“没有客户端”“没有 context”“API 不可达”“Operator CRD 未安装”。当前是否有集群必须以本次输出为准。

若 Mac 已安装 Homebrew，可按官方支持的包管理方式补齐本地工具：

```bash
brew install kubectl helm kind
kubectl version --client
helm version
kind version
```

这里选择 kind，所以 minikube 不是必装项。安装后重新打开终端或刷新 PATH，再运行 `make k8s-doctor`。kubectl 客户端应与集群控制面相差不超过一个 minor 版本；不要为了追求“最新”而忽略兼容性。参考 [Kubernetes macOS kubectl 安装](https://kubernetes.io/docs/tasks/tools/install-kubectl-macos/)、[Helm 安装](https://helm.sh/docs/intro/install/) 和 [kind Quick Start](https://kind.sigs.k8s.io/docs/user/quick-start/)。

### 第 0.3 步：亲自确认目标集群

只有 `kubectl` 可用时执行：

```bash
kubectl config current-context
kubectl cluster-info
kubectl get nodes
```

目的：防止把教学 YAML apply 到公司或其他集群。

预期：明确看到要使用的本地 context 名称；若不是自己创建的本地实验集群，停止后续 apply。

> **安全边界：** 引擎作业统一放在 `pipeline-lab` namespace。安装 Operator 还会创建 `flink-system`/`ray-system`、CRD 和所需的集群级 RBAC，所以只应在你自己的专用本地集群执行。不要用 `cluster-admin` 绕过工作负载权限，也不要把示例直接用于生产。

## 6. 第 1 阶段：创建本地练习集群

Mac 上先启动 Docker Desktop，并建议为 Docker Desktop 预留约 6–8 GiB 内存。kind 与 minikube 二选一，不必同时创建。

### 方案 A：kind

```bash
kind create cluster --name pipeline-lab
kubectl config use-context kind-pipeline-lab
kubectl wait --for=condition=Ready nodes --all --timeout=120s
```

目的：在 Docker 容器中创建单节点练习集群，并显式切换到它。

预期：`kubectl get nodes` 显示一个 `Ready` 节点，context 是 `kind-pipeline-lab`。

分析：创建失败先看 Docker Desktop 状态、磁盘/内存和镜像拉取网络；不要直接增加 Kubernetes 权限。

### 方案 B：minikube

```bash
minikube start --profile pipeline-lab --cpus=4 --memory=6144
kubectl config use-context pipeline-lab
kubectl wait --for=condition=Ready nodes --all --timeout=120s
```

目的与预期同上。context 的实际名称以 `kubectl config get-contexts` 为准；若命令提示了不同名称，以实际输出为准。

### 创建后再验一次

```bash
make k8s-doctor
kubectl get nodes -o wide
```

只有 API reachable 且节点 Ready 才继续。单节点集群只能验证控制机制，不能证明多节点吞吐、跨区恢复和生产 HA。

## 7. 第 2 阶段：namespace 与最小 RBAC

### 第 2.1 步：先读清单

```bash
nl -ba labs/14-kubernetes/manifests/namespace-rbac.yaml
```

目的：确认它只创建 `pipeline-lab` namespace、`pipeline-runner` ServiceAccount、一个 namespaced Role 和 RoleBinding。

重点字段：

- Role 的 resources 只有 `pods`、`pods/log`、`services`、`configmaps`；
- RoleBinding 把 Role 绑定给同 namespace 的 ServiceAccount；
- 没有 ClusterRoleBinding，也没有 cluster-admin。

### 第 2.2 步：apply 并验证权限

先再看一次 context，然后执行：

```bash
kubectl config current-context
kubectl apply -f labs/14-kubernetes/manifests/namespace-rbac.yaml
kubectl get serviceaccount,role,rolebinding -n pipeline-lab
kubectl auth can-i create pods --as=system:serviceaccount:pipeline-lab:pipeline-runner -n pipeline-lab
kubectl auth can-i create pods --as=system:serviceaccount:pipeline-lab:pipeline-runner -n default
```

目的：验证权限只在课程 namespace 内生效。

预期：第一条 `can-i` 为 `yes`，第二条应为 `no`。若不是，停止并检查当前 context 和已有集群级权限；不要继续扩权。

> **【重点】** Spark Driver 需要用 K8s API 创建/观察 Executor Pod 等资源；ServiceAccount 是工作负载身份，Role/RoleBinding 定义其 namespace 权限。

## 8. 三种控制模型先对比

| 引擎 | 控制进程 | 执行进程 | 谁创建/管理 Pod | 计算状态由谁负责 |
|---|---|---|---|---|
| Spark native K8s | 每应用一个 Driver Pod | Executor Pods | Driver 通过 K8s API 创建 Executor | Spark stage/task 与重算 |
| Flink application cluster | JobManager Pod | TaskManager Pods | Native client 或 Operator | Flink checkpoint/savepoint |
| Ray + KubeRay | Ray Head Pod | Ray Worker Pods | KubeRay Operator；Ray 再调度 task/actor | Ray task lineage/actor 设计与应用持久化 |

闭卷画一次：提交客户端 → API Server/Operator → 控制 Pod → 执行 Pod → 外部状态/输出。Kubernetes 的 Pod 重建不自动代替 Flink checkpoint、外部 sink 事务或 Ray actor 持久化。

## 9. 第 3 阶段：Spark Native Kubernetes

这一节是**进阶实操**。当前仓库 Compose Spark 镜像服务于本地课程，未经验证不能直接当 Spark K8s runtime 镜像。请用 Spark 官方发行包自带工具构建适合 K8s 的镜像，或使用与你版本/架构匹配且已验证内容的镜像。

### 第 3.1 步：检查镜像和 API 地址

```bash
kubectl cluster-info
```

根据真实输出设置，不要照抄占位符：

```bash
export K8S_API_SERVER='k8s://https://实际API地址和端口'
export SPARK_K8S_IMAGE='你已构建并能被集群拉取的Spark-4.2.0镜像'
```

镜像内必须真实存在示例 JAR。`local://` 表示文件已经在容器镜像里，不是 Mac 本地路径。

### 第 3.2 步：提交 SparkPi

```bash
spark-submit \
  --master "$K8S_API_SERVER" \
  --deploy-mode cluster \
  --name pipeline-spark-pi \
  --class org.apache.spark.examples.SparkPi \
  --conf spark.kubernetes.namespace=pipeline-lab \
  --conf spark.kubernetes.authenticate.driver.serviceAccountName=pipeline-runner \
  --conf spark.kubernetes.container.image="$SPARK_K8S_IMAGE" \
  --conf spark.executor.instances=2 \
  --conf spark.executor.cores=1 \
  --conf spark.executor.memory=1g \
  local:///opt/spark/examples/jars/spark-examples_2.13-4.2.0.jar
```

目的：观察 cluster deploy mode 中 Driver/Executor 的 Pod 生命周期。

预期：出现一个 `spark-role=driver` Pod，作业运行时出现 Executor Pods，Driver 日志最终包含 Pi 近似值。短作业的 Executor 可能很快结束，需及时观察。

```bash
kubectl get pods -n pipeline-lab -w
kubectl logs -n pipeline-lab -l spark-role=driver --tail=200
kubectl get pods -n pipeline-lab -l spark-role=executor
```

分析：

- `Forbidden`：看 Driver ServiceAccount 与 Role；
- `ImagePullBackOff`：看镜像名、架构、registry 凭据/网络；
- `local://...jar not found`：镜像内容不匹配；
- Executor Pending：看 requests 与节点 allocatable，而非只看宿主机总内存。

迁移本课程 [batch_pipeline.py](../spark/batch_pipeline.py) 时，要把代码/依赖打入镜像，并把输入输出改为所有 Pod 可访问的 PVC 或对象存储；Mac 的 `/workspace/data` 不会自动出现在 K8s 节点。

## 10. 第 4 阶段：Flink Native 与 Flink Operator

### 第 4.1 步：理解 Native Application Mode

宿主机有 Flink 2.2.1 CLI，且镜像内有目标 JAR 时，可使用：

```bash
export FLINK_K8S_IMAGE='包含目标JAR的Flink-2.2.1镜像'

flink run-application \
  --target kubernetes-application \
  -Dkubernetes.cluster-id=pipeline-flink-example \
  -Dkubernetes.namespace=pipeline-lab \
  -Dkubernetes.service-account=pipeline-runner \
  -Dkubernetes.container.image="$FLINK_K8S_IMAGE" \
  -Dtaskmanager.numberOfTaskSlots=2 \
  -Dparallelism.default=2 \
  local:///opt/flink/examples/streaming/StateMachineExample.jar
```

目的：由 CLI 创建 application cluster。Application Mode 通常一项作业对应一个集群生命周期；Session Mode 多作业共享集群，隔离和升级边界不同。

预期：JobManager/TaskManager Pod 出现，JobManager REST 可看到作业。JAR 路径必须在镜像内真实存在。

### 第 4.2 步：安装固定版本 Operator

```bash
helm repo add flink-operator-repo \
  https://downloads.apache.org/flink/flink-kubernetes-operator-1.16.0/
helm repo update
helm install flink-kubernetes-operator \
  flink-operator-repo/flink-kubernetes-operator \
  --namespace flink-system \
  --create-namespace \
  --set webhook.create=false
```

目的：安装 Flink CRD 和 reconciliation controller。为减少本地依赖，课程关闭 webhook；生产应按官方文档配置 cert-manager/webhook。

预期：

```bash
kubectl get pods -n flink-system
kubectl api-resources | grep -E 'FlinkDeployment|FlinkSessionJob'
kubectl explain flinkdeployment.spec
```

Operator Pod 应 Running，API resources 中出现 CRD。若 Helm 报 release 已存在，用 `helm list -n flink-system` 查清现状，不要重复安装不同版本。

### 第 4.3 步：读并提交 FlinkDeployment

```bash
nl -ba labs/14-kubernetes/manifests/flinkdeployment.yaml
kubectl apply -f labs/14-kubernetes/manifests/flinkdeployment.yaml
kubectl get flinkdeployments -n pipeline-lab
kubectl get pods -n pipeline-lab -l app=pipeline-flink-example
```

目的：观察声明式 CR 如何被 Operator reconcile 成 JobManager/TaskManager 资源。

预期：CR 被接受，Operator 创建相关 Pod；示例使用固定 Flink 镜像和镜像内的 `StateMachineExample.jar`。首次需要从 registry 拉镜像。

继续观察：

```bash
kubectl describe flinkdeployment pipeline-flink-example -n pipeline-lab
kubectl logs -n pipeline-lab deployment/pipeline-flink-example --tail=200
kubectl port-forward -n pipeline-lab service/pipeline-flink-example-rest 8081:8081
```

浏览 <http://localhost:8081>；`port-forward` 占用当前终端，按 Ctrl-C 只停止转发，不停止作业。

重点读 CR：`spec.image`、JM/TM resources、`jarURI`、parallelism、state、upgradeMode。示例是 stateless 教学作业；有状态生产升级需稳定 operator UID，以及 Pod 重建后仍可访问的 checkpoint/savepoint 存储。

故障练习：只在本地集群删除一个 TaskManager Pod，分别记录 Kubernetes 重建时间与 Flink 作业/状态恢复时间。Pod 重建不等于 checkpoint 已恢复，也不证明 sink 无重复。

## 11. 第 5 阶段：Ray on Kubernetes（KubeRay）

KubeRay 提供：

- `RayCluster`：管理 Head/Worker 集群生命周期；
- `RayJob`：创建/选择集群、提交 entrypoint、跟踪并清理批作业；
- `RayService`：面向 Ray Serve 服务的滚动升级/高可用控制。

### 第 5.1 步：安装 KubeRay Operator

```bash
helm repo add kuberay https://ray-project.github.io/kuberay-helm/
helm repo update
helm install kuberay-operator kuberay/kuberay-operator \
  --version 1.7.0 \
  --namespace ray-system \
  --create-namespace
```

验证：

```bash
kubectl get pods -n ray-system
kubectl api-resources | grep -E 'RayCluster|RayJob|RayService'
```

预期：Operator Pod Running，三类 CRD 可见。若 CRD 不存在，先看 Operator 日志和 Helm release，不要直接修改示例 apiVersion。

### 第 5.2 步：运行 RayCluster

```bash
nl -ba labs/14-kubernetes/manifests/raycluster.yaml
kubectl apply -f labs/14-kubernetes/manifests/raycluster.yaml
kubectl get rayclusters -n pipeline-lab
kubectl get pods -n pipeline-lab -l ray.io/cluster=pipeline-ray
kubectl logs -n pipeline-lab -l ray.io/node-type=head --tail=100
```

目的：观察一个 Head、一个 Worker 的资源映射。Head 配置 `num-cpus=0`，Kubernetes 请求的 1 CPU 留给控制面，不承接普通 Ray task。

预期：Head/Worker Pod Running，RayCluster status 可用。首次拉取 `rayproject/ray:2.58.0` 可能耗时。

```bash
kubectl port-forward -n pipeline-lab service/pipeline-ray-head-svc 8265:8265
```

访问 <http://localhost:8265>。按 Ctrl-C 结束转发。不要把 Ray Client、Dashboard 或 GCS 端口直接公开到公网。

### 第 5.3 步：运行 RayJob

```bash
nl -ba labs/14-kubernetes/manifests/rayjob.yaml
kubectl apply -f labs/14-kubernetes/manifests/rayjob.yaml
kubectl get rayjobs -n pipeline-lab -w
```

目的：观察 RayJob 创建临时 RayCluster、提交 0–7 平方任务、完成后关闭集群，并在 300 秒后清理 RayJob 的生命周期。

另开终端检查：

```bash
kubectl get pods -n pipeline-lab --show-labels
kubectl get rayjob pipeline-ray-job -n pipeline-lab -o jsonpath='{.status.jobStatus}{"\n"}'
kubectl logs -n pipeline-lab -l job-name=pipeline-ray-job --all-containers --tail=200
```

预期业务输出：

```text
RESULT [0, 1, 4, 9, 16, 25, 36, 49]
```

不同 KubeRay 版本生成的 submitter 标签可能不同；若标签查不到日志，从 `--show-labels` 找真实 Pod 名，再用 `kubectl logs -n pipeline-lab <真实Pod名>`。

迁移课程 Ray Data 作业还需处理代码/依赖镜像、共享数据、对象存储凭据、输出提交协议。Compose bind mount 和本地 rename 不能原样搬到多节点 K8s。

## 12. 镜像为什么“本机有，集群却拉不到”

Docker Desktop 本地 daemon、kind 节点容器、minikube runtime 和远程 registry 是不同边界。

- kind：`kind load docker-image <真实镜像名> --name pipeline-lab`；
- minikube：`minikube image load <真实镜像名> --profile pipeline-lab`；
- 远程/多节点：推送到所有节点可访问且有凭据的 registry。

`ImagePullBackOff` 排查：

```bash
kubectl describe pod -n pipeline-lab <真实Pod名>
kubectl get events -n pipeline-lab --sort-by=.lastTimestamp
```

看完整 image 名、tag、CPU 架构、pull secret、DNS/代理和 registry 限流。若 Docker Hub `auth.docker.io` 超时，说明镜像层尚未就绪，不是 Spark/Flink/Ray 代码异常。

## 13. 资源、存储与统一排障

### 13.1 requests/limits 与引擎声明

- requests 决定 Kubernetes 调度和 QoS 基础；
- limits 是容器可用上限，内存超限可能 OOMKilled，CPU limit 可能节流；
- Spark executor cores/memory、Flink slots/process memory、Ray logical resources 还必须与 Pod 配额一致；
- 引擎宣称 4 CPU，但 Pod limit 1 CPU，不会凭空得到 4 个物理核，只会产生争用/节流。

### 13.2 存储用途

| 存储 | 合适用途 | 关键边界 |
|---|---|---|
| `emptyDir` | 可重算的本地临时文件/shuffle | Pod 删除后消失；不用于唯一 checkpoint |
| PVC | 需在 Pod 重启后保留的文件 | 访问模式、吞吐、区域绑定、并发写 |
| 对象存储 | checkpoint/savepoint、输入、最终数据的常见选择 | 一致性、提交协议、凭据、吞吐与成本 |

### 13.3 统一证据命令

```bash
kubectl get pods -n pipeline-lab -o wide
kubectl get events -n pipeline-lab --sort-by=.lastTimestamp
kubectl describe pod -n pipeline-lab <真实Pod名>
kubectl logs -n pipeline-lab <真实Pod名> --previous
kubectl top pods -n pipeline-lab
```

目的与分析：

- Pending：看 scheduler Events 中 Insufficient cpu/memory、taint/affinity/PVC；
- ImagePullBackOff：看 registry、tag、架构和凭据；
- Forbidden：看请求使用的 ServiceAccount 和 RBAC verb/resource/namespace；
- OOMKilled：看 lastState、limit、引擎峰值与日志；
- CrashLoopBackOff：先读当前/previous logs，再看探针和启动参数。

`kubectl top` 依赖 Metrics Server；没有输出不等于 CPU/内存为 0。

## 14. 动手练习：先回答，再看要点

### 练习 1：三种控制 Pod 故障有什么不同？

分别描述 Spark Driver、Flink JobManager、Ray Head 与一个 Executor/TaskManager/Worker 失败的影响。

<details><summary>参考要点</summary>

执行 Pod 通常可由控制面重建并重算/恢复 task；控制 Pod 持有调度和作业生命周期，恢复要求各引擎特定 HA/状态配置。Kubernetes 重建容器只恢复进程，不自动恢复外部副作用或业务正确性。

</details>

### 练习 2：扩 Pod 数为什么吞吐不一定增加？

<details><summary>参考要点</summary>

可能受 Kafka partitions、单热 key、下游 sink、shuffle 网络、对象存储限流、Flink slots、Ray actor 模型内存或串行控制逻辑限制；还可能因调度/序列化开销而变慢。先找瓶颈和可并行上限。

</details>

### 练习 3：设计一次受控执行 Pod 删除

在自己的本地集群，选择一个执行 Pod，先保存状态和业务基线，再删除一次并观察重建。不要删除控制 Pod，也不要在其他集群操作。

<details><summary>合格证据</summary>

故障前后 Pod UID/时间、K8s events、引擎作业状态、checkpoint/重算证据、最终业务输出和重复/丢失检查。只有“新 Pod Running”不合格。

</details>

### 练习 4：写四条 runbook

把 ImagePullBackOff、Pending、OOMKilled、RBAC Forbidden 写成“现象 → 最少证据 → 根因 → 修复 → 验收 → 回滚”。

## 15. 生产常见问题与面试要点

<details><summary>Operator 与直接 CLI 提交的区别？</summary>

CLI 是命令式创建/提交；Operator 用 CR 描述期望状态并持续 reconcile，适合声明式升级、状态观测和 GitOps。Operator 不是引擎本身，仍需正确镜像、状态存储、RBAC 和业务语义。

</details>

<details><summary>为什么不能给 Driver/Operator cluster-admin？</summary>

攻击面和误操作范围过大。按 namespace、resource、verb 配最小权限，并分离提交者与运行身份；生产还需 NetworkPolicy、Pod Security、secret 管理和审计。

</details>

<details><summary>Flink Pod 重建为什么不等于状态恢复？</summary>

状态是否恢复取决于最近成功 checkpoint/savepoint 是否持久可访问、source 是否可回放、算子 UID/拓扑兼容、sink 提交协议。Pod 只是进程载体。

</details>

<details><summary>Ray on K8s 如何部署？</summary>

通常安装 KubeRay Operator，用 RayCluster 管集群、RayJob 管批作业、RayService 管 Serve。Kubernetes 调度 Pod，Ray Head 在集群内调度 task/actor；需要对齐 Pod requests/limits 与 Ray logical resources，并为 actor/外部状态单独设计恢复。

</details>

<details><summary>本地单节点实验能证明生产 HA/性能吗？</summary>

不能。它能验证 YAML、RBAC、controller reconciliation 和基本 Pod 生命周期；无法证明多节点网络/存储吞吐、跨区故障、真实数据规模、升级兼容、安全和 SLO。

</details>

## 16. 验收清单

- [ ] `make k8s-doctor` 的每一行我都能解释，且没有把未安装工具说成代码错误；
- [ ] 每次 apply/delete 前都确认 context；
- [ ] 能画 Spark、Flink、Ray 的控制/执行 Pod 和创建者；
- [ ] 能解释 namespace-rbac.yaml 的四类资源与最小权限；
- [ ] 至少完成 Flink Operator 或 KubeRay 一条实际路径；若受环境阻塞，明确记录而不伪造；
- [ ] 保存 CR status、Pod、events、日志和业务输出三层证据；
- [ ] 能排查 Pending、ImagePullBackOff、Forbidden、OOMKilled；
- [ ] 能解释 emptyDir/PVC/对象存储的适用边界；
- [ ] 完成一个受控执行 Pod 恢复实验并做业务验收；
- [ ] 能说明单节点结果不能外推到生产。

## 17. 清理：先确认 context，再删除

以下命令会删除实验资源。只在确认是自己的 `pipeline-lab` 本地集群时执行。

先删除单个 CR（若创建过）：

```bash
kubectl config current-context
kubectl delete rayjob pipeline-ray-job -n pipeline-lab --ignore-not-found
kubectl delete raycluster pipeline-ray -n pipeline-lab --ignore-not-found
kubectl delete flinkdeployment pipeline-flink-example -n pipeline-lab --ignore-not-found
```

若 Operator 是本实验安装且不再使用：

```bash
helm uninstall flink-kubernetes-operator -n flink-system
helm uninstall kuberay-operator -n ray-system
```

Helm 卸载后某些 chart 的 CRD 或空 namespace 可能仍保留。专用 kind/minikube 集群最完整、最安全的清理方式是删除整个练习集群；不要在共享集群手工批量删除 CRD。

删除 namespace 会删除其中所有实验资源和状态，属于破坏性操作：

```bash
kubectl delete namespace pipeline-lab
```

若整个 kind 集群就是本实验专用，最后可删除：

```bash
kind delete cluster --name pipeline-lab
```

若使用 minikube：

```bash
minikube delete --profile pipeline-lab
```

不要同时执行两种集群清理；选择实际创建的那一种。清理后运行 `kubectl config current-context`，确认当前 context 没有意外切到生产环境后继续其他操作。
