# Lab 08：Ray Core 的 Task、ObjectRef、Actor、调度与重试

预计用时：60–90 分钟。本章从 Flink 的“持续流状态”切换到 Ray 的“通用 Python 分布式执行”。

## 0. 本实验在课程中的位置

前几章使用 Spark/Flink 的高级数据处理 API。本章先不用 Ray Data，而是直接学习 Ray Core 四个原语：

```text
普通 Python 函数 → @ray.remote Task → ObjectRef
普通 Python 类   → @ray.remote Actor → 有状态远程对象
```

本实验按文件并行读取，把小结果汇总到 driver，并用 actor 记录审计信息。它适合看清任务提交、对象传递、调度和 retry；下一章 [Lab 09](../09-ray-data/README.md) 才用 Ray Data 构建更接近生产的 block 流水与 actor-pool 批推理。

> **【重点】** `.remote()` 返回的是未来结果引用 `ObjectRef`，`ray.get()` 才阻塞取值。先提交所有任务、后统一 get，才能形成并发。
>
> **【难点】** retry 只能重新执行任务，不能自动撤销已经写入数据库、文件或外部 API 的副作用。可重试任务必须幂等，或使用事务/提交协议。

## 1. 学习目标

完成后应能：

1. 区分 driver、head、worker、task、actor 和 object store；
2. 指出 `core_pipeline.py` 的 fan-out 与 fan-in 边界；
3. 解释 `ObjectRef` 的异步含义与自动解引用；
4. 说明 task 与 actor 的适用场景；
5. 用 Dashboard 和 `worker_node_ids` 证明任务真实分布到多个 Ray node；
6. 注入一次应用异常并观察自动 retry；
7. 指出本示例不能直接扩展到 TB/PB 的 driver 瓶颈。

## 2. 前置条件与环境检查

- 位于仓库根目录；
- Docker Desktop 已运行，建议 4 CPU、8 GiB 内存；
- 已完成 Lab 01，理解校验、去重、窗口指标的共同业务契约；
- Python 基础包括函数、类、列表推导和异常。

执行：

```bash
test -f Makefile && echo "repository root: OK"
make doctor
make versions
```

**目的：** 确认 Docker/端口，并查看固定 Ray/Python 版本。

**预期：** 环境检查通过。第一次执行 `make ray-core`、`make ray-data` 等 Ray 目标会构建镜像并安装依赖，网络慢与任务计算慢要分开判断。

本章文件：

- 主程序：[core_pipeline.py](../ray/core_pipeline.py)
- 共同规则：[event_model.py](../../common/event_model.py)
- 数据生成器：[generate_events.py](../../tools/generate_events.py)
- Ray 服务定义：[compose.yaml](../../compose.yaml)
- 启动脚本：[cluster-up.sh](../../scripts/cluster-up.sh)

## 3. 先理解本地 Ray 拓扑

默认 `make ray-up` 启动：

| 组件 | compose 服务 | 本实验资源/职责 |
|---|---|---|
| Head node | `ray-head` | Ray 控制面，同时声明 1 CPU，所以也可执行 task |
| Worker node | `ray-worker` | 默认 1 个容器，每个声明 2 CPU |
| Driver/client | `ray-client` | 执行 Python 主程序，通过 `ray://ray-head:10001` 连接集群 |
| Dashboard | head 的 8265 映射到宿主 18265 | <http://localhost:18265> |

> **【重点】** “head”不必然是完全不计算的纯控制节点。本仓库明确给 head 配了 1 CPU，所以调度器可以把 task 放到 head。

这些容器都在同一台 Mac 上。它们可验证多进程/多节点调度机制，但不能证明真实多主机网络、磁盘和线性扩展性能。

## 4. 实验一：运行基线并看懂输出

### 步骤 1：生成确定性输入和独立参考

```bash
make generate-exact
make reference
```

**目的：** 生成固定 seed、无注入迟到的 8 个 JSONL 输入分片，并由不依赖 Ray 的 Python oracle 计算共同业务结果。

**预期：** `data/generated/` 有 `events-*.jsonl` 和生成 manifest；`output/reference/manifest.json` 存在。

**分析：** `generate-exact` 仍可能包含重复和非法业务记录；“exact”只表示关闭 late 注入，便于三引擎严格对账。Ray Core 输出格式与 `verify-ray` 所需 Ray Data run 格式不同，所以本章不会对 `core.json` 直接执行 `make verify-ray`。

### 步骤 2：启动集群并运行 Core 程序

```bash
make ray-core
```

这个 Make 目标实际会：

1. 构建 Ray 镜像（若尚未构建）；
2. 启动 `ray-head`、一个 `ray-worker`、`ray-client`；
3. 在 client 容器执行 `python labs/ray/core_pipeline.py`；
4. 输入 `/workspace/data/generated`，写 `/workspace/output/ray/core.json`。

**预期：** 命令最终打印不含完整 metrics 的 JSON 摘要和 `output=...`；宿主机出现 `output/ray/core.json`。

查看结果：

```bash
python3 -m json.tool output/ray/core.json
```

关注：

- `physical_records`：实际读取行数，含重复和非法；
- `valid_records_after_dedup`：先校验、再去重后的记录数；
- `high_risk_records`：共同伪模型得分至少 0.5 的数量；
- `worker_node_ids`：实际执行文件任务的 node ID 集合；
- `audit`：每个输入文件的物理行数、非法数和执行 node；
- `metrics`：共同五分钟指标。

**如何分析：** 每个输入文件只在 audit 出现一次，是因为 actor 按文件路径覆盖记录；并不代表远程函数底层绝对只执行一次。retry 可能重做计算。

### 步骤 3：用 Dashboard 关联运行时

打开 <http://localhost:18265>，查看 Nodes、Tasks、Actors、Object Store。

**目的：** 把代码里的 remote task/actor 映射到运行时节点、状态和资源。

**预期：** 能看到 head 和 worker、`load_partition` tasks、一个 `AuditActor`。作业很快结束时历史 task 可能在 Dashboard 的 completed 视图中。

**分析：** 8 个输入分片形成 8 个 load tasks；不等于每条事件一个 task。细粒度到每行远程调用会被调度/序列化开销淹没。

## 5. 跟着执行顺序读代码

### 步骤 4：先从 `main()` 画主流程

阅读顺序：

1. `ray.init(address=...)`：client 连接现有集群；
2. `glob("*.jsonl")`：driver 列出输入分片；
3. `alive_compute_nodes()`：找到 Alive 且 CPU>0 的 nodes；
4. `ray.put(shared_rules)`：把共享不可变配置放进 object store；
5. `AuditActor.remote()`：创建长寿命 actor；
6. 循环提交所有 `load_partition.remote(...)`：fan-out；
7. `ray.get(futures)`：等待所有分片：fan-in；
8. driver 上校验、去重、聚合并写 JSON；
9. `ray.shutdown()`：关闭 client 连接，不是关闭整个集群。

画成图：

```text
driver: paths + shared_rules(ObjectRef) + AuditActor handle
       ├── load_partition(file 0) ──┐
       ├── load_partition(file 1) ──┤
       └── ...                      ├─ ray.get → driver 全量列表 → 聚合/写文件
AuditActor ← 每个 task 的 record.remote ─┘
```

### 步骤 5：比较并发与串行写法

本项目的并发写法：

```python
futures = [load_partition.remote(path, ...) for path in paths]
partitions = ray.get(futures)
```

下面写法会在循环每次都等待，使 fan-out 退化为串行：

```python
for path in paths:
    result = ray.get(load_partition.remote(path, ...))
```

**判断标准：** `.remote()` 提交和 `ray.get()` 阻塞的位置，决定并发边界。只加 `@ray.remote` 并不自动保证整个业务并行。

### 步骤 6：理解 ObjectRef

`ray.put(shared_rules)` 返回 ObjectRef。它可以避免 driver 为多个 task 反复序列化同一份大对象。顶层 ObjectRef 作为 task 参数时会自动解引用，因此 `load_partition` 内拿到的是字典。

Object store 是 Ray 进程/节点间交换不可变对象的机制，不是数据库、数据湖或永久备份。引用丢失、节点故障、对象溢写和重建能力都需结合实际部署分析。

### 步骤 7：理解 Actor

`AuditActor` 是有状态长寿命远程对象：

- 普通 task 适合无状态、可独立重试的函数；
- actor 适合模型只加载一次、连接复用、按实体维护状态；
- actor 的 Python 字典只是进程内内存，不自动等于持久状态；
- actor 被杀或重建后，业务状态如何恢复需要应用自己设计。

本项目按 `path` 覆盖 audit，而不是每次 retry 都 `count += 1`，所以重复 task 尝试不会简单放大审计计数。这是应用层幂等思想。

## 6. 实验二：扩成两个 worker

### 步骤 8：缩放并重跑

```bash
make ray-scale WORKERS=2
make ray-core
python3 -m json.tool output/ray/core.json
```

**目的：** 增加第二个 worker 容器，观察文件 task 在更多 node 上执行。

**预期：** 集群有 head（1 CPU）+ 两个 workers（各 2 CPU）。`worker_node_ids` 通常包含多个 ID，audit 展示输入文件轮转到不同节点。

**如何分析：** 代码对 `alive_compute_nodes()` 返回的 nodes 使用 hard node affinity，并按文件轮转，因此演示更确定。生产通常让调度器自由放置，除非确有数据局部性、GPU/硬件或合规约束。hard affinity 指定节点失败时也会限制重新放置，容错策略必须一起设计。

不要把一次小数据变快/变慢当扩展性结论：新增容器仍共享同一台 Mac 的 CPU、内存和磁盘。

## 7. 实验三：注入一次失败并观察 Retry

### 步骤 9：使用新输出目录触发一次异常

```bash
docker compose --env-file versions.env --file compose.yaml exec -T ray-client \
  python labs/ray/core_pipeline.py \
  --input /workspace/data/generated \
  --output /workspace/output/ray/retry-01/core.json \
  --inject-failure
```

`load_partition` 装饰器配置了 `max_retries=2, retry_exceptions=True`。第一个分片首次执行会：

1. 在输出父目录写 `.core-failure-once` marker；
2. 抛出故意的 `RuntimeError`；
3. Ray 重新执行该 task；
4. 重试发现 marker 已存在，不再抛错，继续成功。

**预期：** 整个作业最终成功；`output/ray/retry-01/core.json` 存在；audit 每个文件仍只有一个最终记录。

检查：

```bash
find output/ray/retry-01 -maxdepth 2 -type f -print
python3 -m json.tool output/ray/retry-01/core.json
```

**如何分析：** 再次运行相同 `retry-01` 不会重新触发首次失败，因为 marker 已存在。想再观察一次，使用新的父目录，例如 `retry-02`。

> **【难点】** marker 写入本身就是副作用。这里特意把它设计成“存在即不重复操作”。真实数据库写入应使用业务键、分区/run-id、事务或 compare-and-set，而不是假设 task 只调用一次。

## 8. 为什么本例不能直接扩到 TB/PB

`ray.get(futures)` 后，代码把每个分片的全部 records 收回 driver，再用普通 Python 做校验、去重和聚合。数据足够大时会出现：

- driver 内存 OOM；
- object store 中大量结果同时等待；
- 单线程 Python 聚合成为瓶颈；
- 一个巨大最终 JSON 无法并行写出。

生产改法包括：

- task 只返回小元数据或对象引用；
- 用 `ray.wait` 限制 in-flight tasks；
- 在 worker 分层/树形聚合并分区写出；
- 控制大对象生命周期和 object spilling；
- 数据 ETL/批推理优先使用 Lab 09 的 Ray Data block 流水。

不能把 `@ray.remote` 加到读文件函数就称为 PB 级 Pipeline。

## 9. 生产常见问题与排障

| 现象 | 优先证据 | 原因/处理 |
|---|---|---|
| CPU 利用率低、任务串行 | `.remote` 与 `ray.get` 位置、Timeline | 循环中逐个 get；先批量提交或限制式并发 |
| task 卡在 PENDING | cluster resources、资源声明、affinity | CPU/GPU不足或硬节点约束不可满足 |
| driver OOM | driver RSS、返回对象大小、引用数量 | 全量 `ray.get`；改分层聚合/worker 写出/`ray.wait` |
| object store 满或 spill 很多 | Dashboard object store、block/object 大小 | 大对象引用未释放、并发太高；限流和缩小对象 |
| retry 后外部数据重复 | task attempts、业务主键、sink 日志 | 非幂等副作用；增加事务/幂等提交 |
| actor 重启后状态丢失 | actor restart 日志、持久化记录 | 内存字典没有恢复协议；外部持久化或重建状态 |
| 多 worker 反而更慢 | task 粒度、序列化、共享硬件 | 小任务调度成本或同机资源争抢；用代表数据测试 |

日志入口：

```bash
make status
make logs-ray
```

`make logs-ray` 会持续跟随，读到证据后按 `Ctrl-C`，不会停止集群。

## 10. 面试高频题

### Q1：Ray task 和 actor 的区别？

要点：task 通常无状态、函数式、易并发和重试；actor 是长寿命有状态进程，适合模型/连接复用和按实体状态，但状态持久化、并发与恢复需明确设计。

### Q2：ObjectRef 有什么作用？

要点：代表可能尚未完成的远程结果，支持异步依赖 DAG；对象通过 object store 传递。`ray.get` 会阻塞，滥用会串行化或压垮 driver。

### Q3：`max_retries=2` 能保证 exactly-once 吗？

要点：不能，只表示失败时最多重新执行；函数可能执行多次。外部副作用需幂等或事务。

### Q4：为什么模型适合 actor？

要点：构造时加载一次，后续批量调用复用昂贵状态；同时要声明 CPU/GPU、控制副本数、处理 actor 故障和版本。

### Q5：Ray head 会执行 task 吗？

要点：取决于资源配置。本仓库 head 声明 1 CPU，因此会；生产可把 head CPU 设为 0 或用资源约束隔离控制面。

## 11. 动手练习

1. 把 `ray.get` 移进提交循环，预测 Dashboard 和耗时怎样变化。
2. 如果 task 写数据库成功后才抛异常，retry 会怎样？
3. `AuditActor` 进程被杀后，它的字典会自动永久恢复吗？
4. 为什么不能每条记录创建一个加载模型的 actor？
5. 为什么本机三个容器不能证明三台机器的线性加速？

<details><summary>参考答案</summary>

1. 每个任务完成后才提交下一个，执行近似串行，活跃 task 数降低，总耗时通常增加。
2. 数据库操作可能再执行，造成重复；需唯一业务键、幂等写、事务或提交日志。
3. 不会。actor restart/constructor 重跑不等于恢复任意内存，需要外部持久化或重建协议。
4. 模型加载与内存副本成本巨大，应使用有限长寿命 actor 或 actor pool，以 batch 摊销调用。
5. 容器仍共享物理 CPU、内存、磁盘与网络栈；只能验证调度机制，不能代表多机吞吐。

</details>

## 12. 验收与清理

- [ ] `make ray-core` 成功并读懂 `core.json`；
- [ ] Dashboard 中找到 nodes、tasks、actor 和 object store；
- [ ] 能从代码指出 fan-out/fan-in；
- [ ] 两个 worker 后用 audit/node IDs 证明多节点执行；
- [ ] 在新目录观察一次故障后 retry 成功；
- [ ] 能解释 audit 幂等与外部副作用幂等；
- [ ] 能指出 driver 全量收集瓶颈；
- [ ] 将截图、命令和结论写入实验报告。

停止 Ray 容器：

```bash
make ray-down
```

该命令不删除 `output/ray/`。保留 `core.json`、retry marker 和 Dashboard 截图作为证据。下一步：[Lab 09](../09-ray-data/README.md)。
