# Lab 12：重试、提交确认丢失、CDC 修正与删除

> 预计用时：120–150 分钟。只需 macOS 自带/你已安装的 Python 3.9+，不需要 Docker 和第三方包。

## 1. 本实验在课程中的位置

前面的 Spark/Flink/Ray 实验主要回答“作业如何执行”。本实验回答一个更接近生产的问题：**作业失败并重试时，怎样避免重复写、漏写、旧版本覆盖新版本和删除后复活？**

它用 SQLite 单数据库事务构造最小、可重复的正确性实验。你将在 [Lab 13](../13-incident-drills/README.md) 用这些概念做事故推理，在真实 Spark/Flink/Ray sink 中还需结合连接器、checkpoint 和外部系统协议。

> **【重点】** 幂等不是“内存里记住处理过”，而是稳定身份、业务状态与提交标记具有持久、原子的关系。
>
> **【难点】** “事务已经 COMMIT，但调用方没收到 ACK”与“COMMIT 前失败”对调用方都像失败，数据库真实状态却相反。正确重试必须同时覆盖两种情况。

## 2. 前置知识与文件地图

建议先完成 [Lab 01](../01-contract/README.md) 和任意一个引擎主实验；完成 [Lab 11](../11-spark-join/README.md) 后更容易理解“任务成功不代表业务正确”。

| 文件 | 作用 | 本实验如何使用 |
|---|---|---|
| [correctness_lab.py](../production/correctness_lab.py) | SQLite sink、事务、版本/tombstone、故障注入与 demo | 主要源码 |
| [test_production_correctness.py](../../tests/test_production_correctness.py) | 11 个正常/异常路径测试 | 先读测试名，再读测试体 |
| [Makefile](../../Makefile) | `production-demo`、`production-test` 的真实命令 | 确认没有隐含 Docker |

你只需知道：一组 SQL 操作在同一事务中要么全部提交，要么全部回滚；不要求事先熟悉 SQLite API。

## 3. 学习目标

完成后你应能：

1. 画出 `BEGIN → 写业务状态 → 写批次标记 → COMMIT → ACK` 时间线；
2. 解释 stable `pipeline_id + batch_id` 和 payload hash 各解决什么问题；
3. 说明 CDC 修正为何是替换而非累加；
4. 用 tombstone 挡住迟到旧版本，且允许更高版本合法重建；
5. 解释本地数据库事务为何不等于分布式 exactly-once；
6. 为外部 HTTP/支付副作用提出幂等键、outbox/补偿等跨边界方案；
7. 从测试名称和失败断言定位正确性契约被破坏的位置。

## 4. 业务模型先讲清楚

这里维护的是“订单**当前快照**”，不是不可变交易流水：

- `order_id`：业务主键；
- `version`：源端为同一订单分配的可比较、严格递增序号，不是本机处理时间；
- `op=upsert`：该版本后的当前金额；
- `op=delete`：该版本后订单无效，金额必须为 0；
- tombstone：保留删除版本，防止更旧消息让订单复活。

输出是当前有效订单总额。因此 A 从 10,000 修正为 12,000，应把 A 替换成 12,000，而不是累计为 22,000。

先遮住第三列，自行推导：

| 批次 | 到达的变更 | 正确有效总额（分） |
|---|---|---:|
| b1 | A v1=10000；B v1=5000 | 15000 |
| b1 重放 | 相同逻辑批次再次到达 | 15000 |
| b2 | A v2 修正为 12000 | 17000 |
| b3 | A v3 删除 | 5000 |
| b4 | 迟来的 A v2=12000 | 5000 |
| b5 | B v2 修正为 7000 | 7000 |

## 5. 按顺序完成实验

### 第 0 步：确认目录和 Python

```bash
cd /path/to/pipline  # 替换成你电脑上的实际仓库路径
pwd
python3 --version
make help
```

目的：确认在项目根目录，并确认宿主机 Python 可执行。`make help` 中应出现 `production-demo` 和 `production-test`。

预期：Python 为 3.9 或更高；本实验只用标准库 `sqlite3`、`tempfile`、`hashlib` 等。

分析：若 `make` 报 `No rule to make target`，先修正目录；若只有 `python` 没有 `python3`，不要修改 Makefile 绕过，应先确认你的 Python 安装和 PATH。

### 第 1 步：先读测试名，形成问题地图

```bash
python3 -m unittest discover -s tests -p 'test_production_correctness.py' -v
```

目的：先让测试名告诉你课程覆盖哪些风险，同时建立初始绿色基线。这个命令等价于 `make production-test` 的核心部分。

预期：显示 11 个测试名并以 `OK` 结束。重点观察名称：

```text
before_commit_rolls_back...
after_commit_retry_is_durable_noop...
correction_replaces...
delete_tombstone_blocks...
newer_version_can_recreate...
conflicting_version_rolls_back...
reused_batch_id_with_changed_input...
```

分析：不要只记“11 tests passed”。试着用中文写出每个测试保护的业务事故。测试数以后可能增加，应以退出码和 `OK` 为准。

### 第 2 步：运行完整 demo

```bash
make production-demo
```

目的：分别模拟 COMMIT 前和 COMMIT 后丢失确认，然后关闭并重新打开数据库，再重试同一批次；这证明实现没有依赖 Python 进程内存。

预期关键输出：

```json
{
  "naive_additive_retry_cents": 30000,
  "before_commit": {
    "before_retry_cents": 0,
    "retry_status": "committed",
    "after_retry_cents": 15000,
    "after_cdc_cents": 7000
  },
  "after_commit": {
    "before_retry_cents": 15000,
    "retry_status": "already_committed",
    "after_retry_cents": 15000,
    "after_cdc_cents": 7000
  },
  "checks_passed": true
}
```

如何逐项分析：

- `naive_additive_retry_cents=30000`：把同一 b1 盲目累加两次的错误对照；
- `before_commit.before_retry_cents=0`：故障前整个事务回滚，业务行和批次标记都不存在；
- 其 `retry_status=committed`：重试第一次真正提交；
- `after_commit.before_retry_cents=15000`：数据已经持久化，只是调用方没收到成功确认；
- 其 `retry_status=already_committed`：持久批次标记让重试成为 no-op；
- 两条路径最后都为 7000：修正、删除、迟到旧版本和新修正结果一致。

程序使用 `TemporaryDirectory` 创建隔离数据库，并自动删除自己创建的文件，不会修改课程数据目录。

### 第 3 步：画出两个故障点

```text
读取批次 → BEGIN → 更新订单/版本 → 写 committed_batches → COMMIT → 返回 ACK
                                              ↑                ↑
                                        before_commit     after_commit
                                        全部应回滚        已提交但调用方见失败
```

目的：从调用方视角与存储视角分别描述状态。

预期结论：调用方看到的异常不足以判断数据库有没有提交，所以“遇到异常就再加一次”必然不安全；重试要先用稳定身份查询/尝试原子提交。

> **【难点】** `after_commit` 的异常在事务外抛出。此时再执行 `ROLLBACK` 也无法撤销已提交数据，正确行为只能是让相同重试识别为已提交。

### 第 4 步：按调用链精读源码

```bash
nl -ba labs/production/correctness_lab.py
nl -ba tests/test_production_correctness.py
```

推荐阅读顺序：

1. `Change` 与 `validate()`：输入边界；注意 `type(x) is int` 用来拒绝 Python 中属于 `int` 子类的 `bool`；
2. `fingerprint()`：先对 payload 做稳定 JSON 序列化，再算 SHA-256；
3. `VersionedSink.__init__()`：`orders` 和 `committed_batches` 两张表及主键；
4. `apply_batch()` 的参数校验与 `BEGIN IMMEDIATE`；
5. 查询已提交批次：相同 hash 返回 `already_committed`，不同 hash 拒绝；
6. 行版本比较：旧版本忽略、同版本同内容 no-op、同版本冲突报错；
7. `INSERT ... ON CONFLICT DO UPDATE`：更高版本替换当前快照；
8. 批次标记与业务更新在同一事务中，然后观察两个 crash 注入位置；
9. `run_demo()`：为什么每次故障后先 `close()` 再重新打开；
10. 测试：每个异常路径最后如何验证数据库真实状态。

### 第 5 步：再次跑正式目标

```bash
make production-test
```

目的：修改练习后用仓库标准入口做回归。预期 11 项测试通过并显示 `OK`。

分析：失败时优先读“第一个失败测试”的断言；一个错误可能让多个后续测试失败，先修最小根因。若 demo 对而测试错，通常说明边界输入或回滚路径未被 demo 覆盖。

## 6. 五个核心实现为什么成立

### 6.1 原子提交

`orders` 更新与 `committed_batches` 标记在同一 SQLite 事务：二者要么都可见，要么都不可见。只写标记会漏业务数据；只写业务状态而没有标记，会使确认丢失后的重试不确定。

### 6.2 稳定身份与 payload hash

`(pipeline_id, batch_id)` 识别同一逻辑输入；hash 防止调用者换了内容却复用旧 ID。这里 hash 包含列表顺序，所以重放必须保持顺序。生产中应把 Kafka topic/partition/offset 范围、源快照版本等确定性边界映射到身份，不要每次随机生成 ID。

### 6.3 替换而非累加

订单快照只保存最高版本。若业务其实是不可变账本，则模型应改成追加每笔交易并用交易 ID 去重，不能照搬当前快照表。

### 6.4 保留 tombstone

物理删除 A v3 后，系统就失去“v3 已删除”的证据；迟到 A v2 会像新订单一样插入。保存 `deleted=1, version=3` 才能拒绝更旧版本。

### 6.5 冲突拒绝与整批回滚

同 `order_id + version` 却内容不同，说明上游版本契约损坏。实现选择 fail-closed，并让该批此前写入也回滚，避免半批成功。

## 7. 映射到 Spark、Flink、Ray

| 执行方式 | 本实验能迁移的思想 | 仍需额外解决 |
|---|---|---|
| Spark `foreachBatch` | 稳定查询/批次身份、幂等写、原子提交 | checkpoint 生命周期、确定性输入、分区并发 writer、目标库事务 |
| Flink checkpoint | 状态与 sink 提交应同一恢复协议 | source 可回放、barrier/事务 sink、checkpoint 存储、恢复后提交 |
| Ray task 重试 | 外部写入使用持久幂等键 | task 重试范围、actor 故障、并发/fencing；actor 内存不是数据库 |

本 SQLite 实验**没有**实现跨系统事务、完整 CDC connector、多 writer fencing、schema 演进、对象存储提交协议或外部支付副作用 exactly-once。

## 8. 动手练习：先破坏，再修复

每次只改一处，运行 `make production-test`，记录第一个失败断言，然后恢复/修复。不要同时改多处。

### 练习 1：物理删除 tombstone

把删除分支改成真正 `DELETE FROM orders`，再运行测试。

<details><summary>预期失败与答案</summary>

`test_delete_tombstone_blocks_stale_resurrection` 应失败：A v3 的证据消失，迟到 v2 会复活。修复是保留 version=3、deleted=1 的行。

</details>

### 练习 2：允许旧版本覆盖

临时移除 `change.version <= previous[0]` 的保护，并新增 v2→v1 测试。

<details><summary>答案要点</summary>

最终值会退回旧版本。不能用 `ingest_time` 替代源版本，因为重试/网络延迟会改变到达顺序。比较的是每 key 的源序号。

</details>

### 练习 3：把修正改成金额累加

让 v2 在旧金额上加 12,000，再解释为何 batch 去重仍修不好。

<details><summary>答案要点</summary>

批次去重只挡住同一 b1 重放；b2 是新的合法批次，因此仍会被执行。错误来自业务更新语义，必须按快照替换。

</details>

### 练习 4：先删除再重建

新增订单 C：先收到 delete v8，再收到迟到 upsert v7，最后收到 upsert v9=900。自己先写测试。

<details><summary>参考断言</summary>

三个阶段有效金额应为 `0 → 0 → 900`；最终数据库中 C 为 version=9、deleted=0、amount=900。

</details>

### 练习 5：批次 ID 被错误复用

同一 `(pipeline_id, batch_id)` 第二次传入不同内容，观察测试和数据库。

<details><summary>答案要点</summary>

应抛 `ValueError` 且总额不变。若静默返回 already committed，会隐藏上游数据丢失；若再次执行，会破坏幂等身份。

</details>

## 9. 生产常见问题与排障

| 现象 | 先查什么 | 常见根因 | 验收 |
|---|---|---|---|
| 重试后金额翻倍 | 批次 ID、写入模式、提交标记 | append 写快照；ID 每次随机 | 相同输入多次重放结果不变 |
| 删除记录又出现 | 当前最高版本与 tombstone | 物理删除；旧版本未拦截 | delete 后重放所有旧版本仍不复活 |
| 同版本结果不一致 | source version 与 payload hash | 上游违反唯一版本契约 | 冲突隔离/报警，整批无半提交 |
| DB 有数据但作业显示失败 | COMMIT 时间、客户端 ACK、重试日志 | 提交后网络断开 | 同 ID 重试返回已提交，结果不变 |
| 两个 writer 互相覆盖 | 锁、事务隔离、fencing token | 并发所有权未定义 | 注入并发并证明单一所有者/可串行化 |
| HTTP 成功但 DB 回滚 | 外部请求幂等键、outbox 状态 | 本地事务跨不过 HTTP 边界 | 重放不会产生第二次业务副作用 |

排障顺序：先确认业务模型（快照还是流水），再检查身份、版本、事务边界，最后看执行引擎的重试配置。

## 10. 面试高频题与参考答题要点

<details><summary>幂等和 exactly-once 是一回事吗？</summary>

不是。幂等表示同一逻辑操作重复执行，外部效果不再变化；exactly-once 是端到端可观察语义，需要 source 可回放、状态一致快照、sink 提交协议等条件。通常用 at-least-once 执行加幂等/upsert sink 获得业务上近似一次效果。

</details>

<details><summary>为什么不能只在内存 Set 里记 batchId？</summary>

进程崩溃、扩容或换节点后 Set 丢失/不共享；它也无法与业务写入原子提交。标记必须持久化，并与业务状态有明确事务关系。

</details>

<details><summary>外部 HTTP 成功，数据库事务回滚怎么办？</summary>

单库事务无法回滚已发生的远端副作用。可让远端支持稳定幂等键；或先在本库原子写业务状态+outbox，再异步可靠投递；不可逆操作还需状态机、查询确认和补偿。不能声称 SQLite 事务覆盖 HTTP。

</details>

<details><summary>为什么要保留 tombstone？何时清理？</summary>

tombstone 保存最高删除版本，用于挡迟到旧数据。只有当能证明所有低版本再也不会到达（保留期、水位线、源快照/compaction 契约）时才能安全清理，还需考虑灾备恢复和离线回放窗口。

</details>

<details><summary>checkpoint 成功是否代表 sink 没有重复？</summary>

不一定。取决于 connector 是否参与 checkpoint 提交协议、事务何时可见、恢复时怎样 abort/commit，以及外部系统是否支持幂等/事务。普通 HTTP side effect 不会自动获得 exactly-once。

</details>

## 11. 验收清单

- [ ] 我能手算 b1–b5 每一步总额；
- [ ] `make production-demo` 输出与解释一致；
- [ ] 我能画出 COMMIT 前/后的两条时间线；
- [ ] `make production-test` 通过 11 项测试；
- [ ] 我能逐项解释 `orders` 与 `committed_batches` 的主键；
- [ ] 我完成至少两个破坏性练习并恢复代码；
- [ ] 我能解释 tombstone、旧版本、同版本冲突的不同处理；
- [ ] 我能回答外部 HTTP 副作用为何超出本地事务边界。

## 12. 清理

本实验使用 `TemporaryDirectory`，demo 和测试结束会自动清理各自创建的 SQLite 文件，没有容器需要停止。若你在练习中自行创建了持久数据库，只删除你明确创建的那个文件；不要对项目目录执行递归删除。

下一步：[Lab 13：基于证据排障](../13-incident-drills/README.md)。
