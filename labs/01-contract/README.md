# Lab 01：数据契约、脏数据与独立参考答案

这一章先不使用 Spark、Flink 或 Ray。你要先回答一个更基础的问题：**输入中的一条记录什么时候算合法，重复记录保留哪一条，窗口指标怎么算，最终又如何证明分布式引擎算对了？**

预计用时：第一次 90–120 分钟；复习 30–45 分钟。后续所有实验都以本章契约为准，因此不要跳过。

核心代码：

- [event-v1.schema.json](../../schemas/event-v1.schema.json)：对外的数据结构契约；
- [event_model.py](../../common/event_model.py)：可执行的校验、去重和业务规则；
- [generate_events.py](../../tools/generate_events.py)：确定性数据生成器；
- [reference_pipeline.py](../../tools/reference_pipeline.py)：独立 oracle；
- [test_event_model.py](../../tests/test_event_model.py)：最小反例和安全性测试。

## 先明确本章的学习目标与成果

完成本章后，你应该能够：

1. 区分“逻辑事件”和 JSONL 文件中的“物理记录”；
2. 解释 schema、业务校验、Quarantine（隔离区）各自解决什么问题；
3. 解释为什么金额使用整数分而不是浮点数；
4. 按 `event_id` 和 `ingest_time` 定义 latest-ingest 去重；
5. 手工判断某个时间属于哪个 5 分钟左闭右开窗口；
6. 用守恒关系和独立 oracle 判断 Pipeline 是否正确；
7. 说明固定 seed 能证明什么、不能证明什么。

## 重点和难点地图

- **【重点】数据契约**：字段存在不代表数据可用；类型、枚举、取值范围、时间格式和业务语义都要明确。
- **【重点】确定性输入**：相同参数和 seed 必须产生完全相同的数据，才能让多个引擎公平对比。
- **【重点】独立 oracle**：参考答案不能复用被测 Spark/Flink/Ray 的实现。
- **【难点】物理记录与逻辑事件**：重复注入会增加文件行数，但不会增加唯一业务事件数。
- **【难点】latest-ingest 去重**：不是任意丢掉重复，而是保留 `ingest_time` 最大的版本。
- **【难点】正确性边界**：小数据对账通过只证明当前样例上的语义，不证明 TB/PB 性能或生产可靠性。

## 开始前只需要知道的概念

| 名词 | 初学者解释 | 本项目中的例子 |
|---|---|---|
| JSONL | 一行一个完整 JSON 对象 | `events-00000.jsonl` |
| schema | 数据应该有哪些字段、字段是什么类型 | `event-v1.schema.json` |
| 逻辑事件 | 业务世界中的一次事件 | `event_id=evt-00000001` |
| 物理记录 | 文件或消息系统里实际出现的一行/一条消息 | 同一事件可能因为重试出现两行 |
| Quarantine | 保存不合格数据及失败原因的隔离区 | `invalid_quantity` |
| deduplication | 按业务规则消除重复物理记录 | 同一 `event_id` 只保留一条 |
| oracle | 简单、独立、可审计的正确答案实现 | `reference_pipeline.py` |
| invariant | 无论如何实现都应成立的关系 | 输入数 = 合法数 + 非法数 |

本项目的一条合法事件长这样：

```json
{
  "schema_version": 1,
  "event_id": "evt-00000001",
  "user_id": "user-00001",
  "event_type": "purchase",
  "product_id": "product-0001",
  "category": "books",
  "price_cents": 1200,
  "quantity": 2,
  "event_time": "2026-01-01T00:03:20.000Z",
  "ingest_time": "2026-01-01T00:04:00.000Z",
  "region": "ap-east"
}
```

它代表 12.00 元的商品买了 2 件，所以收入是 `1200 × 2 = 2400` 分。`event_time` 是业务发生时间；`ingest_time` 是系统收到这条版本的时间，两者不能混为一谈。

## 数据经过了什么

```text
生成逻辑事件
    │ 注入重复、非法值、可选的迟到时间
    ▼
JSONL 物理记录
    │ validate_event
    ├── errors 非空 ──► 非法记录
    └── errors 为空  ──► 合法记录
                           │ event_id + 最大 ingest_time
                           ▼
                        去重事件
                           │ 5 分钟窗口 + region + category
                           ▼
                        metrics 真值
```

## 第 0 步：确认工作目录和基础环境

### 执行

```bash
cd /path/to/pipline  # 替换成你电脑上的实际仓库路径
pwd
test -f Makefile && echo 'repository root OK'
make versions
make doctor
```

### 目的

所有 `make` 命令都依赖仓库根目录中的 [Makefile](../../Makefile)。`doctor` 检查 Docker daemon、Compose 模型、资源和端口；它检查的是实验基础设施，不检查业务答案。

### 预期结果

- `pwd` 为你克隆这个仓库的实际绝对路径；
- 出现 `repository root OK`；
- `make versions` 打印固定的软件版本；
- `make doctor` 没有 `fail`。

### 如何分析

- `No rule to make target`：通常在 `~` 等错误目录执行了 `make`；
- `Cannot connect to Docker daemon`：先启动 Docker Desktop；
- `auth.docker.io ... timeout`：镜像仓库网络或代理失败，代码还没有运行；
- 端口冲突：按 [排错手册](../../docs/TROUBLESHOOTING.md)处理，不要先修改业务规则。

## 第 1 步：先读契约，再看数据

### 执行

```bash
python3 -m json.tool schemas/event-v1.schema.json
```

### 目的

建立“什么才算一条 v1 事件”的共同语言。重点观察：

- `required`：11 个字段都必须出现；
- `additionalProperties: false`：正式契约不接受未声明字段；
- `event_type/category/region`：只能来自枚举；
- `price_cents`：大于等于 0 的整数；
- `quantity`：大于等于 1 的整数；
- 两个时间字段声明为 date-time 字符串。

### 预期结果

命令只格式化并打印 schema，不生成任何数据。

### 如何分析

**【重点】JSON Schema 和运行时代码校验不是同一个东西。** Schema 是可共享的声明；当前各引擎仍用各自代码表达并执行规则。生产中要通过契约测试、schema registry 或生成代码防止多份规则逐渐漂移。

## 第 2 步：生成一份可以复现的输入

### 执行

```bash
make generate-exact EVENTS=2000 SEED=7 FILE_PARTITIONS=8
python3 -m json.tool data/generated/_generation-manifest.json
find data/generated -maxdepth 1 -name '*.jsonl' -print | sort
wc -l data/generated/*.jsonl
sed -n '1p' data/generated/events-00000.jsonl | python3 -m json.tool
```

### 目的

`generate-exact` 使用固定 seed，并强制 `LATE_RATE=0`，生成后续 Spark、Flink、Ray 可严格对账的输入。默认仍会注入约 3% 的重复和约 2% 的非法逻辑事件。

这条 Make 调用链可以理解为：

```text
make generate-exact
  └── make generate LATE_RATE=0
        ├── build-common / prepare
        └── common 容器执行 tools/generate_events.py
```

### 预期结果

生成 manifest 的关键值是：

```text
logical_events   = 2000
physical_records = 2063
partitions       = 8
seed             = 7
late_rate        = 0.0
```

`wc` 总计 2,063 行，而不是 2,000 行。

### 如何分析

**【难点】为什么多出 63 行？** 生成器先循环创建 2,000 个具有唯一 `event_id` 的逻辑事件，再按概率为部分事件追加一个重复版本。因此：

```text
逻辑事件数 2,000 + 重复物理行 63 = 文件物理行数 2,063
```

“3% 重复率”是每条逻辑事件的随机注入概率，不保证每次恰好等于 60；固定 seed 才让本次结果稳定为 63。

生成器只会替换带有合法 `_generation-manifest.json` 的自有目录。如果目录混入手工文件，它会拒绝覆盖，这是避免误删数据的安全设计。

## 第 3 步：运行前先写下预测

先不要运行 `make reference`，把下面问题写进实验报告：

1. `physical_records` 应是多少？
2. `valid + invalid` 是否应等于 physical？
3. 去重后的合法数会比 2,000 大、等于还是小？
4. 所有 Gold 指标的 `event_count` 相加应等于哪个数？

预测不是考试。预测和结果不同，才能发现自己混淆的是概率、重复、非法数据还是聚合粒度。

## 第 4 步：计算独立参考答案

### 执行

```bash
make reference
python3 -c "import json; m=json.load(open('output/reference/manifest.json')); print({k:v for k,v in m.items() if k!='metrics'}); print('metric_groups=',len(m['metrics'])); print('metric_events=',sum(x['event_count'] for x in m['metrics'])); print('revenue_cents=',sum(x['gross_revenue_cents'] for x in m['metrics']))"
```

### 目的

用仅依赖 Python 标准库的简单实现建立 oracle。它适合几千或几万条验证数据，不适合 TB/PB，但因为短小、独立、容易人工审计，所以适合判断大引擎的业务语义。

### 预期结果

默认基线应得到：

| 指标 | 结果 | 含义 |
|---|---:|---|
| physical_records | 2,063 | 文件物理行数 |
| invalid_records | 40 | 校验失败的物理行数 |
| valid_records_before_dedup | 2,023 | 合法但还包含重复版本 |
| valid_records_after_dedup | 1,961 | 合法且 latest-ingest 去重后 |
| high_risk_records | 435 | 确定性风险分大于等于 0.5 |
| metric_groups | 321 | 窗口、地区、品类组合数 |
| metric_events | 1,961 | 所有组的事件数之和 |
| revenue_cents | 12,920,301 | purchase 总收入，单位为分 |

### 如何分析：三个守恒关系

```text
2063 = 2023 + 40                 输入 = 合法 + 非法
2023 - 1961 = 62                 去掉 62 条合法重复物理记录
sum(metrics.event_count) = 1961  每条 Silver 事件进入一个聚合组
```

**【难点】为什么总重复行是 63，合法去重只删除 62？** 至少有一组重复记录本身不合法，它进入非法集合，根本不会进入合法数据的去重阶段。因此不能用 `2063 - 2000` 直接推导合法去重数。

## 第 5 步：按调用链读源码

不要按文件名随意跳。使用下面的顺序，每读一个函数只回答右侧问题。

1. [generate_events.py](../../tools/generate_events.py) 的 `build_records()`：逻辑事件如何产生？重复版本改变了什么？非法值在哪里注入？
2. 同文件的 `write_jsonl()`：如何分片、计算 SHA-256、保护输出目录？
3. [event_model.py](../../common/event_model.py) 的 `validate_event()`：为什么返回错误码列表，而不是一个布尔值？
4. 同文件的 `parse_utc()`、`revenue_cents()`、`five_minute_window()`：时间、金额、窗口规则是什么？
5. 同文件的 `deduplicate_latest()`、`reference_metrics()`：为什么必须先校验、再去重、最后聚合？
6. [reference_pipeline.py](../../tools/reference_pipeline.py) 的 `main()`：manifest 的每个计数来自哪一阶段？
7. [test_event_model.py](../../tests/test_event_model.py)：每个测试构造了哪个最小反例？

### 五个必须真正理解的实现细节

#### 1. 稳定错误码，而不是只有 True/False

`validate_event()` 返回 `List[str]`。一条记录可以同时有 `invalid_quantity` 和 `invalid_user_id`。生产隔离记录还应带 raw payload、source、partition/offset、schema 版本和 run-id，才能定位并重放。

#### 2. bool 在 Python 中也是 int 的子类

代码显式拒绝 `True` 作为 `price_cents` 或 `quantity`。这是容易漏掉的语言细节：只写 `isinstance(value, int)` 会错误地接受布尔值。

#### 3. latest-ingest 不是“随便保留一条”

`deduplicate_latest()` 按 `event_id` 建索引，比较 `ingest_time` 并保留较晚版本。若两个版本的 `ingest_time` 完全相同，当前代码保留先遇到者；生产 CDC 通常还需要 version、source sequence 或 Kafka offset 作为稳定的第二排序键。

#### 4. 金额使用整数分

`price_cents × quantity` 得到整数收入。二进制浮点数不能精确表示许多十进制金额，跨大量记录聚合时误差会累积。生产也可以使用明确精度和舍入规则的 DECIMAL。

#### 5. 五分钟窗口是左闭右开

`00:03:20` 属于 `[00:00, 00:05)`；恰好 `00:05:00` 属于下一个 `[00:05, 00:10)`。左闭右开可以避免边界事件同时进入两个窗口。

## 第 6 步：运行契约测试

### 执行

```bash
make test
```

### 目的

验证合法事件、latest 去重、窗口、风险分、确定性生成、安全写目录以及 verifier 等快速规则。这个 Make 目标运行的是 engine-neutral 测试集合，不会启动 Spark/Flink/Ray 集群。

### 预期结果

pytest 最后应为通过状态；具体测试总数会随课程增加而变化，不要死记数量。

### 如何分析

失败时向上找到第一条 `FAILED` 和第一个 traceback。最后一行 `make: *** Error` 只是上层命令失败摘要，不是根因。若镜像尚未构建且 Docker Hub 超时，测试甚至还没有开始。

## 第 7 步：用控制变量理解注入参数

每组实验都要按“生成 → reference → 比较”执行。不要拿旧 manifest 比新输入。

### 实验 A：关闭所有注入

```bash
make generate EVENTS=1000 SEED=7 DUPLICATE_RATE=0 INVALID_RATE=0 LATE_RATE=0 FILE_PARTITIONS=4
make reference
python3 -c "import json; m=json.load(open('output/reference/manifest.json')); print({k:m[k] for k in ('physical_records','invalid_records','valid_records_before_dedup','valid_records_after_dedup')})"
```

预期四个值分别为 `1000、0、1000、1000`。如果不是，先检查参数是否拼错。

### 实验 B：只开启重复

```bash
make generate EVENTS=1000 SEED=7 DUPLICATE_RATE=0.20 INVALID_RATE=0 LATE_RATE=0 FILE_PARTITIONS=4
make reference
python3 -c "import json; m=json.load(open('output/reference/manifest.json')); print({k:m[k] for k in ('physical_records','invalid_records','valid_records_before_dedup','valid_records_after_dedup')})"
```

预期：physical 和 dedup 前合法数大于 1,000，invalid 为 0，dedup 后恰好 1,000。不能要求 physical 恰好 1,200，因为 20% 是随机试验概率。

### 实验 C：只开启非法数据

```bash
make generate EVENTS=1000 SEED=7 DUPLICATE_RATE=0 INVALID_RATE=0.20 LATE_RATE=0 FILE_PARTITIONS=4
make reference
python3 -c "import json; m=json.load(open('output/reference/manifest.json')); print({k:m[k] for k in ('physical_records','invalid_records','valid_records_before_dedup','valid_records_after_dedup')})"
```

预期：physical 为 1,000，invalid 大于 0，dedup 前后合法数相同，且 `valid + invalid = 1000`。

### 实验 D：只开启迟到时间

```bash
make generate EVENTS=1000 SEED=7 DUPLICATE_RATE=0 INVALID_RATE=0 LATE_RATE=0.20 FILE_PARTITIONS=4
make reference
```

这里的 reference 是有界全量计算，所以迟到不会丢记录，只会把事件分配到更早的事件时间窗口。到 Lab 03/06 的持续流中，watermark 才会决定状态清理和过迟数据处理。

### 恢复统一基线

```bash
make generate-exact EVENTS=2000 SEED=7 FILE_PARTITIONS=8
make reference
```

恢复后重新看到默认精确数字，后续跨引擎 verifier 才能使用同一输入。

## 第 8 步：亲手写两个测试

先做题，不要先展开答案。编辑 [test_event_model.py](../../tests/test_event_model.py)，再运行 `make test`。

### 题目 1：一行产生多个错误码

构造一条其他字段合法、但 `quantity=0` 且 `user_id=""` 的事件，断言两个错误码都存在。思考：为什么不要断言错误列表只等于这两个值？

### 题目 2：金额修正必须保留新版本

构造同一 `event_id` 的两条 purchase：旧版本 1,200 分，新版本 `ingest_time` 更晚且金额为 1,500 分。断言去重后只留下 1,500 分，并断言指标收入正确。

<details><summary>参考实现与分析（完成后再看）</summary>

```python
def test_reports_multiple_errors():
    event = dict(valid_event(), quantity=0, user_id="")
    errors = validate_event(event)
    assert "invalid_quantity" in errors
    assert "invalid_user_id" in errors


def test_latest_price_correction_changes_metric():
    older = dict(valid_event(), price_cents=1_200)
    newer = dict(
        older,
        price_cents=1_500,
        ingest_time="2026-01-01T00:06:00.000Z",
    )
    deduped = deduplicate_latest([older, newer])
    assert len(deduped) == 1
    assert deduped[0]["price_cents"] == 1_500
    assert reference_metrics([older, newer])[0]["gross_revenue_cents"] == 3_000
```

第一题用包含关系，是因为一条记录可以同时触发其他合理校验；若测试目标就是完整错误契约，才使用集合或完整列表断言。第二题中 `valid_event()` 的数量为 2，所以收入是 `1500 × 2 = 3000` 分。

</details>

## 常见错误与定位顺序

| 现象 | 最可能原因 | 应先做什么 |
|---|---|---|
| `No rule to make target` | 不在仓库根目录 | `pwd`，再 `cd` 到含 Makefile 的仓库根目录 |
| `physical_records` 不是 2,063 | 参数或 seed 不同 | 看 generation manifest，不要先改代码 |
| reference 与当前文件不匹配 | 重新生成后没重算 reference | 再运行 `make reference` |
| 生成器拒绝覆盖目录 | 目录含非生成器管理文件 | 换新目录；不要强行递归删除 |
| `JSONDecodeError` | 输入含语法损坏 JSON | 注意当前 oracle 对 malformed JSON 是 fail-fast 边界 |
| 金额结果看似差 100 倍 | 把 cents 当成元 | 全链路确认金额单位 |
| 去重后随机保留旧值 | 没有按 ingest_time 明确排序 | 检查 latest-ingest 契约和 tie-breaker |

## 面试容易追问的细节

1. **为什么先校验再去重？** 如果非法新版本先把合法旧版本挤掉，随后再校验，就可能把整个逻辑事件丢失；本项目明确只在合法集合中 latest 去重。
2. **为什么先去重再聚合？** 聚合通常丢失 `event_id` 和版本信息，之后无法从总金额中可靠减掉重复贡献。
3. **schema 校验通过就一定业务正确吗？** 不一定。类型正确的负金额、未知枚举、事件时间异常仍可能违反业务规则。
4. **固定 seed 能证明什么？** 能保证可复现、便于回归和跨引擎比较；不能覆盖所有边界组合，也不能代替属性测试和生产数据剖析。
5. **oracle 为什么不使用 Spark？** 为避免实现耦合和共同 bug；它只需在小型验证集上清晰正确。
6. **如何处理完全相同的 ingest_time？** 增加稳定的版本号、source sequence/offset 等第二排序键，并把规则写进契约。
7. **为什么 Quarantine 不能直接丢弃？** 需要审计失败原因、修复数据并安全重放，还要监控错误率是否突增。

## 本章明确没有证明的事情

- 没有证明该 Python oracle 能处理 TB/PB；它会把记录读入内存；
- 没有证明 JSON Schema 被所有引擎自动强制执行；
- 没有解决 malformed JSON 的 reference 对账，当前 oracle 对语法损坏 JSON 会 fail-fast；
- 没有定义生产级 schema evolution、数据保留、隐私脱敏或事务发布；
- 没有证明风险分是机器学习模型，它只是后续 Ray 实验的确定性伪推理。

## 完成与验收标准

只有同时做到以下事项，才算完成 Lab 01：

- 能解释默认数据为什么是 2,063 个物理记录而不是 2,000；
- 能写出并验证三条守恒关系；
- 能手工判断 `00:04:59.999` 与 `00:05:00.000` 分属哪个窗口；
- 能解释 latest-ingest 及 ingest_time 平局问题；
- 能说明整数分、稳定错误码、Quarantine 和独立 oracle 的价值；
- `make test` 通过；
- 四组控制变量实验的趋势符合预期；
- 恢复 `EVENTS=2000 SEED=7 FILE_PARTITIONS=8 LATE_RATE=0` 的统一基线。

建议把预测、命令、实际数字、错误和结论写入 [实验报告模板](../../docs/LAB_REPORT_TEMPLATE.md)。下一步进入 [Lab 02：Spark 批处理](../02-spark-batch/README.md)。
