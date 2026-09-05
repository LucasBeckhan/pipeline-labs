# 34 道面试题：答案、追问、危险说法

先闭卷说 60–90 秒，再看参考。答案是最低结构，不是背诵稿；请指到自己的实验代码和观测数字。通用规则：先限定业务与版本，再讲机制、证据和代价。

## 选型与 Spark

### Q01：TB/PB 是否必须 Spark？Flink 能不能批处理？

要点：区分历史存量、本次扫描、增量速率、完成时间；有界数据能用 Flink，现成数仓或裁剪后的单机也可能够。引擎不是存储系统；吞吐需实测。

追问：只扫描 PB 湖里一天的两列，瓶颈在哪里？危险说法：“数据单位决定引擎”。证据：[选型指南](ENGINE_SELECTION.md)、Lab 10。

### Q02：一条 Pipeline 和 Airflow DAG 是同一件事吗？

要点：单作业内数据算子 DAG 与跨作业依赖编排不同。前者处理分区/计算，后者处理计划时间、依赖、重试、回填；编排成功也不等于数据业务正确。

追问：上游完成但输出为空怎么办？应有质量门禁与数据可用性检查。危险说法：“用 Spark 就不需要编排/数据契约”。

### Q03：为什么 transformations 不立即计算？shuffle 在哪出现？

要点：通过 action 触发执行；逻辑计划会被优化成物理计划，exchange 是重分布的重要线索。区分读取分区、shuffle 分区、输出分区。

追问：连着调用两次 count，会不会重算？答缓存、复用与实际计划条件。危险说法：“代码一行对应一个 stage”。证据：Lab 02 explain。

### Q04：left join 后订单数为什么增加？

要点：右表匹配多行造成放大；先查 key 唯一性/有效时间和未匹配率，再验证订单级结果。left 保留左行，不保证一对一。

追问：dropDuplicates 与最新版本、历史时点匹配是否等价？不等价。危险说法：“SUM(DISTINCT 金额) 就修好了”。证据：[Lab 11](../labs/11-spark-join/README.md)。

### Q05：broadcast、sort-merge、AQE 怎么选？

要点：先保证同一逻辑结果，再看表统计、解码内存、资源与计划。Lab 11 显式控制两种策略；生产是否启用/转换需看最终计划。

追问：100 MB 压缩维表是否一定安全？危险说法：“广播一定更快”或“hint 保证任何 Join 都按它执行”。机制以 [Spark 4.2 调优](https://spark.apache.org/docs/4.2.0/sql-performance-tuning.html) 为准。

### Q06：发现倾斜如何排查？salt 有什么坑？

要点：看 task p50/p95/max、每分区字节、热 key、spill/GC，再决定预聚合、业务拆分或其他策略。盐化后必须按业务语义合并；本课程两段 sum 有真值检查。

追问：两个分区 UV 能否相加？平均数能否平均？一般不行，UV 需集合/可合并 sketch，平均数需 sum+count。危险说法：“加 shuffle 分区数就能切开单个热 key”。

### Q07：大量小文件与一个超大文件为什么都可能慢？

要点：前者有元数据/任务调度成本，后者可能限制读取并行与负载均衡。看文件分布、文件格式可切分性、过滤比例、写入分区设计。

追问：coalesce(1) 是否是通用修复？会制造单分区瓶颈。危险说法：“文件越少越好”。本课程只提供机制练习，未做真实对象存储压测。

### Q08：为什么流水线测试不能只比较总行数？

要点：不同错误可能相互抵消；应检查业务键唯一性、金额、维度、窗口、隔离计数及行级差异。独立 oracle 避免同一错误代码自我验证。

追问：两个结果 count/sum 相同但分类不同如何抓？Lab 11 使用双向 exceptAll。危险说法：“checksum 相同一定说明所有业务语义相同”，须说明规范化和校验对象。

## 流处理与 Flink

### Q09：event time、processing time、watermark、TTL 有何区别？

要点：前两者是时间基准，watermark 用于事件时间进度判断，TTL 是状态保留策略；本课程 Flink dedup TTL 为 processing-time，不替代事件时间窗口策略。

追问：停机很久再重放是否仍在去重范围内？危险说法：“wall clock 过了窗口结束就一定输出”。证据：[语义说明](SEMANTICS.md)。

### Q10：watermark 停滞但 Kafka 还在来数据，查什么？

要点：看输入时间戳、各并行输入进度、空闲输入、异常未来时间、过滤与解析位置。区分某分区活跃和所有相关输入都推进。

追问：idleness 能否安全忽略慢但活跃的分区？不能随意如此；恢复后的旧事件可能迟到。本课程水位线放在 parse 后算子，不应声称已配置 source 逐 Kafka partition 水位线。参考 [Flink watermark](https://nightlies.apache.org/flink/flink-docs-release-2.2/docs/dev/datastream/event-time/generating_watermarks/)。

### Q11：checkpoint 和 savepoint 的区别是什么？

要点：自动故障恢复与受控运维快照用途不同；恢复还依赖 source 重放、状态映射、存储可访问与代码/序列化兼容，不能只比较文件名。

追问：UID 变化时直接 allowNonRestoredState 有何风险？会放弃相关状态，需要业务评估。危险说法：“savepoint 保证任意版本任意代码都能恢复”。证据：Lab 07 与 [Flink savepoint](https://nightlies.apache.org/flink/flink-docs-release-2.2/docs/ops/state/savepoints/)。

### Q12：Flink exactly-once 是否意味着每条记录只计算一次？

要点：故障时可重放/重算，一致状态不等于没有重复执行；端到端结果还取决于 source/sink 提交协议。外部副作用必须另算。

追问：HTTP 已成功、checkpoint 尚未完成时崩溃怎么办？需要外部幂等身份/提交协议等，单靠状态恢复不足。危险说法：“EXACTLY_ONCE 配置涵盖所有系统”。证据：Lab 12。

### Q13：checkpoint 慢，要不要开 unaligned？

要点：先区分 barrier 延迟/对齐、同步阶段、异步状态持久化等，结合反压和存储指标。两种同样 95 秒的现场可能根因不同。

追问：状态存储已经 429 限流呢？不能把更大 checkpoint I/O 当作修复。危险说法：“所有超时都调大 timeout”。证据：Lab 13 B。

### Q14：开启 allowed lateness 后，为什么汇总收入变多？

要点：同一窗口可能发布后续更新；如果下游把更新后的完整快照当新增值累加，会重复统计。明确 append、upsert、retract/changelog 语义。

追问：本仓库 FileSink 是否自动按窗口主键覆盖旧文件？不是；必须另行设计更新 sink 或下游快照合并。危险说法：“放宽迟到只改一个参数，下游不受影响”。证据：[语义说明](SEMANTICS.md)。

## Ray 与 AI 数据流水线

### Q15：什么时候用 task，什么时候用 actor？

要点：无状态并行函数适合 task，模型常驻/有生命周期的服务对象适合 actor；状态存在不等于状态持久化。先考虑资源占用、并发与错误隔离。

追问：actor 被重建，字典如何恢复？需要外部持久化/应用恢复逻辑；constructor 重跑不等于恢复旧内存。参考 [Ray actor 容错](https://docs.ray.io/en/latest/ray-core/fault_tolerance/actors.html)。

### Q16：Ray Data 的 streaming execution 是 Flink 实时流的替代吗？

要点：本课程 Ray Data 对有界数据做流水化执行；Kafka 示例读到捕获的末端位置，不是长期事件时间窗口作业。

追问：要持续去重、迟到、窗口修正时还缺什么？危险说法：“名字有 streaming 就有 watermark/checkpoint 语义”。证据：Lab 09 及 [Ray Data](https://docs.ray.io/en/latest/data/data.html)。

### Q17：为什么 actor 加倍可能 OOM 而不是吞吐加倍？

要点：每个模型实例、批数据、运行时、在途对象都占资源；并发改变峰值。分别看 heap、object store、driver 持有引用与 GPU 显存。

追问：spill 能解决所有 worker heap OOM 吗？不能。危险说法：“CPU 配额够，内存就够”。证据：Lab 13 D；[Ray OOM 保护](https://docs.ray.io/en/latest/ray-core/scheduling/ray-oom-prevention.html)。

### Q18：Ray task 失败重试，外部结果为什么可能重复？

要点：远端写成功但 ACK 丢失，任务看起来失败却已有副作用。应该用稳定业务键/批次身份和幂等或事务 sink；目录发布还需区分本地 FS 与对象存储。

追问：任务写了 S3 和数据库，哪个事务覆盖二者？不能假设存在。危险说法：“max_retries 解决业务 exactly-once”。证据：Lab 08、09、12。

## 数据正确性与系统设计

### Q19：去重和 CDC 更新有什么区别？

要点：重复是同一事实重放，更新是业务状态变化。first-seen 去重会吞掉合法金额修正；使用明确版本、替换/撤回语义、冲突策略。

追问：新版本金额小于旧版本怎么办？版本新不等于金额大。危险说法：“取 max(amount) 就是最新订单”。证据：Lab 12。

### Q20：为什么删除后还要留 tombstone？

要点：保留删除版本，挡住迟到旧消息；否则 v3 delete 后的 v2 upsert 会复活。清理需要源重放范围、保留期、低水位或其他安全证明。

追问：永不清理有什么代价？状态增长；立即清理有正确性风险。危险说法：“deleted=true 的行都可以随时删”。

### Q21：如何计算故障后的追赶时间？

要点：积压/(处理速率−输入速率)，且分母必须>0；再加入恢复、波动、限流与余量。数字单位要一致。

追问：能力翻倍，为何仍追不上某个 partition？热点或下游瓶颈。危险说法：“积压/处理速率就是恢复 SLA”。证据：Lab 13 C。

### Q22：补数会不会和实时写入打架？

要点：同一业务 key 的 writer、版本、输出命名、分区覆盖和发布协议要明确。可用隔离输出→对账→受控发布；是否覆盖取决于表与版本语义。

追问：补数旧值比实时新值晚落盘呢？不能只按到达时间最后写获胜。危险说法：“重新跑历史作业就好了”。证据：Lab 12 的 stale update 反例。

### Q23：如何设计一条可运营 Pipeline？

要点：先问 SLA、峰值、状态/迟到、正确性、上下游约束；再选 source、计算、存储/表、编排、质量门禁、监控、安全与回填。说明为何不必三个引擎全上。

追问：资源减半时，先牺牲什么、哪些业务语义不能牺牲？危险说法：“大厂都用 X，所以选 X”。证据：Lab 10、[系统设计考核](ASSESSMENT.md)。

### Q24：如何证明课程项目可信，而不是只做了 demo？

要点：出示输入规模/seed、版本/资源、代码 diff、失败前后结果、计划/监控、恢复记录及独立 oracle；主动说未验证的部署边界。

追问：做过 PB 压测吗？没做就说没做，并提出下一步验证方案。危险说法：把本机容器称为生产多机 HA，或把题目合成指标称为实测。

## Kubernetes 与 Operator

### Q25：Spark、Flink、Ray on Kubernetes 的控制面有何不同？

要点：Spark Driver 通过 Kubernetes API 创建 Executor；Flink JobManager 管作业和状态、Native 模式动态申请 TaskManager，Operator 还负责把 `FlinkDeployment` 期望状态持续 reconcile 成集群；KubeRay 把 `RayCluster`/`RayJob` 变成 Head/Worker 和提交器资源，Ray 再调度 task/actor。Kubernetes 只调度 Pod，不替代引擎 DAG、checkpoint 或 actor 恢复语义。

追问：控制 Pod 和执行 Pod 分别被删除会怎样？危险说法：“上了 Kubernetes 就自动 exactly-once/HA”。证据：[Lab 14](../labs/14-kubernetes/README.md)。

### Q26：为什么 Pod Running 不代表 Pipeline 成功？

要点：分三层验收：Kubernetes 的 Pod/Deployment/事件，引擎的 application/job/task 状态，业务层的行数、金额、窗口与提交结果。Operator 的 reconcile 成功也只能证明资源接近期望状态。

追问：Flink TaskManager 已重建，如何证明状态和 sink 正确恢复？危险说法：“重启次数为 0，所以数据没问题”。

### Q27：ImagePullBackOff、Pending、OOMKilled、Forbidden 怎么区分？

要点：先看 `kubectl describe pod` 和 namespace events。ImagePullBackOff 查镜像名、架构、registry 凭据/网络；Pending 查 requests、taint/affinity/PVC；OOMKilled 查容器退出原因和工作集；Forbidden 查调用者 ServiceAccount 与具体 verb/resource/namespace，不直接授予 cluster-admin。

追问：CPU limit 太低为什么可能没有 OOM，却延迟显著升高？危险说法：“所有 Pod 起不来都重启或扩节点”。

### Q28：Operator 与直接提交 CLI 各有什么边界？

要点：CLI 适合显式的一次提交；Operator 用声明式 CR、status 和 reconciliation 管生命周期、升级及策略，更容易接入 GitOps，但同时引入 CRD/Operator 版本、RBAC、finalizer、webhook 与升级兼容问题。删除 Operator 前应先处理受管 CR；CRD 删除可能级联删除资源。

追问：改 CR 后旧作业状态怎样迁移？应结合 savepoint/checkpoint、稳定 UID、upgradeMode 和回滚方案回答。危险说法：“Operator 会自动保证任意版本无损升级”。

## 常见算子编码追问

### Q29：Spark transformation 和 action 如何区分？

要点：select/filter/withColumn/groupBy 等先构建逻辑计划；count/collect/write 等 action 触发执行。多个 action 可能重复计算 lineage，cache/persist 是否值得取决于复用、内存与重算成本。

追问：`explain()` 是 action 吗？为什么连续 write 和 count 可能重算？危险说法：“每写一行 DataFrame 代码就立即处理一次全量数据”。动手：Lab 02、Lab 15 Spark 题。

### Q30：distinct、dropDuplicates 和 Window latest 有何不同？

要点：distinct 比较整行；dropDuplicates(keys) 每个 key 留一行但不表达保留规则；Window + 明确排序才能表示 latest，且必须处理排序字段平局。

追问：两个版本 ingest_time 相同怎么办？危险说法：“输入文件顺序能保证分布式去重选择”。动手：[Lab 15](../labs/15-operator-drills/README.md)。

### Q31：repartition、coalesce 和 AQE 如何影响分区？

要点：repartition 通常全量重分布，可增减分区并按 key 布局；coalesce 常用于窄依赖地减少分区，但可能造成不均；AQE 可在运行时合并小 shuffle partition。输入文件数、task 数、shuffle 分区和输出文件数不是一个概念。

追问：为什么配置 200 个 shuffle partitions 可能只写出很少文件？危险说法：“coalesce(1) 是小文件通用修复”。

### Q32：Flink map、flatMap、filter 的输出基数有什么区别？

要点：map 通常一进一出并可改变类型；flatMap 可零到多输出，适合解析兼隔离/拆分；filter 保持类型但只保留满足条件的记录。异常处理和 side output 仍需单独设计。

追问：非法 JSON 用 flatMap 静默丢弃是否足够？危险说法：“算子返回 null 就等同于过滤”。

### Q33：Flink keyBy、reduce、aggregate、process 如何选择？

要点：keyBy 按 key 路由并建立 keyed state 范围；reduce 同类型增量合并并可能持续输出更新；aggregate 可用独立 accumulator 增量计算；process 提供状态、timer、side output 等底层能力，但复杂度更高。

追问：running total 下游为什么不能把每次输出继续 sum？危险说法：“keyBy 会立刻得到一张最终分组表”。

### Q34：Spark latest 与 Flink first-seen 都叫去重，结果为何不同？

要点：latest 是版本选择，first-seen 是到达顺序选择。本课程小题中同一 e1 分别选择 2,400 和 2,000 分收入。持续更新要设计版本、撤回/upsert、乱序和状态保留，不能只放一个 seen 标记。

追问：processing-time TTL 到期后旧事件重放会怎样？危险说法：“event_id 相同就能永久、全局、确定地去重”。
