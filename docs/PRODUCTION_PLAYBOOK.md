# 生产问题手册：13 类需要会排查的问题

这里的“常见”指具有反复出现的通用故障模式，不是面试频率或线上事故占比统计。以下是教学排障框架；真实事故要遵守团队变更、数据权限和回滚流程。本仓库只对合成数据演练。

先记录业务影响与时间线，保留日志/checkpoint/source 范围；检查输入量→有效量→去重量→聚合量→已提交量。**先恢复服务并不等于可以省略结果对账。**

## 1. Join 后报表金额突然增大

证据：输入订单不变、Join 输出增加；查维表一键多行、时间区间重叠与更新。

处理：停止发布错误报表，隔离重算；按业务选 latest 或 as-of，不用金额 distinct 消除重复。验证订单行级映射、收入、维度和未匹配率；回滚到上个已验收版本。动手：[Lab 11](../labs/11-spark-join/README.md)。

## 2. Spark 少量 task 极慢、spill 高

证据：task 长尾、每分区字节与热 key、GC、executor 丢失记录；先分清倾斜、Join 放大和资源异常。

处理：对热 key 的数据来源和计算形态做针对性修改，一次一个变量。修复后比较 p95/max、spill 与业务真值，不只比平均耗时。不要直接在生产 collect 全表。动手：Lab 04、Lab 13 A。

## 3. 小文件膨胀、调度耗时高

证据：文件数/大小分位数、目录 listing 与任务启动耗时、分区键基数、每批输入量。

处理：在隔离路径试验合并/写出布局，控制输出分区与提交频率的权衡；验证分区裁剪、文件统计和下游读延迟。别把 coalesce(1) 当统一方案，也别改流触发周期却忽略新鲜度 SLA。

## 4. 流任务 RUNNING 但没有窗口结果

证据：source offsets/输入速率、解析失败、事件时间分布、各输入 watermark、sink 已提交文件与仍在进行文件。

处理：先区分没有输入、全被隔离、窗口未关闭、提交未完成；按 Lab 06 检查 idleness 与迟到配置，不能靠伪造更大 watermark 让页面有数。验收已关闭窗口真值与 late 记录去向。参考 [Flink 水位线与空闲输入](https://nightlies.apache.org/flink/flink-docs-release-2.2/docs/dev/datastream/event-time/generating_watermarks/)。

## 5. checkpoint 超时、反压向上游蔓延

证据：拆开 start delay/alignment、状态持久化耗时；看上下游吞吐、sink p99、存储限流与 state size。

处理：辨认下游容量还是状态存储问题，避免只给被反压的上游加 CPU。缓解措施须以 lag、连续成功 checkpoint、恢复耗时与 I/O 成本验收。两种现场比较与 unaligned 边界见 [Lab 13 B](../labs/13-incident-drills/README.md)。

## 6. 状态越来越大、恢复越来越久

证据：key 基数、窗口未清理数、watermark 进展、TTL、精确 UV 集合大小、每 checkpoint 字节与恢复时长。

处理：先查语义上的无界状态；评估有业务依据的保留期、窗口、可合并 sketch/分层计算。TTL 变短可能使旧重复穿过去重，不是无代价内存优化。当前 Flink 用 HashSet 精确 UV，因此不能将此聚合原样推到任意 PB 流量。动手：Lab 06 和 SEMANTICS。

## 7. 发布新版本后无法从旧状态恢复

证据：operator UID、state schema/serializer、key/max parallelism、connector 版本、source 拓扑与目标 savepoint。

处理：保留旧作业制品和恢复点，用隔离 sink 做兼容恢复测试；明确回滚步骤和状态迁移。不要为启动成功就允许丢掉未映射状态，也不要从同一快照开两份作业写同一个 sink。动手：[Lab 07](../labs/07-flink-recovery/README.md)，约束见 [Flink Savepoints](https://nightlies.apache.org/flink/flink-docs-release-2.2/docs/ops/state/savepoints/)。

## 8. Kafka lag 增长、扩容没有收益

证据：逐 partition lag 和流量、实际 source 并行、key 分布、下游吞吐、broker/sink 约束、保留期。

处理：先找限制环节，再测扩容收益；把净追赶速率纳入 RTO，避免日志在追平前过期。扩 partition 是有顺序/路由影响的变更，需评估，不能在未知 topic 上试。动手：Lab 13 C。

## 9. 重试后重复入账，删除数据又出现

证据：相同业务键/批次是否重放、source version、提交与 ACK 的时间、删除版本是否保留。

处理：幂等键+可验证提交协议，订单快照以版本替换并保留墓碑；先隔离错误结果再修复与重放，不直接在生产盲删重复行。对 commit 前、commit 后、旧更新、同版本冲突分别测试。动手：[Lab 12](../labs/12-production-correctness/README.md)。

## 10. CDC schema 变化，作业成功但数据少了

证据：schema/version、quarantine 比例、null/默认值、类型变更、单位/时区、字段来源；不能只看 job exit code。

处理：明确兼容新增与破坏性变更，保留原始数据和失败原因；先用旧/新样本建立契约测试，再灰度上线；回放需要版本化解析规则。课程未集成 Debezium/Flink CDC，Lab 12 只覆盖已规范化变更的消费逻辑。

## 11. Ray 内存耗尽、actor 重启、吞吐抖动

证据：heap/object store/显存分别测，actor 个数、每实例模型大小、batch 解码峰值、in-flight 对象与 driver 引用；核对是否真的 OOM kill。

处理：先限并发、限在途批次并释放无用引用，再测吞吐/内存曲线；actor 重启需应用级状态恢复，不靠无限重试维持健康。不要关闭保护去“修复”内存。动手：Lab 09、Lab 13 D；[Ray OOM 保护](https://docs.ray.io/en/latest/ray-core/scheduling/ray-oom-prevention.html)。

## 12. 补数覆盖实时新值，或消费者读到半成品

证据：writer 数量、业务版本、输出分区/路径、提交标记、读端是否尊重已提交快照。

处理：隔离回填输出、独立对账、受控发布与回滚；设计 writer fencing 或表事务，不把本地 rename 语义照搬对象存储。批次标记要有稳定命名空间且受生命周期治理。动手：Lab 09 的 staging 发布与 Lab 12 的 stale update。

## 13. Kubernetes 上 Pod 起不来或反复重启

证据：先保存 `kubectl describe pod`、namespace events、container last state/exit code、调度条件和 ServiceAccount。ImagePullBackOff 聚焦镜像名、CPU 架构、registry 网络/凭据；Pending 聚焦 requests、节点容量、taint/affinity/PVC；OOMKilled 区分控制进程与执行进程；Forbidden 精确到调用者的 verb/resource/namespace。

处理：一次修复一个已证明的根因，保留失败现场；不要用 cluster-admin、无限重启、移除 memory limit 统一绕过。Pod 恢复后还要检查 Spark/Flink/Ray 作业状态以及业务输出；控制 Pod 状态要落在外部持久存储并经过恢复验证。动手：[Lab 14](../labs/14-kubernetes/README.md)。

## 统一关闭事故标准

至少同时回答：服务是否恢复？lag/新鲜度是否恢复？重复/丢失/错误更新是否核对？迟到和补数是否闭环？修复是否有监控和回归测试？还剩哪些风险？

排障练习不是让你记住“问题→参数”的字典。面试时，主动提出能推翻自己假设的下一条证据，通常比堆术语更能展示真实理解。
