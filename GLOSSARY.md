# 专业术语表（GLOSSARY）

本文件定义 `AiHauler`（方案 B）核心领域概念与统一语言。所有文档、代码命名、注释与评审必须严格使用以下术语，严禁混用或发明同义词。上游存储与共识基础术语沿用 `wiqun/AiDb`（`ColumnFamily`、`WriteBatch`、`WriteThread`、`SuperVersion`、`PrefixBloom`、`WriteStall`、`CompactionFilter`、`Checkpoint`）与 `wiqun/AiKv`（`NodeSharedWal`、`ReadyDriver`、`DurableApplyBarrier`、`MetaRaft`、`RouteSnapshot`）既有定义。

> **边界约束**：仅界定「是什么」与职责边界，不写具体字节编码或内部锁细节（详见 `docs/specs/`）。

## 领域与队列概念

| 术语 / 代码标识 | 中文名称 | 严格定义与边界约束 | 禁用同义词 |
| :--- | :--- | :--- | :--- |
| `MsgQueue` (`MQ`) | 业务消息队列 | 承载 `Normal` 与 `Dead` 两种状态业务消息的持久化可见性队列，支持延迟投递、租约隐藏、指数退避与死信流转 | `NormalQueue`, `EventPipe` |
| `TransQueue` (`TQ`) | 半事务回查队列 | 承载发送端 `CreateTransaction` 创建的半事务超时存根，超时后触发 `SenderManage` 回查业务库补偿或清理 | `HalfQueue`, `CheckbackQ` |
| `QueueShard` | 队列逻辑分片 | 由 `(app_hash, QueueKind, part_index)` 唯一标识的最小顺序写与扫描单元；单分片内读改写严格线性一致 | `Bucket`, `PartitionKey` |
| `QueueGroup` | 队列共识组 | MultiRaft 集群中承载一组 `QueueShard` 的数据复制组（3 副本或 2 数据 + 1 `Witness`），是故障切换与迁移单位 | `RaftShard`, `DataShard` |
| `LeaseFence` (`dc`) | 租约代际令牌 | 消息单调递增的 `DeliveryCount`（首次投递为 `1`），用于 `DeleteMessages` / `ReconsumeMessage` 的乐观 CAS 并发防重 | `ReceiptHandle`, `LockToken` |
| `VisibilityLease` | 可见性租约 | 消息被拉取后自动进入隐藏态的保护窗口（默认 120s），超时未删除则重新变为可消费态 | `InFlightTimeout`, `AckWindow` |
| `DeadLetter` (`Dead`) | 死信状态 | 普通消息累计投递达到 `1 + MaxNormalRedeliveryCount` 后转入的持久化降级状态，按固定长周期（默认 3600s）循环重试，永不静默丢弃 | `DLQ`, `PoisonBin` |
| `SafeCursor` | 安全水位游标 | 每个 `(QueueShard, MsgStatus)` 在内存中维护的单调时间下界，严格保证 `[0, SafeCursor)` 内无存活索引键 | `ScanOffset`, `Watermark` |
| `LongPollWaiter` | 长轮询等待者 | 消费者发起带 `wait_timeout_ms > 0` 的拉取时在服务端挂起的条件等待者，新消息入队或延迟到期时毫秒级唤醒 | `PushSubscriber`, `StreamClient` |

## 存储与共识概念

| 术语 / 代码标识 | 中文名称 | 严格定义与边界约束 | 禁用同义词 |
| :--- | :--- | :--- | :--- |
| `PayloadCF` (`cf_payload`) | 不可变消息体列族 | 存放消息业务载荷与 W3C 链路追踪上下文的 `AiDb` 列族；写一次、删一次，租约与重试期间全程只读 | `BodyCF`, `DataCF` |
| `MetaCF` (`cf_meta`) | 队列元数据列族 | 存放定长 14B 状态头（`status`, `dc`, `ready_at_ms`, `part`）的列族，承担幂等去重与 `LeaseFence` 校验 | `HeaderCF`, `StateCF` |
| `ReadyIdxCF` (`cf_ready_idx`) | 就绪时间索引列族 | 仅存放立即可消费（或首次就绪）条目的严格单调时间索引列族，避免与远期租约产生 L0 SST 区间重叠 | `TimeIdxCF`, `QueueIdxCF` |
| `LeaseIdxCF` (`cf_lease_idx`) | 租约与延迟索引列族 | 存放消费中在途租约（`+120s`）、延迟发送、退避重试与事务超时的时间索引列族 | `DelayIdxCF`, `TimerCF` |
| `RaftMetaCF` (`cf_raft_meta`) | 共识位点列族 | 集群模式下与业务列族同批原子提交各 `QueueGroup` 应用位点与持久化水位的列族 | `ApplyCF`, `SmMetaCF` |
| `NodeSharedWal` | 节点级共享单 WAL | 集群模式下节点内全部共识组共享的单条顺序预零分段 WAL，与业务 `AiDb` 实例物理隔离 | `RaftLogDB`, `PerGroupWal` |
| `ReadyDriver` | 同步批驱动器 | 固定 OS 线程同步批驱动本节点所有 `RaftCore` 状态机实例的共识调度器，消除 per-group 异步任务跳转开销 | `RaftLoop`, `ConsensusPool` |
| `DurableApplyBarrier` | 持久化应用屏障 | 集群关闭 `AiDb` 本地 WAL 时的后台协调器，严格按「业务列族刷盘 → `RaftMetaCF` 持久化水位 → 回收 Raft 日志」顺序推进 | `FlushBarrier`, `WalPurgeGate` |
| `EpochRangeGC` | 纪元范围清理 | 仅在已刷盘 SST 边界按 `[0, SafeCursor)` 发起的粗粒度 `delete_range_cf` 与 `delete_files_in_range_cf` 物理卸载机制 | `TombstoneSweep`, `AutoCompactor` |

## 客户端与业务适配概念

| 术语 / 代码标识 | 中文名称 | 严格定义与边界约束 | 禁用同义词 |
| :--- | :--- | :--- | :--- |
| `ITransPipe` | 事务管道核心契约 | `TL.Hauler` 对上层 `TL.PipeQueue` 暴露的 8 原语 + `Clear` 唯一接口边界，保持签名 100% 向后兼容 | `IMqClient`, `IHaulerPipe` |
| `IBatchTransPipe` | 批量与长轮询扩展契约 | 继承自 `ITransPipe` 的非破坏性可选扩展接口，提供 `SendMessagesBatch` 与显式长轮询拉取 | `IAsyncTransPipe`, `IHaulerV2` |
| `IPipeTransDatabase` | 业务事务库契约 | `TL.PipeQueue` 定义的业务数据库接口，确保 `TransRecord` 与业务数据在同一个本地 ACID 事务内提交 | `IOutboxStore`, `ITxRepo` |
| `DualDrainBridge` | 双读平滑切流桥 | 灰度迁移期供消费端同时排空旧 Redis `TL.Hauler` 存量并消费新 `AiHauler` 增量的过渡适配器 | `ShadowProxy`, `MigrationShim` |

## 消息生命周期状态机

| 状态 | 进入条件 | 合法迁移与终态 |
| :--- | :--- | :--- |
| `Ready(Normal)` | `SendMessage(delay=0)` 幂等插入 `cf_payload` + `cf_meta` + `cf_ready_idx` | 拉取命中 → `Leased(Normal, dc=1)` |
| `Delayed(Normal)` | `SendMessage(delay>0)` 写入 `cf_lease_idx` | 到期扫描命中 → `Leased(Normal, dc=1)` |
| `Leased(Normal, dc)` | `ReceiveMessages` 原子推进 `dc += 1`，移除旧索引并写入 `cf_lease_idx(now+120s)` | `DeleteMessages(dc)` → **终态已删除**；`ReconsumeMessage(dc)` → `Delayed(Normal)`；租约超时再次拉取 → 若 `dc+1 >= 1+MaxNormalRedeliveryCount` 转 `Leased(Dead)`，否则 `Leased(Normal, dc+1)` |
| `Leased(Dead, dc)` | 达到死信阈值或 `ReceiveDeadMessages` 拉取 | `DeleteMessages(dc)` → **终态已删除**；`ReconsumeMessage(dc)` 或超时 → `Delayed(Dead, +3600s)` 循环重试 |
| `Pending(Trans)` | `CreateTransaction` 写入 `cf_payload` + `cf_meta` + `cf_lease_idx(now+120s)` | 正常提交后 `DeleteTransactions` → **终态已删除**；超时被 `ReceiveTimeoutTransactions` 拉取 → 隐藏 `+30s` 等待回查完成后 `DeleteTransactions` |
