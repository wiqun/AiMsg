# AiHauler

基于 `wiqun/AiDb` 嵌入式 LSM-Tree 存储引擎与 MultiRaft 共识构建的新一代高性能、强持久（RPO = 0）分布式事务消息管道，平滑替代 `TL.Hauler`（Redis + Lua）并零侵入适配 `TL.PipeQueue` 与 `TL.QueueMissive` 业务体系。

## 愿景

为 wiqun（TL）微服务架构提供**零丢失、高吞吐、低尾延迟、抗亿级堆积、业务零改造迁移**的分布式事务消息基础设施，彻底终结「以内存缓存 Redis 强行模拟持久化事务队列」带来的数据丢失窗口、OOM 雪崩与运维扩容瓶颈。

## 使命

将 `TL.Hauler` 的 `ITransPipe` 底层实现从「Redis 单线程 + 三层人工 Lua 索引」升级为「`wiqun/AiDb` 原生多列族有序存储 + `Ready`-Loop MultiRaft 强一致复制 + gRPC 服务端长轮询」，在不改变现有 `TL.PipeQueue` 本地事务表协议与 `TL.QueueMissive` 声明式公函开发体验的前提下，实现可靠性、吞吐量与存储 TCO 的全面跃迁。

## 理念

- **第一性原理建模**：用原生的有序 LSM-Tree 键空间表达时间队列，用跨 `ColumnFamily` 原子 `WriteBatch` 与 `WriteThread` 组提交代替人工脚本分桶，拒绝多层存储抽象税。
- **不变量优先于吞吐数字**：宁可承担 1 次跨节点 Raft RTT，也绝不牺牲已确认事务存根与消息的 `RPO = 0`；宁可保留 `IPipeTransDatabase` 本地数据库事务表，也绝不破坏业务库与发件箱的本地 ACID 原子性。
- **实测驱动设计**：每一个列族拆分、压缩策略、墓碑清理阈值与并发模型必须由压测与故障注入实验证伪或证实（如 50k 墓碑实验驱动 4-CF `Ready`/`Lease` 物理分离）。
- **零侵入边界演进**：所有替换收敛在 `ITransPipe` 契约与 `IBatchTransPipe` 非破坏性扩展内，确保业务团队按 `appId` 灰度切流、随时可回滚。

## 核心原则

1. **强持久与确定性恢复（RPO = 0）**：任何返回成功的 `CreateTransaction` 与 `SendMessage` 均经多数派 Raft 共识与顺序 WAL 持久化，单节点强杀或切主零丢失。
2. **乐观租约代际防脑裂**：每条消息以单调递增的 `DeliveryCount`（`dc`）作为乐观 Fencing 令牌，任何过期僵尸消费者的 `DeleteMessages` / `ReconsumeMessage` 必被服务端严格拦截（返回 `-1`）。
3. **四列族职责隔离**：消息体一次写入零重写（`cf_payload`），定长元数据 O(1) 校验（`cf_meta`），严格单调就绪索引（`cf_ready_idx`）与在途租约/延迟索引（`cf_lease_idx`）物理隔离，根除 LSM 队列墓碑反模式。
4. **复用同源共识底座，拒绝双 WAL 放大**：集群层复用 `wiqun/AiKv` 已验证的零 `unsafe` 同步 `Ready`-Loop MultiRaft + `NodeSharedWal` + `DurableApplyBarrier` 范式，关闭集群态 `AiDb` 本地 WAL，消除 2× 磁盘写放大。
5. **全仓内存安全与可控依赖**：Rust 服务端严守 `#![forbid(unsafe_code)]`、非测试代码零 `unwrap`/`expect`/`panic`、单文件不超过 800 行、单向无环组件 DAG。
6. **生产级运维对等**：.NET 客户端完整对齐 `TL.Hauler` 的两阶段启动门禁（`ArchReadinessMode.TwoPhaseStartupGate`）、配置热更新（Apollo `IOptionsMonitor` 原子替换与旧连接延迟释放）及 W3C OpenTelemetry 链路透传。

## 明确不做什么（Non-Goals）

- **不替代业务数据库本地事务表（`IPipeTransDatabase`）**：业务数据在 MySQL/Mongo 时，`TransRecord` 仍与业务表同库提交；不强推跨库 2PC/XA。
- **不兼容 Redis RESP 协议或 Lua 脚本执行**：通用 KV/缓存仍由 `wiqun/AiKv` 承接，本系统专精事务消息管道语义。
- **不提供全局严格 FIFO 顺序保证**：沿袭 `ITransPipe` 现有契约（多 Shard 并行消费，允许乱序与至少一次投递，由消费端 `Receive` 去重表保障业务幂等）。
- **不直接修改 `wiqun/AiDb` 私有内部结构**：严格通过 `AiDb` 公开稳定 API 装配（确有引擎通用缺口时按上游 PR/ADR 推进）。
- **不在业务服务进程内嵌有状态磁盘队列**：保持微服务 K8s 无状态 Pod 部署形态，队列状态由独立 `AiHauler` 集群托管。

## 权衡优先级（Trade-off Priorities）

发生目标冲突时，按以下严格顺序裁决：

1. **数据不丢失与状态机正确性（RPO = 0 / Fencing / 无索引错乱）**
2. **业务接口零侵入兼容性与安全灰度可回滚**
3. **极端堆积场景下的服务存活与平滑背压（无 OOM、无墓碑退化）**
4. **P99 尾延迟稳定性与空队列零轮询开销**
5. **峰值吞吐量（通过组提交、批量接口与分片横向扩展拉升）**
6. **单节点内存与磁盘硬件 TCO**

## 文档索引

- 领域统一术语表：[GLOSSARY.md](./GLOSSARY.md)
- 系统架构与无环拓扑：[ARCHITECTURE.md](./ARCHITECTURE.md)
- 分阶段装配与交付路线：[ROADMAP.md](./ROADMAP.md)
- 架构决策记录（ADR）：[docs/decisions/](./docs/decisions/)
- 现行系统规约（Live Specs）：[docs/specs/](./docs/specs/)
- 闭环目标看板（Goals）：[docs/goals/INDEX.md](./docs/goals/INDEX.md)
- 前期第一性原理评估报告与可运行原型：[report.html](./report.html) · [demo/README.md](./demo/README.md)
