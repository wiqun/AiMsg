# 系统架构与组件目录（ARCHITECTURE）

本文件描述 `AiHauler`（方案 B）的全局架构、无环依赖拓扑（DAG）、核心不变量以及与现有 `TL.PipeQueue` / `TL.QueueMissive` 业务体系的精确边界。

## 1. 端到端业务与系统分层拓扑

```mermaid
flowchart TD
    subgraph DotNet["业务微服务进程 (.NET 10, 无状态 K8s Pod)"]
        QM["TL.QueueMissive<br>TransMissiveDef / NoTransMissiveDef<br>(零反射委托优化, API 100% 不变)"]
        PQ["TL.PipeQueue<br>PipeQueueSender / SenderManage / ReceiverManage<br>(本地 Outbox/Inbox 协议不变)"]
        BIZDB[("业务数据库 MySQL / Mongo<br>IPipeTransDatabase<br>(业务表 + TransRecord 同库 ACID)")]
        SDK["TL.AiHauler (.NET 10 SDK)<br>AiDbTransPipe : ITransPipe, IBatchTransPipe<br>(gRPC 路由缓存 + 启动门禁 + 热更新)"]
        QM --> PQ
        PQ --> BIZDB
        PQ --> SDK
    end

    subgraph RustCluster["AiHauler 分布式集群 (3+ 节点, Safe Rust)"]
        SRV["server<br>gRPC / HTTP2 接入 + 长轮询唤醒 + 路由重定向"]
        ENG["engine<br>队列状态机 + Per-Shard 锁 + SafeCursor"]
        CLU["cluster<br>MetaRaft + QueueGroup ReadyDriver + RpcTransport"]
        STO["storage<br>4-CF DataDB 装配 + EpochRangeGC + 快照导入导出"]
        WAL["NodeSharedWal<br>节点级共享单预零 WAL"]
        AIDB[("wiqun/AiDb v2.0<br>纯同步嵌入式 LSM-Tree")]

        SRV --> ENG
        SRV --> CLU
        CLU --> ENG
        CLU --> WAL
        ENG --> STO
        CLU --> STO
        STO --> AIDB
    end

    SDK -- "gRPC HTTP/2 (Protobuf + W3C Trace)" --> SRV

    classDef dotnet fill:#e5dbff,stroke:#7950f2,color:#3b1f82
    classDef orch fill:#dbeafe,stroke:#1d4ed8,color:#1e3a8a
    classDef coord fill:#ffe8cc,stroke:#f76707,color:#7c2d00
    classDef atomic fill:#d3f9d8,stroke:#2b8a3e,color:#1b4332
    classDef store fill:#f1f3f5,stroke:#64748b,color:#1e293b

    class QM,PQ,SDK dotnet
    class SRV orch
    class ENG,CLU coord
    class STO,WAL atomic
    class BIZDB,AIDB store
```

## 2. Rust 服务端内部 7 组件单向无环 DAG

`aihauler-server` 严格遵循 `基础层 -> 原子层 -> 协同层 -> 编排层` 分层纪律，禁止同层互调或反向依赖：

```mermaid
flowchart TD
    server --> engine
    server --> cluster
    server --> protocol
    cluster --> engine
    cluster --> storage
    engine --> storage
    storage --> codec
    protocol --> common
    codec --> common

    classDef orch fill:#e5dbff,stroke:#7950f2,color:#3b1f82
    classDef coord fill:#ffe8cc,stroke:#f76707,color:#7c2d00
    classDef atomic fill:#d0ebff,stroke:#1c7ed6,color:#0b3d70
    classDef base fill:#f1f3f5,stroke:#868e96,color:#343a40

    class server orch
    class engine,cluster coord
    class protocol,codec,storage atomic
    class common base
```

## 3. 核心架构不变量（不可违背红线）

1. **事务边界不可越界（拒绝双写回退）**：`IPipeTransDatabase` 维护的 `TransRecord`（`SendLog` / `Receive`）必须继续与业务表同处业务数据库本地事务中；`AiHauler` 严格替代 `ITransPipe` 管道层，不在异构 DB 场景下越权接管业务去重表。
2. **强一致持久性（RPO = 0）**：
   - 单机开发/测试模式：`AiDb` 开启本地 WAL（`sync = true`）经 `WriteThread` 组提交落盘。
   - 生产集群模式：所有写操作经所属 `QueueGroup` Leader 写入 `NodeSharedWal` 并复制到多数派后提交；`DataDB` 关闭本地 WAL（`disable_data_wal = true`）并由 `DurableApplyBarrier` 强制保证「先刷业务 4 CF 与 `RaftMetaCF` 持久化水位，再裁剪 Raft 日志」（详见 [ADR-003](./docs/decisions/003-ready-loop-multiraft-and-wal-free-apply.md)）。
3. **四列族物理隔离与零重叠就绪队列**：`cf_payload`（不可变 LZ4）、`cf_meta`（定长 14B 状态与 `dc`）、`cf_ready_idx`（严格单调立即可消费索引）、`cf_lease_idx`（+120s 在途租约、延迟与超时事务索引）分离，避免 120s 租约墓碑污染 `cf_ready_idx` 导致 L0 SST 区间重叠（详见 [ADR-002](./docs/decisions/002-four-cf-ready-lease-separation.md)）。
4. **单分片确定性状态机**：`QueueShard` 内所有状态转移（去重检查、拉取租约、逐条独立的死信迁移、`dc` 乐观锁删除与重试）在 `QueueGroup` Leader 单飞序列化生成确定性 `StorageBatch`，彻底根除 `TL.Hauler` Lua Bug #1/#2 类批次污染与索引失步。
5. **纯 Safe Rust 与单文件上限**：全仓 `#![forbid(unsafe_code)]`，非测试代码禁止 `unwrap`/`expect`/`panic`，单 `.rs` 文件严格不超过 800 行，所有共享资源显式注入、零全局可变单例。
6. **无空轮询事件驱动**：服务端为每个 `(app_hash, QueueKind, MsgStatus)` 维护轻量内存条件通知器，客户端长轮询在新消息入队或延迟到期时毫秒级唤醒，空闲期零扫描磁盘、零 16-RTT 网络风暴。

## 4. 组件目录与契约导航

| 组件 | 层级 | 职责边界 | 详细规约 / 决策 |
| :--- | :--- | :--- | :--- |
| `common` | 基础层 | 类型化 `Error`、配置模型与校验、`fnv1a_64` 稳定哈希、虚拟时钟（测试用）、原子指标与常量 | [storage-engine.md](./docs/specs/storage-engine.md) |
| `codec` | 原子层 | `cf_payload` / `cf_meta` (14B) / `cf_ready_idx` / `cf_lease_idx` 二进制安全编码与 `TimeIdxPrefixExtractor` (11B) | [storage-engine.md](./docs/specs/storage-engine.md) |
| `protocol` | 原子层 | `aihauler.proto` gRPC 协议生成与编解码、状态码映射、`NotLeader` 路由提示头 | [protocol-and-dotnet-sdk.md](./docs/specs/protocol-and-dotnet-sdk.md) |
| `storage` | 原子层 | `DataDB`（5 CF 含 `cf_raft_meta`）装配、显式缓存配额、`SafeCursor`、`EpochRangeGC`、`Checkpoint`/SST 导入导出 | [storage-engine.md](./docs/specs/storage-engine.md) · [ADR-002](./docs/decisions/002-four-cf-ready-lease-separation.md) |
| `engine` | 协同层 | 纯同步队列状态机（8 原语 + 批量入队 + `Grab`）、每条独立死信流转、`dc` CAS、单机/集群统一 `StorageBatch` 生成 | [storage-engine.md](./docs/specs/storage-engine.md) |
| `cluster` | 协同层 | `MetaRaft` + `QueueGroup` 同步 `ReadyDriver`、`NodeSharedWal`、`MultiRaftBatch` RPC、`DurableApplyBarrier`、快照与在线扩缩容 | [cluster-ha-and-migration.md](./docs/specs/cluster-ha-and-migration.md) · [ADR-003](./docs/decisions/003-ready-loop-multiraft-and-wal-free-apply.md) |
| `server` | 编排层 | gRPC/HTTP2 接入、长轮询 `LongPollWaiter` 调度、按 `RouteSnapshot` 路由与转发、优雅停机排空与 `/metrics` 暴露 | [protocol-and-dotnet-sdk.md](./docs/specs/protocol-and-dotnet-sdk.md) · [ADR-004](./docs/decisions/004-rpc-transport-and-itranspipe-adaptation.md) |
| `TL.AiHauler` (.NET 10) | 客户端 SDK | `AiDbTransPipe : ITransPipe, IBatchTransPipe`、gRPC 通道池、路由缓存、两阶段启动门禁、Apollo 热更新、OTel 透传与 `DualDrainBridge` | [protocol-and-dotnet-sdk.md](./docs/specs/protocol-and-dotnet-sdk.md) · [cluster-ha-and-migration.md](./docs/specs/cluster-ha-and-migration.md) |

## 5. 架构决策记录（ADR）索引

- [ADR-001: 选择基于 AiDb 的原生分布式事务消息服务（方案 B）](./docs/decisions/001-native-aidb-queue-vs-aikv-dropin.md)
- [ADR-002: 四列族物理隔离（Ready 与 Lease 分离）与纪元反墓碑清理](./docs/decisions/002-four-cf-ready-lease-separation.md)
- [ADR-003: 同步 Ready-Loop MultiRaft、节点共享单 WAL 与集群无本地 WAL 屏障](./docs/decisions/003-ready-loop-multiraft-and-wal-free-apply.md)
- [ADR-004: 客户端通信协议选型与 ITransPipe / TL.PipeQueue 零侵入适配](./docs/decisions/004-rpc-transport-and-itranspipe-adaptation.md)
