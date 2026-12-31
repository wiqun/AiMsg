# AiHauler Cluster HA, MultiRaft & Zero-Downtime Migration

## Overview

本规约定义 `AiHauler` 生产多节点集群的共识拓扑（`MetaRaft` + `QueueGroup`）、共享单 WAL 与无本地 WAL 持久化应用屏障（`DurableApplyBarrier`）、可观测性指标告警体系，以及从现网 Redis `TL.Hauler` 到 `AiHauler` 的**零停机双排切流与秒级回滚方案**。决策依据见 [ADR-003](../decisions/003-ready-loop-multiraft-and-wal-free-apply.md)。

## Goals / Non-Goals

### Goals

- 3+ 节点集群在任意单节点 `SIGKILL`、磁盘故障或滚动重启期间严格保持 **RPO = 0**，自动切主恢复时间 **`<= 2 s`**。
- 复用 `wiqun/AiKv` 同步 `ReadyDriver` + `NodeSharedWal` + `DurableApplyBarrier` 范式，将 3 节点强一致集群单节点内存控制在 `<= 1.2 GiB`，彻底消除双 WAL 写放大。
- 支持在线水平扩容（新增节点后通过 SST 快照迁移 `QueueGroup` 副本与虚拟槽位）而不中断业务消费。
- 提供按 `appId` 粒度的无损灰度切流协议，覆盖普通消息、延迟消息、死信消息与半事务超时存根四种存量形态。

### Non-Goals

- Phase 2 不实现跨地域（Multi-Region WAN）强一致多活（先聚焦同 Region 多 AZ 3 副本强一致）。
- 不做旧 Redis 历史存量数据的离线导出导入（采用更安全、零格式耦合的在线 `DualDrainBridge` 自然排空）。

## Architecture

### MultiRaft 集群部署拓扑（默认 3 节点起，支持平滑扩至 6/9 节点）

```mermaid
flowchart LR
    subgraph Cluster["AiHauler 3-Node MultiRaft Cluster (同 Region 多 AZ)"]
        direction TB
        N1["Node 1 (AZ-A)<br>MetaRaft(Leader)<br>Group 1..6(L) / 7..16(F)<br>DataDB(5 CF) + NodeSharedWal"]
        N2["Node 2 (AZ-B)<br>MetaRaft(Follower)<br>Group 7..11(L) / others(F)<br>DataDB(5 CF) + NodeSharedWal"]
        N3["Node 3 (AZ-C)<br>MetaRaft(Follower)<br>Group 12..16(L) / others(F)<br>DataDB(5 CF) + NodeSharedWal"]
        N1 <-->|"MultiRaftBatch TCP + 4MiB Snapshot"| N2
        N2 <-->|"MultiRaftBatch TCP + 4MiB Snapshot"| N3
        N3 <-->|"MultiRaftBatch TCP + 4MiB Snapshot"| N1
    end
```

### 分片路由与 Leader 均衡

- **虚拟槽位映射**：固定 `NUM_VSLOTS = 256`（远小于 Redis 16384，降低路由表与迁移开销）；每个 `QueueShard = (app_hash, kind, part)` 通过 `vslot = (app_hash ^ (kind << 8) ^ part) % 256` 映射至唯一 `vslot`，再由 `MetaRaft` 发布的 `RouteSnapshot` 映射至具体 `QueueGroup`（默认 16 组）。
- **无痛扩容**：扩容节点时，通过 `MetaRaft` 发起 `MembershipChange`（Add Learner → Catch-up via `4 MiB` CRC32C SST Snapshot → Promote Voter → Transfer Leader → Remove Old Peer），客户端感知 `NotLeader` 后自动刷新 `RouteSnapshot`，无需修改任何 `PartCount` 或业务配置。
- **可选降本形态（`Log-Only Witness`）**：继承 `AiKv` `T24` 能力，在 3 副本组中可将第 3 副本配置为仅参与投票与 `NodeSharedWal` 日志确认、不落 `DataDB` 的轻仲裁副本（节省 1/3 数据盘与内存），默认生产核心交易集群采用全量 `RF = 3`。

### 集群无本地 WAL 持久化屏障（`DurableApplyBarrier`）

生产集群开启 `disable_data_wal = true` 时，严格执行四条铁律（复用 `AiKv` ADR-0019 验证逻辑）：

1. **普通写热路径零刷盘阻塞**：`QueueGroup` 多数派落盘 `NodeSharedWal` 即确认成功并应用到 `AiDb` MemTable（`WriteOptions { disable_wal: true, sync: false }`）；
2. **异步日志裁剪屏障**：`RaftCore` 触发 `purge(upto_index)` 时仅异步入队屏障请求，由节点级后台协调线程（5ms 合批窗口）依次执行：
   - `DB::flush_cfs(&[cf_payload, cf_meta, cf_ready_idx, cf_lease_idx])`；
   - 写入对应 `QueueGroup` 的 `durable_applied_index` 并执行 `DB::flush_cf(&cf_raft_meta)`；
   - 确认成功后通知 `wal-purge` 线程物理截断/回收 `NodeSharedWal` 闭段；
3. **控制面同步屏障**：快照安装、迁槽安装与离组清理在回复成功前同步等待屏障落盘；
4. **崩溃恢复权威**：节点重启后每个 `QueueGroup` 以 `cf_raft_meta` 中持久化的 `durable_applied_index` 为起点，从 `NodeSharedWal` 重放其后的全部已提交确定性 `StorageBatch`（重放幂等且无需再次访问系统时钟）。

## API / Contracts

### 零停机双排灰度切流协议（Redis `TL.Hauler` → `AiHauler`）

对任意待迁移微服务 `appId`，严格按 5 步状态机切换（通过 Apollo `MigrationRoutes[appId]` 热配置驱动，**全程无需重启业务 Pod**）：

| 步骤 | `WriteTarget` | `ReadMode` | 运行态语义与退出条件 |
| :--- | :--- | :--- | :--- |
| **Step 1（基线）** | `Redis` | `RedisOnly` | 现有全量 Redis 运行态 |
| **Step 2（开启双读）** | `Redis` | `DualDrain` | 消费者通过 `DualDrainTransPipe` 同时消费 `AiHauler` 与 `Redis`；`Delete/Reconsume/DeleteTx` 按消息来源句柄精准路由回原管道 |
| **Step 3（切换写流）** | `AiHauler` | `DualDrain` | 新产生的 `SendMessage` 与 `CreateTransaction` 100% 写入 `AiHauler`；旧 Redis 中尚未到期的延迟消息、在途死信与 120s 内未完结半事务继续由消费端 `DualDrain` 自然排空 |
| **Step 4（排空观察）** | `AiHauler` | `DualDrain` | 监控旧 Redis 中该 `appId` 的 `AllTmSeg`（Normal/Dead/TQ）连续 **72 小时全为空** 且死信清零（含业务长延迟消息最晚到期时间） |
| **Step 5（切纯 AiHauler）** | `AiHauler` | `AiHaulerOnly` | 关闭该 `appId` 对旧 Redis 的轮询，16-RTT 空轮询彻底归零，释放 Redis 资源 |

> **秒级无损回滚**：在 Step 3 / Step 4 任意时刻若发现异常，仅需将 Apollo `WriteTarget` 改回 `Redis`（保持 `ReadMode = DualDrain`），新写立即切回 Redis，同时已写入 `AiHauler` 的消息继续被 `DualDrain` 自然消费完，**回滚过程 0 丢数、0 中断**！

## Data Models

### `cf_raft_meta` 持久化状态记录

- `Key = [group_id: 4B BE][tag: 1B]`
  - `tag = 1`：`RuntimeAppliedMeta`（运行时最新应用位点与成员配置，供内存热路径使用）
  - `tag = 2`：`DurableAppliedMeta`（经 `DurableApplyBarrier` 确认 4 业务 CF 已落盘后的持久化水位，重启恢复唯一权威）
  - `tag = 3`：`MetaRouteSnapshot`（仅 `group_id = 0` `MetaRaft` 存储全集群 `RouteSnapshot`）

### 核心 Prometheus 观测与告警指标

| 指标名 | 含义 | P1 告警阈值 |
| :--- | :--- | :--- |
| `aihauler_raft_durable_flush_failures_total` | `DurableApplyBarrier` 刷盘失败次数 | `> 0` 立即告警 |
| `aihauler_raft_applied_durable_lag` | `applied_index - durable_applied_index` 水位差 | 持续 `> 50,000` |
| `aihauler_aidb_background_error` | `AiDb` 不可恢复 I/O 只读故障标志 | `== 1` 立即切主摘除 |
| `aihauler_aidb_write_stall_micros_total` | `AiDb` 四维背压限流耗时 | P99 `> 5 ms` 持续 1m |
| `aihauler_fenced_rejects_total` | 租约代际 `dc` 冲突拒绝次数 | 突增提示消费者超时或 GC 卡顿 |
| `aihauler_dead_letter_depth{app_id}` | 各业务死信队列积压深度 | `> 0` 触发业务告警 |
| `aihauler_ready_lag_seconds{app_id}` | 最老一条待消费消息滞留时间 | `> 30 s` 触发消费能力告警 |

## Testing / Limits

### 混沌容错验收矩阵（Phase 2 必过）

1. **Leader 强杀（`SIGKILL`）**：8 并发持续 `Send + Receive + Delete + CreateTx` 期间强杀主节点，验证 `<= 2s` 选主恢复、`missing_msgs = 0`、`missing_txs = 0`、无重复 ACK 通过。
2. **无 WAL 屏障三段断电点注入**：将 `snapshot_logs_threshold` 调小至 200，在①业务 CF 刷盘前、②`cf_raft_meta` 刷盘前、③`NodeSharedWal` 裁剪前分别强杀重启，验证零丢数且 `durable_applied_index` 单调不回退。
3. **滞后 Follower 快照追平**：停机 Follower 写入 50,000 条消息触发日志裁剪后重启，验证自动触发 `4 MiB` 分块 SST 快照安装并追平，期间前台 P99 不抖动。
4. **双排切流端到端演练**：在含延迟消息（30s）、死信消息与在途半事务的混合流量下执行 `RedisOnly → DualDrain → AiHauler → 回滚 Redis → 再切 AiHauler → AiHaulerOnly` 全闭环演练，验证业务侧总计数精确 100% 一致。

### 集群规划上限（单 3 节点集群推荐基线）

- 推荐硬件：单节点 `4C / 8G RAM / 500 GB NVMe SSD`（或低成本 `2C / 4G` 起步）；
- 推荐 `QueueGroup` 数：`16`（3 节点）或 `32`（6 节点）；
- 单 3 节点集群设计容量：稳态持续读写 `30,000~80,000 msg/s`（`RF=3, sync_log=true`），磁盘安全堆积容量 `> 5 亿条`（按 1KB 载荷 + LZ4 0.45× 压缩计）。
