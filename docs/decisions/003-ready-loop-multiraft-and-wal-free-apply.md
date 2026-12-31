# 003: 同步 Ready-Loop MultiRaft、节点共享单 WAL 与集群无本地 WAL 屏障

## Status

Accepted (2026-12-31)

## Context

`wiqun/AiDb` v2.0 刻意保持单机纯同步嵌入式引擎边界，不包含分布式共识。为满足 `AiHauler` 生产级 **RPO = 0** 与单节点宕机秒级自愈需求，必须设计集群复制与持久化架构。

同属 wiqun 技术栈的 `wiqun/AiKv` 已在生产压测环境（`6×2C/2G` ext4）完成两项高价值架构演进并积累了确凿的实测教训：

1. **`AiKv` ADR-0027（2026-12-28/29）**：采用 `openraft` per-group 异步任务模型时，`74%` CPU 与 `>98%` 的 `c=1` 写延迟耗费在跨通道/跨线程跳转；改用零 `unsafe` 同步 **Ready-Loop MultiRaft（`RaftCore` + 固定线程 `ReadyDriver`）+ 节点级共享单预零 WAL（`NodeSharedWal`）+ 跨组单帧 `MultiRaftBatch` RPC + Leader 并行发网与落盘**后，`sync=true` 6 节点集群达到 `SET c=1 = 1,051 rps (p50 0.879ms)`、`SET P16 = 198.5k–226.5k rps`、`cgroup = 974 MiB`，且 `SIGKILL` 强杀 `missing_keys = 0`。
2. **`AiKv` ADR-0019（2026-12-18/24）**：集群模式下若业务 `AiDb` 仍开启本地 WAL，每笔写同时写 Raft 日志与 `AiDb` WAL 造成 2× 写放大与内存膨胀（9.6 GiB → 3.1 GiB）；通过关闭集群态 `DataDB` 本地 WAL（`disable_data_wal = true`）并引入节点级异步 **`DurableApplyBarrier`**（严格按「业务 CF 刷盘 → `RaftMetaCF` 持久化水位 → 裁剪 Raft 日志」推进），实现了零丢数且内存降低 `~67%`。

## Decision

`AiHauler` 集群层直接复用 `AiKv` 已验证的共识范式，作为独立的 `cluster` 组件装配在 `AiDb` 之上：

1. **静态+动态 MultiRaft 拓扑（`MetaRaft` + `N` 个 `QueueGroup`）**：
   - `MetaRaft`（`group_id = 0`）：全局唯一元数据共识组，维护集群节点表、虚拟槽位/分片到 `QueueGroup` 的路由映射（原子发布不可变 `RouteSnapshot`）及成员变更/迁移状态机。
   - `QueueGroup`（`group_id = 1..=G`，默认 16 或 32 组，每组默认 3 副本 RF=3，支持 `2 Data + 1 Witness` 降本形态）：每个 `QueueShard` 按 `consistent_hash(app_id, part_index) % num_vslots` 归属唯一 `QueueGroup`。
2. **同步批驱动 `ReadyDriver` + `NodeSharedWal`**：
   - 节点内 `1~2` 条固定 OS 线程同步批驱动全部 `RaftCore` 状态机，单轮 `Ready` 将同节点多个 `QueueGroup` 的日志合为 **1 次顺序写 + 1 次 `fdatasync`** 落盘至 `NodeSharedWal`（`8~16 MiB` 预零分段 + 后台 `wal-purge` 线程），同步以 `MultiRaftBatch` 跨组单帧发网且 Leader 并行发网与刷盘。
   - 生产集群默认开启 `raft_sync_log = true`（确保已确认消息与半事务存根绝对 RPO = 0）。
3. **单机/集群双模 WAL 策略与 `DurableApplyBarrier`**：
   - **单机模式**（开发/测试）：`DataDB` 开启本地 WAL（`sync = true`）走 `AiDb::WriteThread` 组提交。
   - **生产集群模式**：`DataDB` 关闭本地 WAL（`disable_data_wal = true`），状态机仅写入 `AiDb` MemTable 与运行时 `RaftMetaCF`，由后台 `DurableApplyBarrier` 按 5ms 合批窗口执行 `DB::flush_cfs(&[cf_payload, cf_meta, cf_ready_idx, cf_lease_idx])` → 写持久化位点并 `DB::flush_cf(&cf_raft_meta)` → 通知 `NodeSharedWal` 物理裁剪日志。
   - **强制同步屏障边界**：快照安装、分片迁移与离组清理在回复成功前必须同步走完屏障，绝不提前 ack。
4. **Leader 确定性读改写与时钟单调性**：
   - 所有状态迁移（`Send / Receive / Delete / Reconsume / CreateTx`）在 `QueueGroup` Leader 上由 `engine` 结合 Leader 单调时钟（`max(wall_ms, last_committed_ts_ms)`）生成**确定性 `StorageBatch`**，再将该幂等批操作作为 Raft Log Entry 复制给所有副本直接应用。
   - **关键不变量**：Follower 不重新执行 `now()` 计算或重跑业务逻辑，只重放确定的 `Put/Delete` 批，保证所有副本状态 100% 字节级一致！

## Consequences

### Positive

- **零重复造轮子，直接继承 6 节点生产级压测验证成果**：跳过 `openraft` CPU 瓶颈与 per-group WAL 内存爆炸弯路，一步到位获得低延迟（< 1ms 内核共识）与低内存（< 1.2 GiB cgroup）特性。
- **确定性日志复制彻底规避时钟漂移脑裂**：`ReceiveMessages` 的租约到期时间、`Reconsume` 的退避时间与死信转移决策由 Leader 一次算定并编码进 `StorageBatch`，Follower 即使存在时钟偏差也绝不会产生状态分叉。
- **消除双 WAL 放大**：集群态 `DataDB` 本地 WAL 写入降为 `0 B`，显著节省磁盘 IOPS 与页缓存。

### Negative

- 需从 `AiKv` 抽取或共享 `cluster` 共识内核（建议作为内部共享 crate `wiqun-multiraft` 或同构模块维护，避免双份实现漂移）。
- `ReceiveMessages` 需要经过 1 次 Raft 共识（因可见性租约推进 `dc += 1` 与隐藏时间属于状态写），带来约 `0.8~1.5 ms` 的拉取写提交延迟（因按批拉取 32~64 条均摊，单条开销仅 `~25 µs`）。

## Alternatives Considered

### 备选 A：直接引入 `openraft` 异步共识库

- **Pros**：社区现成 crate，初期代码量少。
- **Cons**：`AiKv` ADR-0027 实测已证实 `openraft` 异步任务群占满 74% CPU、`c=1` 延迟高出 85%、且在 2C 容器下 `SET P16` 落后自研 `ReadyDriver` 近 60%。
- **Why Rejected**：已有同团队实测证伪，且最终维护成本不低反高。

### 备选 B：主从异步复制（类 Redis Sentinel / RocketMQ Async Master-Slave）

- **Pros**：写入无跨节点 RTT，单请求延迟最低（~0.2 ms）。
- **Cons**：主节点宕机必然存在未同步数据丢失窗口（RPO > 0），违背事务消息「已 Ack 存根与消息零丢失」的一级硬约束。
- **Why Rejected**：违背 [PROJECT.md](../../PROJECT.md) 第一优先级不变量。

### 备选 C：集群模式下保留 `DataDB` 本地 WAL（不做 `DurableApplyBarrier`）

- **Pros**：状态机实现简单，无需协调日志裁剪屏障。
- **Cons**：每笔写入双倍 WAL 序列化与落盘，且 6 节点内存占用放大约 3 倍（参见 `AiKv` ADR-0019 实测 `9.6 GB` vs `3.1 GB`）。
- **Why Rejected**：Phase 2 初期可用作对照开关（`disable_data_wal = false`），生产集群必须具备 `DurableApplyBarrier` 并通过混沌矩阵后启用 `disable_data_wal = true`。

## Notes

- 共识拓扑、快照传输与迁槽细则见 [docs/specs/cluster-ha-and-migration.md](../specs/cluster-ha-and-migration.md)。
- 建议评估将 `AiKv` 的 `ReadyDriver` + `NodeSharedWal` 提炼为内部公共 crate，由 `AiKv` 与 `AiHauler` 共同依赖。
