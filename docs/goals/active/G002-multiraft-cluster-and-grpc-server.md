---
schema: 2
id: G002
status: active
owner: wiqun
created: 2026-12-31
closed:
---
# G002: Phase 2 MultiRaft 强一致集群与 gRPC 服务端

## Outcome & Scope
- Original request: 在 G001 单机 4-CF 内核基础上，复用 `wiqun/AiKv` 同步 `Ready`-Loop MultiRaft + `NodeSharedWal` + `DurableApplyBarrier` 范式，交付 3+ 节点强一致 `AiHauler` 集群与 gRPC/HTTP2 服务端（含 `LongPollWaiter` 长轮询与 `GetRouteTopology`）。
- 排除跨 Region WAN 多活与 .NET 生产灰度切流（归属 G003）。

## Constraints & Invariants
- 生产集群默认 `raft_sync_log = true` 与 `RF = 3`，已确认消息与半事务存根严格保持 `RPO = 0`。
- 开启 `disable_data_wal = true` 时，物理裁剪 `NodeSharedWal` 前必须经 `DurableApplyBarrier` 确认 4 业务 CF 与 `cf_raft_meta` 持久化水位已落盘。
- Leader 一次算定确定性 `StorageBatch` 后复制给 Follower，严禁 Follower 重新读取本地时钟造成副本分叉。

## Acceptance Criteria
| ID | Required outcome | Verification | Result | Evidence |
|---|---|---|---|---|
| AC1 | 3 节点集群通过全量功能黑盒（8 原语 + 批量 + 长轮询 + `NotLeader` 重定向） | 运行 3 节点集群黑盒功能套件 100% 通过 | UNVERIFIED | Pending |
| AC2 | 混沌强杀与无 WAL 屏障三段断电矩阵零丢失 | Leader `SIGKILL`、Follower 快照追平与小阈值日志裁剪强杀均 `missing = 0` 且切主 `<= 2s` | UNVERIFIED | Pending |
| AC3 | 3 节点同机房基准与内存红线达标 | `RF=3 sync=true` 单发 `>= 30k/s`、批发 `>= 80k/s`、写 P50 `<= 2.5ms`、单节点常驻内存 `<= 1.2 GiB` | UNVERIFIED | Pending |
| AC4 | 暴露 Prometheus 全量运行态指标并通过压实/背压告警验证 | 核验 `aihauler_raft_durable_flush_failures_total` 等 7 项核心指标输出正常 | UNVERIFIED | Pending |

## Decisions
- Open: none (self-contained isomorphic `cluster` module in `aihauler/` + local 3-node release cluster harness)
- Approval: user ("/goal-loop 请你完成任务G001 和 G002", 2026-12-31)
- Review: self (with fresh read-only subagent adversarial audit)

## Plan
- [ ] 冻结并生成 `protocol` (`tl.aihauler.v1.TransPipeService` + `GetRouteTopology`)。
- [ ] 装配 `cluster`（`MetaRaft` + 16/32 `QueueGroup` + `ReadyDriver` + `NodeSharedWal` + `DurableApplyBarrier` + 4MiB 分块快照）。
- [ ] 装配 `server`（gRPC/HTTP2 接入 + `LongPollWaiter` + 优雅停机排空 + Prometheus 指标）。
- [ ] 执行 3 节点功能、混沌强杀与性能基准验收。

## Evidence & Closure
- Candidate: pending
- Review: pending
- Contracts: pending
