---
schema: 2
id: G003
status: draft
owner: unassigned
created: 2026-12-31
closed:
---
# G003: Phase 3-4 .NET 10 SDK、上层零侵入适配与灰度双排切流

## Outcome & Scope
- Original request: 交付 `.NET 10` NuGet 包 `TL.AiHauler`（实现 `ITransPipe` + `IBatchTransPipe` + `DualDrainTransPipe`），完成 `TL.PipeQueue`（批发送与长轮询）与 `TL.QueueMissive`（零反射委托）非破坏增量升级，并按 `appId` 完成首批业务零停机灰度切流与回滚演练。
- 严格保留 `IPipeTransDatabase` 本地业务库事务表协议，不修改任何业务服务公函代码。

## Constraints & Invariants
- `ITransPipe`、`TransMissiveDef`、`NoTransMissiveDef`、`IPipeQueueSender` 与 `IPipeTransDatabase` 全部公开签名 100% 向后兼容。
- 运维契约与 `TL.Hauler` 对等：支持 `ArchReadinessMode.TwoPhaseStartupGate`、Apollo 配置热更新（旧连接 60s 延迟释放）与 W3C OpenTelemetry 链路传播。
- 灰度切流全程遵循 `RedisOnly -> DualDrain(写Redis) -> DualDrain(写AiHauler) -> 72h 排空 -> AiHaulerOnly`，任意时刻支持秒级无损回退至 Redis。

## Acceptance Criteria
| ID | Required outcome | Verification | Result | Evidence |
|---|---|---|---|---|
| AC1 | `TL.PipeQueue` 与 `TL.QueueMissive` 存量单测注入 `AiDbTransPipe` 零修改全绿 | 运行 `QueueManageTests`、`TrainQueueManageTests` 及全部 `PipeQueue` 测试通过 | UNVERIFIED | Pending |
| AC2 | 空队列轮询开销大幅下降且端到端唤醒进入毫秒级 | 50 Pod 空载测试轮询 QPS 下降 `>= 95%`，空闲突增消息感知 P50 `<= 2ms` | UNVERIFIED | Pending |
| AC3 | 两阶段启动门禁、Apollo 热更新与集群切主自动重试验证通过 | 自动化测试覆盖启动 3s 超时门禁、配置单飞热更与 Leader 强杀期间业务 0 报错 | UNVERIFIED | Pending |
| AC4 | `DualDrainTransPipe` 切流与回滚演练零丢数并完成首批 1~2 个 `appId` 生产灰度 | 含延迟/死信/在途事务演练总计数 100% 一致；首批灰度 `appId` 连续 72h 稳定且旧 Redis 归零 | UNVERIFIED | Pending |

## Decisions
- Open: 确认首批试点灰度的非核心 `appId` 名单与 SRE 监控大盘接入责任人。
- Approval: pending
- Review: independent

## Plan
- [ ] 开发并打包 `TL.AiHauler` (.NET 10 SDK：`AiDbTransPipe`、路由缓存、启动门禁、Apollo 热更新、`DualDrainTransPipe`)。
- [ ] 提交 `TL.PipeQueue` 增量兼容 PR（`IBatchTransPipe` 批发送 + 长轮询）与 `TL.QueueMissive` 零反射委托 PR。
- [ ] 在预发环境执行 3 节点集群 + .NET 10 联调及双排切流/秒级回滚演练。
- [ ] 按 `appId` 分批灰度上线，观察 72h 排空旧 Redis 后切至纯 `AiHaulerOnly`。

## Evidence & Closure
- Candidate: pending
- Review: pending
- Contracts: pending
