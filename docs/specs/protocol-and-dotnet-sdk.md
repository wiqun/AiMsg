# AiHauler gRPC Protocol & .NET 10 SDK Integration

## Overview

本规约定义 `AiHauler` 服务端对外暴露的 gRPC/HTTP2 协议契约、服务端长轮询唤醒机制，以及面向微服务体系的 `.NET 10` SDK（`TL.AiHauler`）零侵入适配规范，确保现有 `TL.PipeQueue`、`TL.QueueMissive`、两阶段启动门禁与 Apollo 热更新机制 100% 平滑承接。决策依据见 [ADR-004](../decisions/004-rpc-transport-and-itranspipe-adaptation.md)。

## Goals / Non-Goals

### Goals

- 提供 1:1 覆盖 `TL.Hauler.ITransPipe` 全部 8 个业务原语 + `Clear` 的强类型 gRPC 契约，并扩展原生批量发送与长轮询能力。
- 实现服务端事件驱动 `LongPollWaiter`，将空队列轮询从 `16 RTT / 100ms` 降至 `1 RPC / 5s`，消息感知延迟降至 `< 2 ms`。
- .NET 10 SDK 完整对标 `TL.Hauler/Source/Hau/HaulerBase.cs` 的运维契约（两阶段启动门禁、Apollo 配置热更新单飞收敛、旧连接 60s 延迟释放、OpenTelemetry W3C Trace 传播）。
- 提供 `DualDrainTransPipe` 支持生产环境按 `appId` 零丢数灰度切流与秒级回滚。

### Non-Goals

- 不暴露面向浏览器的 REST/WebSocket 接口（内部服务间纯 gRPC）。
- 不修改 `TL.QueueMissive` 任何业务可见签名（`TransMissiveDef.Create / CreateWithPro`、`NoTransMissiveDef.Create`、`ReceiveHelper`、`PreResult<T>` 全部保持二进制与源码兼容）。

## Architecture

### 客户端到服务端请求路径

```mermaid
sequenceDiagram
    participant Biz as 业务代码 (TL.QueueMissive)
    participant PQ as TL.PipeQueue (SR / BaseManage)
    participant SDK as AiDbTransPipe (.NET 10)
    participant Srv as AiHauler Server (gRPC)
    participant Clu as QueueGroup Leader (MultiRaft)

    Biz->>PQ: LocalTransactionSendTranMsgs(db, msgs, onLocalTx)
    PQ->>SDK: CreateTransaction(appId, dbId, stub)
    SDK->>Srv: gRPC CreateTransaction (直连缓存 Leader)
    Srv->>Clu: Propose StorageBatch (NodeSharedWal 多数派)
    Clu-->>SDK: Ok(partIndex)
    PQ->>PQ: 业务 DB 本地 ACID 提交 (业务表 + SendLog)
    PQ->>SDK: IBatchTransPipe.SendMessagesBatch(msgs)
    SDK->>Srv: gRPC SendMessagesBatch (1 RTT 批量入队)
    Srv->>Clu: 按分片并行 Propose + 唤醒 LongPollWaiter
    Clu-->>SDK: Ok(created[])
    PQ->>SDK: DeleteTransaction(stub)
```

### 服务端 `LongPollWaiter` 唤醒机制

- 每个服务端节点在内存中按 `(app_hash, QueueKind, MsgStatus)` 维护轻量通知通道（单调递增 `notify_seq: u64` + 异步 `tokio::sync::Notify`）。
- 当客户端调用 `ReceiveMessages(wait_timeout_ms = 5000)`：
  1. 先记录 `seq_before`，立即尝试从本节点托管的 Leader 分片拉取到期消息；
  2. 若命中直接返回；若为空且 `wait_timeout_ms > 0`，计算 `sleep_dur = min(remaining_deadline, earliest_future_ready_at - now)`，挂起等待 `Notify`、定时到期或客户端 HTTP/2 `RST_STREAM`（`.NET CancellationToken` 取消）；
  3. 任意 `SendMessage` / `SendMessagesBatch` / 延迟到期 / Leader 切入完成应用后立即 `notify_waiters()`，毫秒级唤醒拉取。
- **连接保护**：单客户端单 `appId` 限制并发长轮询数，且服务端优雅停机（`Draining`）时立即唤醒所有在途 `LongPollWaiter` 返回空批或 `Unavailable`，保障无损发布。

## API / Contracts

### 1. gRPC 服务契约（演进自 `demo/proto/aihauler.proto`）

在原型 [aihauler.proto](../../demo/proto/aihauler.proto) 10 个 RPC 基础上，生产集群版补充 1 个控制面路由接口：

| RPC 方法 | 对应 .NET 契约 | 幂等性 / 路由策略 |
| :--- | :--- | :--- |
| `SendMessage` | `ITransPipe.SendMessage` | 按 `(to_app_id, part)` 直连 Leader；`MsgKey` 幂等，已存在返回 `created=false` |
| `SendMessagesBatch` | `IBatchTransPipe.SendMessagesBatch` | 客户端按 `RouteSnapshot` 自动按目标 Leader 分组并发发送 |
| `ReceiveMessages` | `ITransPipe.ReceiveMessages` / `ReceiveDeadMessages` | 支持 `wait_timeout_ms` 长轮询；服务端透明聚合该节点全部活跃分片 |
| `DeleteMessages` | `ITransPipe.DeleteMessages` | 按目标 Leader 分组批量 CAS 删除，逐条返回 `1 / 0 / -1` |
| `ReconsumeMessage` | `ITransPipe.ReconsumeMessage` | 直连 Leader 做 `dc` CAS 退避调度，返回 `1 / 0 / -1` |
| `CreateTransaction` | `ITransPipe.CreateTransaction` | 直连 Leader 写入 `TQ` 存根，同 `tx_id` 重复创建返回 `ALREADY_EXISTS` |
| `ReceiveTimeoutTransactions` | `ITransPipe.ReceiveTimeoutTransactions` | 支持长轮询拉取超时存根 |
| `DeleteTransactions` | `ITransPipe.DeleteTransactions` | 按目标 Leader 分组批量删除存根 |
| `Clear` | `ITransPipe.Clear` | 仅在 `allow_clear = true`（测试环境）开启，生产禁用返回 `PERMISSION_DENIED` |
| `GetStats` | 运维观测 / 探活 | 返回引擎计数 + `AiDb` `StorageMetrics` + MultiRaft 屏障指标 |
| `GetRouteTopology` *(集群新增)* | SDK 路由快照同步 | 返回 `route_epoch`、节点地址列表及 `vslot -> leader_node_id` 映射 |

### 2. 标准 gRPC 错误码与客户端重试契约

| gRPC Status | 自定义 Trailer 元数据 | 含义 | .NET SDK 行为 |
| :--- | :--- | :--- | :--- |
| `OK` | 无 | 成功（业务级 `-1` 租约冲突在响应体 `results` 中体现） | 若 `results` 含 `-1`，抛 `InvalidOperationException`（对齐 `TL.Hauler`） |
| `FAILED_PRECONDITION` | `x-aihauler-err=not-leader`, `x-aihauler-leader=<addr>`, `x-aihauler-epoch=<u64>` | 命中非 Leader 或路由过期 | 立即更新路由缓存并重试（最多 3 次，退避 `10/30/100ms`） |
| `RESOURCE_EXHAUSTED` | `x-aihauler-err=write-stall` | 触发 `AiDb` 四维 `WriteStall` 限流 | 指数退避重试，同时上报 Prometheus 背压告警指标 |
| `ALREADY_EXISTS` | 无 | `CreateTransaction` 重复 `tx_id` | 不重试，立即抛 `InvalidOperationException`（对齐 `SendTransTests`） |
| `UNAVAILABLE` | 无 | 节点重启/切主中 | 刷新路由切换健康节点重试；启动期记入未就绪状态 |
| `DEADLINE_EXCEEDED` | 无 | 超时（含长轮询正常超时返回空） | 写操作幂等可由上层事务回查兜底 |

### 3. .NET 10 SDK 运维与上层框架适配契约

- **依赖注入入口（`TL.AiHauler`）**：
  - `services.AddAiDbHauler(options)` 注册单例 `ITransPipe` + `IBatchTransPipe` + `ICancellableArch`（两阶段就绪检查）并挂载 OpenTelemetry `hauler.producer` `ActivitySource`。
- **两阶段启动门禁（对齐 `HaulerBase.cs:88`）**：
  - 实现 `ICancellableArch`，`ReadinessMode => ArchReadinessMode.TwoPhaseStartupGate`；
  - 启动期并发向种子集群发起 `GetRouteTopology` 探活（单端点 3s 硬超时），至少连通集群并拉取有效 `RouteSnapshot` 后置 `Started = true`；运行期就绪探针零阻塞返回 `Ok`，连接断连仅记日志与指标。
- **Apollo 配置热更新（对齐 `HaulerBase.cs:126-267`）**：
  - 监听 `IOptionsMonitor<PublicAiHaulerConfig>`，单飞后台队列合并变更；校验 `KeyNamespace` 不可变，复用地址未变的 `GrpcChannel`，原子切换快照并对旧通道延迟 `60s` 优雅释放。
- **`TL.PipeQueue` 增量适配（2 处极小改动）**：
  1. `SR.cs:189` `SendMsgs`：检测 `_mns is IBatchTransPipe batch && pipeMsgs.Count > 1` 时单 RPC 批量提交；
  2. `BaseManage.cs:153` `DealWorkThread`：当 `_mns is IBatchTransPipe` 时改调长轮询接口（`waitTimeout = 5s`），无消息直接进入下一轮，消除 `100ms` 定时空转。
- **`TL.QueueMissive` 零反射优化（1 处内部重构）**：
  - 将 `TransMissiveDefObject.cs` 中的 5 处 `MethodInfo.Invoke` 与 `PropertyInfo.GetValue` 改为构造期生成的泛型强类型委托（如 `demo/AiHauler.DotNetDemo/QueueMissive/MissiveDefs.cs` 所示），外部签名 100% 不变。

## Data Models

### Apollo 配置模型（`PublicAiHaulerConfig`）

```json
{
  "KeyNamespace": "prod",
  "SeedEndpoints": ["http://aihauler-0:18765", "http://aihauler-1:18765", "http://aihauler-2:18765"],
  "EnableLongPoll": true,
  "LongPollTimeoutMs": 5000,
  "EnableNativeBatchSend": true,
  "RpcTimeoutMs": 5000,
  "MigrationRoutes": {
    "OrderService": { "WriteTarget": "AiHauler", "ReadMode": "DualDrain" },
    "Default":      { "WriteTarget": "Redis",    "ReadMode": "RedisOnly" }
  }
}
```

## Testing / Limits

### 协议与客户端限制

- 单 `GrpcChannel` 启用 `SocketsHttpHandler.EnableMultipleHttp2Connections = true`，单连接上限默认 100 并发流，高并发自动弹性扩容 HTTP/2 连接。
- W3C `traceparent` 以原始 ASCII 字节传入 `trace_context`（典型 55B），还原为 `ActivityContext` 与 `TL.PipeQueue` `QueueHelper.ActivitySource` 无缝衔接。
- **验收测试**：原仓 `TL.PipeQueue` + `TL.QueueMissive` 全部单元测试（含 `QueueManageTests`、`TrainQueueManageTests`）、配置热更新单飞与不可变拒绝测试、两阶段启动门禁超时中断测试、以及切主重试幂等测试 100% 通过。
