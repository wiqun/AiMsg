# 004: 客户端通信协议选型与 ITransPipe / TL.PipeQueue 零侵入适配

## Status

Accepted (2026-12-31)

## Context

`AiHauler` 服务端采用 Rust 编写，而业务消费/生产方全部是 **.NET 10** 微服务集群（通过 `TL.QueueMissive` → `TL.PipeQueue` → `TL.Hauler.ITransPipe` 调用）。客户端接入层需同时满足五项工程约束：

1. **零业务代码侵入**：现有业务代码继续使用 `TransMissiveDef.Create / CreateWithPro`、`NoTransMissiveDef.Create`、`IPipeQueueSender` 与 `IPipeTransDatabase`，仅通过替换 DI 注册接入。
2. **原生二进制传输与 HTTP/2 多路复用**：消息体 `MsgData` 为 `ReadOnlyMemory<byte>`（MessagePack/UTF-8 JSON），需避免 Base64 膨胀与 HTTP/1.1 队头阻塞。
3. **取消令牌驱动的长轮询**：彻底取代 `TL.Hauler` 的 16-RTT 空轮询与 `BaseManage.cs:156` 的 100ms 固定 Sleep。
4. **生产运维契约对等**：完整实现 `TL.Hauler/Source/Hau/HaulerBase.cs` 中的两阶段启动门禁（`ArchReadinessMode.TwoPhaseStartupGate`）、Apollo 配置热更新（`IOptionsMonitor` 单飞合并 + 不可变字段校验 + 旧连接 60s 延迟释放）及 OpenTelemetry W3C 链路透传（`hauler.producer` / `queue.consumer`）。
5. **平滑可回滚迁移**：支持按 `appId` 逐个从旧 Redis `TL.Hauler` 切至 `AiHauler`，迁移期旧队列存量（含延迟与死信）不丢不重。

## Decision

1. **生产通信协议采用 gRPC over HTTP/2（Protobuf v3）**：
   - 以 [demo/proto/aihauler.proto](../../demo/proto/aihauler.proto) 为基线演进正式契约 `tl.aihauler.v1.TransPipeService`（并补充集群路由查询 `GetRouteTopology` 与 `NotLeader` 错误元数据头）。
   - .NET 10 端直接使用微软原生 `Grpc.Net.Client`（与既有 `TL.Grpc` 生态完全同构，零额外运行时风险）；Rust 服务端使用独立 `protocol` / `server` 层承接 gRPC 请求，**核心 `engine` / `storage` / `cluster` 保持零 gRPC 依赖**。
2. **双契约兼容策略（`ITransPipe` 1:1 + `IBatchTransPipe` 非破坏扩展）**：
   - 新建独立 NuGet 包 `TL.AiHauler`，提供 `AiDbTransPipe : ITransPipe, IBatchTransPipe` 与 DI 扩展 `services.AddAiDbHauler(...)`。
   - `TL.PipeQueue` 做极小增量兼容升级：
     - `SR.SendMsgs` 检测 `if (_mns is IBatchTransPipe batch && pipeMsgs.Count > 1)` 自动走单 RPC 批量入队；
     - `BaseManage.DealWorkThread` 当 `_mns` 支持长轮询时透传 `waitTimeout = 5s` 与 `cancellationToken`，无消息直接由服务端阻塞唤醒而非本地 `100ms` 死睡。
   - `TL.QueueMissive` 内部将 `TransMissiveDefObject` 的 `MethodInfo.Invoke` 反射调用替换为泛型闭包委托，**所有公开 API 签名保持 100% 不变**。
3. **内置客户端路由缓存与 `NotLeader` 自动重试**：
   - 客户端维护 `RouteSnapshot` 本地缓存（`QueueShard -> Leader Endpoint`），写请求直连目标 `QueueGroup` Leader（1 跳直达）；若遇到切主返回 `NotLeader(hint_leader)`，客户端立即局部刷新路由并执行有界幂等重试（最多 3 次，指数退避 `10ms / 30ms / 100ms`）。
4. **内置 `DualDrainBridge` 灰度切流桥**：
   - 提供组合适配器 `DualDrainTransPipe : ITransPipe, IBatchTransPipe`，支持通过 Apollo 热配置按 `appId` 独立控制写路由（`Redis` / `AiHauler`）与读策略（`RedisOnly` / `DualDrain` / `AiHaulerOnly`），保证任何异常可秒级无损回滚。

## Consequences

### Positive

- **零业务改造成本**：所有业务仓无需改写任何 `Missive`、`PreProcess`、`TransProcess` 或 `ProProcess` 代码。
- **传输效率显著提升**：Protobuf 原生 `bytes` 消除 JSON/Base64 33% 膨胀，HTTP/2 单连接多路复用支撑每 Pod 数千并发在途请求，配合 `IBatchTransPipe` 使多下游公函事务从 `N` 次 RTT 降至 `1` 次 RTT。
- **运维体验 100% 延续**：复用现有 K8s Readiness 启动门禁、Apollo 热更新范式与 OTel 链路看板，降低 SRE 接入成本。

### Negative

- Rust 服务端需在最外层 `server` 接入 `tonic`（仅限网络边界，不影响内核零 `unsafe` 与低耦合）；若后续追求极致零依赖可按 `protocol` 边界平滑替换为原生二进制帧，但需维护 C# 自定义客户端。
- 灰度期间 `DualDrainBridge` 会同时持有旧 Redis 与新 `AiHauler` 连接，需待旧队列排空 72h 后关闭。

## Alternatives Considered

### 备选 A：自定义轻量二进制 TCP 帧协议（类似 `AiKv` 节点间 `RpcTransport`）

- **Pros**：Rust 端依赖最简（零 `tonic`/`prost`），编解码 CPU 略低于 Protobuf。
- **Cons**：必须在 .NET 10 手写并长期维护一套自定义异步 TCP 多路复用连接池、心跳保活、背压、流控、TLS、取消传播与跨版本向前兼容编解码器；违背「不重复发明 RPC 传输轮子」原则，且难以与现有 `TL.Grpc` 可观测性基础设施集成。
- **Why Rejected**：节点间 MultiRaft 内部通信继续采用轻量二进制帧，但面向异构 `.NET 10` 业务服务的外部接口选用 gRPC 综合工程 ROI 最高。

### 备选 B：HTTP/1.1 + JSON（如 `demo/` 原型实现）

- **Pros**：零外部 NuGet/Proto 工具链依赖，调试直观。
- **Cons**：`MsgData` 必须 Base64 编码带来 33% 带宽与 GC 分配浪费；HTTP/1.1 无法单连接多路复用，长轮询会独占 TCP 连接池槽位。
- **Why Rejected**：仅适用于零依赖本地 Demo 验证，生产环境升级为 gRPC HTTP/2。

### 备选 C：封装成 Redis RESP 扩展命令走 `StackExchange.Redis`

- **Pros**：复用现有 `StackExchange.Redis` 连接。
- **Cons**：RESP 不支持服务端原生流控取消长轮询与强类型批错码返回；且 `StackExchange.Redis` 命令不支持 `CancellationToken`（`HaulerBase.cs:440` 注释明确提到此痛点），容易引发超时泄漏。
- **Why Rejected**：受制于 RESP 协议表达力与客户端取消缺陷。

## Notes

- 完整 RPC 定义、错误码契约、启动门禁状态机与 .NET SDK 规范见 [docs/specs/protocol-and-dotnet-sdk.md](../specs/protocol-and-dotnet-sdk.md)。
