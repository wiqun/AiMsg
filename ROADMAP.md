# 分阶段装配与交付路线图（ROADMAP）

本路线图定义 `AiHauler`（方案 B）从规约冻结、内核装配、MultiRaft 集群化到 .NET 业务灰度切流的完整递进顺序与硬性 Go/No-Go 验收门禁。严格按 DAG 自底向上推进，前置门禁未全绿不得进入下一阶段（存量 `tl.hauler` Redis Lua 缺陷不再做额外热修，随 `AiHauler` 替代直接根除）。

## 1. 阶段装配拓扑（DAG）

```mermaid
flowchart TD
    P0["Phase 0 (规约冻结)<br>评审冻结 PROJECT / ADR-001~004<br>+ 协议与 4-CF 规约"] --> P1["Phase 1 (第 1~2 周)<br>Rust 单机 4-CF 内核闭环<br>common -> codec -> storage -> engine"]
    P0 --> P3A["Phase 3a (第 1~2 周, 并行)<br>.NET 10 TL.AiHauler SDK<br>+ DualDrainBridge + 零反射委托"]
    P1 --> P2["Phase 2 (第 3~5 周)<br>MultiRaft 集群闭环<br>cluster (ReadyDriver + NodeSharedWal) -> server (gRPC)"]
    P2 --> P3B["Phase 3b (第 5~6 周)<br>端到端联调 + 三级黑盒验收<br>(functional / resilience / benchmark)"]
    P3A --> P3B
    P3B --> P4["Phase 4 (第 6~7 周)<br>按 appId 灰度双排切流<br>+ 存量 Redis 下线收口"]

    classDef p0 fill:#fff1f2,stroke:#be123c,color:#881337
    classDef p1 fill:#d0ebff,stroke:#1c7ed6,color:#0b3d70
    classDef p2 fill:#ffe8cc,stroke:#f76707,color:#7c2d00
    classDef p3 fill:#e5dbff,stroke:#7950f2,color:#3b1f82
    classDef p4 fill:#d3f9d8,stroke:#2b8a3e,color:#1b4332

    class P0 p0
    class P1 p1
    class P2 p2
    class P3A,P3B p3
    class P4 p4
```

## 2. 分阶段工作包与硬性 Go/No-Go 门禁

### Phase 0：架构评审与规约冻结（[G001](./docs/goals/active/G001-core-4cf-engine.md)）

- **交付物**：
  1. 评审并冻结 [PROJECT.md](./PROJECT.md)、[ADR-001~004](./docs/decisions/) 及三份 [Live Specs](./docs/specs/)；
  2. 明确不对存量 `tl.hauler` Redis Lua 脚本做热修，直接推进 `AiHauler` 新引擎替代。
- **Go/No-Go 门禁**：
  - 架构评审签署 `ADR-001 ~ ADR-004` 为 `Accepted`，`PROJECT.md` 确认定稿，`aihauler.proto` 字段冻结。

### Phase 1：单机 4-CF 内核与反墓碑验证（预计 2 周 · [G001](./docs/goals/active/G001-core-4cf-engine.md)）

- **装配顺序**：`common` → `codec` → `storage`（4-CF `DataDB` + `EpochRangeGC`）→ `engine`（纯同步 8 原语 + 批量入队 + 租约 CAS）。
- **Go/No-Go 门禁**：
  - `cargo test --lib` 与 `cargo clippy --all-targets -- -D warnings` 100% 通过，全仓 `#![forbid(unsafe_code)]`，单文件 `<= 800` 行；
  - **50,000 轮连续【入队→拉取(+120s租约)→删除】墓碑压测**：首尾 50 条拉取延迟漂移 **`<= 1.3×`**（彻底消除原型 3-CF 测得的 `4.4×` L0 120s 重叠漂移），`cf_ready_idx` L0→L1 全部触发 `TrivialMove`；
  - **断电崩溃恢复测试**：`sync=true` 写入 10,000 消息 + 2,000 事务后 `SIGKILL` 重启，`missing = 0`，去重与 `dc` 令牌 100% 完整；
  - 单机 `sync=true` 组提交吞吐 `>= 100,000 msg/s`（8 线程）。

### Phase 2：MultiRaft 集群共识与 gRPC 服务端（预计 2~3 周 · [G002](./docs/goals/active/G002-multiraft-cluster-and-grpc-server.md)）

- **装配顺序**：`protocol`（`aihauler.proto`）→ `cluster`（复用 `AiKv` 同步 `ReadyDriver` + `NodeSharedWal` + `DurableApplyBarrier` + `MetaRaft` + `QueueGroup` 快照/成员变更）→ `server`（gRPC HTTP/2 接入 + `LongPollWaiter` + 路由重定向 + Prometheus 指标）。
- **Go/No-Go 门禁**：
  - **3 节点集群功能黑盒**：100% 通过对齐 `TL.Hauler` 的全部功能测试（含并发竞争、死信、延迟、超时事务与 `Clear`）；
  - **混沌容错矩阵（Resilience）**：在持续写入与拉取压测下，分别执行 Leader `SIGKILL`、Follower 停机触发 `Snapshot` 安装、双节点滚动重启、以及 `disable_data_wal=true` 下小阈值强制日志裁剪 + 强杀，要求 **`missing_msgs = 0`、`missing_txs = 0`、切主恢复 `<= 2s`、`barrier_failures = 0`**；
  - **3 节点同机房基准（planned benchmark）**：`RF=3, sync_log=true` 下并发入队 `>= 30,000 msg/s`（单条）/ `>= 80,000 msg/s`（批量），单请求写 P50 `<= 2.5 ms`，P99 `<= 10 ms`，单节点常驻内存 `<= 1.2 GiB`。

### Phase 3：.NET 10 SDK、上层适配与端到端联调（预计 2 周，部分与 Phase 2 并行 · [G003](./docs/goals/active/G003-dotnet-sdk-and-canary-migration.md)）

- **交付物**：
  1. 新包 `TL.AiHauler`（.NET 10）：实现 `AiDbTransPipe : ITransPipe, IBatchTransPipe`，完整支持 `ArchReadinessMode.TwoPhaseStartupGate`、Apollo 配置热更新、OpenTelemetry W3C Trace 透传与 `NotLeader` 自动刷新路由重试；
  2. `TL.PipeQueue` 增量小版本升级：`SR.SendMsgs` 识别 `IBatchTransPipe` 自动合批；`BaseManage` 透传长轮询取代 100ms 固定轮询；
  3. `TL.QueueMissive` 增量小版本升级：以强类型闭包委托替换 `TransMissiveDefObject` 运行时反射；
  4. 灰度过渡组件 `DualDrainBridge`（双读排空旧 Redis + 消费新 AiHauler）。
- **Go/No-Go 门禁**：
  - 原仓 `TL.PipeQueue` 与 `TL.QueueMissive` 全部现有单元测试（含 `QueueManageTests`、`TrainQueueManageTests`）在注入 `AiDbTransPipe` 后 **100% 无需改业务测试代码直接全绿**；
  - 空队列场景下 50 个消费者 Pod 空轮询 QPS 下降 **`>= 95%`**，端到端消息感知 P50 延迟 **`<= 2 ms`**；
  - 模拟 `AiHauler` 单节点宕机与主从切换期间，业务服务零报错中断（自动重试收敛）。

### Phase 4：按 `appId` 灰度切流与旧 Redis 下线（预计 2 周 · [G003](./docs/goals/active/G003-dotnet-sdk-and-canary-migration.md)）

- **切流顺序**：非核心内部服务（1~2 个 `appId`）→ 中等流量业务域 → 核心交易/支付链路（`Order` / `Bankroll`）。
- **无损切流协议**（详见 [cluster-ha-and-migration.md](./docs/specs/cluster-ha-and-migration.md)）：
  1. 消费端先开启 `DualDrainBridge`（同时消费 Redis 与 AiHauler）；
  2. 发送端通过 Apollo 配置开关将该 `appId` 的 `ITransPipe` 写流量切至 `AiHauler`；
  3. 监控旧 Redis 中该 `appId` 的 `MQ`（含延迟与死信）与 `TQ` 存量归零并稳定观察 72 小时；
  4. 关闭该 `appId` 的 Redis 消费通道，回收 Redis 内存配额。
- **自动回滚触发器**：任一灰度 `appId` 出现 `FencedReject` 异常突增、端到端消费延迟 P99 > 500ms 持续 3 分钟、或 `AiHauler` 触发 `WriteStall`/`BackgroundError` 时，Apollo 秒级切回写流量至 Redis（消费端 `DualDrainBridge` 双向兼容，回滚零丢数）。

## 3. 综合更优判定标准（基线 vs 目标）

| 评估维度 | 现行基线（`TL.Hauler` Redis+Lua） | 目标达成标准（`AiHauler` 方案 B） | 验证手段 |
| :--- | :--- | :--- | :--- |
| **强持久性 (RPO)** | 异步主从 + AOF 1s（RPO ≤ 1s） | **RPO = 0**（多数派共识 + 顺序 WAL） | 3 节点 Chaos `SIGKILL` 零丢数验证 |
| **正确性与缺陷清零** | 存在死信批污染等 6 项源码缺陷 | **0 P0/P1 缺陷**，租约 Fencing 100% 拦截 | 单元 + 黑盒回归矩阵 |
| **堆积容量与硬件成本** | 受限于昂贵 RAM（易 OOM 雪崩） | **NVMe TB 级抗堆积**，LZ4 压缩，TCO 降 60%+ | 百万级堆积压测 + 内存水位监控 |
| **同步持久化吞吐** | Redis `fsync=always` ~1–3k/s；异步 8.3k/s | 单机 130k+/s [已实测]；3 节点集群 **≥30k~80k/s** [计划压测] | Rust/gRPC 跨机压测基准 |
| **空闲轮询与投递延迟** | 16 串行 RTT / 100ms，P50 ~50ms | **0 空轮询风暴**（长轮询），P50 **&lt; 2ms** | 50 Pod 空载监控 + 端到端链路追踪 |
| **业务接入改造成本** | 存量 `ITransPipe` | **0 行业务代码修改**，仅替换 DI 注册 | `TL.PipeQueue` / `TL.QueueMissive` 回归全绿 |
