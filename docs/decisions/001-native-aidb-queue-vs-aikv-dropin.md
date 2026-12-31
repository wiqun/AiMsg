# 001: 选择基于 AiDb 的原生分布式事务消息服务（方案 B）

## Status

Accepted (2026-12-31)

## Context

当前微服务分布式事务消息体系由三层构成：`TL.QueueMissive`（声明式公函 DSL）→ `TL.PipeQueue`（半事务回查 + 本地业务 DB 事务表协议）→ `TL.Hauler`（基于 Redis + Lua 的 `ITransPipe` 管道实现）。

第一性原理源码审计暴露出以下不可忽视的结构性张力：

1. **强持久性不变量违背**：Redis 主从异步复制 + AOF `everysec` 在主节点宕机切主时存在 `<= 1s` 的数据丢失窗口（RPO > 0），可能丢失已确认的半事务回查存根（`TransQueue`）或已提交业务事务发出的下游消息（`MsgQueue`）；若开启 `appendfsync always`，Redis 单线程吞吐崩塌至 ~1–3k ops/s。
2. **内存受限与三层人工模拟索引税**：为规避 Redis 大 ZSET 单线程卡顿，`TL.Hauler` 在 Lua 中手写了 `AllTmSeg` → `TmSeg` → `100,000 IdSeg Hash` 三层模拟索引并锁死 `PartCount = 8`，单条 `SendMessage` 需执行 6~8 条内部命令，`ReceiveMessages(32)` 阻塞单线程执行近 300 条内部命令；全量堆积常驻昂贵 RAM，下游长时故障极易引发 OOM 雪崩。
3. **现行 Lua 实现存在严重数据一致性与网络放大缺陷**：`MsgQueue.Script.cs:444` 存在死信循环污染同批正常消息 Bug，`MsgQueue.cs:108` + `SR.cs:100-118` 在空队列下产生 16 次串行网络 RTT 轮询。
4. **`wiqun/AiDb` 的真实边界**：`AiDb` v2.0.0-rc.1 是**纯同步、零异步运行时耦合的嵌入式单机 LSM-Tree 存储引擎**，明确不内置网络、RESP 与 Raft。同生态的 `wiqun/AiKv` 则在 `AiDb` 上层叠加了 `Ready`-Loop MultiRaft、RESP2/3 与 Lua 5.1。

## Decision

采用**方案 B（`AiHauler` 原生分布式事务消息服务）**：

1. 基于 `wiqun/AiDb` v2.0 原生多列族与有序键空间构建专用事务消息内核，彻底废除 Redis 三层 Lua 模拟索引；
2. 复用 `wiqun/AiKv` 已验证的同步 `Ready`-Loop MultiRaft + `NodeSharedWal` + `DurableApplyBarrier` 共识底座提供 `RPO = 0` 强一致高可用；
3. 对外通过 gRPC 协议暴露给 .NET 10 SDK（`TL.AiHauler`），1:1 实现 `TL.Hauler.ITransPipe` 并扩展非破坏性的 `IBatchTransPipe` 与长轮询唤醒；
4. **严格守护业务事务边界**：不触动 `TL.PipeQueue` 中 `IPipeTransDatabase` 与 MySQL/Mongo 业务表的本地 ACID 事务绑定，替换边界精准收敛在 `ITransPipe` 契约层。

## Consequences

### Positive

- **强持久与高吞吐兼得**：经原型实测，单机 `AiDb` 开启 `sync_wal=true` 组提交即可达到 `130,591 msg/s`（P50 47.8 µs），.NET 10 跨进程单发 `29,651 msg/s`（3.6× Redis 基线）、批发 `121,581 msg/s`（14.6× Redis 基线），3 节点 MultiRaft 下预计稳态可达 `30k~80k msg/s`（RPO = 0）。
- **彻底消除 16-RTT 空轮询与 50ms 平均感知延迟**：服务端长轮询唤醒使空闲网络请求下降 `> 95%`，消息端到端感知延迟降至 `< 2 ms`。
- **NVMe TB 级抗堆积与成本大幅下降**：冷数据经 LZ4 压缩沉降磁盘，硬件存储 TCO 较全内存 Redis 主从降低 60%~85%。
- **业务零侵入与动态扩缩容**：`TL.QueueMissive` 与业务代码无需任何修改，服务端内部透明扩展分片数，解除 `PartCount = 8` 死锁。

### Negative

- 需投入约 5~7 周（含内核、集群与灰度切流）构建并维护一套独立的 Rust 专用队列集群服务（核心代码量预计 3k~5k 行，远低于 `AiKv` 19k 行）及配套 `.NET 10` SDK。
- 生产 3 节点强一致写入存在 1 次同机房 Raft RTT 物理下界（单请求 P50 约 `1.2~2.5 ms`，高于 Redis 异步写 `~0.3 ms`，但在批处理与高并发下总吞吐反超）。

## Alternatives Considered

### 备选 A：直接将 `TL.Hauler` 底层切换至 `wiqun/AiKv`（RESP + Lua 平替）

- **Pros**：.NET 端零代码修改（仅改 Apollo 连接串）；1 周内即可获得 MultiRaft 强持久（RPO = 0）与磁盘抗堆积能力。
- **Cons**：承受**三层存储抽象税**（Lua 三层 ZSET/HASH 模拟 → `AiKv` `MetaCF`/`SubkeyCF` 编码 → `AiDb` LSM-Tree），写放大高；仍受限于 `AiKv` 单线程 `LuaSandbox` 串行执行与 `PartCount = 8` 固定分片；无法消除 16-RTT 空轮询与逐条发送 RTT；且不修复 `TL.Hauler` 原有 Lua 缺陷。
- **Why Rejected**：仅作为极端低预算/低 QPS 下的 Phase-0 应急选项。翻转阈值：`QPS < 5,000` 且消费者 Pod `< 15` 且无低延迟诉求时可选备选 A；超出此阈值方案 B 严格 Pareto 支配。

### 备选 C：通过 C-ABI FFI 将 `AiDb` 直接嵌入每个 .NET 微服务进程

- **Pros**：本地写入延迟达微秒级，无跨机 Broker 运维成本。
- **Cons**：破坏微服务 K8s 无状态 Pod 架构（每个服务被迫改造为 StatefulSet + PVC）；单节点盘故障导致未发出消息挂起直至卷恢复；跨服务消费仍需引入独立的 P2P/Broker 传输与服务发现层，极大侵入业务拓扑。
- **Why Rejected**：违背无状态微服务部署约束与高可用硬门槛。

### 备选 D：引入外部通用消息队列（RocketMQ / Pulsar）替代 `TL.Hauler`

- **Pros**：社区成熟度高，RocketMQ 原生支持半事务消息。
- **Cons**：`TL.Hauler` 历史上曾调研过 Pulsar（见 `DeadTests.cs:19` 注释），因任意秒级/小时级延迟重试、按 `MsgKey` 全局幂等去重、精确 `dc` 乐观锁单条删除与死信无限循环重试等语义与传统 Partition Offset 队列模型不匹配而被放弃；引入 JVM/BookKeeper 运维栈亦与全面转向 Rust + `AiDb` 自研基础架构方向背道而驰。
- **Why Rejected**：与 `ITransPipe` 语义不匹配且增加异构运维复杂度。

## Notes

- 支撑数据与源码审计证据详见 [report.html](../../report.html) 及可运行原型 [demo/README.md](../../demo/README.md)。
- 关联决策：[ADR-002](./002-four-cf-ready-lease-separation.md)、[ADR-003](./003-ready-loop-multiraft-and-wal-free-apply.md)、[ADR-004](./004-rpc-transport-and-itranspipe-adaptation.md)。
