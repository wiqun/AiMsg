# AiHauler Demo — 基于 wiqun/AiDb 的下一代分布式事务消息原型

本 Demo 验证基于 `wiqun/AiDb` (v2.0 纯同步嵌入式 LSM-Tree 存储引擎) 重构 `TL.Hauler` (`ITransPipe`) 底层存储与调度引擎的可行性，并 100% 适配 `TL.PipeQueue` 与 `TL.QueueMissive` 现有业务模式与接口。

## 目录结构

```text
demo/
├── proto/
│   └── aihauler.proto             # 生产级 gRPC/Protobuf 契约 (1:1 覆盖 ITransPipe + Batch/LongPoll)
├── aihauler-server/               # Rust 服务端 (直连 wiqun/AiDb v2.0 真实 LSM-Tree)
│   ├── Cargo.toml
│   └── src/
│       ├── codec.rs               # 3-CF 二进制编码 + 11B PrefixBloom SliceTransform
│       ├── engine.rs              # AiHaulerEngine (跨 CF WriteBatch, Group Commit, 4 层反墓碑 GC, 租约 CAS, 长轮询)
│       ├── server.rs              # 纯同步 HTTP/1.1 Keep-Alive 服务端 (零 tokio 运行时耦合)
│       ├── bench.rs               # 内核基准测试与故障回归 (SendPileUp / SendRecvDel / Trans / 50k 墓碑稳定性 / 崩溃恢复)
│       └── main.rs
└── AiHauler.DotNetDemo/           # .NET 10 客户端与业务适配验证
    ├── Contracts/HaulerContracts.cs   # 与 TL.Hauler.ITransPipe 100% 签名一致
    ├── Client/AiDbTransPipe.cs        # Drop-in ITransPipe + IBatchTransPipe 实现
    ├── PipeQueue/PipeQueueRuntime.cs  # 复刻 TL.PipeQueue 事务发/收/回查状态机
    ├── QueueMissive/MissiveDefs.cs    # 复刻 TL.QueueMissive 声明式注册 (零反射委托优化)
    └── Program.cs                     # 5 大端到端场景 + 10,000 条跨进程实测
```

## 快速运行

### 1. 运行 Rust 内核基准测试与正确性/崩溃恢复验证
```bash
cd aihauler-server
cargo run --release -- --bench
```

### 2. 运行端到端 Rust AiDb 服务端 + .NET 10 业务适配 Demo
终端 1 启动服务端 (使用加速超时参数便于演示回查与死信流转):
```bash
cd aihauler-server
cargo run --release -- --addr 127.0.0.1:18765 --data-dir /tmp/aihauler_demo --demo-fast-timeouts
```

终端 2 运行 .NET 10 全流程验证与跨进程压测:
```bash
cd AiHauler.DotNetDemo
dotnet run -c Release -- http://127.0.0.1:18765
```
