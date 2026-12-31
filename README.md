# AiMsg (`AiHauler`)

基于 [`wiqun/AiDb`](https://github.com/wiqun/AiDb) 嵌入式 LSM-Tree 存储引擎与 MultiRaft 共识构建的新一代高性能、强持久（RPO = 0）分布式事务消息管道。

## 仓库结构

- [`aihauler/`](./aihauler/) — Rust 生产内核与服务端（4-CF 物理隔离引擎、`Ready`-Loop MultiRaft、`NodeSharedWal`、`DurableApplyBarrier`、gRPC/HTTP2 服务端与 Prometheus `/metrics`）
- [`demo/`](./demo/) — 前期可运行原型（Rust `aihauler-server` + `.NET 10` `AiHauler.DotNetDemo`）
- [`report.html`](./report.html) — 第一性原理架构评估报告
- [`PROJECT.md`](./PROJECT.md) · [`ARCHITECTURE.md`](./ARCHITECTURE.md) · [`GLOSSARY.md`](./GLOSSARY.md) · [`ROADMAP.md`](./ROADMAP.md)
- [`docs/decisions/`](./docs/decisions/) — 架构决策记录（ADR-001 ~ ADR-004）
- [`docs/specs/`](./docs/specs/) — 存储引擎、协议与集群高可用规约
- [`docs/goals/INDEX.md`](./docs/goals/INDEX.md) — 目标与验收追踪看板

## 快速构建与验证

```bash
cd aihauler
cargo clippy --all-targets -- -D warnings
cargo test --lib
cargo build --release
cargo test --release --test g001_engine -- --nocapture --test-threads=1
```

## License

MIT — 详见 [LICENSE](./LICENSE)。
