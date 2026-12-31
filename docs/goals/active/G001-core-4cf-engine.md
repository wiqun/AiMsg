---
schema: 2
id: G001
status: active
owner: wiqun
created: 2026-12-31
closed:
---
# G001: Phase 0-1 规约冻结与 AiHauler 4-CF 单机内核

## Outcome & Scope
- Original request: 按方案 B 规划并落地 Phase 0（冻结 `PROJECT.md`、ADR 与协议规约）与 Phase 1（基于 `wiqun/AiDb` v2.0 交付 4-CF 物理隔离单机 `AiHauler` 内核 `common` / `codec` / `storage` / `engine`）。
- 明确排除：不对存量 `tl.hauler`（Redis + Lua）做热修（存量问题随方案 B 替代自然退场）；排除 MultiRaft 多节点复制（归属 G002）与 .NET 10 生产切流（归属 G003）。

## Constraints & Invariants
- 严守 `#![forbid(unsafe_code)]`、非测试代码零 `unwrap`/`expect`/`panic`、单文件 `<= 800` 行及无环组件 DAG。
- 4-CF（`cf_payload`、`cf_meta`、`cf_ready_idx`、`cf_lease_idx`）物理隔离，单次 `WriteBatch` 原子提交，租约与重试全程不重写 `cf_payload`。
- 遵守 [storage-engine.md](../../specs/storage-engine.md) 全部 `SafeCursor` 与 `EpochRangeGC` 数学不变量。

## Acceptance Criteria
| ID | Required outcome | Verification | Result | Evidence |
|---|---|---|---|---|
| AC1 | 治理文档、ADR-001~004 与 4-CF/proto 规约评审冻结 | `PROJECT.md` 去除草稿标记、ADR 状态更新为 `Accepted` 且 `wqskill check --check-docs` 通过 | UNVERIFIED | Pending |
| AC2 | `AiHauler` 4-CF 引擎完整通过 8 原语、批量入队、乐观 Fencing 与死信批隔离测试 | 运行 `cargo test --lib` 与 `cargo clippy --all-targets -- -D warnings` 100% 通过 | UNVERIFIED | Pending |
| AC3 | 50,000 轮连续入队-拉取(+120s)-删除压测无墓碑退化 | 首尾 50 条拉取耗时比 `<= 1.3x` 且 `cf_ready_idx` 触发 SST 整文件卸载 | UNVERIFIED | Pending |
| AC4 | 单机 `sync=true` 组提交吞吐与断电恢复达标 | 8 线程入队 `>= 100k msg/s` 且 10k 消息+2k 事务 `SIGKILL` 重启 0 丢失 | UNVERIFIED | Pending |

## Decisions
- Open: none
- Approval: user ("/goal-loop 请你完成任务G001 和 G002", 2026-12-31)
- Review: self (with fresh read-only subagent adversarial audit)

## Plan
- [ ] 完成 `PROJECT.md`、`ADR-001 ~ ADR-004` 与 `aihauler.proto` 评审冻结。
- [ ] 按 DAG 顺序装配 `common` -> `codec` -> `storage` (4-CF + `EpochRangeGC`) -> `engine`（确定性 `StorageBatch` 状态机）。
- [ ] 补齐 50k 墓碑稳定性基准、死信批隔离/Fencing 回归与 `SIGKILL` 断电恢复测试并同步验收证据。

## Evidence & Closure
- Candidate: pending
- Review: pending
- Contracts: pending
