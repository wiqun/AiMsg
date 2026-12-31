# AiHauler Storage Engine & Queue State Machine

## Overview

本规约定义 `AiHauler` 位于 `wiqun/AiDb` v2.0 之上的存储底座（`codec` / `storage` / `engine`），涵盖 4+1 列族物理布局、二进制键编码、8 个队列原语的确定性状态机转换规则、四层反墓碑防线以及崩溃恢复与背压契约。决策依据见 [ADR-002](../decisions/002-four-cf-ready-lease-separation.md)。

## Goals / Non-Goals

### Goals

- 100% 等价并严格修复 `TL.Hauler` 的 `MsgQueue` 与 `TransQueue` 语义（幂等去重、可见性租约、`dc` 乐观锁 Fencing、指数退避、死信无限重试、半事务超时回查、W3C 链路透传）。
- 消除 Redis 三层 Lua 人工索引，利用 `AiDb` 原生有序 LSM + `PrefixBloom` + 跨 CF 原子 `WriteBatch` 实现单跳原子落盘。
- 通过 `cf_ready_idx` 与 `cf_lease_idx` 物理分离及 `EpochRangeGC` 保证长周期高吞吐下扫描延迟稳定为 `O(1)`（50k+ 循环无明显退化）。
- 所有状态变更生成确定性 `StorageBatch`，单机模式与 MultiRaft 集群模式 100% 复用唯一一套纯同步 `engine` 代码。

### Non-Goals

- 不内置网络监听、gRPC 编解码或 Raft 共识协议（分别归属 `protocol`/`server`/`cluster`）。
- 不提供跨不同 `QueueShard` 的分布式 ACID 事务（与 `ITransPipe` 现有语义一致）。
- 不提供按消息体内容检索或二级业务字段索引。

## Architecture

### 列族装配（单 `AiDb` 实例 `DataDB`）

| CF 名称 | 用途 | 压缩 | Bloom / Prefix | WriteBuffer | 墓碑/压实配置 |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `default` | 引擎保留默认 CF | None | 关闭 | 4 MiB | 默认 |
| `cf_payload` | 不可变消息体 + Trace | `Lz4`（底层可选 `Zstd`） | `BlockedBloom2` (0.01) | 32 MiB | `tombstone_compaction_ratio = 0.25` |
| `cf_meta` | 15B 定长状态与 `dc` | `None` | `BlockedBloom2` (0.01) | 16 MiB | `tombstone_compaction_ratio = 0.15` |
| `cf_ready_idx` | 立即可消费单调时间索引 | `None` | **11B `PrefixExtractor`** (0.01) | 16 MiB | `tombstone_compaction_ratio = 0.15`, `periodic_compaction_secs = 300` |
| `cf_lease_idx` | 在途租约/延迟/重试/事务索引 | `None` | **11B `PrefixExtractor`** (0.01) | 16 MiB | `tombstone_compaction_ratio = 0.15`, `periodic_compaction_secs = 300` |
| `cf_raft_meta` | 集群共识应用/持久位点 | `None` | 关闭 | 8 MiB | 仅集群模式活跃 |

> 节点内所有列族通过显式注入的 `DBSharedResources` 共享统一 `BlockCache`（High-Pri Pin 索引/布隆块 + Midpoint LRU 防扫描污染）、`TableCache` 与 `WriteBufferManager`。

### 并发与时钟不变量

- **单分片线性化**：每个 `QueueShard = (app_hash, QueueKind, part_index)` 拥有独立分片锁；同一分片内的「读 `cf_meta` / 扫索引 → 计算下一态 → 提交 `StorageBatch`」互斥串行；不同分片 100% 并行构造 `WriteBatch` 并汇聚至 `AiDb::WriteThread` 组提交（或 `ReadyDriver` 组提交）。
- **单调逻辑时间戳**：Leader 每次分配时间戳严格满足 `ts_ms = max(wall_clock_ms(), shard.last_assigned_ms)`，防止 NTP 回拨导致新消息落入已清理的 `[0, SafeCursor)` 区间。

## Data Models

### 二进制键编码（全大端序 Big-Endian，确保字典序 = 数值序）

1. **实体主键（`cf_payload` 与 `cf_meta` 共用）**：
   - `Key = [app_hash: 8B BE][kind: 1B][msg_key: UTF-8 bytes]`
   - `app_hash = fnv1a_64(app_id.as_bytes())`（跨语言确定性无种子哈希）
   - `kind`: `1 = MsgQueue (MQ)`，`2 = TransQueue (TQ)`
2. **载荷值（`cf_payload`）**：
   - `Value = [trace_len: 2B BE][trace_bytes: trace_len B][msg_data: remaining bytes]`
   - 写一次、删一次；`Receive`、`Reconsume`、转 `Dead` 全程不触碰 `cf_payload` 写路径。
3. **定长元数据值（`cf_meta`，固定 15 字节）**：
   - `Byte 0`：`status`（`1 = Normal`, `2 = Dead`, `3 = Trans`）
   - `Byte 1..5`：`delivery_count: u32 BE`（初始 `0`，首次拉取后为 `1`，乐观 Fencing 令牌）
   - `Byte 5..13`：`ready_at_ms: u64 BE`（毫秒时间戳，对应当前所在索引键的时间戳）
   - `Byte 13`：`part_index: u8`（所属分片编号）
   - `Byte 14`：`idx_plane: u8`（`1 = cf_ready_idx`, `2 = cf_lease_idx`；用于 O(1) 精准删旧索引）
4. **时间索引键（`cf_ready_idx` 与 `cf_lease_idx` 共用）**：
   - `Key = [app_hash: 8B BE][kind: 1B][status: 1B][part_index: 1B][ready_at_ms: 8B BE][msg_key: UTF-8 bytes]`
   - `Value = b""`（0 字节）
   - **11 字节固定前缀**：`prefix = Key[0..11]`；构造 `DBIterator` 时设置 `iterate_lower_bound = [prefix][safe_cursor_ms: 8B BE]` 且 `iterate_upper_bound = prefix_upper_bound(prefix)`（长度 `<= 11B`），精确命中 `AiDb::DBIterator::single_scan_prefix` 触发 SST 级 `PrefixBloom` 裁剪。

## API / Contracts

### 核心操作的状态转移与 `StorageBatch` 契约

| 操作 | 读路径（分片锁内） | 原子 `WriteBatch` 变更 | 返回值 / 错误语义 |
| :--- | :--- | :--- | :--- |
| `send_message(item)` | `key_exists_cf(cf_meta, ek)` | 若存在返回 `false`；否则写 `cf_payload` + `cf_meta(dc=0, plane=delay==0?Ready:Lease)` + 对应索引 CF | `Ok(true)` 入队成功；`Ok(false)` 幂等忽略 |
| `send_messages_batch(items)` | 按分片分组后 `multi_get_cf(cf_meta, eks)` + 批内去重 | 单分片合并 1 个 `WriteBatch` 写入所有新消息 | `Vec<bool>` 与入参严格一一对应 |
| `receive_messages(app, status, max, wait)` | `status==Normal` 先扫 `cf_lease_idx` 到期项再扫 `cf_ready_idx`；`Dead` 仅扫 `cf_lease_idx`；`multi_get_cf(cf_meta & cf_payload)` | 逐条计算局部 `next_status`（绝不篡改外层 `status`）：若 `Normal && dc+1 >= 1+MaxNormalRedeliveryCount` 转 `Dead`；删旧索引 → 写 `cf_lease_idx(now+120s)` → 更 `cf_meta`（不写 `cf_payload`） | 返回 `Vec<ReceivedItem>`（`status` 为拉取时所属队列状态，`dc = old_dc + 1`） |
| `delete_messages(items)` | 按分片分组 `multi_get_cf(cf_meta, eks)` | 校验 `meta.dc == item.dc`：匹配则删 `cf_payload` + `cf_meta` + 对应 `idx_plane` 索引返回 `1`；不存在返回 `0`；不匹配返回 `-1`（Fenced） | `Vec<i32>` (`1 / 0 / -1`)，单条异常不影响同批正常条目 |
| `reconsume_message(app, key, dc)` | `get_cf(cf_meta, ek)`（**不读 `cf_payload`**） | 校验 `meta.dc == dc`（不符返 `-1`）；算延迟 `Normal: 30s * 2^(dc-1)` / `Dead: 3600s`；删旧索引 → 写 `cf_lease_idx(next_ts)` → 更 `cf_meta` | `ReconsumeResult { code, next_status, next_ready_at_ms }` |
| `create_transaction(app, id, data)` | `key_exists_cf(cf_meta, ek)` | 已存在报错 `AlreadyExists`；否则写 `cf_payload` + `cf_meta(status=Trans, plane=Lease)` + `cf_lease_idx(now+120s)` | `Ok(part_index)` |
| `receive_timeout_transactions(app, max, wait)` | 扫 `cf_lease_idx(Trans)` 到期项 + `multi_get_cf` | 删旧索引 → 写 `cf_lease_idx(now+30s)` → 更 `cf_meta` | `Vec<ReceivedItem>` |
| `delete_transactions(items)` | 按分片 `multi_get_cf(cf_meta)` | 存在则删 `cf_payload` + `cf_meta` + `cf_lease_idx` 返 `1`，否则返 `0` | `Vec<i32>` |
| `grab_message(app, key)` | `get_cf(cf_meta)` + `get_cf(cf_payload)` | 无写入（直接返回 `cf_meta` 真实 `status` 与 `dc`，修复原版 Bug #3） | `Option<ReceivedItem>` |
| `clear(app)` | 仅限测试接口 | 跨 `cf_payload`/`cf_meta`/`cf_ready_idx`/`cf_lease_idx` 发 `delete_range_cf` 并重置分片 `SafeCursor` | `Ok(())` |

### `SafeCursor` 与 `EpochRangeGC` 数学不变量

- **不变量 I-GC-1**：任意时刻，分片内存游标满足 `safe_cursor_ms <= min{ ready_at_ms | key ∈ live_keys(shard, cf, status) }`。
  - 当新写入或重试产生 `ready_at_ms < safe_cursor_ms` 时，在分片锁内立即回拉 `safe_cursor_ms = ready_at_ms`；
  - 当一次拉取耗尽 `<= now_ms` 的全部条目（迭代遇到 `ts > now_ms` 或到达前缀尾部）时，安全推进 `safe_cursor_ms = max(safe_cursor_ms, now_ms + 1)`；
  - 当拉取因达到 `limit` 在时间戳 `t_last` 提前截断时，仅推进至 `safe_cursor_ms = max(safe_cursor_ms, t_last)`（不得 `+1`，防跳过同毫秒后续 `msg_key`）；
  - 重启或 `Leader` 切主后 `initialized = false, safe_cursor_ms = 0`，首次拉取强制从 0 扫描重构水位。
- **不变量 I-GC-2（禁止污染活跃 MemTable）**：仅当目标 CF 已存在落盘 L1+ SST 且 `[prefix || 0, prefix || safe_cursor_ms)` 完整覆盖已刷盘范围时，才由后台/低频任务执行 `DB::delete_files_in_range_cf` + 粗粒度 `delete_range_cf`，严禁每百次删除就向未刷盘 MemTable 追加 `RangeTombstone`。

## Testing / Limits

### 强制校验边界（Hard Limits）

| 参数 | 默认值 / 上限 | 越界处理 |
| :--- | :--- | :--- |
| `app_id` 长度 | `1..=128` 字节（非空 ASCII/UTF-8） | 返回 `InvalidArgument` |
| `msg_key` / `tx_id` 长度 | `1..=256` 字节 | 返回 `InvalidArgument` |
| `msg_data` 单条上限 | `4 MiB`（建议业务 `< 64 KiB`） | 返回 `InvalidArgument` |
| `trace_context` 上限 | `512` 字节 | 超长截断或拒收 |
| `max_count` 单次拉取上限 | `256`（对齐 `TransPipeParamConfig`） | 服务端自动钳位至 256 |
| `SendMessagesBatch` 单批上限 | `500` 条且总载荷 `<= 8 MiB` | 返回 `InvalidArgument` |
| 单个 `DeliveryCount` 上限 | `u32::MAX`（远超原 Redis 21-bit `2,097,151` 限制） | 饱和计数 `saturating_add` |
| `WriteStall` / `BackgroundError` | 写入遇 `BackgroundError` 立即只读拒绝 | 返回 `Unavailable` 触发 Raft 退位 |

### 必备白盒测试矩阵

1. **Bug #1/#2/#3 回归测试**：单分片同批混合达到死信阈值的毒丸与新入队健康消息，验证互不污染且 `grab_message` 准确返回死信状态与 `dc`。
2. **乐观 Fencing 测试**：模拟消费超时重新投递后，旧消费者（`dc=1`）执行 `DeleteMessages` 与 `ReconsumeMessage` 均返回 `-1`，新消费者（`dc=2`）成功。
3. **50,000 轮 4-CF 墓碑稳定性压测**：每 250 轮强制刷盘，验证首轮与第 1000 轮拉取 50 条延迟漂移 `<= 1.3×`，且 `cf_ready_idx` 触发整文件 SST 卸载。
4. **`FaultFs` / `SIGKILL` 崩溃恢复**：`sync=true` 写入后断电重开，验证消息、事务存根、延迟时间与幂等去重 100% 恢复。
