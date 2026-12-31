# 002: 四列族物理隔离（Ready 与 Lease 分离）与纪元反墓碑清理

## Status

Accepted (2026-12-31)

## Context

在 LSM-Tree 存储引擎上直接实现可见性队列（Visibility Queue）必须正面解决两个核心物理难题：

1. **载荷写放大**：消息在生命周期中会经历入队、多次拉取租约延期（`ReceiveMessages`）、否定应答退避（`ReconsumeMessage`）、转入死信（`Dead`）与最终删除。若消息体与状态混存，每次状态变更都会重写数百字节至数十 KB 的业务载荷。
2. **队列墓碑堆积反模式（Tombstone Accumulation）与 L0 区间重叠**：在我们在真实 `wiqun/AiDb` v2.0 上运行的 **50,000 次连续【入队 → 拉取(+120s 租约) → 删除】压测**中，直接暴露了两个定量事实：
   - **实验 v1（3-CF + 每 256 次删向 MemTable 写 `delete_range_cf`）**：1,000 轮循环在未刷盘 MemTable 中累积 360 条范围墓碑，因 `AiDb/src/db/iterator.rs:265` 每次 `DBIterator::open` 均重建 `FragmentedRangeTombstones`，导致单次拉取 50 条耗时从 `1,292 µs` 退化至 `6,838 µs`（**5.3×**）；
   - **实验 v2（3-CF + 屏蔽 MemTable 范围删 + 每 250 轮刷盘）**：拉取耗时仍从 `1,213 µs` 漂移至 `5,382 µs`（**4.4×**）。根因在于 `ReceiveMessages` 将消息重藏至 `now + 120s` 写入同一个 `cf_time_idx`，导致每次刷盘的 L0 SST 键区间都横跨 `[now, now + 120s]`，连续多个 L0 文件永久重叠 120 秒，迫使每次扫描做多路归并，且阻塞 `delete_files_in_range_cf` 整文件卸载。

## Decision

在 `AiDb` 的 `DataDB` 实例中，将队列业务数据物理拆分为 **4 个职责严格正交的 `ColumnFamily`**（集群模式外加 `cf_raft_meta` 合计 5 CF），配合四层反墓碑防线：

1. **4 个业务列族分工**：
   - `cf_payload`（不可变载荷列族）：Key `[app_hash:8B][kind:1B][msg_key]`，Value `[trace_len:2B][trace][body]`。启用 `Lz4` 压缩与 `Bloom 0.01`。仅在 `Send`/`CreateTx` 写一次、`Delete` 删一次，拉取与重试全程只读。
   - `cf_meta`（定长状态与租约列族）：Key 同 `cf_payload`，Value 定长 **14 字节** `[status:1B][dc:4B][ready_at_ms:8B][part:1B]`（加 1B `index_cf_tag` 可扩至 15B 标记当前索引位于 `cf_ready_idx` 还是 `cf_lease_idx`）。无压缩、`Bloom 0.01`、`tombstone_compaction_ratio = 0.15`，承载 `O(1)` 去重检查与 `dc` 乐观 Fencing。
   - `cf_ready_idx`（就绪时间索引列族）：Key `[app_hash:8B][kind:1B][status:1B][part:1B][ready_at_ms:8B BE][msg_key]`，Value 空。仅存入队即立即可消费条目（`delay == 0` 的 `Normal` 消息）。配置 **11 字节固定前缀 `TimeIdxPrefixExtractor`** 激活 `AiDb` `PrefixBloom` SST 裁剪。因为键时间戳严格单调递增、无 `+120s` 远期键污染，L0 刷盘文件彼此零重叠，压实至 L1 全程触发 `TrivialMove`（零重写）。
   - `cf_lease_idx`（租约与延迟索引列族）：Key 格式与 `cf_ready_idx` 相同，同样配置 11B `PrefixExtractor`。专门存放：① 被拉取后的 `+120s` 在途租约；② `delay > 0` 的延迟消息；③ `Reconsume` 退避重试与死信定时重试；④ `TransQueue` 120s 超时存根。由于 99.9% 的正常消息与事务会在毫秒~秒级内被 `Delete` 抵消在同一个活跃 MemTable 中，极少落盘形成 SST。
2. **拉取扫描融合策略**：
   - `ReceiveMessages(Normal)` 优先扫描 `cf_lease_idx` 中已到期的租约/重试条目（受 `SafeCursor` 与内存 `min_ready_hint_ms` 守护，无到期时 50ns 内存短路跳过，零迭代器开销），余量再扫描 `cf_ready_idx`；
   - `ReceiveDeadMessages` 与 `ReceiveTimeoutTransactions` 仅扫描 `cf_lease_idx`。
3. **四层反墓碑防线**：
   - **L1 内存安全游标（`SafeCursor`）**：每个 `(QueueShard, cf, status)` 在分片锁内维护严格单调下界 `safe_cursor_ms`，数学不变量保证 `[0, safe_cursor_ms)` 内无存活键，迭代器直接 `seek(safe_cursor_ms)` 跳过全部历史墓碑；
   - **L2 内存就绪提示短路**：记录 `min_ready_hint_ms`，无到期键时直接短路不创建 `DBIterator`；
   - **L3 SST 门控的纪元范围清理（`EpochRangeGC`）**：**禁止**向未刷盘活跃 MemTable 高频写 `delete_range_cf`；仅当目标 CF 存在已落盘 L1+ SST 且 `[0, safe_cursor_ms)` 完整覆盖至少一个 SST 时间纪元时，调用 `DB::delete_files_in_range_cf` 零 I/O 直接卸载整文件 SST，必要时补一条粗粒度 `delete_range_cf`；
   - **L4 引擎级高墓碑率优先压实**：利用 `AiDb`（commit `a1561bb`）的 `tombstone_compaction_ratio = 0.15` 与 `periodic_compaction_secs = 300` 自动清理残留墓碑 SST。

## Consequences

### Positive

- 彻底消除原型 3-CF 实测暴露的 `4.4×` L0 120s 重叠退化，长期高频吞吐下 `cf_ready_idx` 拉取延迟保持 `O(1)` 平稳。
- 正常消费链路下 `cf_payload` 写放大降至理论下限 `1×`，`cf_lease_idx` 绝大部分写入在 MemTable 内被 ACK 删除抵消，极大降低 NVMe 写入寿命损耗。
- 单次 `WriteBatch` 仍可原子覆盖全部 4 个业务 CF（`AiDb` 单 DB 共享 1 条 WAL / 全局 `SequenceNumber`）。

### Negative

- `cf_meta` 需多存 1 字节 `idx_plane` 标志位（总长 15B），以便 `DeleteMessages` / `ReconsumeMessage` O(1) 精准定位待删索引在 `cf_ready_idx` 还是 `cf_lease_idx`。
- `ReceiveMessages(Normal)` 需协调两个索引面（先到期 `cf_lease_idx` 再 `cf_ready_idx`），状态机实现略多 ~80 行代码。

## Alternatives Considered

### 备选 A：3-CF 方案（Ready 与 Lease 共用同一个 `cf_time_idx`）

- **Pros**：代码最简（已在 `demo/aihauler-server` 中验证功能正确）。
- **Cons**：50k 循环实测证明 `+120s` 租约键与当前就绪键混写会造成 L0 SST 永久 120s 重叠（尾延迟膨胀 4.4×），且延迟 `delete_files_in_range_cf` 整文件卸载。
- **Why Rejected**：已被本仓 50k 实测数据证伪，不适合生产长周期高吞吐运行。

### 备选 B：将消息队列做成纯追加 Log + 内存位图（Kafka/BookKeeper 范式）

- **Pros**：顺序读写吞吐极高，无 LSM 墓碑问题。
- **Cons**：无法原生支持 `ITransPipe` 要求的任意 `MsgKey` 全局去重、任意秒/小时级延迟投递、单条乱序 ACK 删除、单条指数退避与死信状态迁移；强行在其上模拟任意单条删改会退化为自己再造一个 LSM-Tree。
- **Why Rejected**：与 `ITransPipe` 随机单条状态迁移语义正交，工程复杂度远高于 4-CF LSM。

### 备选 C：使用 `CompactionFilter` 在压实时惰性清理过期索引

- **Pros**：减少前台 `WriteBatch` 删除操作数。
- **Cons**：无法解决 `Receive` 后立即避免重复拉取的强实时可见性需求；前台不删索引则拉取游标必须扫描并逐条点查 `cf_meta` 判活，反而极大放大前台读成本。
- **Why Rejected**：`CompactionFilter` 适合无实时扫描压力的 TTL 垃圾回收，不适合队列头部实时扫描；可作为极端异常孤儿键的兜底巡检，不可替代前台原子删索引。

## Notes

- 详细二进制字节布局与不变量证明见 [docs/specs/storage-engine.md](../specs/storage-engine.md)。
- 实测依据：`demo/aihauler-server` 50k 墓碑稳定性实验数据（详见 [report.html](../../report.html) 第 7 节）。
