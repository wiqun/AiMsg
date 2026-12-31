//! AiHaulerEngine: First-principles distributed transactional message queue engine
//! built directly on top of `wiqun/AiDb` v2.0 (pure sync embedded LSM-Tree).
//!
//! Key architectural properties:
//! 1. 3 workload-isolated ColumnFamilies (`cf_payload`, `cf_meta`, `cf_time_idx`) sharing 1 WAL.
//! 2. Cross-CF atomic `WriteBatch` + `AiDb::WriteThread` Group Commit (durable `sync=true` at high throughput).
//! 3. Zero 3-tier Lua ZSET/HASH emulation: native LSM sorted `[prefix][ready_at_ms BE][msg_key]` + PrefixBloom.
//! 4. 4-layer anti-tombstone defense: monotonic cursor watermark, epoch `delete_range_cf`,
//!    `delete_files_in_range_cf` SST unloading, and high-tombstone-ratio compaction.
//! 5. Per-(app, kind, part) striped locking (zero global lock, zero deadlocks) + event-driven long-poll `Condvar`.
//! 6. Fixes all 5 concrete bugs identified in `TL.Hauler` Redis Lua scripts.

use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use aidb::{
    ColumnFamilyDescriptor, ColumnFamilyHandle, ColumnFamilyOptions, CompressionType, DB,
    DbOptions, ReadOptions, WriteBatch, WriteOptions,
};
use bytes::Bytes;
use parking_lot::{Condvar, Mutex, RwLock};

use crate::codec::{
    CF_META, CF_PAYLOAD, CF_TIME_IDX, MetaRecord, MsgStatus, QueueKind, TimeIdxPrefixExtractor,
    calc_part, decode_payload, decode_time_key, encode_entity_app_bounds, encode_entity_key,
    encode_payload, encode_time_bound, encode_time_key, encode_time_prefix_upper, fnv1a_64,
};

#[derive(Debug, Clone)]
pub struct EngineConfig {
    /// Number of logical shards per (appId, QueueKind). Unlike TL.Hauler's hardcoded 8
    /// Redis hash-tag shards, scanning all shards happens in-process with zero extra network RTTs.
    pub part_count: u8,
    /// Enable synchronous WAL `fdatasync` via AiDb Group Commit (RPO = 0).
    pub sync_wal: bool,
    /// Group commit coalesce window in microseconds (0 = adaptive immediate).
    pub group_commit_batch_us: u64,
    /// Message visibility timeout after Receive (TL.Hauler default: 120s).
    pub hidden_after_receive_ms: i64,
    /// Initial NACK backoff for Normal messages (TL.Hauler default: 30s; doubles each retry).
    pub hidden_first_reconsume_ms: i64,
    /// Fixed NACK backoff for Dead messages (TL.Hauler default: 3600s).
    pub hidden_reconsume_dead_ms: i64,
    /// Max redeliveries before Normal -> Dead transition (TL.Hauler default: 5).
    pub max_normal_redelivery_count: u32,
    /// Transaction checkback timeout after CreateTransaction (TL.Hauler default: 120s).
    pub tx_timeout_after_create_ms: i64,
    /// Transaction checkback re-hide timeout after ReceiveTimeoutTransactions (TL.Hauler default: 30s).
    pub tx_timeout_after_receive_ms: i64,
    /// Tombstone delete count per shard before issuing coarse SST-level `delete_range_cf` GC.
    /// Avoids accumulating excessive RangeTombstones inside an unflushed MemTable
    /// (which would inflate `DBIterator::open` -> `FragmentedRangeTombstones` cost).
    pub range_gc_threshold: u64,
}

impl Default for EngineConfig {
    fn default() -> Self {
        Self {
            part_count: 16,
            sync_wal: true,
            group_commit_batch_us: 200,
            hidden_after_receive_ms: 120_000,
            hidden_first_reconsume_ms: 30_000,
            hidden_reconsume_dead_ms: 3_600_000,
            max_normal_redelivery_count: 5,
            tx_timeout_after_create_ms: 120_000,
            tx_timeout_after_receive_ms: 30_000,
            range_gc_threshold: 8_192,
        }
    }
}

#[derive(Debug, Clone)]
pub struct SendItem {
    pub to_app_id: String,
    pub msg_key: String,
    pub msg_data: Vec<u8>,
    pub delay_ms: i64,
    pub trace_context: Vec<u8>,
}

#[derive(Debug, Clone)]
pub struct ReceivedItem {
    pub app_id: String,
    pub msg_key: String,
    pub msg_data: Vec<u8>,
    pub status: MsgStatus,
    pub delivery_count: u32,
    pub part_index: u8,
    pub trace_context: Vec<u8>,
}

#[derive(Debug, Clone)]
pub struct DeleteMsgItem {
    pub app_id: String,
    pub msg_key: String,
    pub delivery_count: u32,
}

#[derive(Debug, Clone)]
pub struct ReconsumeResult {
    /// 1 = rescheduled, 0 = not found, -1 = fenced by newer consumer
    pub code: i32,
    pub next_status: MsgStatus,
    pub next_ready_at_ms: i64,
}

#[derive(Debug, Clone, Default)]
pub struct EngineStatsSnapshot {
    pub total_enqueued: u64,
    pub total_dedup_skipped: u64,
    pub total_received: u64,
    pub total_deleted: u64,
    pub total_reconsumed: u64,
    pub total_dead_lettered: u64,
    pub total_fenced_rejects: u64,
    pub total_tx_created: u64,
    pub total_tx_timed_out: u64,
    pub total_tx_deleted: u64,
    pub total_range_gc_runs: u64,
    pub aidb_sst_bytes: u64,
    pub aidb_memtable_bytes: u64,
    pub aidb_l0_files: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
struct ShardId {
    app_hash: u64,
    kind: QueueKind,
    part: u8,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
struct NotifyKey {
    app_hash: u64,
    kind: QueueKind,
    status: MsgStatus,
}

#[derive(Debug)]
struct StatusCursor {
    /// Whether in-memory hint has been synced from LSM at least once since startup/clear.
    initialized: bool,
    /// Monotonic safe lower bound: NO live key exists in `[0, safe_cursor_ms)`.
    safe_cursor_ms: i64,
    /// Earliest known ready timestamp in this shard/status (upper bound on next wake).
    min_ready_hint_ms: Option<i64>,
    /// Number of point tombstones accumulated in `cf_time_idx` since last `delete_range_cf`.
    tombstone_ops: u64,
}

impl Default for StatusCursor {
    fn default() -> Self {
        Self {
            initialized: false,
            safe_cursor_ms: 0,
            min_ready_hint_ms: None,
            tombstone_ops: 0,
        }
    }
}

#[derive(Debug, Default)]
struct ShardInner {
    /// Indexed by status discriminant: 0=unused, 1=Normal, 2=Dead, 3=Trans.
    cursors: [StatusCursor; 4],
}

struct WaitChannel {
    mu: Mutex<u64>,
    cv: Condvar,
}

impl WaitChannel {
    fn new() -> Self {
        Self {
            mu: Mutex::new(0),
            cv: Condvar::new(),
        }
    }

    fn notify_ready(&self) {
        let mut seq = self.mu.lock();
        *seq = seq.wrapping_add(1);
        self.cv.notify_all();
    }

    fn wait_timeout(&self, last_seq: u64, dur: Duration) -> u64 {
        let mut seq = self.mu.lock();
        if *seq == last_seq {
            let _ = self.cv.wait_for(&mut seq, dur);
        }
        *seq
    }

    fn current_seq(&self) -> u64 {
        *self.mu.lock()
    }
}

#[derive(Default)]
struct Counters {
    enqueued: AtomicU64,
    dedup_skipped: AtomicU64,
    received: AtomicU64,
    deleted: AtomicU64,
    reconsumed: AtomicU64,
    dead_lettered: AtomicU64,
    fenced_rejects: AtomicU64,
    tx_created: AtomicU64,
    tx_timed_out: AtomicU64,
    tx_deleted: AtomicU64,
    range_gc_runs: AtomicU64,
}

pub struct AiHaulerEngine {
    db: Arc<DB>,
    cf_payload: ColumnFamilyHandle,
    cf_meta: ColumnFamilyHandle,
    cf_time_idx: ColumnFamilyHandle,
    config: EngineConfig,
    shards: RwLock<HashMap<ShardId, Arc<Mutex<ShardInner>>>>,
    waiters: RwLock<HashMap<NotifyKey, Arc<WaitChannel>>>,
    rr_cursor: AtomicUsize,
    clock_offset_ms: AtomicI64,
    counters: Counters,
}

impl AiHaulerEngine {
    pub fn open(path: impl AsRef<Path>, config: EngineConfig) -> aidb::Result<Self> {
        let mut db_opts = DbOptions::default();
        db_opts.create_if_missing = true;
        db_opts.use_wal = true;
        db_opts.max_wal_size = 64 * 1024 * 1024;
        db_opts.max_total_wal_size = 256 * 1024 * 1024;
        db_opts.wal_preallocate_size = 8 * 1024 * 1024;
        db_opts.group_commit_batch_us = config.group_commit_batch_us;
        db_opts.max_background_flushes = 2;
        db_opts.max_background_compactions = 4;

        // CF 1: Immutable Payload (write-once, delete-once, LZ4 compressed, Bloom filtered)
        let mut payload_opts = ColumnFamilyOptions::default();
        payload_opts.write_buffer_size = 32 * 1024 * 1024;
        payload_opts.compression = CompressionType::Lz4;
        payload_opts.bloom_false_positive_rate = 0.01;
        payload_opts.tombstone_compaction_ratio = 0.25;

        // CF 2: 14B Fixed Metadata (fast dedup & dc fencing point-lookup, high tombstone GC)
        let mut meta_opts = ColumnFamilyOptions::default();
        meta_opts.write_buffer_size = 16 * 1024 * 1024;
        meta_opts.compression = CompressionType::None;
        meta_opts.bloom_false_positive_rate = 0.01;
        meta_opts.tombstone_compaction_ratio = 0.15;

        // CF 3: Time-Ordered Ready Index (11B PrefixBloom + aggressive tombstone GC)
        let mut time_opts = ColumnFamilyOptions::default();
        time_opts.write_buffer_size = 16 * 1024 * 1024;
        time_opts.compression = CompressionType::None;
        time_opts.bloom_false_positive_rate = 0.01;
        time_opts.tombstone_compaction_ratio = 0.15;
        time_opts.periodic_compaction_secs = 300;
        time_opts.prefix_extractor = Some(Arc::new(TimeIdxPrefixExtractor));

        let descriptors = vec![
            ColumnFamilyDescriptor::new("default", ColumnFamilyOptions::default()),
            ColumnFamilyDescriptor::new(CF_PAYLOAD, payload_opts),
            ColumnFamilyDescriptor::new(CF_META, meta_opts),
            ColumnFamilyDescriptor::new(CF_TIME_IDX, time_opts),
        ];

        let db = DB::open_cf(path, db_opts, descriptors)?;
        let cf_payload = db
            .cf_handle(CF_PAYLOAD)
            .ok_or_else(|| aidb::Error::InvalidState("missing cf_payload".into()))?;
        let cf_meta = db
            .cf_handle(CF_META)
            .ok_or_else(|| aidb::Error::InvalidState("missing cf_meta".into()))?;
        let cf_time_idx = db
            .cf_handle(CF_TIME_IDX)
            .ok_or_else(|| aidb::Error::InvalidState("missing cf_time_idx".into()))?;

        Ok(Self {
            db: Arc::new(db),
            cf_payload,
            cf_meta,
            cf_time_idx,
            config,
            shards: RwLock::new(HashMap::new()),
            waiters: RwLock::new(HashMap::new()),
            rr_cursor: AtomicUsize::new(0),
            clock_offset_ms: AtomicI64::new(0),
            counters: Counters::default(),
        })
    }

    #[inline]
    pub fn now_ms(&self) -> i64 {
        let base = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as i64;
        base + self.clock_offset_ms.load(Ordering::Relaxed)
    }

    /// Virtual clock offset (mirrors `TL.SysClock.SysTime.IncOffset` for deterministic lease/timeout testing).
    pub fn advance_clock_ms(&self, delta_ms: i64) -> i64 {
        let new_off = self.clock_offset_ms.fetch_add(delta_ms, Ordering::SeqCst) + delta_ms;
        // Wake any long-poll waiters that may now be due.
        let waiters = self.waiters.read();
        for ch in waiters.values() {
            ch.notify_ready();
        }
        new_off
    }

    pub fn reset_clock(&self) {
        self.clock_offset_ms.store(0, Ordering::SeqCst);
    }

    #[inline]
    fn write_opts(&self) -> WriteOptions {
        WriteOptions {
            sync: self.config.sync_wal,
            disable_wal: false,
            no_slowdown: false,
        }
    }

    fn shard_mutex(&self, id: ShardId) -> Arc<Mutex<ShardInner>> {
        if let Some(m) = self.shards.read().get(&id) {
            return Arc::clone(m);
        }
        let mut w = self.shards.write();
        Arc::clone(w.entry(id).or_insert_with(|| Arc::new(Mutex::new(ShardInner::default()))))
    }

    fn wait_channel(&self, key: NotifyKey) -> Arc<WaitChannel> {
        if let Some(ch) = self.waiters.read().get(&key) {
            return Arc::clone(ch);
        }
        let mut w = self.waiters.write();
        Arc::clone(w.entry(key).or_insert_with(|| Arc::new(WaitChannel::new())))
    }

    /// Idempotent single message enqueue (`ITransPipe.SendMessage`).
    /// Returns `true` if inserted, `false` if `msg_key` already exists (Normal or Dead).
    pub fn send_message(&self, item: &SendItem) -> aidb::Result<bool> {
        let app_hash = fnv1a_64(item.to_app_id.as_bytes());
        let part = calc_part(&item.msg_key, self.config.part_count);
        let ready_at_ms = self.now_ms() + item.delay_ms.max(0);
        let shard = self.shard_mutex(ShardId {
            app_hash,
            kind: QueueKind::Msg,
            part,
        });

        let created = {
            let mut st = shard.lock();
            let entity_key = encode_entity_key(app_hash, QueueKind::Msg, &item.msg_key);
            if self.db.key_exists_cf(&ReadOptions::default(), &self.cf_meta, &entity_key)? {
                self.counters.dedup_skipped.fetch_add(1, Ordering::Relaxed);
                return Ok(false);
            }

            let meta = MetaRecord {
                status: MsgStatus::Normal,
                delivery_count: 0,
                ready_at_ms,
                part,
            };
            let payload_val = encode_payload(&item.trace_context, &item.msg_data);
            let time_key = encode_time_key(
                app_hash,
                QueueKind::Msg,
                MsgStatus::Normal,
                part,
                ready_at_ms,
                &item.msg_key,
            );

            let mut wb = WriteBatch::with_capacity(3);
            wb.put_cf(&self.cf_payload, &entity_key, &payload_val);
            wb.put_cf(&self.cf_meta, &entity_key, &meta.encode());
            wb.put_cf(&self.cf_time_idx, &time_key, b"");
            self.db.write(&self.write_opts(), wb)?;

            let cur = &mut st.cursors[MsgStatus::Normal as usize];
            if cur.safe_cursor_ms > ready_at_ms {
                cur.safe_cursor_ms = ready_at_ms;
            }
            cur.min_ready_hint_ms = Some(match cur.min_ready_hint_ms {
                Some(h) => h.min(ready_at_ms),
                None => ready_at_ms,
            });
            true
        };

        if created {
            self.counters.enqueued.fetch_add(1, Ordering::Relaxed);
            self.wait_channel(NotifyKey {
                app_hash,
                kind: QueueKind::Msg,
                status: MsgStatus::Normal,
            })
            .notify_ready();
        }
        Ok(created)
    }

    /// Native atomic batch enqueue per shard (`IBatchTransPipe.SendMessagesBatch`).
    /// Groups items by `(app_hash, part)` so each shard submits ONE cross-CF `WriteBatch`
    /// into AiDb's `WriteThread` Group Commit.
    pub fn send_messages_batch(&self, items: &[SendItem]) -> aidb::Result<Vec<bool>> {
        if items.is_empty() {
            return Ok(Vec::new());
        }
        let now_ms = self.now_ms();
        let mut results = vec![false; items.len()];

        // Group indices by ShardId to preserve shard-level linearizability & batch WAL writes.
        let mut grouped: HashMap<ShardId, Vec<usize>> = HashMap::new();
        for (idx, item) in items.iter().enumerate() {
            let app_hash = fnv1a_64(item.to_app_id.as_bytes());
            let part = calc_part(&item.msg_key, self.config.part_count);
            grouped
                .entry(ShardId {
                    app_hash,
                    kind: QueueKind::Msg,
                    part,
                })
                .or_default()
                .push(idx);
        }

        let mut notify_apps: Vec<u64> = Vec::new();
        for (shard_id, indices) in grouped {
            let shard = self.shard_mutex(shard_id);
            let mut created_in_shard = 0u64;
            {
                let mut st = shard.lock();
                let mut wb = WriteBatch::with_capacity(indices.len() * 3);
                let mut seen_in_batch = std::collections::HashSet::with_capacity(indices.len());
                let mut min_ready = i64::MAX;

                // Batch point-lookup existing keys via AiDb's multi_get_cf!
                let entity_keys: Vec<Vec<u8>> = indices
                    .iter()
                    .map(|&i| encode_entity_key(shard_id.app_hash, QueueKind::Msg, &items[i].msg_key))
                    .collect();
                let key_refs: Vec<&[u8]> = entity_keys.iter().map(Vec::as_slice).collect();
                let existing = self
                    .db
                    .multi_get_cf(&ReadOptions::default(), &self.cf_meta, &key_refs)?;

                for (pos, &idx) in indices.iter().enumerate() {
                    let item = &items[idx];
                    if existing[pos].is_some() || !seen_in_batch.insert(item.msg_key.as_str()) {
                        self.counters.dedup_skipped.fetch_add(1, Ordering::Relaxed);
                        continue;
                    }
                    let ready_at_ms = now_ms + item.delay_ms.max(0);
                    let meta = MetaRecord {
                        status: MsgStatus::Normal,
                        delivery_count: 0,
                        ready_at_ms,
                        part: shard_id.part,
                    };
                    let payload_val = encode_payload(&item.trace_context, &item.msg_data);
                    let time_key = encode_time_key(
                        shard_id.app_hash,
                        QueueKind::Msg,
                        MsgStatus::Normal,
                        shard_id.part,
                        ready_at_ms,
                        &item.msg_key,
                    );
                    wb.put_cf(&self.cf_payload, &entity_keys[pos], &payload_val);
                    wb.put_cf(&self.cf_meta, &entity_keys[pos], &meta.encode());
                    wb.put_cf(&self.cf_time_idx, &time_key, b"");
                    results[idx] = true;
                    created_in_shard += 1;
                    min_ready = min_ready.min(ready_at_ms);
                }

                if created_in_shard > 0 {
                    self.db.write(&self.write_opts(), wb)?;
                    let cur = &mut st.cursors[MsgStatus::Normal as usize];
                    if cur.safe_cursor_ms > min_ready {
                        cur.safe_cursor_ms = min_ready;
                    }
                    cur.min_ready_hint_ms = Some(match cur.min_ready_hint_ms {
                        Some(h) => h.min(min_ready),
                        None => min_ready,
                    });
                }
            }
            if created_in_shard > 0 {
                self.counters
                    .enqueued
                    .fetch_add(created_in_shard, Ordering::Relaxed);
                notify_apps.push(shard_id.app_hash);
            }
        }

        notify_apps.sort_unstable();
        notify_apps.dedup();
        for app_hash in notify_apps {
            self.wait_channel(NotifyKey {
                app_hash,
                kind: QueueKind::Msg,
                status: MsgStatus::Normal,
            })
            .notify_ready();
        }
        Ok(results)
    }

    /// Receive due messages (Normal or Dead) with optional server-side long-poll (`wait_timeout_ms`).
    /// Fixes TL.Hauler Bug #1 (never mutates loop status), Bug #2 (always updates meta), Bug #4 (streaming limit).
    pub fn receive_messages(
        &self,
        app_id: &str,
        status: MsgStatus,
        max_count: usize,
        wait_timeout_ms: u64,
    ) -> aidb::Result<Vec<ReceivedItem>> {
        if max_count == 0 {
            return Ok(Vec::new());
        }
        let app_hash = fnv1a_64(app_id.as_bytes());
        let deadline = std::time::Instant::now() + Duration::from_millis(wait_timeout_ms);
        let wait_ch = self.wait_channel(NotifyKey {
            app_hash,
            kind: QueueKind::Msg,
            status,
        });

        loop {
            let seq_before = wait_ch.current_seq();
            let (batch, earliest_future_ms) =
                self.try_receive_once(app_id, app_hash, QueueKind::Msg, status, max_count)?;
            if !batch.is_empty() || wait_timeout_ms == 0 {
                return Ok(batch);
            }
            let now_inst = std::time::Instant::now();
            if now_inst >= deadline {
                return Ok(Vec::new());
            }
            let mut sleep_dur = deadline.saturating_duration_since(now_inst);
            if let Some(next_ms) = earliest_future_ms {
                let delta = (next_ms - self.now_ms()).max(1) as u64;
                sleep_dur = sleep_dur.min(Duration::from_millis(delta));
            }
            let _ = wait_ch.wait_timeout(seq_before, sleep_dur);
        }
    }

    /// Create half-transaction checkback stub (`ITransPipe.CreateTransaction`).
    pub fn create_transaction(
        &self,
        app_id: &str,
        tx_id: &str,
        db_data: &[u8],
        trace_context: &[u8],
    ) -> aidb::Result<u8> {
        let app_hash = fnv1a_64(app_id.as_bytes());
        let part = calc_part(tx_id, self.config.part_count);
        let ready_at_ms = self.now_ms() + self.config.tx_timeout_after_create_ms;
        let shard = self.shard_mutex(ShardId {
            app_hash,
            kind: QueueKind::Trans,
            part,
        });

        {
            let mut st = shard.lock();
            let entity_key = encode_entity_key(app_hash, QueueKind::Trans, tx_id);
            if self.db.key_exists_cf(&ReadOptions::default(), &self.cf_meta, &entity_key)? {
                return Err(aidb::Error::InvalidArgument(format!(
                    "transaction already exists: appId={app_id}, id={tx_id}"
                )));
            }

            let meta = MetaRecord {
                status: MsgStatus::Trans,
                delivery_count: 0,
                ready_at_ms,
                part,
            };
            let payload_val = encode_payload(trace_context, db_data);
            let time_key = encode_time_key(
                app_hash,
                QueueKind::Trans,
                MsgStatus::Trans,
                part,
                ready_at_ms,
                tx_id,
            );

            let mut wb = WriteBatch::with_capacity(3);
            wb.put_cf(&self.cf_payload, &entity_key, &payload_val);
            wb.put_cf(&self.cf_meta, &entity_key, &meta.encode());
            wb.put_cf(&self.cf_time_idx, &time_key, b"");
            self.db.write(&self.write_opts(), wb)?;

            let cur = &mut st.cursors[MsgStatus::Trans as usize];
            if cur.safe_cursor_ms > ready_at_ms {
                cur.safe_cursor_ms = ready_at_ms;
            }
            cur.min_ready_hint_ms = Some(match cur.min_ready_hint_ms {
                Some(h) => h.min(ready_at_ms),
                None => ready_at_ms,
            });
        }

        self.counters.tx_created.fetch_add(1, Ordering::Relaxed);
        self.wait_channel(NotifyKey {
            app_hash,
            kind: QueueKind::Trans,
            status: MsgStatus::Trans,
        })
        .notify_ready();
        Ok(part)
    }

    /// Receive timed-out transaction stubs for checkback (`ITransPipe.ReceiveTimeoutTransactions`).
    pub fn receive_timeout_transactions(
        &self,
        app_id: &str,
        max_count: usize,
        wait_timeout_ms: u64,
    ) -> aidb::Result<Vec<ReceivedItem>> {
        if max_count == 0 {
            return Ok(Vec::new());
        }
        let app_hash = fnv1a_64(app_id.as_bytes());
        let deadline = std::time::Instant::now() + Duration::from_millis(wait_timeout_ms);
        let wait_ch = self.wait_channel(NotifyKey {
            app_hash,
            kind: QueueKind::Trans,
            status: MsgStatus::Trans,
        });

        loop {
            let seq_before = wait_ch.current_seq();
            let (batch, earliest_future_ms) = self.try_receive_once(
                app_id,
                app_hash,
                QueueKind::Trans,
                MsgStatus::Trans,
                max_count,
            )?;
            if !batch.is_empty() || wait_timeout_ms == 0 {
                return Ok(batch);
            }
            let now_inst = std::time::Instant::now();
            if now_inst >= deadline {
                return Ok(Vec::new());
            }
            let mut sleep_dur = deadline.saturating_duration_since(now_inst);
            if let Some(next_ms) = earliest_future_ms {
                let delta = (next_ms - self.now_ms()).max(1) as u64;
                sleep_dur = sleep_dur.min(Duration::from_millis(delta));
            }
            let _ = wait_ch.wait_timeout(seq_before, sleep_dur);
        }
    }

    fn try_receive_once(
        &self,
        app_id: &str,
        app_hash: u64,
        kind: QueueKind,
        status: MsgStatus,
        max_count: usize,
    ) -> aidb::Result<(Vec<ReceivedItem>, Option<i64>)> {
        let part_count = self.config.part_count as usize;
        let start = self.rr_cursor.fetch_add(1, Ordering::Relaxed) % part_count;
        let now_ms = self.now_ms();
        let mut out = Vec::with_capacity(max_count.min(64));
        let mut earliest_future_ms: Option<i64> = None;

        for offset in 0..part_count {
            if out.len() >= max_count {
                break;
            }
            let part = ((start + offset) % part_count) as u8;
            let remaining = max_count - out.len();
            let (mut items, shard_next_ms) =
                self.receive_from_shard(app_id, app_hash, kind, status, part, now_ms, remaining)?;
            if let Some(ts) = shard_next_ms {
                earliest_future_ms = Some(match earliest_future_ms {
                    Some(cur) => cur.min(ts),
                    None => ts,
                });
            }
            out.append(&mut items);
        }

        if !out.is_empty() {
            match kind {
                QueueKind::Msg => {
                    self.counters
                        .received
                        .fetch_add(out.len() as u64, Ordering::Relaxed);
                }
                QueueKind::Trans => {
                    self.counters
                        .tx_timed_out
                        .fetch_add(out.len() as u64, Ordering::Relaxed);
                }
            }
        }
        Ok((out, earliest_future_ms))
    }

    #[allow(clippy::too_many_arguments)]
    fn receive_from_shard(
        &self,
        app_id: &str,
        app_hash: u64,
        kind: QueueKind,
        status: MsgStatus,
        part: u8,
        now_ms: i64,
        limit: usize,
    ) -> aidb::Result<(Vec<ReceivedItem>, Option<i64>)> {
        let shard = self.shard_mutex(ShardId {
            app_hash,
            kind,
            part,
        });
        let mut st = shard.lock();
        let status_idx = status as usize;

        // Fast-path O(1) skip: zero disk I/O and zero iterator creation when shard has no due item!
        if st.cursors[status_idx].initialized {
            match st.cursors[status_idx].min_ready_hint_ms {
                None => return Ok((Vec::new(), None)),
                Some(hint) if hint > now_ms => return Ok((Vec::new(), Some(hint))),
                _ => {}
            }
        }

        let lower = encode_time_bound(app_hash, kind, status, part, st.cursors[status_idx].safe_cursor_ms);
        let upper = encode_time_prefix_upper(app_hash, kind, status, part);
        let read_opts = ReadOptions {
            fill_cache: true,
            verify_checksums: true,
            iterate_lower_bound: Some(Bytes::from(lower)),
            iterate_upper_bound: Some(Bytes::from(upper)),
        };

        let mut due_keys: Vec<(Vec<u8>, i64, String)> = Vec::with_capacity(limit.min(64));
        let mut next_future_ts: Option<i64> = None;
        let mut exhausted_due = true;

        {
            let mut iter = self.db.iter_cf(&self.cf_time_idx, read_opts)?;
            iter.seek_to_first();
            while iter.valid() {
                let raw_key = iter.key();
                if let Some((ts_ms, msg_key)) = decode_time_key(raw_key) {
                    if ts_ms > now_ms {
                        next_future_ts = Some(ts_ms);
                        break;
                    }
                    if due_keys.len() >= limit {
                        exhausted_due = false;
                        next_future_ts = Some(ts_ms);
                        break;
                    }
                    due_keys.push((raw_key.to_vec(), ts_ms, msg_key.to_string()));
                }
                iter.next();
            }
            iter.status()?;
        }

        if due_keys.is_empty() {
            let cur = &mut st.cursors[status_idx];
            cur.initialized = true;
            if exhausted_due {
                cur.safe_cursor_ms = cur.safe_cursor_ms.max(now_ms + 1);
                cur.min_ready_hint_ms = next_future_ts;
            }
            return Ok((Vec::new(), next_future_ts));
        }

        // Batch read cf_meta & cf_payload via AiDb multi_get_cf (single SuperVersion, batched I/O).
        let entity_keys: Vec<Vec<u8>> = due_keys
            .iter()
            .map(|(_, _, k)| encode_entity_key(app_hash, kind, k))
            .collect();
        let entity_refs: Vec<&[u8]> = entity_keys.iter().map(Vec::as_slice).collect();
        let metas = self
            .db
            .multi_get_cf(&ReadOptions::default(), &self.cf_meta, &entity_refs)?;
        let payloads = self
            .db
            .multi_get_cf(&ReadOptions::default(), &self.cf_payload, &entity_refs)?;

        let lease_ms = match kind {
            QueueKind::Msg => self.config.hidden_after_receive_ms,
            QueueKind::Trans => self.config.tx_timeout_after_receive_ms,
        };
        let hide_until_ms = now_ms + lease_ms;
        let max_dc = 1 + self.config.max_normal_redelivery_count;

        let mut wb = WriteBatch::with_capacity(due_keys.len() * 3 + 1);
        let mut out = Vec::with_capacity(due_keys.len());
        let mut moved_to_dead = false;
        let mut last_ts_popped = 0i64;

        for (i, (old_time_key, ts_ms, msg_key)) in due_keys.into_iter().enumerate() {
            last_ts_popped = ts_ms;
            // Always remove consumed old time-index entry.
            wb.delete_cf(&self.cf_time_idx, &old_time_key);
            st.cursors[status_idx].tombstone_ops += 1;

            let Some(meta_raw) = &metas[i] else { continue };
            let Some(mut meta) = MetaRecord::decode(meta_raw) else { continue };
            let Some(payload_raw) = &payloads[i] else { continue };
            let Some((trace, body)) = decode_payload(payload_raw) else { continue };

            // Guard against stale index entry if meta already moved on.
            if meta.status != status || meta.ready_at_ms != ts_ms {
                continue;
            }

            let new_dc = meta.delivery_count.saturating_add(1);
            // CRITICAL FIX for TL.Hauler Bug #1 & #2:
            // Use a per-item local `item_next_status`, NEVER mutating outer `status`!
            let item_next_status = if kind == QueueKind::Msg
                && status == MsgStatus::Normal
                && self.config.max_normal_redelivery_count > 0
                && new_dc >= max_dc
            {
                moved_to_dead = true;
                self.counters.dead_lettered.fetch_add(1, Ordering::Relaxed);
                MsgStatus::Dead
            } else {
                status
            };

            meta.status = item_next_status;
            meta.delivery_count = new_dc;
            meta.ready_at_ms = hide_until_ms;

            // NOTE: `cf_payload` is NEVER rewritten during Receive (zero payload write amplification!).
            wb.put_cf(&self.cf_meta, &entity_keys[i], &meta.encode());
            let new_time_key =
                encode_time_key(app_hash, kind, item_next_status, part, hide_until_ms, &msg_key);
            wb.put_cf(&self.cf_time_idx, &new_time_key, b"");

            if item_next_status == MsgStatus::Dead {
                let dead_cur = &mut st.cursors[MsgStatus::Dead as usize];
                if dead_cur.safe_cursor_ms > hide_until_ms {
                    dead_cur.safe_cursor_ms = hide_until_ms;
                }
                dead_cur.min_ready_hint_ms = Some(match dead_cur.min_ready_hint_ms {
                    Some(h) => h.min(hide_until_ms),
                    None => hide_until_ms,
                });
            }

            out.push(ReceivedItem {
                app_id: app_id.to_string(),
                msg_key,
                msg_data: body.to_vec(),
                status, // Return status under which the message was received (matches TL.Hauler)
                delivery_count: new_dc,
                part_index: part,
                trace_context: trace.to_vec(),
            });
        }

        // Advance monotonic safe cursor & emit anti-tombstone range delete when threshold met.
        let cur = &mut st.cursors[status_idx];
        cur.initialized = true;
        if exhausted_due {
            cur.safe_cursor_ms = cur.safe_cursor_ms.max(now_ms + 1);
            // Re-hidden normal items are now at `hide_until_ms`.
            let candidate_hint = match next_future_ts {
                Some(ts) => ts.min(hide_until_ms),
                None => hide_until_ms,
            };
            cur.min_ready_hint_ms = Some(candidate_hint);
        } else {
            cur.safe_cursor_ms = cur.safe_cursor_ms.max(last_ts_popped);
            cur.min_ready_hint_ms = next_future_ts;
        }

        let mut run_file_unload: Option<(Vec<u8>, Vec<u8>)> = None;
        if cur.tombstone_ops >= self.config.range_gc_threshold && cur.safe_cursor_ms > 0 {
            let gc_lo = encode_time_bound(app_hash, kind, status, part, 0);
            let gc_hi = encode_time_bound(app_hash, kind, status, part, cur.safe_cursor_ms);
            // Emit coarse range tombstone only when flushed SSTs exist or at high epoch threshold,
            // preventing MemTable FragmentedRangeTombstones accumulation.
            let has_sst = self
                .db
                .storage_metrics()
                .column_families
                .iter()
                .find(|c| c.name == CF_TIME_IDX)
                .is_some_and(|c| c.total_sst_bytes > 0);
            if has_sst {
                wb.delete_range_cf(&self.cf_time_idx, &gc_lo, &gc_hi);
                self.counters.range_gc_runs.fetch_add(1, Ordering::Relaxed);
                run_file_unload = Some((gc_lo, gc_hi));
            }
            cur.tombstone_ops = 0;
        }

        self.db.write(&self.write_opts(), wb)?;
        drop(st);

        // Opportunistically drop fully-covered drained L1+ SSTables without compaction I/O.
        if let Some((gc_lo, gc_hi)) = run_file_unload {
            let _ = self
                .db
                .delete_files_in_range_cf(&self.cf_time_idx, &gc_lo, &gc_hi);
        }
        if moved_to_dead {
            self.wait_channel(NotifyKey {
                app_hash,
                kind: QueueKind::Msg,
                status: MsgStatus::Dead,
            })
            .notify_ready();
        }

        Ok((out, next_future_ts))
    }

    /// CAS-fenced batch delete of received messages (`ITransPipe.DeleteMessages`).
    /// Per item result: `1` = deleted, `0` = already gone, `-1` = delivery_count mismatch (fenced!).
    pub fn delete_messages(&self, items: &[DeleteMsgItem]) -> aidb::Result<Vec<i32>> {
        if items.is_empty() {
            return Ok(Vec::new());
        }
        let mut results = vec![0i32; items.len()];
        let mut grouped: HashMap<ShardId, Vec<usize>> = HashMap::new();
        for (idx, item) in items.iter().enumerate() {
            let app_hash = fnv1a_64(item.app_id.as_bytes());
            let part = calc_part(&item.msg_key, self.config.part_count);
            grouped
                .entry(ShardId {
                    app_hash,
                    kind: QueueKind::Msg,
                    part,
                })
                .or_default()
                .push(idx);
        }

        for (shard_id, indices) in grouped {
            let shard = self.shard_mutex(shard_id);
            let mut st = shard.lock();

            let entity_keys: Vec<Vec<u8>> = indices
                .iter()
                .map(|&i| encode_entity_key(shard_id.app_hash, QueueKind::Msg, &items[i].msg_key))
                .collect();
            let refs: Vec<&[u8]> = entity_keys.iter().map(Vec::as_slice).collect();
            let metas = self
                .db
                .multi_get_cf(&ReadOptions::default(), &self.cf_meta, &refs)?;

            let mut wb = WriteBatch::with_capacity(indices.len() * 3);
            let mut deleted_count = 0u64;

            for (pos, &idx) in indices.iter().enumerate() {
                let item = &items[idx];
                let Some(meta_raw) = &metas[pos] else {
                    results[idx] = 0;
                    continue;
                };
                let Some(meta) = MetaRecord::decode(meta_raw) else {
                    results[idx] = -2;
                    continue;
                };
                // Optimistic fencing check (dc == expected_dc).
                if meta.delivery_count != item.delivery_count {
                    results[idx] = -1;
                    self.counters.fenced_rejects.fetch_add(1, Ordering::Relaxed);
                    continue;
                }

                let time_key = encode_time_key(
                    shard_id.app_hash,
                    QueueKind::Msg,
                    meta.status,
                    shard_id.part,
                    meta.ready_at_ms,
                    &item.msg_key,
                );
                wb.delete_cf(&self.cf_payload, &entity_keys[pos]);
                wb.delete_cf(&self.cf_meta, &entity_keys[pos]);
                wb.delete_cf(&self.cf_time_idx, &time_key);
                st.cursors[meta.status as usize].tombstone_ops += 1;
                results[idx] = 1;
                deleted_count += 1;
            }

            if deleted_count > 0 {
                self.db.write(&self.write_opts(), wb)?;
                self.counters
                    .deleted
                    .fetch_add(deleted_count, Ordering::Relaxed);
            }
        }
        Ok(results)
    }

    /// CAS-fenced NACK with exponential backoff (`ITransPipe.ReconsumeMessage`).
    /// Normal: `hidden_first_reconsume_ms * 2^(dc - 1)`. Dead: fixed `hidden_reconsume_dead_ms`.
    pub fn reconsume_message(
        &self,
        app_id: &str,
        msg_key: &str,
        expected_dc: u32,
    ) -> aidb::Result<ReconsumeResult> {
        let app_hash = fnv1a_64(app_id.as_bytes());
        let part = calc_part(msg_key, self.config.part_count);
        let shard = self.shard_mutex(ShardId {
            app_hash,
            kind: QueueKind::Msg,
            part,
        });

        let res = {
            let mut st = shard.lock();
            let entity_key = encode_entity_key(app_hash, QueueKind::Msg, msg_key);
            let Some(meta_raw) = self
                .db
                .get_cf(&ReadOptions::default(), &self.cf_meta, &entity_key)?
            else {
                return Ok(ReconsumeResult {
                    code: 0,
                    next_status: MsgStatus::Normal,
                    next_ready_at_ms: 0,
                });
            };
            let Some(mut meta) = MetaRecord::decode(&meta_raw) else {
                return Ok(ReconsumeResult {
                    code: -2,
                    next_status: MsgStatus::Normal,
                    next_ready_at_ms: 0,
                });
            };
            if meta.delivery_count != expected_dc {
                self.counters.fenced_rejects.fetch_add(1, Ordering::Relaxed);
                return Ok(ReconsumeResult {
                    code: -1,
                    next_status: meta.status,
                    next_ready_at_ms: meta.ready_at_ms,
                });
            }

            let delay_ms = match meta.status {
                MsgStatus::Normal => {
                    let shift = expected_dc.saturating_sub(1).min(20);
                    self.config
                        .hidden_first_reconsume_ms
                        .saturating_mul(1i64 << shift)
                }
                MsgStatus::Dead => self.config.hidden_reconsume_dead_ms,
                MsgStatus::Trans => self.config.tx_timeout_after_receive_ms,
            };
            let next_ready_at_ms = self.now_ms() + delay_ms;

            let old_time_key = encode_time_key(
                app_hash,
                QueueKind::Msg,
                meta.status,
                part,
                meta.ready_at_ms,
                msg_key,
            );
            let new_time_key = encode_time_key(
                app_hash,
                QueueKind::Msg,
                meta.status,
                part,
                next_ready_at_ms,
                msg_key,
            );
            meta.ready_at_ms = next_ready_at_ms;

            // `cf_payload` is NOT even read or written on NACK!
            let mut wb = WriteBatch::with_capacity(3);
            wb.delete_cf(&self.cf_time_idx, &old_time_key);
            wb.put_cf(&self.cf_time_idx, &new_time_key, b"");
            wb.put_cf(&self.cf_meta, &entity_key, &meta.encode());
            self.db.write(&self.write_opts(), wb)?;

            let cur = &mut st.cursors[meta.status as usize];
            cur.tombstone_ops += 1;
            if cur.safe_cursor_ms > next_ready_at_ms {
                cur.safe_cursor_ms = next_ready_at_ms;
            }
            cur.min_ready_hint_ms = Some(match cur.min_ready_hint_ms {
                Some(h) => h.min(next_ready_at_ms),
                None => next_ready_at_ms,
            });

            self.counters.reconsumed.fetch_add(1, Ordering::Relaxed);
            ReconsumeResult {
                code: 1,
                next_status: meta.status,
                next_ready_at_ms,
            }
        };

        self.wait_channel(NotifyKey {
            app_hash,
            kind: QueueKind::Msg,
            status: res.next_status,
        })
        .notify_ready();
        Ok(res)
    }

    /// Batch delete transaction stubs (`ITransPipe.DeleteTransactions`).
    pub fn delete_transactions(&self, items: &[(String, String)]) -> aidb::Result<Vec<i32>> {
        if items.is_empty() {
            return Ok(Vec::new());
        }
        let mut results = vec![0i32; items.len()];
        let mut grouped: HashMap<ShardId, Vec<usize>> = HashMap::new();
        for (idx, (app_id, tx_id)) in items.iter().enumerate() {
            let app_hash = fnv1a_64(app_id.as_bytes());
            let part = calc_part(tx_id, self.config.part_count);
            grouped
                .entry(ShardId {
                    app_hash,
                    kind: QueueKind::Trans,
                    part,
                })
                .or_default()
                .push(idx);
        }

        for (shard_id, indices) in grouped {
            let shard = self.shard_mutex(shard_id);
            let mut st = shard.lock();

            let entity_keys: Vec<Vec<u8>> = indices
                .iter()
                .map(|&i| encode_entity_key(shard_id.app_hash, QueueKind::Trans, &items[i].1))
                .collect();
            let refs: Vec<&[u8]> = entity_keys.iter().map(Vec::as_slice).collect();
            let metas = self
                .db
                .multi_get_cf(&ReadOptions::default(), &self.cf_meta, &refs)?;

            let mut wb = WriteBatch::with_capacity(indices.len() * 3);
            let mut deleted_count = 0u64;

            for (pos, &idx) in indices.iter().enumerate() {
                let Some(meta_raw) = &metas[pos] else {
                    results[idx] = 0;
                    continue;
                };
                let Some(meta) = MetaRecord::decode(meta_raw) else {
                    results[idx] = -2;
                    continue;
                };
                let time_key = encode_time_key(
                    shard_id.app_hash,
                    QueueKind::Trans,
                    MsgStatus::Trans,
                    shard_id.part,
                    meta.ready_at_ms,
                    &items[idx].1,
                );
                wb.delete_cf(&self.cf_payload, &entity_keys[pos]);
                wb.delete_cf(&self.cf_meta, &entity_keys[pos]);
                wb.delete_cf(&self.cf_time_idx, &time_key);
                st.cursors[MsgStatus::Trans as usize].tombstone_ops += 1;
                results[idx] = 1;
                deleted_count += 1;
            }

            if deleted_count > 0 {
                self.db.write(&self.write_opts(), wb)?;
                self.counters
                    .tx_deleted
                    .fetch_add(deleted_count, Ordering::Relaxed);
            }
        }
        Ok(results)
    }

    /// Inspect a message without mutating state (fixes TL.Hauler Bug #3 where GrabLua hardcoded Normal!).
    pub fn grab_message(&self, app_id: &str, msg_key: &str) -> aidb::Result<Option<ReceivedItem>> {
        let app_hash = fnv1a_64(app_id.as_bytes());
        let entity_key = encode_entity_key(app_hash, QueueKind::Msg, msg_key);
        let Some(meta_raw) = self
            .db
            .get_cf(&ReadOptions::default(), &self.cf_meta, &entity_key)?
        else {
            return Ok(None);
        };
        let Some(meta) = MetaRecord::decode(&meta_raw) else {
            return Ok(None);
        };
        let Some(payload_raw) = self
            .db
            .get_cf(&ReadOptions::default(), &self.cf_payload, &entity_key)?
        else {
            return Ok(None);
        };
        let Some((trace, body)) = decode_payload(&payload_raw) else {
            return Ok(None);
        };
        Ok(Some(ReceivedItem {
            app_id: app_id.to_string(),
            msg_key: msg_key.to_string(),
            msg_data: body.to_vec(),
            status: meta.status,
            delivery_count: meta.delivery_count,
            part_index: meta.part,
            trace_context: trace.to_vec(),
        }))
    }

    /// Fast range-delete clear of all messages & transactions for `app_id` (`ITransPipe.Clear`).
    pub fn clear(&self, app_id: &str) -> aidb::Result<()> {
        let app_hash = fnv1a_64(app_id.as_bytes());
        let mut wb = WriteBatch::new();
        for kind in [QueueKind::Msg, QueueKind::Trans] {
            let (lo, hi) = encode_entity_app_bounds(app_hash, kind);
            wb.delete_range_cf(&self.cf_payload, &lo, &hi);
            wb.delete_range_cf(&self.cf_meta, &lo, &hi);
            for part in 0..self.config.part_count {
                let shard = self.shard_mutex(ShardId {
                    app_hash,
                    kind,
                    part,
                });
                let mut st = shard.lock();
                for status in [MsgStatus::Normal, MsgStatus::Dead, MsgStatus::Trans] {
                    let t_lo = encode_time_bound(app_hash, kind, status, part, 0);
                    let t_hi = encode_time_prefix_upper(app_hash, kind, status, part);
                    wb.delete_range_cf(&self.cf_time_idx, &t_lo, &t_hi);
                    st.cursors[status as usize] = StatusCursor::default();
                }
            }
        }
        self.db.write(&self.write_opts(), wb)?;
        Ok(())
    }

    pub fn stats(&self) -> EngineStatsSnapshot {
        let sm = self.db.storage_metrics();
        let sst_bytes = sm.total_sst_bytes;
        let mut mem_bytes = 0u64;
        let mut l0_files = 0usize;
        for cf in &sm.column_families {
            mem_bytes += cf.active_memtable_bytes + cf.immutable_memtable_bytes;
            if let Some(l0) = cf.levels.first() {
                l0_files += l0.file_count;
            }
        }
        EngineStatsSnapshot {
            total_enqueued: self.counters.enqueued.load(Ordering::Relaxed),
            total_dedup_skipped: self.counters.dedup_skipped.load(Ordering::Relaxed),
            total_received: self.counters.received.load(Ordering::Relaxed),
            total_deleted: self.counters.deleted.load(Ordering::Relaxed),
            total_reconsumed: self.counters.reconsumed.load(Ordering::Relaxed),
            total_dead_lettered: self.counters.dead_lettered.load(Ordering::Relaxed),
            total_fenced_rejects: self.counters.fenced_rejects.load(Ordering::Relaxed),
            total_tx_created: self.counters.tx_created.load(Ordering::Relaxed),
            total_tx_timed_out: self.counters.tx_timed_out.load(Ordering::Relaxed),
            total_tx_deleted: self.counters.tx_deleted.load(Ordering::Relaxed),
            total_range_gc_runs: self.counters.range_gc_runs.load(Ordering::Relaxed),
            aidb_sst_bytes: sst_bytes,
            aidb_memtable_bytes: mem_bytes,
            aidb_l0_files: l0_files,
        }
    }

    #[allow(dead_code)]
    pub fn flush_all(&self) -> aidb::Result<()> {
        self.db.flush_all_cfs()
    }
}
