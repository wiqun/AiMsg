pub mod ops;
pub mod receive;
pub mod state;

use std::sync::Arc;
use std::sync::atomic::AtomicUsize;

use parking_lot::{Mutex, RwLock};
use rustc_hash::FxHashMap;

use crate::codec::{
    CfId, IdxPlane, MsgStatus, QueueKind, StorageBatch, encode_entity_app_bounds,
    encode_time_bound, encode_time_prefix_upper,
};
use crate::common::{
    Clock, EngineConfig, Error, MAX_APP_ID_BYTES, MAX_BATCH_MESSAGES, MAX_BATCH_TOTAL_BYTES,
    MAX_MSG_DATA_BYTES, MAX_MSG_KEY_BYTES, MAX_TRACE_BYTES, MetricsRegistry, Result, calc_part,
    fnv1a_64, vslot_of,
};
use crate::storage::{DataDB, RangeGcTarget, maybe_run_epoch_gc};

pub use state::{DeleteMsgItem, NotifyKey, PlannedOp, ReceivedItem, ReconsumeResult, SendItem, ShardId, ShardState};

/// Callback invoked when new messages/leases are inserted or transition status.
pub type NotifyFn = Arc<dyn Fn(&[NotifyKey]) + Send + Sync>;

/// Pure-sync 4-CF transactional queue engine (`QueueEngine`).
///
/// Offers two execution modes:
/// 1. Direct standalone methods (`send_message`, `receive_messages`, ...) that plan under
///    a per-shard mutex and commit atomically via `DataDB::apply_batch`.
/// 2. Split `plan_*` methods used by `cluster::ClusterNode` to produce deterministic
///    `StorageBatch` payloads replicated via MultiRaft and applied identically across replicas.
pub struct QueueEngine {
    pub(crate) db: Arc<DataDB>,
    pub(crate) config: EngineConfig,
    pub(crate) clock: Arc<Clock>,
    pub(crate) metrics: Arc<MetricsRegistry>,
    pub(crate) shards: RwLock<FxHashMap<ShardId, Arc<Mutex<ShardState>>>>,
    pub(crate) rr_cursor: AtomicUsize,
    pub(crate) notify: Option<NotifyFn>,
}

impl QueueEngine {
    pub fn new(
        db: Arc<DataDB>,
        config: EngineConfig,
        clock: Arc<Clock>,
        metrics: Arc<MetricsRegistry>,
        notify: Option<NotifyFn>,
    ) -> Result<Self> {
        config.validate()?;
        Ok(Self {
            db,
            config,
            clock,
            metrics,
            shards: RwLock::new(FxHashMap::default()),
            rr_cursor: AtomicUsize::new(0),
            notify,
        })
    }

    #[inline]
    pub fn config(&self) -> &EngineConfig {
        &self.config
    }

    #[inline]
    pub fn db(&self) -> &Arc<DataDB> {
        &self.db
    }

    #[inline]
    pub fn clock(&self) -> &Arc<Clock> {
        &self.clock
    }

    #[inline]
    pub fn metrics(&self) -> &Arc<MetricsRegistry> {
        &self.metrics
    }

    #[inline]
    pub fn shard_mutex(&self, id: ShardId) -> Arc<Mutex<ShardState>> {
        if let Some(m) = self.shards.read().get(&id) {
            return Arc::clone(m);
        }
        let mut w = self.shards.write();
        Arc::clone(w.entry(id).or_insert_with(|| Arc::new(Mutex::new(ShardState::default()))))
    }

    /// Re-initialize in-memory `SafeCursor` hints for shards mapped to a given vslot predicate.
    /// Must be called after leadership transfer or snapshot installation.
    pub fn reset_cursors_where<F>(&self, predicate: F)
    where
        F: Fn(usize) -> bool,
    {
        let map = self.shards.read();
        for (sid, mutex) in map.iter() {
            let vslot = vslot_of(sid.app_hash, sid.kind as u8, sid.part);
            if predicate(vslot) {
                mutex.lock().reset_all();
            }
        }
    }

    pub fn reset_all_cursors(&self) {
        let map = self.shards.read();
        for mutex in map.values() {
            mutex.lock().reset_all();
        }
    }

    pub(crate) fn fire_notify(&self, keys: &[NotifyKey]) {
        if !keys.is_empty()
            && let Some(cb) = &self.notify
        {
            cb(keys);
        }
    }

    pub(crate) fn run_post_gc(&self, targets: &[(CfId, Vec<u8>, Vec<u8>)]) {
        if targets.is_empty() {
            return;
        }
        for (cf, begin, end) in targets {
            if let Ok(n) = self.db.delete_files_in_range_cf(*cf, begin, end)
                && n > 0
            {
                match cf {
                    CfId::ReadyIdx => {
                        self.metrics
                            .ready_sst_unloaded_total
                            .fetch_add(n as u64, std::sync::atomic::Ordering::Relaxed);
                    }
                    CfId::LeaseIdx => {
                        self.metrics
                            .lease_sst_unloaded_total
                            .fetch_add(n as u64, std::sync::atomic::Ordering::Relaxed);
                    }
                    _ => {}
                }
            }
        }
    }

    pub(crate) fn maybe_emit_range_gc(
        &self,
        st: &mut ShardState,
        sid: ShardId,
        plane: IdxPlane,
        status: MsgStatus,
        wb: &mut StorageBatch,
        gc_targets: &mut Vec<(CfId, Vec<u8>, Vec<u8>)>,
    ) {
        let cur = st.cursor_mut(plane, status);
        if cur.tombstone_ops < self.config.range_gc_threshold || cur.safe_cursor_ms <= 0 {
            return;
        }
        let cf = CfId::from_plane(plane);
        if let Ok(outcome) = maybe_run_epoch_gc(
            &self.db,
            &self.metrics,
            RangeGcTarget {
                cf,
                app_hash: sid.app_hash,
                kind: sid.kind,
                status,
                part: sid.part,
                safe_cursor_ms: cur.safe_cursor_ms,
            },
        ) && let Some((gc_cf, lo, hi)) = outcome.range_tombstone
        {
            wb.delete_range(gc_cf, lo.clone(), hi.clone());
            gc_targets.push((gc_cf, lo, hi));
        }
        cur.tombstone_ops = 0;
    }

    pub fn validate_send_item(item: &SendItem) -> Result<()> {
        if item.to_app_id.is_empty() || item.to_app_id.len() > MAX_APP_ID_BYTES {
            return Err(Error::InvalidArgument("to_app_id length must be 1..=128".into()));
        }
        if item.msg_key.is_empty() || item.msg_key.len() > MAX_MSG_KEY_BYTES {
            return Err(Error::InvalidArgument("msg_key length must be 1..=256".into()));
        }
        if item.msg_data.is_empty() || item.msg_data.len() > MAX_MSG_DATA_BYTES {
            return Err(Error::InvalidArgument("msg_data length must be 1..=4 MiB".into()));
        }
        if item.trace_context.len() > MAX_TRACE_BYTES {
            return Err(Error::InvalidArgument("trace_context length must be <= 512".into()));
        }
        Ok(())
    }

    pub fn validate_batch(items: &[SendItem]) -> Result<()> {
        if items.len() > MAX_BATCH_MESSAGES {
            return Err(Error::InvalidArgument(
                format!("batch length {} exceeds max {MAX_BATCH_MESSAGES}", items.len()),
            ));
        }
        let mut total = 0usize;
        for it in items {
            Self::validate_send_item(it)?;
            total = total.saturating_add(it.msg_data.len());
            if total > MAX_BATCH_TOTAL_BYTES {
                return Err(Error::InvalidArgument("batch total payload exceeds 8 MiB".into()));
            }
        }
        Ok(())
    }

    pub fn clear(&self, app_id: &str) -> Result<()> {
        if app_id.is_empty() || app_id.len() > MAX_APP_ID_BYTES {
            return Err(Error::InvalidArgument("app_id length must be 1..=128".into()));
        }
        let app_hash = fnv1a_64(app_id.as_bytes());
        let mut wb = StorageBatch::with_capacity(64);
        for kind in [QueueKind::Msg, QueueKind::Trans] {
            let (lo, hi) = encode_entity_app_bounds(app_hash, kind);
            wb.delete_range(CfId::Payload, lo.clone(), hi.clone());
            wb.delete_range(CfId::Meta, lo, hi);
            for part in 0..self.config.part_count {
                let sid = ShardId { app_hash, kind, part };
                let shard = self.shard_mutex(sid);
                let mut st = shard.lock();
                for status in [MsgStatus::Normal, MsgStatus::Dead, MsgStatus::Trans] {
                    let t_lo = encode_time_bound(app_hash, kind, status, part, 0);
                    let t_hi = encode_time_prefix_upper(app_hash, kind, status, part);
                    wb.delete_range(CfId::ReadyIdx, t_lo.clone(), t_hi.clone());
                    wb.delete_range(CfId::LeaseIdx, t_lo, t_hi);
                }
                st.reset_all();
            }
        }
        self.db.apply_batch(&wb)?;
        Ok(())
    }

    #[inline]
    pub fn shard_of(&self, app_id: &str, kind: QueueKind, key: &str) -> ShardId {
        ShardId {
            app_hash: fnv1a_64(app_id.as_bytes()),
            kind,
            part: calc_part(key, self.config.part_count),
        }
    }
}
