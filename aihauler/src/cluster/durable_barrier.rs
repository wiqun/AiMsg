use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use parking_lot::Mutex;
use rustc_hash::FxHashMap;
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};
use tokio::sync::oneshot;

use crate::cluster::types::{BarrierLogId, GroupId, RAFT_META_TAG_DURABLE};
use crate::common::{Error, MetricsRegistry, Result};
use crate::storage::DataDB;

const COALESCE_WINDOW: Duration = Duration::from_millis(5);

enum BarrierCmd {
    Purge {
        group_id: GroupId,
        upto_index: u64,
        done: oneshot::Sender<Result<()>>,
    },
    SyncFlush {
        group_id: GroupId,
        done: oneshot::Sender<Result<()>>,
    },
}

#[derive(Default, Clone)]
struct GroupState {
    applied: Option<BarrierLogId>,
    durable: Option<BarrierLogId>,
}

#[derive(Default)]
struct State {
    groups: FxHashMap<GroupId, GroupState>,
    flush_batches: u64,
    flush_failures: u64,
    pending_purges: usize,
}

#[derive(Debug, Clone, Copy, Default)]
pub struct BarrierStats {
    pub flush_batches: u64,
    pub flush_failures: u64,
    pub pending_purges: usize,
    pub max_lag: u64,
}

struct Shared {
    db: Arc<DataDB>,
    metrics: Arc<MetricsRegistry>,
    flush_lock: Mutex<()>,
    state: Mutex<State>,
    fail_next_data_flush: AtomicBool,
    fail_next_meta_flush: AtomicBool,
}

struct Inner {
    shared: Arc<Shared>,
    enabled: bool,
    tx: Option<UnboundedSender<BarrierCmd>>,
    worker: Mutex<Option<JoinHandle<()>>>,
}

impl Drop for Inner {
    fn drop(&mut self) {
        let _ = self.tx.take();
        if let Some(h) = self.worker.lock().take() {
            let _ = h.join();
        }
    }
}

/// Asynchronous coalescing persistence barrier for `disable_data_wal = true` mode.
/// Strict ordering invariant:
///   1. Flush all 4 business data CFs (`cf_payload`, `cf_meta`, `cf_ready_idx`, `cf_lease_idx`).
///   2. Write monotonic `DurableAppliedMeta` into `cf_raft_meta` and flush `cf_raft_meta`.
///   3. Only AFTER step 2 succeeds, acknowledge purge so `NodeSharedWal` can unlink segments.
#[derive(Clone)]
pub struct DurableApplyBarrier {
    inner: Arc<Inner>,
}

impl DurableApplyBarrier {
    pub fn new(db: Arc<DataDB>, metrics: Arc<MetricsRegistry>, enabled: bool) -> Self {
        let shared = Arc::new(Shared {
            db,
            metrics,
            flush_lock: Mutex::new(()),
            state: Mutex::new(State::default()),
            fail_next_data_flush: AtomicBool::new(false),
            fail_next_meta_flush: AtomicBool::new(false),
        });
        let (tx, worker) = if enabled {
            let (tx, rx) = unbounded_channel();
            let ws = Arc::clone(&shared);
            let handle = thread::Builder::new()
                .name("aihauler-durable-barrier".into())
                .spawn(move || run_worker(ws, rx))
                .ok();
            match handle {
                Some(h) => (Some(tx), Some(h)),
                None => (None, None),
            }
        } else {
            (None, None)
        };
        Self {
            inner: Arc::new(Inner {
                shared,
                enabled,
                tx,
                worker: Mutex::new(worker),
            }),
        }
    }

    pub fn is_enabled(&self) -> bool {
        self.inner.enabled
    }

    pub fn note_applied(&self, group_id: GroupId, applied: BarrierLogId) {
        let mut st = self.inner.shared.state.lock();
        let g = st.groups.entry(group_id).or_default();
        if g.applied.is_none_or(|cur| applied >= cur) {
            g.applied = Some(applied);
        }
        let max_lag = compute_max_lag(&st.groups);
        self.inner.shared.metrics.raft_applied_durable_lag.store(max_lag, Ordering::Relaxed);
    }

    pub fn restore_durable(&self, group_id: GroupId, durable: BarrierLogId) {
        let mut st = self.inner.shared.state.lock();
        let g = st.groups.entry(group_id).or_default();
        g.durable = Some(durable);
        g.applied = Some(g.applied.map_or(durable, |a| a.max(durable)));
    }

    pub fn durable_of(&self, group_id: GroupId) -> Option<BarrierLogId> {
        self.inner
            .shared
            .state
            .lock()
            .groups
            .get(&group_id)
            .and_then(|g| g.durable)
    }

    pub fn load_persisted_durable(db: &DataDB, group_id: GroupId) -> Result<Option<BarrierLogId>> {
        let Some(raw) = db.read_raft_meta(group_id, RAFT_META_TAG_DURABLE)? else {
            return Ok(None);
        };
        postcard::from_bytes(&raw)
            .map(Some)
            .map_err(|e| Error::Storage(format!("decode durable meta: {e}")))
    }

    /// Non-blocking enqueue for `RaftCore` log purge gating.
    pub fn enqueue_purge(&self, group_id: GroupId, upto_index: u64) -> oneshot::Receiver<Result<()>> {
        let (tx, rx) = oneshot::channel();
        if !self.inner.enabled {
            let _ = tx.send(Ok(()));
            return rx;
        }
        let Some(sender) = &self.inner.tx else {
            let _ = tx.send(Err(Error::Unavailable("barrier worker unavailable".into())));
            return rx;
        };
        self.inner.shared.state.lock().pending_purges += 1;
        if sender.send(BarrierCmd::Purge { group_id, upto_index, done: tx }).is_err() {
            let mut st = self.inner.shared.state.lock();
            st.pending_purges = st.pending_purges.saturating_sub(1);
        }
        rx
    }

    /// Synchronous barrier used for snapshot installation, shutdown, and crash-matrix tests.
    pub fn flush_all_sync(&self) -> Result<()> {
        if !self.inner.enabled {
            return self.inner.shared.db.flush_all_cfs();
        }
        perform_flush_cycle(&self.inner.shared, &[])
    }

    pub fn flush_group_sync(&self, group_id: GroupId) -> Result<()> {
        if !self.inner.enabled {
            return Ok(());
        }
        let (tx, rx) = oneshot::channel();
        if let Some(sender) = &self.inner.tx
            && sender.send(BarrierCmd::SyncFlush { group_id, done: tx }).is_ok()
        {
            return rx
                .blocking_recv()
                .unwrap_or_else(|_| Err(Error::Unavailable("barrier closed".into())));
        }
        perform_flush_cycle(&self.inner.shared, &[group_id])
    }

    pub fn stats(&self) -> BarrierStats {
        let st = self.inner.shared.state.lock();
        BarrierStats {
            flush_batches: st.flush_batches,
            flush_failures: st.flush_failures,
            pending_purges: st.pending_purges,
            max_lag: compute_max_lag(&st.groups),
        }
    }

    /// Fault-injection hooks for verifying crash safety invariants.
    pub fn inject_fail_next_data_flush(&self) {
        self.inner.shared.fail_next_data_flush.store(true, Ordering::SeqCst);
    }

    pub fn inject_fail_next_meta_flush(&self) {
        self.inner.shared.fail_next_meta_flush.store(true, Ordering::SeqCst);
    }
}

fn compute_max_lag(groups: &FxHashMap<GroupId, GroupState>) -> u64 {
    groups
        .values()
        .map(|g| {
            let a = g.applied.map_or(0, |x| x.index);
            let d = g.durable.map_or(0, |x| x.index);
            a.saturating_sub(d)
        })
        .max()
        .unwrap_or(0)
}

fn run_worker(shared: Arc<Shared>, mut rx: UnboundedReceiver<BarrierCmd>) {
    while let Some(first) = rx.blocking_recv() {
        let mut batch = vec![first];
        thread::sleep(COALESCE_WINDOW);
        while let Ok(cmd) = rx.try_recv() {
            batch.push(cmd);
        }
        let target_groups: Vec<GroupId> = batch
            .iter()
            .map(|c| match c {
                BarrierCmd::Purge { group_id, .. } | BarrierCmd::SyncFlush { group_id, .. } => *group_id,
            })
            .collect();

        let res = perform_flush_cycle(&shared, &target_groups);
        let mut st = shared.state.lock();
        for cmd in batch {
            match cmd {
                BarrierCmd::Purge { group_id, upto_index, done } => {
                    st.pending_purges = st.pending_purges.saturating_sub(1);
                    let r = match &res {
                        Ok(()) => {
                            let d = st.groups.get(&group_id).and_then(|g| g.durable).map_or(0, |x| x.index);
                            if d >= upto_index {
                                Ok(())
                            } else {
                                Err(Error::Unavailable(format!(
                                    "group {group_id} durable={d} < purge_upto={upto_index}"
                                )))
                            }
                        }
                        Err(e) => Err(Error::Storage(e.to_string())),
                    };
                    let _ = done.send(r);
                }
                BarrierCmd::SyncFlush { done, .. } => {
                    let r = res.as_ref().map(|_| ()).map_err(|e| Error::Storage(e.to_string()));
                    let _ = done.send(r);
                }
            }
        }
    }
}

fn perform_flush_cycle(shared: &Shared, _targets: &[GroupId]) -> Result<()> {
    let _guard = shared.flush_lock.lock();
    let snapshot: Vec<(GroupId, BarrierLogId)> = {
        let st = shared.state.lock();
        st.groups
            .iter()
            .filter_map(|(&gid, g)| {
                let a = g.applied?;
                if g.durable.is_none_or(|d| a > d) {
                    Some((gid, a))
                } else {
                    None
                }
            })
            .collect()
    };
    if snapshot.is_empty() {
        return Ok(());
    }

    // Step 1: Flush all 4 business data CFs BEFORE persisting durable watermark!
    if shared.fail_next_data_flush.swap(false, Ordering::SeqCst) {
        record_failure(shared);
        return Err(Error::Storage("injected data CF flush failure".into()));
    }
    if let Err(e) = shared.db.flush_data_cfs() {
        record_failure(shared);
        return Err(e);
    }

    // Step 2: Persist monotonic `DurableAppliedMeta` and flush `cf_raft_meta`.
    let mut entries = Vec::with_capacity(snapshot.len());
    for &(gid, log_id) in &snapshot {
        let bytes = postcard::to_stdvec(&log_id)
            .map_err(|e| Error::Storage(format!("encode durable meta: {e}")))?;
        entries.push((gid, RAFT_META_TAG_DURABLE, bytes));
    }
    if let Err(e) = shared.db.write_raft_meta_batch(&entries) {
        record_failure(shared);
        return Err(e);
    }
    if shared.fail_next_meta_flush.swap(false, Ordering::SeqCst) {
        record_failure(shared);
        return Err(Error::Storage("injected raft_meta CF flush failure".into()));
    }
    if let Err(e) = shared.db.flush_raft_meta_cf() {
        record_failure(shared);
        return Err(e);
    }

    // Step 3: Advance in-memory durable watermarks monotonically.
    let mut st = shared.state.lock();
    st.flush_batches += 1;
    for (gid, log_id) in snapshot {
        let g = st.groups.entry(gid).or_default();
        if g.durable.is_none_or(|cur| log_id > cur) {
            g.durable = Some(log_id);
        }
    }
    let lag = compute_max_lag(&st.groups);
    shared.metrics.raft_applied_durable_lag.store(lag, Ordering::Relaxed);
    Ok(())
}

fn record_failure(shared: &Shared) {
    shared.state.lock().flush_failures += 1;
    shared.metrics.raft_durable_flush_failures_total.fetch_add(1, Ordering::Relaxed);
}
