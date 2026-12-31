use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use parking_lot::RwLock;
use rustc_hash::FxHashMap;
use tokio::sync::Notify;

use crate::engine::NotifyKey;

#[derive(Default)]
struct WaitSlot {
    seq: AtomicU64,
    notify: Notify,
}

impl WaitSlot {
    fn new() -> Self {
        Self {
            seq: AtomicU64::new(0),
            notify: Notify::new(),
        }
    }
}

/// Async event-driven long-poll notification hub preventing missed wakeups via monotonic seq.
#[derive(Default)]
pub struct LongPollHub {
    slots: RwLock<FxHashMap<NotifyKey, Arc<WaitSlot>>>,
    global: Arc<WaitSlot>,
}

impl LongPollHub {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            slots: RwLock::new(FxHashMap::default()),
            global: Arc::new(WaitSlot::new()),
        })
    }

    fn slot(&self, key: NotifyKey) -> Arc<WaitSlot> {
        if let Some(s) = self.slots.read().get(&key) {
            return Arc::clone(s);
        }
        let mut w = self.slots.write();
        Arc::clone(w.entry(key).or_insert_with(|| Arc::new(WaitSlot::new())))
    }

    pub fn snapshot_seq(&self, key: NotifyKey) -> (u64, u64) {
        let s = self.slot(key);
        (
            s.seq.load(Ordering::Acquire),
            self.global.seq.load(Ordering::Acquire),
        )
    }

    /// Notify specific keys, or wake all waiters when `keys` is empty (e.g. replicated apply).
    pub fn notify(&self, keys: &[NotifyKey]) {
        if keys.is_empty() {
            self.global.seq.fetch_add(1, Ordering::AcqRel);
            self.global.notify.notify_waiters();
            return;
        }
        for &k in keys {
            let s = self.slot(k);
            s.seq.fetch_add(1, Ordering::AcqRel);
            s.notify.notify_waiters();
        }
    }

    pub async fn wait_for_change(&self, key: NotifyKey, seen: (u64, u64), timeout: Duration) {
        let s = self.slot(key);
        let fut_s = s.notify.notified();
        let fut_g = self.global.notify.notified();
        if s.seq.load(Ordering::Acquire) != seen.0
            || self.global.seq.load(Ordering::Acquire) != seen.1
        {
            return;
        }
        tokio::select! {
            _ = fut_s => {}
            _ = fut_g => {}
            _ = tokio::time::sleep(timeout) => {}
        }
    }

    pub fn wake_all(&self) {
        self.global.seq.fetch_add(1, Ordering::AcqRel);
        self.global.notify.notify_waiters();
        for s in self.slots.read().values() {
            s.seq.fetch_add(1, Ordering::AcqRel);
            s.notify.notify_waiters();
        }
    }
}
