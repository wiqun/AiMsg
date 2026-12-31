use std::sync::atomic::{AtomicI64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

/// Monotonic-safe clock supporting virtual offset injection for deterministic tests.
#[derive(Debug, Default)]
pub struct Clock {
    offset_ms: AtomicI64,
}

impl Clock {
    pub fn new() -> Self {
        Self::default()
    }

    #[inline]
    pub fn now_ms(&self) -> i64 {
        let wall = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as i64;
        wall.saturating_add(self.offset_ms.load(Ordering::Relaxed))
    }

    /// Guard against NTP backward jumps within a shard.
    #[inline]
    pub fn monotonic_ms(&self, last_assigned_ms: i64) -> i64 {
        self.now_ms().max(last_assigned_ms)
    }

    pub fn advance_ms(&self, delta_ms: i64) -> i64 {
        self.offset_ms.fetch_add(delta_ms, Ordering::SeqCst) + delta_ms
    }

    pub fn reset(&self) {
        self.offset_ms.store(0, Ordering::SeqCst);
    }
}
