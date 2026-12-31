use std::collections::BTreeMap;
use std::fmt::Write;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use parking_lot::RwLock;

/// Centralized atomic counters and Prometheus exporter implementing all 7 required P1 metrics.
#[derive(Default)]
pub struct MetricsRegistry {
    pub enqueued_total: AtomicU64,
    pub dedup_skipped_total: AtomicU64,
    pub received_total: AtomicU64,
    pub deleted_total: AtomicU64,
    pub reconsumed_total: AtomicU64,
    pub dead_lettered_total: AtomicU64,
    pub fenced_rejects_total: AtomicU64,
    pub tx_created_total: AtomicU64,
    pub tx_timed_out_total: AtomicU64,
    pub tx_deleted_total: AtomicU64,
    pub ready_sst_unloaded_total: AtomicU64,
    pub lease_sst_unloaded_total: AtomicU64,
    pub range_gc_runs_total: AtomicU64,

    // Storage & cluster P1 health gauges/counters
    pub raft_durable_flush_failures_total: AtomicU64,
    pub raft_applied_durable_lag: AtomicU64,
    pub aidb_background_error: AtomicBool,
    pub aidb_write_stall_micros_total: AtomicU64,
    pub aidb_sst_bytes: AtomicU64,
    pub aidb_memtable_bytes: AtomicU64,
    pub wal_written_bytes_total: AtomicU64,
    pub wal_sync_count_total: AtomicU64,

    dead_letter_depth: RwLock<BTreeMap<String, i64>>,
    ready_lag_seconds: RwLock<BTreeMap<String, f64>>,
}

impl MetricsRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn add_dead_letter_depth(&self, app_id: &str, delta: i64) {
        let mut map = self.dead_letter_depth.write();
        let entry = map.entry(app_id.to_string()).or_insert(0);
        *entry = (*entry + delta).max(0);
    }

    pub fn set_ready_lag_seconds(&self, app_id: &str, lag_sec: f64) {
        let mut map = self.ready_lag_seconds.write();
        map.insert(app_id.to_string(), lag_sec.max(0.0));
    }

    pub fn render_prometheus(&self) -> String {
        let mut out = String::with_capacity(2048);
        let _ = writeln!(
            out,
            "# HELP aihauler_raft_durable_flush_failures_total DurableApplyBarrier flush failures\n\
             # TYPE aihauler_raft_durable_flush_failures_total counter\n\
             aihauler_raft_durable_flush_failures_total {}",
            self.raft_durable_flush_failures_total.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            out,
            "# HELP aihauler_raft_applied_durable_lag Max applied - durable_applied index lag\n\
             # TYPE aihauler_raft_applied_durable_lag gauge\n\
             aihauler_raft_applied_durable_lag {}",
            self.raft_applied_durable_lag.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            out,
            "# HELP aihauler_aidb_background_error Whether AiDb entered read-only background error state\n\
             # TYPE aihauler_aidb_background_error gauge\n\
             aihauler_aidb_background_error {}",
            if self.aidb_background_error.load(Ordering::Relaxed) { 1 } else { 0 }
        );
        let _ = writeln!(
            out,
            "# HELP aihauler_aidb_write_stall_micros_total Cumulative AiDb write stall latency microseconds\n\
             # TYPE aihauler_aidb_write_stall_micros_total counter\n\
             aihauler_aidb_write_stall_micros_total {}",
            self.aidb_write_stall_micros_total.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            out,
            "# HELP aihauler_fenced_rejects_total Optimistic dc lease fence rejections\n\
             # TYPE aihauler_fenced_rejects_total counter\n\
             aihauler_fenced_rejects_total {}",
            self.fenced_rejects_total.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            out,
            "# HELP aihauler_dead_letter_depth Current dead-letter queue depth by app_id\n\
             # TYPE aihauler_dead_letter_depth gauge"
        );
        let dlq = self.dead_letter_depth.read();
        if dlq.is_empty() {
            let _ = writeln!(out, "aihauler_dead_letter_depth{{app_id=\"_none\"}} 0");
        } else {
            for (app, depth) in dlq.iter() {
                let escaped = escape_label(app);
                let _ = writeln!(out, "aihauler_dead_letter_depth{{app_id=\"{escaped}\"}} {depth}");
            }
        }
        drop(dlq);

        let _ = writeln!(
            out,
            "# HELP aihauler_ready_lag_seconds Oldest ready message age in seconds by app_id\n\
             # TYPE aihauler_ready_lag_seconds gauge"
        );
        let lags = self.ready_lag_seconds.read();
        if lags.is_empty() {
            let _ = writeln!(out, "aihauler_ready_lag_seconds{{app_id=\"_none\"}} 0");
        } else {
            for (app, lag) in lags.iter() {
                let escaped = escape_label(app);
                let _ = writeln!(out, "aihauler_ready_lag_seconds{{app_id=\"{escaped}\"}} {lag:.3}");
            }
        }
        drop(lags);

        let _ = writeln!(
            out,
            "aihauler_enqueued_total {}\n\
             aihauler_received_total {}\n\
             aihauler_deleted_total {}\n\
             aihauler_reconsumed_total {}\n\
             aihauler_dead_lettered_total {}\n\
             aihauler_tx_created_total {}\n\
             aihauler_tx_timed_out_total {}\n\
             aihauler_tx_deleted_total {}\n\
             aihauler_ready_sst_unloaded_total {}\n\
             aihauler_lease_sst_unloaded_total {}\n\
             aihauler_range_gc_runs_total {}\n\
             aihauler_aidb_sst_bytes {}\n\
             aihauler_aidb_memtable_bytes {}\n\
             aihauler_wal_written_bytes_total {}\n\
             aihauler_wal_sync_count_total {}",
            self.enqueued_total.load(Ordering::Relaxed),
            self.received_total.load(Ordering::Relaxed),
            self.deleted_total.load(Ordering::Relaxed),
            self.reconsumed_total.load(Ordering::Relaxed),
            self.dead_lettered_total.load(Ordering::Relaxed),
            self.tx_created_total.load(Ordering::Relaxed),
            self.tx_timed_out_total.load(Ordering::Relaxed),
            self.tx_deleted_total.load(Ordering::Relaxed),
            self.ready_sst_unloaded_total.load(Ordering::Relaxed),
            self.lease_sst_unloaded_total.load(Ordering::Relaxed),
            self.range_gc_runs_total.load(Ordering::Relaxed),
            self.aidb_sst_bytes.load(Ordering::Relaxed),
            self.aidb_memtable_bytes.load(Ordering::Relaxed),
            self.wal_written_bytes_total.load(Ordering::Relaxed),
            self.wal_sync_count_total.load(Ordering::Relaxed),
        );
        out
    }
}

fn escape_label(s: &str) -> String {
    s.replace('\\', "\\\\").replace('"', "\\\"")
}
