use crate::codec::{CfId, MsgStatus, QueueKind, encode_time_bound};
use crate::common::{MetricsRegistry, Result};
use crate::storage::data_db::DataDB;

/// Outcome of SST-gated `EpochRangeGC` on a single index plane.
#[derive(Debug, Clone, Default)]
pub struct RangeGcOutcome {
    pub files_unloaded: usize,
    pub range_tombstone: Option<(CfId, Vec<u8>, Vec<u8>)>,
}

/// Target shard/plane slice for SST-gated `EpochRangeGC`.
#[derive(Debug, Clone, Copy)]
pub struct RangeGcTarget {
    pub cf: CfId,
    pub app_hash: u64,
    pub kind: QueueKind,
    pub status: MsgStatus,
    pub part: u8,
    pub safe_cursor_ms: i64,
}

/// SST-gated epoch garbage collection:
/// NEVER writes `delete_range_cf` into an unflushed MemTable (prevents
/// `FragmentedRangeTombstones` bloat in `DBIterator::open`). Only unloads
/// fully-covered L1+ SSTables and emits a coarse range tombstone once SSTs exist.
pub fn maybe_run_epoch_gc(
    db: &DataDB,
    metrics: &MetricsRegistry,
    target: RangeGcTarget,
) -> Result<RangeGcOutcome> {
    if target.safe_cursor_ms <= 0 || !db.cf_has_sst(target.cf) {
        return Ok(RangeGcOutcome::default());
    }
    let gc_lo = encode_time_bound(target.app_hash, target.kind, target.status, target.part, 0);
    let gc_hi = encode_time_bound(
        target.app_hash,
        target.kind,
        target.status,
        target.part,
        target.safe_cursor_ms,
    );
    let files_unloaded = db.delete_files_in_range_cf(target.cf, &gc_lo, &gc_hi)?;
    metrics.range_gc_runs_total.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    if files_unloaded > 0 {
        match target.cf {
            CfId::ReadyIdx => {
                metrics
                    .ready_sst_unloaded_total
                    .fetch_add(files_unloaded as u64, std::sync::atomic::Ordering::Relaxed);
            }
            CfId::LeaseIdx => {
                metrics
                    .lease_sst_unloaded_total
                    .fetch_add(files_unloaded as u64, std::sync::atomic::Ordering::Relaxed);
            }
            _ => {}
        }
    }
    Ok(RangeGcOutcome {
        files_unloaded,
        range_tombstone: Some((target.cf, gc_lo, gc_hi)),
    })
}
