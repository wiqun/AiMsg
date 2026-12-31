use crate::codec::{IdxPlane, MsgStatus, QueueKind};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ShardId {
    pub app_hash: u64,
    pub kind: QueueKind,
    pub part: u8,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct NotifyKey {
    pub app_hash: u64,
    pub kind: QueueKind,
    pub status: MsgStatus,
}

/// Per-`(QueueShard, IdxPlane, MsgStatus)` monotonic safe cursor & tombstone counter.
///
/// Invariant I-GC-1: NO live key exists in `[0, safe_cursor_ms)`.
#[derive(Debug, Default)]
pub struct PlaneCursor {
    pub initialized: bool,
    pub safe_cursor_ms: i64,
    pub min_ready_hint_ms: Option<i64>,
    pub tombstone_ops: u64,
}

impl PlaneCursor {
    #[inline]
    pub fn on_insert(&mut self, ready_at_ms: i64) {
        if self.safe_cursor_ms > ready_at_ms {
            self.safe_cursor_ms = ready_at_ms;
        }
        self.min_ready_hint_ms = Some(match self.min_ready_hint_ms {
            Some(cur) => cur.min(ready_at_ms),
            None => ready_at_ms,
        });
    }

    #[inline]
    pub fn can_skip(&self, now_ms: i64) -> Option<Option<i64>> {
        if !self.initialized {
            return None;
        }
        match self.min_ready_hint_ms {
            None => Some(None),
            Some(hint) if hint > now_ms => Some(Some(hint)),
            _ => None,
        }
    }

    #[inline]
    pub fn reset(&mut self) {
        *self = Self::default();
    }
}

/// Shard-local mutable state guarded by a striped per-shard mutex.
#[derive(Debug, Default)]
pub struct ShardState {
    /// `[plane_idx: 0=Ready, 1=Lease][status_idx: 0=unused, 1=Normal, 2=Dead, 3=Trans]`
    pub cursors: [[PlaneCursor; 4]; 2],
    pub last_assigned_ms: i64,
}

impl ShardState {
    #[inline]
    pub fn cursor_mut(&mut self, plane: IdxPlane, status: MsgStatus) -> &mut PlaneCursor {
        let p = (plane as usize).saturating_sub(1).min(1);
        let s = (status as usize).min(3);
        &mut self.cursors[p][s]
    }

    #[inline]
    pub fn cursor(&self, plane: IdxPlane, status: MsgStatus) -> &PlaneCursor {
        let p = (plane as usize).saturating_sub(1).min(1);
        let s = (status as usize).min(3);
        &self.cursors[p][s]
    }

    pub fn reset_all(&mut self) {
        for plane in &mut self.cursors {
            for cur in plane {
                cur.reset();
            }
        }
    }
}

/// Input/output DTOs for `QueueEngine`.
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
    /// `1` = rescheduled, `0` = not found, `-1` = fenced by newer consumer
    pub code: i32,
    pub next_status: MsgStatus,
    pub next_ready_at_ms: i64,
}

/// Result of planning a deterministic queue write (replicated as `StorageBatch` in cluster mode).
#[derive(Debug, Clone)]
pub struct PlannedOp<T> {
    pub batch: crate::codec::StorageBatch,
    pub output: T,
    pub notify_keys: Vec<NotifyKey>,
    pub range_gc_targets: Vec<(crate::codec::CfId, Vec<u8>, Vec<u8>)>,
}
