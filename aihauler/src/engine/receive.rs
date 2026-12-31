use std::sync::atomic::Ordering;

use aidb::ReadOptions;
use bytes::Bytes;

use crate::codec::{
    CfId, IdxPlane, MetaRecord, MsgStatus, QueueKind, StorageBatch, decode_payload,
    decode_time_key, encode_entity_key, encode_time_bound, encode_time_key,
    encode_time_prefix_upper,
};
use crate::common::{MAX_RECEIVE_COUNT, Result, fnv1a_64};
use crate::engine::QueueEngine;
use crate::engine::state::{NotifyKey, PlannedOp, ReceivedItem, ShardId, ShardState};

/// Outcome of a non-blocking receive scan across shards.
#[derive(Debug, Default)]
pub struct ReceiveScanOutcome {
    pub items: Vec<ReceivedItem>,
    pub earliest_future_ms: Option<i64>,
}

type DueItem = (IdxPlane, Vec<u8>, i64, String);

impl QueueEngine {
    /// Standalone non-blocking receive across all shards for `(app_id, kind, status)`.
    /// For `(Msg, Normal)`: scans due leases/retries in `cf_lease_idx` first (short-circuited
    /// in memory when empty), then fills remaining quota from monotonic `cf_ready_idx`.
    pub fn receive_once(
        &self,
        app_id: &str,
        kind: QueueKind,
        status: MsgStatus,
        max_count: usize,
    ) -> Result<ReceiveScanOutcome> {
        let limit = max_count.min(MAX_RECEIVE_COUNT);
        if limit == 0 {
            return Ok(ReceiveScanOutcome::default());
        }
        let app_hash = fnv1a_64(app_id.as_bytes());
        let part_count = self.config.part_count as usize;
        let start = self.rr_cursor.fetch_add(1, Ordering::Relaxed) % part_count;
        let mut out = Vec::with_capacity(limit.min(64));
        let mut earliest_future_ms: Option<i64> = None;
        let mut notify_keys = Vec::new();
        let mut gc_targets = Vec::new();

        for offset in 0..part_count {
            if out.len() >= limit {
                break;
            }
            let part = ((start + offset) % part_count) as u8;
            let sid = ShardId { app_hash, kind, part };
            let remaining = limit - out.len();
            let (planned, next_future) =
                self.plan_receive_shard(app_id, sid, status, remaining)?;
            if let Some(ts) = next_future {
                earliest_future_ms = Some(match earliest_future_ms {
                    Some(cur) => cur.min(ts),
                    None => ts,
                });
            }
            if !planned.batch.is_empty() {
                self.db.apply_batch(&planned.batch)?;
                gc_targets.extend(planned.range_gc_targets);
                notify_keys.extend(planned.notify_keys);
            }
            out.extend(planned.output);
        }

        if !out.is_empty() {
            match kind {
                QueueKind::Msg => {
                    self.metrics
                        .received_total
                        .fetch_add(out.len() as u64, Ordering::Relaxed);
                }
                QueueKind::Trans => {
                    self.metrics
                        .tx_timed_out_total
                        .fetch_add(out.len() as u64, Ordering::Relaxed);
                }
            }
        }
        self.run_post_gc(&gc_targets);
        self.fire_notify(&notify_keys);

        Ok(ReceiveScanOutcome { items: out, earliest_future_ms })
    }

    /// Plan a deterministic receive + visibility-lease transition for a single shard.
    pub fn plan_receive_shard(
        &self,
        app_id: &str,
        sid: ShardId,
        status: MsgStatus,
        limit: usize,
    ) -> Result<(PlannedOp<Vec<ReceivedItem>>, Option<i64>)> {
        let shard = self.shard_mutex(sid);
        let mut st = shard.lock();
        let now_ms = self.clock.monotonic_ms(st.last_assigned_ms);
        st.last_assigned_ms = now_ms;

        let mut picked: Vec<(IdxPlane, Vec<u8>, i64, String)> = Vec::with_capacity(limit.min(64));
        let mut earliest_future_ms: Option<i64> = None;

        // Always scan `cf_lease_idx` first (captures retries, delays, leases, dead, trans).
        let (lease_due, lease_next) =
            self.scan_plane_due(&mut st, sid, IdxPlane::Lease, status, now_ms, limit)?;
        if let Some(ts) = lease_next {
            earliest_future_ms = Some(ts);
        }
        picked.extend(lease_due);

        // For Normal messages, fill remaining quota from strictly monotonic `cf_ready_idx`.
        if sid.kind == QueueKind::Msg && status == MsgStatus::Normal && picked.len() < limit {
            let rem = limit - picked.len();
            let (ready_due, ready_next) =
                self.scan_plane_due(&mut st, sid, IdxPlane::Ready, status, now_ms, rem)?;
            if let Some(ts) = ready_next {
                earliest_future_ms = Some(match earliest_future_ms {
                    Some(cur) => cur.min(ts),
                    None => ts,
                });
            }
            picked.extend(ready_due);
        }

        if picked.is_empty() {
            return Ok((
                PlannedOp {
                    batch: StorageBatch::default(),
                    output: Vec::new(),
                    notify_keys: Vec::new(),
                    range_gc_targets: Vec::new(),
                },
                earliest_future_ms,
            ));
        }

        let entity_keys: Vec<Vec<u8>> = picked
            .iter()
            .map(|(_, _, _, k)| encode_entity_key(sid.app_hash, sid.kind, k))
            .collect();
        let entity_refs: Vec<&[u8]> = entity_keys.iter().map(Vec::as_slice).collect();
        let metas = self.db.multi_get_cf(CfId::Meta, &entity_refs)?;
        let payloads = self.db.multi_get_cf(CfId::Payload, &entity_refs)?;

        let lease_ms = match sid.kind {
            QueueKind::Msg => self.config.hidden_after_receive_ms,
            QueueKind::Trans => self.config.tx_timeout_after_receive_ms,
        };
        let hide_until_ms = now_ms.saturating_add(lease_ms);
        let max_dc = 1u32.saturating_add(self.config.max_normal_redelivery_count);

        let mut wb = StorageBatch::with_capacity(picked.len() * 3 + 2);
        let mut out = Vec::with_capacity(picked.len());
        let mut moved_to_dead = false;
        let mut touched_ready = false;
        let mut touched_lease = false;
        let mut oldest_picked_ts: Option<i64> = None;

        for (i, (src_plane, old_time_key, ts_ms, msg_key)) in picked.into_iter().enumerate() {
            wb.delete(CfId::from_plane(src_plane), old_time_key);
            st.cursor_mut(src_plane, status).tombstone_ops += 1;
            match src_plane {
                IdxPlane::Ready => touched_ready = true,
                IdxPlane::Lease => touched_lease = true,
            }

            let Some(meta_raw) = &metas[i] else { continue };
            let Some(mut meta) = MetaRecord::decode(meta_raw) else { continue };
            let Some(payload_raw) = &payloads[i] else { continue };
            let Some((trace, body)) = decode_payload(payload_raw) else { continue };

            if meta.status != status || meta.ready_at_ms != ts_ms || meta.idx_plane != src_plane {
                continue;
            }
            oldest_picked_ts = Some(oldest_picked_ts.map_or(ts_ms, |o| o.min(ts_ms)));

            let new_dc = meta.delivery_count.saturating_add(1);
            // Per-item `item_next_status`: NEVER mutates outer `status` (fixes TL.Hauler Bug #1 & #2).
            let item_next_status = if sid.kind == QueueKind::Msg
                && status == MsgStatus::Normal
                && self.config.max_normal_redelivery_count > 0
                && new_dc >= max_dc
            {
                moved_to_dead = true;
                self.metrics.dead_lettered_total.fetch_add(1, Ordering::Relaxed);
                self.metrics.add_dead_letter_depth(app_id, 1);
                MsgStatus::Dead
            } else {
                status
            };

            meta.status = item_next_status;
            meta.delivery_count = new_dc;
            meta.ready_at_ms = hide_until_ms;
            meta.idx_plane = IdxPlane::Lease;

            // `cf_payload` is NEVER rewritten during Receive (zero payload write amplification).
            wb.put(CfId::Meta, entity_keys[i].clone(), meta.encode().to_vec());
            let new_time_key = encode_time_key(
                sid.app_hash,
                sid.kind,
                item_next_status,
                sid.part,
                hide_until_ms,
                &msg_key,
            );
            wb.put(CfId::LeaseIdx, new_time_key, Vec::new());
            st.cursor_mut(IdxPlane::Lease, item_next_status).on_insert(hide_until_ms);

            out.push(ReceivedItem {
                app_id: app_id.to_string(),
                msg_key,
                msg_data: body.to_vec(),
                status,
                delivery_count: new_dc,
                part_index: sid.part,
                trace_context: trace.to_vec(),
            });
        }

        if let Some(oldest) = oldest_picked_ts {
            let lag_sec = ((now_ms - oldest).max(0) as f64) / 1000.0;
            self.metrics.set_ready_lag_seconds(app_id, lag_sec);
        }

        let mut gc_targets = Vec::new();
        if touched_ready {
            self.maybe_emit_range_gc(&mut st, sid, IdxPlane::Ready, status, &mut wb, &mut gc_targets);
        }
        if touched_lease {
            self.maybe_emit_range_gc(&mut st, sid, IdxPlane::Lease, status, &mut wb, &mut gc_targets);
        }

        let mut notify_keys = Vec::new();
        if moved_to_dead {
            notify_keys.push(NotifyKey {
                app_hash: sid.app_hash,
                kind: sid.kind,
                status: MsgStatus::Dead,
            });
        }

        Ok((
            PlannedOp { batch: wb, output: out, notify_keys, range_gc_targets: gc_targets },
            earliest_future_ms,
        ))
    }

    fn scan_plane_due(
        &self,
        st: &mut ShardState,
        sid: ShardId,
        plane: IdxPlane,
        status: MsgStatus,
        now_ms: i64,
        limit: usize,
    ) -> Result<(Vec<DueItem>, Option<i64>)> {
        if let Some(skip_hint) = st.cursor(plane, status).can_skip(now_ms) {
            return Ok((Vec::new(), skip_hint));
        }

        let lower = encode_time_bound(
            sid.app_hash,
            sid.kind,
            status,
            sid.part,
            st.cursor(plane, status).safe_cursor_ms,
        );
        let upper = encode_time_prefix_upper(sid.app_hash, sid.kind, status, sid.part);
        let read_opts = ReadOptions {
            fill_cache: true,
            verify_checksums: true,
            iterate_lower_bound: Some(Bytes::from(lower)),
            iterate_upper_bound: Some(Bytes::from(upper)),
        };

        let mut due = Vec::with_capacity(limit.min(64));
        let mut next_future: Option<i64> = None;
        let mut exhausted_due = true;
        let mut last_ts_popped = 0i64;

        {
            let mut iter = self.db.iter_cf(CfId::from_plane(plane), read_opts)?;
            iter.seek_to_first();
            while iter.valid() {
                let raw_key = iter.key();
                if let Some((ts_ms, msg_key)) = decode_time_key(raw_key) {
                    if ts_ms > now_ms {
                        next_future = Some(ts_ms);
                        break;
                    }
                    if due.len() >= limit {
                        exhausted_due = false;
                        next_future = Some(ts_ms);
                        break;
                    }
                    last_ts_popped = ts_ms;
                    due.push((plane, raw_key.to_vec(), ts_ms, msg_key.to_string()));
                }
                iter.next();
            }
            iter.status()?;
        }

        let cur = st.cursor_mut(plane, status);
        cur.initialized = true;
        if exhausted_due {
            cur.safe_cursor_ms = cur.safe_cursor_ms.max(now_ms.saturating_add(1));
            cur.min_ready_hint_ms = next_future;
        } else {
            cur.safe_cursor_ms = cur.safe_cursor_ms.max(last_ts_popped);
            cur.min_ready_hint_ms = next_future;
        }
        Ok((due, next_future))
    }
}
