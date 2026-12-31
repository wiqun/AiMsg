use std::sync::atomic::Ordering;

use rustc_hash::{FxHashMap, FxHashSet};

use crate::codec::{
    CfId, IdxPlane, MetaRecord, MsgStatus, QueueKind, StorageBatch, decode_payload,
    encode_entity_key, encode_payload, encode_time_key,
};
use crate::common::{Error, MAX_APP_ID_BYTES, MAX_MSG_DATA_BYTES, MAX_MSG_KEY_BYTES, MAX_TRACE_BYTES, Result, calc_part, fnv1a_64};
use crate::engine::QueueEngine;
use crate::engine::state::{
    DeleteMsgItem, NotifyKey, PlannedOp, ReceivedItem, ReconsumeResult, SendItem, ShardId,
};

impl QueueEngine {
    /// Standalone idempotent enqueue (`SendMessage`).
    /// `delay_ms == 0` inserts into `cf_ready_idx` (monotonic, zero L0 overlap);
    /// `delay_ms > 0` inserts into `cf_lease_idx`.
    pub fn send_message(&self, item: &SendItem) -> Result<bool> {
        let planned = self.plan_send_message(item)?;
        if !planned.batch.is_empty() {
            self.db.apply_batch(&planned.batch)?;
            self.fire_notify(&planned.notify_keys);
        }
        Ok(planned.output)
    }

    pub fn plan_send_message(&self, item: &SendItem) -> Result<PlannedOp<bool>> {
        Self::validate_send_item(item)?;
        let sid = self.shard_of(&item.to_app_id, QueueKind::Msg, &item.msg_key);
        let shard = self.shard_mutex(sid);
        let mut st = shard.lock();
        let entity_key = encode_entity_key(sid.app_hash, QueueKind::Msg, &item.msg_key);
        if self.db.key_exists_cf(CfId::Meta, &entity_key)? {
            self.metrics.dedup_skipped_total.fetch_add(1, Ordering::Relaxed);
            return Ok(PlannedOp {
                batch: StorageBatch::default(),
                output: false,
                notify_keys: Vec::new(),
                range_gc_targets: Vec::new(),
            });
        }

        let now_ms = self.clock.monotonic_ms(st.last_assigned_ms);
        st.last_assigned_ms = now_ms;
        let delay = item.delay_ms.max(0);
        let ready_at_ms = now_ms.saturating_add(delay);
        let idx_plane = if delay == 0 { IdxPlane::Ready } else { IdxPlane::Lease };
        let meta = MetaRecord {
            status: MsgStatus::Normal,
            delivery_count: 0,
            ready_at_ms,
            part: sid.part,
            idx_plane,
        };
        let payload_val = encode_payload(&item.trace_context, &item.msg_data);
        let time_key = encode_time_key(
            sid.app_hash,
            QueueKind::Msg,
            MsgStatus::Normal,
            sid.part,
            ready_at_ms,
            &item.msg_key,
        );

        let mut wb = StorageBatch::with_capacity(3);
        wb.put(CfId::Payload, entity_key.clone(), payload_val);
        wb.put(CfId::Meta, entity_key, meta.encode().to_vec());
        wb.put(CfId::from_plane(idx_plane), time_key, Vec::new());

        st.cursor_mut(idx_plane, MsgStatus::Normal).on_insert(ready_at_ms);
        self.metrics.enqueued_total.fetch_add(1, Ordering::Relaxed);

        Ok(PlannedOp {
            batch: wb,
            output: true,
            notify_keys: vec![NotifyKey {
                app_hash: sid.app_hash,
                kind: QueueKind::Msg,
                status: MsgStatus::Normal,
            }],
            range_gc_targets: Vec::new(),
        })
    }

    /// Standalone native atomic batch enqueue (`SendMessagesBatch`).
    pub fn send_messages_batch(&self, items: &[SendItem]) -> Result<Vec<bool>> {
        Self::validate_batch(items)?;
        if items.is_empty() {
            return Ok(Vec::new());
        }
        let mut results = vec![false; items.len()];
        let mut grouped: FxHashMap<ShardId, Vec<usize>> = FxHashMap::default();
        for (idx, item) in items.iter().enumerate() {
            grouped
                .entry(self.shard_of(&item.to_app_id, QueueKind::Msg, &item.msg_key))
                .or_default()
                .push(idx);
        }

        let mut notify_keys = Vec::new();
        for (sid, indices) in grouped {
            let planned = self.plan_send_shard_batch(sid, items, &indices)?;
            if !planned.batch.is_empty() {
                self.db.apply_batch(&planned.batch)?;
                for (pos, created) in planned.output.into_iter().enumerate() {
                    results[indices[pos]] = created;
                }
                notify_keys.extend(planned.notify_keys);
            }
        }
        self.fire_notify(&notify_keys);
        Ok(results)
    }

    /// Plan an atomic batch enqueue scoped strictly to a single `ShardId`.
    pub fn plan_send_shard_batch(
        &self,
        sid: ShardId,
        all_items: &[SendItem],
        indices: &[usize],
    ) -> Result<PlannedOp<Vec<bool>>> {
        let shard = self.shard_mutex(sid);
        let mut st = shard.lock();
        let entity_keys: Vec<Vec<u8>> = indices
            .iter()
            .map(|&i| encode_entity_key(sid.app_hash, QueueKind::Msg, &all_items[i].msg_key))
            .collect();
        let key_refs: Vec<&[u8]> = entity_keys.iter().map(Vec::as_slice).collect();
        let existing = self.db.multi_get_cf(CfId::Meta, &key_refs)?;

        let now_ms = self.clock.monotonic_ms(st.last_assigned_ms);
        st.last_assigned_ms = now_ms;
        let mut wb = StorageBatch::with_capacity(indices.len() * 3);
        let mut seen: FxHashSet<&str> = FxHashSet::with_capacity_and_hasher(indices.len(), Default::default());
        let mut created_flags = vec![false; indices.len()];
        let mut created_count = 0u64;

        for (pos, &idx) in indices.iter().enumerate() {
            let item = &all_items[idx];
            if existing[pos].is_some() || !seen.insert(item.msg_key.as_str()) {
                self.metrics.dedup_skipped_total.fetch_add(1, Ordering::Relaxed);
                continue;
            }
            let delay = item.delay_ms.max(0);
            let ready_at_ms = now_ms.saturating_add(delay);
            let idx_plane = if delay == 0 { IdxPlane::Ready } else { IdxPlane::Lease };
            let meta = MetaRecord {
                status: MsgStatus::Normal,
                delivery_count: 0,
                ready_at_ms,
                part: sid.part,
                idx_plane,
            };
            let payload_val = encode_payload(&item.trace_context, &item.msg_data);
            let time_key = encode_time_key(
                sid.app_hash,
                QueueKind::Msg,
                MsgStatus::Normal,
                sid.part,
                ready_at_ms,
                &item.msg_key,
            );
            wb.put(CfId::Payload, entity_keys[pos].clone(), payload_val);
            wb.put(CfId::Meta, entity_keys[pos].clone(), meta.encode().to_vec());
            wb.put(CfId::from_plane(idx_plane), time_key, Vec::new());
            st.cursor_mut(idx_plane, MsgStatus::Normal).on_insert(ready_at_ms);
            created_flags[pos] = true;
            created_count += 1;
        }

        let mut notify_keys = Vec::new();
        if created_count > 0 {
            self.metrics.enqueued_total.fetch_add(created_count, Ordering::Relaxed);
            notify_keys.push(NotifyKey {
                app_hash: sid.app_hash,
                kind: QueueKind::Msg,
                status: MsgStatus::Normal,
            });
        }
        Ok(PlannedOp {
            batch: wb,
            output: created_flags,
            notify_keys,
            range_gc_targets: Vec::new(),
        })
    }

    /// Standalone CAS-fenced batch delete (`DeleteMessages`).
    pub fn delete_messages(&self, items: &[DeleteMsgItem]) -> Result<Vec<i32>> {
        if items.is_empty() {
            return Ok(Vec::new());
        }
        let mut results = vec![0i32; items.len()];
        let mut grouped: FxHashMap<ShardId, Vec<usize>> = FxHashMap::default();
        for (idx, item) in items.iter().enumerate() {
            grouped
                .entry(self.shard_of(&item.app_id, QueueKind::Msg, &item.msg_key))
                .or_default()
                .push(idx);
        }
        for (sid, indices) in grouped {
            let planned = self.plan_delete_messages_shard(sid, items, &indices)?;
            if !planned.batch.is_empty() {
                self.db.apply_batch(&planned.batch)?;
            }
            for (pos, code) in planned.output.into_iter().enumerate() {
                results[indices[pos]] = code;
            }
        }
        Ok(results)
    }

    pub fn plan_delete_messages_shard(
        &self,
        sid: ShardId,
        all_items: &[DeleteMsgItem],
        indices: &[usize],
    ) -> Result<PlannedOp<Vec<i32>>> {
        let shard = self.shard_mutex(sid);
        let mut st = shard.lock();
        let entity_keys: Vec<Vec<u8>> = indices
            .iter()
            .map(|&i| encode_entity_key(sid.app_hash, QueueKind::Msg, &all_items[i].msg_key))
            .collect();
        let refs: Vec<&[u8]> = entity_keys.iter().map(Vec::as_slice).collect();
        let metas = self.db.multi_get_cf(CfId::Meta, &refs)?;

        let mut wb = StorageBatch::with_capacity(indices.len() * 3);
        let mut codes = vec![0i32; indices.len()];
        let mut deleted_count = 0u64;

        for (pos, &idx) in indices.iter().enumerate() {
            let item = &all_items[idx];
            let Some(meta_raw) = &metas[pos] else {
                codes[pos] = 0;
                continue;
            };
            let Some(meta) = MetaRecord::decode(meta_raw) else {
                codes[pos] = -2;
                continue;
            };
            if meta.delivery_count != item.delivery_count {
                codes[pos] = -1;
                self.metrics.fenced_rejects_total.fetch_add(1, Ordering::Relaxed);
                continue;
            }
            let time_key = encode_time_key(
                sid.app_hash,
                QueueKind::Msg,
                meta.status,
                sid.part,
                meta.ready_at_ms,
                &item.msg_key,
            );
            wb.delete(CfId::Payload, entity_keys[pos].clone());
            wb.delete(CfId::Meta, entity_keys[pos].clone());
            wb.delete(CfId::from_plane(meta.idx_plane), time_key);
            st.cursor_mut(meta.idx_plane, meta.status).tombstone_ops += 1;
            if meta.status == MsgStatus::Dead {
                self.metrics.add_dead_letter_depth(&item.app_id, -1);
            }
            codes[pos] = 1;
            deleted_count += 1;
        }
        if deleted_count > 0 {
            self.metrics.deleted_total.fetch_add(deleted_count, Ordering::Relaxed);
        }
        Ok(PlannedOp {
            batch: wb,
            output: codes,
            notify_keys: Vec::new(),
            range_gc_targets: Vec::new(),
        })
    }

    /// Standalone CAS-fenced NACK with exponential backoff (`ReconsumeMessage`).
    /// Does NOT read or write `cf_payload`.
    pub fn reconsume_message(
        &self,
        app_id: &str,
        msg_key: &str,
        expected_dc: u32,
    ) -> Result<ReconsumeResult> {
        let planned = self.plan_reconsume_message(app_id, msg_key, expected_dc)?;
        if !planned.batch.is_empty() {
            self.db.apply_batch(&planned.batch)?;
            self.fire_notify(&planned.notify_keys);
        }
        Ok(planned.output)
    }

    pub fn plan_reconsume_message(
        &self,
        app_id: &str,
        msg_key: &str,
        expected_dc: u32,
    ) -> Result<PlannedOp<ReconsumeResult>> {
        let sid = self.shard_of(app_id, QueueKind::Msg, msg_key);
        let shard = self.shard_mutex(sid);
        let mut st = shard.lock();
        let entity_key = encode_entity_key(sid.app_hash, QueueKind::Msg, msg_key);
        let Some(meta_raw) = self.db.get_cf(CfId::Meta, &entity_key)? else {
            return Ok(PlannedOp {
                batch: StorageBatch::default(),
                output: ReconsumeResult { code: 0, next_status: MsgStatus::Normal, next_ready_at_ms: 0 },
                notify_keys: Vec::new(),
                range_gc_targets: Vec::new(),
            });
        };
        let Some(mut meta) = MetaRecord::decode(&meta_raw) else {
            return Ok(PlannedOp {
                batch: StorageBatch::default(),
                output: ReconsumeResult { code: -2, next_status: MsgStatus::Normal, next_ready_at_ms: 0 },
                notify_keys: Vec::new(),
                range_gc_targets: Vec::new(),
            });
        };
        if meta.delivery_count != expected_dc {
            self.metrics.fenced_rejects_total.fetch_add(1, Ordering::Relaxed);
            return Ok(PlannedOp {
                batch: StorageBatch::default(),
                output: ReconsumeResult {
                    code: -1,
                    next_status: meta.status,
                    next_ready_at_ms: meta.ready_at_ms,
                },
                notify_keys: Vec::new(),
                range_gc_targets: Vec::new(),
            });
        }

        let delay_ms = match meta.status {
            MsgStatus::Normal => {
                let shift = expected_dc.saturating_sub(1).min(20);
                self.config.hidden_first_reconsume_ms.saturating_mul(1i64 << shift)
            }
            MsgStatus::Dead => self.config.hidden_reconsume_dead_ms,
            MsgStatus::Trans => self.config.tx_timeout_after_receive_ms,
        };
        let now_ms = self.clock.monotonic_ms(st.last_assigned_ms);
        st.last_assigned_ms = now_ms;
        let next_ready_at_ms = now_ms.saturating_add(delay_ms);

        let old_plane = meta.idx_plane;
        let old_time_key = encode_time_key(
            sid.app_hash,
            QueueKind::Msg,
            meta.status,
            sid.part,
            meta.ready_at_ms,
            msg_key,
        );
        let new_time_key = encode_time_key(
            sid.app_hash,
            QueueKind::Msg,
            meta.status,
            sid.part,
            next_ready_at_ms,
            msg_key,
        );
        meta.ready_at_ms = next_ready_at_ms;
        meta.idx_plane = IdxPlane::Lease;

        let mut wb = StorageBatch::with_capacity(3);
        wb.delete(CfId::from_plane(old_plane), old_time_key);
        wb.put(CfId::LeaseIdx, new_time_key, Vec::new());
        wb.put(CfId::Meta, entity_key, meta.encode().to_vec());

        st.cursor_mut(old_plane, meta.status).tombstone_ops += 1;
        st.cursor_mut(IdxPlane::Lease, meta.status).on_insert(next_ready_at_ms);
        self.metrics.reconsumed_total.fetch_add(1, Ordering::Relaxed);

        Ok(PlannedOp {
            batch: wb,
            output: ReconsumeResult {
                code: 1,
                next_status: meta.status,
                next_ready_at_ms,
            },
            notify_keys: vec![NotifyKey {
                app_hash: sid.app_hash,
                kind: QueueKind::Msg,
                status: meta.status,
            }],
            range_gc_targets: Vec::new(),
        })
    }

    /// Standalone half-transaction creation (`CreateTransaction`). Always stored in `cf_lease_idx`.
    pub fn create_transaction(
        &self,
        app_id: &str,
        tx_id: &str,
        db_data: &[u8],
        trace_context: &[u8],
    ) -> Result<u8> {
        let planned = self.plan_create_transaction(app_id, tx_id, db_data, trace_context)?;
        self.db.apply_batch(&planned.batch)?;
        self.fire_notify(&planned.notify_keys);
        Ok(planned.output)
    }

    pub fn plan_create_transaction(
        &self,
        app_id: &str,
        tx_id: &str,
        db_data: &[u8],
        trace_context: &[u8],
    ) -> Result<PlannedOp<u8>> {
        if app_id.is_empty() || app_id.len() > MAX_APP_ID_BYTES {
            return Err(Error::InvalidArgument("app_id length must be 1..=128".into()));
        }
        if tx_id.is_empty() || tx_id.len() > MAX_MSG_KEY_BYTES {
            return Err(Error::InvalidArgument("tx_id length must be 1..=256".into()));
        }
        if db_data.is_empty() || db_data.len() > MAX_MSG_DATA_BYTES {
            return Err(Error::InvalidArgument("db_data length must be 1..=4 MiB".into()));
        }
        if trace_context.len() > MAX_TRACE_BYTES {
            return Err(Error::InvalidArgument("trace_context length must be <= 512".into()));
        }

        let sid = self.shard_of(app_id, QueueKind::Trans, tx_id);
        let shard = self.shard_mutex(sid);
        let mut st = shard.lock();
        let entity_key = encode_entity_key(sid.app_hash, QueueKind::Trans, tx_id);
        if self.db.key_exists_cf(CfId::Meta, &entity_key)? {
            return Err(Error::AlreadyExists(format!(
                "transaction already exists: app_id={app_id}, tx_id={tx_id}"
            )));
        }

        let now_ms = self.clock.monotonic_ms(st.last_assigned_ms);
        st.last_assigned_ms = now_ms;
        let ready_at_ms = now_ms.saturating_add(self.config.tx_timeout_after_create_ms);
        let meta = MetaRecord {
            status: MsgStatus::Trans,
            delivery_count: 0,
            ready_at_ms,
            part: sid.part,
            idx_plane: IdxPlane::Lease,
        };
        let payload_val = encode_payload(trace_context, db_data);
        let time_key = encode_time_key(
            sid.app_hash,
            QueueKind::Trans,
            MsgStatus::Trans,
            sid.part,
            ready_at_ms,
            tx_id,
        );

        let mut wb = StorageBatch::with_capacity(3);
        wb.put(CfId::Payload, entity_key.clone(), payload_val);
        wb.put(CfId::Meta, entity_key, meta.encode().to_vec());
        wb.put(CfId::LeaseIdx, time_key, Vec::new());

        st.cursor_mut(IdxPlane::Lease, MsgStatus::Trans).on_insert(ready_at_ms);
        self.metrics.tx_created_total.fetch_add(1, Ordering::Relaxed);

        Ok(PlannedOp {
            batch: wb,
            output: sid.part,
            notify_keys: vec![NotifyKey {
                app_hash: sid.app_hash,
                kind: QueueKind::Trans,
                status: MsgStatus::Trans,
            }],
            range_gc_targets: Vec::new(),
        })
    }

    pub fn delete_transactions(&self, items: &[(String, String)]) -> Result<Vec<i32>> {
        if items.is_empty() {
            return Ok(Vec::new());
        }
        let mut results = vec![0i32; items.len()];
        let mut grouped: FxHashMap<ShardId, Vec<usize>> = FxHashMap::default();
        for (idx, (app_id, tx_id)) in items.iter().enumerate() {
            grouped
                .entry(self.shard_of(app_id, QueueKind::Trans, tx_id))
                .or_default()
                .push(idx);
        }
        for (sid, indices) in grouped {
            let planned = self.plan_delete_transactions_shard(sid, items, &indices)?;
            if !planned.batch.is_empty() {
                self.db.apply_batch(&planned.batch)?;
            }
            for (pos, code) in planned.output.into_iter().enumerate() {
                results[indices[pos]] = code;
            }
        }
        Ok(results)
    }

    pub fn plan_delete_transactions_shard(
        &self,
        sid: ShardId,
        all_items: &[(String, String)],
        indices: &[usize],
    ) -> Result<PlannedOp<Vec<i32>>> {
        let shard = self.shard_mutex(sid);
        let mut st = shard.lock();
        let entity_keys: Vec<Vec<u8>> = indices
            .iter()
            .map(|&i| encode_entity_key(sid.app_hash, QueueKind::Trans, &all_items[i].1))
            .collect();
        let refs: Vec<&[u8]> = entity_keys.iter().map(Vec::as_slice).collect();
        let metas = self.db.multi_get_cf(CfId::Meta, &refs)?;

        let mut wb = StorageBatch::with_capacity(indices.len() * 3);
        let mut codes = vec![0i32; indices.len()];
        let mut deleted_count = 0u64;

        for (pos, &idx) in indices.iter().enumerate() {
            let Some(meta_raw) = &metas[pos] else {
                codes[pos] = 0;
                continue;
            };
            let Some(meta) = MetaRecord::decode(meta_raw) else {
                codes[pos] = -2;
                continue;
            };
            let time_key = encode_time_key(
                sid.app_hash,
                QueueKind::Trans,
                MsgStatus::Trans,
                sid.part,
                meta.ready_at_ms,
                &all_items[idx].1,
            );
            wb.delete(CfId::Payload, entity_keys[pos].clone());
            wb.delete(CfId::Meta, entity_keys[pos].clone());
            wb.delete(CfId::from_plane(meta.idx_plane), time_key);
            st.cursor_mut(meta.idx_plane, MsgStatus::Trans).tombstone_ops += 1;
            codes[pos] = 1;
            deleted_count += 1;
        }
        if deleted_count > 0 {
            self.metrics.tx_deleted_total.fetch_add(deleted_count, Ordering::Relaxed);
        }
        Ok(PlannedOp {
            batch: wb,
            output: codes,
            notify_keys: Vec::new(),
            range_gc_targets: Vec::new(),
        })
    }

    /// Inspect message metadata & payload without mutating state (fixes TL.Hauler Bug #3).
    pub fn grab_message(&self, app_id: &str, msg_key: &str) -> Result<Option<ReceivedItem>> {
        let app_hash = fnv1a_64(app_id.as_bytes());
        let entity_key = encode_entity_key(app_hash, QueueKind::Msg, msg_key);
        let Some(meta_raw) = self.db.get_cf(CfId::Meta, &entity_key)? else {
            return Ok(None);
        };
        let Some(meta) = MetaRecord::decode(&meta_raw) else {
            return Ok(None);
        };
        let Some(payload_raw) = self.db.get_cf(CfId::Payload, &entity_key)? else {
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
            part_index: calc_part(msg_key, self.config.part_count),
            trace_context: trace.to_vec(),
        }))
    }
}
