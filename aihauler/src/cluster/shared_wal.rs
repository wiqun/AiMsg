use std::collections::{BTreeMap, VecDeque};
use std::fs::{self, File};
use std::io::{Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::Ordering;

use bytes::Bytes;
use parking_lot::Mutex;
use rustc_hash::FxHashMap;

use crate::cluster::shared_wal_io::{
    WalHardState, WalRecordKind, create_fast_segment_file, encode_frame_into, list_segments,
    open_segment_rw, pread_exact, scan_segment, segment_path, sync_dir, zero_tail_if_needed,
};
use crate::cluster::types::{GroupId, META_GROUP_ID, NodeId};
use crate::common::{Error, MetricsRegistry, Result};

/// Logical Raft log entry stored inside `NodeSharedWal`.
#[derive(Debug, Clone)]
pub struct WalEntry {
    pub kind: WalRecordKind,
    pub index: u64,
    pub term: u64,
    pub leader_node: NodeId,
    pub payload: Bytes,
}

#[derive(Debug, Clone)]
pub enum WalWriteOp {
    AppendEntries {
        group_id: GroupId,
        entries: Vec<WalEntry>,
    },
    SaveHardState {
        group_id: GroupId,
        state: WalHardState,
        force_sync: bool,
    },
    TruncateAfter {
        group_id: GroupId,
        last_kept_index: u64,
    },
    Purge {
        group_id: GroupId,
        purged_index: u64,
        purged_term: u64,
        purged_leader_node: NodeId,
    },
}

#[derive(Debug, Clone)]
struct EntryLoc {
    seg_seq: u64,
    payload_offset: u64,
    payload_len: u32,
    kind: WalRecordKind,
    term: u64,
    leader_node: NodeId,
}

#[derive(Debug, Default)]
pub struct GroupLogState {
    pub hard_state: WalHardState,
    pub purged_index: u64,
    pub purged_term: u64,
    pub purged_leader_node: NodeId,
    entries: BTreeMap<u64, EntryLoc>,
    /// In-memory hot tail cache so normal replication reads zero disk I/O.
    hot_tail: BTreeMap<u64, WalEntry>,
}

const HOT_TAIL_LIMIT: usize = 512;

impl GroupLogState {
    pub fn last_index(&self) -> u64 {
        self.entries.keys().next_back().copied().unwrap_or(self.purged_index)
    }

    pub fn last_term(&self) -> u64 {
        if let Some((_, loc)) = self.entries.iter().next_back() {
            loc.term
        } else {
            self.purged_term
        }
    }

    pub fn term_of(&self, index: u64) -> Option<u64> {
        if index == 0 {
            return Some(0);
        }
        if index == self.purged_index {
            return Some(self.purged_term);
        }
        if index < self.purged_index {
            return None;
        }
        self.entries.get(&index).map(|l| l.term)
    }

    fn insert_entry(&mut self, entry: WalEntry, loc: EntryLoc) {
        let idx = entry.index;
        self.entries.insert(idx, loc);
        self.hot_tail.insert(idx, entry);
        while self.hot_tail.len() > HOT_TAIL_LIMIT {
            if let Some(first) = self.hot_tail.keys().next().copied() {
                self.hot_tail.remove(&first);
            } else {
                break;
            }
        }
    }

    fn truncate_after(&mut self, last_kept: u64) {
        self.entries.retain(|&idx, _| idx <= last_kept);
        self.hot_tail.retain(|&idx, _| idx <= last_kept);
    }

    fn purge_to(&mut self, purged_index: u64, purged_term: u64, purged_leader_node: NodeId) {
        if purged_index <= self.purged_index {
            return;
        }
        self.purged_index = purged_index;
        self.purged_term = purged_term;
        self.purged_leader_node = purged_leader_node;
        self.entries.retain(|&idx, _| idx > purged_index);
        self.hot_tail.retain(|&idx, _| idx > purged_index);
    }
}

struct SealedSegment {
    seq: u64,
    path: PathBuf,
    file: Arc<File>,
}

struct Inner {
    dir: PathBuf,
    segment_bytes: u64,
    max_sealed_segments: usize,
    active_seq: u64,
    active_file: File,
    active_offset: u64,
    sealed: VecDeque<SealedSegment>,
    groups: FxHashMap<GroupId, GroupLogState>,
    write_buf: Vec<u8>,
}

/// Node-wide single sequential preallocated WAL shared across `MetaRaft` + all `QueueGroup`s.
pub struct NodeSharedWal {
    inner: Mutex<Inner>,
    sync_log: bool,
    metrics: Arc<MetricsRegistry>,
}

impl NodeSharedWal {
    pub fn open(
        dir: impl AsRef<Path>,
        segment_bytes: u64,
        max_sealed_segments: usize,
        sync_log: bool,
        metrics: Arc<MetricsRegistry>,
    ) -> Result<Self> {
        let dir = dir.as_ref().to_path_buf();
        fs::create_dir_all(&dir)?;
        let existing = list_segments(&dir)?;
        let mut groups: FxHashMap<GroupId, GroupLogState> = FxHashMap::default();
        let mut sealed = VecDeque::new();

        let (active_seq, active_file, active_offset) = if existing.is_empty() {
            let seq = 1;
            let f = create_fast_segment_file(&segment_path(&dir, seq), segment_bytes)?;
            sync_dir(&dir)?;
            (seq, f, 0)
        } else {
            let last_idx = existing.len() - 1;
            let mut active_info = None;
            for (i, (seq, path)) in existing.into_iter().enumerate() {
                let mut f = open_segment_rw(&path)?;
                let (frames, valid_offset) = scan_segment(&mut f)?;
                if i == last_idx {
                    zero_tail_if_needed(&mut f, valid_offset)?;
                }
                for fr in frames {
                    let g = groups.entry(fr.group_id).or_default();
                    match fr.kind {
                        WalRecordKind::EntryNormal
                        | WalRecordKind::EntryNoop
                        | WalRecordKind::EntryConfChange => {
                            let mut payload = vec![0u8; fr.payload_len as usize];
                            if fr.payload_len > 0 {
                                pread_exact(&f, fr.payload_offset, &mut payload)?;
                            }
                            let entry = WalEntry {
                                kind: fr.kind,
                                index: fr.index,
                                term: fr.term,
                                leader_node: fr.leader_node,
                                payload: Bytes::from(payload),
                            };
                            let loc = EntryLoc {
                                seg_seq: seq,
                                payload_offset: fr.payload_offset,
                                payload_len: fr.payload_len,
                                kind: fr.kind,
                                term: fr.term,
                                leader_node: fr.leader_node,
                            };
                            g.insert_entry(entry, loc);
                        }
                        WalRecordKind::HardState => {
                            let mut payload = vec![0u8; fr.payload_len as usize];
                            if fr.payload_len > 0 {
                                pread_exact(&f, fr.payload_offset, &mut payload)?;
                            }
                            if let Ok(hs) = postcard::from_bytes::<WalHardState>(&payload) {
                                g.hard_state = hs;
                            }
                        }
                        WalRecordKind::TruncateAfter => {
                            g.truncate_after(fr.index);
                        }
                        WalRecordKind::Purge => {
                            g.purge_to(fr.index, fr.term, fr.leader_node);
                        }
                    }
                }
                if i == last_idx {
                    active_info = Some((seq, f, valid_offset));
                } else {
                    sealed.push_back(SealedSegment { seq, path, file: Arc::new(f) });
                }
            }
            active_info.ok_or_else(|| Error::Storage("missing active WAL segment".into()))?
        };

        Ok(Self {
            inner: Mutex::new(Inner {
                dir,
                segment_bytes,
                max_sealed_segments: max_sealed_segments.max(1),
                active_seq,
                active_file,
                active_offset,
                sealed,
                groups,
                write_buf: Vec::with_capacity(64 * 1024),
            }),
            sync_log,
            metrics,
        })
    }

    /// Persist a batch of WAL operations from one Ready round as 1 sequential write + <=1 `sync_data`.
    pub fn append_batch(&self, ops: &[WalWriteOp]) -> Result<()> {
        if ops.is_empty() {
            return Ok(());
        }
        let mut st = self.inner.lock();
        let mut need_sync = self.sync_log;
        let mut buf = std::mem::take(&mut st.write_buf);
        buf.clear();

        struct PendingLoc {
            gid: GroupId,
            entry: WalEntry,
            rel_payload_off: u64,
            payload_len: u32,
        }
        let mut pending_locs: Vec<PendingLoc> = Vec::new();
        let mut pending_meta: Vec<WalWriteOp> = Vec::new();

        for op in ops {
            match op {
                WalWriteOp::AppendEntries { group_id, entries } => {
                    if *group_id == META_GROUP_ID {
                        need_sync = true;
                    }
                    for e in entries {
                        let start = buf.len() as u64;
                        let _ = encode_frame_into(
                            &mut buf,
                            e.kind,
                            *group_id,
                            e.index,
                            e.term,
                            e.leader_node,
                            &e.payload,
                        );
                        pending_locs.push(PendingLoc {
                            gid: *group_id,
                            entry: e.clone(),
                            rel_payload_off: start + crate::cluster::shared_wal_io::RECORD_HEADER_LEN as u64,
                            payload_len: e.payload.len() as u32,
                        });
                    }
                }
                WalWriteOp::SaveHardState { group_id, state, force_sync } => {
                    if *force_sync || *group_id == META_GROUP_ID {
                        need_sync = true;
                    }
                    let encoded = postcard::to_stdvec(state)
                        .map_err(|e| Error::Storage(format!("encode hard state: {e}")))?;
                    let _ = encode_frame_into(
                        &mut buf,
                        WalRecordKind::HardState,
                        *group_id,
                        0,
                        state.current_term,
                        0,
                        &encoded,
                    );
                    pending_meta.push(op.clone());
                }
                WalWriteOp::TruncateAfter { group_id, last_kept_index } => {
                    need_sync = true;
                    let _ = encode_frame_into(
                        &mut buf,
                        WalRecordKind::TruncateAfter,
                        *group_id,
                        *last_kept_index,
                        0,
                        0,
                        &[],
                    );
                    pending_meta.push(op.clone());
                }
                WalWriteOp::Purge { group_id, purged_index, purged_term, purged_leader_node } => {
                    need_sync = true;
                    let _ = encode_frame_into(
                        &mut buf,
                        WalRecordKind::Purge,
                        *group_id,
                        *purged_index,
                        *purged_term,
                        *purged_leader_node,
                        &[],
                    );
                    pending_meta.push(op.clone());
                }
            }
        }

        // Rotate active segment before writing if the batch does not fit.
        if st.active_offset + (buf.len() as u64) > st.segment_bytes && st.active_offset > 0 {
            Self::rotate_locked(&mut st)?;
        }
        let base_offset = st.active_offset;
        let seg_seq = st.active_seq;
        let required_len = base_offset + (buf.len() as u64);
        if required_len > st.active_file.metadata()?.len() {
            st.active_file.set_len(required_len)?;
        }
        st.active_file.seek(SeekFrom::Start(base_offset))?;
        st.active_file.write_all(&buf)?;
        if need_sync {
            st.active_file.sync_data()?;
            self.metrics.wal_sync_count_total.fetch_add(1, Ordering::Relaxed);
        }
        st.active_offset = required_len;
        self.metrics.wal_written_bytes_total.fetch_add(buf.len() as u64, Ordering::Relaxed);

        for p in pending_locs {
            let g = st.groups.entry(p.gid).or_default();
            let loc = EntryLoc {
                seg_seq,
                payload_offset: base_offset + p.rel_payload_off,
                payload_len: p.payload_len,
                kind: p.entry.kind,
                term: p.entry.term,
                leader_node: p.entry.leader_node,
            };
            g.insert_entry(p.entry, loc);
        }
        for op in pending_meta {
            match op {
                WalWriteOp::SaveHardState { group_id, state, .. } => {
                    st.groups.entry(group_id).or_default().hard_state = state;
                }
                WalWriteOp::TruncateAfter { group_id, last_kept_index } => {
                    st.groups.entry(group_id).or_default().truncate_after(last_kept_index);
                }
                WalWriteOp::Purge { group_id, purged_index, purged_term, purged_leader_node } => {
                    st.groups.entry(group_id).or_default().purge_to(
                        purged_index,
                        purged_term,
                        purged_leader_node,
                    );
                }
                WalWriteOp::AppendEntries { .. } => {}
            }
        }

        buf.clear();
        st.write_buf = buf;
        Self::maybe_reclaim_sealed_locked(&mut st)?;
        Ok(())
    }

    pub fn load_group_snapshot(&self, group_id: GroupId) -> (WalHardState, u64, u64, NodeId, u64, u64) {
        let st = self.inner.lock();
        if let Some(g) = st.groups.get(&group_id) {
            (
                g.hard_state,
                g.purged_index,
                g.purged_term,
                g.purged_leader_node,
                g.last_index(),
                g.last_term(),
            )
        } else {
            (WalHardState::default(), 0, 0, 0, 0, 0)
        }
    }

    pub fn term_of(&self, group_id: GroupId, index: u64) -> Option<u64> {
        let st = self.inner.lock();
        if index == 0 {
            return Some(0);
        }
        st.groups.get(&group_id)?.term_of(index)
    }

    pub fn read_entries(&self, group_id: GroupId, from_index: u64, max_entries: usize) -> Result<Vec<WalEntry>> {
        let st = self.inner.lock();
        let Some(g) = st.groups.get(&group_id) else {
            return Ok(Vec::new());
        };
        let mut out = Vec::new();
        for (&idx, loc) in g.entries.range(from_index..).take(max_entries) {
            if let Some(cached) = g.hot_tail.get(&idx) {
                out.push(cached.clone());
                continue;
            }
            let mut payload = vec![0u8; loc.payload_len as usize];
            if loc.payload_len > 0 {
                if loc.seg_seq == st.active_seq {
                    pread_exact(&st.active_file, loc.payload_offset, &mut payload)?;
                } else if let Some(seg) = st.sealed.iter().find(|s| s.seq == loc.seg_seq) {
                    pread_exact(&seg.file, loc.payload_offset, &mut payload)?;
                } else {
                    return Err(Error::Storage(format!(
                        "WAL segment {} missing for group={group_id} index={idx}",
                        loc.seg_seq
                    )));
                }
            }
            out.push(WalEntry {
                kind: loc.kind,
                index: idx,
                term: loc.term,
                leader_node: loc.leader_node,
                payload: Bytes::from(payload),
            });
        }
        Ok(out)
    }

    fn rotate_locked(st: &mut Inner) -> Result<()> {
        st.active_file.sync_data()?;
        let old_seq = st.active_seq;
        let old_path = segment_path(&st.dir, old_seq);
        let old_file = open_segment_rw(&old_path)?;
        st.sealed.push_back(SealedSegment {
            seq: old_seq,
            path: old_path,
            file: Arc::new(old_file),
        });
        let next_seq = old_seq + 1;
        let next_file = create_fast_segment_file(&segment_path(&st.dir, next_seq), st.segment_bytes)?;
        sync_dir(&st.dir)?;
        st.active_seq = next_seq;
        st.active_file = next_file;
        st.active_offset = 0;
        Ok(())
    }

    /// Reclaim oldest sealed segments when NO live entry (above `purged_index`) lives in them.
    /// HardState/Purge metadata for idle groups is checkpointed into the active segment before unlink!
    fn maybe_reclaim_sealed_locked(st: &mut Inner) -> Result<()> {
        while st.sealed.len() > st.max_sealed_segments {
            let Some(oldest_seq) = st.sealed.front().map(|s| s.seq) else { break };
            let still_referenced = st.groups.values().any(|g| {
                g.entries.values().any(|loc| loc.seg_seq == oldest_seq)
            });
            if still_referenced {
                break;
            }
            // Checkpoint all groups' latest HardState + Purge markers into active segment once
            // so unlinking the oldest sealed segment can never drop metadata after a crash.
            let mut ckpt_buf = Vec::with_capacity(1024);
            for (&gid, g) in &st.groups {
                let hs_bytes = postcard::to_stdvec(&g.hard_state)
                    .map_err(|e| Error::Storage(format!("encode hs ckpt: {e}")))?;
                let _ = encode_frame_into(
                    &mut ckpt_buf,
                    WalRecordKind::HardState,
                    gid,
                    0,
                    g.hard_state.current_term,
                    0,
                    &hs_bytes,
                );
                if g.purged_index > 0 {
                    let _ = encode_frame_into(
                        &mut ckpt_buf,
                        WalRecordKind::Purge,
                        gid,
                        g.purged_index,
                        g.purged_term,
                        g.purged_leader_node,
                        &[],
                    );
                }
            }
            if !ckpt_buf.is_empty() {
                let req = st.active_offset + ckpt_buf.len() as u64;
                if req > st.active_file.metadata()?.len() {
                    st.active_file.set_len(req)?;
                }
                st.active_file.seek(SeekFrom::Start(st.active_offset))?;
                st.active_file.write_all(&ckpt_buf)?;
                st.active_file.sync_data()?;
                st.active_offset = req;
            }
            if let Some(removed) = st.sealed.pop_front() {
                drop(removed.file);
                let _ = fs::remove_file(&removed.path);
            }
        }
        Ok(())
    }

    pub fn force_sync(&self) -> Result<()> {
        let st = self.inner.lock();
        st.active_file.sync_data()?;
        self.metrics.wal_sync_count_total.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }
}
