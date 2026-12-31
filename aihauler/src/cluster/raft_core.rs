use std::collections::{BTreeMap, BTreeSet};

use bytes::Bytes;
use rustc_hash::FxHashMap;

use crate::cluster::shared_wal::WalEntry;
use crate::cluster::shared_wal_io::{WalHardState, WalRecordKind};
use crate::cluster::types::{GroupId, NodeId};
pub use crate::cluster::types::{RaftMsgPayload, RaftWireMsg, WireEntry};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CoreRole {
    Follower,
    PreCandidate,
    Candidate,
    Leader,
}

#[derive(Debug, Clone)]
pub struct CoreConfig {
    pub group_id: GroupId,
    pub node_id: NodeId,
    pub heartbeat_ticks: u32,
    pub election_min_ticks: u32,
    pub election_max_ticks: u32,
}

#[derive(Debug, Clone)]
struct PeerProgress {
    match_index: u64,
    next_index: u64,
    probing: bool,
    probe_tick: u64,
    snapshot_inflight: bool,
}

#[derive(Default)]
pub struct ReadyOutput {
    pub outbound_msgs: Vec<RaftWireMsg>,
    pub append_entries: Vec<WalEntry>,
    pub truncate_after: Option<u64>,
    pub hard_state_changed: bool,
    pub force_sync_hard_state: bool,
    pub committed_entries: Vec<WalEntry>,
    pub need_snapshot_to: Vec<NodeId>,
    pub role_changed: bool,
}

/// Pure-sync zero-`unsafe` Raft state machine core.
pub struct RaftCore {
    pub cfg: CoreConfig,
    pub role: CoreRole,
    pub current_term: u64,
    pub voted_for: Option<NodeId>,
    pub leader_id: Option<NodeId>,
    pub voters: BTreeSet<NodeId>,
    pub purged_index: u64,
    pub purged_term: u64,
    pub last_index: u64,
    pub last_term: u64,
    pub commit_index: u64,
    pub emitted_index: u64,
    pub applied_index: u64,
    pub tick_count: u64,
    election_elapsed: u32,
    election_timeout: u32,
    heartbeat_elapsed: u32,
    votes_received: BTreeSet<NodeId>,
    pre_votes_received: BTreeSet<NodeId>,
    peers: FxHashMap<NodeId, PeerProgress>,
    /// Recent in-memory entries for zero-disk replication & fast commit emission.
    mem_log: BTreeMap<u64, WalEntry>,
    hs_dirty: bool,
    hs_force_sync: bool,
}

/// Initial log and applied watermarks loaded from disk on recovery.
#[derive(Debug, Clone, Copy)]
pub struct CoreLogState {
    pub purged_index: u64,
    pub purged_term: u64,
    pub last_index: u64,
    pub last_term: u64,
    pub applied_index: u64,
}

impl RaftCore {
    pub fn new(
        cfg: CoreConfig,
        voters: BTreeSet<NodeId>,
        hs: WalHardState,
        log: CoreLogState,
    ) -> Self {
        let CoreLogState { purged_index, purged_term, last_index, last_term, applied_index } = log;
        let seed = cfg.node_id.wrapping_mul(31) ^ (cfg.group_id as u64).wrapping_mul(17);
        let span = (cfg.election_max_ticks - cfg.election_min_ticks).max(1);
        let election_timeout = cfg.election_min_ticks + (seed as u32 % span);
        let mut core = Self {
            cfg,
            role: CoreRole::Follower,
            current_term: hs.current_term,
            voted_for: hs.voted_for,
            leader_id: None,
            voters,
            purged_index,
            purged_term,
            last_index: last_index.max(purged_index),
            last_term: if last_index > purged_index { last_term } else { purged_term },
            commit_index: applied_index.max(purged_index),
            emitted_index: applied_index.max(purged_index),
            applied_index: applied_index.max(purged_index),
            tick_count: 0,
            election_elapsed: 0,
            election_timeout,
            heartbeat_elapsed: 0,
            votes_received: BTreeSet::new(),
            pre_votes_received: BTreeSet::new(),
            peers: FxHashMap::default(),
            mem_log: BTreeMap::new(),
            hs_dirty: false,
            hs_force_sync: false,
        };
        if core.voters.len() == 1 && core.voters.contains(&core.cfg.node_id) {
            core.become_leader(&mut ReadyOutput::default());
        }
        core
    }

    pub fn hard_state(&self) -> WalHardState {
        WalHardState {
            current_term: self.current_term,
            voted_for: self.voted_for,
        }
    }

    fn quorum(&self) -> usize {
        self.voters.len() / 2 + 1
    }

    fn randomize_timeout(&mut self) {
        let span = (self.cfg.election_max_ticks - self.cfg.election_min_ticks).max(1);
        let mix = self
            .tick_count
            .wrapping_mul(6364136223846793005)
            .wrapping_add(self.cfg.node_id.wrapping_mul(1442695040888963407))
            .wrapping_add(self.cfg.group_id as u64);
        self.election_timeout = self.cfg.election_min_ticks + ((mix >> 16) as u32 % span);
    }

    fn is_up_to_date(&self, cand_index: u64, cand_term: u64) -> bool {
        cand_term > self.last_term || (cand_term == self.last_term && cand_index >= self.last_index)
    }

    fn step_down(&mut self, new_term: u64, leader: Option<NodeId>, out: &mut ReadyOutput) {
        if new_term > self.current_term {
            self.current_term = new_term;
            self.voted_for = None;
            self.hs_dirty = true;
            self.hs_force_sync = true;
        }
        if self.role != CoreRole::Follower {
            self.role = CoreRole::Follower;
            out.role_changed = true;
        }
        self.leader_id = leader;
        self.election_elapsed = 0;
        self.votes_received.clear();
        self.pre_votes_received.clear();
        self.peers.clear();
        self.randomize_timeout();
    }

    fn become_leader(&mut self, out: &mut ReadyOutput) {
        self.role = CoreRole::Leader;
        self.leader_id = Some(self.cfg.node_id);
        self.heartbeat_elapsed = 0;
        self.peers.clear();
        for &peer in &self.voters {
            if peer != self.cfg.node_id {
                self.peers.insert(
                    peer,
                    PeerProgress {
                        match_index: 0,
                        next_index: self.last_index + 1,
                        probing: false,
                        probe_tick: 0,
                        snapshot_inflight: false,
                    },
                );
            }
        }
        // Append leader no-op entry (Raft §5.4.2) so prior-term entries commit promptly.
        let _ = self.append_local_entry(WalRecordKind::EntryNoop, Bytes::new(), out);
        out.role_changed = true;
    }

    pub fn propose(&mut self, payload: Bytes, out: &mut ReadyOutput) -> Option<u64> {
        if self.role != CoreRole::Leader {
            return None;
        }
        let idx = self.append_local_entry(WalRecordKind::EntryNormal, payload, out);
        Some(idx)
    }

    fn append_local_entry(&mut self, kind: WalRecordKind, payload: Bytes, out: &mut ReadyOutput) -> u64 {
        let index = self.last_index + 1;
        let entry = WalEntry {
            kind,
            index,
            term: self.current_term,
            leader_node: self.cfg.node_id,
            payload,
        };
        self.last_index = index;
        self.last_term = entry.term;
        self.mem_log.insert(index, entry.clone());
        self.trim_mem_log();
        out.append_entries.push(entry);
        if self.voters.len() == 1 {
            self.commit_index = index;
        }
        index
    }

    fn trim_mem_log(&mut self) {
        while self.mem_log.len() > 1024 {
            let Some(&first) = self.mem_log.keys().next() else { break };
            if first <= self.emitted_index {
                self.mem_log.remove(&first);
            } else {
                break;
            }
        }
    }

    pub fn tick<F>(&mut self, read_term: F, out: &mut ReadyOutput)
    where
        F: Fn(u64) -> Option<u64>,
    {
        self.tick_count = self.tick_count.wrapping_add(1);
        if self.role == CoreRole::Leader {
            self.heartbeat_elapsed = self.heartbeat_elapsed.saturating_add(1);
            if self.heartbeat_elapsed >= self.cfg.heartbeat_ticks {
                self.heartbeat_elapsed = 0;
                self.broadcast_heartbeats(read_term, out);
            }
            return;
        }
        self.election_elapsed = self.election_elapsed.saturating_add(1);
        if self.election_elapsed >= self.election_timeout && self.voters.contains(&self.cfg.node_id) {
            self.election_elapsed = 0;
            self.randomize_timeout();
            self.start_pre_vote(out);
        }
    }

    fn start_pre_vote(&mut self, out: &mut ReadyOutput) {
        if self.voters.len() == 1 {
            self.current_term += 1;
            self.voted_for = Some(self.cfg.node_id);
            self.hs_dirty = true;
            self.hs_force_sync = true;
            self.become_leader(out);
            return;
        }
        self.role = CoreRole::PreCandidate;
        self.pre_votes_received.clear();
        self.pre_votes_received.insert(self.cfg.node_id);
        let next_term = self.current_term + 1;
        for &peer in &self.voters {
            if peer != self.cfg.node_id {
                out.outbound_msgs.push(RaftWireMsg {
                    group_id: self.cfg.group_id,
                    from: self.cfg.node_id,
                    to: peer,
                    term: next_term,
                    payload: RaftMsgPayload::PreVoteReq {
                        last_log_index: self.last_index,
                        last_log_term: self.last_term,
                    },
                });
            }
        }
    }

    fn start_election(&mut self, out: &mut ReadyOutput) {
        self.role = CoreRole::Candidate;
        self.current_term += 1;
        self.voted_for = Some(self.cfg.node_id);
        self.leader_id = None;
        self.hs_dirty = true;
        self.hs_force_sync = true;
        self.votes_received.clear();
        self.votes_received.insert(self.cfg.node_id);
        out.role_changed = true;
        for &peer in &self.voters {
            if peer != self.cfg.node_id {
                out.outbound_msgs.push(RaftWireMsg {
                    group_id: self.cfg.group_id,
                    from: self.cfg.node_id,
                    to: peer,
                    term: self.current_term,
                    payload: RaftMsgPayload::VoteReq {
                        last_log_index: self.last_index,
                        last_log_term: self.last_term,
                    },
                });
            }
        }
    }

    pub fn broadcast_heartbeats<F>(&mut self, read_term: F, out: &mut ReadyOutput)
    where
        F: Fn(u64) -> Option<u64>,
    {
        if self.role != CoreRole::Leader {
            return;
        }
        for (&peer, prog) in &mut self.peers {
            if prog.snapshot_inflight {
                continue;
            }
            if prog.next_index <= self.purged_index {
                if prog.probing && self.tick_count < prog.probe_tick + 5 {
                    continue;
                }
                prog.snapshot_inflight = true;
                out.need_snapshot_to.push(peer);
                continue;
            }
            let prev_idx = prog.next_index.saturating_sub(1).min(self.last_index);
            let prev_term = if prev_idx == 0 {
                0
            } else if prev_idx == self.purged_index {
                self.purged_term
            } else if prev_idx == self.last_index {
                self.last_term
            } else {
                self.mem_log
                    .get(&prev_idx)
                    .map(|e| e.term)
                    .or_else(|| read_term(prev_idx))
                    .unwrap_or(self.current_term)
            };
            out.outbound_msgs.push(RaftWireMsg {
                group_id: self.cfg.group_id,
                from: self.cfg.node_id,
                to: peer,
                term: self.current_term,
                payload: RaftMsgPayload::AppendEntries {
                    prev_log_index: prev_idx,
                    prev_log_term: prev_term,
                    entries: Vec::new(),
                    leader_commit: self.commit_index,
                },
            });
        }
    }

    /// Build pipelined `AppendEntries` for newly proposed entries or catch-up peers.
    pub fn build_replications<F>(
        &mut self,
        read_term: F,
        read_entries: &dyn Fn(u64, usize) -> Vec<WalEntry>,
        out: &mut ReadyOutput,
    ) where
        F: Fn(u64) -> Option<u64>,
    {
        if self.role != CoreRole::Leader {
            return;
        }
        for (&peer, prog) in &mut self.peers {
            if prog.snapshot_inflight {
                continue;
            }
            if prog.next_index <= self.purged_index {
                if prog.probing && self.tick_count < prog.probe_tick + 5 {
                    continue;
                }
                prog.snapshot_inflight = true;
                out.need_snapshot_to.push(peer);
                continue;
            }
            if prog.probing && self.tick_count < prog.probe_tick + 2 {
                continue;
            }
            if prog.next_index > self.last_index {
                continue;
            }
            let prev_idx = prog.next_index - 1;
            let Some(prev_term) = (if prev_idx == 0 {
                Some(0)
            } else if prev_idx == self.purged_index {
                Some(self.purged_term)
            } else if prev_idx == self.last_index {
                Some(self.last_term)
            } else {
                self.mem_log.get(&prev_idx).map(|e| e.term).or_else(|| read_term(prev_idx))
            }) else {
                prog.snapshot_inflight = true;
                out.need_snapshot_to.push(peer);
                continue;
            };
            let max_batch = if prog.probing { 1 } else { 128 };
            // Read from mem_log FIRST so newly proposed entries replicate on the same turn!
            let mut entries = Vec::with_capacity(max_batch);
            let mut cursor = prog.next_index;
            while cursor <= self.last_index && entries.len() < max_batch {
                if let Some(e) = self.mem_log.get(&cursor) {
                    entries.push(e.clone());
                    cursor += 1;
                } else {
                    let batch = read_entries(cursor, max_batch - entries.len());
                    if batch.is_empty() {
                        break;
                    }
                    cursor = batch.last().map_or(cursor + 1, |e| e.index + 1);
                    entries.extend(batch);
                }
            }
            if entries.is_empty() {
                continue;
            }
            let last_sent = entries.last().map_or(prev_idx, |e| e.index);
            if !prog.probing {
                prog.next_index = last_sent + 1;
            } else {
                prog.probe_tick = self.tick_count;
            }
            let wire_entries: Vec<WireEntry> = entries.iter().map(WireEntry::from).collect();
            out.outbound_msgs.push(RaftWireMsg {
                group_id: self.cfg.group_id,
                from: self.cfg.node_id,
                to: peer,
                term: self.current_term,
                payload: RaftMsgPayload::AppendEntries {
                    prev_log_index: prev_idx,
                    prev_log_term: prev_term,
                    entries: wire_entries,
                    leader_commit: self.commit_index,
                },
            });
        }
    }

    pub fn handle_message<F>(&mut self, msg: RaftWireMsg, term_lookup: F, out: &mut ReadyOutput)
    where
        F: Fn(u64) -> Option<u64>,
    {
        match msg.payload {
            RaftMsgPayload::PreVoteReq { last_log_index, last_log_term } => {
                let granted = msg.term >= self.current_term
                    && self.is_up_to_date(last_log_index, last_log_term);
                out.outbound_msgs.push(RaftWireMsg {
                    group_id: self.cfg.group_id,
                    from: self.cfg.node_id,
                    to: msg.from,
                    term: msg.term,
                    payload: RaftMsgPayload::PreVoteResp { granted },
                });
            }
            RaftMsgPayload::PreVoteResp { granted } => {
                if self.role == CoreRole::PreCandidate && msg.term == self.current_term + 1 && granted {
                    self.pre_votes_received.insert(msg.from);
                    if self.pre_votes_received.len() >= self.quorum() {
                        self.start_election(out);
                    }
                }
            }
            RaftMsgPayload::VoteReq { last_log_index, last_log_term } => {
                if msg.term > self.current_term {
                    self.step_down(msg.term, None, out);
                }
                let can_vote = msg.term == self.current_term
                    && (self.voted_for.is_none() || self.voted_for == Some(msg.from))
                    && self.is_up_to_date(last_log_index, last_log_term);
                if can_vote {
                    self.voted_for = Some(msg.from);
                    self.election_elapsed = 0;
                    self.hs_dirty = true;
                    self.hs_force_sync = true;
                }
                out.outbound_msgs.push(RaftWireMsg {
                    group_id: self.cfg.group_id,
                    from: self.cfg.node_id,
                    to: msg.from,
                    term: self.current_term,
                    payload: RaftMsgPayload::VoteResp { granted: can_vote },
                });
            }
            RaftMsgPayload::VoteResp { granted } => {
                if msg.term > self.current_term {
                    self.step_down(msg.term, None, out);
                    return;
                }
                if self.role == CoreRole::Candidate && msg.term == self.current_term && granted {
                    self.votes_received.insert(msg.from);
                    if self.votes_received.len() >= self.quorum() {
                        self.become_leader(out);
                    }
                }
            }
            RaftMsgPayload::AppendEntries { prev_log_index, prev_log_term, entries, leader_commit } => {
                if msg.term < self.current_term {
                    out.outbound_msgs.push(RaftWireMsg {
                        group_id: self.cfg.group_id,
                        from: self.cfg.node_id,
                        to: msg.from,
                        term: self.current_term,
                        payload: RaftMsgPayload::AppendResp {
                            success: false,
                            match_index: 0,
                            conflict_index: self.last_index + 1,
                            conflict_term: 0,
                        },
                    });
                    return;
                }
                self.step_down(msg.term, Some(msg.from), out);

                // Validate prev_log_index / prev_log_term.
                let local_prev_term = if prev_log_index == 0 {
                    Some(0)
                } else if prev_log_index == self.purged_index {
                    Some(self.purged_term)
                } else {
                    self.mem_log
                        .get(&prev_log_index)
                        .map(|e| e.term)
                        .or_else(|| term_lookup(prev_log_index))
                };
                if local_prev_term != Some(prev_log_term) {
                    let conflict_index = if prev_log_index > self.last_index {
                        self.last_index + 1
                    } else if prev_log_index <= self.purged_index {
                        self.purged_index + 1
                    } else {
                        prev_log_index.saturating_sub(1).max(self.purged_index + 1)
                    };
                    out.outbound_msgs.push(RaftWireMsg {
                        group_id: self.cfg.group_id,
                        from: self.cfg.node_id,
                        to: msg.from,
                        term: self.current_term,
                        payload: RaftMsgPayload::AppendResp {
                            success: false,
                            match_index: 0,
                            conflict_index,
                            conflict_term: local_prev_term.unwrap_or(0),
                        },
                    });
                    return;
                }

                // Append/overwrite conflicting suffix entries.
                let mut truncate_at: Option<u64> = None;
                for we in entries {
                    let Some(e) = we.to_wal_entry() else { continue };
                    if e.index <= self.purged_index {
                        continue;
                    }
                    let existing_term = self
                        .mem_log
                        .get(&e.index)
                        .map(|x| x.term)
                        .or_else(|| term_lookup(e.index));
                    if existing_term == Some(e.term) {
                        continue;
                    }
                    if existing_term.is_some() && truncate_at.is_none() {
                        truncate_at = Some(e.index - 1);
                        self.mem_log.retain(|&idx, _| idx < e.index);
                        self.last_index = e.index - 1;
                    }
                    self.last_index = self.last_index.max(e.index);
                    self.last_term = e.term;
                    self.mem_log.insert(e.index, e.clone());
                    out.append_entries.push(e);
                }
                if let Some(keep) = truncate_at {
                    out.truncate_after = Some(keep);
                }
                self.trim_mem_log();

                if leader_commit > self.commit_index {
                    self.commit_index = leader_commit.min(self.last_index);
                }
                out.outbound_msgs.push(RaftWireMsg {
                    group_id: self.cfg.group_id,
                    from: self.cfg.node_id,
                    to: msg.from,
                    term: self.current_term,
                    payload: RaftMsgPayload::AppendResp {
                        success: true,
                        match_index: self.last_index,
                        conflict_index: 0,
                        conflict_term: 0,
                    },
                });
            }
            RaftMsgPayload::AppendResp { success, match_index, conflict_index, .. } => {
                if msg.term > self.current_term {
                    self.step_down(msg.term, None, out);
                    return;
                }
                if self.role != CoreRole::Leader || msg.term != self.current_term {
                    return;
                }
                let Some(prog) = self.peers.get_mut(&msg.from) else { return };
                if success {
                    prog.probing = false;
                    prog.snapshot_inflight = false;
                    if match_index > prog.match_index {
                        prog.match_index = match_index;
                    }
                    prog.next_index = prog.next_index.max(match_index + 1);
                    self.advance_leader_commit(&term_lookup);
                } else {
                    if !prog.probing || self.tick_count >= prog.probe_tick + 2 {
                        prog.probing = true;
                        prog.probe_tick = self.tick_count;
                        let target = if conflict_index > 0 {
                            conflict_index.min(prog.next_index.saturating_sub(1))
                        } else {
                            prog.next_index.saturating_sub(1)
                        };
                        prog.next_index = target.max(1);
                    }
                    if prog.next_index <= self.purged_index && !prog.snapshot_inflight {
                        prog.snapshot_inflight = true;
                        out.need_snapshot_to.push(msg.from);
                    }
                }
            }
        }
    }

    fn advance_leader_commit<F>(&mut self, term_lookup: &F)
    where
        F: Fn(u64) -> Option<u64>,
    {
        let mut indices: Vec<u64> = Vec::with_capacity(self.voters.len());
        indices.push(self.last_index);
        for (&peer, prog) in &self.peers {
            if self.voters.contains(&peer) {
                indices.push(prog.match_index);
            }
        }
        indices.sort_unstable_by(|a, b| b.cmp(a));
        let quorum_idx = indices.get(self.quorum() - 1).copied().unwrap_or(self.commit_index);
        if quorum_idx > self.commit_index {
            // Raft §5.4.2: Leader only advances commit_index for entries from its own current_term.
            let t = self
                .mem_log
                .get(&quorum_idx)
                .map(|e| e.term)
                .or_else(|| term_lookup(quorum_idx));
            if t == Some(self.current_term) {
                self.commit_index = quorum_idx;
            }
        }
    }

    pub fn finalize_ready<F>(&mut self, read_entries: F, out: &mut ReadyOutput)
    where
        F: Fn(u64, usize) -> Vec<WalEntry>,
    {
        if self.hs_dirty {
            out.hard_state_changed = true;
            out.force_sync_hard_state = self.hs_force_sync;
            self.hs_dirty = false;
            self.hs_force_sync = false;
        }
        if self.commit_index > self.emitted_index {
            let start = self.emitted_index + 1;
            let count = (self.commit_index - self.emitted_index) as usize;
            let mut entries = Vec::with_capacity(count.min(256));
            let mut cursor = start;
            while cursor <= self.commit_index && entries.len() < 256 {
                if let Some(e) = self.mem_log.get(&cursor) {
                    entries.push(e.clone());
                    cursor += 1;
                } else {
                    let batch = read_entries(cursor, (self.commit_index - cursor + 1) as usize);
                    if batch.is_empty() {
                        break;
                    }
                    cursor = batch.last().map_or(cursor + 1, |e| e.index + 1);
                    entries.extend(batch);
                }
            }
            if let Some(last) = entries.last() {
                self.emitted_index = last.index;
            }
            out.committed_entries = entries;
            self.trim_mem_log();
        }
    }

    pub fn mark_snapshot_done(&mut self, peer: NodeId, snap_index: u64, ok: bool) {
        if let Some(prog) = self.peers.get_mut(&peer) {
            prog.snapshot_inflight = false;
            if ok {
                prog.probing = false;
                prog.match_index = prog.match_index.max(snap_index);
                prog.next_index = prog.next_index.max(snap_index + 1);
            } else {
                prog.probing = true;
                prog.probe_tick = self.tick_count;
            }
        }
    }

    pub fn on_snapshot_installed(&mut self, snap_index: u64, snap_term: u64) {
        if snap_index >= self.commit_index {
            self.purged_index = snap_index;
            self.purged_term = snap_term;
            self.last_index = snap_index;
            self.last_term = snap_term;
            self.commit_index = snap_index;
            self.emitted_index = snap_index;
            self.applied_index = snap_index;
            self.mem_log.clear();
        }
    }

    pub fn on_purged(&mut self, purged_index: u64, purged_term: u64) {
        if purged_index > self.purged_index {
            self.purged_index = purged_index;
            self.purged_term = purged_term;
            self.mem_log.retain(|&idx, _| idx > purged_index);
        }
    }

    pub fn mem_entry(&self, index: u64) -> Option<WalEntry> {
        self.mem_log.get(&index).cloned()
    }
}
