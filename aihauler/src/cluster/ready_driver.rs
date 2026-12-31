use std::collections::{BTreeSet, VecDeque};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use arc_swap::ArcSwap;
use bytes::Bytes;
use rustc_hash::FxHashMap;
use tokio::sync::oneshot;

use crate::codec::StorageBatch;
use crate::cluster::durable_barrier::DurableApplyBarrier;
use crate::cluster::raft_core::{CoreConfig, CoreRole, RaftCore, RaftWireMsg, ReadyOutput};
use crate::cluster::rpc_transport::RpcTransport;
use crate::cluster::shared_wal::{NodeSharedWal, WalEntry, WalWriteOp};
use crate::cluster::shared_wal_io::{WalHardState, WalRecordKind};
use crate::cluster::types::{
    BarrierLogId, GroupId, GroupPersistedMeta, META_GROUP_ID, NodeId, RAFT_META_TAG_RUNTIME,
    RAFT_META_TAG_ROUTE, RaftPayload, RouteSnapshot,
};
use crate::common::{ClusterConfig, Error, Result, vslot_of};
use crate::engine::QueueEngine;
use crate::storage::{DataDB};

pub enum DriverCmd {
    Propose {
        group_id: GroupId,
        payload: RaftPayload,
        done: oneshot::Sender<Result<()>>,
    },
    InboundBatch(Vec<RaftWireMsg>),
    InstallSnapshot {
        group_id: GroupId,
        term: u64,
        leader_id: NodeId,
        last_included_index: u64,
        last_included_term: u64,
        chunks: Vec<Vec<u8>>,
        done: oneshot::Sender<Result<()>>,
    },
    SnapshotDone {
        group_id: GroupId,
        peer: NodeId,
        snap_index: u64,
        ok: bool,
    },
    PurgeDone {
        group_id: GroupId,
        purged_index: u64,
        purged_term: u64,
        ok: bool,
    },
    Shutdown,
}

#[derive(Clone)]
pub struct DriverQueue {
    inner: Arc<(Mutex<VecDeque<DriverCmd>>, Condvar)>,
}

impl DriverQueue {
    pub fn new() -> Self {
        Self {
            inner: Arc::new((Mutex::new(VecDeque::new()), Condvar::new())),
        }
    }

    pub fn push(&self, cmd: DriverCmd) {
        let (mu, cv) = &*self.inner;
        if let Ok(mut q) = mu.lock() {
            q.push_back(cmd);
            cv.notify_one();
        }
    }

    fn drain_wait(&self, timeout: Duration) -> Vec<DriverCmd> {
        let (mu, cv) = &*self.inner;
        let Ok(mut q) = mu.lock() else { return Vec::new() };
        if q.is_empty() {
            q = match cv.wait_timeout(q, timeout) {
                Ok((guard, _)) => guard,
                Err(e) => e.into_inner().0,
            };
        }
        q.drain(..).collect()
    }
}

impl Default for DriverQueue {
    fn default() -> Self {
        Self::new()
    }
}

pub struct ReadyDriverHandle {
    pub queue: DriverQueue,
    stop: Arc<AtomicBool>,
    worker: Mutex<Option<JoinHandle<()>>>,
}

impl ReadyDriverHandle {
    pub fn shutdown(&self) {
        self.stop.store(true, Ordering::Release);
        self.queue.push(DriverCmd::Shutdown);
        if let Ok(mut w) = self.worker.lock()
            && let Some(h) = w.take()
        {
            let _ = h.join();
        }
    }
}

struct GroupCtx {
    core: RaftCore,
    pending_proposals: FxHashMap<u64, oneshot::Sender<Result<()>>>,
    purge_in_flight: u64,
}

pub struct ReadyDriverDeps {
    pub cfg: ClusterConfig,
    pub data_db: Arc<DataDB>,
    pub engine: Arc<QueueEngine>,
    pub wal: Arc<NodeSharedWal>,
    pub barrier: DurableApplyBarrier,
    pub rpc: Arc<RpcTransport>,
    pub route: Arc<ArcSwap<RouteSnapshot>>,
    pub runtime_handle: tokio::runtime::Handle,
    pub on_group_applied: Arc<dyn Fn(GroupId) + Send + Sync>,
}

/// Spawn the single synchronous `aihauler-ready-driver` thread driving `MetaRaft` + all `QueueGroup`s.
pub fn spawn_ready_driver(deps: ReadyDriverDeps) -> Result<ReadyDriverHandle> {
    let queue = DriverQueue::new();
    let q_worker = queue.clone();
    let stop = Arc::new(AtomicBool::new(false));
    let stop_worker = Arc::clone(&stop);

    let handle = thread::Builder::new()
        .name("aihauler-ready-driver".into())
        .spawn(move || run_driver_loop(deps, q_worker, stop_worker))
        .map_err(|e| Error::Internal(format!("spawn ready driver: {e}")))?;

    Ok(ReadyDriverHandle {
        queue,
        stop,
        worker: Mutex::new(Some(handle)),
    })
}

fn run_driver_loop(deps: ReadyDriverDeps, queue: DriverQueue, stop: Arc<AtomicBool>) {
    let initial_route = deps.route.load_full();
    let mut groups: FxHashMap<GroupId, GroupCtx> = FxHashMap::default();
    let mut group_ids: Vec<GroupId> = Vec::with_capacity(deps.cfg.num_groups as usize + 1);
    group_ids.push(META_GROUP_ID);
    for gid in 1..=deps.cfg.num_groups {
        group_ids.push(gid);
    }

    for &gid in &group_ids {
        let voters: BTreeSet<NodeId> = initial_route
            .group_peers
            .get(&gid)
            .cloned()
            .unwrap_or_else(|| deps.cfg.peers.keys().copied().collect());
        let (hs, purged_idx, purged_term, _, last_idx, last_term) =
            deps.wal.load_group_snapshot(gid);
        let durable = DurableApplyBarrier::load_persisted_durable(&deps.data_db, gid)
            .ok()
            .flatten();
        let runtime_applied = deps
            .data_db
            .read_raft_meta(gid, RAFT_META_TAG_RUNTIME)
            .ok()
            .flatten()
            .and_then(|b| postcard::from_bytes::<GroupPersistedMeta>(&b).ok())
            .map(|m| m.last_applied_index);

        // When `disable_data_wal = true`, durable watermark is the ONLY crash-safe resume authority!
        let start_applied = if deps.barrier.is_enabled() {
            let d = durable.map_or(purged_idx, |x| x.index.max(purged_idx));
            if let Some(d_id) = durable {
                deps.barrier.restore_durable(gid, d_id);
            }
            d
        } else {
            runtime_applied.unwrap_or(purged_idx).max(purged_idx)
        };

        let core_cfg = CoreConfig {
            group_id: gid,
            node_id: deps.cfg.node_id,
            heartbeat_ticks: deps.cfg.heartbeat_ticks,
            election_min_ticks: deps.cfg.election_min_ticks,
            election_max_ticks: deps.cfg.election_max_ticks,
        };
        let core = RaftCore::new(
            core_cfg,
            voters,
            hs,
            crate::cluster::raft_core::CoreLogState {
                purged_index: purged_idx,
                purged_term,
                last_index: last_idx,
                last_term,
                applied_index: start_applied,
            },
        );
        groups.insert(
            gid,
            GroupCtx {
                core,
                pending_proposals: FxHashMap::default(),
                purge_in_flight: purged_idx,
            },
        );
    }

    let tick_dur = Duration::from_millis(deps.cfg.tick_interval_ms.max(5));
    let mut last_tick = Instant::now();

    while !stop.load(Ordering::Acquire) {
        let now = Instant::now();
        let wait = tick_dur.saturating_sub(now.saturating_duration_since(last_tick));
        let cmds = queue.drain_wait(wait.min(Duration::from_millis(20)));
        let do_tick = now.saturating_duration_since(last_tick) >= tick_dur;
        if do_tick {
            last_tick = Instant::now();
        }

        let mut outputs: FxHashMap<GroupId, ReadyOutput> = FxHashMap::default();

        for cmd in cmds {
            match cmd {
                DriverCmd::Shutdown => break,
                DriverCmd::Propose { group_id, payload, done } => {
                    let Some(gctx) = groups.get_mut(&group_id) else {
                        let _ = done.send(Err(Error::NotFound(format!("unknown group {group_id}"))));
                        continue;
                    };
                    if gctx.core.role != CoreRole::Leader {
                        let route = deps.route.load();
                        let lid = gctx.core.leader_id.or_else(|| route.leader_of(group_id));
                        let laddr = lid.and_then(|id| route.grpc_addr_of(id).map(str::to_string));
                        let _ = done.send(Err(Error::NotLeader {
                            group_id,
                            leader_id: lid,
                            leader_addr: laddr,
                            route_epoch: route.route_epoch,
                        }));
                        continue;
                    }
                    let encoded = match postcard::to_stdvec(&payload) {
                        Ok(b) => Bytes::from(b),
                        Err(e) => {
                            let _ = done.send(Err(Error::Protocol(format!("encode raft payload: {e}"))));
                            continue;
                        }
                    };
                    let out = outputs.entry(group_id).or_default();
                    if let Some(idx) = gctx.core.propose(encoded, out) {
                        gctx.pending_proposals.insert(idx, done);
                    } else {
                        let _ = done.send(Err(Error::NotLeader {
                            group_id,
                            leader_id: gctx.core.leader_id,
                            leader_addr: None,
                            route_epoch: deps.route.load().route_epoch,
                        }));
                    }
                }
                DriverCmd::InboundBatch(msgs) => {
                    for msg in msgs {
                        let gid = msg.group_id;
                        if let Some(gctx) = groups.get_mut(&gid) {
                            let out = outputs.entry(gid).or_default();
                            gctx.core.handle_message(msg, |idx| deps.wal.term_of(gid, idx), out);
                        }
                    }
                }
                DriverCmd::InstallSnapshot {
                    group_id,
                    term,
                    leader_id,
                    last_included_index,
                    last_included_term,
                    chunks,
                    done,
                } => {
                    let res = handle_install_snapshot(
                        &deps,
                        &mut groups,
                        group_id,
                        term,
                        leader_id,
                        last_included_index,
                        last_included_term,
                        chunks,
                    );
                    let _ = done.send(res);
                }
                DriverCmd::SnapshotDone { group_id, peer, snap_index, ok } => {
                    if let Some(gctx) = groups.get_mut(&group_id) {
                        gctx.core.mark_snapshot_done(peer, snap_index, ok);
                    }
                }
                DriverCmd::PurgeDone { group_id, purged_index, purged_term, ok } => {
                    if let Some(gctx) = groups.get_mut(&group_id) {
                        if ok {
                            gctx.core.on_purged(purged_index, purged_term);
                        } else {
                            gctx.purge_in_flight = gctx.core.purged_index;
                        }
                    }
                }
            }
        }

        if do_tick {
            for (&gid, gctx) in &mut groups {
                let out = outputs.entry(gid).or_default();
                gctx.core.tick(|idx| deps.wal.term_of(gid, idx), out);
            }
        }

        // Build replication batches for all leaders with pending entries.
        let mut wal_ops: Vec<WalWriteOp> = Vec::new();
        let mut per_peer_msgs: FxHashMap<NodeId, Vec<RaftWireMsg>> = FxHashMap::default();
        let mut snap_requests: Vec<(GroupId, NodeId, u64)> = Vec::new();
        let mut role_changed_groups: Vec<(GroupId, Option<NodeId>, CoreRole)> = Vec::new();

        for (&gid, gctx) in &mut groups {
            let out = outputs.entry(gid).or_default();
            gctx.core.build_replications(
                |idx| deps.wal.term_of(gid, idx),
                &|from, max| deps.wal.read_entries(gid, from, max).unwrap_or_default(),
                out,
            );
            gctx.core.finalize_ready(
                |from, max| deps.wal.read_entries(gid, from, max).unwrap_or_default(),
                out,
            );
            if out.role_changed {
                role_changed_groups.push((gid, gctx.core.leader_id, gctx.core.role));
                if gctx.core.role != CoreRole::Leader {
                    // Fail pending proposals immediately with NotLeader so clients retry fast!
                    let route = deps.route.load();
                    let lid = gctx.core.leader_id;
                    let laddr = lid.and_then(|id| route.grpc_addr_of(id).map(str::to_string));
                    for (_, tx) in gctx.pending_proposals.drain() {
                        let _ = tx.send(Err(Error::NotLeader {
                            group_id: gid,
                            leader_id: lid,
                            leader_addr: laddr.clone(),
                            route_epoch: route.route_epoch,
                        }));
                    }
                } else {
                    // Newly elected leader must reset in-memory SafeCursor for owned vslots!
                    let route = deps.route.load();
                    deps.engine.reset_cursors_where(|v| route.group_for_vslot(v) == gid);
                }
            }
            for msg in out.outbound_msgs.drain(..) {
                per_peer_msgs.entry(msg.to).or_default().push(msg);
            }
            for peer in out.need_snapshot_to.drain(..) {
                snap_requests.push((gid, peer, gctx.core.current_term));
            }
            if let Some(keep) = out.truncate_after {
                wal_ops.push(WalWriteOp::TruncateAfter { group_id: gid, last_kept_index: keep });
            }
            if !out.append_entries.is_empty() {
                wal_ops.push(WalWriteOp::AppendEntries {
                    group_id: gid,
                    entries: std::mem::take(&mut out.append_entries),
                });
            }
            if out.hard_state_changed {
                wal_ops.push(WalWriteOp::SaveHardState {
                    group_id: gid,
                    state: gctx.core.hard_state(),
                    force_sync: out.force_sync_hard_state,
                });
            }
        }

        // Raft §10.2.1: Dispatch outbound network frames BEFORE local WAL fdatasync!
        for (peer, msgs) in per_peer_msgs {
            deps.rpc.send_batch(peer, msgs);
        }
        if !wal_ops.is_empty()
            && let Err(e) = deps.wal.append_batch(&wal_ops)
        {
            tracing::error!(error = %e, "NodeSharedWal append_batch failed");
        }

        // Update route cache leader hints on role transitions.
        if !role_changed_groups.is_empty() {
            let mut next = (**deps.route.load()).clone();
            let mut changed = false;
            for (gid, lid, role) in role_changed_groups {
                if role == CoreRole::Leader
                    && next.group_leaders.get(&gid).copied() != Some(deps.cfg.node_id)
                {
                    next.group_leaders.insert(gid, deps.cfg.node_id);
                    next.route_epoch += 1;
                    changed = true;
                } else if let Some(l) = lid
                    && next.group_leaders.get(&gid).copied() != Some(l)
                {
                    next.group_leaders.insert(gid, l);
                    changed = true;
                } else if role != CoreRole::Leader
                    && lid.is_none()
                    && next.group_leaders.get(&gid).copied() == Some(deps.cfg.node_id)
                {
                    next.group_leaders.remove(&gid);
                    next.route_epoch += 1;
                    changed = true;
                }
            }
            if changed {
                deps.route.store(Arc::new(next));
            }
        }

        // Apply committed entries deterministically to `DataDB`.
        for (gid, mut out) in outputs {
            if out.committed_entries.is_empty() {
                continue;
            }
            let Some(gctx) = groups.get_mut(&gid) else { continue };
            let mut any_applied = false;
            let mut last_id = None;
            for entry in out.committed_entries.drain(..) {
                let res = apply_committed_entry(&deps, gid, &entry);
                gctx.core.applied_index = gctx.core.applied_index.max(entry.index);
                last_id = Some(BarrierLogId { term: entry.term, index: entry.index });
                if let Some(tx) = gctx.pending_proposals.remove(&entry.index) {
                    let _ = tx.send(res);
                }
                any_applied = true;
            }
            if let Some(applied_id) = last_id {
                deps.barrier.note_applied(gid, applied_id);
                let meta = GroupPersistedMeta {
                    last_applied_index: applied_id.index,
                    last_applied_term: applied_id.term,
                    voters: gctx.core.voters.clone(),
                    learners: BTreeSet::new(),
                };
                if let Ok(encoded) = postcard::to_stdvec(&meta) {
                    let _ = deps.data_db.write_raft_meta_batch(&[(gid, RAFT_META_TAG_RUNTIME, encoded)]);
                }
            }
            if any_applied {
                (deps.on_group_applied)(gid);
            }

            // Trigger barrier-gated WAL purge when log grows past `snapshot_logs_threshold`.
            let lag = gctx.core.applied_index.saturating_sub(gctx.core.purged_index);
            if lag >= deps.cfg.snapshot_logs_threshold {
                let purge_idx = gctx.core.applied_index.saturating_sub(16);
                if purge_idx > gctx.purge_in_flight && purge_idx > gctx.core.purged_index {
                    gctx.purge_in_flight = purge_idx;
                    let purge_term = deps
                        .wal
                        .term_of(gid, purge_idx)
                        .or_else(|| gctx.core.mem_entry(purge_idx).map(|e| e.term))
                        .unwrap_or(gctx.core.current_term);
                    let rx = deps.barrier.enqueue_purge(gid, purge_idx);
                    let wal_c = Arc::clone(&deps.wal);
                    let q_c = queue.clone();
                    deps.runtime_handle.spawn(async move {
                        let ok = matches!(rx.await, Ok(Ok(())))
                            && wal_c
                                .append_batch(&[WalWriteOp::Purge {
                                    group_id: gid,
                                    purged_index: purge_idx,
                                    purged_term: purge_term,
                                    purged_leader_node: 0,
                                }])
                                .is_ok();
                        q_c.push(DriverCmd::PurgeDone {
                            group_id: gid,
                            purged_index: purge_idx,
                            purged_term: purge_term,
                            ok,
                        });
                    });
                }
            }
        }

        // Dispatch async chunked snapshots to severely lagging followers.
        for (gid, peer, term) in snap_requests {
            let db_c = Arc::clone(&deps.data_db);
            let rpc_c = Arc::clone(&deps.rpc);
            let route_snap = deps.route.load_full();
            let barrier_c = deps.barrier.clone();
            let q_c = queue.clone();
            let rt_c = deps.runtime_handle.clone();
            let node_id = deps.cfg.node_id;
            let (snap_idx, snap_term) = groups.get(&gid).map_or((0, 0), |g| {
                let idx = g.core.applied_index;
                let t = deps
                    .wal
                    .term_of(gid, idx)
                    .or_else(|| g.core.mem_entry(idx).map(|e| e.term))
                    .unwrap_or(g.core.current_term);
                (idx, t)
            });
            if snap_idx == 0 {
                queue.push(DriverCmd::SnapshotDone {
                    group_id: gid,
                    peer,
                    snap_index: 0,
                    ok: false,
                });
                continue;
            }
            deps.runtime_handle.spawn_blocking(move || {
                let _ = barrier_c.flush_group_sync(gid);
                let ok = match crate::storage::export_group_snapshot_by_index(
                    &db_c,
                    |app_hash, kind, part| {
                        route_snap.group_for_vslot(vslot_of(app_hash, kind, part)) == gid
                    },
                ) {
                    Ok(chunks) => rt_c
                        .block_on(rpc_c.send_snapshot(
                            peer,
                            crate::cluster::rpc_transport::SnapshotPayload {
                                group_id: gid,
                                term,
                                leader_id: node_id,
                                last_included_index: snap_idx,
                                last_included_term: snap_term,
                                chunks,
                            },
                        ))
                        .is_ok(),
                    Err(_) => false,
                };
                q_c.push(DriverCmd::SnapshotDone {
                    group_id: gid,
                    peer,
                    snap_index: snap_idx,
                    ok,
                });
            });
        }
    }
}

fn apply_committed_entry(deps: &ReadyDriverDeps, gid: GroupId, entry: &WalEntry) -> Result<()> {
    if entry.kind != WalRecordKind::EntryNormal || entry.payload.is_empty() {
        return Ok(());
    }
    let payload: RaftPayload = postcard::from_bytes(&entry.payload)
        .map_err(|e| Error::Protocol(format!("decode raft payload: {e}")))?;
    match payload {
        RaftPayload::DataBatch(raw) => {
            let batch = StorageBatch::decode(&raw)
                .map_err(|e| Error::Protocol(format!("decode storage batch: {e}")))?;
            deps.data_db.apply_batch(&batch)?;
            Ok(())
        }
        RaftPayload::MetaRoute(raw) => {
            let snap: RouteSnapshot = postcard::from_bytes(&raw)
                .map_err(|e| Error::Protocol(format!("decode route snap: {e}")))?;
            if gid == META_GROUP_ID {
                let _ = deps.data_db.write_raft_meta_batch(&[(
                    META_GROUP_ID,
                    RAFT_META_TAG_ROUTE,
                    raw.to_vec(),
                )]);
                deps.route.store(Arc::new(snap));
            }
            Ok(())
        }
        RaftPayload::ClearApp(app_id) => {
            if gid == META_GROUP_ID {
                deps.engine.clear(&app_id)?;
            }
            Ok(())
        }
        RaftPayload::Noop => Ok(()),
    }
}

#[allow(clippy::too_many_arguments)]
fn handle_install_snapshot(
    deps: &ReadyDriverDeps,
    groups: &mut FxHashMap<GroupId, GroupCtx>,
    group_id: GroupId,
    term: u64,
    leader_id: NodeId,
    last_included_index: u64,
    last_included_term: u64,
    chunks: Vec<Vec<u8>>,
) -> Result<()> {
    let Some(gctx) = groups.get_mut(&group_id) else {
        return Err(Error::NotFound(format!("unknown group {group_id}")));
    };
    if term < gctx.core.current_term {
        return Err(Error::Unavailable("stale snapshot term".into()));
    }
    let mut dummy = ReadyOutput::default();
    if term > gctx.core.current_term {
        gctx.core.current_term = term;
        gctx.core.voted_for = None;
    }
    gctx.core.leader_id = Some(leader_id);
    gctx.core.role = CoreRole::Follower;
    dummy.role_changed = true;

    let route = deps.route.load_full();
    crate::storage::install_group_snapshot_by_index(&deps.data_db, &chunks, |app_hash, kind, part| {
        route.group_for_vslot(vslot_of(app_hash, kind, part)) == group_id
    })?;

    // Strict ordering: flush DataDB + durable watermark BEFORE acknowledging snapshot to Leader!
    let log_id = BarrierLogId { term: last_included_term, index: last_included_index };
    deps.barrier.note_applied(group_id, log_id);
    deps.barrier.flush_all_sync()?;

    deps.wal.append_batch(&[
        WalWriteOp::SaveHardState {
            group_id,
            state: WalHardState { current_term: gctx.core.current_term, voted_for: gctx.core.voted_for },
            force_sync: true,
        },
        WalWriteOp::TruncateAfter { group_id, last_kept_index: last_included_index },
        WalWriteOp::Purge {
            group_id,
            purged_index: last_included_index,
            purged_term: last_included_term,
            purged_leader_node: leader_id,
        },
    ])?;
    deps.wal.force_sync()?;

    let mut next_route = (*route).clone();
    if next_route.group_leaders.get(&group_id).copied() != Some(leader_id) {
        next_route.group_leaders.insert(group_id, leader_id);
        next_route.route_epoch += 1;
        deps.route.store(Arc::new(next_route));
    }

    gctx.purge_in_flight = gctx.purge_in_flight.max(last_included_index);
    gctx.core.on_snapshot_installed(last_included_index, last_included_term);
    deps.engine.reset_cursors_where(|v| route.group_for_vslot(v) == group_id);
    (deps.on_group_applied)(group_id);
    Ok(())
}
