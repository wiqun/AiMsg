use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

use arc_swap::ArcSwap;
use bytes::Bytes;
use tokio::sync::oneshot;

use crate::codec::{MsgStatus, QueueKind, StorageBatch};
use crate::cluster::durable_barrier::DurableApplyBarrier;
use crate::cluster::ready_driver::{DriverCmd, ReadyDriverDeps, ReadyDriverHandle, spawn_ready_driver};
use crate::cluster::rpc_transport::RpcTransport;
use crate::cluster::shared_wal::NodeSharedWal;
use crate::cluster::types::{GroupId, META_GROUP_ID, NodeEndpoint, RaftPayload, RouteSnapshot};
use crate::common::{
    Clock, ClusterConfig, EngineConfig, Error, MAX_BATCH_MESSAGES, MetricsRegistry, Result,
    StorageConfig, vslot_of,
};
use crate::engine::{
    DeleteMsgItem, QueueEngine, ReceivedItem, ReconsumeResult, SendItem, ShardId,
};
use crate::storage::{DataDB, WalMode};

struct PendingSend {
    item: SendItem,
    tx: oneshot::Sender<Result<bool>>,
}

#[derive(Default)]
struct GroupSendQueue {
    pending: Vec<PendingSend>,
    drainer_active: bool,
}

/// Production MultiRaft cluster node integrating `DataDB`, `QueueEngine`, `NodeSharedWal`,
/// `DurableApplyBarrier`, synchronous `ReadyDriver`, and `RpcTransport`.
pub struct ClusterNode {
    pub node_id: u64,
    pub cfg: ClusterConfig,
    pub data_db: Arc<DataDB>,
    pub engine: Arc<QueueEngine>,
    pub wal: Arc<NodeSharedWal>,
    pub barrier: DurableApplyBarrier,
    pub route: Arc<ArcSwap<RouteSnapshot>>,
    pub metrics: Arc<MetricsRegistry>,
    driver: ReadyDriverHandle,
    group_locks: parking_lot::Mutex<rustc_hash::FxHashMap<GroupId, Arc<tokio::sync::Mutex<()>>>>,
    send_queues: parking_lot::Mutex<rustc_hash::FxHashMap<GroupId, Arc<parking_lot::Mutex<GroupSendQueue>>>>,
    _rpc: Arc<RpcTransport>,
}

impl ClusterNode {
    pub async fn start(
        data_dir: impl AsRef<Path>,
        storage_cfg: &StorageConfig,
        engine_cfg: EngineConfig,
        cluster_cfg: ClusterConfig,
        clock: Arc<Clock>,
        metrics: Arc<MetricsRegistry>,
        on_notify: Option<crate::engine::NotifyFn>,
    ) -> Result<Arc<Self>> {
        cluster_cfg.validate()?;
        let dir = data_dir.as_ref();
        std::fs::create_dir_all(dir)?;

        let wal_mode = if cluster_cfg.disable_data_wal {
            WalMode::WalFree
        } else {
            WalMode::LocalWal { sync: storage_cfg.sync_wal }
        };
        let data_db = Arc::new(DataDB::open(dir.join("data_db"), storage_cfg, wal_mode, Arc::clone(&metrics))?);
        let engine = Arc::new(QueueEngine::new(
            Arc::clone(&data_db),
            engine_cfg,
            clock,
            Arc::clone(&metrics),
            on_notify.clone(),
        )?);
        let wal = Arc::new(NodeSharedWal::open(
            dir.join("raft_wal"),
            cluster_cfg.wal_segment_bytes,
            cluster_cfg.wal_max_sealed_segments,
            cluster_cfg.raft_sync_log,
            Arc::clone(&metrics),
        )?);
        let barrier = DurableApplyBarrier::new(
            Arc::clone(&data_db),
            Arc::clone(&metrics),
            cluster_cfg.disable_data_wal,
        );

        let mut nodes_map = BTreeMap::new();
        let mut peer_addrs = BTreeMap::new();
        for (&nid, p) in &cluster_cfg.peers {
            nodes_map.insert(
                nid,
                NodeEndpoint {
                    node_id: nid,
                    grpc_addr: p.grpc_addr.clone(),
                    raft_addr: p.raft_addr.clone(),
                },
            );
            peer_addrs.insert(nid, p.raft_addr.clone());
        }
        let route_snap = RouteSnapshot::bootstrap(nodes_map, cluster_cfg.num_groups);
        let route = Arc::new(ArcSwap::from_pointee(route_snap));

        let rpc = RpcTransport::new(peer_addrs, tokio::runtime::Handle::current());
        let my_raft_addr = cluster_cfg
            .peers
            .get(&cluster_cfg.node_id)
            .map(|p| p.raft_addr.clone())
            .ok_or_else(|| Error::InvalidArgument("local node_id missing from peers".into()))?;

        let notify_cb = on_notify.clone();
        let on_group_applied: Arc<dyn Fn(GroupId) + Send + Sync> = Arc::new(move |_gid| {
            if let Some(cb) = &notify_cb {
                // Trigger wakeups across waiting consumers when replicated entries land.
                cb(&[]);
            }
        });

        let driver = spawn_ready_driver(ReadyDriverDeps {
            cfg: cluster_cfg.clone(),
            data_db: Arc::clone(&data_db),
            engine: Arc::clone(&engine),
            wal: Arc::clone(&wal),
            barrier: barrier.clone(),
            rpc: Arc::clone(&rpc),
            route: Arc::clone(&route),
            runtime_handle: tokio::runtime::Handle::current(),
            on_group_applied,
        })?;

        let q_batch = driver.queue.clone();
        let q_snap = driver.queue.clone();
        rpc.start_server(
            &my_raft_addr,
            Arc::new(move |msgs| q_batch.push(DriverCmd::InboundBatch(msgs))),
            Arc::new(move |group_id, term, leader_id, last_idx, last_term, chunks| {
                let (tx, rx) = oneshot::channel();
                q_snap.push(DriverCmd::InstallSnapshot {
                    group_id,
                    term,
                    leader_id,
                    last_included_index: last_idx,
                    last_included_term: last_term,
                    chunks,
                    done: tx,
                });
                rx
            }),
        )
        .await?;

        Ok(Arc::new(Self {
            node_id: cluster_cfg.node_id,
            cfg: cluster_cfg,
            data_db,
            engine,
            wal,
            barrier,
            route,
            metrics,
            driver,
            group_locks: parking_lot::Mutex::new(rustc_hash::FxHashMap::default()),
            send_queues: parking_lot::Mutex::new(rustc_hash::FxHashMap::default()),
            _rpc: rpc,
        }))
    }

    pub fn group_for_shard(&self, sid: ShardId) -> GroupId {
        let vs = vslot_of(sid.app_hash, sid.kind as u8, sid.part);
        self.route.load().group_for_vslot(vs)
    }

    pub async fn propose_batch(&self, group_id: GroupId, batch: &StorageBatch) -> Result<()> {
        if batch.is_empty() {
            return Ok(());
        }
        let encoded = batch
            .encode()
            .map_err(|e| Error::Protocol(format!("encode batch: {e}")))?;
        let (tx, rx) = oneshot::channel();
        self.driver.queue.push(DriverCmd::Propose {
            group_id,
            payload: RaftPayload::DataBatch(Bytes::from(encoded)),
            done: tx,
        });
        rx.await
            .map_err(|_| Error::Unavailable("ready driver closed".into()))?
    }

    fn group_lock(&self, gid: GroupId) -> Arc<tokio::sync::Mutex<()>> {
        let mut map = self.group_locks.lock();
        Arc::clone(map.entry(gid).or_insert_with(|| Arc::new(tokio::sync::Mutex::new(()))))
    }

    fn send_queue(&self, gid: GroupId) -> Arc<parking_lot::Mutex<GroupSendQueue>> {
        let mut map = self.send_queues.lock();
        Arc::clone(
            map.entry(gid)
                .or_insert_with(|| Arc::new(parking_lot::Mutex::new(GroupSendQueue::default()))),
        )
    }

    fn clone_err(err: &Error) -> Error {
        match err {
            Error::NotLeader { group_id, leader_id, leader_addr, route_epoch } => Error::NotLeader {
                group_id: *group_id,
                leader_id: *leader_id,
                leader_addr: leader_addr.clone(),
                route_epoch: *route_epoch,
            },
            Error::InvalidArgument(m) => Error::InvalidArgument(m.clone()),
            Error::AlreadyExists(m) => Error::AlreadyExists(m.clone()),
            Error::NotFound(m) => Error::NotFound(m.clone()),
            Error::PermissionDenied(m) => Error::PermissionDenied(m.clone()),
            Error::WriteStall(m) => Error::WriteStall(m.clone()),
            Error::Unavailable(m) => Error::Unavailable(m.clone()),
            Error::Storage(m) => Error::Storage(m.clone()),
            Error::Protocol(m) => Error::Protocol(m.clone()),
            Error::Internal(m) => Error::Internal(m.clone()),
            Error::Io(e) => Error::Unavailable(e.to_string()),
        }
    }

    pub async fn send_message(self: &Arc<Self>, item: &SendItem) -> Result<bool> {
        QueueEngine::validate_send_item(item)?;
        let sid = self.engine.shard_of(&item.to_app_id, QueueKind::Msg, &item.msg_key);
        let gid = self.group_for_shard(sid);
        self.ensure_leader(gid)?;

        let (tx, rx) = oneshot::channel();
        let sq_arc = self.send_queue(gid);
        let should_drain = {
            let mut sq = sq_arc.lock();
            sq.pending.push(PendingSend { item: item.clone(), tx });
            if sq.drainer_active {
                false
            } else {
                sq.drainer_active = true;
                true
            }
        };

        if should_drain {
            let node = Arc::clone(self);
            tokio::spawn(async move {
                node.drain_group_sends(gid, sq_arc).await;
            });
        }
        rx.await
            .map_err(|_| Error::Unavailable("group send drainer closed".into()))?
    }

    async fn drain_group_sends(
        &self,
        gid: GroupId,
        sq_arc: Arc<parking_lot::Mutex<GroupSendQueue>>,
    ) {
        let lock = self.group_lock(gid);
        loop {
            let batch: Vec<PendingSend> = {
                let mut sq = sq_arc.lock();
                if sq.pending.is_empty() {
                    sq.drainer_active = false;
                    return;
                }
                let take = sq.pending.len().min(MAX_BATCH_MESSAGES);
                sq.pending.drain(..take).collect()
            };
            let _guard = lock.lock().await;
            if let Err(err) = self.ensure_leader(gid) {
                for p in batch {
                    let _ = p.tx.send(Err(Self::clone_err(&err)));
                }
                continue;
            }
            let items: Vec<SendItem> = batch.iter().map(|p| p.item.clone()).collect();
            let mut shard_map: rustc_hash::FxHashMap<ShardId, Vec<usize>> =
                rustc_hash::FxHashMap::default();
            for (idx, it) in items.iter().enumerate() {
                let sid = self.engine.shard_of(&it.to_app_id, QueueKind::Msg, &it.msg_key);
                shard_map.entry(sid).or_default().push(idx);
            }
            let mut combined = StorageBatch::with_capacity(items.len() * 3);
            let mut notify = Vec::new();
            let mut outcomes: Vec<Option<bool>> = vec![None; items.len()];
            let mut plan_err: Option<Error> = None;
            for (sid, idxs) in shard_map {
                match self.engine.plan_send_shard_batch(sid, &items, &idxs) {
                    Ok(planned) => {
                        combined.ops.extend(planned.batch.ops);
                        notify.extend(planned.notify_keys);
                        for (pos, ok) in planned.output.into_iter().enumerate() {
                            outcomes[idxs[pos]] = Some(ok);
                        }
                    }
                    Err(e) => {
                        plan_err = Some(e);
                        break;
                    }
                }
            }
            if let Some(err) = plan_err {
                for p in batch {
                    let _ = p.tx.send(Err(Self::clone_err(&err)));
                }
                continue;
            }
            if !combined.is_empty()
                && let Err(err) = self.propose_batch(gid, &combined).await
            {
                for p in batch {
                    let _ = p.tx.send(Err(Self::clone_err(&err)));
                }
                continue;
            }
            if !notify.is_empty() {
                self.engine.fire_notify(&notify);
            }
            for (idx, p) in batch.into_iter().enumerate() {
                let _ = p.tx.send(Ok(outcomes[idx].unwrap_or(false)));
            }
        }
    }

    pub async fn send_messages_batch(self: &Arc<Self>, items: &[SendItem]) -> Result<Vec<bool>> {
        QueueEngine::validate_batch(items)?;
        if items.is_empty() {
            return Ok(Vec::new());
        }
        let mut results = vec![false; items.len()];
        let mut grouped: BTreeMap<GroupId, Vec<(ShardId, Vec<usize>)>> = BTreeMap::new();
        let mut shard_map: rustc_hash::FxHashMap<ShardId, Vec<usize>> = rustc_hash::FxHashMap::default();
        for (idx, it) in items.iter().enumerate() {
            let sid = self.engine.shard_of(&it.to_app_id, QueueKind::Msg, &it.msg_key);
            shard_map.entry(sid).or_default().push(idx);
        }
        for (sid, idxs) in shard_map {
            let gid = self.group_for_shard(sid);
            self.ensure_leader(gid)?;
            grouped.entry(gid).or_default().push((sid, idxs));
        }

        // Fan out per group in parallel (each acquires only its own group_lock — deadlock-free,
        // zero cross-group HOL blocking, coalesced inside ReadyDriver into 1 WAL fdatasync!).
        let items_arc = Arc::new(items.to_vec());
        let mut join_set = tokio::task::JoinSet::new();
        for (gid, shard_entries) in grouped {
            let node = Arc::clone(self);
            let shared_items = Arc::clone(&items_arc);
            join_set.spawn(async move {
                let lock = node.group_lock(gid);
                let _guard = lock.lock().await;
                let mut combined = StorageBatch::with_capacity(64);
                let mut notify = Vec::new();
                let mut local_out = Vec::new();
                for (sid, idxs) in shard_entries {
                    let planned = node.engine.plan_send_shard_batch(sid, &shared_items, &idxs)?;
                    combined.ops.extend(planned.batch.ops);
                    notify.extend(planned.notify_keys);
                    for (pos, ok) in planned.output.into_iter().enumerate() {
                        local_out.push((idxs[pos], ok));
                    }
                }
                if !combined.is_empty() {
                    node.propose_batch(gid, &combined).await?;
                    node.engine.fire_notify(&notify);
                }
                Ok::<_, Error>(local_out)
            });
        }
        while let Some(res) = join_set.join_next().await {
            let local_out = res.map_err(|e| Error::Internal(e.to_string()))??;
            for (idx, ok) in local_out {
                results[idx] = ok;
            }
        }
        Ok(results)
    }

    pub async fn clear(&self, app_id: &str) -> Result<()> {
        self.ensure_leader(META_GROUP_ID)?;
        let (tx, rx) = oneshot::channel();
        self.driver.queue.push(DriverCmd::Propose {
            group_id: META_GROUP_ID,
            payload: RaftPayload::ClearApp(app_id.to_string()),
            done: tx,
        });
        rx.await
            .map_err(|_| Error::Unavailable("ready driver closed".into()))?
    }

    pub async fn receive_once(
        &self,
        app_id: &str,
        kind: QueueKind,
        status: MsgStatus,
        max_count: usize,
    ) -> Result<(Vec<ReceivedItem>, Option<i64>)> {
        let limit = max_count.min(crate::common::MAX_RECEIVE_COUNT);
        if limit == 0 {
            return Ok((Vec::new(), None));
        }
        let app_hash = crate::common::fnv1a_64(app_id.as_bytes());
        let mut out = Vec::with_capacity(limit.min(64));
        let mut earliest: Option<i64> = None;

        for part in 0..self.engine.config().part_count {
            if out.len() >= limit {
                break;
            }
            let sid = ShardId { app_hash, kind, part };
            let gid = self.group_for_shard(sid);
            if self.route.load().leader_of(gid) != Some(self.node_id) {
                continue;
            }
            let lock = self.group_lock(gid);
            let _guard = lock.lock().await;
            let (planned, next_ts) =
                self.engine.plan_receive_shard(app_id, sid, status, limit - out.len())?;
            if let Some(ts) = next_ts {
                earliest = Some(earliest.map_or(ts, |c| c.min(ts)));
            }
            if !planned.batch.is_empty() {
                if let Err(err) = self.propose_batch(gid, &planned.batch).await {
                    let route = self.route.load();
                    self.engine.reset_cursors_where(|v| route.group_for_vslot(v) == gid);
                    return Err(err);
                }
                self.engine.run_post_gc(&planned.range_gc_targets);
                self.engine.fire_notify(&planned.notify_keys);
            }
            out.extend(planned.output);
        }
        Ok((out, earliest))
    }

    pub async fn delete_messages(&self, items: &[DeleteMsgItem]) -> Result<Vec<i32>> {
        if items.is_empty() {
            return Ok(Vec::new());
        }
        let mut results = vec![0i32; items.len()];
        let mut shard_map: rustc_hash::FxHashMap<ShardId, Vec<usize>> = rustc_hash::FxHashMap::default();
        for (idx, it) in items.iter().enumerate() {
            let sid = self.engine.shard_of(&it.app_id, QueueKind::Msg, &it.msg_key);
            shard_map.entry(sid).or_default().push(idx);
        }
        for (sid, idxs) in shard_map {
            let gid = self.group_for_shard(sid);
            self.ensure_leader(gid)?;
            let lock = self.group_lock(gid);
            let _guard = lock.lock().await;
            let planned = self.engine.plan_delete_messages_shard(sid, items, &idxs)?;
            if !planned.batch.is_empty() {
                self.propose_batch(gid, &planned.batch).await?;
            }
            for (pos, code) in planned.output.into_iter().enumerate() {
                results[idxs[pos]] = code;
            }
        }
        Ok(results)
    }

    pub async fn reconsume_message(
        &self,
        app_id: &str,
        msg_key: &str,
        dc: u32,
    ) -> Result<ReconsumeResult> {
        let sid = self.engine.shard_of(app_id, QueueKind::Msg, msg_key);
        let gid = self.group_for_shard(sid);
        self.ensure_leader(gid)?;
        let lock = self.group_lock(gid);
        let _guard = lock.lock().await;
        let planned = self.engine.plan_reconsume_message(app_id, msg_key, dc)?;
        if !planned.batch.is_empty() {
            self.propose_batch(gid, &planned.batch).await?;
            self.engine.fire_notify(&planned.notify_keys);
        }
        Ok(planned.output)
    }

    pub async fn create_transaction(
        &self,
        app_id: &str,
        tx_id: &str,
        db_data: &[u8],
        trace: &[u8],
    ) -> Result<u8> {
        let sid = self.engine.shard_of(app_id, QueueKind::Trans, tx_id);
        let gid = self.group_for_shard(sid);
        self.ensure_leader(gid)?;
        let lock = self.group_lock(gid);
        let _guard = lock.lock().await;
        let planned = self.engine.plan_create_transaction(app_id, tx_id, db_data, trace)?;
        self.propose_batch(gid, &planned.batch).await?;
        self.engine.fire_notify(&planned.notify_keys);
        Ok(planned.output)
    }

    pub async fn delete_transactions(&self, items: &[(String, String)]) -> Result<Vec<i32>> {
        if items.is_empty() {
            return Ok(Vec::new());
        }
        let mut results = vec![0i32; items.len()];
        let mut shard_map: rustc_hash::FxHashMap<ShardId, Vec<usize>> = rustc_hash::FxHashMap::default();
        for (idx, (app, tx_id)) in items.iter().enumerate() {
            let sid = self.engine.shard_of(app, QueueKind::Trans, tx_id);
            shard_map.entry(sid).or_default().push(idx);
        }
        for (sid, idxs) in shard_map {
            let gid = self.group_for_shard(sid);
            self.ensure_leader(gid)?;
            let lock = self.group_lock(gid);
            let _guard = lock.lock().await;
            let planned = self.engine.plan_delete_transactions_shard(sid, items, &idxs)?;
            if !planned.batch.is_empty() {
                self.propose_batch(gid, &planned.batch).await?;
            }
            for (pos, code) in planned.output.into_iter().enumerate() {
                results[idxs[pos]] = code;
            }
        }
        Ok(results)
    }

    pub fn ensure_leader(&self, gid: GroupId) -> Result<()> {
        let route = self.route.load();
        if route.leader_of(gid) == Some(self.node_id) {
            return Ok(());
        }
        let lid = route.leader_of(gid);
        let laddr = lid.and_then(|id| route.grpc_addr_of(id).map(str::to_string));
        Err(Error::NotLeader {
            group_id: gid,
            leader_id: lid,
            leader_addr: laddr,
            route_epoch: route.route_epoch,
        })
    }

    pub fn shutdown(&self) {
        self.driver.shutdown();
        let _ = self.barrier.flush_all_sync();
    }
}
