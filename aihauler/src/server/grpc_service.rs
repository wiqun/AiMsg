use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use tonic::{Request, Response, Status};

use crate::cluster::ClusterNode;
use crate::codec::{MsgStatus, QueueKind};
use crate::common::{Error, ServerConfig, fnv1a_64};
use crate::engine::{DeleteMsgItem, NotifyKey, QueueEngine, ReceivedItem, SendItem};
use crate::protocol::{err_to_status, msg_status_from_proto, msg_status_to_proto, pb};
use crate::server::long_poll::LongPollHub;

pub enum Backend {
    Standalone(Arc<QueueEngine>),
    Cluster(Arc<ClusterNode>),
}

pub struct TransPipeGrpc {
    backend: Backend,
    cfg: ServerConfig,
    hub: Arc<LongPollHub>,
}

impl TransPipeGrpc {
    pub fn new(backend: Backend, cfg: ServerConfig, hub: Arc<LongPollHub>) -> Self {
        Self { backend, cfg, hub }
    }

    fn engine(&self) -> &QueueEngine {
        match &self.backend {
            Backend::Standalone(e) => e,
            Backend::Cluster(n) => &n.engine,
        }
    }
}

fn to_recv_proto(it: ReceivedItem) -> pb::ReceivedMessageProto {
    pb::ReceivedMessageProto {
        app_id: it.app_id,
        msg_key: it.msg_key,
        msg_data: it.msg_data,
        status: msg_status_to_proto(it.status),
        delivery_count: it.delivery_count,
        part_index: it.part_index as u32,
        trace_context: it.trace_context,
    }
}

#[tonic::async_trait]
impl pb::trans_pipe_service_server::TransPipeService for TransPipeGrpc {
    async fn send_message(
        &self,
        req: Request<pb::SendMessageRequest>,
    ) -> Result<Response<pb::SendMessageResponse>, Status> {
        let r = req.into_inner();
        let item = SendItem {
            to_app_id: r.to_app_id,
            msg_key: r.msg_key,
            msg_data: r.msg_data,
            delay_ms: r.delay_ms,
            trace_context: r.trace_context,
        };
        let created = match &self.backend {
            Backend::Standalone(e) => {
                let eng = Arc::clone(e);
                tokio::task::spawn_blocking(move || eng.send_message(&item))
                    .await
                    .map_err(|err| Status::internal(err.to_string()))?
                    .map_err(err_to_status)?
            }
            Backend::Cluster(n) => n.send_message(&item).await.map_err(err_to_status)?,
        };
        Ok(Response::new(pb::SendMessageResponse { created }))
    }

    async fn send_messages_batch(
        &self,
        req: Request<pb::SendMessagesBatchRequest>,
    ) -> Result<Response<pb::SendMessagesBatchResponse>, Status> {
        let items: Vec<SendItem> = req
            .into_inner()
            .messages
            .into_iter()
            .map(|r| SendItem {
                to_app_id: r.to_app_id,
                msg_key: r.msg_key,
                msg_data: r.msg_data,
                delay_ms: r.delay_ms,
                trace_context: r.trace_context,
            })
            .collect();
        let created = match &self.backend {
            Backend::Standalone(e) => {
                let eng = Arc::clone(e);
                tokio::task::spawn_blocking(move || eng.send_messages_batch(&items))
                    .await
                    .map_err(|err| Status::internal(err.to_string()))?
                    .map_err(err_to_status)?
            }
            Backend::Cluster(n) => n.send_messages_batch(&items).await.map_err(err_to_status)?,
        };
        Ok(Response::new(pb::SendMessagesBatchResponse { created }))
    }

    async fn receive_messages(
        &self,
        req: Request<pb::ReceiveMessagesRequest>,
    ) -> Result<Response<pb::ReceiveMessagesResponse>, Status> {
        let r = req.into_inner();
        let status = msg_status_from_proto(r.status);
        let max_count = r.max_count.max(0) as usize;
        let wait_ms = (r.wait_timeout_ms.max(0) as u64).min(self.cfg.max_long_poll_wait_ms);
        let items = self
            .receive_with_long_poll(&r.app_id, QueueKind::Msg, status, max_count, wait_ms)
            .await
            .map_err(err_to_status)?;
        Ok(Response::new(pb::ReceiveMessagesResponse {
            messages: items.into_iter().map(to_recv_proto).collect(),
        }))
    }

    async fn delete_messages(
        &self,
        req: Request<pb::DeleteMessagesRequest>,
    ) -> Result<Response<pb::DeleteMessagesResponse>, Status> {
        let items: Vec<DeleteMsgItem> = req
            .into_inner()
            .items
            .into_iter()
            .map(|x| DeleteMsgItem {
                app_id: x.app_id,
                msg_key: x.msg_key,
                delivery_count: x.delivery_count,
            })
            .collect();
        let results = match &self.backend {
            Backend::Standalone(e) => {
                let eng = Arc::clone(e);
                tokio::task::spawn_blocking(move || eng.delete_messages(&items))
                    .await
                    .map_err(|err| Status::internal(err.to_string()))?
                    .map_err(err_to_status)?
            }
            Backend::Cluster(n) => n.delete_messages(&items).await.map_err(err_to_status)?,
        };
        Ok(Response::new(pb::DeleteMessagesResponse { results }))
    }

    async fn reconsume_message(
        &self,
        req: Request<pb::ReconsumeMessageRequest>,
    ) -> Result<Response<pb::ReconsumeMessageResponse>, Status> {
        let r = req.into_inner();
        let res = match &self.backend {
            Backend::Standalone(e) => {
                let eng = Arc::clone(e);
                tokio::task::spawn_blocking(move || {
                    eng.reconsume_message(&r.app_id, &r.msg_key, r.delivery_count)
                })
                .await
                .map_err(|err| Status::internal(err.to_string()))?
                .map_err(err_to_status)?
            }
            Backend::Cluster(n) => n
                .reconsume_message(&r.app_id, &r.msg_key, r.delivery_count)
                .await
                .map_err(err_to_status)?,
        };
        Ok(Response::new(pb::ReconsumeMessageResponse {
            result: res.code,
            next_status: msg_status_to_proto(res.next_status),
            next_ready_at_ms: res.next_ready_at_ms,
        }))
    }

    async fn create_transaction(
        &self,
        req: Request<pb::CreateTransactionRequest>,
    ) -> Result<Response<pb::CreateTransactionResponse>, Status> {
        let r = req.into_inner();
        let app_id = r.app_id.clone();
        let tx_id = r.tx_id.clone();
        let part = match &self.backend {
            Backend::Standalone(e) => {
                let eng = Arc::clone(e);
                tokio::task::spawn_blocking(move || {
                    eng.create_transaction(&r.app_id, &r.tx_id, &r.db_data, &r.trace_context)
                })
                .await
                .map_err(|err| Status::internal(err.to_string()))?
                .map_err(err_to_status)?
            }
            Backend::Cluster(n) => n
                .create_transaction(&r.app_id, &r.tx_id, &r.db_data, &r.trace_context)
                .await
                .map_err(err_to_status)?,
        };
        Ok(Response::new(pb::CreateTransactionResponse {
            app_id,
            tx_id,
            part_index: part as u32,
        }))
    }

    async fn receive_timeout_transactions(
        &self,
        req: Request<pb::ReceiveTimeoutTransactionsRequest>,
    ) -> Result<Response<pb::ReceiveMessagesResponse>, Status> {
        let r = req.into_inner();
        let max_count = r.max_count.max(0) as usize;
        let wait_ms = (r.wait_timeout_ms.max(0) as u64).min(self.cfg.max_long_poll_wait_ms);
        let items = self
            .receive_with_long_poll(&r.app_id, QueueKind::Trans, MsgStatus::Trans, max_count, wait_ms)
            .await
            .map_err(err_to_status)?;
        Ok(Response::new(pb::ReceiveMessagesResponse {
            messages: items.into_iter().map(to_recv_proto).collect(),
        }))
    }

    async fn delete_transactions(
        &self,
        req: Request<pb::DeleteTransactionsRequest>,
    ) -> Result<Response<pb::DeleteTransactionsResponse>, Status> {
        let pairs: Vec<(String, String)> = req
            .into_inner()
            .items
            .into_iter()
            .map(|x| (x.app_id, x.tx_id))
            .collect();
        let results = match &self.backend {
            Backend::Standalone(e) => {
                let eng = Arc::clone(e);
                tokio::task::spawn_blocking(move || eng.delete_transactions(&pairs))
                    .await
                    .map_err(|err| Status::internal(err.to_string()))?
                    .map_err(err_to_status)?
            }
            Backend::Cluster(n) => n.delete_transactions(&pairs).await.map_err(err_to_status)?,
        };
        Ok(Response::new(pb::DeleteTransactionsResponse { results }))
    }

    async fn clear(
        &self,
        req: Request<pb::ClearRequest>,
    ) -> Result<Response<pb::ClearResponse>, Status> {
        if !self.cfg.allow_clear {
            return Err(err_to_status(Error::PermissionDenied(
                "Clear RPC is disabled in this environment".into(),
            )));
        }
        let app_id = req.into_inner().app_id;
        match &self.backend {
            Backend::Standalone(e) => {
                let eng = Arc::clone(e);
                tokio::task::spawn_blocking(move || eng.clear(&app_id))
                    .await
                    .map_err(|err| Status::internal(err.to_string()))?
                    .map_err(err_to_status)?;
            }
            Backend::Cluster(n) => {
                n.clear(&app_id).await.map_err(err_to_status)?;
            }
        }
        Ok(Response::new(pb::ClearResponse { ok: true }))
    }

    async fn get_stats(
        &self,
        _req: Request<pb::GetStatsRequest>,
    ) -> Result<Response<pb::GetStatsResponse>, Status> {
        let eng = self.engine();
        let _ = eng.db().storage_metrics();
        let m = eng.metrics();
        let (route_epoch, node_id) = match &self.backend {
            Backend::Standalone(_) => (0, 0),
            Backend::Cluster(n) => (n.route.load().route_epoch, n.node_id),
        };
        Ok(Response::new(pb::GetStatsResponse {
            total_enqueued: m.enqueued_total.load(Ordering::Relaxed),
            total_dedup_skipped: m.dedup_skipped_total.load(Ordering::Relaxed),
            total_received: m.received_total.load(Ordering::Relaxed),
            total_deleted: m.deleted_total.load(Ordering::Relaxed),
            total_reconsumed: m.reconsumed_total.load(Ordering::Relaxed),
            total_dead_lettered: m.dead_lettered_total.load(Ordering::Relaxed),
            total_fenced_rejects: m.fenced_rejects_total.load(Ordering::Relaxed),
            total_tx_created: m.tx_created_total.load(Ordering::Relaxed),
            total_tx_timed_out: m.tx_timed_out_total.load(Ordering::Relaxed),
            total_tx_deleted: m.tx_deleted_total.load(Ordering::Relaxed),
            total_ready_sst_unloaded: m.ready_sst_unloaded_total.load(Ordering::Relaxed),
            total_range_gc_runs: m.range_gc_runs_total.load(Ordering::Relaxed),
            aidb_sst_bytes: m.aidb_sst_bytes.load(Ordering::Relaxed),
            aidb_memtable_bytes: m.aidb_memtable_bytes.load(Ordering::Relaxed),
            raft_durable_flush_failures: m.raft_durable_flush_failures_total.load(Ordering::Relaxed),
            raft_applied_durable_lag: m.raft_applied_durable_lag.load(Ordering::Relaxed),
            aidb_background_error: m.aidb_background_error.load(Ordering::Relaxed),
            route_epoch,
            node_id,
        }))
    }

    async fn get_route_topology(
        &self,
        _req: Request<pb::GetRouteTopologyRequest>,
    ) -> Result<Response<pb::GetRouteTopologyResponse>, Status> {
        match &self.backend {
            Backend::Standalone(_) => Ok(Response::new(pb::GetRouteTopologyResponse {
                route_epoch: 1,
                nodes: vec![pb::NodeEndpointProto {
                    node_id: 1,
                    grpc_addr: self.cfg.grpc_addr.clone(),
                    raft_addr: String::new(),
                }],
                vslot_groups: vec![1; crate::common::NUM_VSLOTS],
                groups: vec![pb::GroupRouteProto {
                    group_id: 1,
                    leader_node_id: 1,
                    peers: vec![1],
                }],
            })),
            Backend::Cluster(n) => {
                let r = n.route.load();
                let nodes = r
                    .nodes
                    .values()
                    .map(|ep| pb::NodeEndpointProto {
                        node_id: ep.node_id,
                        grpc_addr: ep.grpc_addr.clone(),
                        raft_addr: ep.raft_addr.clone(),
                    })
                    .collect();
                let groups = r
                    .group_peers
                    .iter()
                    .map(|(&gid, peers)| pb::GroupRouteProto {
                        group_id: gid,
                        leader_node_id: r.group_leaders.get(&gid).copied().unwrap_or(0),
                        peers: peers.iter().copied().collect(),
                    })
                    .collect();
                Ok(Response::new(pb::GetRouteTopologyResponse {
                    route_epoch: r.route_epoch,
                    nodes,
                    vslot_groups: r.vslot_groups.clone(),
                    groups,
                }))
            }
        }
    }
}

impl TransPipeGrpc {
    async fn receive_with_long_poll(
        &self,
        app_id: &str,
        kind: QueueKind,
        status: MsgStatus,
        max_count: usize,
        wait_ms: u64,
    ) -> crate::common::Result<Vec<ReceivedItem>> {
        let notify_key = NotifyKey {
            app_hash: fnv1a_64(app_id.as_bytes()),
            kind,
            status,
        };
        let deadline = Instant::now() + Duration::from_millis(wait_ms);
        loop {
            let seen = self.hub.snapshot_seq(notify_key);
            let (items, earliest_future) = match &self.backend {
                Backend::Standalone(e) => {
                    let eng = Arc::clone(e);
                    let app = app_id.to_string();
                    let res = tokio::task::spawn_blocking(move || {
                        eng.receive_once(&app, kind, status, max_count)
                    })
                    .await
                    .map_err(|err| Error::Internal(err.to_string()))??;
                    (res.items, res.earliest_future_ms)
                }
                Backend::Cluster(n) => n.receive_once(app_id, kind, status, max_count).await?,
            };
            if !items.is_empty() || wait_ms == 0 {
                return Ok(items);
            }
            let now_inst = Instant::now();
            if now_inst >= deadline {
                return Ok(Vec::new());
            }
            let mut sleep_dur = deadline.saturating_duration_since(now_inst);
            if let Some(next_ms) = earliest_future {
                let delta = (next_ms - self.engine().clock().now_ms()).max(1) as u64;
                sleep_dur = sleep_dur.min(Duration::from_millis(delta));
            }
            self.hub.wait_for_change(notify_key, seen, sleep_dur).await;
        }
    }
}
