use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use bytes::Bytes;
use parking_lot::Mutex;
use rustc_hash::FxHashMap;
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, oneshot};

use crate::cluster::raft_core::RaftWireMsg;
use crate::cluster::types::{GroupId, NodeId};
use crate::common::{Error, Result};

const MAX_FRAME_BYTES: usize = 64 * 1024 * 1024;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum RpcEnvelope {
    MultiRaftBatch(Vec<RaftWireMsg>),
    InstallSnapshotReq {
        group_id: GroupId,
        term: u64,
        leader_id: NodeId,
        last_included_index: u64,
        last_included_term: u64,
        chunks: Vec<Vec<u8>>,
    },
    InstallSnapshotResp {
        ok: bool,
        err: Option<String>,
    },
}

pub type BatchHandler = Arc<dyn Fn(Vec<RaftWireMsg>) + Send + Sync>;
pub type SnapshotHandler = Arc<
    dyn Fn(GroupId, u64, NodeId, u64, u64, Vec<Vec<u8>>) -> oneshot::Receiver<Result<()>>
        + Send
        + Sync,
>;

/// Multiplexed TCP RPC transport carrying oneway `MultiRaftBatch` frames and chunked snapshots.
pub struct RpcTransport {
    peer_addrs: Arc<Mutex<BTreeMap<NodeId, String>>>,
    oneway_txs: Mutex<FxHashMap<NodeId, mpsc::UnboundedSender<Bytes>>>,
    next_req_id: AtomicU64,
    runtime_handle: tokio::runtime::Handle,
}

/// Snapshot header and CRC-framed chunks for `send_snapshot`.
pub struct SnapshotPayload {
    pub group_id: GroupId,
    pub term: u64,
    pub leader_id: NodeId,
    pub last_included_index: u64,
    pub last_included_term: u64,
    pub chunks: Vec<Vec<u8>>,
}

impl RpcTransport {
    pub fn new(
        peer_addrs: BTreeMap<NodeId, String>,
        runtime_handle: tokio::runtime::Handle,
    ) -> Arc<Self> {
        Arc::new(Self {
            peer_addrs: Arc::new(Mutex::new(peer_addrs)),
            oneway_txs: Mutex::new(FxHashMap::default()),
            next_req_id: AtomicU64::new(1),
            runtime_handle,
        })
    }

    pub async fn start_server(
        self: &Arc<Self>,
        bind_addr: &str,
        on_batch: BatchHandler,
        on_snapshot: SnapshotHandler,
    ) -> Result<()> {
        let listener = TcpListener::bind(bind_addr).await?;
        tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else { continue };
                let _ = stream.set_nodelay(true);
                let bh = Arc::clone(&on_batch);
                let sh = Arc::clone(&on_snapshot);
                tokio::spawn(async move {
                    let _ = handle_conn(stream, bh, sh).await;
                });
            }
        });
        Ok(())
    }

    /// Fire-and-forget batched Raft wire messages over persistent peer TCP stream.
    pub fn send_batch(&self, to: NodeId, msgs: Vec<RaftWireMsg>) {
        if msgs.is_empty() {
            return;
        }
        let Ok(body) = postcard::to_stdvec(&RpcEnvelope::MultiRaftBatch(msgs)) else {
            return;
        };
        let frame = Bytes::from(encode_frame(0, &body));
        let mut map = self.oneway_txs.lock();
        if let Some(tx) = map.get(&to)
            && tx.send(frame.clone()).is_ok()
        {
            return;
        }
        let Some(addr) = self.peer_addrs.lock().get(&to).cloned() else { return };
        let (tx, rx) = mpsc::unbounded_channel();
        let _ = tx.send(frame);
        map.insert(to, tx);
        drop(map);
        self.runtime_handle.spawn(peer_writer_loop(addr, rx));
    }

    /// Request-response snapshot transfer with CRC-verified chunks.
    pub async fn send_snapshot(&self, to: NodeId, payload: SnapshotPayload) -> Result<()> {
        let SnapshotPayload {
            group_id,
            term,
            leader_id,
            last_included_index,
            last_included_term,
            chunks,
        } = payload;
        let addr = self
            .peer_addrs
            .lock()
            .get(&to)
            .cloned()
            .ok_or_else(|| Error::NotFound(format!("unknown peer {to}")))?;
        let mut stream = TcpStream::connect(&addr).await?;
        let _ = stream.set_nodelay(true);
        let req_id = self.next_req_id.fetch_add(1, Ordering::Relaxed);
        let env = RpcEnvelope::InstallSnapshotReq {
            group_id,
            term,
            leader_id,
            last_included_index,
            last_included_term,
            chunks,
        };
        let body = postcard::to_stdvec(&env)
            .map_err(|e| Error::Protocol(format!("encode snapshot req: {e}")))?;
        let frame = encode_frame(req_id, &body);
        stream.write_all(&frame).await?;
        let (_, resp_body) = read_frame(&mut stream).await?;
        let resp: RpcEnvelope = postcard::from_bytes(&resp_body)
            .map_err(|e| Error::Protocol(format!("decode snapshot resp: {e}")))?;
        match resp {
            RpcEnvelope::InstallSnapshotResp { ok: true, .. } => Ok(()),
            RpcEnvelope::InstallSnapshotResp { ok: false, err } => {
                Err(Error::Unavailable(err.unwrap_or_else(|| "snapshot rejected".into())))
            }
            _ => Err(Error::Protocol("unexpected snapshot response".into())),
        }
    }
}

async fn peer_writer_loop(addr: String, mut rx: mpsc::UnboundedReceiver<Bytes>) {
    let mut stream: Option<TcpStream> = None;
    while let Some(first) = rx.recv().await {
        let mut pending = vec![first];
        while let Ok(more) = rx.try_recv() {
            pending.push(more);
        }
        if stream.is_none() {
            match TcpStream::connect(&addr).await {
                Ok(s) => {
                    let _ = s.set_nodelay(true);
                    stream = Some(s);
                }
                Err(_) => {
                    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
                    continue;
                }
            }
        }
        if let Some(s) = stream.as_mut() {
            let write_res = if pending.len() == 1 {
                s.write_all(&pending[0]).await
            } else {
                let total: usize = pending.iter().map(Bytes::len).sum();
                let mut buf = Vec::with_capacity(total);
                for frame in &pending {
                    buf.extend_from_slice(frame);
                }
                s.write_all(&buf).await
            };
            if write_res.is_err() {
                stream = None;
            }
        }
    }
}

async fn handle_conn(
    mut stream: TcpStream,
    on_batch: BatchHandler,
    on_snapshot: SnapshotHandler,
) -> Result<()> {
    loop {
        let (req_id, body) = match read_frame(&mut stream).await {
            Ok(v) => v,
            Err(_) => return Ok(()),
        };
        let Ok(env) = postcard::from_bytes::<RpcEnvelope>(&body) else {
            return Err(Error::Protocol("invalid rpc envelope".into()));
        };
        match env {
            RpcEnvelope::MultiRaftBatch(msgs) => {
                on_batch(msgs);
            }
            RpcEnvelope::InstallSnapshotReq {
                group_id,
                term,
                leader_id,
                last_included_index,
                last_included_term,
                chunks,
            } => {
                let res = on_snapshot(
                    group_id,
                    term,
                    leader_id,
                    last_included_index,
                    last_included_term,
                    chunks,
                )
                .await
                .unwrap_or_else(|_| Err(Error::Unavailable("snapshot handler dropped".into())));
                let resp = match res {
                    Ok(()) => RpcEnvelope::InstallSnapshotResp { ok: true, err: None },
                    Err(e) => RpcEnvelope::InstallSnapshotResp { ok: false, err: Some(e.to_string()) },
                };
                let rbody = postcard::to_stdvec(&resp)
                    .map_err(|e| Error::Protocol(format!("encode snap resp: {e}")))?;
                stream.write_all(&encode_frame(req_id, &rbody)).await?;
            }
            RpcEnvelope::InstallSnapshotResp { .. } => {}
        }
    }
}

fn encode_frame(req_id: u64, body: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(12 + body.len());
    out.extend_from_slice(&(body.len() as u32).to_be_bytes());
    out.extend_from_slice(&req_id.to_be_bytes());
    out.extend_from_slice(body);
    out
}

async fn read_frame(stream: &mut TcpStream) -> Result<(u64, Vec<u8>)> {
    let mut hdr = [0u8; 12];
    stream.read_exact(&mut hdr).await?;
    let len = u32::from_be_bytes([hdr[0], hdr[1], hdr[2], hdr[3]]) as usize;
    if len > MAX_FRAME_BYTES {
        return Err(Error::Protocol("rpc frame exceeds max size".into()));
    }
    let req_id = u64::from_be_bytes([
        hdr[4], hdr[5], hdr[6], hdr[7], hdr[8], hdr[9], hdr[10], hdr[11],
    ]);
    let mut body = vec![0u8; len];
    if len > 0 {
        stream.read_exact(&mut body).await?;
    }
    Ok((req_id, body))
}
