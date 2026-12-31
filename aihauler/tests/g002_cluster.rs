use std::collections::{BTreeMap, HashSet};
use std::net::TcpListener;
use std::sync::Arc;
use std::time::{Duration, Instant};

use aihauler::cluster::ClusterNode;
use aihauler::common::{
    Clock, ClusterConfig, EngineConfig, MetricsRegistry, PeerConfig, ServerConfig, StorageConfig,
};
use aihauler::protocol::pb::trans_pipe_service_client::TransPipeServiceClient;
use aihauler::protocol::pb::trans_pipe_service_server::TransPipeServiceServer;
use aihauler::protocol::pb::{
    ClearRequest, CreateTransactionRequest, DeleteMessageItem, DeleteMessagesRequest,
    DeleteTransactionItem, DeleteTransactionsRequest, GetRouteTopologyRequest, GetStatsRequest,
    MsgStatusProto, ReceiveMessagesRequest, ReceiveTimeoutTransactionsRequest,
    ReconsumeMessageRequest, SendMessageRequest, SendMessagesBatchRequest,
};
use aihauler::server::{Backend, LongPollHub, TransPipeGrpc, spawn_metrics_server};
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .expect("bind")
        .local_addr()
        .expect("addr")
        .port()
}

struct TestCluster {
    _dirs: Vec<TempDir>,
    nodes: Vec<Arc<ClusterNode>>,
    peers: BTreeMap<u64, PeerConfig>,
    metrics_addrs: Vec<String>,
}

async fn start_3node_cluster(
    num_groups: u32,
    snap_threshold: u64,
    allow_clear: bool,
    disable_data_wal: bool,
) -> TestCluster {
    let mut peers = BTreeMap::new();
    let mut metrics_addrs = Vec::new();
    for id in 1..=3u64 {
        let grpc = format!("127.0.0.1:{}", free_port());
        let raft = format!("127.0.0.1:{}", free_port());
        let maddr = format!("127.0.0.1:{}", free_port());
        peers.insert(id, PeerConfig { node_id: id, grpc_addr: grpc, raft_addr: raft });
        metrics_addrs.push(maddr);
    }

    let mut dirs = Vec::new();
    let mut nodes = Vec::new();
    for id in 1..=3u64 {
        let dir = TempDir::new().expect("dir");
        let p = &peers[&id];
        let clock = Arc::new(Clock::new());
        let metrics = Arc::new(MetricsRegistry::new());
        let hub = LongPollHub::new();
        let hub_c = Arc::clone(&hub);
        let notify = Arc::new(move |keys: &[aihauler::engine::NotifyKey]| {
            hub_c.notify(keys);
        });
        let c_cfg = ClusterConfig {
            node_id: id,
            num_groups,
            raft_sync_log: true,
            disable_data_wal,
            snapshot_logs_threshold: snap_threshold,
            peers: peers.clone(),
            ..ClusterConfig::default()
        };
        let s_cfg = StorageConfig {
            disable_data_wal,
            sync_wal: true,
            block_cache_bytes: 16 * 1024 * 1024,
            write_buffer_manager_bytes: 64 * 1024 * 1024,
            ..StorageConfig::default()
        };
        let node = ClusterNode::start(
            dir.path(),
            &s_cfg,
            EngineConfig {
                tx_timeout_after_create_ms: 0,
                max_normal_redelivery_count: 1, // dc=2 transitions Normal -> Dead for AC1 test
                hidden_after_receive_ms: 200,
                hidden_first_reconsume_ms: 100,
                ..EngineConfig::default()
            },
            c_cfg,
            clock,
            Arc::clone(&metrics),
            Some(notify),
        )
        .await
        .expect("start node");

        let maddr = metrics_addrs[(id - 1) as usize].clone();
        spawn_metrics_server(maddr, Arc::clone(&metrics), Arc::clone(&node.data_db))
            .await
            .expect("metrics");

        let grpc_addr: std::net::SocketAddr = p.grpc_addr.parse().expect("addr");
        let srv_cfg = ServerConfig {
            grpc_addr: p.grpc_addr.clone(),
            metrics_addr: None,
            allow_clear,
            max_long_poll_wait_ms: 5_000,
        };
        let svc = TransPipeGrpc::new(Backend::Cluster(Arc::clone(&node)), srv_cfg, hub);
        tokio::spawn(async move {
            let _ = tonic::transport::Server::builder()
                .add_service(TransPipeServiceServer::new(svc))
                .serve(grpc_addr)
                .await;
        });

        dirs.push(dir);
        nodes.push(node);
    }

    // Wait until MetaRaft (group 0) and all data groups have elected leaders.
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let mut ready = true;
        for gid in 0..=num_groups {
            if !nodes.iter().any(|n| n.route.load().leader_of(gid) == Some(n.node_id)) {
                ready = false;
                break;
            }
        }
        if ready || Instant::now() >= deadline {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    TestCluster { _dirs: dirs, nodes, peers, metrics_addrs }
}

async fn leader_node_for(
    clu: &TestCluster,
    app_id: &str,
    kind: aihauler::codec::QueueKind,
    key: &str,
) -> u64 {
    let sid = clu.nodes[0].engine.shard_of(app_id, kind, key);
    let gid = clu.nodes[0].group_for_shard(sid);
    for n in &clu.nodes {
        if n.route.load().leader_of(gid) == Some(n.node_id) {
            return n.node_id;
        }
    }
    1
}

async fn http_get(addr: &str, path: &str) -> String {
    let mut stream = TcpStream::connect(addr).await.expect("connect http");
    let req = format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    stream.write_all(req.as_bytes()).await.expect("write http");
    let mut resp = String::new();
    stream.read_to_string(&mut resp).await.expect("read http");
    resp
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn g002_ac1_ac2_barrier_ac4_cluster_functional_suite() {
    let clu = start_3node_cluster(4, 150, false, true).await;
    let mut clients = BTreeMap::new();
    for (&nid, p) in &clu.peers {
        let ep = format!("http://{}", p.grpc_addr);
        clients.insert(nid, TransPipeServiceClient::connect(ep).await.expect("connect"));
    }

    // ---- AC1: GetRouteTopology & Clear permission denied ----
    let topo = clients
        .get_mut(&1)
        .expect("c1")
        .get_route_topology(GetRouteTopologyRequest {})
        .await
        .expect("topo")
        .into_inner();
    assert_eq!(topo.nodes.len(), 3);
    assert_eq!(topo.vslot_groups.len(), 256);
    assert!(topo.groups.iter().all(|g| g.leader_node_id > 0));

    let clear_err = clients
        .get_mut(&1)
        .expect("c1")
        .clear(ClearRequest { app_id: "X".into() })
        .await
        .expect_err("clear disabled");
    assert_eq!(clear_err.code(), tonic::Code::PermissionDenied);

    // ---- AC1: LongPoll wakeup latency < 50ms on leader node ----
    let lp_lid = leader_node_for(&clu, "LpApp", aihauler::codec::QueueKind::Msg, "lp_1").await;
    let mut lp_recv = clients.get(&lp_lid).expect("lp").clone();
    let (ready_tx, ready_rx) = tokio::sync::oneshot::channel();
    let wait_task = tokio::spawn(async move {
        let _ = ready_tx.send(());
        let r = lp_recv
            .receive_messages(ReceiveMessagesRequest {
                app_id: "LpApp".into(),
                status: MsgStatusProto::MsgStatusNormal as i32,
                max_count: 10,
                wait_timeout_ms: 2_000,
            })
            .await
            .expect("lp recv")
            .into_inner();
        (r.messages, Instant::now())
    });
    let _ = ready_rx.await;
    tokio::time::sleep(Duration::from_millis(60)).await;
    let send_at = Instant::now();
    let send_res = clients
        .get_mut(&lp_lid)
        .expect("c")
        .send_message(SendMessageRequest {
            to_app_id: "LpApp".into(),
            msg_key: "lp_1".into(),
            msg_data: b"wakeup".to_vec(),
            delay_ms: 0,
            trace_context: b"00-w3c".to_vec(),
        })
        .await
        .expect("send lp")
        .into_inner();
    assert!(send_res.created);
    let (got_msgs, woke_at) = wait_task.await.expect("join lp");
    let wakeup_ms = woke_at.duration_since(send_at).as_secs_f64() * 1e3;
    eprintln!("[G002 AC1] LongPoll wakeup latency: {wakeup_ms:.2}ms");
    assert_eq!(got_msgs.len(), 1);
    assert_eq!(got_msgs[0].msg_key, "lp_1");
    assert!(wakeup_ms < 50.0, "long-poll wakeup {wakeup_ms:.2}ms >= 50ms");

    // ---- AC1: NotLeader trailer verification on follower nodes ----
    let red_lid = leader_node_for(&clu, "RedirectApp", aihauler::codec::QueueKind::Msg, "red_1").await;
    let follower_id = (1..=3u64).find(|&id| id != red_lid).expect("follower");
    let st = clients
        .get_mut(&follower_id)
        .expect("fol")
        .send_message(SendMessageRequest {
            to_app_id: "RedirectApp".into(),
            msg_key: "red_1".into(),
            msg_data: b"x".to_vec(),
            delay_ms: 0,
            trace_context: vec![],
        })
        .await
        .expect_err("expected NotLeader on follower");
    assert_eq!(st.code(), tonic::Code::FailedPrecondition);
    assert_eq!(st.metadata().get("x-aihauler-err").and_then(|v| v.to_str().ok()), Some("not-leader"));
    assert!(st.metadata().get("x-aihauler-leader").is_some());
    assert!(st.metadata().get("x-aihauler-epoch").is_some());

    // ---- AC1: Reconsume (backoff + Fencing -1) + Dead-letter transition + ReceiveDead + Delete ----
    let lp_dc1 = got_msgs[0].delivery_count;
    assert_eq!(lp_dc1, 1);
    // Stale dc=999 fenced
    let fence_rc = clients
        .get_mut(&lp_lid)
        .expect("c")
        .reconsume_message(ReconsumeMessageRequest {
            app_id: "LpApp".into(),
            msg_key: "lp_1".into(),
            delivery_count: 999,
            status: MsgStatusProto::MsgStatusNormal as i32,
        })
        .await
        .expect("rc fence")
        .into_inner();
    assert_eq!(fence_rc.result, -1);
    // Valid reconsume (dc=1 -> delayed 100ms)
    let ok_rc = clients
        .get_mut(&lp_lid)
        .expect("c")
        .reconsume_message(ReconsumeMessageRequest {
            app_id: "LpApp".into(),
            msg_key: "lp_1".into(),
            delivery_count: 1,
            status: MsgStatusProto::MsgStatusNormal as i32,
        })
        .await
        .expect("rc ok")
        .into_inner();
    assert_eq!(ok_rc.result, 1);

    // Wait for backoff + lease expiry (dc=2 transitions Normal -> Dead since max_normal_redelivery_count=1)
    tokio::time::sleep(Duration::from_millis(160)).await;
    let r2 = clients
        .get_mut(&lp_lid)
        .expect("c")
        .receive_messages(ReceiveMessagesRequest {
            app_id: "LpApp".into(),
            status: MsgStatusProto::MsgStatusNormal as i32,
            max_count: 10,
            wait_timeout_ms: 100,
        })
        .await
        .expect("r2")
        .into_inner();
    assert_eq!(r2.messages.len(), 1);
    assert_eq!(r2.messages[0].delivery_count, 2);
    // Old dc=1 DeleteMessages must be fenced (-1)
    let stale_del = clients
        .get_mut(&lp_lid)
        .expect("c")
        .delete_messages(DeleteMessagesRequest {
            items: vec![DeleteMessageItem {
                app_id: "LpApp".into(),
                msg_key: "lp_1".into(),
                delivery_count: 1,
            }],
        })
        .await
        .expect("stale del")
        .into_inner();
    assert_eq!(stale_del.results, vec![-1]);

    // Wait for dead message lease (200ms) to expire and receive from Dead queue!
    tokio::time::sleep(Duration::from_millis(260)).await;
    let dead_r = clients
        .get_mut(&lp_lid)
        .expect("c")
        .receive_messages(ReceiveMessagesRequest {
            app_id: "LpApp".into(),
            status: MsgStatusProto::MsgStatusDead as i32,
            max_count: 10,
            wait_timeout_ms: 100,
        })
        .await
        .expect("dead recv")
        .into_inner();
    assert_eq!(dead_r.messages.len(), 1);
    assert_eq!(dead_r.messages[0].msg_key, "lp_1");
    assert_eq!(dead_r.messages[0].status, MsgStatusProto::MsgStatusDead as i32);
    let dead_dc = dead_r.messages[0].delivery_count;
    let ok_del = clients
        .get_mut(&lp_lid)
        .expect("c")
        .delete_messages(DeleteMessagesRequest {
            items: vec![DeleteMessageItem {
                app_id: "LpApp".into(),
                msg_key: "lp_1".into(),
                delivery_count: dead_dc,
            }],
        })
        .await
        .expect("del dead")
        .into_inner();
    assert_eq!(ok_del.results, vec![1]);

    // ---- AC1: SendMessagesBatch ----
    let gid1_leader = clu.nodes.iter().find(|n| n.route.load().leader_of(1) == Some(n.node_id)).expect("g1").node_id;
    let mut batch_msgs = Vec::new();
    for i in 0..30 {
        let key = format!("bg_{i:03}");
        let sid = clu.nodes[0].engine.shard_of("BatchApp", aihauler::codec::QueueKind::Msg, &key);
        if clu.nodes[0].group_for_shard(sid) == 1 {
            batch_msgs.push(SendMessageRequest {
                to_app_id: "BatchApp".into(),
                msg_key: key,
                msg_data: b"payload".to_vec(),
                delay_ms: 0,
                trace_context: vec![],
            });
        }
    }
    assert!(!batch_msgs.is_empty());
    let br = clients
        .get_mut(&gid1_leader)
        .expect("c")
        .send_messages_batch(SendMessagesBatchRequest { messages: batch_msgs.clone() })
        .await
        .expect("batch")
        .into_inner();
    assert_eq!(br.created.len(), batch_msgs.len());
    assert!(br.created.iter().all(|&x| x));

    // ---- AC1: Transactions Create -> ReceiveTimeout -> Delete ----
    let tx_lid = leader_node_for(&clu, "TxApp", aihauler::codec::QueueKind::Trans, "tx_c1").await;
    clients
        .get_mut(&tx_lid)
        .expect("c")
        .create_transaction(CreateTransactionRequest {
            app_id: "TxApp".into(),
            tx_id: "tx_c1".into(),
            db_data: b"stub".to_vec(),
            trace_context: vec![],
        })
        .await
        .expect("create tx");
    let txs = clients
        .get_mut(&tx_lid)
        .expect("c")
        .receive_timeout_transactions(ReceiveTimeoutTransactionsRequest {
            app_id: "TxApp".into(),
            max_count: 10,
            wait_timeout_ms: 100,
        })
        .await
        .expect("rtx")
        .into_inner();
    assert_eq!(txs.messages.len(), 1);
    let dr = clients
        .get_mut(&tx_lid)
        .expect("c")
        .delete_transactions(DeleteTransactionsRequest {
            items: vec![DeleteTransactionItem {
                app_id: "TxApp".into(),
                tx_id: "tx_c1".into(),
            }],
        })
        .await
        .expect("dtx")
        .into_inner();
    assert_eq!(dr.results, vec![1]);

    // ---- AC2: DurableApplyBarrier 3-stage fault injection ----
    let b = &clu.nodes[0].barrier;
    let db0 = &clu.nodes[0].data_db;
    b.flush_all_sync().expect("baseline flush");
    let before_dur = b.durable_of(1);
    let next_id = aihauler::cluster::types::BarrierLogId {
        term: before_dur.map_or(1, |d| d.term) + 1,
        index: before_dur.map_or(10, |d| d.index + 10),
    };
    let before_fail = b.stats().flush_failures;
    b.note_applied(1, next_id);

    b.inject_fail_next_data_flush();
    assert!(b.flush_all_sync().is_err(), "data flush fault must fail barrier");
    assert_eq!(b.durable_of(1), before_dur, "durable watermark must NOT advance on data flush failure");
    assert!(b.stats().flush_failures > before_fail);

    let mid_fail = b.stats().flush_failures;
    b.inject_fail_next_meta_flush();
    let purge_res = b.enqueue_purge(1, next_id.index).await.expect("barrier worker closed");
    assert!(purge_res.is_err(), "WAL purge must be strictly blocked on meta flush failure");
    assert_eq!(b.durable_of(1), before_dur, "durable watermark must NOT advance on meta flush failure");
    assert!(b.stats().flush_failures > mid_fail);

    b.flush_all_sync().expect("recovery flush");
    assert_eq!(b.durable_of(1), Some(next_id));
    assert_eq!(
        aihauler::cluster::DurableApplyBarrier::load_persisted_durable(db0, 1).expect("load"),
        Some(next_id),
        "persisted durable watermark must match after recovery flush"
    );

    // ---- AC4: Verify Prometheus /metrics & /healthz expose HTTP 200 and all 7 P1 metrics ----
    let health = http_get(&clu.metrics_addrs[0], "/healthz").await;
    assert!(health.starts_with("HTTP/1.1 200"), "healthz failed: {health}");
    let metrics_body = http_get(&clu.metrics_addrs[0], "/metrics").await;
    assert!(metrics_body.starts_with("HTTP/1.1 200"), "metrics failed: {metrics_body}");
    for required in [
        "aihauler_raft_durable_flush_failures_total",
        "aihauler_raft_applied_durable_lag",
        "aihauler_aidb_background_error",
        "aihauler_aidb_write_stall_micros_total",
        "aihauler_fenced_rejects_total",
        "aihauler_dead_letter_depth",
        "aihauler_ready_lag_seconds",
    ] {
        let line = metrics_body
            .lines()
            .find(|l| l.starts_with(required))
            .unwrap_or_else(|| panic!("missing Prometheus metric: {required}"));
        let val_str = line.split_whitespace().nth(1).expect("metric value");
        let val: f64 = val_str.parse().expect("numeric metric value");
        assert!(val.is_finite(), "non-finite value for {required}: {val_str}");
    }

    let stats = clients
        .get_mut(&1)
        .expect("c1")
        .get_stats(GetStatsRequest {})
        .await
        .expect("stats")
        .into_inner();
    assert!(!stats.aidb_background_error);
    assert!(stats.total_fenced_rejects >= 1);

    for n in &clu.nodes {
        n.shutdown();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn g002_ac1_clear_replicates_via_meta_raft_when_enabled() {
    let clu = start_3node_cluster(4, 200, true, true).await;
    let mut clients = BTreeMap::new();
    for (&nid, p) in &clu.peers {
        clients.insert(
            nid,
            TransPipeServiceClient::connect(format!("http://{}", p.grpc_addr))
                .await
                .expect("connect"),
        );
    }

    let mut inserted = HashSet::new();
    for i in 0..20 {
        let key = format!("clr_{i:02}");
        let lid = leader_node_for(&clu, "ClearApp", aihauler::codec::QueueKind::Msg, &key).await;
        let ok = clients
            .get_mut(&lid)
            .expect("c")
            .send_message(SendMessageRequest {
                to_app_id: "ClearApp".into(),
                msg_key: key.clone(),
                msg_data: b"bye".to_vec(),
                delay_ms: 0,
                trace_context: vec![],
            })
            .await
            .expect("send")
            .into_inner()
            .created;
        assert!(ok);
        inserted.insert(key);
    }
    assert_eq!(inserted.len(), 20);

    // Call Clear on MetaRaft leader (group 0).
    let meta_lid = clu
        .nodes
        .iter()
        .find(|n| n.route.load().leader_of(0) == Some(n.node_id))
        .expect("meta leader")
        .node_id;
    let cleared = clients
        .get_mut(&meta_lid)
        .expect("meta")
        .clear(ClearRequest { app_id: "ClearApp".into() })
        .await
        .expect("clear allowed")
        .into_inner();
    assert!(cleared.ok);

    // Wait briefly for replication across all 3 replicas and verify all nodes are empty!
    tokio::time::sleep(Duration::from_millis(150)).await;
    for n in &clu.nodes {
        let r = n
            .engine
            .receive_once("ClearApp", aihauler::codec::QueueKind::Msg, aihauler::codec::MsgStatus::Normal, 100)
            .expect("recv");
        assert!(r.items.is_empty(), "node {} still has {} messages after replicated Clear", n.node_id, r.items.len());
    }
    for n in &clu.nodes {
        n.shutdown();
    }
}