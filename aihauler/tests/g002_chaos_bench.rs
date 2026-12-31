use std::collections::{BTreeMap, HashSet};
use std::net::TcpListener;
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use aihauler::common::{NUM_VSLOTS, calc_part, fnv1a_64, vslot_of};
use aihauler::protocol::pb::trans_pipe_service_client::TransPipeServiceClient;
use aihauler::protocol::pb::{
    CreateTransactionRequest, DeleteMessageItem, DeleteMessagesRequest, GetRouteTopologyRequest,
    GetRouteTopologyResponse, MsgStatusProto, ReceiveMessagesRequest,
    ReceiveTimeoutTransactionsRequest, SendMessageRequest, SendMessagesBatchRequest,
};
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tonic::transport::Channel;

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .expect("bind")
        .local_addr()
        .expect("addr")
        .port()
}

fn read_pid_rss_mib(pid: u32) -> f64 {
    let Ok(status) = std::fs::read_to_string(format!("/proc/{pid}/status")) else {
        return 0.0;
    };
    for line in status.lines() {
        if let Some(rest) = line.strip_prefix("VmRSS:") {
            let kb: f64 = rest.split_whitespace().next().unwrap_or("0").parse().unwrap_or(0.0);
            return kb / 1024.0;
        }
    }
    0.0
}

#[derive(Clone)]
struct NodeSpec {
    id: u64,
    grpc: String,
    raft: String,
    metrics: String,
}

struct ProcCluster {
    _dirs: Vec<TempDir>,
    dirs_path: Vec<std::path::PathBuf>,
    specs: Vec<NodeSpec>,
    peers_arg: String,
    num_groups: u32,
    snap_threshold: u64,
    tx_timeout_ms: Option<i64>,
    procs: BTreeMap<u64, Child>,
}

impl Drop for ProcCluster {
    fn drop(&mut self) {
        for (_, mut child) in std::mem::take(&mut self.procs) {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

impl ProcCluster {
    fn new(num_groups: u32, snap_threshold: u64, tx_timeout_ms: Option<i64>) -> Self {
        let mut specs = Vec::new();
        let mut dirs = Vec::new();
        let mut dirs_path = Vec::new();
        for id in 1..=3u64 {
            let d = TempDir::new().expect("dir");
            dirs_path.push(d.path().to_path_buf());
            dirs.push(d);
            specs.push(NodeSpec {
                id,
                grpc: format!("127.0.0.1:{}", free_port()),
                raft: format!("127.0.0.1:{}", free_port()),
                metrics: format!("127.0.0.1:{}", free_port()),
            });
        }
        let peers_arg = specs
            .iter()
            .map(|s| format!("{}={}@{}", s.id, s.grpc, s.raft))
            .collect::<Vec<_>>()
            .join(",");
        Self {
            _dirs: dirs,
            dirs_path,
            specs,
            peers_arg,
            num_groups,
            snap_threshold,
            tx_timeout_ms,
            procs: BTreeMap::new(),
        }
    }

    fn spawn_node(&mut self, id: u64) {
        let spec = self.specs.iter().find(|s| s.id == id).expect("spec").clone();
        let dir = &self.dirs_path[(id - 1) as usize];
        let bin = env!("CARGO_BIN_EXE_aihauler");
        let mut cmd = Command::new(bin);
        cmd.args([
            "--mode",
            "cluster",
            "--node-id",
            &id.to_string(),
            "--data-dir",
            dir.to_str().expect("utf8"),
            "--grpc-addr",
            &spec.grpc,
            "--metrics-addr",
            &spec.metrics,
            "--peers",
            &self.peers_arg,
            "--num-groups",
            &self.num_groups.to_string(),
            "--snapshot-logs-threshold",
            &self.snap_threshold.to_string(),
            "--disable-data-wal",
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null());
        if let Some(t) = self.tx_timeout_ms {
            cmd.args(["--tx-timeout-ms", &t.to_string()]);
        }
        let child = cmd.spawn().expect("spawn aihauler node");
        self.procs.insert(id, child);
    }

    fn kill_node(&mut self, id: u64) {
        if let Some(mut c) = self.procs.remove(&id) {
            let _ = c.kill();
            let _ = c.wait();
        }
    }

    fn pid_of(&self, id: u64) -> Option<u32> {
        self.procs.get(&id).map(Child::id)
    }

    fn grpc_addr(&self, id: u64) -> &str {
        &self.specs[(id - 1) as usize].grpc
    }

    fn metrics_addr(&self, id: u64) -> &str {
        &self.specs[(id - 1) as usize].metrics
    }

    async fn connect_all(&self) -> BTreeMap<u64, TransPipeServiceClient<Channel>> {
        let mut map = BTreeMap::new();
        for s in &self.specs {
            let deadline = Instant::now() + Duration::from_secs(10);
            loop {
                if let Ok(c) =
                    TransPipeServiceClient::connect(format!("http://{}", s.grpc)).await
                {
                    map.insert(s.id, c);
                    break;
                }
                if Instant::now() >= deadline {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(40)).await;
            }
        }
        map
    }

    async fn fetch_topology(
        clients: &BTreeMap<u64, TransPipeServiceClient<Channel>>,
    ) -> Option<GetRouteTopologyResponse> {
        for c in clients.values() {
            let mut cc = c.clone();
            if let Ok(r) = cc.get_route_topology(GetRouteTopologyRequest {}).await {
                return Some(r.into_inner());
            }
        }
        None
    }

    async fn wait_leaders(&self, alive: &[u64], groups: &[u32], timeout: Duration) -> BTreeMap<u32, u64> {
        let deadline = Instant::now() + timeout;
        loop {
            let mut leaders = BTreeMap::new();
            for &id in alive {
                if let Ok(mut c) =
                    TransPipeServiceClient::connect(format!("http://{}", self.grpc_addr(id))).await
                    && let Ok(r) = c.get_route_topology(GetRouteTopologyRequest {}).await
                {
                    for g in r.into_inner().groups {
                        if g.leader_node_id == id {
                            leaders.insert(g.group_id, id);
                        }
                    }
                }
            }
            if groups.iter().all(|g| leaders.contains_key(g)) || Instant::now() >= deadline {
                return leaders;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
}

fn shard_group(topo: &GetRouteTopologyResponse, app_id: &str, kind: u8, key: &str, part_count: u8) -> u32 {
    let app_hash = fnv1a_64(app_id.as_bytes());
    let part = calc_part(key, part_count);
    let vs = vslot_of(app_hash, kind, part) % NUM_VSLOTS;
    topo.vslot_groups.get(vs).copied().unwrap_or(1)
}

async fn send_retry(
    clients: &BTreeMap<u64, TransPipeServiceClient<Channel>>,
    alive: &[u64],
    req: SendMessageRequest,
) -> Result<bool, String> {
    for attempt in 0..80 {
        let target = alive[attempt % alive.len()];
        let Some(c) = clients.get(&target) else { continue };
        let mut cc = c.clone();
        match cc.send_message(req.clone()).await {
            Ok(r) => return Ok(r.into_inner().created),
            Err(st) => {
                if let Some(addr) = st.metadata().get("x-aihauler-leader").and_then(|v| v.to_str().ok())
                    && let Ok(mut lc) =
                        TransPipeServiceClient::connect(format!("http://{addr}")).await
                    && let Ok(r2) = lc.send_message(req.clone()).await
                {
                    return Ok(r2.into_inner().created);
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        }
    }
    Err(format!("exhausted retries for {}", req.msg_key))
}

async fn tx_retry(
    clients: &BTreeMap<u64, TransPipeServiceClient<Channel>>,
    alive: &[u64],
    req: CreateTransactionRequest,
) -> Result<(), String> {
    for attempt in 0..80 {
        let target = alive[attempt % alive.len()];
        let Some(c) = clients.get(&target) else { continue };
        let mut cc = c.clone();
        match cc.create_transaction(req.clone()).await {
            Ok(_) => return Ok(()),
            Err(st) => {
                if st.code() == tonic::Code::AlreadyExists {
                    return Ok(());
                }
                if let Some(addr) = st.metadata().get("x-aihauler-leader").and_then(|v| v.to_str().ok())
                    && let Ok(mut lc) =
                        TransPipeServiceClient::connect(format!("http://{addr}")).await
                    && let Ok(_) = lc.create_transaction(req.clone()).await
                {
                    return Ok(());
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        }
    }
    Err(format!("exhausted tx retries for {}", req.tx_id))
}

async fn http_get(addr: &str, path: &str) -> String {
    let mut stream = TcpStream::connect(addr).await.expect("connect metrics");
    let req = format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    stream.write_all(req.as_bytes()).await.expect("write");
    let mut resp = String::new();
    stream.read_to_string(&mut resp).await.expect("read");
    resp
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn g002_ac2_three_process_sigkill_failover_and_snapshot_catchup() {
    let mut clu = ProcCluster::new(4, 100, Some(0));
    for id in 1..=3 {
        clu.spawn_node(id);
    }
    let groups = [0, 1, 2, 3, 4];
    let leaders = clu.wait_leaders(&[1, 2, 3], &groups, Duration::from_secs(12)).await;
    assert!(groups.iter().all(|g| leaders.contains_key(g)), "leaders not ready: {leaders:?}");
    let clients = clu.connect_all().await;

    // Seed initial messages & transactions across all 4 groups
    let mut expected_msgs = HashSet::new();
    let mut expected_txs = HashSet::new();
    for i in 0..120 {
        let mk = format!("pre_{i:04}");
        let ok = send_retry(
            &clients,
            &[1, 2, 3],
            SendMessageRequest {
                to_app_id: "FailApp".into(),
                msg_key: mk.clone(),
                msg_data: b"before_kill".to_vec(),
                delay_ms: 0,
                trace_context: vec![],
            },
        )
        .await
        .expect("pre send");
        assert!(ok);
        expected_msgs.insert(mk);
    }
    for i in 0..40 {
        let tk = format!("tx_pre_{i:03}");
        tx_retry(
            &clients,
            &[1, 2, 3],
            CreateTransactionRequest {
                app_id: "FailApp".into(),
                tx_id: tk.clone(),
                db_data: b"tx_stub".to_vec(),
                trace_context: vec![],
            },
        )
        .await
        .expect("pre tx");
        expected_txs.insert(tk);
    }

    // ---- Phase A: SIGKILL Group 1 leader under live concurrent writes ----
    let victim_id = *leaders.get(&1).expect("g1 leader");
    let survivors: Vec<u64> = (1..=3).filter(|&x| x != victim_id).collect();
    let stop_flag = Arc::new(AtomicBool::new(false));
    let stop_c = Arc::clone(&stop_flag);
    let c_map = clients.clone();
    let surv_c = survivors.clone();
    let writer = tokio::spawn(async move {
        let mut live_keys = Vec::new();
        let mut idx = 0usize;
        while !stop_c.load(Ordering::Acquire) {
            let mk = format!("live_{idx:05}");
            idx += 1;
            if send_retry(
                &c_map,
                &surv_c,
                SendMessageRequest {
                    to_app_id: "FailApp".into(),
                    msg_key: mk.clone(),
                    msg_data: b"during_failover".to_vec(),
                    delay_ms: 0,
                    trace_context: vec![],
                },
            )
            .await
            .is_ok()
            {
                live_keys.push(mk);
            }
            if idx >= 80 {
                break;
            }
        }
        live_keys
    });

    tokio::time::sleep(Duration::from_millis(20)).await;
    let kill_at = Instant::now();
    clu.kill_node(victim_id);
    let new_leaders = clu.wait_leaders(&survivors, &[1, 2, 3, 4], Duration::from_secs(5)).await;
    let failover_s = kill_at.elapsed().as_secs_f64();
    eprintln!("[G002 AC2] SIGKILL node {victim_id} failover time: {failover_s:.3}s new_leaders={new_leaders:?}");
    assert!(
        new_leaders.contains_key(&1) && new_leaders[&1] != victim_id,
        "group 1 did not elect new leader after SIGKILL"
    );
    assert!(failover_s <= 2.0, "failover {failover_s:.3}s > 2.0s");
    stop_flag.store(true, Ordering::Release);
    for k in writer.await.expect("writer") {
        expected_msgs.insert(k);
    }

    // ---- Phase B: Write >400 entries while victim is down (forces WAL purge past threshold=100) ----
    let snap_base = 420usize;
    for i in 0..snap_base {
        let mk = format!("snap_{i:04}");
        let ok = send_retry(
            &clients,
            &survivors,
            SendMessageRequest {
                to_app_id: "FailApp".into(),
                msg_key: mk.clone(),
                msg_data: b"post_purge_snapshot_data".to_vec(),
                delay_ms: 0,
                trace_context: vec![],
            },
        )
        .await
        .expect("snap send");
        assert!(ok);
        expected_msgs.insert(mk);
    }
    // Wait for barrier flush + purge on survivors.
    tokio::time::sleep(Duration::from_millis(500)).await;

    // Restart killed follower so it MUST catch up via chunked snapshot!
    clu.spawn_node(victim_id);
    tokio::time::sleep(Duration::from_millis(1_800)).await;

    // Prove caught-up follower actually holds 100% of state by killing ONE survivor
    // so only (victim_id + remaining_survivor) remain as quorum!
    let second_victim = survivors[0];
    let final_pair = vec![victim_id, survivors[1]];
    clu.kill_node(second_victim);
    let pair_leaders = clu.wait_leaders(&final_pair, &[1, 2, 3, 4], Duration::from_secs(5)).await;
    assert!(
        [1u32, 2, 3, 4].iter().all(|g| pair_leaders.contains_key(g)),
        "restarted node + remaining survivor failed to form quorum: {pair_leaders:?}"
    );

    let mut got_msgs = HashSet::new();
    let mut fenced_checked = false;
    for &nid in &final_pair {
        let mut c = TransPipeServiceClient::connect(format!("http://{}", clu.grpc_addr(nid)))
            .await
            .expect("connect final");
        loop {
            let r = c
                .receive_messages(ReceiveMessagesRequest {
                    app_id: "FailApp".into(),
                    status: MsgStatusProto::MsgStatusNormal as i32,
                    max_count: 100,
                    wait_timeout_ms: 0,
                })
                .await
                .expect("recv final")
                .into_inner();
            if r.messages.is_empty() {
                break;
            }
            if !fenced_checked {
                let first = &r.messages[0];
                let bad = c
                    .delete_messages(DeleteMessagesRequest {
                        items: vec![DeleteMessageItem {
                            app_id: first.app_id.clone(),
                            msg_key: first.msg_key.clone(),
                            delivery_count: first.delivery_count + 99,
                        }],
                    })
                    .await
                    .expect("fenced del")
                    .into_inner();
                assert_eq!(bad.results, vec![-1]);
                fenced_checked = true;
            }
            let dels: Vec<DeleteMessageItem> = r
                .messages
                .iter()
                .map(|m| {
                    got_msgs.insert(m.msg_key.clone());
                    DeleteMessageItem {
                        app_id: m.app_id.clone(),
                        msg_key: m.msg_key.clone(),
                        delivery_count: m.delivery_count,
                    }
                })
                .collect();
            let dr = c
                .delete_messages(DeleteMessagesRequest { items: dels })
                .await
                .expect("del")
                .into_inner();
            assert!(dr.results.iter().all(|&x| x == 1));
        }
    }
    let mut got_txs = HashSet::new();
    for &nid in &final_pair {
        let mut c = TransPipeServiceClient::connect(format!("http://{}", clu.grpc_addr(nid)))
            .await
            .expect("connect tx final");
        loop {
            let r = c
                .receive_timeout_transactions(ReceiveTimeoutTransactionsRequest {
                    app_id: "FailApp".into(),
                    max_count: 100,
                    wait_timeout_ms: 0,
                })
                .await
                .expect("rtx")
                .into_inner();
            if r.messages.is_empty() {
                break;
            }
            for t in r.messages {
                got_txs.insert(t.msg_key);
            }
        }
    }
    eprintln!(
        "[G002 AC2] recovered msgs={}/{} txs={}/{}",
        got_msgs.len(),
        expected_msgs.len(),
        got_txs.len(),
        expected_txs.len()
    );
    assert_eq!(got_msgs.len(), expected_msgs.len(), "missing_msgs after SIGKILL + snapshot catchup!");
    assert_eq!(got_txs.len(), expected_txs.len(), "missing_txs after SIGKILL + snapshot catchup!");
    assert!(fenced_checked);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn g002_ac3_three_node_16group_benchmark_and_rss() {
    let mut clu = ProcCluster::new(16, 10_000, None);
    for id in 1..=3 {
        clu.spawn_node(id);
    }
    let groups: Vec<u32> = (0..=16).collect();
    let leaders = clu.wait_leaders(&[1, 2, 3], &groups, Duration::from_secs(15)).await;
    assert!(groups.iter().all(|g| leaders.contains_key(g)), "16 groups not ready: {leaders:?}");
    let clients = clu.connect_all().await;
    let topo = ProcCluster::fetch_topology(&clients).await.expect("topo");
    let part_count = 16u8;

    // Warmup 16 groups briefly so TCP streams and Raft buffers are hot.
    for i in 0..64 {
        let key = format!("wu_{i:04}");
        let gid = shard_group(&topo, "Bench16", 1, &key, part_count);
        let lid = *leaders.get(&gid).unwrap_or(&1);
        let mut c = clients.get(&lid).expect("c").clone();
        let _ = c
            .send_message(SendMessageRequest {
                to_app_id: "Bench16".into(),
                msg_key: key,
                msg_data: vec![b'w'; 128],
                delay_ms: 0,
                trace_context: vec![],
            })
            .await
            .expect("warmup");
    }

    // 1) Sequential single-write latency (c=1) -> P50 <= 2.5ms
    let mut seq_lats = Vec::with_capacity(200);
    for i in 0..200 {
        let key = format!("lat_{i:04}");
        let gid = shard_group(&topo, "Bench16", 1, &key, part_count);
        let lid = *leaders.get(&gid).unwrap_or(&1);
        let mut c = clients.get(&lid).expect("c").clone();
        let t0 = Instant::now();
        let ok = c
            .send_message(SendMessageRequest {
                to_app_id: "Bench16".into(),
                msg_key: key,
                msg_data: vec![b'l'; 128],
                delay_ms: 0,
                trace_context: vec![],
            })
            .await
            .expect("lat send")
            .into_inner()
            .created;
        assert!(ok);
        seq_lats.push(t0.elapsed().as_secs_f64() * 1e3);
    }
    seq_lats.sort_by(|a, b| a.total_cmp(b));
    let p50_ms = seq_lats[seq_lats.len() / 2];
    let p99_ms = seq_lats[(seq_lats.len() * 99) / 100];

    // 2) Concurrent single SendMessage throughput (30,000 msgs across 128 tasks) -> >= 30,000/s
    let single_total = 30_000usize;
    let tasks = 128usize;
    let per_task = single_total / tasks;
    let rem = single_total % tasks;
    let t_single = Instant::now();
    let mut handles = Vec::with_capacity(tasks);
    for tid in 0..tasks {
        let count = per_task + usize::from(tid < rem);
        let c_map = clients.clone();
        let l_map = leaders.clone();
        let topo_c = topo.clone();
        handles.push(tokio::spawn(async move {
            let mut ok_cnt = 0usize;
            for i in 0..count {
                let key = format!("s_{tid:03}_{i:05}");
                let gid = shard_group(&topo_c, "Bench16", 1, &key, part_count);
                let lid = *l_map.get(&gid).unwrap_or(&1);
                let mut c = c_map.get(&lid).expect("c").clone();
                let r = c
                    .send_message(SendMessageRequest {
                        to_app_id: "Bench16".into(),
                        msg_key: key,
                        msg_data: vec![b'a'; 128],
                        delay_ms: 0,
                        trace_context: vec![],
                    })
                    .await;
                if r.is_ok_and(|x| x.into_inner().created) {
                    ok_cnt += 1;
                }
            }
            ok_cnt
        }));
    }
    let mut single_ok = 0usize;
    for h in handles {
        single_ok += h.await.expect("join single");
    }
    let single_s = t_single.elapsed().as_secs_f64();
    let single_rps = single_ok as f64 / single_s;

    // 3) Concurrent SendMessagesBatch (batch=50, total=80,000 msgs) -> >= 80,000/s
    let batch_size = 50usize;
    let num_batches = 1_600usize; // 80,000 msgs
    let b_tasks = 32usize;
    let batches_per_task = num_batches / b_tasks;
    // Precompute one part per group so every batch routes cleanly to 1 group leader!
    let mut part_for_group: BTreeMap<u32, u8> = BTreeMap::new();
    for g in 1..=16u32 {
        for k in 0..2_000 {
            let mk = format!("gp_{g}_{k}");
            if shard_group(&topo, "Batch16", 1, &mk, part_count) == g {
                part_for_group.insert(g, calc_part(&mk, part_count));
                break;
            }
        }
    }
    // Pre-generate keys bucketed by group for zero test-harness overhead during timed loop.
    let mut pre_batches: Vec<(u32, Vec<SendMessageRequest>)> = Vec::with_capacity(num_batches);
    let mut next_seq = 0usize;
    for b in 0..num_batches {
        let gid = 1 + (b as u32 % 16);
        let target_part = part_for_group[&gid];
        let mut msgs = Vec::with_capacity(batch_size);
        while msgs.len() < batch_size {
            let key = format!("bt_{next_seq:07}");
            next_seq += 1;
            if calc_part(&key, part_count) == target_part {
                msgs.push(SendMessageRequest {
                    to_app_id: "Batch16".into(),
                    msg_key: key,
                    msg_data: vec![b'b'; 128],
                    delay_ms: 0,
                    trace_context: vec![],
                });
            }
        }
        pre_batches.push((gid, msgs));
    }
    let chunks: Vec<Vec<(u32, Vec<SendMessageRequest>)>> = pre_batches
        .chunks(batches_per_task)
        .map(|s| s.to_vec())
        .collect();
    let t_batch = Instant::now();
    let mut b_handles = Vec::with_capacity(chunks.len());
    for work in chunks {
        let c_map = clients.clone();
        let l_map = leaders.clone();
        b_handles.push(tokio::spawn(async move {
            let mut ok_cnt = 0usize;
            for (gid, msgs) in work {
                let lid = *l_map.get(&gid).unwrap_or(&1);
                let mut c = c_map.get(&lid).expect("c").clone();
                let r = c
                    .send_messages_batch(SendMessagesBatchRequest { messages: msgs })
                    .await;
                if let Ok(resp) = r {
                    ok_cnt += resp.into_inner().created.into_iter().filter(|&x| x).count();
                }
            }
            ok_cnt
        }));
    }
    let mut batch_ok = 0usize;
    for h in b_handles {
        batch_ok += h.await.expect("join batch");
    }
    let batch_s = t_batch.elapsed().as_secs_f64();
    let batch_rps = batch_ok as f64 / batch_s;

    // 4) Per-node VmRSS check (<= 1.2 GiB = 1228.8 MiB)
    let mut max_rss_mib = 0.0f64;
    let mut rss_list = Vec::new();
    for id in 1..=3u64 {
        let pid = clu.pid_of(id).expect("pid");
        let rss = read_pid_rss_mib(pid);
        max_rss_mib = max_rss_mib.max(rss);
        rss_list.push((id, pid, rss));
    }

    // 5) Real binary AC4 Prometheus /metrics + /healthz check
    let health = http_get(clu.metrics_addr(1), "/healthz").await;
    assert!(health.starts_with("HTTP/1.1 200"));
    let metrics = http_get(clu.metrics_addr(1), "/metrics").await;
    for req_metric in [
        "aihauler_raft_durable_flush_failures_total",
        "aihauler_raft_applied_durable_lag",
        "aihauler_aidb_background_error",
        "aihauler_aidb_write_stall_micros_total",
        "aihauler_fenced_rejects_total",
        "aihauler_dead_letter_depth",
        "aihauler_ready_lag_seconds",
    ] {
        assert!(metrics.contains(req_metric), "missing metric on real binary: {req_metric}");
    }

    eprintln!(
        "[G002 AC3] RF=3 sync=true 16-group: c=1 p50={p50_ms:.2}ms p99={p99_ms:.2}ms | single={single_ok}/{single_total} ({single_rps:.0} msg/s) | batch50={batch_ok}/{} ({batch_rps:.0} msg/s) | rss={rss_list:?}",
        num_batches * batch_size
    );

    assert!(p50_ms <= 2.5, "c=1 p50 {p50_ms:.2}ms > 2.5ms");
    assert_eq!(single_ok, single_total);
    assert!(single_rps >= 30_000.0, "single throughput {single_rps:.0} < 30,000 msg/s");
    assert_eq!(batch_ok, num_batches * batch_size);
    assert!(batch_rps >= 80_000.0, "batch throughput {batch_rps:.0} < 80,000 msg/s");
    assert!(max_rss_mib <= 1228.8, "node VmRSS {max_rss_mib:.1} MiB > 1228.8 MiB");
}