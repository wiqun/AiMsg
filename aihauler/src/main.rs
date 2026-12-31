#![forbid(unsafe_code)]
#![deny(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;

use aihauler::cluster::ClusterNode;
use aihauler::common::{
    Clock, ClusterConfig, EngineConfig, MetricsRegistry, PeerConfig, ServerConfig, StorageConfig,
};
use aihauler::engine::{QueueEngine, SendItem};
use aihauler::protocol::pb::trans_pipe_service_server::TransPipeServiceServer;
use aihauler::server::{Backend, LongPollHub, TransPipeGrpc, spawn_metrics_server};
use aihauler::storage::{DataDB, WalMode};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();

    let args: Vec<String> = std::env::args().collect();
    if args.iter().any(|a| a == "--crash-worker") {
        return run_crash_worker(&args);
    }

    let mode = arg_val(&args, "--mode").unwrap_or_else(|| "standalone".into());
    let data_dir = PathBuf::from(arg_val(&args, "--data-dir").unwrap_or_else(|| "./data_aihauler".into()));
    let grpc_addr = arg_val(&args, "--grpc-addr").unwrap_or_else(|| "127.0.0.1:18765".into());
    let metrics_addr = arg_val(&args, "--metrics-addr");
    let allow_clear = args.iter().any(|a| a == "--allow-clear");
    let disable_data_wal = args.iter().any(|a| a == "--disable-data-wal");
    let raft_sync_log = !args.iter().any(|a| a == "--no-raft-sync");
    let snap_threshold: u64 = arg_val(&args, "--snapshot-logs-threshold")
        .and_then(|s| s.parse().ok())
        .unwrap_or(10_000);
    let num_groups: u32 = arg_val(&args, "--num-groups")
        .and_then(|s| s.parse().ok())
        .unwrap_or(16);

    let clock = Arc::new(Clock::new());
    let metrics = Arc::new(MetricsRegistry::new());
    let hub = LongPollHub::new();
    let hub_notify = Arc::clone(&hub);
    let notify_fn = Arc::new(move |keys: &[aihauler::engine::NotifyKey]| {
        hub_notify.notify(keys);
    });

    let storage_cfg = StorageConfig {
        disable_data_wal,
        sync_wal: true,
        ..StorageConfig::default()
    };
    let tx_timeout_ms: Option<i64> = arg_val(&args, "--tx-timeout-ms").and_then(|s| s.parse().ok());
    let mut engine_cfg = EngineConfig::default();
    if let Some(t) = tx_timeout_ms {
        engine_cfg.tx_timeout_after_create_ms = t;
    }
    let server_cfg = ServerConfig {
        grpc_addr: grpc_addr.clone(),
        metrics_addr: metrics_addr.clone(),
        allow_clear,
        max_long_poll_wait_ms: 30_000,
    };

    let (backend, db_for_metrics, cluster_for_shutdown) = if mode == "cluster" {
        let node_id: u64 = arg_val(&args, "--node-id")
            .and_then(|s| s.parse().ok())
            .unwrap_or(1);
        let peers_spec = arg_val(&args, "--peers").unwrap_or_default();
        let peers = parse_peers(&peers_spec)?;
        let cluster_cfg = ClusterConfig {
            node_id,
            num_groups,
            raft_sync_log,
            disable_data_wal,
            snapshot_logs_threshold: snap_threshold,
            peers,
            ..ClusterConfig::default()
        };
        let node = ClusterNode::start(
            &data_dir,
            &storage_cfg,
            engine_cfg,
            cluster_cfg,
            clock,
            Arc::clone(&metrics),
            Some(notify_fn),
        )
        .await?;
        let db = Arc::clone(&node.data_db);
        let node_shutdown = Arc::clone(&node);
        (Backend::Cluster(node), db, Some(node_shutdown))
    } else {
        let db = Arc::new(DataDB::open(
            &data_dir,
            &storage_cfg,
            WalMode::LocalWal { sync: true },
            Arc::clone(&metrics),
        )?);
        let engine = Arc::new(QueueEngine::new(
            Arc::clone(&db),
            engine_cfg,
            clock,
            Arc::clone(&metrics),
            Some(notify_fn),
        )?);
        (Backend::Standalone(engine), db, None)
    };

    if let Some(maddr) = metrics_addr {
        spawn_metrics_server(maddr, Arc::clone(&metrics), db_for_metrics).await?;
    }

    let addr: SocketAddr = grpc_addr.parse()?;
    let svc = TransPipeGrpc::new(backend, server_cfg, Arc::clone(&hub));
    eprintln!("[aihauler] mode={mode} grpc={addr}");
    tonic::transport::Server::builder()
        .add_service(TransPipeServiceServer::new(svc))
        .serve_with_shutdown(addr, async move {
            let _ = tokio::signal::ctrl_c().await;
            hub.wake_all();
        })
        .await?;
    if let Some(node) = cluster_for_shutdown {
        node.shutdown();
    }
    Ok(())
}

/// Subprocess helper for real `SIGKILL` crash-recovery verification (`G001 AC4`).
fn run_crash_worker(args: &[String]) -> Result<(), Box<dyn std::error::Error>> {
    let data_dir = PathBuf::from(arg_val(args, "--data-dir").unwrap_or_else(|| "./crash_data".into()));
    let msg_count: usize = arg_val(args, "--msgs").and_then(|s| s.parse().ok()).unwrap_or(10_000);
    let tx_count: usize = arg_val(args, "--txs").and_then(|s| s.parse().ok()).unwrap_or(2_000);

    let metrics = Arc::new(MetricsRegistry::new());
    let db = Arc::new(DataDB::open(
        &data_dir,
        &StorageConfig::default(),
        WalMode::LocalWal { sync: true },
        Arc::clone(&metrics),
    )?);
    let engine = QueueEngine::new(db, EngineConfig::default(), Arc::new(Clock::new()), metrics, None)?;

    for i in 0..msg_count {
        let _ = engine.send_message(&SendItem {
            to_app_id: "CrashApp".into(),
            msg_key: format!("cm_{i:06}"),
            msg_data: format!("payload_{i}").into_bytes(),
            delay_ms: 0,
            trace_context: b"00-trace".to_vec(),
        })?;
    }
    for i in 0..tx_count {
        let _ = engine.create_transaction("CrashApp", &format!("ct_{i:06}"), b"tx_stub", b"")?;
    }
    println!("READY");
    // Sleep until parent sends SIGKILL (no graceful Drop!).
    std::thread::sleep(std::time::Duration::from_secs(60));
    Ok(())
}

fn arg_val(args: &[String], flag: &str) -> Option<String> {
    args.windows(2).find(|w| w[0] == flag).map(|w| w[1].clone())
}

/// Format: `1=127.0.0.1:19001@127.0.0.1:19101,2=127.0.0.1:19002@127.0.0.1:19102,...`
fn parse_peers(spec: &str) -> Result<BTreeMap<u64, PeerConfig>, Box<dyn std::error::Error>> {
    let mut map = BTreeMap::new();
    for part in spec.split(',').filter(|s| !s.is_empty()) {
        let (id_str, rest) = part.split_once('=').ok_or("invalid peer spec")?;
        let (grpc, raft) = rest.split_once('@').ok_or("invalid peer addr pair")?;
        let node_id: u64 = id_str.parse()?;
        map.insert(
            node_id,
            PeerConfig {
                node_id,
                grpc_addr: grpc.to_string(),
                raft_addr: raft.to_string(),
            },
        );
    }
    Ok(map)
}
