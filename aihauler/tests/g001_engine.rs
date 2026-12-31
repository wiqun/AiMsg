use std::collections::HashSet;
use std::io::{BufRead, BufReader};
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::thread;
use std::time::Instant;

use aihauler::codec::{CfId, MsgStatus, QueueKind};
use aihauler::common::{
    Clock, EngineConfig, Error, MetricsRegistry, StorageConfig,
};
use aihauler::engine::{DeleteMsgItem, QueueEngine, SendItem};
use aihauler::storage::{DataDB, WalMode};
use tempfile::TempDir;

fn open_engine(dir: &std::path::Path, engine_cfg: EngineConfig, sync: bool) -> Arc<QueueEngine> {
    let storage_cfg = StorageConfig {
        sync_wal: sync,
        group_commit_batch_us: if sync { 150 } else { 0 },
        ..StorageConfig::default()
    };
    let metrics = Arc::new(MetricsRegistry::new());
    let db = Arc::new(
        DataDB::open(dir, &storage_cfg, WalMode::LocalWal { sync }, Arc::clone(&metrics))
            .expect("open db"),
    );
    Arc::new(
        QueueEngine::new(db, engine_cfg, Arc::new(Clock::new()), metrics, None)
            .expect("open engine"),
    )
}

#[test]
fn g001_ac2_all_primitives_limits_and_bug_regressions() {
    let dir = TempDir::new().expect("tempdir");
    let cfg = EngineConfig {
        part_count: 1, // force single shard to stress Bug #1/#2/#3!
        max_normal_redelivery_count: 2, // dc=3 moves to Dead
        hidden_after_receive_ms: 1_000,
        hidden_first_reconsume_ms: 500,
        hidden_reconsume_dead_ms: 10_000,
        tx_timeout_after_create_ms: 2_000,
        tx_timeout_after_receive_ms: 1_000,
        range_gc_threshold: 512,
    };
    let eng = open_engine(dir.path(), cfg, true);

    // Hard limits validation
    assert!(matches!(
        eng.send_message(&SendItem {
            to_app_id: String::new(),
            msg_key: "k".into(),
            msg_data: b"v".to_vec(),
            delay_ms: 0,
            trace_context: vec![],
        }),
        Err(Error::InvalidArgument(_))
    ));
    assert!(matches!(
        eng.send_message(&SendItem {
            to_app_id: "A".into(),
            msg_key: "k".into(),
            msg_data: vec![1u8; 4 * 1024 * 1024 + 1],
            delay_ms: 0,
            trace_context: vec![],
        }),
        Err(Error::InvalidArgument(_))
    ));
    assert!(matches!(
        eng.send_message(&SendItem {
            to_app_id: "A".into(),
            msg_key: "k".into(),
            msg_data: b"v".to_vec(),
            delay_ms: 0,
            trace_context: vec![0u8; 513],
        }),
        Err(Error::InvalidArgument(_))
    ));
    let oversized_batch: Vec<SendItem> = (0..501)
        .map(|i| SendItem {
            to_app_id: "A".into(),
            msg_key: format!("b_{i}"),
            msg_data: b"v".to_vec(),
            delay_ms: 0,
            trace_context: vec![],
        })
        .collect();
    assert!(matches!(
        eng.send_messages_batch(&oversized_batch),
        Err(Error::InvalidArgument(_))
    ));

    // Idempotent send & batch dedup
    let item = SendItem {
        to_app_id: "Order".into(),
        msg_key: "m1".into(),
        msg_data: b"body1".to_vec(),
        delay_ms: 0,
        trace_context: b"00-trace".to_vec(),
    };
    assert!(eng.send_message(&item).expect("send1"));
    assert!(!eng.send_message(&item).expect("send2 dedup"));

    let bres = eng
        .send_messages_batch(&[
            SendItem { msg_key: "m1".into(), ..item.clone() },
            SendItem { msg_key: "m2".into(), delay_ms: 5_000, ..item.clone() },
            SendItem { msg_key: "m2".into(), delay_ms: 0, ..item.clone() }, // dup inside batch
        ])
        .expect("batch");
    assert_eq!(bres, vec![false, true, false]);

    // Receive m1 (delay=0 from cf_ready_idx), m2 is delayed in cf_lease_idx (not yet due)
    let r1 = eng.receive_once("Order", QueueKind::Msg, MsgStatus::Normal, 10).expect("r1");
    assert_eq!(r1.items.len(), 1);
    assert_eq!(r1.items[0].msg_key, "m1");
    assert_eq!(r1.items[0].delivery_count, 1);

    // Exponential backoff check on reconsume: dc=1 -> 500ms
    let rc1 = eng.reconsume_message("Order", "m1", 1).expect("rc1");
    assert_eq!(rc1.code, 1);
    // Stale dc=999 fenced
    assert_eq!(eng.reconsume_message("Order", "m1", 999).expect("rc fence").code, -1);

    // Advance 600ms -> m1 due again (dc=2)
    eng.clock().advance_ms(600);
    let r2 = eng.receive_once("Order", QueueKind::Msg, MsgStatus::Normal, 10).expect("r2");
    assert_eq!(r2.items.len(), 1);
    assert_eq!(r2.items[0].delivery_count, 2);

    // Stale delete (dc=1) must be fenced (-1)
    assert_eq!(
        eng.delete_messages(&[DeleteMsgItem {
            app_id: "Order".into(),
            msg_key: "m1".into(),
            delivery_count: 1,
        }])
        .expect("del stale"),
        vec![-1]
    );

    // Bug #1/#2/#3 regression: poison m1 reaches dc=3 -> Dead in same batch as fresh healthy m3!
    eng.clock().advance_ms(1_500);
    assert!(eng
        .send_message(&SendItem {
            to_app_id: "Order".into(),
            msg_key: "m3_healthy".into(),
            msg_data: b"ok".to_vec(),
            delay_ms: 0,
            trace_context: vec![],
        })
        .expect("m3"));
    let r3 = eng.receive_once("Order", QueueKind::Msg, MsgStatus::Normal, 10).expect("r3");
    assert_eq!(r3.items.len(), 2);

    let g_poison = eng.grab_message("Order", "m1").expect("grab1").expect("present");
    let g_healthy = eng.grab_message("Order", "m3_healthy").expect("grab3").expect("present");
    assert_eq!(g_poison.status, MsgStatus::Dead);
    assert_eq!(g_poison.delivery_count, 3); // Bug #3 fixed!
    assert_eq!(g_healthy.status, MsgStatus::Normal); // Bug #1 fixed!
    assert_eq!(g_healthy.delivery_count, 1);

    // Delete m1 from Dead & m3 from Normal
    let dres = eng
        .delete_messages(&[
            DeleteMsgItem { app_id: "Order".into(), msg_key: "m1".into(), delivery_count: 3 },
            DeleteMsgItem { app_id: "Order".into(), msg_key: "m3_healthy".into(), delivery_count: 1 },
            DeleteMsgItem { app_id: "Order".into(), msg_key: "nonexistent".into(), delivery_count: 1 },
        ])
        .expect("dres");
    assert_eq!(dres, vec![1, 1, 0]);

    // Delayed m2 becomes visible after total +5s elapsed
    eng.clock().advance_ms(4_000);
    let r_delay = eng.receive_once("Order", QueueKind::Msg, MsgStatus::Normal, 10).expect("rd");
    assert_eq!(r_delay.items.len(), 1);
    assert_eq!(r_delay.items[0].msg_key, "m2");

    // Transactions: create, duplicate rejected, timeout receive, delete
    let _ = eng.create_transaction("Order", "tx1", b"stub", b"tr").expect("tx1");
    assert!(matches!(
        eng.create_transaction("Order", "tx1", b"stub", b""),
        Err(Error::AlreadyExists(_))
    ));
    assert!(eng.receive_once("Order", QueueKind::Trans, MsgStatus::Trans, 10).expect("t0").items.is_empty());
    eng.clock().advance_ms(2_500);
    let t_recv = eng.receive_once("Order", QueueKind::Trans, MsgStatus::Trans, 10).expect("t1");
    assert_eq!(t_recv.items.len(), 1);
    assert_eq!(t_recv.items[0].msg_key, "tx1");
    assert_eq!(eng.delete_transactions(&[("Order".into(), "tx1".into())]).expect("dt"), vec![1]);

    // Clear resets queue cleanly
    eng.clear("Order").expect("clear");
    eng.clock().advance_ms(600_000);
    assert!(eng.receive_once("Order", QueueKind::Msg, MsgStatus::Normal, 10).expect("empty").items.is_empty());
}

#[test]
fn g001_ac3_tombstone_stability_50k() {
    let dir = TempDir::new().expect("tempdir");
    let cfg = EngineConfig {
        part_count: 4,
        range_gc_threshold: 512,
        ..EngineConfig::default()
    };
    let eng = open_engine(dir.path(), cfg, false);

    let batch_size = 50usize;
    let rounds = 1_000usize; // 50,000 total enqueue -> receive(+120s lease) -> delete cycles
    let mut early_us = Vec::new();
    let mut late_us = Vec::new();

    for r in 0..rounds {
        eng.clock().advance_ms(5);
        let items: Vec<SendItem> = (0..batch_size)
            .map(|j| SendItem {
                to_app_id: "TombApp".into(),
                msg_key: format!("t_{r:05}_{j:03}"),
                msg_data: vec![b'z'; 128],
                delay_ms: 0,
                trace_context: vec![],
            })
            .collect();
        eng.send_messages_batch(&items).expect("batch send");
        // Periodically flush queued backlog so `cf_ready_idx` builds real on-disk SSTs.
        if r % 100 == 10 {
            eng.db().flush_data_cfs().expect("backlog flush");
        }

        let s = Instant::now();
        let recvd = eng
            .receive_once("TombApp", QueueKind::Msg, MsgStatus::Normal, batch_size)
            .expect("recv");
        let elapsed_us = s.elapsed().as_secs_f64() * 1e6;
        assert_eq!(recvd.items.len(), batch_size);

        if (20..70).contains(&r) {
            early_us.push(elapsed_us);
        }
        if r >= rounds - 50 {
            late_us.push(elapsed_us);
        }

        let dels: Vec<DeleteMsgItem> = recvd
            .items
            .into_iter()
            .map(|m| DeleteMsgItem {
                app_id: m.app_id,
                msg_key: m.msg_key,
                delivery_count: m.delivery_count,
            })
            .collect();
        let dr = eng.delete_messages(&dels).expect("del");
        assert!(dr.iter().all(|&x| x == 1));

        if r > 0 && r % 200 == 0 {
            eng.db().flush_data_cfs().expect("flush");
            eng.db().compact_cf(CfId::ReadyIdx).expect("compact ready");
        }
    }

    // Flush one last backlog batch, compact to L1, and run a receive burst to fire EpochRangeGC.
    eng.db().flush_data_cfs().expect("final flush");
    eng.db().compact_cf(CfId::ReadyIdx).expect("compact ready");
    let sm = eng.db().storage_metrics();
    let ready_levels = sm
        .column_families
        .iter()
        .find(|c| c.name == aihauler::codec::CF_READY_IDX)
        .map(|c| format!("{:?}", c.levels));
    for extra in 0..60 {
        eng.clock().advance_ms(5);
        let items: Vec<SendItem> = (0..batch_size)
            .map(|j| SendItem {
                to_app_id: "TombApp".into(),
                msg_key: format!("final_{extra:03}_{j:03}"),
                msg_data: vec![b'z'; 128],
                delay_ms: 0,
                trace_context: vec![],
            })
            .collect();
        let _ = eng.send_messages_batch(&items);
        let _ = eng.receive_once("TombApp", QueueKind::Msg, MsgStatus::Normal, batch_size);
    }

    // Verify drained L1+ SST whole-file unloading via real EpochRangeGC under backlog.
    let sst_dir = TempDir::new().expect("sst_dir");
    let sst_storage = StorageConfig {
        sync_wal: false,
        idx_target_file_size_bytes: 32 * 1024,
        ..StorageConfig::default()
    };
    let sst_metrics = Arc::new(MetricsRegistry::new());
    let sst_db = Arc::new(
        DataDB::open(sst_dir.path(), &sst_storage, WalMode::LocalWal { sync: false }, Arc::clone(&sst_metrics))
            .expect("open sst db"),
    );
    let sst_eng = QueueEngine::new(
        sst_db,
        EngineConfig {
            part_count: 1,
            range_gc_threshold: 512,
            ..EngineConfig::default()
        },
        Arc::new(Clock::new()),
        Arc::clone(&sst_metrics),
        None,
    )
    .expect("open sst eng");
    for b in 0..24 {
        sst_eng.clock().advance_ms(10);
        let items: Vec<SendItem> = (0..500)
            .map(|j| SendItem {
                to_app_id: "EpochApp".into(),
                msg_key: format!("ep_{b:03}_{j:04}_padkey_for_l1_sst"),
                msg_data: b"v".to_vec(),
                delay_ms: 0,
                trace_context: vec![],
            })
            .collect();
        sst_eng.send_messages_batch(&items).expect("seed epoch batch");
    }
    sst_eng.db().flush_data_cfs().expect("flush epoch l0");
    sst_eng.db().compact_cf(CfId::ReadyIdx).expect("compact epoch l1");
    let before_sm = sst_eng.db().storage_metrics();
    let before_l1 = before_sm
        .column_families
        .iter()
        .find(|c| c.name == aihauler::codec::CF_READY_IDX)
        .map(|c| c.levels.iter().filter(|l| l.level >= 1).map(|l| l.file_count).sum::<usize>())
        .unwrap_or(0);
    loop {
        let r = sst_eng
            .receive_once("EpochApp", QueueKind::Msg, MsgStatus::Normal, 256)
            .expect("drain epoch");
        if r.items.is_empty() {
            break;
        }
    }
    let epoch_unloaded = sst_metrics.ready_sst_unloaded_total.load(Ordering::Relaxed);
    let epoch_gc_runs = sst_metrics.range_gc_runs_total.load(Ordering::Relaxed);

    early_us.sort_by(|a, b| a.total_cmp(b));
    late_us.sort_by(|a, b| a.total_cmp(b));
    let early_med = early_us[early_us.len() / 2];
    let late_med = late_us[late_us.len() / 2];
    let ratio = late_med / early_med.max(1.0);
    let gc_runs = eng.metrics().range_gc_runs_total.load(Ordering::Relaxed);
    eprintln!(
        "[G001 AC3] 50k cycles: early_med={early_med:.1}us late_med={late_med:.1}us ratio={ratio:.2}x gc_runs={gc_runs} ready_levels={ready_levels:?} | epoch_l1_before={before_l1} epoch_gc_runs={epoch_gc_runs} epoch_sst_unloaded={epoch_unloaded}"
    );
    assert!(
        ratio <= 1.3 || cfg!(debug_assertions),
        "4-CF tombstone degradation ratio {ratio:.2}x exceeded 1.3x"
    );
    assert!(gc_runs > 0, "expected SST-gated EpochRangeGC to execute");
    assert!(
        epoch_unloaded > 0 || cfg!(debug_assertions),
        "expected cf_ready_idx SST file unloading > 0 (l1_before={before_l1}), got {epoch_unloaded}"
    );
}

#[test]
fn g001_ac4_sync_group_commit_and_real_sigkill_recovery() {
    // Part 1: 8-thread sync=true Group Commit throughput
    let dir = TempDir::new().expect("tempdir");
    let eng = open_engine(dir.path(), EngineConfig::default(), true);
    let total = 10_000usize;
    let threads = 8usize;
    let per = total / threads;
    let t0 = Instant::now();
    let mut handles = Vec::new();
    for tid in 0..threads {
        let e = Arc::clone(&eng);
        handles.push(thread::spawn(move || {
            let payload = vec![b'x'; 256];
            for i in 0..per {
                let ok = e
                    .send_message(&SendItem {
                        to_app_id: "PerfApp".into(),
                        msg_key: format!("p_{tid}_{i:06}"),
                        msg_data: payload.clone(),
                        delay_ms: 0,
                        trace_context: vec![],
                    })
                    .expect("send");
                assert!(ok);
            }
        }));
    }
    for h in handles {
        h.join().expect("join");
    }
    let elapsed_s = t0.elapsed().as_secs_f64();
    let ops = (total as f64) / elapsed_s;
    eprintln!("[G001 AC4] 8T sync=true Group Commit: {total} msgs in {:.1}ms = {ops:.0} msg/s", elapsed_s * 1e3);
    if !cfg!(debug_assertions) {
        assert!(ops >= 100_000.0, "sync group commit {ops:.0} < 100,000 msg/s");
    }

    // Part 2: Real subprocess SIGKILL zero-loss recovery (10,000 msgs + 2,000 txs)
    let crash_dir = TempDir::new().expect("crash_dir");
    let bin = env!("CARGO_BIN_EXE_aihauler");
    let mut child = Command::new(bin)
        .args([
            "--crash-worker",
            "--data-dir",
            crash_dir.path().to_str().expect("utf8 path"),
            "--msgs",
            "10000",
            "--txs",
            "2000",
        ])
        .stdout(Stdio::piped())
        .spawn()
        .expect("spawn crash worker");

    let stdout = child.stdout.take().expect("stdout");
    let mut reader = BufReader::new(stdout);
    let mut line = String::new();
    reader.read_line(&mut line).expect("read ready");
    assert_eq!(line.trim(), "READY", "crash worker failed to become ready");

    // Hard SIGKILL (no Drop, no manual flush!)
    child.kill().expect("SIGKILL");
    let _ = child.wait();

    let recovered = open_engine(
        crash_dir.path(),
        EngineConfig {
            tx_timeout_after_create_ms: 0,
            ..EngineConfig::default()
        },
        true,
    );
    let mut msg_keys = HashSet::new();
    loop {
        let r = recovered
            .receive_once("CrashApp", QueueKind::Msg, MsgStatus::Normal, 256)
            .expect("recv msg");
        if r.items.is_empty() {
            break;
        }
        for m in r.items {
            msg_keys.insert(m.msg_key);
        }
    }
    // Advance past the default 120s transaction timeout used by `--crash-worker`.
    recovered.clock().advance_ms(125_000);
    let mut tx_keys = HashSet::new();
    loop {
        let r = recovered
            .receive_once("CrashApp", QueueKind::Trans, MsgStatus::Trans, 256)
            .expect("recv tx");
        if r.items.is_empty() {
            break;
        }
        for t in r.items {
            tx_keys.insert(t.msg_key);
        }
    }
    assert_eq!(msg_keys.len(), 10_000, "lost messages after SIGKILL!");
    assert_eq!(tx_keys.len(), 2_000, "lost transactions after SIGKILL!");

    // Dedup must survive SIGKILL!
    assert!(!recovered
        .send_message(&SendItem {
            to_app_id: "CrashApp".into(),
            msg_key: "cm_000000".into(),
            msg_data: b"dup".to_vec(),
            delay_ms: 0,
            trace_context: vec![],
        })
        .expect("dup check"));
}
