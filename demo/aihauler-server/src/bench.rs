//! Comprehensive Engine Benchmarks & Correctness Verification Suite
//! directly mirroring TL.Hauler's `MsgBenchmarkTests` & `TransBenchmarkTests`,
//! plus Group Commit (`sync=true` vs `sync=false`), Bug #1 Dead-Letter Regression,
//! Lease Fencing, Anti-Tombstone Range GC, and Crash-Recovery Durability tests.

use std::collections::HashSet;
use std::path::PathBuf;
use std::sync::Arc;
use std::thread;
use std::time::Instant;

use serde::Serialize;

use crate::codec::MsgStatus;
use crate::engine::{AiHaulerEngine, DeleteMsgItem, EngineConfig, SendItem};

#[derive(Debug, Serialize)]
pub struct BenchReport {
    pub send_pileup_async_wal: CaseResult,
    pub send_pileup_sync_wal_group_commit: CaseResult,
    pub send_batch_sync_wal: CaseResult,
    pub send_recv_del_async_wal: CaseResult,
    pub send_recv_del_sync_wal_group_commit: CaseResult,
    pub trans_lifecycle_sync_wal: CaseResult,
    pub tombstone_stability_50k: TombstoneResult,
    pub bug1_dead_letter_batch_isolation_passed: bool,
    pub lease_fencing_cas_passed: bool,
    pub crash_recovery_zero_loss_passed: bool,
}

#[derive(Debug, Serialize)]
pub struct CaseResult {
    pub count: usize,
    pub threads: usize,
    pub elapsed_ms: f64,
    pub ops_per_sec: f64,
    pub p50_us: f64,
    pub p99_us: f64,
}

#[derive(Debug, Serialize)]
pub struct TombstoneResult {
    pub cycles: usize,
    pub first_receive_us: f64,
    pub final_receive_us: f64,
    pub range_gc_runs: u64,
}

fn percentile(sorted: &[f64], p: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let idx = ((sorted.len() as f64 * p).ceil() as usize).saturating_sub(1);
    sorted[idx.min(sorted.len() - 1)]
}

fn fresh_dir(name: &str) -> PathBuf {
    let p = std::env::temp_dir().join(format!("aihauler_bench_{}_{}", name, std::process::id()));
    let _ = std::fs::remove_dir_all(&p);
    std::fs::create_dir_all(&p).expect("mkdir");
    p
}

fn run_send_pileup(sync_wal: bool, count: usize, threads: usize) -> CaseResult {
    let dir = fresh_dir(if sync_wal { "pileup_sync" } else { "pileup_async" });
    let cfg = EngineConfig {
        part_count: 16,
        sync_wal,
        group_commit_batch_us: if sync_wal { 150 } else { 0 },
        ..EngineConfig::default()
    };
    let engine = Arc::new(AiHaulerEngine::open(&dir, cfg).expect("open"));
    let per_thread = count / threads;
    let t0 = Instant::now();
    let mut handles = Vec::with_capacity(threads);
    for tid in 0..threads {
        let eng = Arc::clone(&engine);
        handles.push(thread::spawn(move || {
            let mut lats = Vec::with_capacity(per_thread);
            let payload = vec![b'x'; 256];
            for i in 0..per_thread {
                let id = tid * per_thread + i;
                let item = SendItem {
                    to_app_id: "User".to_string(),
                    msg_key: format!("msg_{id:08}"),
                    msg_data: payload.clone(),
                    delay_ms: 0,
                    trace_context: b"00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01".to_vec(),
                };
                let s = Instant::now();
                assert!(eng.send_message(&item).expect("send"));
                lats.push(s.elapsed().as_secs_f64() * 1e6);
            }
            lats
        }));
    }
    let mut all_lats = Vec::with_capacity(count);
    for h in handles {
        all_lats.extend(h.join().expect("join"));
    }
    let elapsed_ms = t0.elapsed().as_secs_f64() * 1e3;
    all_lats.sort_by(|a, b| a.total_cmp(b));
    drop(engine);
    let _ = std::fs::remove_dir_all(&dir);
    CaseResult {
        count: all_lats.len(),
        threads,
        elapsed_ms,
        ops_per_sec: all_lats.len() as f64 / (elapsed_ms / 1e3),
        p50_us: percentile(&all_lats, 0.50),
        p99_us: percentile(&all_lats, 0.99),
    }
}

fn run_send_batch_sync(count: usize, batch_size: usize, threads: usize) -> CaseResult {
    let dir = fresh_dir("batch_sync");
    let cfg = EngineConfig {
        part_count: 16,
        sync_wal: true,
        group_commit_batch_us: 150,
        ..EngineConfig::default()
    };
    let engine = Arc::new(AiHaulerEngine::open(&dir, cfg).expect("open"));
    let batches_per_thread = (count / threads) / batch_size;
    let t0 = Instant::now();
    let mut handles = Vec::with_capacity(threads);
    for tid in 0..threads {
        let eng = Arc::clone(&engine);
        handles.push(thread::spawn(move || {
            let mut lats = Vec::with_capacity(batches_per_thread);
            let payload = vec![b'x'; 256];
            for b in 0..batches_per_thread {
                let mut items = Vec::with_capacity(batch_size);
                for j in 0..batch_size {
                    let id = ((tid * batches_per_thread) + b) * batch_size + j;
                    items.push(SendItem {
                        to_app_id: "User".to_string(),
                        msg_key: format!("bmsg_{id:08}"),
                        msg_data: payload.clone(),
                        delay_ms: 0,
                        trace_context: Vec::new(),
                    });
                }
                let s = Instant::now();
                let res = eng.send_messages_batch(&items).expect("batch");
                assert!(res.iter().all(|&x| x));
                lats.push(s.elapsed().as_secs_f64() * 1e6);
            }
            lats
        }));
    }
    let mut all_lats = Vec::new();
    for h in handles {
        all_lats.extend(h.join().expect("join"));
    }
    let elapsed_ms = t0.elapsed().as_secs_f64() * 1e3;
    all_lats.sort_by(|a, b| a.total_cmp(b));
    let total_msgs = all_lats.len() * batch_size;
    drop(engine);
    let _ = std::fs::remove_dir_all(&dir);
    CaseResult {
        count: total_msgs,
        threads,
        elapsed_ms,
        ops_per_sec: total_msgs as f64 / (elapsed_ms / 1e3),
        p50_us: percentile(&all_lats, 0.50),
        p99_us: percentile(&all_lats, 0.99),
    }
}

fn run_send_recv_delete(sync_wal: bool, count: usize, threads: usize) -> CaseResult {
    let dir = fresh_dir(if sync_wal { "srd_sync" } else { "srd_async" });
    let cfg = EngineConfig {
        part_count: 16,
        sync_wal,
        group_commit_batch_us: if sync_wal { 150 } else { 0 },
        ..EngineConfig::default()
    };
    let engine = Arc::new(AiHaulerEngine::open(&dir, cfg).expect("open"));
    let t0 = Instant::now();

    // Concurrent producers
    let per_prod = count / threads;
    let mut prod_handles = Vec::with_capacity(threads);
    for tid in 0..threads {
        let eng = Arc::clone(&engine);
        prod_handles.push(thread::spawn(move || {
            let payload = vec![b'a'; 192];
            for i in 0..per_prod {
                let id = tid * per_prod + i;
                eng.send_message(&SendItem {
                    to_app_id: "User".to_string(),
                    msg_key: format!("srd_{id:08}"),
                    msg_data: payload.clone(),
                    delay_ms: 0,
                    trace_context: Vec::new(),
                })
                .expect("send");
            }
        }));
    }

    // Concurrent consumers receiving + deleting in batches of 32 (matching TL.PipeQueue)
    let seen = Arc::new(parking_lot::Mutex::new(HashSet::<String>::with_capacity(count)));
    let target = per_prod * threads;
    let mut cons_handles = Vec::with_capacity(4);
    for _ in 0..4 {
        let eng = Arc::clone(&engine);
        let seen_c = Arc::clone(&seen);
        cons_handles.push(thread::spawn(move || {
            let mut lats = Vec::new();
            loop {
                if seen_c.lock().len() >= target {
                    break;
                }
                let s = Instant::now();
                let batch = eng
                    .receive_messages("User", MsgStatus::Normal, 32, 20)
                    .expect("recv");
                if batch.is_empty() {
                    continue;
                }
                let dels: Vec<DeleteMsgItem> = batch
                    .iter()
                    .map(|m| DeleteMsgItem {
                        app_id: m.app_id.clone(),
                        msg_key: m.msg_key.clone(),
                        delivery_count: m.delivery_count,
                    })
                    .collect();
                let res = eng.delete_messages(&dels).expect("del");
                assert!(res.iter().all(|&r| r == 1));
                lats.push(s.elapsed().as_secs_f64() * 1e6);
                let mut g = seen_c.lock();
                for m in batch {
                    assert!(g.insert(m.msg_key), "duplicate delivery detected!");
                }
            }
            lats
        }));
    }

    for h in prod_handles {
        h.join().expect("prod join");
    }
    let mut all_lats = Vec::new();
    for h in cons_handles {
        all_lats.extend(h.join().expect("cons join"));
    }
    let elapsed_ms = t0.elapsed().as_secs_f64() * 1e3;
    assert_eq!(seen.lock().len(), target);
    // Verify queue truly empty even after advancing virtual clock 10 minutes
    engine.advance_clock_ms(600_000);
    assert!(
        engine
            .receive_messages("User", MsgStatus::Normal, 64, 0)
            .expect("empty")
            .is_empty()
    );
    all_lats.sort_by(|a, b| a.total_cmp(b));
    drop(engine);
    let _ = std::fs::remove_dir_all(&dir);
    CaseResult {
        count: target,
        threads,
        elapsed_ms,
        ops_per_sec: target as f64 / (elapsed_ms / 1e3),
        p50_us: percentile(&all_lats, 0.50),
        p99_us: percentile(&all_lats, 0.99),
    }
}

fn run_trans_lifecycle_sync(count: usize, threads: usize) -> CaseResult {
    let dir = fresh_dir("trans_sync");
    let cfg = EngineConfig {
        part_count: 16,
        sync_wal: true,
        group_commit_batch_us: 150,
        tx_timeout_after_create_ms: 0, // immediate timeout like TransBenchmarkTests.cs
        tx_timeout_after_receive_ms: 10_000,
        ..EngineConfig::default()
    };
    let engine = Arc::new(AiHaulerEngine::open(&dir, cfg).expect("open"));
    let per_thread = count / threads;
    let t0 = Instant::now();
    let mut handles = Vec::with_capacity(threads);
    for tid in 0..threads {
        let eng = Arc::clone(&engine);
        handles.push(thread::spawn(move || {
            let mut lats = Vec::with_capacity(per_thread);
            for i in 0..per_thread {
                let id = format!("tx_{:08}", tid * per_thread + i);
                let s = Instant::now();
                eng.create_transaction("User", &id, b"{\"db\":1,\"zone\":100}", b"")
                    .expect("create_tx");
                lats.push(s.elapsed().as_secs_f64() * 1e6);
            }
            lats
        }));
    }
    let mut all_lats = Vec::with_capacity(count);
    for h in handles {
        all_lats.extend(h.join().expect("join"));
    }
    let mut received = 0usize;
    let total = per_thread * threads;
    while received < total {
        let txs = engine
            .receive_timeout_transactions("User", 64, 0)
            .expect("recv_tx");
        if txs.is_empty() {
            break;
        }
        let pairs: Vec<(String, String)> = txs
            .into_iter()
            .map(|t| (t.app_id, t.msg_key))
            .collect();
        let r = engine.delete_transactions(&pairs).expect("del_tx");
        assert!(r.iter().all(|&x| x == 1));
        received += pairs.len();
    }
    assert_eq!(received, total);
    let elapsed_ms = t0.elapsed().as_secs_f64() * 1e3;
    all_lats.sort_by(|a, b| a.total_cmp(b));
    drop(engine);
    let _ = std::fs::remove_dir_all(&dir);
    CaseResult {
        count: total,
        threads,
        elapsed_ms,
        ops_per_sec: total as f64 / (elapsed_ms / 1e3),
        p50_us: percentile(&all_lats, 0.50),
        p99_us: percentile(&all_lats, 0.99),
    }
}

fn run_tombstone_stability(cycles: usize) -> TombstoneResult {
    let dir = fresh_dir("tombstone");
    let cfg = EngineConfig {
        part_count: 4,
        sync_wal: false,
        range_gc_threshold: 2_048,
        ..EngineConfig::default()
    };
    let engine = AiHaulerEngine::open(&dir, cfg).expect("open");
    let batch_size = 50;
    let rounds = cycles / batch_size;
    let mut first_us = 0.0;
    let mut final_us = 0.0;

    for r in 0..rounds {
        // Advance virtual clock 2ms per round so each round is a distinct timestamp epoch,
        // matching real production time progression rather than 50,000 keys colliding in 1ms.
        engine.advance_clock_ms(2);
        let mut items = Vec::with_capacity(batch_size);
        for j in 0..batch_size {
            items.push(SendItem {
                to_app_id: "TombApp".to_string(),
                msg_key: format!("t_{r:05}_{j:03}"),
                msg_data: vec![b'z'; 128],
                delay_ms: 0,
                trace_context: Vec::new(),
            });
        }
        engine.send_messages_batch(&items).expect("batch");
        let s = Instant::now();
        let recvd = engine
            .receive_messages("TombApp", MsgStatus::Normal, batch_size, 0)
            .expect("recv");
        let us = s.elapsed().as_secs_f64() * 1e6;
        assert_eq!(recvd.len(), batch_size);
        if r == 1 {
            first_us = us;
        }
        if r + 1 == rounds {
            final_us = us;
        }
        let dels: Vec<DeleteMsgItem> = recvd
            .into_iter()
            .map(|m| DeleteMsgItem {
                app_id: m.app_id,
                msg_key: m.msg_key,
                delivery_count: m.delivery_count,
            })
            .collect();
        let dr = engine.delete_messages(&dels).expect("del");
        assert!(dr.iter().all(|&x| x == 1));
        if r > 0 && r % 250 == 0 {
            let _ = engine.flush_all();
        }
    }
    let stats = engine.stats();
    drop(engine);
    let _ = std::fs::remove_dir_all(&dir);
    TombstoneResult {
        cycles: rounds * batch_size,
        first_receive_us: first_us,
        final_receive_us: final_us,
        range_gc_runs: stats.total_range_gc_runs,
    }
}

/// Regression test proving TL.Hauler Bug #1 (`status = deadStatus` loop mutation) & Bug #2 & #3 are fixed.
fn verify_bug1_dead_letter_batch_isolation() -> bool {
    let dir = fresh_dir("bug1");
    let cfg = EngineConfig {
        part_count: 1, // Force all items into the exact same shard!
        sync_wal: true,
        max_normal_redelivery_count: 2, // dc=3 triggers Dead
        hidden_after_receive_ms: 1_000,
        ..EngineConfig::default()
    };
    let engine = AiHaulerEngine::open(&dir, cfg).expect("open");

    // Insert msg_poison first, consume twice (dc=2).
    engine
        .send_message(&SendItem {
            to_app_id: "BugApp".into(),
            msg_key: "msg_poison".into(),
            msg_data: b"poison".to_vec(),
            delay_ms: 0,
            trace_context: Vec::new(),
        })
        .expect("send poison");
    for _ in 0..2 {
        let r = engine
            .receive_messages("BugApp", MsgStatus::Normal, 10, 0)
            .expect("recv");
        assert_eq!(r.len(), 1);
        engine.advance_clock_ms(1_500);
    }

    // Now insert fresh healthy sibling `msg_healthy` in the SAME shard!
    engine
        .send_message(&SendItem {
            to_app_id: "BugApp".into(),
            msg_key: "msg_healthy".into(),
            msg_data: b"healthy".to_vec(),
            delay_ms: 0,
            trace_context: Vec::new(),
        })
        .expect("send healthy");

    // Receive BOTH in a single batch!
    // In TL.Hauler's Redis Lua script, msg_poison transitions to Dead (`status = '2'`),
    // corrupting msg_healthy into Dead too! In AiHauler, msg_healthy MUST remain Normal!
    let batch = engine
        .receive_messages("BugApp", MsgStatus::Normal, 10, 0)
        .expect("batch recv");
    assert_eq!(batch.len(), 2);

    let g_poison = engine.grab_message("BugApp", "msg_poison").expect("grab").unwrap();
    let g_healthy = engine.grab_message("BugApp", "msg_healthy").expect("grab").unwrap();

    let ok = g_poison.status == MsgStatus::Dead
        && g_poison.delivery_count == 3
        && g_healthy.status == MsgStatus::Normal
        && g_healthy.delivery_count == 1;

    drop(engine);
    let _ = std::fs::remove_dir_all(&dir);
    ok
}

fn verify_lease_fencing_cas() -> bool {
    let dir = fresh_dir("fencing");
    let cfg = EngineConfig {
        part_count: 4,
        sync_wal: true,
        hidden_after_receive_ms: 1_000,
        ..EngineConfig::default()
    };
    let engine = AiHaulerEngine::open(&dir, cfg).expect("open");
    engine
        .send_message(&SendItem {
            to_app_id: "FenceApp".into(),
            msg_key: "fence_1".into(),
            msg_data: b"data".to_vec(),
            delay_ms: 0,
            trace_context: Vec::new(),
        })
        .expect("send");

    // Consumer A receives (dc=1) and stalls past lease timeout.
    let a = engine.receive_messages("FenceApp", MsgStatus::Normal, 1, 0).expect("a");
    assert_eq!(a[0].delivery_count, 1);

    // Lease expires -> Consumer B receives (dc=2).
    engine.advance_clock_ms(2_000);
    let b = engine.receive_messages("FenceApp", MsgStatus::Normal, 1, 0).expect("b");
    assert_eq!(b[0].delivery_count, 2);

    // Stale Consumer A attempts Delete (dc=1) and Reconsume (dc=1) -> BOTH MUST be fenced (-1)!
    let del_a = engine
        .delete_messages(&[DeleteMsgItem {
            app_id: "FenceApp".into(),
            msg_key: "fence_1".into(),
            delivery_count: 1,
        }])
        .expect("del_a");
    let rec_a = engine
        .reconsume_message("FenceApp", "fence_1", 1)
        .expect("rec_a");

    // Consumer B deletes with dc=2 -> MUST succeed (1)!
    let del_b = engine
        .delete_messages(&[DeleteMsgItem {
            app_id: "FenceApp".into(),
            msg_key: "fence_1".into(),
            delivery_count: 2,
        }])
        .expect("del_b");

    let ok = del_a == vec![-1] && rec_a.code == -1 && del_b == vec![1];
    drop(engine);
    let _ = std::fs::remove_dir_all(&dir);
    ok
}

fn verify_crash_recovery_zero_loss() -> bool {
    let dir = fresh_dir("recovery");
    let cfg = EngineConfig {
        part_count: 8,
        sync_wal: true,
        tx_timeout_after_create_ms: 0,
        ..EngineConfig::default()
    };

    // Phase 1: Write 1,000 messages + 200 transactions with sync_wal=true, then drop DB abruptly without manual flush.
    {
        let engine = AiHaulerEngine::open(&dir, cfg.clone()).expect("open1");
        for i in 0..1000 {
            assert!(engine
                .send_message(&SendItem {
                    to_app_id: "CrashApp".into(),
                    msg_key: format!("crash_m_{i:04}"),
                    msg_data: format!("payload_{i}").into_bytes(),
                    delay_ms: 0,
                    trace_context: b"trace-ok".to_vec(),
                })
                .expect("send"));
        }
        for i in 0..200 {
            engine
                .create_transaction("CrashApp", &format!("crash_tx_{i:04}"), b"tx_stub", b"")
                .expect("tx");
        }
    }

    // Phase 2: Reopen AiDb from disk WAL -> verify ZERO loss!
    let ok = {
        let engine = AiHaulerEngine::open(&dir, cfg).expect("open2");
        let mut msg_keys = HashSet::new();
        loop {
            let batch = engine
                .receive_messages("CrashApp", MsgStatus::Normal, 100, 0)
                .expect("recv");
            if batch.is_empty() {
                break;
            }
            for m in batch {
                msg_keys.insert(m.msg_key);
            }
        }
        let mut tx_keys = HashSet::new();
        loop {
            let batch = engine
                .receive_timeout_transactions("CrashApp", 100, 0)
                .expect("recv_tx");
            if batch.is_empty() {
                break;
            }
            for t in batch {
                tx_keys.insert(t.msg_key);
            }
        }
        // Dedup must also survive restart!
        let dup = engine
            .send_message(&SendItem {
                to_app_id: "CrashApp".into(),
                msg_key: "crash_m_0000".into(),
                msg_data: b"overwrite".to_vec(),
                delay_ms: 0,
                trace_context: Vec::new(),
            })
            .expect("dup");
        msg_keys.len() == 1000 && tx_keys.len() == 200 && !dup
    };
    let _ = std::fs::remove_dir_all(&dir);
    ok
}

pub fn run_all_benchmarks() -> BenchReport {
    eprintln!("[Bench] Running SendPileUp (10,000 msgs, async WAL, 8 threads)...");
    let send_pileup_async_wal = run_send_pileup(false, 10_000, 8);
    eprintln!("[Bench] Running SendPileUp (10,000 msgs, sync WAL Group Commit, 8 threads)...");
    let send_pileup_sync_wal_group_commit = run_send_pileup(true, 10_000, 8);
    eprintln!("[Bench] Running SendMessagesBatch (50,000 msgs, batch=50, sync WAL, 8 threads)...");
    let send_batch_sync_wal = run_send_batch_sync(50_000, 50, 8);
    eprintln!("[Bench] Running SendReceiveDelete (10,000 msgs, async WAL, 4 prod + 4 cons)...");
    let send_recv_del_async_wal = run_send_recv_delete(false, 10_000, 4);
    eprintln!("[Bench] Running SendReceiveDelete (10,000 msgs, sync WAL Group Commit, 4 prod + 4 cons)...");
    let send_recv_del_sync_wal_group_commit = run_send_recv_delete(true, 10_000, 4);
    eprintln!("[Bench] Running TransLifecycle (10,000 txs, sync WAL Group Commit, 8 threads)...");
    let trans_lifecycle_sync_wal = run_trans_lifecycle_sync(10_000, 8);
    eprintln!("[Bench] Running Anti-Tombstone Stability (50,000 enqueue->receive->delete cycles)...");
    let tombstone_stability_50k = run_tombstone_stability(50_000);
    eprintln!("[Bench] Running Correctness & Fault-Injection Verification...");
    let bug1_dead_letter_batch_isolation_passed = verify_bug1_dead_letter_batch_isolation();
    let lease_fencing_cas_passed = verify_lease_fencing_cas();
    let crash_recovery_zero_loss_passed = verify_crash_recovery_zero_loss();

    BenchReport {
        send_pileup_async_wal,
        send_pileup_sync_wal_group_commit,
        send_batch_sync_wal,
        send_recv_del_async_wal,
        send_recv_del_sync_wal_group_commit,
        trans_lifecycle_sync_wal,
        tombstone_stability_50k,
        bug1_dead_letter_batch_isolation_passed,
        lease_fencing_cas_passed,
        crash_recovery_zero_loss_passed,
    }
}
