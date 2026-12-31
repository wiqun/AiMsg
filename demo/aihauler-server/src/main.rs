mod bench;
mod codec;
mod engine;
mod server;

use std::path::PathBuf;
use std::sync::Arc;

use engine::{AiHaulerEngine, EngineConfig};

fn main() {
    let args: Vec<String> = std::env::args().collect();

    if args.iter().any(|a| a == "--bench") {
        let report = bench::run_all_benchmarks();
        println!(
            "{}",
            serde_json::to_string_pretty(&report).expect("serialize report")
        );
        assert!(report.bug1_dead_letter_batch_isolation_passed);
        assert!(report.lease_fencing_cas_passed);
        assert!(report.crash_recovery_zero_loss_passed);
        return;
    }

    let mut addr = "127.0.0.1:18765".to_string();
    let mut data_dir = PathBuf::from("./data_aihauler");
    let mut cfg = EngineConfig::default();

    let mut i = 1;
    while i < args.len() {
        match args[i].as_str() {
            "--addr" if i + 1 < args.len() => {
                addr = args[i + 1].clone();
                i += 2;
            }
            "--data-dir" if i + 1 < args.len() => {
                data_dir = PathBuf::from(&args[i + 1]);
                i += 2;
            }
            "--no-sync" => {
                cfg.sync_wal = false;
                i += 1;
            }
            "--demo-fast-timeouts" => {
                cfg.hidden_after_receive_ms = 2_000;
                cfg.hidden_first_reconsume_ms = 1_000;
                cfg.hidden_reconsume_dead_ms = 5_000;
                cfg.max_normal_redelivery_count = 2;
                cfg.tx_timeout_after_create_ms = 2_000;
                cfg.tx_timeout_after_receive_ms = 1_000;
                i += 1;
            }
            _ => {
                i += 1;
            }
        }
    }

    let engine = Arc::new(AiHaulerEngine::open(&data_dir, cfg).expect("open AiHaulerEngine"));
    server::serve(&addr, engine).expect("server failed");
}
