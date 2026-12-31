use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::common::error::{Error, Result};

pub const MAX_APP_ID_BYTES: usize = 128;
pub const MAX_MSG_KEY_BYTES: usize = 256;
pub const MAX_MSG_DATA_BYTES: usize = 4 * 1024 * 1024;
pub const MAX_TRACE_BYTES: usize = 512;
pub const MAX_RECEIVE_COUNT: usize = 256;
pub const MAX_BATCH_MESSAGES: usize = 500;
pub const MAX_BATCH_TOTAL_BYTES: usize = 8 * 1024 * 1024;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StorageConfig {
    pub block_cache_bytes: usize,
    pub table_cache_capacity: usize,
    pub write_buffer_manager_bytes: usize,
    pub max_open_files: usize,
    pub wal_preallocate_bytes: u64,
    pub max_wal_bytes: u64,
    pub max_total_wal_bytes: u64,
    pub group_commit_batch_us: u64,
    pub sync_wal: bool,
    pub disable_data_wal: bool,
    pub max_background_flushes: usize,
    pub max_background_compactions: usize,
    pub idx_target_file_size_bytes: u64,
}

impl Default for StorageConfig {
    fn default() -> Self {
        Self {
            block_cache_bytes: 64 * 1024 * 1024,
            table_cache_capacity: 256,
            write_buffer_manager_bytes: 128 * 1024 * 1024,
            max_open_files: 1024,
            wal_preallocate_bytes: 8 * 1024 * 1024,
            max_wal_bytes: 64 * 1024 * 1024,
            max_total_wal_bytes: 256 * 1024 * 1024,
            group_commit_batch_us: 150,
            sync_wal: true,
            disable_data_wal: false,
            max_background_flushes: 2,
            max_background_compactions: 4,
            idx_target_file_size_bytes: 8 * 1024 * 1024,
        }
    }
}

impl StorageConfig {
    pub fn validate(&self) -> Result<()> {
        if self.max_open_files < 16 {
            return Err(Error::InvalidArgument("max_open_files must be >= 16".into()));
        }
        if self.max_background_flushes == 0 || self.max_background_compactions == 0 {
            return Err(Error::InvalidArgument(
                "background thread counts must be >= 1".into(),
            ));
        }
        if self.wal_preallocate_bytes > self.max_wal_bytes {
            return Err(Error::InvalidArgument(
                "wal_preallocate_bytes must be <= max_wal_bytes".into(),
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EngineConfig {
    pub part_count: u8,
    pub hidden_after_receive_ms: i64,
    pub hidden_first_reconsume_ms: i64,
    pub hidden_reconsume_dead_ms: i64,
    pub max_normal_redelivery_count: u32,
    pub tx_timeout_after_create_ms: i64,
    pub tx_timeout_after_receive_ms: i64,
    /// Number of tombstones accumulated before checking SST-gated `EpochRangeGC`.
    pub range_gc_threshold: u64,
}

impl Default for EngineConfig {
    fn default() -> Self {
        Self {
            part_count: 16,
            hidden_after_receive_ms: 120_000,
            hidden_first_reconsume_ms: 30_000,
            hidden_reconsume_dead_ms: 3_600_000,
            max_normal_redelivery_count: 5,
            tx_timeout_after_create_ms: 120_000,
            tx_timeout_after_receive_ms: 30_000,
            range_gc_threshold: 1_024,
        }
    }
}

impl EngineConfig {
    pub fn validate(&self) -> Result<()> {
        if self.part_count == 0 {
            return Err(Error::InvalidArgument("part_count must be >= 1".into()));
        }
        if self.hidden_after_receive_ms < 0
            || self.hidden_first_reconsume_ms < 0
            || self.hidden_reconsume_dead_ms < 0
            || self.tx_timeout_after_create_ms < 0
            || self.tx_timeout_after_receive_ms < 0
        {
            return Err(Error::InvalidArgument("timeouts must be >= 0".into()));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PeerConfig {
    pub node_id: u64,
    pub grpc_addr: String,
    pub raft_addr: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClusterConfig {
    pub node_id: u64,
    pub num_groups: u32,
    pub raft_sync_log: bool,
    pub disable_data_wal: bool,
    pub wal_segment_bytes: u64,
    pub wal_max_sealed_segments: usize,
    pub snapshot_logs_threshold: u64,
    pub tick_interval_ms: u64,
    pub heartbeat_ticks: u32,
    pub election_min_ticks: u32,
    pub election_max_ticks: u32,
    pub peers: BTreeMap<u64, PeerConfig>,
}

impl Default for ClusterConfig {
    fn default() -> Self {
        Self {
            node_id: 1,
            num_groups: 16,
            raft_sync_log: true,
            disable_data_wal: true,
            wal_segment_bytes: 8 * 1024 * 1024,
            wal_max_sealed_segments: 2,
            snapshot_logs_threshold: 10_000,
            tick_interval_ms: 20,
            heartbeat_ticks: 3,
            election_min_ticks: 15,
            election_max_ticks: 30,
            peers: BTreeMap::new(),
        }
    }
}

impl ClusterConfig {
    pub fn validate(&self) -> Result<()> {
        if self.node_id == 0 {
            return Err(Error::InvalidArgument("node_id must be >= 1".into()));
        }
        if self.num_groups == 0 || self.num_groups > 256 {
            return Err(Error::InvalidArgument(
                "num_groups must be in 1..=256".into(),
            ));
        }
        if self.election_min_ticks == 0 || self.election_max_ticks <= self.election_min_ticks {
            return Err(Error::InvalidArgument(
                "invalid election tick range".into(),
            ));
        }
        if self.snapshot_logs_threshold < 16 {
            return Err(Error::InvalidArgument(
                "snapshot_logs_threshold must be >= 16".into(),
            ));
        }
        if self.wal_segment_bytes < 256 * 1024 {
            return Err(Error::InvalidArgument(
                "wal_segment_bytes must be >= 256 KiB".into(),
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ServerConfig {
    pub grpc_addr: String,
    pub metrics_addr: Option<String>,
    pub allow_clear: bool,
    pub max_long_poll_wait_ms: u64,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            grpc_addr: "127.0.0.1:18765".into(),
            metrics_addr: None,
            allow_clear: false,
            max_long_poll_wait_ms: 30_000,
        }
    }
}
