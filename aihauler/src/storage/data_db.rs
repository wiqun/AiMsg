use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use aidb::{
    BlockCache, BlockCacheConfig, ColumnFamilyDescriptor, ColumnFamilyHandle, ColumnFamilyOptions,
    CompressionType, DB, DBIterator, DBSharedResources, DbOptions, PinnableSlice, ReadOptions,
    Snapshot, StorageMetrics, TableCache, WriteBatch, WriteBufferManager, WriteOptions,
};

use crate::codec::{
    CF_LEASE_IDX, CF_META, CF_PAYLOAD, CF_RAFT_META, CF_READY_IDX, CfId, StorageBatch, StorageOp,
    TimeIdxPrefixExtractor, encode_raft_meta_key,
};
use crate::common::{MetricsRegistry, Result, StorageConfig};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WalMode {
    LocalWal { sync: bool },
    WalFree,
}

/// 5-ColumnFamily `DataDB` wrapper over `wiqun/AiDb` v2.0 with explicit cache injection.
pub struct DataDB {
    db: DB,
    wal_mode: WalMode,
    cf_payload: ColumnFamilyHandle,
    cf_meta: ColumnFamilyHandle,
    cf_ready_idx: ColumnFamilyHandle,
    cf_lease_idx: ColumnFamilyHandle,
    cf_raft_meta: ColumnFamilyHandle,
    metrics: Arc<MetricsRegistry>,
}

impl DataDB {
    pub fn open(
        path: impl AsRef<Path>,
        cfg: &StorageConfig,
        wal_mode: WalMode,
        metrics: Arc<MetricsRegistry>,
    ) -> Result<Self> {
        cfg.validate()?;

        let db_opts = DbOptions {
            create_if_missing: true,
            max_open_files: cfg.max_open_files,
            use_wal: matches!(wal_mode, WalMode::LocalWal { .. }),
            max_wal_size: cfg.max_wal_bytes,
            max_total_wal_size: cfg.max_total_wal_bytes,
            wal_preallocate_size: cfg.wal_preallocate_bytes,
            group_commit_batch_us: cfg.group_commit_batch_us,
            max_background_flushes: cfg.max_background_flushes,
            max_background_compactions: cfg.max_background_compactions,
            ..Default::default()
        };

        let bc_cfg = BlockCacheConfig::with_capacity(cfg.block_cache_bytes);
        let resources = DBSharedResources {
            block_cache: Some(BlockCache::new(bc_cfg, None)?),
            table_cache: Some(Arc::new(TableCache::new(cfg.table_cache_capacity))),
            write_buffer_manager: Some(Arc::new(WriteBufferManager::new(
                cfg.write_buffer_manager_bytes,
                true,
            ))),
        };

        // CF 1: Immutable payload (write-once, delete-once, LZ4 compressed)
        let payload_opts = ColumnFamilyOptions {
            write_buffer_size: 32 * 1024 * 1024,
            compression: CompressionType::Lz4,
            bloom_false_positive_rate: 0.01,
            tombstone_compaction_ratio: 0.25,
            ..Default::default()
        };

        // CF 2: Fixed 15B metadata (O(1) dedup + dc CAS fencing)
        let meta_opts = ColumnFamilyOptions {
            write_buffer_size: 16 * 1024 * 1024,
            compression: CompressionType::None,
            bloom_false_positive_rate: 0.01,
            tombstone_compaction_ratio: 0.15,
            ..Default::default()
        };

        // CF 3: Strictly monotonic ready index (zero L0 overlap with +120s leases!)
        let ready_opts = ColumnFamilyOptions {
            write_buffer_size: 16 * 1024 * 1024,
            compression: CompressionType::None,
            bloom_false_positive_rate: 0.01,
            level0_compaction_trigger: 2,
            target_file_size_base: cfg.idx_target_file_size_bytes,
            max_bytes_for_level_base: cfg.idx_target_file_size_bytes.saturating_mul(4),
            tombstone_compaction_ratio: 0.15,
            periodic_compaction_secs: 300,
            prefix_extractor: Some(Arc::new(TimeIdxPrefixExtractor)),
            ..Default::default()
        };

        // CF 4: Lease / delayed / retry / transaction timeout index
        let lease_opts = ColumnFamilyOptions {
            write_buffer_size: 16 * 1024 * 1024,
            compression: CompressionType::None,
            bloom_false_positive_rate: 0.01,
            level0_compaction_trigger: 2,
            tombstone_compaction_ratio: 0.15,
            periodic_compaction_secs: 300,
            prefix_extractor: Some(Arc::new(TimeIdxPrefixExtractor)),
            ..Default::default()
        };

        // CF 5: Cluster consensus metadata & DurableApplyBarrier watermark
        let raft_meta_opts = ColumnFamilyOptions {
            write_buffer_size: 8 * 1024 * 1024,
            compression: CompressionType::None,
            ..Default::default()
        };

        let descriptors = vec![
            ColumnFamilyDescriptor::new("default", ColumnFamilyOptions::default()),
            ColumnFamilyDescriptor::new(CF_PAYLOAD, payload_opts),
            ColumnFamilyDescriptor::new(CF_META, meta_opts),
            ColumnFamilyDescriptor::new(CF_READY_IDX, ready_opts),
            ColumnFamilyDescriptor::new(CF_LEASE_IDX, lease_opts),
            ColumnFamilyDescriptor::new(CF_RAFT_META, raft_meta_opts),
        ];

        let db = DB::open_cf_with_resources(path, db_opts, descriptors, resources)?;
        let cf_payload = db
            .cf_handle(CF_PAYLOAD)
            .ok_or_else(|| crate::common::Error::Storage("missing cf_payload".into()))?;
        let cf_meta = db
            .cf_handle(CF_META)
            .ok_or_else(|| crate::common::Error::Storage("missing cf_meta".into()))?;
        let cf_ready_idx = db
            .cf_handle(CF_READY_IDX)
            .ok_or_else(|| crate::common::Error::Storage("missing cf_ready_idx".into()))?;
        let cf_lease_idx = db
            .cf_handle(CF_LEASE_IDX)
            .ok_or_else(|| crate::common::Error::Storage("missing cf_lease_idx".into()))?;
        let cf_raft_meta = db
            .cf_handle(CF_RAFT_META)
            .ok_or_else(|| crate::common::Error::Storage("missing cf_raft_meta".into()))?;

        Ok(Self {
            db,
            wal_mode,
            cf_payload,
            cf_meta,
            cf_ready_idx,
            cf_lease_idx,
            cf_raft_meta,
            metrics,
        })
    }

    #[inline]
    pub fn wal_mode(&self) -> WalMode {
        self.wal_mode
    }

    #[inline]
    pub fn cf_handle(&self, cf: CfId) -> &ColumnFamilyHandle {
        match cf {
            CfId::Payload => &self.cf_payload,
            CfId::Meta => &self.cf_meta,
            CfId::ReadyIdx => &self.cf_ready_idx,
            CfId::LeaseIdx => &self.cf_lease_idx,
            CfId::RaftMeta => &self.cf_raft_meta,
        }
    }

    #[inline]
    pub fn default_write_opts(&self) -> WriteOptions {
        match self.wal_mode {
            WalMode::LocalWal { sync } => WriteOptions {
                sync,
                disable_wal: false,
                no_slowdown: false,
            },
            WalMode::WalFree => WriteOptions {
                sync: false,
                disable_wal: true,
                no_slowdown: false,
            },
        }
    }

    pub fn apply_batch(&self, batch: &StorageBatch) -> Result<()> {
        self.apply_batch_with_opts(batch, &self.default_write_opts())
    }

    pub fn apply_batch_with_opts(&self, batch: &StorageBatch, opts: &WriteOptions) -> Result<()> {
        if batch.is_empty() {
            return Ok(());
        }
        let mut wb = WriteBatch::with_capacity(batch.len());
        for op in &batch.ops {
            match op {
                StorageOp::Put { cf, key, value } => wb.put_cf(self.cf_handle(*cf), key, value),
                StorageOp::Delete { cf, key } => wb.delete_cf(self.cf_handle(*cf), key),
                StorageOp::DeleteRange { cf, begin, end } => {
                    wb.delete_range_cf(self.cf_handle(*cf), begin, end)
                }
            }
        }
        let res = self.db.write(opts, wb);
        if res.is_err() && self.db.background_error().is_some() {
            self.metrics.aidb_background_error.store(true, Ordering::Release);
        }
        Ok(res?)
    }

    #[inline]
    pub fn key_exists_cf(&self, cf: CfId, key: &[u8]) -> Result<bool> {
        Ok(self.db.key_exists_cf(&ReadOptions::default(), self.cf_handle(cf), key)?)
    }

    #[inline]
    pub fn get_cf(&self, cf: CfId, key: &[u8]) -> Result<Option<Vec<u8>>> {
        Ok(self.db.get_cf(&ReadOptions::default(), self.cf_handle(cf), key)?)
    }

    #[inline]
    pub fn get_pinned_cf(&self, cf: CfId, key: &[u8]) -> Result<Option<PinnableSlice>> {
        Ok(self.db.get_pinned_cf(&ReadOptions::default(), self.cf_handle(cf), key)?)
    }

    #[inline]
    pub fn multi_get_cf(&self, cf: CfId, keys: &[&[u8]]) -> Result<Vec<Option<Vec<u8>>>> {
        Ok(self.db.multi_get_cf(&ReadOptions::default(), self.cf_handle(cf), keys)?)
    }

    #[inline]
    pub fn iter_cf(&self, cf: CfId, opts: ReadOptions) -> Result<DBIterator> {
        Ok(self.db.iter_cf(self.cf_handle(cf), opts)?)
    }

    #[inline]
    pub fn snapshot(&self) -> Snapshot {
        self.db.snapshot()
    }

    /// Flush all 4 queue business CFs in a single exclusive freeze barrier.
    pub fn flush_data_cfs(&self) -> Result<()> {
        let cfs = [
            &self.cf_payload,
            &self.cf_meta,
            &self.cf_ready_idx,
            &self.cf_lease_idx,
        ];
        Ok(self.db.flush_cfs(&cfs)?)
    }

    pub fn flush_raft_meta_cf(&self) -> Result<()> {
        Ok(self.db.flush_cf(&self.cf_raft_meta)?)
    }

    pub fn flush_all_cfs(&self) -> Result<()> {
        Ok(self.db.flush_all_cfs()?)
    }

    pub fn read_raft_meta(&self, group_id: u32, tag: u8) -> Result<Option<Vec<u8>>> {
        let k = encode_raft_meta_key(group_id, tag);
        self.get_cf(CfId::RaftMeta, &k)
    }

    pub fn write_raft_meta_batch(&self, entries: &[(u32, u8, Vec<u8>)]) -> Result<()> {
        if entries.is_empty() {
            return Ok(());
        }
        let mut wb = WriteBatch::with_capacity(entries.len());
        for (gid, tag, val) in entries {
            let k = encode_raft_meta_key(*gid, *tag);
            wb.put_cf(&self.cf_raft_meta, &k, val);
        }
        Ok(self.db.write(&self.default_write_opts(), wb)?)
    }

    pub fn delete_files_in_range_cf(&self, cf: CfId, begin: &[u8], end: &[u8]) -> Result<usize> {
        Ok(self.db.delete_files_in_range_cf(self.cf_handle(cf), begin, end)?)
    }

    pub fn compact_cf(&self, cf: CfId) -> Result<()> {
        Ok(self.db.compact_range_cf(self.cf_handle(cf), None, None)?)
    }

    pub fn cf_has_sst(&self, cf: CfId) -> bool {
        let target_name = self.cf_handle(cf).name();
        let sm = self.db.storage_metrics();
        sm.column_families
            .iter()
            .find(|c| c.name == target_name)
            .is_some_and(|c| c.total_sst_bytes > 0)
    }

    pub fn storage_metrics(&self) -> StorageMetrics {
        let sm = self.db.storage_metrics();
        self.metrics.aidb_sst_bytes.store(sm.total_sst_bytes, Ordering::Relaxed);
        let mem: u64 = sm
            .column_families
            .iter()
            .map(|c| c.active_memtable_bytes + c.immutable_memtable_bytes)
            .sum();
        self.metrics.aidb_memtable_bytes.store(mem, Ordering::Relaxed);
        if sm.has_background_error {
            self.metrics.aidb_background_error.store(true, Ordering::Release);
        }
        sm
    }

    pub fn background_error(&self) -> Option<String> {
        self.db.background_error().map(|e| e.to_string())
    }
}
