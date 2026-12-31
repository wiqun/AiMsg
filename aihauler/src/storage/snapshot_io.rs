use std::io::Read;

use serde::{Deserialize, Serialize};

use crate::codec::{CfId, StorageBatch};
use crate::common::{Error, Result};
use crate::storage::data_db::DataDB;

pub const SNAPSHOT_CHUNK_BYTES: usize = 4 * 1024 * 1024;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SnapshotEntry {
    pub cf: CfId,
    pub key: Vec<u8>,
    pub value: Vec<u8>,
}

/// Verify CRC32C and decode a snapshot chunk.
pub fn decode_snapshot_chunk(frame: &[u8]) -> Result<Vec<SnapshotEntry>> {
    if frame.len() < 4 {
        return Err(Error::Protocol("snapshot chunk too short".into()));
    }
    let body = &frame[..frame.len() - 4];
    let expected = u32::from_be_bytes(
        frame[frame.len() - 4..]
            .try_into()
            .map_err(|_| Error::Protocol("invalid snapshot crc slice".into()))?,
    );
    let actual = crc32c::crc32c(body);
    if actual != expected {
        return Err(Error::Protocol(format!(
            "snapshot chunk crc mismatch: expected={expected:#x} actual={actual:#x}"
        )));
    }
    postcard::from_bytes(body).map_err(|e| Error::Protocol(format!("snapshot decode error: {e}")))
}

/// Export a shard-exact consistent snapshot by scanning `cf_ready_idx` and `cf_lease_idx`,
/// then fetching matching `cf_meta` and `cf_payload` records from the same `AiDb::Snapshot`.
pub fn export_group_snapshot_by_index<F>(db: &DataDB, belongs: F) -> Result<Vec<Vec<u8>>>
where
    F: Fn(u64, u8, u8) -> bool,
{
    let snap = db.snapshot();
    let mut chunks: Vec<Vec<u8>> = Vec::new();
    let mut current: Vec<SnapshotEntry> = Vec::new();
    let mut current_bytes = 0usize;
    let mut seen_entities: rustc_hash::FxHashSet<Vec<u8>> = rustc_hash::FxHashSet::default();

    let push_entry = |cf: CfId,
                      k: Vec<u8>,
                      v: Vec<u8>,
                      cur: &mut Vec<SnapshotEntry>,
                      cur_bytes: &mut usize,
                      out: &mut Vec<Vec<u8>>|
     -> Result<()> {
        let entry_size = k.len() + v.len() + 16;
        if *cur_bytes > 0 && *cur_bytes + entry_size > SNAPSHOT_CHUNK_BYTES {
            out.push(encode_crc_chunk(cur)?);
            cur.clear();
            *cur_bytes = 0;
        }
        cur.push(SnapshotEntry { cf, key: k, value: v });
        *cur_bytes += entry_size;
        Ok(())
    };

    for idx_cf in [CfId::ReadyIdx, CfId::LeaseIdx] {
        let mut iter = snap.iter_cf(db.cf_handle(idx_cf), aidb::ReadOptions::default())?;
        iter.seek_to_first();
        while iter.valid() {
            let k = iter.key();
            if k.len() >= crate::codec::TIME_IDX_HEADER_LEN {
                let Ok(h_b) = k[0..8].try_into() else {
                    iter.next();
                    continue;
                };
                let app_hash = u64::from_be_bytes(h_b);
                let kind = k[8];
                let part = k[10];
                if belongs(app_hash, kind, part) {
                    push_entry(idx_cf, k.to_vec(), Vec::new(), &mut current, &mut current_bytes, &mut chunks)?;
                    let mut ek = Vec::with_capacity(9 + (k.len() - crate::codec::TIME_IDX_HEADER_LEN));
                    ek.extend_from_slice(&k[0..9]);
                    ek.extend_from_slice(&k[crate::codec::TIME_IDX_HEADER_LEN..]);
                    if seen_entities.insert(ek.clone()) {
                        if let Some(m) = snap.get_cf(db.cf_handle(CfId::Meta), &aidb::ReadOptions::default(), &ek)? {
                            push_entry(CfId::Meta, ek.clone(), m, &mut current, &mut current_bytes, &mut chunks)?;
                        }
                        if let Some(p) = snap.get_cf(db.cf_handle(CfId::Payload), &aidb::ReadOptions::default(), &ek)? {
                            push_entry(CfId::Payload, ek, p, &mut current, &mut current_bytes, &mut chunks)?;
                        }
                    }
                }
            }
            iter.next();
        }
        iter.status()?;
    }

    if !current.is_empty() || chunks.is_empty() {
        chunks.push(encode_crc_chunk(&current)?);
    }
    Ok(chunks)
}

/// Install a shard-exact snapshot after deleting any existing keys owned by `belongs`.
pub fn install_group_snapshot_by_index<F>(
    db: &DataDB,
    chunks: &[Vec<u8>],
    belongs: F,
) -> Result<u64>
where
    F: Fn(u64, u8, u8) -> bool,
{
    let mut del_batch = StorageBatch::with_capacity(64);
    let mut seen: rustc_hash::FxHashSet<Vec<u8>> = rustc_hash::FxHashSet::default();
    for idx_cf in [CfId::ReadyIdx, CfId::LeaseIdx] {
        let mut iter = db.iter_cf(idx_cf, aidb::ReadOptions::default())?;
        iter.seek_to_first();
        while iter.valid() {
            let k = iter.key();
            if k.len() >= crate::codec::TIME_IDX_HEADER_LEN {
                let Ok(h_b) = k[0..8].try_into() else {
                    iter.next();
                    continue;
                };
                let app_hash = u64::from_be_bytes(h_b);
                let kind = k[8];
                let part = k[10];
                if belongs(app_hash, kind, part) {
                    del_batch.delete(idx_cf, k.to_vec());
                    let mut ek = Vec::with_capacity(9 + (k.len() - crate::codec::TIME_IDX_HEADER_LEN));
                    ek.extend_from_slice(&k[0..9]);
                    ek.extend_from_slice(&k[crate::codec::TIME_IDX_HEADER_LEN..]);
                    if seen.insert(ek.clone()) {
                        del_batch.delete(CfId::Meta, ek.clone());
                        del_batch.delete(CfId::Payload, ek);
                    }
                }
            }
            iter.next();
        }
        iter.status()?;
    }
    if !del_batch.is_empty() {
        db.apply_batch(&del_batch)?;
    }

    let mut installed = 0u64;
    for frame in chunks {
        let entries = decode_snapshot_chunk(frame)?;
        if entries.is_empty() {
            continue;
        }
        let mut wb = StorageBatch::with_capacity(entries.len());
        for e in entries {
            wb.put(e.cf, e.key, e.value);
            installed += 1;
        }
        db.apply_batch(&wb)?;
    }
    Ok(installed)
}

fn encode_crc_chunk(entries: &[SnapshotEntry]) -> Result<Vec<u8>> {
    let mut body = postcard::to_stdvec(entries)
        .map_err(|e| Error::Protocol(format!("snapshot encode error: {e}")))?;
    let crc = crc32c::crc32c(&body);
    body.extend_from_slice(&crc.to_be_bytes());
    Ok(body)
}

#[allow(dead_code)]
pub fn read_exact_or_eof<R: Read>(r: &mut R, buf: &mut [u8]) -> std::io::Result<usize> {
    let mut total = 0;
    while total < buf.len() {
        match r.read(&mut buf[total..])? {
            0 => return Ok(total),
            n => total += n,
        }
    }
    Ok(total)
}
