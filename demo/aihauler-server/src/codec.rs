//! Binary key/value encoding & AiDb PrefixBloom SliceTransform for AiHauler.
//!
//! 3-ColumnFamily Layout (Zero 3-tier Lua ZSET/HASH emulation):
//! - `cf_payload`: [app_hash: 8B BE][kind: 1B][msg_key] -> [trace_len: 2B BE][trace][body]
//! - `cf_meta`:    [app_hash: 8B BE][kind: 1B][msg_key] -> [status: 1B][dc: 4B BE][ready_at_ms: 8B BE][part: 1B] (14B fixed!)
//! - `cf_time_idx`:[app_hash: 8B BE][kind: 1B][status: 1B][part: 1B][ready_at_ms: 8B BE][msg_key] -> b""

use aidb::SliceTransform;

pub const CF_PAYLOAD: &str = "cf_payload";
pub const CF_META: &str = "cf_meta";
pub const CF_TIME_IDX: &str = "cf_time_idx";

/// 10-byte prefix for `cf_time_idx`: [app_hash: 8B][kind: 1B][status: 1B][part: 1B] = 11 bytes!
pub const TIME_IDX_PREFIX_LEN: usize = 11;
/// Header length before `msg_key` in `cf_time_idx`: 11B prefix + 8B ready_at_ms BE = 19 bytes.
pub const TIME_IDX_HEADER_LEN: usize = 19;

#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum QueueKind {
    Msg = 1,
    Trans = 2,
}

#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum MsgStatus {
    Normal = 1,
    Dead = 2,
    Trans = 3,
}

impl MsgStatus {
    pub fn from_u8(v: u8) -> Option<Self> {
        match v {
            1 => Some(Self::Normal),
            2 => Some(Self::Dead),
            3 => Some(Self::Trans),
            _ => None,
        }
    }
}

/// Deterministic FNV-1a 64-bit hash (cross-language stable, zero seed randomness).
#[inline]
pub fn fnv1a_64(data: &[u8]) -> u64 {
    let mut hash: u64 = 0xcbf29ce484222325;
    for &b in data {
        hash ^= b as u64;
        hash = hash.wrapping_mul(0x100000001b3);
    }
    hash
}

/// Deterministic partition selection matching TL.Hauler's consistent hash idea,
/// with configurable `part_count` (default 16).
#[inline]
pub fn calc_part(msg_key: &str, part_count: u8) -> u8 {
    (fnv1a_64(msg_key.as_bytes()) % (part_count as u64)) as u8
}

/// Prefix extractor for `cf_time_idx` enabling AiDb's PrefixBloom SST pruning
/// in `DBIterator::single_scan_prefix`.
pub struct TimeIdxPrefixExtractor;

impl SliceTransform for TimeIdxPrefixExtractor {
    fn name(&self) -> &str {
        "aihauler.time_idx_prefix_11b"
    }

    fn transform<'a>(&self, key: &'a [u8]) -> &'a [u8] {
        &key[..TIME_IDX_PREFIX_LEN]
    }

    fn in_domain(&self, key: &[u8]) -> bool {
        key.len() >= TIME_IDX_PREFIX_LEN
    }
}

/// Key for `cf_meta` and `cf_payload`: [app_hash: 8B BE][kind: 1B][msg_key].
#[inline]
pub fn encode_entity_key(app_hash: u64, kind: QueueKind, msg_key: &str) -> Vec<u8> {
    let mut buf = Vec::with_capacity(9 + msg_key.len());
    buf.extend_from_slice(&app_hash.to_be_bytes());
    buf.push(kind as u8);
    buf.extend_from_slice(msg_key.as_bytes());
    buf
}

/// Prefix [app_hash: 8B BE][kind: 1B] for range-clearing `cf_meta` / `cf_payload`.
#[inline]
pub fn encode_entity_app_bounds(app_hash: u64, kind: QueueKind) -> (Vec<u8>, Vec<u8>) {
    let mut lo = Vec::with_capacity(9);
    lo.extend_from_slice(&app_hash.to_be_bytes());
    lo.push(kind as u8);
    let hi = prefix_upper_bound(&lo);
    (lo, hi)
}

/// Fixed 11-byte prefix for `cf_time_idx`: [app_hash: 8B BE][kind: 1B][status: 1B][part: 1B].
#[inline]
pub fn encode_time_prefix(app_hash: u64, kind: QueueKind, status: MsgStatus, part: u8) -> [u8; TIME_IDX_PREFIX_LEN] {
    let mut out = [0u8; TIME_IDX_PREFIX_LEN];
    out[0..8].copy_from_slice(&app_hash.to_be_bytes());
    out[8] = kind as u8;
    out[9] = status as u8;
    out[10] = part;
    out
}

/// Full `cf_time_idx` key: [prefix: 11B][ready_at_ms: 8B BE][msg_key].
#[inline]
pub fn encode_time_key(
    app_hash: u64,
    kind: QueueKind,
    status: MsgStatus,
    part: u8,
    ready_at_ms: i64,
    msg_key: &str,
) -> Vec<u8> {
    let mut buf = Vec::with_capacity(TIME_IDX_HEADER_LEN + msg_key.len());
    buf.extend_from_slice(&encode_time_prefix(app_hash, kind, status, part));
    buf.extend_from_slice(&(ready_at_ms.max(0) as u64).to_be_bytes());
    buf.extend_from_slice(msg_key.as_bytes());
    buf
}

/// Scan lower bound at `[prefix: 11B][ts_ms: 8B BE]`.
#[inline]
pub fn encode_time_bound(
    app_hash: u64,
    kind: QueueKind,
    status: MsgStatus,
    part: u8,
    ts_ms: i64,
) -> Vec<u8> {
    let mut buf = Vec::with_capacity(TIME_IDX_HEADER_LEN);
    buf.extend_from_slice(&encode_time_prefix(app_hash, kind, status, part));
    buf.extend_from_slice(&(ts_ms.max(0) as u64).to_be_bytes());
    buf
}

/// Exclusive scan upper bound for all keys strictly within `(app_hash, kind, status, part)`.
#[inline]
pub fn encode_time_prefix_upper(app_hash: u64, kind: QueueKind, status: MsgStatus, part: u8) -> Vec<u8> {
    let prefix = encode_time_prefix(app_hash, kind, status, part);
    prefix_upper_bound(&prefix)
}

/// Decode `(ready_at_ms, msg_key)` from a `cf_time_idx` key.
#[inline]
pub fn decode_time_key(raw: &[u8]) -> Option<(i64, &str)> {
    if raw.len() < TIME_IDX_HEADER_LEN {
        return None;
    }
    let ts_bytes: [u8; 8] = raw[TIME_IDX_PREFIX_LEN..TIME_IDX_HEADER_LEN].try_into().ok()?;
    let ts = u64::from_be_bytes(ts_bytes) as i64;
    let msg_key = std::str::from_utf8(&raw[TIME_IDX_HEADER_LEN..]).ok()?;
    Some((ts, msg_key))
}

/// Fixed 14-byte metadata record in `cf_meta`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MetaRecord {
    pub status: MsgStatus,
    pub delivery_count: u32,
    pub ready_at_ms: i64,
    pub part: u8,
}

impl MetaRecord {
    pub const SIZE: usize = 14;

    #[inline]
    pub fn encode(&self) -> [u8; Self::SIZE] {
        let mut buf = [0u8; Self::SIZE];
        buf[0] = self.status as u8;
        buf[1..5].copy_from_slice(&self.delivery_count.to_be_bytes());
        buf[5..13].copy_from_slice(&(self.ready_at_ms.max(0) as u64).to_be_bytes());
        buf[13] = self.part;
        buf
    }

    #[inline]
    pub fn decode(raw: &[u8]) -> Option<Self> {
        if raw.len() != Self::SIZE {
            return None;
        }
        let status = MsgStatus::from_u8(raw[0])?;
        let delivery_count = u32::from_be_bytes(raw[1..5].try_into().ok()?);
        let ready_at_ms = u64::from_be_bytes(raw[5..13].try_into().ok()?) as i64;
        let part = raw[13];
        Some(Self {
            status,
            delivery_count,
            ready_at_ms,
            part,
        })
    }
}

/// Immutable payload envelope in `cf_payload`: [trace_len: 2B BE][trace][body].
#[inline]
pub fn encode_payload(trace: &[u8], body: &[u8]) -> Vec<u8> {
    let trace_len = trace.len().min(u16::MAX as usize) as u16;
    let mut buf = Vec::with_capacity(2 + trace_len as usize + body.len());
    buf.extend_from_slice(&trace_len.to_be_bytes());
    buf.extend_from_slice(&trace[..trace_len as usize]);
    buf.extend_from_slice(body);
    buf
}

#[inline]
pub fn decode_payload(raw: &[u8]) -> Option<(&[u8], &[u8])> {
    if raw.len() < 2 {
        return None;
    }
    let trace_len = u16::from_be_bytes([raw[0], raw[1]]) as usize;
    if raw.len() < 2 + trace_len {
        return None;
    }
    let trace = &raw[2..2 + trace_len];
    let body = &raw[2 + trace_len..];
    Some((trace, body))
}

/// Compute smallest byte slice strictly greater than all slices with `prefix`.
#[inline]
pub fn prefix_upper_bound(prefix: &[u8]) -> Vec<u8> {
    let mut out = prefix.to_vec();
    for i in (0..out.len()).rev() {
        if out[i] < 0xff {
            out[i] += 1;
            out.truncate(i + 1);
            return out;
        }
    }
    out.push(0xff);
    out
}
