use aidb::SliceTransform;
use serde::{Deserialize, Serialize};

pub const CF_PAYLOAD: &str = "cf_payload";
pub const CF_META: &str = "cf_meta";
pub const CF_READY_IDX: &str = "cf_ready_idx";
pub const CF_LEASE_IDX: &str = "cf_lease_idx";
pub const CF_RAFT_META: &str = "cf_raft_meta";

/// Fixed 11-byte prefix `[app_hash:8B BE][kind:1B][status:1B][part:1B]`.
pub const TIME_IDX_PREFIX_LEN: usize = 11;
/// Header before `msg_key` in index CFs: 11B prefix + 8B `ready_at_ms` BE.
pub const TIME_IDX_HEADER_LEN: usize = 19;

#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum QueueKind {
    Msg = 1,
    Trans = 2,
}

impl QueueKind {
    pub fn from_u8(v: u8) -> Option<Self> {
        match v {
            1 => Some(Self::Msg),
            2 => Some(Self::Trans),
            _ => None,
        }
    }
}

#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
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

/// Physical time-index plane separating monotonic ready entries from +120s leases.
#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum IdxPlane {
    Ready = 1,
    Lease = 2,
}

impl IdxPlane {
    pub fn from_u8(v: u8) -> Option<Self> {
        match v {
            1 => Some(Self::Ready),
            2 => Some(Self::Lease),
            _ => None,
        }
    }
}

/// 11-byte prefix extractor activating `AiDb` `PrefixBloom` SST pruning.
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

#[inline]
pub fn encode_entity_key(app_hash: u64, kind: QueueKind, msg_key: &str) -> Vec<u8> {
    let mut buf = Vec::with_capacity(9 + msg_key.len());
    buf.extend_from_slice(&app_hash.to_be_bytes());
    buf.push(kind as u8);
    buf.extend_from_slice(msg_key.as_bytes());
    buf
}

#[inline]
pub fn encode_entity_app_bounds(app_hash: u64, kind: QueueKind) -> (Vec<u8>, Vec<u8>) {
    let mut lo = Vec::with_capacity(9);
    lo.extend_from_slice(&app_hash.to_be_bytes());
    lo.push(kind as u8);
    let hi = prefix_upper_bound(&lo);
    (lo, hi)
}

#[inline]
pub fn encode_time_prefix(
    app_hash: u64,
    kind: QueueKind,
    status: MsgStatus,
    part: u8,
) -> [u8; TIME_IDX_PREFIX_LEN] {
    let mut out = [0u8; TIME_IDX_PREFIX_LEN];
    out[0..8].copy_from_slice(&app_hash.to_be_bytes());
    out[8] = kind as u8;
    out[9] = status as u8;
    out[10] = part;
    out
}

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

#[inline]
pub fn encode_time_prefix_upper(
    app_hash: u64,
    kind: QueueKind,
    status: MsgStatus,
    part: u8,
) -> Vec<u8> {
    let prefix = encode_time_prefix(app_hash, kind, status, part);
    prefix_upper_bound(&prefix)
}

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

#[inline]
pub fn encode_raft_meta_key(group_id: u32, tag: u8) -> [u8; 5] {
    let mut out = [0u8; 5];
    out[0..4].copy_from_slice(&group_id.to_be_bytes());
    out[4] = tag;
    out
}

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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn time_keys_preserve_big_endian_order_and_bounds() {
        let k1 = encode_time_key(42, QueueKind::Msg, MsgStatus::Normal, 3, 100, "a");
        let k2 = encode_time_key(42, QueueKind::Msg, MsgStatus::Normal, 3, 200, "a");
        let k3 = encode_time_key(42, QueueKind::Msg, MsgStatus::Normal, 3, 200, "b");
        assert!(k1 < k2 && k2 < k3);
        let upper = encode_time_prefix_upper(42, QueueKind::Msg, MsgStatus::Normal, 3);
        assert!(k3 < upper);
        assert_eq!(decode_time_key(&k2), Some((200, "a")));
        assert_eq!(encode_time_prefix_upper(0, QueueKind::Msg, MsgStatus::Normal, 255).len(), 10);
    }
}
