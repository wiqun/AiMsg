use serde::{Deserialize, Serialize};

use crate::codec::keys::{IdxPlane, MsgStatus};

/// Fixed 15-byte metadata record stored in `cf_meta`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MetaRecord {
    pub status: MsgStatus,
    pub delivery_count: u32,
    pub ready_at_ms: i64,
    pub part: u8,
    pub idx_plane: IdxPlane,
}

impl MetaRecord {
    pub const SIZE: usize = 15;

    #[inline]
    pub fn encode(&self) -> [u8; Self::SIZE] {
        let mut buf = [0u8; Self::SIZE];
        buf[0] = self.status as u8;
        buf[1..5].copy_from_slice(&self.delivery_count.to_be_bytes());
        buf[5..13].copy_from_slice(&(self.ready_at_ms.max(0) as u64).to_be_bytes());
        buf[13] = self.part;
        buf[14] = self.idx_plane as u8;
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
        let idx_plane = IdxPlane::from_u8(raw[14])?;
        Some(Self {
            status,
            delivery_count,
            ready_at_ms,
            part,
            idx_plane,
        })
    }
}

/// Immutable payload envelope in `cf_payload`: `[trace_len:2B BE][trace][body]`.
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
    Some((&raw[2..2 + trace_len], &raw[2 + trace_len..]))
}

#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum CfId {
    Payload = 1,
    Meta = 2,
    ReadyIdx = 3,
    LeaseIdx = 4,
    RaftMeta = 5,
}

impl CfId {
    #[inline]
    pub fn from_plane(plane: IdxPlane) -> Self {
        match plane {
            IdxPlane::Ready => Self::ReadyIdx,
            IdxPlane::Lease => Self::LeaseIdx,
        }
    }
}

/// Deterministic atomic operation replicated via Raft log and applied identically on all replicas.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum StorageOp {
    Put { cf: CfId, key: Vec<u8>, value: Vec<u8> },
    Delete { cf: CfId, key: Vec<u8> },
    DeleteRange { cf: CfId, begin: Vec<u8>, end: Vec<u8> },
}

/// Deterministic batch of mutations committed atomically via `AiDb::WriteBatch`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct StorageBatch {
    pub ops: Vec<StorageOp>,
}

impl StorageBatch {
    pub fn with_capacity(cap: usize) -> Self {
        Self { ops: Vec::with_capacity(cap) }
    }

    pub fn is_empty(&self) -> bool {
        self.ops.is_empty()
    }

    pub fn len(&self) -> usize {
        self.ops.len()
    }

    #[inline]
    pub fn put(&mut self, cf: CfId, key: Vec<u8>, value: Vec<u8>) {
        self.ops.push(StorageOp::Put { cf, key, value });
    }

    #[inline]
    pub fn delete(&mut self, cf: CfId, key: Vec<u8>) {
        self.ops.push(StorageOp::Delete { cf, key });
    }

    #[inline]
    pub fn delete_range(&mut self, cf: CfId, begin: Vec<u8>, end: Vec<u8>) {
        self.ops.push(StorageOp::DeleteRange { cf, begin, end });
    }

    pub fn encode(&self) -> Result<Vec<u8>, postcard::Error> {
        postcard::to_stdvec(self)
    }

    pub fn decode(raw: &[u8]) -> Result<Self, postcard::Error> {
        postcard::from_bytes(raw)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn meta_record_and_batch_roundtrip() {
        let rec = MetaRecord {
            status: MsgStatus::Dead,
            delivery_count: 7,
            ready_at_ms: 1_735_600_000_123,
            part: 11,
            idx_plane: IdxPlane::Lease,
        };
        assert_eq!(MetaRecord::decode(&rec.encode()), Some(rec));

        let payload = encode_payload(b"trace-1", b"hello");
        assert_eq!(decode_payload(&payload), Some((b"trace-1".as_slice(), b"hello".as_slice())));

        let mut batch = StorageBatch::with_capacity(3);
        batch.put(CfId::Payload, b"k".to_vec(), payload);
        batch.delete(CfId::ReadyIdx, b"rk".to_vec());
        batch.delete_range(CfId::LeaseIdx, b"a".to_vec(), b"z".to_vec());
        let bytes = batch.encode().ok();
        let decoded = bytes.as_deref().and_then(|b| StorageBatch::decode(b).ok());
        assert_eq!(decoded, Some(batch));
    }
}
