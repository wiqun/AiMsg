use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::cluster::types::{GroupId, NodeId};

pub const DEFAULT_SEGMENT_BYTES: u64 = 8 * 1024 * 1024;
const MAGIC: [u8; 4] = *b"AHWL";
pub const FRAME_HDR_BYTES: usize = 33; // 4B magic + 1B kind + 4B group + 8B index + 8B term + 8B leader + 4B len + 4B crc = 41? Wait use explicit const below.
pub const RECORD_HEADER_LEN: usize = 41; // magic(4)+kind(1)+gid(4)+idx(8)+term(8)+leader(8)+len(4)+crc(4)

#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WalRecordKind {
    EntryNormal = 1,
    EntryNoop = 2,
    EntryConfChange = 3,
    HardState = 4,
    TruncateAfter = 5,
    Purge = 6,
}

impl WalRecordKind {
    pub fn from_u8(v: u8) -> Option<Self> {
        match v {
            1 => Some(Self::EntryNormal),
            2 => Some(Self::EntryNoop),
            3 => Some(Self::EntryConfChange),
            4 => Some(Self::HardState),
            5 => Some(Self::TruncateAfter),
            6 => Some(Self::Purge),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct WalHardState {
    pub current_term: u64,
    pub voted_for: Option<NodeId>,
}

pub struct DecodedFrame {
    pub kind: WalRecordKind,
    pub group_id: GroupId,
    pub index: u64,
    pub term: u64,
    pub leader_node: NodeId,
    pub payload_offset: u64,
    pub payload_len: u32,
    pub total_len: u64,
}

pub fn segment_path(dir: &Path, seq: u64) -> PathBuf {
    dir.join(format!("wal_{seq:08}.seg"))
}

pub fn spare_segment_path(dir: &Path) -> PathBuf {
    dir.join("wal_spare.tmp")
}

pub fn list_segments(dir: &Path) -> io::Result<Vec<(u64, PathBuf)>> {
    let mut out = Vec::new();
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let name = entry.file_name();
        let Some(s) = name.to_str() else { continue };
        if let Some(num) = s.strip_prefix("wal_").and_then(|r| r.strip_suffix(".seg"))
            && let Ok(seq) = num.parse::<u64>()
        {
            out.push((seq, entry.path()));
        }
    }
    out.sort_by_key(|(seq, _)| *seq);
    Ok(out)
}

pub fn open_segment_rw(path: &Path) -> io::Result<File> {
    OpenOptions::new().read(true).write(true).create(true).truncate(false).open(path)
}

pub fn create_fast_segment_file(path: &Path, segment_bytes: u64) -> io::Result<File> {
    let file = OpenOptions::new().read(true).write(true).create(true).truncate(true).open(path)?;
    file.set_len(segment_bytes)?;
    file.sync_data()?;
    Ok(file)
}

pub fn sync_dir(dir: &Path) -> io::Result<()> {
    let f = File::open(dir)?;
    let _ = f.sync_all();
    Ok(())
}

/// Encode one framed record into `out`:
/// `[magic:4][kind:1][gid:4][index:8][term:8][leader:8][payload_len:4][crc32c:4][payload]`.
pub fn encode_frame_into(
    out: &mut Vec<u8>,
    kind: WalRecordKind,
    group_id: GroupId,
    index: u64,
    term: u64,
    leader_node: NodeId,
    payload: &[u8],
) -> u32 {
    let start = out.len();
    out.reserve(RECORD_HEADER_LEN + payload.len());
    out.extend_from_slice(&MAGIC);
    out.push(kind as u8);
    out.extend_from_slice(&group_id.to_be_bytes());
    out.extend_from_slice(&index.to_be_bytes());
    out.extend_from_slice(&term.to_be_bytes());
    out.extend_from_slice(&leader_node.to_be_bytes());
    out.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    out.extend_from_slice(&[0u8; 4]); // placeholder crc
    out.extend_from_slice(payload);

    let mut hasher = crc32c::crc32c_append(0, &out[start + 4..start + 37]);
    hasher = crc32c::crc32c_append(hasher, payload);
    out[start + 37..start + 41].copy_from_slice(&hasher.to_be_bytes());
    let total = (RECORD_HEADER_LEN + payload.len()) as u32;
    let _ = FRAME_HDR_BYTES;
    total
}

/// Scan a segment sequentially, validating CRC32C on every frame, returning all valid
/// frames and the first safe append offset (self-healing torn tails).
pub fn scan_segment(file: &mut File) -> io::Result<(Vec<DecodedFrame>, u64)> {
    let file_len = file.metadata()?.len();
    file.seek(SeekFrom::Start(0))?;
    let mut frames = Vec::new();
    let mut offset = 0u64;
    let mut hdr = [0u8; RECORD_HEADER_LEN];

    while offset + (RECORD_HEADER_LEN as u64) <= file_len {
        file.seek(SeekFrom::Start(offset))?;
        if let Err(e) = file.read_exact(&mut hdr) {
            if e.kind() == io::ErrorKind::UnexpectedEof {
                break;
            }
            return Err(e);
        }
        if hdr[0..4] != MAGIC {
            // Reached zero-padded preallocated tail or torn write.
            break;
        }
        let Some(kind) = WalRecordKind::from_u8(hdr[4]) else { break };
        let Ok(gid_b) = hdr[5..9].try_into() else { break };
        let Ok(idx_b) = hdr[9..17].try_into() else { break };
        let Ok(term_b) = hdr[17..25].try_into() else { break };
        let Ok(ldr_b) = hdr[25..33].try_into() else { break };
        let Ok(len_b) = hdr[33..37].try_into() else { break };
        let Ok(crc_b) = hdr[37..41].try_into() else { break };

        let group_id = u32::from_be_bytes(gid_b);
        let index = u64::from_be_bytes(idx_b);
        let term = u64::from_be_bytes(term_b);
        let leader_node = u64::from_be_bytes(ldr_b);
        let payload_len = u32::from_be_bytes(len_b);
        let expected_crc = u32::from_be_bytes(crc_b);

        let total_len = (RECORD_HEADER_LEN as u64).saturating_add(payload_len as u64);
        if offset.saturating_add(total_len) > file_len {
            break;
        }
        let mut payload = vec![0u8; payload_len as usize];
        if payload_len > 0 && file.read_exact(&mut payload).is_err() {
            break;
        }
        let mut actual_crc = crc32c::crc32c_append(0, &hdr[4..37]);
        actual_crc = crc32c::crc32c_append(actual_crc, &payload);
        if actual_crc != expected_crc {
            break;
        }
        frames.push(DecodedFrame {
            kind,
            group_id,
            index,
            term,
            leader_node,
            payload_offset: offset + RECORD_HEADER_LEN as u64,
            payload_len,
            total_len,
        });
        offset += total_len;
    }
    Ok((frames, offset))
}

#[cfg(unix)]
pub fn pread_exact(file: &File, offset: u64, buf: &mut [u8]) -> io::Result<()> {
    use std::os::unix::fs::FileExt;
    file.read_exact_at(buf, offset)
}

#[cfg(not(unix))]
pub fn pread_exact(file: &File, offset: u64, buf: &mut [u8]) -> io::Result<()> {
    let mut cloned = file.try_clone()?;
    cloned.seek(SeekFrom::Start(offset))?;
    cloned.read_exact(buf)
}

/// Zero any bytes past `valid_offset` when tail tearing was detected.
pub fn zero_tail_if_needed(file: &mut File, valid_offset: u64) -> io::Result<()> {
    let file_len = file.metadata()?.len();
    if valid_offset >= file_len {
        return Ok(());
    }
    let mut probe = [0u8; 4];
    file.seek(SeekFrom::Start(valid_offset))?;
    let n = file.read(&mut probe)?;
    if n > 0 && probe[..n].iter().any(|&b| b != 0) {
        let zeros = [0u8; 4096];
        file.seek(SeekFrom::Start(valid_offset))?;
        let mut rem = (file_len - valid_offset) as usize;
        while rem > 0 {
            let chunk = rem.min(zeros.len());
            file.write_all(&zeros[..chunk])?;
            rem -= chunk;
        }
        file.sync_data()?;
    }
    Ok(())
}
