use std::collections::{BTreeMap, BTreeSet};

use bytes::Bytes;
use serde::{Deserialize, Serialize};

use crate::common::NUM_VSLOTS;

pub type NodeId = u64;
pub type GroupId = u32;

pub const META_GROUP_ID: GroupId = 0;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeEndpoint {
    pub node_id: NodeId,
    pub grpc_addr: String,
    pub raft_addr: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct BarrierLogId {
    pub term: u64,
    pub index: u64,
}

/// Immutable cluster routing snapshot published atomically via `ArcSwap`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RouteSnapshot {
    pub route_epoch: u64,
    pub nodes: BTreeMap<NodeId, NodeEndpoint>,
    pub vslot_groups: Vec<GroupId>,
    pub group_leaders: BTreeMap<GroupId, NodeId>,
    pub group_peers: BTreeMap<GroupId, BTreeSet<NodeId>>,
}

impl RouteSnapshot {
    pub fn bootstrap(nodes: BTreeMap<NodeId, NodeEndpoint>, num_groups: u32) -> Self {
        let peer_ids: BTreeSet<NodeId> = nodes.keys().copied().collect();
        let mut vslot_groups = Vec::with_capacity(NUM_VSLOTS);
        for v in 0..NUM_VSLOTS {
            vslot_groups.push(1 + (v as u32 % num_groups.max(1)));
        }
        let group_leaders = BTreeMap::new();
        let mut group_peers = BTreeMap::new();
        group_peers.insert(META_GROUP_ID, peer_ids.clone());
        for gid in 1..=num_groups {
            group_peers.insert(gid, peer_ids.clone());
        }
        Self {
            route_epoch: 1,
            nodes,
            vslot_groups,
            group_leaders,
            group_peers,
        }
    }

    #[inline]
    pub fn group_for_vslot(&self, vslot: usize) -> GroupId {
        self.vslot_groups.get(vslot).copied().unwrap_or(1)
    }

    #[inline]
    pub fn leader_of(&self, group_id: GroupId) -> Option<NodeId> {
        self.group_leaders.get(&group_id).copied()
    }

    #[inline]
    pub fn grpc_addr_of(&self, node_id: NodeId) -> Option<&str> {
        self.nodes.get(&node_id).map(|n| n.grpc_addr.as_str())
    }

    #[inline]
    pub fn raft_addr_of(&self, node_id: NodeId) -> Option<&str> {
        self.nodes.get(&node_id).map(|n| n.raft_addr.as_str())
    }
}

/// Deterministic payload replicated through Raft logs.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum RaftPayload {
    /// Postcard-encoded `codec::StorageBatch` applied deterministically to `DataDB`.
    DataBatch(Bytes),
    /// Postcard-encoded `RouteSnapshot` update on `META_GROUP_ID`.
    MetaRoute(Bytes),
    /// Replicated queue clear on `META_GROUP_ID` (when `allow_clear` is enabled).
    ClearApp(String),
    /// No-op leader barrier entry.
    Noop,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GroupPersistedMeta {
    pub last_applied_index: u64,
    pub last_applied_term: u64,
    pub voters: BTreeSet<NodeId>,
    pub learners: BTreeSet<NodeId>,
}

pub const RAFT_META_TAG_RUNTIME: u8 = 1;
pub const RAFT_META_TAG_DURABLE: u8 = 2;
pub const RAFT_META_TAG_ROUTE: u8 = 3;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WireEntry {
    pub kind: u8,
    pub index: u64,
    pub term: u64,
    pub leader_node: NodeId,
    pub payload: Bytes,
}

impl From<&crate::cluster::shared_wal::WalEntry> for WireEntry {
    fn from(e: &crate::cluster::shared_wal::WalEntry) -> Self {
        Self {
            kind: e.kind as u8,
            index: e.index,
            term: e.term,
            leader_node: e.leader_node,
            payload: e.payload.clone(),
        }
    }
}

impl WireEntry {
    pub fn to_wal_entry(&self) -> Option<crate::cluster::shared_wal::WalEntry> {
        Some(crate::cluster::shared_wal::WalEntry {
            kind: crate::cluster::shared_wal_io::WalRecordKind::from_u8(self.kind)?,
            index: self.index,
            term: self.term,
            leader_node: self.leader_node,
            payload: self.payload.clone(),
        })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum RaftMsgPayload {
    PreVoteReq {
        last_log_index: u64,
        last_log_term: u64,
    },
    PreVoteResp {
        granted: bool,
    },
    VoteReq {
        last_log_index: u64,
        last_log_term: u64,
    },
    VoteResp {
        granted: bool,
    },
    AppendEntries {
        prev_log_index: u64,
        prev_log_term: u64,
        entries: Vec<WireEntry>,
        leader_commit: u64,
    },
    AppendResp {
        success: bool,
        match_index: u64,
        conflict_index: u64,
        conflict_term: u64,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RaftWireMsg {
    pub group_id: GroupId,
    pub from: NodeId,
    pub to: NodeId,
    pub term: u64,
    pub payload: RaftMsgPayload,
}
