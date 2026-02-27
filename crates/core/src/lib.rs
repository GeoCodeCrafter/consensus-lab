#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::fmt::{Display, Formatter};

use serde::{Deserialize, Serialize};
use thiserror::Error;

pub type SimTime = u64;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct NodeId(pub u16);

impl Display for NodeId {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "n{}", self.0)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Term(pub u64);

impl Term {
    pub fn next(self) -> Self {
        Self(self.0 + 1)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct LogIndex(pub u64);

impl LogIndex {
    pub fn next(self) -> Self {
        Self(self.0 + 1)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum NodeRole {
    Follower,
    Candidate,
    Leader,
    Crashed,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ClientCommand {
    KvSet { key: String, value: String },
    KvGet { key: String },
    CounterInc { key: String, amount: i64 },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClientProposal {
    pub client_id: String,
    pub sequence: u64,
    pub command: ClientCommand,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LogEntry {
    pub term: Term,
    pub index: LogIndex,
    pub proposal: ClientProposal,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AppendEntriesRpc {
    pub term: Term,
    pub leader_id: NodeId,
    pub prev_log_index: Option<LogIndex>,
    pub prev_log_term: Option<Term>,
    pub entries: Vec<LogEntry>,
    pub leader_commit: LogIndex,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AppendEntriesResponse {
    pub term: Term,
    pub success: bool,
    pub match_index: Option<LogIndex>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RequestVoteRpc {
    pub term: Term,
    pub candidate_id: NodeId,
    pub last_log_index: Option<LogIndex>,
    pub last_log_term: Option<Term>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RequestVoteResponse {
    pub term: Term,
    pub vote_granted: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum TimeoutKind {
    Election,
    Heartbeat,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum RpcPayload {
    AppendEntries(AppendEntriesRpc),
    AppendEntriesResponse(AppendEntriesResponse),
    RequestVote(RequestVoteRpc),
    RequestVoteResponse(RequestVoteResponse),
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum JitterModel {
    Fixed,
    LogNormal { sigma: f64 },
    Pareto { shape: f64, scale: f64 },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PartitionRule {
    pub start_at: SimTime,
    pub end_at: Option<SimTime>,
    pub left: Vec<NodeId>,
    pub right: Vec<NodeId>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ByzantineFault {
    pub tamper_payload_pct: f64,
    pub forge_sender_pct: f64,
    pub selective_drop_target: Option<NodeId>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FaultSpec {
    pub seed: u64,
    pub packet_loss_pct: f64,
    pub duplication_pct: f64,
    pub reorder_window: u64,
    pub max_delay_jitter_ms: SimTime,
    pub partitions: Vec<PartitionRule>,
    pub byzantine: Option<ByzantineFault>,
    pub leader_crash_at: Option<SimTime>,
}

impl Default for FaultSpec {
    fn default() -> Self {
        Self {
            seed: 7,
            packet_loss_pct: 0.0,
            duplication_pct: 0.0,
            reorder_window: 0,
            max_delay_jitter_ms: 0,
            partitions: Vec::new(),
            byzantine: None,
            leader_crash_at: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeConfig {
    pub id: NodeId,
    pub peers: Vec<NodeId>,
    pub election_timeout_ticks: u64,
    pub heartbeat_interval_ticks: u64,
    pub clock_skew_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TopologyConfig {
    pub nodes: Vec<NodeConfig>,
    pub initial_leader: Option<NodeId>,
    pub baseline_latency_ms: SimTime,
    pub jitter: JitterModel,
    pub partition_schedule: Vec<PartitionRule>,
}

impl TopologyConfig {
    pub fn demo_three_node() -> Self {
        let nodes = vec![
            NodeConfig {
                id: NodeId(1),
                peers: vec![NodeId(2), NodeId(3)],
                election_timeout_ticks: 5,
                heartbeat_interval_ticks: 2,
                clock_skew_ms: 0,
            },
            NodeConfig {
                id: NodeId(2),
                peers: vec![NodeId(1), NodeId(3)],
                election_timeout_ticks: 6,
                heartbeat_interval_ticks: 2,
                clock_skew_ms: 0,
            },
            NodeConfig {
                id: NodeId(3),
                peers: vec![NodeId(1), NodeId(2)],
                election_timeout_ticks: 7,
                heartbeat_interval_ticks: 2,
                clock_skew_ms: 0,
            },
        ];

        Self {
            nodes,
            initial_leader: Some(NodeId(1)),
            baseline_latency_ms: 10,
            jitter: JitterModel::LogNormal { sigma: 0.35 },
            partition_schedule: Vec::new(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JournalCursor {
    pub sequence: u64,
    pub byte_offset: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeSnapshot {
    pub node_id: NodeId,
    pub role: NodeRole,
    pub current_term: Term,
    pub voted_for: Option<NodeId>,
    pub log: Vec<LogEntry>,
    pub commit_index: LogIndex,
    pub last_applied: LogIndex,
    pub known_leader: Option<NodeId>,
    pub kv_state: BTreeMap<String, String>,
    pub counters: BTreeMap<String, i64>,
    pub cursor: JournalCursor,
}

impl NodeSnapshot {
    pub fn empty(node_id: NodeId) -> Self {
        Self {
            node_id,
            role: NodeRole::Follower,
            current_term: Term(0),
            voted_for: None,
            log: Vec::new(),
            commit_index: LogIndex(0),
            last_applied: LogIndex(0),
            known_leader: None,
            kv_state: BTreeMap::new(),
            counters: BTreeMap::new(),
            cursor: JournalCursor {
                sequence: 0,
                byte_offset: 0,
            },
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum ClusterEventKind {
    TimeoutFired {
        node: NodeId,
        kind: TimeoutKind,
    },
    MessageEnqueued {
        from: NodeId,
        to: NodeId,
        rpc: RpcPayload,
    },
    MessageDelivered {
        from: NodeId,
        to: NodeId,
        rpc: RpcPayload,
    },
    MessageDropped {
        from: NodeId,
        to: NodeId,
        reason: String,
    },
    ClientProposalObserved {
        node: NodeId,
        proposal: ClientProposal,
    },
    CommitAdvanced {
        node: NodeId,
        commit_index: LogIndex,
    },
    LeaderChanged {
        node: NodeId,
        leader: Option<NodeId>,
        role: NodeRole,
        term: Term,
    },
    SnapshotCreated {
        node: NodeId,
        path: String,
        cursor: JournalCursor,
    },
    FaultInjected {
        description: String,
        fault: FaultSpec,
    },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ClusterEvent {
    pub sequence: u64,
    pub at: SimTime,
    pub term: Option<Term>,
    pub node: Option<NodeId>,
    pub kind: ClusterEventKind,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LeaderEpoch {
    pub leader: NodeId,
    pub term: Term,
    pub started_at: SimTime,
    pub ended_at: Option<SimTime>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeterminismProof {
    pub event_log_crc32: u32,
    pub final_state_crc32: u32,
    pub snapshot_crc32: u32,
}

#[derive(Debug, Error)]
pub enum CoreError {
    #[error("invalid topology: {0}")]
    InvalidTopology(String),
}
