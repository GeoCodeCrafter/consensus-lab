#![forbid(unsafe_code)]

use std::collections::{BTreeMap, BTreeSet};

use consensus_lab_core::{
    AppendEntriesResponse, AppendEntriesRpc, ClientProposal, ClusterEventKind, LogEntry, LogIndex,
    NodeConfig, NodeId, NodeRole, NodeSnapshot, RequestVoteResponse, RequestVoteRpc, RpcPayload,
    Term, TimeoutKind,
};
use serde::{Deserialize, Serialize};
use thiserror::Error;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RaftConfig {
    pub id: NodeId,
    pub peers: Vec<NodeId>,
    pub election_timeout_ticks: u64,
    pub heartbeat_interval_ticks: u64,
}

impl From<&NodeConfig> for RaftConfig {
    fn from(value: &NodeConfig) -> Self {
        let mut peers = value.peers.clone();
        peers.sort();
        Self {
            id: value.id,
            peers,
            election_timeout_ticks: value.election_timeout_ticks,
            heartbeat_interval_ticks: value.heartbeat_interval_ticks,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum NodeEffect {
    Send { target: NodeId, rpc: RpcPayload },
    Broadcast { rpc: RpcPayload },
    Observe(ClusterEventKind),
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
pub struct StepOutcome {
    pub effects: Vec<NodeEffect>,
    pub committed: Vec<LogEntry>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct PersistentState {
    current_term: Term,
    voted_for: Option<NodeId>,
    log: Vec<LogEntry>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct VolatileState {
    role: NodeRole,
    leader_id: Option<NodeId>,
    commit_index: LogIndex,
    last_applied: LogIndex,
    election_elapsed: u64,
    heartbeat_elapsed: u64,
    votes_received: BTreeSet<NodeId>,
    next_index: BTreeMap<NodeId, LogIndex>,
    match_index: BTreeMap<NodeId, LogIndex>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RaftNode {
    config: RaftConfig,
    persistent: PersistentState,
    volatile: VolatileState,
}

#[derive(Debug, Error)]
pub enum RaftError {
    #[error("client proposals require an elected leader")]
    NotLeader,
}

impl RaftNode {
    pub fn new(config: RaftConfig, bootstrap_as_leader: bool) -> Self {
        let role = if bootstrap_as_leader {
            NodeRole::Leader
        } else {
            NodeRole::Follower
        };

        let last_index = LogIndex(0);
        let next_index = config
            .peers
            .iter()
            .copied()
            .map(|peer| (peer, LogIndex(last_index.0 + 1)))
            .collect();
        let match_index = config
            .peers
            .iter()
            .copied()
            .map(|peer| (peer, LogIndex(0)))
            .collect();

        Self {
            volatile: VolatileState {
                role,
                leader_id: bootstrap_as_leader.then_some(config.id),
                commit_index: LogIndex(0),
                last_applied: LogIndex(0),
                election_elapsed: 0,
                heartbeat_elapsed: 0,
                votes_received: BTreeSet::new(),
                next_index,
                match_index,
            },
            config,
            persistent: PersistentState {
                current_term: Term(0),
                voted_for: None,
                log: Vec::new(),
            },
        }
    }

    pub fn node_id(&self) -> NodeId {
        self.config.id
    }

    pub fn peer_ids(&self) -> &[NodeId] {
        &self.config.peers
    }

    pub fn role(&self) -> NodeRole {
        self.volatile.role
    }

    pub fn current_leader(&self) -> Option<NodeId> {
        self.volatile.leader_id
    }

    pub fn current_term(&self) -> Term {
        self.persistent.current_term
    }

    pub fn tick(&mut self) -> StepOutcome {
        let mut outcome = StepOutcome::default();

        match self.volatile.role {
            NodeRole::Follower | NodeRole::Candidate => {
                self.volatile.election_elapsed += 1;
                if self.volatile.election_elapsed >= self.config.election_timeout_ticks {
                    outcome.effects.push(NodeEffect::Observe(ClusterEventKind::TimeoutFired {
                        node: self.config.id,
                        kind: TimeoutKind::Election,
                    }));
                    self.start_election(&mut outcome);
                }
            }
            NodeRole::Leader => {
                self.volatile.heartbeat_elapsed += 1;
                if self.volatile.heartbeat_elapsed >= self.config.heartbeat_interval_ticks {
                    self.volatile.heartbeat_elapsed = 0;
                    outcome.effects.push(NodeEffect::Observe(ClusterEventKind::TimeoutFired {
                        node: self.config.id,
                        kind: TimeoutKind::Heartbeat,
                    }));
                    outcome.effects.push(NodeEffect::Broadcast {
                        rpc: self.build_append_entries(Vec::new()),
                    });
                }
            }
            NodeRole::Crashed => {}
        }

        outcome
    }

    pub fn handle_client_proposal(
        &mut self,
        proposal: ClientProposal,
    ) -> Result<StepOutcome, RaftError> {
        if self.volatile.role != NodeRole::Leader {
            return Err(RaftError::NotLeader);
        }

        let mut outcome = StepOutcome::default();
        outcome.effects.push(NodeEffect::Observe(
            ClusterEventKind::ClientProposalObserved {
                node: self.config.id,
                proposal: proposal.clone(),
            },
        ));

        let index = self.last_log_index().next();
        let entry = LogEntry {
            term: self.persistent.current_term,
            index,
            proposal,
        };
        self.persistent.log.push(entry.clone());
        self.advance_commit(index, &mut outcome);
        outcome.effects.push(NodeEffect::Broadcast {
            rpc: self.build_append_entries(vec![entry]),
        });

        Ok(outcome)
    }

    pub fn handle_rpc(&mut self, from: NodeId, rpc: RpcPayload) -> StepOutcome {
        let mut outcome = StepOutcome::default();

        match rpc {
            RpcPayload::AppendEntries(request) => {
                if request.term < self.persistent.current_term {
                    outcome.effects.push(NodeEffect::Send {
                        target: from,
                        rpc: RpcPayload::AppendEntriesResponse(AppendEntriesResponse {
                            term: self.persistent.current_term,
                            success: false,
                            match_index: Some(self.last_log_index()),
                        }),
                    });
                    return outcome;
                }

                self.become_follower(request.term, Some(request.leader_id), &mut outcome);
                self.volatile.election_elapsed = 0;

                let prev_matches = match (request.prev_log_index, request.prev_log_term) {
                    (Some(index), Some(term)) => self
                        .persistent
                        .log
                        .iter()
                        .find(|entry| entry.index == index)
                        .map(|entry| entry.term == term)
                        .unwrap_or(false),
                    _ => true,
                };

                if prev_matches {
                    for entry in request.entries {
                        if self
                            .persistent
                            .log
                            .iter()
                            .all(|existing| existing.index != entry.index)
                        {
                            self.persistent.log.push(entry);
                        }
                    }

                    if request.leader_commit > self.volatile.commit_index {
                        let commit_index =
                            LogIndex(request.leader_commit.0.min(self.last_log_index().0));
                        self.advance_commit(commit_index, &mut outcome);
                    }
                }

                outcome.effects.push(NodeEffect::Send {
                    target: from,
                    rpc: RpcPayload::AppendEntriesResponse(AppendEntriesResponse {
                        term: self.persistent.current_term,
                        success: prev_matches,
                        match_index: Some(self.last_log_index()),
                    }),
                });
            }
            RpcPayload::AppendEntriesResponse(response) => {
                if response.term > self.persistent.current_term {
                    self.become_follower(response.term, None, &mut outcome);
                    return outcome;
                }

                if self.volatile.role == NodeRole::Leader && response.success {
                    if let Some(match_index) = response.match_index {
                        self.volatile.match_index.insert(from, match_index);
                        self.volatile.next_index.insert(from, match_index.next());
                        if match_index > self.volatile.commit_index {
                            self.advance_commit(match_index, &mut outcome);
                        }
                    }
                }
            }
            RpcPayload::RequestVote(request) => {
                if request.term > self.persistent.current_term {
                    self.become_follower(request.term, None, &mut outcome);
                }

                let mut vote_granted = false;
                let last_term = self.last_log_term();
                let candidate_is_up_to_date =
                    request.last_log_term >= last_term && request.last_log_index >= Some(self.last_log_index());

                if request.term == self.persistent.current_term
                    && candidate_is_up_to_date
                    && self
                        .persistent
                        .voted_for
                        .map(|voted_for| voted_for == request.candidate_id)
                        .unwrap_or(true)
                {
                    self.persistent.voted_for = Some(request.candidate_id);
                    self.volatile.election_elapsed = 0;
                    vote_granted = true;
                }

                outcome.effects.push(NodeEffect::Send {
                    target: from,
                    rpc: RpcPayload::RequestVoteResponse(RequestVoteResponse {
                        term: self.persistent.current_term,
                        vote_granted,
                    }),
                });
            }
            RpcPayload::RequestVoteResponse(response) => {
                if response.term > self.persistent.current_term {
                    self.become_follower(response.term, None, &mut outcome);
                    return outcome;
                }

                if self.volatile.role == NodeRole::Candidate && response.vote_granted {
                    self.volatile.votes_received.insert(from);
                    let quorum = (self.config.peers.len() + 1) / 2 + 1;
                    if self.volatile.votes_received.len() + 1 >= quorum {
                        self.become_leader(&mut outcome);
                    }
                }
            }
        }

        outcome
    }

    pub fn crash(&mut self) {
        self.volatile.role = NodeRole::Crashed;
        self.volatile.leader_id = None;
    }

    pub fn restore(&mut self) {
        if self.volatile.role == NodeRole::Crashed {
            self.volatile.role = NodeRole::Follower;
            self.volatile.election_elapsed = 0;
        }
    }

    pub fn snapshot_state(&self) -> NodeSnapshot {
        let mut snapshot = NodeSnapshot::empty(self.config.id);
        snapshot.role = self.volatile.role;
        snapshot.current_term = self.persistent.current_term;
        snapshot.voted_for = self.persistent.voted_for;
        snapshot.log = self.persistent.log.clone();
        snapshot.commit_index = self.volatile.commit_index;
        snapshot.last_applied = self.volatile.last_applied;
        snapshot.known_leader = self.volatile.leader_id;

        for entry in self
            .persistent
            .log
            .iter()
            .filter(|entry| entry.index <= self.volatile.commit_index)
        {
            match &entry.proposal.command {
                consensus_lab_core::ClientCommand::KvSet { key, value } => {
                    snapshot.kv_state.insert(key.clone(), value.clone());
                }
                consensus_lab_core::ClientCommand::KvGet { .. } => {}
                consensus_lab_core::ClientCommand::CounterInc { key, amount } => {
                    *snapshot.counters.entry(key.clone()).or_default() += amount;
                }
            }
        }

        snapshot
    }

    fn start_election(&mut self, outcome: &mut StepOutcome) {
        self.volatile.role = NodeRole::Candidate;
        self.persistent.current_term = self.persistent.current_term.next();
        self.persistent.voted_for = Some(self.config.id);
        self.volatile.votes_received.clear();
        self.volatile.election_elapsed = 0;
        self.volatile.leader_id = None;
        outcome.effects.push(NodeEffect::Observe(ClusterEventKind::LeaderChanged {
            node: self.config.id,
            leader: None,
            role: self.volatile.role,
            term: self.persistent.current_term,
        }));
        outcome.effects.push(NodeEffect::Broadcast {
            rpc: RpcPayload::RequestVote(RequestVoteRpc {
                term: self.persistent.current_term,
                candidate_id: self.config.id,
                last_log_index: Some(self.last_log_index()),
                last_log_term: self.last_log_term(),
            }),
        });
    }

    fn become_follower(
        &mut self,
        term: Term,
        leader: Option<NodeId>,
        outcome: &mut StepOutcome,
    ) {
        self.volatile.role = NodeRole::Follower;
        self.persistent.current_term = term;
        self.persistent.voted_for = None;
        self.volatile.leader_id = leader;
        self.volatile.votes_received.clear();
        outcome.effects.push(NodeEffect::Observe(ClusterEventKind::LeaderChanged {
            node: self.config.id,
            leader,
            role: self.volatile.role,
            term: self.persistent.current_term,
        }));
    }

    fn become_leader(&mut self, outcome: &mut StepOutcome) {
        self.volatile.role = NodeRole::Leader;
        self.volatile.leader_id = Some(self.config.id);
        self.volatile.heartbeat_elapsed = 0;
        let last_index = self.last_log_index();
        for peer in &self.config.peers {
            self.volatile.next_index.insert(*peer, last_index.next());
            self.volatile.match_index.insert(*peer, LogIndex(0));
        }
        outcome.effects.push(NodeEffect::Observe(ClusterEventKind::LeaderChanged {
            node: self.config.id,
            leader: Some(self.config.id),
            role: self.volatile.role,
            term: self.persistent.current_term,
        }));
        outcome.effects.push(NodeEffect::Broadcast {
            rpc: self.build_append_entries(Vec::new()),
        });
    }

    fn build_append_entries(&self, entries: Vec<LogEntry>) -> RpcPayload {
        let prev_log = self.persistent.log.last();
        RpcPayload::AppendEntries(AppendEntriesRpc {
            term: self.persistent.current_term,
            leader_id: self.config.id,
            prev_log_index: prev_log.map(|entry| entry.index),
            prev_log_term: prev_log.map(|entry| entry.term),
            entries,
            leader_commit: self.volatile.commit_index,
        })
    }

    fn advance_commit(&mut self, commit_index: LogIndex, outcome: &mut StepOutcome) {
        if commit_index <= self.volatile.commit_index {
            return;
        }

        self.volatile.commit_index = commit_index;
        self.volatile.last_applied = commit_index;
        outcome.effects.push(NodeEffect::Observe(ClusterEventKind::CommitAdvanced {
            node: self.config.id,
            commit_index,
        }));

        for entry in self
            .persistent
            .log
            .iter()
            .filter(|entry| entry.index <= commit_index)
        {
            if !outcome.committed.iter().any(|committed| committed.index == entry.index) {
                outcome.committed.push(entry.clone());
            }
        }
    }

    fn last_log_index(&self) -> LogIndex {
        self.persistent
            .log
            .last()
            .map(|entry| entry.index)
            .unwrap_or(LogIndex(0))
    }

    fn last_log_term(&self) -> Option<Term> {
        self.persistent.log.last().map(|entry| entry.term)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use consensus_lab_core::{ClientCommand, NodeId};

    #[test]
    fn leader_appends_client_entries() {
        let config = RaftConfig {
            id: NodeId(1),
            peers: vec![NodeId(2), NodeId(3)],
            election_timeout_ticks: 5,
            heartbeat_interval_ticks: 2,
        };
        let mut node = RaftNode::new(config, true);
        let proposal = ClientProposal {
            client_id: "client-1".into(),
            sequence: 1,
            command: ClientCommand::CounterInc {
                key: "ops".into(),
                amount: 1,
            },
        };

        let outcome = node.handle_client_proposal(proposal).expect("leader accepts");
        assert_eq!(outcome.committed.len(), 1);
        assert!(outcome
            .effects
            .iter()
            .any(|effect| matches!(effect, NodeEffect::Broadcast { .. })));
    }
}
