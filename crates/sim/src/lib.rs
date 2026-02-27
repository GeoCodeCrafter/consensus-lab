#![forbid(unsafe_code)]

use std::cmp::Ordering;
use std::collections::{BTreeMap, BinaryHeap};
use std::f64::consts::TAU;

use anyhow::{anyhow, Result};
use consensus_lab_core::{
    ClientProposal, ClusterEvent, ClusterEventKind, FaultSpec, JitterModel, LeaderEpoch, NodeId,
    NodeSnapshot, PartitionRule, RpcPayload, SimTime, TopologyConfig,
};
use consensus_lab_raft::{NodeEffect, RaftConfig, RaftError, RaftNode, StepOutcome};
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use serde::{Deserialize, Serialize};
use thiserror::Error;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum SimEvent {
    TickNode { node: NodeId },
    DeliverRpc { from: NodeId, to: NodeId, rpc: RpcPayload },
    ClientProposal { target: NodeId, proposal: ClientProposal },
    InjectFault(FaultSpec),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ScheduledEvent {
    pub at: SimTime,
    pub sequence: u64,
    pub event: SimEvent,
}

impl Ord for ScheduledEvent {
    fn cmp(&self, other: &Self) -> Ordering {
        other
            .at
            .cmp(&self.at)
            .then_with(|| other.sequence.cmp(&self.sequence))
    }
}

impl PartialEq for ScheduledEvent {
    fn eq(&self, other: &Self) -> bool {
        self.at == other.at && self.sequence == other.sequence
    }
}

impl Eq for ScheduledEvent {}

impl PartialOrd for ScheduledEvent {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

pub type EventQueue = BinaryHeap<ScheduledEvent>;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct NetworkModel {
    pub baseline_latency_ms: SimTime,
    pub jitter: JitterModel,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SimulationConfig {
    pub topology: TopologyConfig,
    pub seed: u64,
    pub fault_spec: FaultSpec,
}

impl SimulationConfig {
    pub fn demo(seed: u64) -> Self {
        Self {
            topology: TopologyConfig::demo_three_node(),
            seed,
            fault_spec: FaultSpec {
                seed,
                ..FaultSpec::default()
            },
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FaultDisposition {
    pub deliveries: Vec<(SimTime, NodeId, NodeId, RpcPayload)>,
    pub dropped_reason: Option<String>,
}

pub trait FaultInjector {
    fn on_send(
        &mut self,
        now: SimTime,
        from: NodeId,
        to: NodeId,
        rpc: &RpcPayload,
        network: &NetworkModel,
        rng: &mut StdRng,
    ) -> FaultDisposition;
}

#[derive(Debug, Clone)]
pub struct DefaultFaultInjector {
    spec: FaultSpec,
}

impl DefaultFaultInjector {
    pub fn new(spec: FaultSpec) -> Self {
        Self { spec }
    }

    pub fn update(&mut self, spec: FaultSpec) {
        self.spec = spec;
    }

    fn partition_blocks(&self, now: SimTime, from: NodeId, to: NodeId) -> bool {
        self.spec
            .partitions
            .iter()
            .any(|rule| rule_active(rule, now) && split_partition(rule, from, to))
    }

    fn tamper(&self, rpc: &RpcPayload) -> RpcPayload {
        match rpc {
            RpcPayload::AppendEntries(request) => {
                let mut tampered = request.clone();
                tampered.leader_commit = consensus_lab_core::LogIndex(request.leader_commit.0 + 1);
                RpcPayload::AppendEntries(tampered)
            }
            _ => rpc.clone(),
        }
    }
}

impl FaultInjector for DefaultFaultInjector {
    fn on_send(
        &mut self,
        now: SimTime,
        from: NodeId,
        to: NodeId,
        rpc: &RpcPayload,
        network: &NetworkModel,
        rng: &mut StdRng,
    ) -> FaultDisposition {
        if self.partition_blocks(now, from, to) {
            return FaultDisposition {
                deliveries: Vec::new(),
                dropped_reason: Some("partition".into()),
            };
        }

        if self
            .spec
            .byzantine
            .as_ref()
            .and_then(|byzantine| byzantine.selective_drop_target)
            .is_some_and(|target| target == to)
        {
            return FaultDisposition {
                deliveries: Vec::new(),
                dropped_reason: Some("byzantine selective drop".into()),
            };
        }

        let loss_roll = rng.gen::<f64>() * 100.0;
        if loss_roll < self.spec.packet_loss_pct {
            return FaultDisposition {
                deliveries: Vec::new(),
                dropped_reason: Some(format!("packet loss {:.2}%", self.spec.packet_loss_pct)),
            };
        }

        let mut payload = rpc.clone();
        if let Some(byzantine) = &self.spec.byzantine {
            let tamper_roll = rng.gen::<f64>() * 100.0;
            if tamper_roll < byzantine.tamper_payload_pct {
                payload = self.tamper(&payload);
            }
        }

        let latency = network.baseline_latency_ms
            + sample_jitter(&network.jitter, rng)
            + rng.gen_range(0..=self.spec.max_delay_jitter_ms);
        let first_delivery = (now + latency, from, to, payload.clone());
        let mut deliveries = vec![first_delivery];

        let duplicate_roll = rng.gen::<f64>() * 100.0;
        if duplicate_roll < self.spec.duplication_pct {
            deliveries.push((now + latency + 1, from, to, payload));
        }

        if self.spec.reorder_window > 0 {
            for delivery in &mut deliveries {
                delivery.0 += rng.gen_range(0..=self.spec.reorder_window);
            }
        }

        FaultDisposition {
            deliveries,
            dropped_reason: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SimulationSummary {
    pub now: SimTime,
    pub processed_events: u64,
    pub cluster_events: usize,
    pub leader_history: Vec<LeaderEpoch>,
    pub final_snapshots: BTreeMap<NodeId, NodeSnapshot>,
}

#[derive(Debug, Error)]
pub enum SimulationError {
    #[error("unknown node {0}")]
    UnknownNode(NodeId),
    #[error("raft rejected proposal: {0}")]
    Raft(#[from] RaftError),
}

pub struct Simulator {
    nodes: BTreeMap<NodeId, RaftNode>,
    queue: EventQueue,
    network: NetworkModel,
    fault_injector: DefaultFaultInjector,
    active_fault_spec: FaultSpec,
    rng: StdRng,
    now: SimTime,
    next_sequence: u64,
    max_tick_time: SimTime,
    leader_crash_triggered: bool,
    cluster_log: Vec<ClusterEvent>,
    leader_history: Vec<LeaderEpoch>,
}

impl Simulator {
    pub fn new(config: SimulationConfig) -> Result<Self> {
        let mut nodes = BTreeMap::new();
        let initial_fault_spec = config.fault_spec.clone();
        let max_tick_time = (config.topology.nodes.len() as u64).max(1) * 256;

        for node in &config.topology.nodes {
            let raft = RaftNode::new(
                RaftConfig::from(node),
                config.topology.initial_leader == Some(node.id),
            );
            nodes.insert(node.id, raft);
        }

        let mut simulator = Self {
            nodes,
            queue: BinaryHeap::new(),
            network: NetworkModel {
                baseline_latency_ms: config.topology.baseline_latency_ms,
                jitter: config.topology.jitter.clone(),
            },
            fault_injector: DefaultFaultInjector::new(initial_fault_spec.clone()),
            active_fault_spec: initial_fault_spec.clone(),
            rng: StdRng::seed_from_u64(config.seed),
            now: 0,
            next_sequence: 0,
            max_tick_time,
            leader_crash_triggered: false,
            cluster_log: Vec::new(),
            leader_history: Vec::new(),
        };

        for node in config.topology.nodes {
            simulator.schedule(0, SimEvent::TickNode { node: node.id });
        }
        simulator.record(None, None, ClusterEventKind::FaultInjected {
            description: "initial fault model".into(),
            fault: initial_fault_spec,
        });

        Ok(simulator)
    }

    pub fn submit_proposal(
        &mut self,
        proposal: ClientProposal,
        preferred_target: Option<NodeId>,
    ) -> Result<()> {
        let target = preferred_target
            .or_else(|| {
                self.nodes
                    .values()
                    .find(|node| node.role() == consensus_lab_core::NodeRole::Leader)
                    .map(RaftNode::node_id)
            })
            .ok_or_else(|| anyhow!("no target leader available"))?;
        self.schedule(self.now, SimEvent::ClientProposal { target, proposal });
        Ok(())
    }

    pub fn run_until_idle(&mut self) -> Result<SimulationSummary> {
        while self.step()?.is_some() {}
        Ok(self.summary())
    }

    pub fn run_for_steps(&mut self, steps: usize) -> Result<SimulationSummary> {
        for _ in 0..steps {
            if self.step()?.is_none() {
                break;
            }
        }
        Ok(self.summary())
    }

    pub fn step(&mut self) -> Result<Option<ClusterEvent>> {
        let next = match self.queue.pop() {
            Some(event) => event,
            None => return Ok(None),
        };
        self.now = next.at;
        self.next_sequence = self.next_sequence.max(next.sequence + 1);
        self.maybe_trigger_leader_crash();

        match next.event {
            SimEvent::TickNode { node } => {
                let outcome = self
                    .nodes
                    .get_mut(&node)
                    .ok_or(SimulationError::UnknownNode(node))?
                    .tick();
                self.apply_outcome(node, outcome)?;
                if self.now + 1 <= self.max_tick_time {
                    self.schedule(self.now + 1, SimEvent::TickNode { node });
                }
            }
            SimEvent::DeliverRpc { from, to, rpc } => {
                self.record(
                    Some(to),
                    term_from_rpc(&rpc),
                    ClusterEventKind::MessageDelivered {
                        from,
                        to,
                        rpc: rpc.clone(),
                    },
                );
                let outcome = self
                    .nodes
                    .get_mut(&to)
                    .ok_or(SimulationError::UnknownNode(to))?
                    .handle_rpc(from, rpc);
                self.apply_outcome(to, outcome)?;
            }
            SimEvent::ClientProposal { target, proposal } => {
                let outcome = self
                    .nodes
                    .get_mut(&target)
                    .ok_or(SimulationError::UnknownNode(target))?
                    .handle_client_proposal(proposal)?;
                self.apply_outcome(target, outcome)?;
            }
            SimEvent::InjectFault(spec) => {
                self.active_fault_spec = spec.clone();
                self.fault_injector.update(spec.clone());
                self.record(None, None, ClusterEventKind::FaultInjected {
                    description: "runtime fault update".into(),
                    fault: spec,
                });
            }
        }

        Ok(self.cluster_log.last().cloned())
    }

    pub fn cluster_log(&self) -> &[ClusterEvent] {
        &self.cluster_log
    }

    pub fn snapshots(&self) -> BTreeMap<NodeId, NodeSnapshot> {
        self.nodes
            .iter()
            .map(|(node_id, node)| (*node_id, node.snapshot_state()))
            .collect()
    }

    pub fn inject_fault(&mut self, spec: FaultSpec) {
        self.schedule(self.now, SimEvent::InjectFault(spec));
    }

    pub fn summary(&self) -> SimulationSummary {
        SimulationSummary {
            now: self.now,
            processed_events: self.next_sequence,
            cluster_events: self.cluster_log.len(),
            leader_history: self.leader_history.clone(),
            final_snapshots: self.snapshots(),
        }
    }

    fn apply_outcome(&mut self, source: NodeId, outcome: StepOutcome) -> Result<()> {
        for effect in outcome.effects {
            match effect {
                NodeEffect::Send { target, rpc } => {
                    self.dispatch_rpc(source, target, rpc);
                }
                NodeEffect::Broadcast { rpc } => {
                    let peers = self
                        .nodes
                        .get(&source)
                        .ok_or(SimulationError::UnknownNode(source))?
                        .peer_ids()
                        .to_vec();
                    for peer in peers {
                        self.dispatch_rpc(source, peer, rpc.clone());
                    }
                }
                NodeEffect::Observe(kind) => {
                    if let ClusterEventKind::LeaderChanged {
                        leader: Some(leader),
                        term,
                        ..
                    } = &kind
                    {
                        if let Some(last) = self.leader_history.last_mut() {
                            if last.ended_at.is_none() {
                                last.ended_at = Some(self.now);
                            }
                        }
                        self.leader_history.push(LeaderEpoch {
                            leader: *leader,
                            term: *term,
                            started_at: self.now,
                            ended_at: None,
                        });
                    }
                    self.record(Some(source), None, kind);
                }
            }
        }

        Ok(())
    }

    fn dispatch_rpc(&mut self, from: NodeId, to: NodeId, rpc: RpcPayload) {
        self.record(
            Some(from),
            term_from_rpc(&rpc),
            ClusterEventKind::MessageEnqueued {
                from,
                to,
                rpc: rpc.clone(),
            },
        );

        let disposition = self
            .fault_injector
            .on_send(self.now, from, to, &rpc, &self.network, &mut self.rng);
        if let Some(reason) = disposition.dropped_reason {
            self.record(Some(from), term_from_rpc(&rpc), ClusterEventKind::MessageDropped {
                from,
                to,
                reason,
            });
            return;
        }

        for (delivery_at, deliver_from, deliver_to, deliver_rpc) in disposition.deliveries {
            self.schedule(
                delivery_at,
                SimEvent::DeliverRpc {
                    from: deliver_from,
                    to: deliver_to,
                    rpc: deliver_rpc,
                },
            );
        }
    }

    fn schedule(&mut self, at: SimTime, event: SimEvent) {
        let scheduled = ScheduledEvent {
            at,
            sequence: self.next_sequence,
            event,
        };
        self.next_sequence += 1;
        self.queue.push(scheduled);
    }

    fn record(&mut self, node: Option<NodeId>, term: Option<consensus_lab_core::Term>, kind: ClusterEventKind) {
        let event = ClusterEvent {
            sequence: self.cluster_log.len() as u64,
            at: self.now,
            term,
            node,
            kind,
        };
        self.cluster_log.push(event);
    }

    fn maybe_trigger_leader_crash(&mut self) {
        if self.leader_crash_triggered {
            return;
        }

        let Some(crash_at) = self.active_fault_spec.leader_crash_at else {
            return;
        };
        if self.now < crash_at {
            return;
        }

        let crashed_node_id = self
            .nodes
            .iter_mut()
            .find(|(_, node)| node.role() == consensus_lab_core::NodeRole::Leader)
            .map(|(node_id, node)| {
                node.crash();
                *node_id
            });

        if let Some(node_id) = crashed_node_id {
            self.leader_crash_triggered = true;
            self.record(
                Some(node_id),
                None,
                ClusterEventKind::FaultInjected {
                    description: format!("leader {} crashed at {}", node_id, self.now),
                    fault: self.active_fault_spec.clone(),
                },
            )
        }
    }
}

fn term_from_rpc(rpc: &RpcPayload) -> Option<consensus_lab_core::Term> {
    match rpc {
        RpcPayload::AppendEntries(request) => Some(request.term),
        RpcPayload::AppendEntriesResponse(response) => Some(response.term),
        RpcPayload::RequestVote(request) => Some(request.term),
        RpcPayload::RequestVoteResponse(response) => Some(response.term),
    }
}

fn rule_active(rule: &PartitionRule, now: SimTime) -> bool {
    now >= rule.start_at && rule.end_at.map(|end_at| now <= end_at).unwrap_or(true)
}

fn split_partition(rule: &PartitionRule, from: NodeId, to: NodeId) -> bool {
    let from_left = rule.left.contains(&from);
    let from_right = rule.right.contains(&from);
    let to_left = rule.left.contains(&to);
    let to_right = rule.right.contains(&to);
    (from_left && to_right) || (from_right && to_left)
}

fn sample_jitter(jitter: &JitterModel, rng: &mut StdRng) -> SimTime {
    match jitter {
        JitterModel::Fixed => 0,
        JitterModel::LogNormal { sigma } => {
            let u1 = rng.gen::<f64>().clamp(f64::MIN_POSITIVE, 1.0);
            let u2 = rng.gen::<f64>();
            let z = (-2.0 * u1.ln()).sqrt() * (TAU * u2).cos();
            (z.exp() * sigma.max(0.1) * 10.0).round() as SimTime
        }
        JitterModel::Pareto { shape, scale } => {
            let u = (1.0 - rng.gen::<f64>()).clamp(f64::MIN_POSITIVE, 1.0);
            (scale / u.powf(1.0 / shape.max(0.1))).round() as SimTime
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use consensus_lab_core::ClientCommand;

    #[test]
    fn same_seed_produces_identical_event_log() {
        let proposal = ClientProposal {
            client_id: "c1".into(),
            sequence: 1,
            command: ClientCommand::CounterInc {
                key: "ops".into(),
                amount: 1,
            },
        };

        let mut left = Simulator::new(SimulationConfig::demo(42)).expect("sim");
        let mut right = Simulator::new(SimulationConfig::demo(42)).expect("sim");
        left.submit_proposal(proposal.clone(), Some(NodeId(1))).expect("submit");
        right.submit_proposal(proposal, Some(NodeId(1))).expect("submit");

        let left_summary = left.run_for_steps(32).expect("run");
        let right_summary = right.run_for_steps(32).expect("run");

        assert_eq!(left.cluster_log(), right.cluster_log());
        assert_eq!(left_summary.final_snapshots, right_summary.final_snapshots);
    }
}
