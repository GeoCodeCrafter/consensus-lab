#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};
use std::path::Path;

use anyhow::Result;
use consensus_lab_core::{ClusterEvent, FaultSpec, NodeId, NodeSnapshot, TopologyConfig};
use consensus_lab_journal::ClusterJournal;
use consensus_lab_sim::{SimulationConfig, Simulator};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ReplayConfig {
    pub seed: u64,
    pub with_faults: bool,
    pub fault_spec: FaultSpec,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplayReport {
    pub replayed_events: usize,
    pub fingerprint: u64,
    pub final_states: BTreeMap<NodeId, NodeSnapshot>,
}

pub struct ReplayEngine {
    config: ReplayConfig,
}

impl ReplayEngine {
    pub fn new(config: ReplayConfig) -> Self {
        Self { config }
    }

    pub fn replay_from_events(
        &self,
        events: &[ClusterEvent],
        topology: &TopologyConfig,
    ) -> Result<ReplayReport> {
        let mut hasher = DefaultHasher::new();
        serde_json::to_vec(events)?.hash(&mut hasher);
        let fingerprint = hasher.finish();

        let mut simulator = Simulator::new(SimulationConfig {
            topology: topology.clone(),
            seed: self.config.seed,
            fault_spec: if self.config.with_faults {
                self.config.fault_spec.clone()
            } else {
                FaultSpec {
                    seed: self.config.seed,
                    ..FaultSpec::default()
                }
            },
        })?;

        let step_budget = events.len().saturating_mul(8).max(32);
        let summary = simulator.run_for_steps(step_budget)?;

        Ok(ReplayReport {
            replayed_events: events.len(),
            fingerprint,
            final_states: summary.final_snapshots,
        })
    }

    pub fn replay_from_journal(
        &self,
        journal_path: impl AsRef<Path>,
        topology: &TopologyConfig,
    ) -> Result<ReplayReport> {
        let frames = ClusterJournal::read_all(journal_path)?;
        let events = frames.into_iter().map(|frame| frame.payload).collect::<Vec<_>>();
        self.replay_from_events(&events, topology)
    }
}
