#![forbid(unsafe_code)]

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use consensus_lab_core::{ClientCommand, ClientProposal};
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use serde::{Deserialize, Serialize};
use thiserror::Error;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct WorkloadPlan {
    pub proposals: Vec<ClientProposal>,
}

impl WorkloadPlan {
    pub fn load(path: impl AsRef<Path>) -> Result<Self, WorkloadError> {
        let data = std::fs::read(path)?;
        Ok(serde_json::from_slice(&data)?)
    }

    pub fn store(&self, path: impl AsRef<Path>) -> Result<(), WorkloadError> {
        let bytes = serde_json::to_vec_pretty(self)?;
        std::fs::write(path, bytes)?;
        Ok(())
    }
}

pub struct WorkloadGenerator {
    rng: StdRng,
    next_sequence: u64,
    client_id: String,
}

impl WorkloadGenerator {
    pub fn new(seed: u64, client_id: impl Into<String>) -> Self {
        Self {
            rng: StdRng::seed_from_u64(seed),
            next_sequence: 1,
            client_id: client_id.into(),
        }
    }

    pub fn counter_burst(&mut self, operations: usize, counter_key: impl Into<String>) -> WorkloadPlan {
        let counter_key = counter_key.into();
        let mut proposals = Vec::with_capacity(operations);

        for _ in 0..operations {
            proposals.push(self.next_proposal(ClientCommand::CounterInc {
                key: counter_key.clone(),
                amount: 1,
            }));
        }

        WorkloadPlan { proposals }
    }

    pub fn kv_write_read_mix(&mut self, operations: usize, key_prefix: &str) -> WorkloadPlan {
        let mut proposals = Vec::with_capacity(operations);

        for index in 0..operations {
            let key = format!("{key_prefix}-{}", self.rng.gen_range(0..4));
            let command = if index % 4 == 0 {
                ClientCommand::KvGet { key }
            } else {
                ClientCommand::KvSet {
                    key,
                    value: format!("v{}", self.rng.gen_range(0..128)),
                }
            };
            proposals.push(self.next_proposal(command));
        }

        WorkloadPlan { proposals }
    }

    fn next_proposal(&mut self, command: ClientCommand) -> ClientProposal {
        let proposal = ClientProposal {
            client_id: self.client_id.clone(),
            sequence: self.next_sequence,
            command,
        };
        self.next_sequence += 1;
        proposal
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ObservedOutcome {
    pub client_id: String,
    pub sequence: u64,
    pub applied: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LinearizabilityReport {
    pub valid: bool,
    pub violations: Vec<String>,
}

pub struct LinearizabilityChecker;

impl LinearizabilityChecker {
    pub fn check(plan: &WorkloadPlan, observed: &[ObservedOutcome]) -> LinearizabilityReport {
        let expected_sequences = plan
            .proposals
            .iter()
            .map(|proposal| (proposal.client_id.clone(), proposal.sequence))
            .collect::<BTreeSet<_>>();
        let observed_sequences = observed
            .iter()
            .filter(|outcome| outcome.applied)
            .map(|outcome| (outcome.client_id.clone(), outcome.sequence))
            .collect::<BTreeSet<_>>();

        let mut seen_by_client = BTreeMap::<String, u64>::new();
        let mut violations = Vec::new();

        for proposal in &plan.proposals {
            let last_seen = seen_by_client.entry(proposal.client_id.clone()).or_default();
            if proposal.sequence <= *last_seen {
                violations.push(format!(
                    "non-monotonic request sequence for {}: {} <= {}",
                    proposal.client_id, proposal.sequence, last_seen
                ));
            }
            *last_seen = proposal.sequence;
        }

        for missing in expected_sequences.difference(&observed_sequences) {
            violations.push(format!("missing committed operation {}#{}", missing.0, missing.1));
        }

        LinearizabilityReport {
            valid: violations.is_empty(),
            violations,
        }
    }
}

#[derive(Debug, Error)]
pub enum WorkloadError {
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
    #[error("serde error: {0}")]
    Serde(#[from] serde_json::Error),
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    proptest! {
        #[test]
        fn generated_counter_sequences_are_strictly_increasing(len in 1usize..64) {
            let mut generator = WorkloadGenerator::new(77, "client-a");
            let plan = generator.counter_burst(len, "ctr");
            let mut last_sequence = 0;
            for proposal in plan.proposals {
                prop_assert!(proposal.sequence > last_sequence);
                last_sequence = proposal.sequence;
            }
        }
    }

    #[test]
    fn checker_rejects_missing_operations() {
        let mut generator = WorkloadGenerator::new(11, "client-a");
        let plan = generator.counter_burst(2, "ctr");
        let observed = vec![ObservedOutcome {
            client_id: "client-a".into(),
            sequence: 1,
            applied: true,
        }];

        let report = LinearizabilityChecker::check(&plan, &observed);
        assert!(!report.valid);
    }
}
