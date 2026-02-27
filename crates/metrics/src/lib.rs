#![forbid(unsafe_code)]

use anyhow::Result;
use prometheus::{
    Encoder, HistogramOpts, HistogramVec, IntCounterVec, Registry, TextEncoder,
};

#[derive(Clone)]
pub struct SimulationMetrics {
    registry: Registry,
    pub message_latency_ms: HistogramVec,
    pub election_timeout_ticks: HistogramVec,
    pub commit_latency_ms: HistogramVec,
    pub throughput_ops: HistogramVec,
    pub fault_events: IntCounterVec,
}

impl SimulationMetrics {
    pub fn new() -> Result<Self> {
        let registry = Registry::new();

        let message_latency_ms = HistogramVec::new(
            HistogramOpts::new(
                "consensus_lab_message_latency_ms",
                "End-to-end simulated message latency",
            ),
            &["path"],
        )?;
        let election_timeout_ticks = HistogramVec::new(
            HistogramOpts::new(
                "consensus_lab_election_timeout_ticks",
                "Election timeout observations",
            ),
            &["node"],
        )?;
        let commit_latency_ms = HistogramVec::new(
            HistogramOpts::new(
                "consensus_lab_commit_latency_ms",
                "Proposal-to-commit latency",
            ),
            &["node"],
        )?;
        let throughput_ops = HistogramVec::new(
            HistogramOpts::new(
                "consensus_lab_throughput_ops",
                "Throughput in committed ops per second",
            ),
            &["mode"],
        )?;
        let fault_events = IntCounterVec::new(
            prometheus::Opts::new("consensus_lab_fault_events_total", "Injected or observed faults"),
            &["kind"],
        )?;

        registry.register(Box::new(message_latency_ms.clone()))?;
        registry.register(Box::new(election_timeout_ticks.clone()))?;
        registry.register(Box::new(commit_latency_ms.clone()))?;
        registry.register(Box::new(throughput_ops.clone()))?;
        registry.register(Box::new(fault_events.clone()))?;

        Ok(Self {
            registry,
            message_latency_ms,
            election_timeout_ticks,
            commit_latency_ms,
            throughput_ops,
            fault_events,
        })
    }

    pub fn gather_text(&self) -> Result<String> {
        let metric_families = self.registry.gather();
        let mut encoded = Vec::new();
        TextEncoder::new().encode(&metric_families, &mut encoded)?;
        Ok(String::from_utf8_lossy(&encoded).into_owned())
    }

    pub fn registry(&self) -> &Registry {
        &self.registry
    }
}
