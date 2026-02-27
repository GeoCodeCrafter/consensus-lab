#![forbid(unsafe_code)]

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{Context, Result};
use clap::{Args, Parser, Subcommand, ValueEnum};
use consensus_lab_api::{ApiServer, InMemoryControl};
use consensus_lab_core::{FaultSpec, NodeSnapshot, TopologyConfig};
use consensus_lab_journal::{ClusterJournal, NodeJournal};
use consensus_lab_metrics::SimulationMetrics;
use consensus_lab_replay::{ReplayConfig, ReplayEngine};
use consensus_lab_sim::{SimulationConfig, Simulator};
use consensus_lab_workload::{WorkloadGenerator, WorkloadPlan};

#[derive(Parser, Debug)]
#[command(name = "consensus-lab-cli")]
#[command(about = "Deterministic, event-sourced consensus simulation workbench")]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand, Debug)]
enum Commands {
    GenerateTopology(GenerateTopologyArgs),
    IngestWorkload(IngestWorkloadArgs),
    RunSimulation(RunSimulationArgs),
    Replay(ReplayArgs),
    VerifyDeterminism(VerifyDeterminismArgs),
    Snapshot(SnapshotArgs),
    Resume(ResumeArgs),
    BenchThroughput(BenchmarkArgs),
    BenchLatency(BenchmarkArgs),
    Serve(ServeArgs),
}

#[derive(Args, Debug)]
struct GenerateTopologyArgs {
    #[arg(long, default_value_t = 3)]
    nodes: u16,
    #[arg(long, default_value_t = 10)]
    baseline_latency_ms: u64,
    #[arg(long, default_value = "data/topologies/generated-topology.json")]
    output: PathBuf,
}

#[derive(Args, Debug)]
struct IngestWorkloadArgs {
    #[arg(long, default_value_t = 64)]
    ops: usize,
    #[arg(long, default_value_t = 7)]
    seed: u64,
    #[arg(long, default_value = "data/workloads/generated-workload.json")]
    output: PathBuf,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, ValueEnum)]
enum RunMode {
    Live,
    MaxSpeed,
}

#[derive(Args, Debug)]
struct RunSimulationArgs {
    #[arg(long, default_value = "data/topologies/three-node.json")]
    topology: PathBuf,
    #[arg(long, default_value = "data/workloads/counter-burst.json")]
    workload: PathBuf,
    #[arg(long, default_value_t = 7)]
    seed: u64,
    #[arg(long, value_enum, default_value_t = RunMode::MaxSpeed)]
    mode: RunMode,
    #[arg(long, default_value = "cluster.journal")]
    cluster_journal: PathBuf,
}

#[derive(Args, Debug)]
struct ReplayArgs {
    #[arg(long, default_value = "cluster.journal")]
    cluster_journal: PathBuf,
    #[arg(long, default_value = "data/topologies/three-node.json")]
    topology: PathBuf,
    #[arg(long)]
    with_faults: bool,
    #[arg(long, default_value_t = 7)]
    seed: u64,
    #[arg(long, default_value_t = 0.0)]
    packet_loss_pct: f64,
}

#[derive(Args, Debug)]
struct VerifyDeterminismArgs {
    #[arg(long, default_value = "data/topologies/three-node.json")]
    topology: PathBuf,
    #[arg(long, default_value = "data/workloads/counter-burst.json")]
    workload: PathBuf,
    #[arg(long, default_value_t = 7)]
    seed: u64,
}

#[derive(Args, Debug)]
struct SnapshotArgs {
    #[arg(long, default_value = "cluster.journal")]
    cluster_journal: PathBuf,
    #[arg(long, default_value = "node-1.journal")]
    node_journal: PathBuf,
    #[arg(long, default_value = "node-1.snap")]
    snapshot: PathBuf,
}

#[derive(Args, Debug)]
struct ResumeArgs {
    #[arg(long, default_value = "node-1.snap")]
    snapshot: PathBuf,
}

#[derive(Args, Debug)]
struct BenchmarkArgs {
    #[arg(long, default_value = "data/topologies/three-node.json")]
    topology: PathBuf,
    #[arg(long, default_value = "data/workloads/counter-burst.json")]
    workload: PathBuf,
    #[arg(long, default_value_t = 128)]
    iterations: usize,
    #[arg(long, default_value_t = 7)]
    seed: u64,
}

#[derive(Args, Debug)]
struct ServeArgs {
    #[arg(long, default_value = "127.0.0.1:50051")]
    grpc_addr: SocketAddr,
    #[arg(long, default_value = "127.0.0.1:8080")]
    rest_addr: SocketAddr,
    #[arg(long, default_value_t = 7)]
    seed: u64,
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();

    match cli.command {
        Commands::GenerateTopology(args) => generate_topology(args),
        Commands::IngestWorkload(args) => ingest_workload(args),
        Commands::RunSimulation(args) => run_simulation(args),
        Commands::Replay(args) => replay(args),
        Commands::VerifyDeterminism(args) => verify_determinism(args),
        Commands::Snapshot(args) => snapshot(args),
        Commands::Resume(args) => resume(args),
        Commands::BenchThroughput(args) => benchmark(args, "throughput"),
        Commands::BenchLatency(args) => benchmark(args, "latency"),
        Commands::Serve(args) => serve(args).await,
    }
}

fn generate_topology(args: GenerateTopologyArgs) -> Result<()> {
    let mut topology = TopologyConfig::demo_three_node();
    topology.baseline_latency_ms = args.baseline_latency_ms;
    topology.nodes = (1..=args.nodes)
        .map(|id| consensus_lab_core::NodeConfig {
            id: consensus_lab_core::NodeId(id),
            peers: (1..=args.nodes)
                .filter(|peer| *peer != id)
                .map(consensus_lab_core::NodeId)
                .collect(),
            election_timeout_ticks: 4 + u64::from(id),
            heartbeat_interval_ticks: 2,
            clock_skew_ms: 0,
        })
        .collect();
    topology.initial_leader = Some(consensus_lab_core::NodeId(1));
    write_json(&args.output, &topology)?;
    println!("wrote topology to {}", args.output.display());
    Ok(())
}

fn ingest_workload(args: IngestWorkloadArgs) -> Result<()> {
    let mut generator = WorkloadGenerator::new(args.seed, "client-demo");
    let workload = generator.counter_burst(args.ops, "ops");
    workload.store(&args.output)?;
    println!("wrote workload to {}", args.output.display());
    Ok(())
}

fn run_simulation(args: RunSimulationArgs) -> Result<()> {
    let topology = load_json::<TopologyConfig>(&args.topology)?;
    let workload = WorkloadPlan::load(&args.workload)?;
    let mut simulator = Simulator::new(SimulationConfig {
        topology,
        seed: args.seed,
        fault_spec: FaultSpec {
            seed: args.seed,
            ..FaultSpec::default()
        },
    })?;

    for proposal in workload.proposals {
        simulator.submit_proposal(proposal, None)?;
    }

    let summary = match args.mode {
        RunMode::Live => simulator.run_for_steps(256)?,
        RunMode::MaxSpeed => simulator.run_until_idle()?,
    };

    let mut journal = ClusterJournal::open(&args.cluster_journal)?;
    for event in simulator.cluster_log() {
        journal.append(event)?;
    }
    journal.flush()?;

    println!(
        "completed at {}ms with {} cluster events and {} node snapshots",
        summary.now,
        summary.cluster_events,
        summary.final_snapshots.len()
    );
    Ok(())
}

fn replay(args: ReplayArgs) -> Result<()> {
    let topology = load_json::<TopologyConfig>(&args.topology)?;
    let engine = ReplayEngine::new(ReplayConfig {
        seed: args.seed,
        with_faults: args.with_faults,
        fault_spec: FaultSpec {
            seed: args.seed,
            packet_loss_pct: args.packet_loss_pct,
            ..FaultSpec::default()
        },
    });
    let report = engine.replay_from_journal(&args.cluster_journal, &topology)?;
    println!(
        "replayed {} events, fingerprint={}, states={}",
        report.replayed_events,
        report.fingerprint,
        report.final_states.len()
    );
    Ok(())
}

fn verify_determinism(args: VerifyDeterminismArgs) -> Result<()> {
    let topology = load_json::<TopologyConfig>(&args.topology)?;
    let workload = WorkloadPlan::load(&args.workload)?;

    let left = run_deterministic_pass(&topology, &workload, args.seed)?;
    let right = run_deterministic_pass(&topology, &workload, args.seed)?;

    let same_events = left.0 == right.0;
    let same_state = left.1 == right.1;

    println!(
        "determinism {} (events={}, final_state={})",
        if same_events && same_state { "verified" } else { "failed" },
        same_events,
        same_state
    );
    Ok(())
}

fn snapshot(args: SnapshotArgs) -> Result<()> {
    let frames = ClusterJournal::read_all(&args.cluster_journal)
        .with_context(|| format!("reading {}", args.cluster_journal.display()))?;
    let last_event = frames.last().map(|frame| frame.payload.sequence).unwrap_or_default();
    let snapshot = NodeSnapshot::empty(consensus_lab_core::NodeId(1));
    let mut node_journal = NodeJournal::open(consensus_lab_core::NodeId(1), &args.node_journal)?;
    let manifest = node_journal.write_snapshot(&args.snapshot, &NodeSnapshot {
        cursor: consensus_lab_core::JournalCursor {
            sequence: last_event,
            byte_offset: 0,
        },
        ..snapshot
    })?;
    println!(
        "snapshot written to {} at sequence {}",
        args.snapshot.display(),
        manifest.cursor.sequence
    );
    Ok(())
}

fn resume(args: ResumeArgs) -> Result<()> {
    let manifest = NodeJournal::load_snapshot(&args.snapshot)?;
    println!(
        "resumed {} at term {} commit {}",
        manifest.node_id,
        manifest.state.current_term.0,
        manifest.state.commit_index.0
    );
    Ok(())
}

fn benchmark(args: BenchmarkArgs, mode: &str) -> Result<()> {
    let topology = load_json::<TopologyConfig>(&args.topology)?;
    let workload = WorkloadPlan::load(&args.workload)?;
    let start = std::time::Instant::now();
    let mut committed = 0usize;

    for iteration in 0..args.iterations {
        let (_, snapshots) = run_deterministic_pass(&topology, &workload, args.seed + iteration as u64)?;
        committed += snapshots
            .values()
            .map(|snapshot| snapshot.commit_index.0 as usize)
            .max()
            .unwrap_or_default();
    }

    let elapsed = start.elapsed();
    let secs = elapsed.as_secs_f64().max(f64::MIN_POSITIVE);
    println!(
        "{} benchmark: {:.2} ops/sec over {} iterations",
        mode,
        committed as f64 / secs,
        args.iterations
    );
    Ok(())
}

async fn serve(args: ServeArgs) -> Result<()> {
    let mut simulator = Simulator::new(SimulationConfig::demo(args.seed))?;
    let mut generator = WorkloadGenerator::new(args.seed, "serve-client");
    let workload = generator.counter_burst(8, "ops");
    for proposal in workload.proposals {
        simulator.submit_proposal(proposal, None)?;
    }
    let summary = simulator.run_for_steps(64)?;

    let control = InMemoryControl::from_state(
        summary.final_snapshots,
        summary.leader_history,
        simulator.cluster_log().to_vec(),
    );
    let metrics = Arc::new(SimulationMetrics::new()?);
    let server = ApiServer::new(Arc::new(control), metrics, args.grpc_addr, args.rest_addr);
    server.serve().await
}

fn run_deterministic_pass(
    topology: &TopologyConfig,
    workload: &WorkloadPlan,
    seed: u64,
) -> Result<(Vec<u8>, std::collections::BTreeMap<consensus_lab_core::NodeId, NodeSnapshot>)> {
    let mut simulator = Simulator::new(SimulationConfig {
        topology: topology.clone(),
        seed,
        fault_spec: FaultSpec {
            seed,
            ..FaultSpec::default()
        },
    })?;
    for proposal in &workload.proposals {
        simulator.submit_proposal(proposal.clone(), None)?;
    }
    let summary = simulator.run_until_idle()?;
    let events = serde_json::to_vec(simulator.cluster_log())?;
    Ok((events, summary.final_snapshots))
}

fn load_json<T>(path: &Path) -> Result<T>
where
    T: for<'de> serde::Deserialize<'de>,
{
    let bytes = std::fs::read(path).with_context(|| format!("reading {}", path.display()))?;
    Ok(serde_json::from_slice(&bytes)?)
}

fn write_json<T>(path: &Path, value: &T) -> Result<()>
where
    T: serde::Serialize,
{
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    std::fs::write(path, serde_json::to_vec_pretty(value)?)?;
    Ok(())
}
