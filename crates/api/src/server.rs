use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::{Arc, RwLock};

use anyhow::anyhow;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use consensus_lab_core::{ByzantineFault, ClusterEvent, FaultSpec, LeaderEpoch, NodeId, NodeSnapshot};
use consensus_lab_metrics::SimulationMetrics;
use futures_util::Stream;
use tokio::net::TcpListener;
use tokio_stream::iter;
use tonic::{Request, Response as TonicResponse, Status};

use crate::proto;
use crate::proto::control_service_server::{ControlService, ControlServiceServer};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SimulationPace {
    Live,
    MaxSpeed,
    Paused,
}

impl Default for SimulationPace {
    fn default() -> Self {
        Self::Live
    }
}

pub trait SimulationControl: Send + Sync + 'static {
    fn snapshot_node(&self, node_id: NodeId) -> Option<NodeSnapshot>;
    fn leader_history(&self) -> Vec<LeaderEpoch>;
    fn recent_events(&self) -> Vec<ClusterEvent>;
    fn inject_fault(&self, fault: FaultSpec) -> AnyResult<()>;
    fn set_pace(&self, pace: SimulationPace) -> AnyResult<()>;
    fn current_pace(&self) -> SimulationPace;
}

#[derive(Clone, Default)]
pub struct InMemoryControl {
    snapshots: Arc<RwLock<BTreeMap<NodeId, NodeSnapshot>>>,
    leader_history: Arc<RwLock<Vec<LeaderEpoch>>>,
    recent_events: Arc<RwLock<Vec<ClusterEvent>>>,
    fault_spec: Arc<RwLock<FaultSpec>>,
    pace: Arc<RwLock<SimulationPace>>,
}

impl InMemoryControl {
    pub fn from_state(
        snapshots: BTreeMap<NodeId, NodeSnapshot>,
        leader_history: Vec<LeaderEpoch>,
        recent_events: Vec<ClusterEvent>,
    ) -> Self {
        Self {
            snapshots: Arc::new(RwLock::new(snapshots)),
            leader_history: Arc::new(RwLock::new(leader_history)),
            recent_events: Arc::new(RwLock::new(recent_events)),
            fault_spec: Arc::new(RwLock::new(FaultSpec::default())),
            pace: Arc::new(RwLock::new(SimulationPace::Live)),
        }
    }
}

impl SimulationControl for InMemoryControl {
    fn snapshot_node(&self, node_id: NodeId) -> Option<NodeSnapshot> {
        self.snapshots
            .read()
            .ok()
            .and_then(|snapshots| snapshots.get(&node_id).cloned())
    }

    fn leader_history(&self) -> Vec<LeaderEpoch> {
        self.leader_history
            .read()
            .map(|history| history.clone())
            .unwrap_or_default()
    }

    fn recent_events(&self) -> Vec<ClusterEvent> {
        self.recent_events
            .read()
            .map(|events| events.clone())
            .unwrap_or_default()
    }

    fn inject_fault(&self, fault: FaultSpec) -> AnyResult<()> {
        *self
            .fault_spec
            .write()
            .map_err(|_| anyhow!("fault store poisoned"))? = fault;
        Ok(())
    }

    fn set_pace(&self, pace: SimulationPace) -> AnyResult<()> {
        *self.pace.write().map_err(|_| anyhow!("pace store poisoned"))? = pace;
        Ok(())
    }

    fn current_pace(&self) -> SimulationPace {
        self.pace.read().map(|pace| *pace).unwrap_or(SimulationPace::Live)
    }
}

pub struct ApiServer<T> {
    control: Arc<T>,
    metrics: Arc<SimulationMetrics>,
    grpc_addr: SocketAddr,
    rest_addr: SocketAddr,
}

impl<T: SimulationControl> ApiServer<T> {
    pub fn new(
        control: Arc<T>,
        metrics: Arc<SimulationMetrics>,
        grpc_addr: SocketAddr,
        rest_addr: SocketAddr,
    ) -> Self {
        Self {
            control,
            metrics,
            grpc_addr,
            rest_addr,
        }
    }

    pub async fn serve(self) -> AnyResult<()> {
        let grpc = tonic::transport::Server::builder()
            .add_service(ControlServiceServer::new(GrpcControlService {
                control: self.control.clone(),
            }))
            .serve(self.grpc_addr);

        let state = Arc::new(RestState {
            control: self.control.clone(),
            metrics: self.metrics.clone(),
        });
        let app = Router::new()
            .route("/healthz", get(health))
            .route("/metrics", get(metrics_handler::<T>))
            .route("/v1/nodes/:node_id", get(node_handler::<T>))
            .route("/v1/leaders", get(leaders_handler::<T>))
            .with_state(state);

        let listener = TcpListener::bind(self.rest_addr).await?;
        let rest = axum::serve(listener, app);

        tokio::select! {
            grpc_result = grpc => {
                grpc_result?;
            }
            rest_result = rest => {
                rest_result?;
            }
        }
        Ok(())
    }
}

#[derive(Clone)]
struct RestState<T> {
    control: Arc<T>,
    metrics: Arc<SimulationMetrics>,
}

#[derive(Clone)]
struct GrpcControlService<T> {
    control: Arc<T>,
}

type EventStream =
    Pin<Box<dyn Stream<Item = std::result::Result<proto::SimulationEvent, Status>> + Send + 'static>>;

type AnyResult<T> = anyhow::Result<T>;

#[tonic::async_trait]
impl<T: SimulationControl> ControlService for GrpcControlService<T> {
    type StreamEventsStream = EventStream;

    async fn stream_events(
        &self,
        request: Request<proto::StreamEventsRequest>,
    ) -> std::result::Result<TonicResponse<Self::StreamEventsStream>, Status> {
        let from_sequence = request.into_inner().from_sequence;
        let events = self
            .control
            .recent_events()
            .into_iter()
            .filter(|event| event.sequence >= from_sequence)
            .map(|event| Ok(to_proto_event(event)))
            .collect::<Vec<_>>();
        Ok(TonicResponse::new(Box::pin(iter(events))))
    }

    async fn get_node_state(
        &self,
        request: Request<proto::NodeStateRequest>,
    ) -> std::result::Result<TonicResponse<proto::NodeStateResponse>, Status> {
        let node_id = NodeId(request.into_inner().node_id as u16);
        let Some(snapshot) = self.control.snapshot_node(node_id) else {
            return Ok(TonicResponse::new(proto::NodeStateResponse {
                found: false,
                ..Default::default()
            }));
        };

        Ok(TonicResponse::new(proto::NodeStateResponse {
            found: true,
            node_id: snapshot.node_id.0 as u32,
            role: format!("{:?}", snapshot.role),
            current_term: snapshot.current_term.0,
            commit_index: snapshot.commit_index.0,
            last_applied: snapshot.last_applied.0,
            log_len: snapshot.log.len() as u64,
            leader: snapshot
                .known_leader
                .map(|leader| leader.0.to_string())
                .unwrap_or_default(),
            snapshot_json: serde_json::to_string(&snapshot).map_err(internal_status)?,
        }))
    }

    async fn get_leader_history(
        &self,
        _request: Request<proto::LeaderHistoryRequest>,
    ) -> std::result::Result<TonicResponse<proto::LeaderHistoryResponse>, Status> {
        let epochs = self
            .control
            .leader_history()
            .into_iter()
            .map(|epoch| proto::LeaderEpoch {
                leader: epoch.leader.0 as u32,
                term: epoch.term.0,
                started_at_ms: epoch.started_at,
                ended_at_ms: epoch.ended_at.unwrap_or_default(),
                still_leader: epoch.ended_at.is_none(),
            })
            .collect();
        Ok(TonicResponse::new(proto::LeaderHistoryResponse { epochs }))
    }

    async fn inject_fault(
        &self,
        request: Request<proto::InjectFaultRequest>,
    ) -> std::result::Result<TonicResponse<proto::InjectFaultResponse>, Status> {
        let request = request.into_inner();
        let fault = FaultSpec {
            seed: request.seed,
            packet_loss_pct: request.packet_loss_pct,
            duplication_pct: request.duplication_pct,
            reorder_window: request.reorder_window,
            max_delay_jitter_ms: request.max_delay_jitter_ms,
            partitions: Vec::new(),
            byzantine: request.enable_tamper.then(|| ByzantineFault {
                tamper_payload_pct: request.tamper_payload_pct,
                forge_sender_pct: request.forge_sender_pct,
                selective_drop_target: (request.selective_drop_target != 0)
                    .then_some(NodeId(request.selective_drop_target as u16)),
            }),
            leader_crash_at: None,
        };
        self.control.inject_fault(fault).map_err(internal_status)?;
        Ok(TonicResponse::new(proto::InjectFaultResponse { accepted: true }))
    }

    async fn set_pace(
        &self,
        request: Request<proto::SetPaceRequest>,
    ) -> std::result::Result<TonicResponse<proto::SetPaceResponse>, Status> {
        let pace = match proto::Pace::try_from(request.into_inner().pace)
            .unwrap_or(proto::Pace::Unspecified)
        {
            proto::Pace::Live => SimulationPace::Live,
            proto::Pace::MaxSpeed => SimulationPace::MaxSpeed,
            proto::Pace::Paused | proto::Pace::Unspecified => SimulationPace::Paused,
        };
        self.control.set_pace(pace).map_err(internal_status)?;
        Ok(TonicResponse::new(proto::SetPaceResponse {
            pace: format!("{pace:?}"),
        }))
    }
}

async fn health() -> &'static str {
    "ok"
}

async fn metrics_handler<T: SimulationControl>(
    State(state): State<Arc<RestState<T>>>,
) -> Response {
    match state.metrics.gather_text() {
        Ok(body) => (StatusCode::OK, body).into_response(),
        Err(error) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("metrics error: {error}"),
        )
            .into_response(),
    }
}

async fn node_handler<T: SimulationControl>(
    Path(node_id): Path<u16>,
    State(state): State<Arc<RestState<T>>>,
) -> Response {
    match state.control.snapshot_node(NodeId(node_id)) {
        Some(snapshot) => Json(snapshot).into_response(),
        None => (StatusCode::NOT_FOUND, "unknown node").into_response(),
    }
}

async fn leaders_handler<T: SimulationControl>(
    State(state): State<Arc<RestState<T>>>,
) -> Json<Vec<LeaderEpoch>> {
    Json(state.control.leader_history())
}

fn to_proto_event(event: ClusterEvent) -> proto::SimulationEvent {
    proto::SimulationEvent {
        sequence: event.sequence,
        at_ms: event.at,
        node: event.node.map(|node| node.0.to_string()).unwrap_or_default(),
        kind: event_kind_name(&event),
        detail_json: serde_json::to_string(&event.kind).unwrap_or_else(|_| "{}".into()),
    }
}

fn event_kind_name(event: &ClusterEvent) -> String {
    match &event.kind {
        consensus_lab_core::ClusterEventKind::TimeoutFired { .. } => "timeout",
        consensus_lab_core::ClusterEventKind::MessageEnqueued { .. } => "message_enqueued",
        consensus_lab_core::ClusterEventKind::MessageDelivered { .. } => "message_delivered",
        consensus_lab_core::ClusterEventKind::MessageDropped { .. } => "message_dropped",
        consensus_lab_core::ClusterEventKind::ClientProposalObserved { .. } => "client_proposal",
        consensus_lab_core::ClusterEventKind::CommitAdvanced { .. } => "commit",
        consensus_lab_core::ClusterEventKind::LeaderChanged { .. } => "leader_changed",
        consensus_lab_core::ClusterEventKind::SnapshotCreated { .. } => "snapshot",
        consensus_lab_core::ClusterEventKind::FaultInjected { .. } => "fault",
    }
    .to_string()
}

fn internal_status(error: impl std::fmt::Display) -> Status {
    Status::internal(error.to_string())
}
