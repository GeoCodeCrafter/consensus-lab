#![forbid(unsafe_code)]

pub mod proto {
    tonic::include_proto!("consensuslab.v1");
}

mod server;

pub use server::{ApiServer, InMemoryControl, SimulationControl, SimulationPace};
