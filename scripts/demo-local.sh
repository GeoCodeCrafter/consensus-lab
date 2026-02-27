#!/usr/bin/env bash
set -euo pipefail

cargo run -p consensus-lab-cli -- generate-topology --output data/topologies/generated-topology.json
cargo run -p consensus-lab-cli -- ingest-workload --ops 32 --output data/workloads/generated-workload.json
cargo run -p consensus-lab-cli -- run-simulation \
  --topology data/topologies/generated-topology.json \
  --workload data/workloads/generated-workload.json \
  --cluster-journal cluster.journal
cargo run -p consensus-lab-cli -- verify-determinism \
  --topology data/topologies/generated-topology.json \
  --workload data/workloads/generated-workload.json
