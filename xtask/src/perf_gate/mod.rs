//! `cargo xtask perf-gate`: the performance gate over recorded benchmark evidence.
//!
//! This module restores the evidence seam the closed inventory pins (`evidence`), its pin and
//! mechanism guard, its structural parity with the server's evidence producer, and the pipeline
//! stages: arguments, sidecar ingress, coherence, the requested index, latency integrity, witness
//! metadata, provenance agreement, freshness, contract ingress, floor binding and decisions, the
//! disposition matrix with its policy, the report, the R-10 comparison (`r10`), and the command
//! (`command`). The command itself never runs a benchmark; it reads evidence that a separate capture
//! produced.

pub mod args;
pub mod baseline;
pub mod baseline_freshness;
pub mod command;
pub mod contract_table;
pub mod evidence;
pub mod evidence_coherence;
pub mod evidence_index;
pub mod floor_binding;
pub mod floor_decisions;
pub mod latency_contract_floor;
pub mod latency_percentile;
pub mod matrix;
pub mod provenance_agreement;
pub mod r10;
pub mod report;
pub mod throughput_contract_floor;
pub mod witness_metadata;

#[cfg(test)]
mod producer_parity;
#[cfg(test)]
mod seam_guard;
#[cfg(test)]
mod subprocess_guard;
