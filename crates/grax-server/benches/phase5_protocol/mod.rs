//! The shared Phase 5 Slice 21c harness module tree.
//!
//! Included from TWO separate Cargo crate roots — the `phase5_protocol` bench target
//! (`crates/grax-server/benches/phase5_protocol.rs`, via `#[path = "phase5_protocol/mod.rs"] mod
//! harness;`) and the auto-discovered `phase5_protocol` integration-test target
//! (`crates/grax-server/tests/phase5_protocol.rs`, via `#[path = "../benches/phase5_protocol/mod.rs"]
//! mod harness;`) — so every submodule declared here is compiled (and, where it has one, tested) by
//! both targets from the moment it lands. This is the sub-slice's fix for the round-1 Division Review
//! finding that an arbitrary `benches/<name>/*.rs` file is not auto-discovered by Cargo without a real
//! crate root including it.
//!
//! Every later 21c story adds its own `pub(crate) mod <name>;` line here.

pub(crate) mod dataset;
pub(crate) mod direct;
pub(crate) mod evidence;
pub(crate) mod fixture;
pub(crate) mod hf1;
pub(crate) mod hf2;
pub(crate) mod hf3;
pub(crate) mod hf4;
pub(crate) mod hf5;
pub(crate) mod hf6;
pub(crate) mod json;
pub(crate) mod larger_than_cache_dataset;
pub(crate) mod metadata;
pub(crate) mod observation;
pub(crate) mod protobuf;
pub(crate) mod protocol_overhead;
pub(crate) mod provenance;
pub(crate) mod read_executor_scaling;
pub(crate) mod run_artifact;
pub(crate) mod run_mode;
pub(crate) mod runtime;
pub(crate) mod sink;
pub(crate) mod stats;
pub(crate) mod witnesses;
pub(crate) mod workload;
