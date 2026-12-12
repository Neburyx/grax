//! Grax workspace automation. `main.rs` dispatches one stage per invocation.

#![forbid(unsafe_code)]

pub mod coverage;
pub mod coverage_diff;
pub mod coverage_qualifier;
pub mod feature_policy;
pub mod gate;
pub mod perf_gate;
pub mod wire_contract;
