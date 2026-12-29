//! Grax workspace automation. `main.rs` dispatches one stage per invocation.

#![forbid(unsafe_code)]

mod archive;
pub mod coverage;
pub mod coverage_diff;
pub mod coverage_qualifier;
pub mod feature_policy;
pub mod gate;
pub mod notices;
pub mod perf_gate;
pub mod production_binary;
pub mod release;
mod shipped_programs;
pub mod thread_policy;
pub mod wire_contract;
