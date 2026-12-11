//! `cargo xtask perf-gate`: the performance gate over recorded benchmark evidence.
//!
//! This module restores the evidence seam the closed inventory pins (`evidence`), its pin and
//! mechanism guard, and its structural parity with the server's evidence producer. The command
//! itself never runs a benchmark; it reads evidence that a separate capture produced.

pub mod evidence;

#[cfg(test)]
mod producer_parity;
#[cfg(test)]
mod seam_guard;
