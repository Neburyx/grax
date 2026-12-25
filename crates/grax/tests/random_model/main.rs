//! Statements over small random graphs, compared with an evaluator written here: its own matching
//! and writing over an in-memory graph, sharing no code with the planner, the binder, the executor
//! or the indexes.
//!
//! Three laws need no evaluator: a graph comes back as stored, a computed integer is stored exactly
//! or refused, and `*` hides no path.

// Some shapes of statement are only built by a generator.
#![allow(dead_code)]

mod graph;
mod laws;
mod model;
mod stmt;
mod store;

pub(crate) use graph::*;
pub(crate) use stmt::*;
pub(crate) use store::*;
