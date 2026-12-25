//! Random statements over small random graphs, compared with an evaluator written here: its own
//! matching and writing over an in-memory graph, sharing no code with the planner, the binder, the
//! executor or the indexes. Each statement runs on a store without indexes and on one with indexes,
//! on `A(k)` alone or on `k` and `j` of `A` and `B`; rows and, after a write, the whole graph must agree.
//!
//! Three laws cover what the evaluator does not: a tail cannot undo a write, a computed integer is
//! stored exactly or refused, and `*` hides no path.
//!
//! Seeds are fixed. `GRAX_MODEL_SEEDS=<first>:<count>` runs other seeds for a longer run by hand.

mod compare;
mod gen;
mod graph;
mod known;
mod laws;
mod model;
mod stmt;
mod store;

pub(crate) use gen::*;
pub(crate) use graph::*;
pub(crate) use model::*;
pub(crate) use stmt::*;
pub(crate) use store::*;
