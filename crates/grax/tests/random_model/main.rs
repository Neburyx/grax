//! What a statement stores and returns, on small random graphs. Three laws need no evaluator: a
//! graph comes back as stored, a computed integer is stored exactly or refused, and `*` hides no
//! path.

// The graph has what only the evaluator of statements reads.
#![allow(dead_code)]

mod graph;
mod laws;
mod store;

pub(crate) use graph::*;
pub(crate) use store::*;
