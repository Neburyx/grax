//! The traversal executor that `grax-query` drives: the operator pipeline, row frames, execution
//! context, profiling sinks and the `TraverseError` vocabulary.

#![forbid(unsafe_code)]

mod error;

pub use error::{map_write_error, TraverseError};
