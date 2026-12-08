//! The traversal executor that `grax-query` drives: the operator pipeline, row frames, execution
//! context, profiling sinks and the `TraverseError` vocabulary.

#![forbid(unsafe_code)]

mod cell;
mod error;
mod exec;
mod frame;
mod pipe;
mod profile;
#[cfg(test)]
mod test_ops;
mod timed;

pub use cell::{EvalCell, ResultRow};
pub use error::{map_write_error, TraverseError};
pub use exec::{Caps, ExecCtx, OpId, Operator, SingleRow};
pub use frame::Frame;
pub use pipe::{Predicate, ProjectFn, ScopeMark};
pub use profile::{CollectProfile, NoProfile, ProfileSink};
pub use timed::Timed;
