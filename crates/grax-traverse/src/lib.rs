//! The traversal executor that `grax-query` drives: the operator pipeline, row frames, execution
//! context, profiling sinks and the `TraverseError` vocabulary.

#![forbid(unsafe_code)]

mod cell;
mod error;
mod exec;
mod frame;
mod profile;

pub use cell::{EvalCell, ResultRow};
pub use error::{map_write_error, TraverseError};
pub use exec::{Caps, OpId};
pub use frame::Frame;
pub use profile::{CollectProfile, NoProfile, ProfileSink};
