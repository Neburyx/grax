//! The traversal executor that `grax-query` drives: the operator pipeline, row frames, execution
//! context, profiling sinks and the `TraverseError` vocabulary.
//!
//! # Test-only cursor liveness
//!
//! `cursor_liveness` (the live-cursor counter and its sample point) exists only under `test` or
//! the `control-test` feature. A production build does not have it, which this doctest pins; it is
//! meant for a doc run without `control-test`.
//!
//! ```compile_fail
//! let _ = grax_traverse::cursor_liveness::live_cursors();
//! ```
//!
//! # Test-only control seam
//!
//! `control_test` (the mutation hook and the forced deadline) exists under the same gate, and is
//! pinned absent the same way.
//!
//! ```compile_fail
//! grax_traverse::control_test::on_mutation();
//! ```

#![forbid(unsafe_code)]

mod aggregate;
mod applyseek;
mod builder;
mod cell;
mod cellref;
#[cfg(any(test, feature = "control-test"))]
pub mod control_test;
#[cfg(test)]
mod control_tests;
mod create;
mod cursor;
mod delete;
mod distinct;
mod eager;
mod error;
mod exec;
mod frame;
mod groupkey;
mod held;
mod into;
mod materialize;
mod ops;
mod order;
mod pipe;
mod preflight;
mod profile;
mod remove;
mod scan;
mod setprop;
mod shortestpath;
mod sort;
mod stored;
#[cfg(test)]
mod test_ops;
mod timed;
mod unwind;
mod varlen;
mod writefirst;

pub use aggregate::{aggregate_over, AggColumn, AggKind, Aggregate, Folded, GroupColumn, Parts};
pub use applyseek::{AppliedSeekFn, ApplySeek};
pub use builder::{Plan, PlanTopology};
pub use cell::{EvalCell, ResultRow};
pub use cellref::{CellRef, View};
pub use create::{Create, CreateEdgeSpec, CreateNodeSpec};
pub use delete::Delete;
pub use distinct::Distinct;
pub use eager::Eager;
pub use error::{map_write_error, TraverseError};
pub use exec::{check_control, value_limit, Caps, ExecCtx, OpId, Operator, SingleRow};
pub use frame::{cell_size, Frame};
pub use into::{BoundSet, ExpandInto, IntoTarget};
pub use materialize::MaterializeResults;
pub use ops::Expand;
pub use pipe::{Filter, Limit, Predicate, Project, ProjectFn, ScopeMark, Skip};
pub use preflight::{hydrate_reserved_rows_product, preflight_rows_extra_bytes_product};
pub use profile::{CollectProfile, NoProfile, ProfileSink};
pub use remove::{Remove, RemoveItemSpec};
pub use scan::{
    node_id_equal_to, AllNodesScan, IdCondition, IndexSeek, LabelRangeScan, LabelScan,
    NodeByIdSeek, NodesByIds, SeekCandidates, SeekOpenFn,
};
pub use setprop::{SetItemSpec, SetProp};
pub use shortestpath::ShortestPath;
pub use sort::{Sort, SortColumn};
pub use stored::{StoredCount, TotalFn};
pub use timed::Timed;
pub use unwind::{Admit, Admitted, ApplyUnwind, ItemFn, ListItem, UnwindExpr, UnwindSource};
pub use varlen::{VarLengthExpand, VarTarget};
pub use writefirst::{AfterWrites, WriteClause};

/// The test-only live-cursor counter and sample point.
#[cfg(any(test, feature = "control-test"))]
pub mod cursor_liveness {
    pub use crate::cursor::{
        live_cursors, sample_at_mutation, take_mutation_samples, LiveCursorGuard,
    };
}
