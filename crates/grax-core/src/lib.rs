//! `grax-core` — foundational types shared by every Grax layer.
//!
//! Contains **no** storage/topology/index traits (ADR-023 — those live in the crate that
//! implements them). It provides: id newtypes, the stored [`Value`] type, the recursive
//! [`ResultCell`] result type, the three P0A comparison regimes, entity identity, the
//! [`resource`] memory governor, and shared error types.
#![forbid(unsafe_code)]

pub mod cancel;
pub mod capability;
pub mod cmp;
pub mod diagnostic;
pub mod edge;
pub mod error;
mod float_text;
pub mod ids;
pub mod outcome;
pub mod panic_relay;
pub mod resource;
pub mod resultcell;
pub mod serving;
pub mod value;
mod version;

pub use cancel::{CancelSubscription, CancelWaker, CancellationToken, Deadline, WaitOutcome};
pub use capability::{
    CapabilityEntry, CapabilityFormatError, CapabilityId, CapabilityMetadata, CapabilitySnapshot,
    MAX_CAPABILITY_ENTRIES, MAX_CAPABILITY_ID_BYTES, MAX_CAPABILITY_METADATA_ENTRIES,
    MAX_CAPABILITY_METADATA_KEY_BYTES, MAX_CAPABILITY_METADATA_VALUE_BYTES,
};
pub use diagnostic::{Diagnostic, DiagnosticIdentity, DiagnosticSeverity, DiagnosticSpan};
pub use edge::{Direction, EdgeRef};
pub use error::{CoreError, ErrorCode, ResourceLimit};
pub use float_text::append_float;
pub use ids::{CommitSeq, DatabaseId, EdgeId, LabelId, NodeId, PropKeyId, RelTypeId};
pub use outcome::{
    IndexJobState, PublicPlanArg, PublicPlanDocument, PublicPlanNode, PublicPlanProfile,
    StatementFailure, StatementOutcome, StatementSuccess,
};
pub use resource::{MemoryGovernor, MemoryOwner, Reservation};
pub use resultcell::{EdgeSnapshot, NodeSnapshot, PathSnapshot, PropMap, ResultCell, RowBatch};
pub use serving::{ActiveServiceClaim, ActiveServiceGuard};
pub use value::Value;
pub use version::version_line;

/// The stack of every thread of Grax's own that parses, binds, plans, runs or drops a statement.
/// The statement limits in `grax-query` are set so that the deepest accepted statement needs at
/// most half of it in a debug build.
pub const STATEMENT_THREAD_STACK_BYTES: usize = 8 * 1024 * 1024;
