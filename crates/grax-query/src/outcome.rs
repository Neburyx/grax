//! Phase 5 Slice 05d — pure, consuming conversions from the query/storage-owned result types
//! (`ResultSet`, `PlanDocument`, `ProfiledPlanDocument`, `DdlOutcome`) up to the transport-neutral
//! [`grax_core::StatementOutcome`] / [`grax_core::PublicPlanDocument`].
//!
//! These live in `grax-query` because it owns the source types and may depend *downward* on
//! `grax-core`. Every conversion is a pure move: it performs no execution, no transaction action, no
//! database/catalog lookup, no re-planning, no logging, and no allocation beyond reshaping the
//! already-owned vectors. Nothing here touches `Database`, a read product, or a transaction.

use grax_core::{
    IndexJobState, PublicPlanArg, PublicPlanDocument, PublicPlanNode, PublicPlanProfile,
    StatementOutcome,
};
use grax_storage::JobStatus;

use crate::ddl::DdlOutcome;
use crate::execute::ResultSet;
use crate::explain::{PlanArg, PlanDocument, PlanNode};
use crate::profile::{ProfiledNode, ProfiledPlanDocument};

// ---- tabular results: explicit, because a bare `ResultSet` cannot know its own lane ------------

/// Move a `ResultSet` into a read [`StatementOutcome::Rows`]. Explicit (not `From`) because a
/// `ResultSet` carries no lane marker — only the caller knows whether the read or write lane
/// produced it. Moves `columns`/`rows` with no clone (`ResultSet::rows` is already
/// `Vec<Vec<ResultCell>>`), and does no class inspection, execution, or transaction action.
pub fn result_set_into_rows_outcome(result: ResultSet) -> StatementOutcome {
    StatementOutcome::Rows {
        columns: result.columns,
        rows: result.rows,
    }
}

/// Move a `ResultSet` into a [`StatementOutcome::Write`] — the write-lane counterpart of
/// [`result_set_into_rows_outcome`] (a write query may still `RETURN` rows). Same pure move; the
/// only difference is the variant, which records the different execution/commit semantics.
pub fn result_set_into_write_outcome(result: ResultSet) -> StatementOutcome {
    StatementOutcome::Write {
        columns: result.columns,
        rows: result.rows,
    }
}

// ---- plan documents ----------------------------------------------------------------------------

fn plan_arg_to_public((name, value): PlanArg) -> PublicPlanArg {
    PublicPlanArg { name, value }
}

/// One EXPLAIN node → public node: move `name`/args/children, widen the `usize` id to `u64`
/// losslessly, and set `profile: None` (an unprofiled, plan-only node).
fn plan_node_to_public(node: PlanNode) -> PublicPlanNode {
    PublicPlanNode {
        id: node.id as u64,
        name: node.name,
        args: node.args.into_iter().map(plan_arg_to_public).collect(),
        children: node.children.into_iter().map(plan_node_to_public).collect(),
        profile: None,
    }
}

/// One PROFILE node → public node: same tree/argument rules, but every node carries a complete
/// `profile: Some({rows,work,time_coarse})` — including all-zero nodes, since zero work is still a
/// real observation and must not be collapsed to `None`.
fn profiled_node_to_public(node: ProfiledNode) -> PublicPlanNode {
    PublicPlanNode {
        id: node.id as u64,
        name: node.name,
        args: node.args.into_iter().map(plan_arg_to_public).collect(),
        children: node
            .children
            .into_iter()
            .map(profiled_node_to_public)
            .collect(),
        profile: Some(PublicPlanProfile {
            rows: node.rows,
            work: node.work,
            time_coarse: node.time_coarse,
        }),
    }
}

/// EXPLAIN plan → public document (unambiguous, so `From` is appropriate). The query-only `modifier`
/// is intentionally not carried into core: the outcome is already a plan, and node `profile` data
/// distinguishes the unprofiled/profiled shapes. Preserves segment and child order exactly.
impl From<PlanDocument> for PublicPlanDocument {
    fn from(doc: PlanDocument) -> Self {
        PublicPlanDocument {
            segments: doc.segments.into_iter().map(plan_node_to_public).collect(),
        }
    }
}

/// PROFILE plan → public document (unambiguous, so `From`). Same order-preserving rules as the
/// EXPLAIN conversion, but every node gets `profile: Some(..)`.
impl From<ProfiledPlanDocument> for PublicPlanDocument {
    fn from(doc: ProfiledPlanDocument) -> Self {
        PublicPlanDocument {
            segments: doc
                .segments
                .into_iter()
                .map(profiled_node_to_public)
                .collect(),
        }
    }
}

// ---- DDL result --------------------------------------------------------------------------------

/// Storage `JobStatus` → core [`IndexJobState`], matched exhaustively with no wildcard so a future
/// storage state fails to compile until it is consciously mapped.
///
/// Re-exported at the crate root (Phase 5 Slice 18.1, decision D6) so the server's admin
/// job-status projection converts a `grax_storage::JobStatus` into the core-owned
/// [`grax_core::IndexJobState`] through THIS single authoritative mapping — never a second, drifting
/// copy in `grax-server`.
pub fn job_state_to_public(status: JobStatus) -> IndexJobState {
    match status {
        JobStatus::Building => IndexJobState::Building,
        JobStatus::Online => IndexJobState::Online,
        JobStatus::Failed => IndexJobState::Failed,
        JobStatus::Cancelled => IndexJobState::Cancelled,
        JobStatus::Dropping => IndexJobState::Dropping,
        JobStatus::Removed => IndexJobState::Removed,
    }
}

/// Query `DdlOutcome` → [`StatementOutcome::Ddl`] (unambiguous, so `From`). Takes only the four
/// public fields from the already-committed record the query DDL result owns; it deliberately
/// ignores `JobRecord`'s `kind`/`label`/`prop`/`progress`/`error` (job polling and error
/// sanitization are separate concerns) and performs no follow-up database read.
impl From<DdlOutcome> for StatementOutcome {
    fn from(outcome: DdlOutcome) -> Self {
        StatementOutcome::Ddl {
            job_id: outcome.job_id.get(),
            index_id: outcome.job.index_id.get(),
            generation: outcome.job.generation.get(),
            state: job_state_to_public(outcome.job.status),
        }
    }
}

#[cfg(test)]
mod phase5_tests {
    use super::*;

    /// The exhaustive `JobStatus → IndexJobState` mapping (decision D6). Pinned so a future storage
    /// state change is caught here, and so the server admin path can rely on this single conversion.
    #[test]
    fn job_status_to_index_job_state_is_exhaustive_and_pinned() {
        assert_eq!(
            job_state_to_public(JobStatus::Building),
            IndexJobState::Building
        );
        assert_eq!(
            job_state_to_public(JobStatus::Online),
            IndexJobState::Online
        );
        assert_eq!(
            job_state_to_public(JobStatus::Failed),
            IndexJobState::Failed
        );
        assert_eq!(
            job_state_to_public(JobStatus::Cancelled),
            IndexJobState::Cancelled
        );
        assert_eq!(
            job_state_to_public(JobStatus::Dropping),
            IndexJobState::Dropping
        );
        assert_eq!(
            job_state_to_public(JobStatus::Removed),
            IndexJobState::Removed
        );
    }
}
