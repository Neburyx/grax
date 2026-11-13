//! Phase 5 Slice 05d — the one transport-neutral, fully owned public statement-result model.
//!
//! [`StatementOutcome`] is what later embedded and wire surfaces consume; every query/storage
//! implementation type stays *below* this boundary. It is `grax-core`-owned, uses only `std` plus
//! existing core types, and depends on no other Grax crate: no `grax-storage`/`grax-query` type, no
//! read-product/`ReadTxn`/`WriteTxn`/`JobRecord`/storage id wrapper, no borrow/guard/cursor/iterator/
//! trait object, and no non-`'static` lifetime appears here.
//!
//! This slice defines *data shapes only*. Nothing here executes a statement, commits, classifies an
//! error, or serializes a response — deliberately **no** serde/wire derives (ADR-039/047 require an
//! explicit versioned wire mapping later; serializing this in-process layout now would prematurely
//! freeze it as the wire contract).

use crate::{ErrorCode, ResultCell};
use std::time::Duration;

/// The public result of running one statement. Four variants for the four execution shapes.
///
/// `Rows` and `Write` carry the *same* owned tabular payload — a write query may end in `RETURN` —
/// and differ only in which lane/commit discipline produced them. Values are [`ResultCell`] directly;
/// no `Value`/`EvalCell`/`ResultRow`/borrowed row/cursor/entity handle leaks in. There is
/// deliberately **no** `rows_affected`/mutation-count/`committed`/timing field: the executor yields
/// rows, not authoritative mutation statistics, so inventing one would be a false contract.
///
/// Only `Clone`/`Debug` are derived: `Rows`/`Write` embed [`ResultCell`], which offers semantic
/// comparison (`total_cmp`/`pred_eq`) rather than `PartialEq`, so a derived `Eq`/`Hash` would be
/// dishonest. (The plan/state types below, which contain no `ResultCell`, derive the full set.)
#[derive(Clone, Debug)]
pub enum StatementOutcome {
    /// A read query's tabular result.
    Rows {
        columns: Vec<String>,
        rows: Vec<Vec<ResultCell>>,
    },
    /// An `EXPLAIN`/`PROFILE` plan document (profiled iff its nodes carry `profile: Some(..)`).
    Plan { plan: PublicPlanDocument },
    /// A write query's tabular result (a write may still `RETURN` rows).
    Write {
        columns: Vec<String>,
        rows: Vec<Vec<ResultCell>>,
    },
    /// The asynchronous index-DDL registration response (`phase-5-apis.md`): the just-committed job
    /// identity/state as plain `u32`s + a core lifecycle enum, severed from storage wrapper types.
    Ddl {
        job_id: u32,
        index_id: u32,
        generation: u32,
        state: IndexJobState,
    },
}

/// The public result of a **successful** statement, pairing the existing [`StatementOutcome`] with
/// the engine-produced, orthogonal diagnostics collection (Core-P6B R05). `diagnostics` is never
/// mutation statistics and never an error signal — a failed/cancelled/deadline-expired/disconnected/
/// outcome-unknown result is represented solely by [`StatementFailure`] and never reaches this type
/// at all. Empty when no diagnostic applies.
#[derive(Clone, Debug)]
pub struct StatementSuccess {
    pub outcome: StatementOutcome,
    pub diagnostics: Vec<crate::diagnostic::Diagnostic>,
}

/// A transport-neutral, fully owned public statement failure (Phase 5 Slice 05f1). It lives beside
/// [`StatementOutcome`]/[`PublicPlanDocument`] and owns only stable core types: no raw source error,
/// `Display` text, query source, parameter value, path, backtrace, transaction, guard, borrow, or
/// transport status ever crosses into this value. Sanitized text always comes from
/// [`StatementFailure::public_message`], which delegates directly to `code.public_message()`; there
/// is deliberately no second, independently mutable message field that could drift from the code.
///
/// `partial_plan: None` covers every parse/bind/acquisition/ordinary execution/commit failure and a
/// `ProfileOutcome::Failed` that never compiled a plan at all. `partial_plan: Some(plan)` is reserved
/// for ADR-064's `ProfileOutcome::Partial`: a `PROFILE` that collected real, already-annotated
/// counters before execution failed. It is never a success outcome by itself.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct StatementFailure {
    pub code: ErrorCode,
    pub partial_plan: Option<PublicPlanDocument>,
}

impl StatementFailure {
    /// An ordinary failure: no plan was collected (or none exists to report).
    pub const fn new(code: ErrorCode) -> Self {
        StatementFailure {
            code,
            partial_plan: None,
        }
    }

    /// ADR-064's partial-`PROFILE` failure: `plan` is the real, already-collected annotated plan.
    pub fn with_partial_plan(code: ErrorCode, plan: PublicPlanDocument) -> Self {
        StatementFailure {
            code,
            partial_plan: Some(plan),
        }
    }

    /// The sanitized, allowlisted public message for `self.code` — never a second stored field that
    /// could drift from it.
    pub const fn public_message(&self) -> &'static str {
        self.code.public_message()
    }
}

/// The public lifecycle state of an index-DDL job — the accepted durable states, core-owned with no
/// storage dependency. It has **no** `Unknown` fallback on purpose: the query-layer conversion from
/// storage `JobStatus` matches it exhaustively, so adding a future storage state forces a conscious
/// update here rather than silently collapsing to a catch-all.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum IndexJobState {
    Building,
    Online,
    Failed,
    Cancelled,
    Dropping,
    Removed,
}

/// An owned, ordered, multi-segment plan document (the `EXPLAIN`/`PROFILE` shape). `segments`
/// preserves the existing ordering; there is no synthetic root.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct PublicPlanDocument {
    pub segments: Vec<PublicPlanNode>,
}

/// One plan-tree node. `id` is `u64` (not platform `usize`), so the public shape is width-stable
/// across targets. `profile` is a single optional block: `None` = an unprofiled/EXPLAIN node,
/// `Some` = one complete `{rows,work,time_coarse}` triple — kept atomic so a node can never hold an
/// internally inconsistent partial-metrics state.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct PublicPlanNode {
    pub id: u64,
    pub name: String,
    pub args: Vec<PublicPlanArg>,
    pub children: Vec<PublicPlanNode>,
    pub profile: Option<PublicPlanProfile>,
}

/// One ordered, named plan argument — an owned public struct rather than the query crate's
/// `(String, String)` alias.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct PublicPlanArg {
    pub name: String,
    pub value: String,
}

/// A complete per-node profile observation. `time_coarse` is an owned, runtime-neutral in-process
/// [`Duration`]; this slice does not decide its future wire encoding or round it to a transport unit.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct PublicPlanProfile {
    pub rows: u64,
    pub work: u64,
    pub time_coarse: Duration,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::diagnostic::{Diagnostic, DiagnosticIdentity, DiagnosticSpan};

    #[test]
    fn statement_success_carries_one_outcome_and_ordered_diagnostics() {
        let first = Diagnostic::new(
            DiagnosticIdentity::UnboundCreateNode,
            DiagnosticSpan::new(0, 1),
        );
        let second = Diagnostic::new(
            DiagnosticIdentity::UnboundCreateNode,
            DiagnosticSpan::new(2, 3),
        );
        let success = StatementSuccess {
            outcome: StatementOutcome::Write {
                columns: vec!["a".to_string()],
                rows: vec![],
            },
            diagnostics: vec![first.clone(), second.clone()],
        };
        match &success.outcome {
            StatementOutcome::Write { columns, .. } => assert_eq!(columns, &["a".to_string()]),
            other => panic!("expected Write, got {other:?}"),
        }
        assert_eq!(success.diagnostics, vec![first, second]);
    }

    #[test]
    fn statement_success_diagnostics_may_be_empty() {
        let success = StatementSuccess {
            outcome: StatementOutcome::Write {
                columns: vec![],
                rows: vec![],
            },
            diagnostics: vec![],
        };
        assert!(success.diagnostics.is_empty());
    }
}
