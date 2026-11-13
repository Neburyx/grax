//! Phase 5 Slice 05b — the canonical preparation entrypoint that composes the existing pure
//! pipeline (bind → logical lowering → filter pushdown → seed/order selection → physical lowering)
//! over **one** caller-selected read product.
//!
//! The stages themselves already existed and were correct; what did not exist was a single place
//! that runs them all against one view. Callers previously assembled them by hand, binding through
//! `Database::catalog()` (a fresh view) and planning through a separate `Database::snapshot_read()` (a
//! second view) — two acquisitions a concurrent writer could commit between, so binding and planning
//! could observe states that never coexisted in one MVCC snapshot (ADR-068 requires planning to be a
//! pure function of one `(bound AST, catalog snapshot, stats snapshot)`). [`prepare_statement`]
//! closes that by constructing the catalog, [`StoreGraphStats`], and `PropIndex` from the *same*
//! borrowed view.
//!
//! Preparation is snapshot-faithful and side-effect-free: it never parses, opens/closes a
//! transaction, executes, commits, rolls back, or mutates the selected write transaction. The
//! caller owns the transaction and its lifetime; preparation only borrows its view long enough to
//! produce an owned [`PreparedStatement`] that retains no view/transaction/catalog/snapshot borrow.

use std::collections::{BTreeMap, BTreeSet};

use grax_core::Diagnostic;
use grax_index::PropIndex;
use grax_storage::{QueryReadProduct, RefCatalog, StorageError, StoreGraphStats};

use crate::bind::{bind_statement, BindError, BoundStatement, Slot};
use crate::logical::lower_statement;
use crate::optimize::{push_down_filters, select_seed_and_order};
use crate::physical::{lower_physical, PhysicalParsedStatement};
use crate::statement::ParsedStatement;

/// A failure while preparing an already-parsed statement over a selected view.
///
/// Bind failures are kept **separate** from planning/storage failures so each family maps to its own
/// stable public code — the owner-local, exhaustive `ErrorCode` mapping is supplied by
/// [`PrepareError::code`] (Phase 5 Slice 05e3d).
#[derive(Debug, thiserror::Error)]
pub enum PrepareError {
    /// Binding the parsed statement against the selected view's catalog failed (an undefined
    /// variable, a disconnected pattern, an unknown function, …; see [`BindError`]). A [`BindError`]
    /// may itself wrap a storage read failure, which is intentionally *not* flattened into
    /// [`PrepareError::Storage`]: it originated in the bind stage.
    #[error("bind failed: {0}")]
    Bind(#[source] BindError),
    /// A storage read during seed/order selection failed (`GraphStats`/index-state reads through the
    /// selected view). Planning is otherwise infallible, so this is the only planning failure mode.
    #[error("planning storage read failed: {0}")]
    Storage(#[source] StorageError),
}

impl PrepareError {
    /// Phase 5 Slice 05e3d: exhaustive, no wildcard. Both arms delegate to their typed source's own
    /// classification rather than duplicating a lower mapping here.
    pub const fn code(&self) -> grax_core::ErrorCode {
        match self {
            PrepareError::Bind(source) => source.code(),
            PrepareError::Storage(source) => source.code(),
        }
    }
}

/// The owned output of [`prepare_statement`]: the physical statement plus each segment's `scope`
/// map, in [`crate::PhysicalQuery::segments`] order — exactly the two inputs execution consumes
/// (`execute`/`execute_write` take `&PhysicalParsedStatement` + `&[BTreeMap<String, Slot>]`).
///
/// It holds **no** read product, transaction reference, catalog wrapper, snapshot lease, or storage
/// guard — every field is fully owned (`PhysicalParsedStatement` keeps ids/`Expr` trees by value,
/// `scopes` is owned), so a prepared value outlives the transaction it was prepared against and is
/// `Send + 'static`.
#[derive(Clone, Debug)]
pub struct PreparedStatement {
    /// The lowered physical plan (or DDL statement, which has no operator tree).
    pub physical: PhysicalParsedStatement,
    /// One `name → Slot` scope per query segment, empty for a DDL statement (which has no segments).
    pub scopes: Vec<BTreeMap<String, Slot>>,
    /// Core-P6B R05: the bound statement's success-diagnostic collection, preserved rather than
    /// recomputed — preparation never re-derives the binder's decision.
    pub diagnostics: Vec<Diagnostic>,
}

/// Prepare an already-parsed statement against one caller-selected read product, running the whole
/// bind → plan pipeline with every catalog, graph-statistics, and property-index decision reading
/// through **that single view** (a counted `ReadTxn` snapshot, or the current `WriteTxn`'s own-view
/// including its uncommitted dictionary/index state).
///
/// Input is an already-parsed [`ParsedStatement`], never source text — this function does not parse.
/// The only storage-selection input is the borrowed view — it does not accept a `Database` and opens
/// no transaction or hidden second snapshot. Stage order is the established one (bind → logical
/// lowering → filter pushdown → seed/order selection → physical lowering); each segment's `scope`
/// and `carried` set is derived once from the bound statement, preserving the exact segment ordering
/// filter pushdown and seed selection require.
pub fn prepare_statement<R: QueryReadProduct>(
    parsed: &ParsedStatement,
    selected_view: &R,
) -> Result<PreparedStatement, PrepareError> {
    prepare_statement_with_product(parsed, selected_view)
}

/// Product-specific preparation core. Every accessor borrows `selected_read`; none can open or
/// substitute another transaction.
pub fn prepare_statement_with_product<R: QueryReadProduct>(
    parsed: &ParsedStatement,
    selected_read: &R,
) -> Result<PreparedStatement, PrepareError> {
    // All three accessors are built from the *one* selected view — this is the whole point of the
    // slice. `RefCatalog` reads the view's durable dictionary tables (snapshot-faithful, no shared
    // cache); `StoreGraphStats` and `PropIndex` already borrow the selected product.
    let catalog = RefCatalog::new(selected_read);
    let stats = StoreGraphStats::new(selected_read);
    let index = PropIndex::new(selected_read);

    let bound = bind_statement(parsed, &catalog).map_err(PrepareError::Bind)?;
    let diagnostics = bound.diagnostics.clone();
    let logical = lower_statement(&bound);

    // Each segment's binder-derived `scope`/`carried`, in `segments` order — the one piece of bind
    // output the plan tree itself doesn't carry that pushdown (`scopes`) and seed selection
    // (`carried`) need. A DDL statement has no segments, so both are empty and the two rules no-op.
    let segments: &[crate::bind::BoundSegment] = match &bound.statement {
        BoundStatement::Query(q) => &q.segments,
        BoundStatement::CreateIndex(_) | BoundStatement::DropIndex(_) => &[],
    };
    let (scopes, carried): (Vec<BTreeMap<String, Slot>>, Vec<BTreeSet<Slot>>) = segments
        .iter()
        .map(|s| (s.scope.clone(), s.carried.clone()))
        .unzip();

    let pushed = push_down_filters(logical, &scopes);
    let seeded = select_seed_and_order(pushed, &carried, &stats, &catalog, &index)
        .map_err(PrepareError::Storage)?;
    let physical = lower_physical(seeded, &index);

    Ok(PreparedStatement {
        physical,
        scopes,
        diagnostics,
    })
}
