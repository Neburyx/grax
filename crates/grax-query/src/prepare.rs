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

use std::collections::{BTreeMap, BTreeSet, HashMap};

use grax_core::{Diagnostic, Value};
use grax_index::PropIndex;
use grax_storage::{QueryReadProduct, RefCatalog, StorageError, StoreGraphStats, WriteTxn};

use crate::ast::Expr;
use crate::bind::{
    bind_statement, BindError, BoundLabel, BoundPropKey, BoundRelType, BoundSetItem,
    BoundStatement, BoundWriteClause, Slot,
};
use crate::lexer::{lex, TokenKind};
use crate::logical::lower_statement;
use crate::optimize::{push_down_filters, select_seed_and_order_grouping};
use crate::physical::{lower_physical, PhysicalParsedStatement, PhysicalStatement};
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
    prepare(parsed, selected_read, None)
}

/// [`prepare_statement_with_product`] by a caller that holds the parameter values: they choose
/// between the indexes a pattern could be sought in. The plan holds parameter names, never values.
pub fn prepare_statement_with_values<R: QueryReadProduct>(
    parsed: &ParsedStatement,
    selected_read: &R,
    values: &HashMap<String, Value>,
) -> Result<PreparedStatement, PrepareError> {
    prepare(parsed, selected_read, Some(values))
}

fn prepare<R: QueryReadProduct>(
    parsed: &ParsedStatement,
    selected_read: &R,
    values: Option<&HashMap<String, Value>>,
) -> Result<PreparedStatement, PrepareError> {
    // All three accessors are built from the *one* selected view — this is the whole point of the
    // slice. `RefCatalog` reads the view's durable dictionary tables (snapshot-faithful, no shared
    // cache); `StoreGraphStats` and `PropIndex` already borrow the selected product.
    let catalog = RefCatalog::new(selected_read);
    let stats = StoreGraphStats::new(selected_read);
    let index = PropIndex::new(selected_read).with_values(values);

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
    let seeded =
        select_seed_and_order_grouping(pushed, &carried, &scopes, &stats, &catalog, &index)
            .map_err(PrepareError::Storage)?;
    let mut physical = lower_physical(seeded, &index);
    if !crate::execute::writes(&physical) {
        if let PhysicalStatement::Query(query) = &mut physical.statement {
            crate::node_grouping::mark(&mut query.segments, &scopes);
        }
    }

    Ok(PreparedStatement {
        physical,
        scopes,
        diagnostics,
    })
}

/// [`prepare_statement_with_product`] for a statement that executes in `write`: first
/// [`intern_names_matched_after_written`], then the preparation through `write`'s own view.
pub fn prepare_write_statement(
    parsed: &ParsedStatement,
    write: &WriteTxn<'_>,
) -> Result<PreparedStatement, PrepareError> {
    intern_names_matched_after_written(parsed, write, || None)?;
    prepare_statement_with_product(parsed, &write.local_read())
}

/// [`prepare_write_statement`] by a caller that holds the parameter values.
pub fn prepare_write_statement_with_values(
    parsed: &ParsedStatement,
    write: &WriteTxn<'_>,
    values: &HashMap<String, Value>,
) -> Result<PreparedStatement, PrepareError> {
    intern_names_matched_after_written(parsed, write, || None)?;
    prepare_statement_with_values(parsed, &write.local_read(), values)
}

/// Interns into `write` every label, relationship type and property key that one part of the
/// statement writes and a later part's pattern matches, so that binding the statement through
/// `write` afterwards resolves it. A pattern holding a name that is not interned is planned as
/// empty, which would hide from the later part what the earlier part wrote.
///
/// `unbound` is asked, only when there is a name to intern, for a parameter the caller has not
/// bound. If it names one, that name is returned and nothing is interned, so that the caller can
/// refuse the statement before it has changed the transaction.
///
/// Nothing is interned for any other statement. The names go with the transaction: they are kept
/// only if it commits. A statement prepared without this, or through a read view, keeps the empty
/// plan for such a part.
pub fn intern_names_matched_after_written(
    parsed: &ParsedStatement,
    write: &WriteTxn<'_>,
    unbound: impl FnOnce() -> Option<String>,
) -> Result<Option<String>, PrepareError> {
    let bound = {
        let local = write.local_read();
        bind_statement(parsed, &RefCatalog::new(&local)).map_err(PrepareError::Bind)?
    };
    let BoundStatement::Query(query) = &bound.statement else {
        return Ok(None);
    };
    let mut written = Names::default();
    let mut matched = Names::default();
    for segment in &query.segments {
        for node in &segment.pattern.nodes {
            matched.labels(&written.labels, &node.labels);
            matched.keys(&written.keys, &node.props);
        }
        for edge in &segment.pattern.edges {
            if let BoundRelType::Unknown(name) = &edge.rel_type {
                if written.types.contains(name.as_str()) {
                    matched.types.insert(name);
                }
            }
            matched.keys(&written.keys, &edge.props);
        }
        for clause in &segment.writes {
            written.add(clause);
        }
    }
    if matched.is_empty() {
        return Ok(None);
    }
    if let Some(name) = unbound() {
        return Ok(Some(name));
    }
    let storage = PrepareError::Storage;
    for name in matched.labels {
        write.intern_label(name).map_err(storage)?;
    }
    for name in matched.types {
        write.intern_reltype(name).map_err(storage)?;
    }
    for name in matched.keys {
        write.intern_propkey(name).map_err(storage)?;
    }
    Ok(None)
}

/// The first `$name` written in `src` that `params` does not bind.
pub fn first_unbound_parameter(src: &str, params: &HashMap<String, Value>) -> Option<String> {
    let tokens = lex(src).ok()?;
    tokens.into_iter().find_map(|token| match token.kind {
        TokenKind::Param(name) if !params.contains_key(&name) => Some(name),
        _ => None,
    })
}

/// Not-yet-interned names, by kind.
#[derive(Default)]
struct Names<'a> {
    labels: BTreeSet<&'a str>,
    types: BTreeSet<&'a str>,
    keys: BTreeSet<&'a str>,
}

impl<'a> Names<'a> {
    fn is_empty(&self) -> bool {
        self.labels.is_empty() && self.types.is_empty() && self.keys.is_empty()
    }

    fn labels(&mut self, among: &BTreeSet<&str>, labels: &'a [BoundLabel]) {
        for label in labels {
            if let BoundLabel::Unknown(name) = label {
                if among.contains(name.as_str()) {
                    self.labels.insert(name);
                }
            }
        }
    }

    fn keys(&mut self, among: &BTreeSet<&str>, props: &'a [(BoundPropKey, Expr)]) {
        for (key, _) in props {
            if let BoundPropKey::Unknown(name) = key {
                if among.contains(name.as_str()) {
                    self.keys.insert(name);
                }
            }
        }
    }

    fn write_label(&mut self, label: &'a BoundLabel) {
        if let BoundLabel::Unknown(name) = label {
            self.labels.insert(name);
        }
    }

    fn write_key(&mut self, key: &'a BoundPropKey) {
        if let BoundPropKey::Unknown(name) = key {
            self.keys.insert(name);
        }
    }

    /// The names `clause` interns when it runs.
    fn add(&mut self, clause: &'a BoundWriteClause) {
        match clause {
            BoundWriteClause::Create(create) => {
                for path in &create.patterns {
                    let nodes = std::iter::once(&path.start).chain(path.steps.iter().map(|s| &s.1));
                    for node in nodes {
                        node.labels.iter().for_each(|l| self.write_label(l));
                        node.props.iter().for_each(|(k, _)| self.write_key(k));
                    }
                    for (edge, _) in &path.steps {
                        if let BoundRelType::Unknown(name) = &edge.rel_type {
                            self.types.insert(name);
                        }
                        edge.props.iter().for_each(|(k, _)| self.write_key(k));
                    }
                }
            }
            BoundWriteClause::Set(set) => {
                for item in &set.items {
                    match item {
                        BoundSetItem::Property { key, .. } => self.write_key(key),
                        BoundSetItem::Label { labels, .. } => {
                            labels.iter().for_each(|l| self.write_label(l));
                        }
                        BoundSetItem::ReplaceProperties { props, .. }
                        | BoundSetItem::MergeProperties { props, .. } => {
                            props.iter().for_each(|(k, _)| self.write_key(k));
                        }
                    }
                }
            }
            BoundWriteClause::Remove(_) | BoundWriteClause::Delete(_) => {}
        }
    }
}
