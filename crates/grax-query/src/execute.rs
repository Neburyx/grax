//! The read-executor spine. Compiles an already-lowered
//! [`PhysicalParsedStatement`] into the P2 `grax_traverse` pull-operator tree and
//! drives it to a [`ResultSet`].
//!
//! **What this slice covers:** the read path — `AllNodesScan`/`LabelScan`/`IndexSeekScan` seeds (the
//! last over [`grax_index::prop_seek`] + a residual filter for what the seek does not prove), `Expand`/`ExpandInto`/
//! `VarLengthExpand` (including ADR-067 bound-set closure), residual property/label filters and
//! `WHERE` as [`grax_traverse::Filter`] keep-closures over the [`crate::eval`] evaluator, `SKIP`/
//! `LIMIT`, non-aggregate/non-`DISTINCT` `RETURN`/`WITH` projection, the multi-segment `WITH`-fold
//! (ADR-066: an apply-per-row expressed as **pipeline chaining** — segment *N*'s output stream is
//! plugged in as the base of segment *N+1*'s pattern, since a carried anchor produces no scan of its
//! own), and terminal `MaterializeResults` hydration with `Catalog` id→name de-interning.
//!
//! **Deferred, surfaced as [`ExecError::Unsupported`] rather than silently mis-executed:** the
//! pipeline breakers `Aggregate`/`OrderBy`/`DISTINCT` (slice 14), write clauses (slice 15), DDL
//! (slice 16), and per-hop edge-property filters on a variable-length relationship (needs operator
//! support the P2 `VarLengthExpand` does not expose). `PROFILE`'s execute-and-annotate path (slice
//! 17) is [`crate::execute_profile`], below.

use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::num::NonZeroUsize;
use std::ops::{Bound, RangeInclusive};
use std::rc::Rc;
use std::sync::Arc;
use std::time::Instant;

use grax_core::cmp::{self, Trilean};
use grax_core::{
    CancellationToken, DatabaseId, Deadline, LabelId, MemoryGovernor, MemoryOwner, NodeId,
    PropKeyId, RelTypeId, Reservation, ResourceLimit, Value,
};
#[cfg(test)]
use grax_index::prepare_prop_seek;
use grax_index::{
    prepare_encoded_eq_seek, prepare_selected_prop_seek, selected_index_status, IndexKey,
    Predicate, PrepareOutcome, PreparedPropSeek, PropSeek, RangeBound, SelectedIndex,
    SelectedIndexStatus,
};
use grax_storage::{
    Catalog, IndexReadProduct, LocalRead, LocalTraversalReadProduct, QueryReadProduct, RangeTally,
    RefCatalog, SnapshotRead, TopologyReadProduct, WriteTxn,
};
use grax_topology::{StoreProductTopology, Topology};
use grax_traverse::{
    map_write_error, AfterWrites, AggColumn, AggKind, Aggregate, AllNodesScan, AppliedSeekFn,
    ApplySeek, ApplyUnwind, BoundSet, Caps, CollectProfile, Create, CreateEdgeSpec, CreateNodeSpec,
    Delete, Distinct, Eager, ExecCtx, Expand, ExpandInto, Filter, Frame, GroupColumn, IndexSeek,
    IntoTarget, ItemFn, LabelRangeScan, LabelScan, Limit, ListItem, MaterializeResults, NoProfile,
    NodeByIdSeek, NodesByIds, OpId, Operator, Parts, Predicate as KeepFn, ProfileSink, Project,
    ProjectFn, Remove, RemoveItemSpec, ResultRow, ScopeMark, SeekCandidates, SeekOpenFn,
    SetItemSpec, SetProp, SingleRow, Skip, Sort, SortColumn, StoredCount, Timed, TotalFn,
    TraverseError, UnwindExpr, UnwindSource, VarLengthExpand, VarTarget, WriteClause,
};

use crate::ast::{case_parts, Expr, ExprKind};
use crate::bind::{
    BoundCreateClause, BoundCreateNode, BoundDeleteClause, BoundLabel, BoundPropKey, BoundRelType,
    BoundRemoveClause, BoundRemoveItem, BoundSetClause, BoundSetItem, BoundValueAnchorSource,
    NodeBinding, Slot,
};
use crate::eval::{
    eval, eval_predicate, held_value, prop_matches, property_of, read_edge_prop, read_node_prop,
    Control, EvalCtx, InSets, ParameterSets, ValueLimits,
};
use crate::explain::render_plan_with_caps;
use crate::idlookup::IdSource;
use crate::label_bitmap::LabelBitmaps;
use crate::logical::AggregateItem;
use crate::node_grouping::checked_labels;
use crate::optimize::{
    can_equal, list_source, match_pushed_in, Items, ListSource, SeekAtom, SeekSource, ValueSource,
};
use crate::optimize::{
    match_pushed_equality, match_pushed_prefix, match_pushed_range, value_source_candidate,
    Candidate, RangeAtomKind,
};
use crate::parallel::{self, QueryThreads, SplitBy, Threads};
use crate::pattern::Direction as PatternDirection;
use crate::physical::{
    PhysicalCloseTarget, PhysicalOp, PhysicalParsedStatement, PhysicalPlan, PhysicalStatement,
    PhysicalVarTarget,
};
use crate::profile::{annotate, ProfileOutcome};
use crate::querylog::{log_query, log_split_query, QueryLogCtx};
use crate::statement::{OrderItem, ReturnItem};
use crate::statement_catalog::StatementCatalog;
use crate::stored_count::{skipped_operators, stored_total, Total};

/// The tabular result of a read query: one column name per `RETURN` item, plus the produced rows
/// (owned, snapshot-free [`grax_core::ResultCell`]s — `Send + 'static`, from `MaterializeResults`).
#[derive(Debug)]
pub struct ResultSet {
    pub columns: Vec<String>,
    pub rows: Vec<ResultRow>,
}

/// The single-method delivery boundary Slice 06c introduces between the read/write executor and its
/// caller (ADR-033: only [`MaterializeResults`]'s output crosses this boundary). `drive_into_sink`
/// drives the compiled operator tree through [`MaterializeResults::into_batch`] (the Slice 06b
/// reserve-before-hydrate path) and calls [`ExecSink::accept_rows`] **exactly once** on success,
/// handing over the produced columns and the owned, `Send + 'static` [`grax_core::RowBatch`] (which
/// retains its own `MemoryOwner::OutputChannel` charge until the sink drops or consumes it). On any
/// failure the driver returns `Err` and never calls `accept_rows`, so a sink observes a batch iff the
/// whole statement succeeded. The fluent P2 traversal path delivers through this same boundary via
/// [`drive_plan_into_sink`] (Phase 5 Slice 07c), so the compiled and fluent drivers converge on one
/// exactly-once, only-on-success contract.
///
/// `pub`, not `pub(crate)`, deliberately: it appears in the bound of the public [`execute_into_sink`]
/// (`sink: &mut impl ExecSink`), so a `pub(crate)` trait there would be a private-in-public leak
/// (`private_bounds` under `-D warnings`); and an external integration test / future out-of-crate
/// caller must be able to `impl ExecSink` for its own capturing type at all. Its one method's
/// parameter types (`Vec<String>`, [`grax_core::RowBatch`]) are already public, so promoting the
/// trait leaks nothing new.
pub trait ExecSink {
    /// Accept the sole [`grax_core::RowBatch`] a successful read/write execution produces, together
    /// with its column names — called at most once per [`execute_into_sink`]/`drive_into_sink`
    /// call, and only on success.
    fn accept_rows(&mut self, columns: Vec<String>, batch: grax_core::RowBatch);
}

/// The multi-batch delivery contract for streaming/chunked read-materialization (Phase 5 Slice 08a)
/// — the analog of the single-batch, exactly-once [`ExecSink`]. [`ChunkSink::columns`] is called
/// **exactly once**, before any [`ChunkSink::batch`]; `batch` is then called **0 or more** times
/// (once per non-empty chunk), each handing over an owned, `Send + 'static` [`grax_core::RowBatch`]
/// that retains its own `MemoryOwner::OutputChannel` charge until the sink drops or consumes it. An
/// empty result delivers `columns` once and **zero** batches.
///
/// **Not a fork of the hydration engine.** A `ChunkSink` implementor and an [`ExecSink`] sit atop the
/// *same* [`MaterializeResults`] reserve-before-hydrate core (the shared
/// `reserve_and_collect_current_row` + `hydrate_reserved_rows` primitives) — one engine, two delivery
/// shapes. `ExecSink` receives one terminal batch from [`MaterializeResults::into_batch`]; a
/// `ChunkSink` receives N bounded batches from [`MaterializeResults::drive_chunked`]. The only
/// legitimate differences are the batching strategy and the delivery shape, never a second
/// execution/hydration path (see `drive_chunked`'s doc for why they cannot be one function without a
/// forbidden mode flag).
///
/// `pub` for the same reason [`ExecSink`] is: it appears in the bound of the public
/// [`execute_chunked_into_sink`] (`sink: &mut impl ChunkSink`), so a `pub(crate)` trait there would be
/// a private-in-public leak under `-D warnings`; and both its methods' parameter types (`Vec<String>`,
/// [`grax_core::RowBatch`]) are already public, so promoting it leaks nothing new.
pub trait ChunkSink {
    /// The result columns, delivered **exactly once** before any [`ChunkSink::batch`].
    fn columns(&mut self, columns: Vec<String>);
    /// One bounded [`grax_core::RowBatch`] (≤ the caller's `batch_rows`), delivered **0+ times** after
    /// [`ChunkSink::columns`]. An empty result delivers zero batches (see
    /// [`MaterializeResults::drive_chunked`]).
    fn batch(&mut self, batch: grax_core::RowBatch);
}

/// The stable message behind [`ExecError::Unsupported`] when a DDL statement reaches a non-DDL,
/// `WriteTxn`-less entrypoint — [`compile_query`]'s own `write.is_none()` arm below, and (Phase 5
/// Slice 05f3) `crate::dispatch::execute_dispatched_statement`'s `PROFILE`-wrapped-DDL lane, which
/// has no `WriteTxn`/topology to compile through at all (dispatch already released DDL's temporary
/// read snapshot before returning) and so cannot call [`compile_query`] to produce this error itself.
/// Centralized so both call sites report byte-identical text/code — preserving the accepted
/// `profile_on_ddl_is_failed` contract — rather than two independently maintained string literals.
pub(crate) const DDL_VIA_NON_DDL_ENTRYPOINT: &str = "DDL must be executed via execute_ddl";

/// A read-execution failure.
#[derive(Debug, thiserror::Error)]
pub enum ExecError {
    /// A `$name` referenced by the statement has no binding in the supplied parameter map (the
    /// binder deferred this check to execution).
    #[error("unknown parameter ${0}")]
    UnknownParameter(String),
    /// `SKIP`/`LIMIT` did not evaluate to a non-negative integer constant.
    #[error("SKIP/LIMIT must be a non-negative integer, got {0:?}")]
    InvalidSkipLimit(Value),
    /// A plan shape a later slice owns (see this module's top doc).
    #[error("unsupported in this slice: {0}")]
    Unsupported(&'static str),
    /// A `MATCH` looks a node up by a value from `UNWIND` or `WITH`, and no online index serves it.
    #[error(
        "MATCH on a value from UNWIND or WITH needs an online index on {0}: create it with \
         CREATE INDEX ON and wait until it is online"
    )]
    MissingIndex(String),
    /// A sort key is written as an item, reads a variable renamed onto a name, and takes a
    /// property, label or function result from a name that a computed item of the same clause hides
    /// (`b AS a, a.k AS b ... ORDER BY b.k + a.k`), so neither the old nor the new names fit it.
    #[error(
        "ORDER BY mixes old and new names and reads '{0}', which this clause gives a computed \
         value: give that item another alias"
    )]
    HiddenSortName(String),
    /// `CREATE INDEX`/`DROP INDEX` was attempted through a `WriteTxn`-mediated entrypoint
    /// (`execute_write`/`execute_write_and_commit`) instead of [`crate::execute_ddl`]. V1
    /// index DDL is auto-commit only —
    /// `grax_storage::Database::create_index`/`drop_index` manage their own commit and
    /// have no `WriteTxn`-scoped counterpart, so DDL can never legitimately arrive with a
    /// live `WriteTxn` in play, whether that `WriteTxn` is backing one auto-commit-style
    /// statement or several explicitly-batched ones — either way the caller should have
    /// used `execute_ddl` instead.
    #[error("index DDL requires auto-commit (no WriteTxn); use execute_ddl")]
    DdlRequiresAutoCommit,
    #[error(transparent)]
    Traverse(#[from] TraverseError),
    #[error(transparent)]
    Storage(#[from] grax_storage::StorageError),
    #[error(transparent)]
    Index(#[from] grax_index::IndexError),
}

impl ExecError {
    /// Phase 5 Slice 05e3f: exhaustive, no wildcard. Typed-source arms delegate to their source's
    /// own classification rather than duplicating a lower mapping here.
    pub const fn code(&self) -> grax_core::ErrorCode {
        match self {
            ExecError::UnknownParameter(_) => grax_core::ErrorCode::UnknownParameter,
            ExecError::InvalidSkipLimit(_) => grax_core::ErrorCode::InvalidArgument,
            ExecError::Unsupported(_)
            | ExecError::MissingIndex(_)
            | ExecError::HiddenSortName(_) => grax_core::ErrorCode::UnsupportedStatement,
            ExecError::DdlRequiresAutoCommit => grax_core::ErrorCode::DdlRequiresAutoCommit,
            ExecError::Traverse(source) => source.code(),
            ExecError::Storage(source) => source.code(),
            ExecError::Index(source) => source.code(),
        }
    }
}

/// One post-operator residual check (ADR-050): everything the physical operator recorded as still
/// needing verification on the row it just produced. All checks on a row must pass (`Trilean::True`)
/// for the row to survive — `False`/`Unknown` both drop it (Cypher `WHERE` keeps only `true`).
enum Check {
    /// The node bound in `slot` must carry `label`.
    Label { slot: usize, label: LabelId },
    /// `node(slot).prop = value` (inline pattern property on a node).
    NodeProp {
        slot: usize,
        prop: PropKeyId,
        value: Expr,
    },
    /// `edge(slot).prop = value` (inline pattern property on a relationship, ADR-059 residual).
    EdgeProp {
        slot: usize,
        prop: PropKeyId,
        value: Expr,
    },
    /// A pushed-down `WHERE` conjunct (self-contained — references its variables by name).
    Where { expr: Expr },
    /// A `Where` conjunct that only tests the label of the node in `slot`, the label's id already
    /// looked up. `expr` answers for anything else the slot holds.
    WhereLabel {
        slot: usize,
        label: LabelId,
        expr: Expr,
    },
    /// A statically-unsatisfiable check (an un-interned inline property key). Unreachable in
    /// practice — `has_unknown_name` short-circuits such a pattern to `EmptyScan` before lowering —
    /// but kept total: this simply drops every row rather than assuming the short-circuit fired.
    Never,
}

/// Converts a [`grax_index::IndexError`] into a [`TraverseError`]: in `ApplySeek`'s per-row
/// closure, in the driving [`IndexSeek`]'s open and reads, and for the errors of `build_set`'s
/// iterator (its open uses `?` directly). An `Operator::next()` body can only return
/// `TraverseError`, a type `grax-traverse` owns and which must never gain a dependency on
/// `grax-index`. `IndexError::Storage` converts losslessly via the identical `StorageError` both
/// error types already wrap.
/// `IndexError::Encoding` (a corrupted on-disk index — effectively unreachable in correct operation)
/// reuses `TraverseError::Dangling`'s own already-documented "impossible invariant, classify as
/// `InternalError`" bucket rather than inventing a new variant (and a new cross-layer dependency)
/// just to preserve the narrower `IndexEncodingError` code for a path that should never fire.
fn index_error_to_traverse(e: grax_index::IndexError) -> TraverseError {
    match e {
        grax_index::IndexError::Storage(s) => TraverseError::Storage(s),
        grax_index::IndexError::Encoding(_) => TraverseError::Dangling("index"),
    }
}

fn correlated_value<R: QueryReadProduct>(
    source: &BoundValueAnchorSource,
    frame: &Frame,
    view: &R,
    catalog: &dyn Catalog,
    db: DatabaseId,
    writing: bool,
) -> Result<Option<Value>, TraverseError> {
    let value = match source {
        BoundValueAnchorSource::OtherSlot(slot) => match frame.get(slot.0) {
            grax_traverse::EvalCell::Value(value) => Some(value.clone()),
            _ => None,
        },
        BoundValueAnchorSource::OtherField { slot, field } => {
            match property_of(frame.get(slot.0), field, view, catalog, db, writing)? {
                grax_traverse::EvalCell::Value(value) => Some(value),
                _ => None,
            }
        }
        BoundValueAnchorSource::NodeProperty { slot, property } => {
            let cell = frame.get(slot.0);
            let grax_traverse::EvalCell::NodeRef(node) = cell else {
                return Ok(None);
            };
            match property {
                BoundPropKey::Known(property) => view
                    .node_property(*node, *property)?
                    .ok_or(TraverseError::DanglingNode(*node))?,
                BoundPropKey::Unknown(name) => {
                    match property_of(cell, name, view, catalog, db, writing)? {
                        grax_traverse::EvalCell::Value(value) => Some(value),
                        _ => None,
                    }
                }
            }
        }
    };
    Ok(value.filter(|value| !matches!(value, Value::Null)))
}

fn correlated_equality_value<R: QueryReadProduct>(
    sources: &[BoundValueAnchorSource],
    frame: &Frame,
    view: &R,
    catalog: &dyn Catalog,
    db: DatabaseId,
    writing: bool,
) -> Result<Option<Value>, TraverseError> {
    let mut equality = None;
    for source in sources {
        let Some(value) = correlated_value(source, frame, view, catalog, db, writing)? else {
            return Ok(None);
        };
        match &equality {
            Some(first) if cmp::total_cmp(first, &value).is_ne() => return Ok(None),
            Some(_) => {}
            None => equality = Some(value),
        }
    }
    Ok(equality)
}

/// Execution-local memoization for statement-parameter resolution (ADR-080). One instance is
/// constructed per statement execution and shared across every compile performed for it — in
/// particular `execute_profile_inner`'s two independent `compile_query` calls — so a parameter is
/// resolved from `params` **at most once per execution**, never once per compile and never once per
/// driving row (which would collapse ADR-080's per-statement tier into the per-row correlated tier
/// sub-slice 3c owns). `RefCell` rather than a plain field because `Compiler` only ever holds a
/// shared `&'t ParamCache` (its own many other borrows already prevent a mutable one); resolution
/// itself is trivial (`params.get`), so the interior mutability cost is negligible.
type ParamCache = std::cell::RefCell<HashMap<String, Value>>;

#[cfg(test)]
thread_local! {
    /// Core-P6B sub-slice 3a Story 3: a same-module test-only counter proving a statement parameter
    /// is resolved from `params` **at most once per execution** — never once per compile and never
    /// once per driving row — following the established `grax-traverse::control_test` same-module
    /// test-hook precedent. Compiles out of release builds; not part of any public API.
    static PARAMETER_RESOLUTION_COUNT: std::cell::Cell<u32> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
pub(crate) fn reset_parameter_resolution_count() {
    PARAMETER_RESOLUTION_COUNT.with(|c| c.set(0));
}

#[cfg(test)]
pub(crate) fn parameter_resolution_count() -> u32 {
    PARAMETER_RESOLUTION_COUNT.with(|c| c.get())
}

/// The execution-start disposition of one deferred seek group. A prepared seek owns reusable range
/// bytes but no cursor; empty is a predicate fact; fallback means the selected index cannot safely
/// supply candidates and the caller must enumerate the key's label instead.
enum ResolvedSeek {
    /// With the predicate the range was made from: every node the seek yields satisfies it.
    Prepared(PreparedPropSeek, Predicate),
    /// One seek for each value of a list.
    Each(Rc<Sought>),
    ProvablyEmpty,
    ScanFallback,
}

/// What holds of every node a seek yields.
enum Proof {
    Matches(Predicate),
    /// The property equals one of the values of a list.
    OneOf(Rc<Sought>),
}

/// The values of a list that are sought, each once and in index order, by their keys.
struct Sought {
    selected: SelectedIndex,
    from: ListSource,
    keys: Vec<Box<[u8]>>,
    /// Held as long as the keys are.
    _charge: Option<Reservation>,
}

/// What preparing a list answers to; the planner has none of it.
#[derive(Default)]
struct Limits<'a> {
    governor: Option<&'a MemoryGovernor>,
    cancel: Option<&'a CancellationToken>,
    deadline: Option<Deadline>,
}

impl Limits<'_> {
    fn check(&self) -> Result<(), TraverseError> {
        if self.cancel.is_some_and(|c| c.is_cancelled()) {
            return Err(TraverseError::Cancelled);
        }
        if self.deadline.is_some_and(|d| d.is_expired()) {
            return Err(TraverseError::DeadlineExceeded);
        }
        Ok(())
    }
}

impl ResolvedSeek {
    /// What holds of every node the seek yields. A fallback scan proves nothing, and an empty
    /// seek yields none.
    fn proof(&self) -> Option<Proof> {
        match self {
            Self::Prepared(_, answered) => Some(Proof::Matches(answered.clone())),
            Self::Each(sought) => Some(Proof::OneOf(sought.clone())),
            Self::ProvablyEmpty | Self::ScanFallback => None,
        }
    }
}

/// What a filter asks of the sought property.
#[derive(Clone, Copy, PartialEq)]
enum Asked {
    Eq,
    Prefix,
    Range(RangeAtomKind),
    In,
}

/// Whether every value the seek yields is in the list `asked`: the list sought is that list, or
/// the one value sought is in it. Another list is left to the filter rather than encoded again.
fn list_proven(proof: &Proof, asked: &Expr, params: &HashMap<String, Value>) -> bool {
    let Some(asked) = list_source(asked) else {
        return false;
    };
    match proof {
        Proof::OneOf(sought) => sought.from.same_as(&asked),
        Proof::Matches(Predicate::Eq(sought)) => asked.values(params).is_some_and(|items| {
            items
                .iter()
                .any(|item| cmp::pred_eq(sought, item) == Trilean::True)
        }),
        Proof::Matches(_) => false,
    }
}

/// Whether every value that satisfies `seek` also satisfies `asked` of `value`, so that the test
/// cannot drop a row. `false` when in doubt: the filter then stays.
fn seek_implies(proof: &Proof, asked: Asked, value: &Value) -> bool {
    let seek = match proof {
        Proof::Matches(seek) => seek,
        Proof::OneOf(sought) => {
            return matches!(asked, Asked::Eq)
                && sought.keys.len() == 1
                && grax_storage::order_key::encode(value).is_ok_and(|key| *key == *sought.keys[0]);
        }
    };
    match (seek, asked) {
        (Predicate::Eq(sought), Asked::Eq) => cmp::pred_eq(sought, value) == Trilean::True,
        (Predicate::Prefix(sought), Asked::Prefix) => {
            matches!(value, Value::Str(prefix) if sought.starts_with(prefix.as_str()))
        }
        (Predicate::Range { lo, hi }, Asked::Range(kind)) => {
            // The seek's end on the same side must be at least as tight.
            let (end, inclusive, inside) = match kind {
                RangeAtomKind::Lower { inclusive } => (lo, inclusive, std::cmp::Ordering::Greater),
                RangeAtomKind::Upper { inclusive } => (hi, inclusive, std::cmp::Ordering::Less),
            };
            let (bound, bound_included) = match end {
                Bound::Included(bound) => (bound, true),
                Bound::Excluded(bound) => (bound, false),
                Bound::Unbounded => return false,
            };
            if !valid_range_bound(value) || range_domain(bound) != range_domain(value) {
                return false;
            }
            match cmp::total_cmp(bound, value) {
                std::cmp::Ordering::Equal => inclusive || !bound_included,
                order => order == inside,
            }
        }
        _ => false,
    }
}

enum ResolvedAtom<'a> {
    Eq(Value),
    In(&'a ListSource),
    Prefix(Value),
    Lower {
        atom_index: usize,
        value: Value,
        inclusive: bool,
    },
    Upper {
        atom_index: usize,
        value: Value,
        inclusive: bool,
    },
}

#[derive(Clone)]
struct FoldedBound {
    atom_index: usize,
    value: Value,
    inclusive: bool,
}

/// Resolves and folds a statement-resolved Eq/Prefix/Range [`SeekSource`], then performs cursor-free
/// index preparation. Called once per physical seek node per compile. Correlated sources bypass
/// this helper and resolve inside `compile_applied_seek`'s row callback.
#[cfg(test)]
fn resolve_seek_source<R: QueryReadProduct>(
    source: &SeekSource,
    params: &HashMap<String, Value>,
    cache: &ParamCache,
    view: &R,
    key: IndexKey,
) -> Result<ResolvedSeek, ExecError> {
    resolve_seek_source_with(
        source,
        params,
        cache,
        |predicate| prepare_prop_seek(view, key, predicate),
        |from, items| match grax_index::Index::selected_index(
            &grax_index::PropIndex::new(view),
            key,
        ) {
            Some(selected) => seek_each(from, items, selected, &Limits::default()),
            None => Ok(ResolvedSeek::ScanFallback),
        },
    )
}

/// What execution will do for `source`, as far as the planner can tell.
pub(crate) enum PlannedSeek {
    Seek(Predicate),
    /// One seek for each value of a list.
    Each,
    /// Nothing can match.
    Empty,
    /// The label is scanned, the index not being able to hold the bounds.
    Scan,
}

/// [`PlannedSeek`] under the parameter values the planner holds; `None` when a value is not known.
pub(crate) fn planned_seek(
    source: &SeekSource,
    params: &HashMap<String, Value>,
    selected: SelectedIndex,
) -> Option<PlannedSeek> {
    let SeekSource::Conjuncts(atoms) = source;
    let known = atoms.iter().all(|atom| {
        let value = match atom {
            SeekAtom::In(list) => return list.values(params).is_some(),
            SeekAtom::Eq(value)
            | SeekAtom::Prefix(value)
            | SeekAtom::Lower { value, .. }
            | SeekAtom::Upper { value, .. } => value,
        };
        match value {
            ValueSource::Literal(_) => true,
            ValueSource::Parameter(name) => params.contains_key(name),
            ValueSource::Correlated(_) => false,
        }
    });
    if !known {
        return None;
    }
    // A list is priced by the planner itself; its values are not encoded here.
    if atoms.iter().any(|atom| matches!(atom, SeekAtom::In(_))) {
        return Some(PlannedSeek::Each);
    }
    let resolved = resolve_seek_source_with(
        source,
        params,
        &ParamCache::default(),
        |predicate| Ok(Some(prepare_selected_prop_seek(selected, predicate))),
        |_, _| unreachable!("no list is left to seek"),
    )
    .ok()?;
    Some(match resolved {
        ResolvedSeek::Prepared(_, asked) => PlannedSeek::Seek(asked),
        ResolvedSeek::Each(_) => PlannedSeek::Each,
        ResolvedSeek::ProvablyEmpty => PlannedSeek::Empty,
        ResolvedSeek::ScanFallback => PlannedSeek::Scan,
    })
}

/// The bytes charged for each value of a list that is sought, beside the bytes of its text. A
/// list refused for memory falls back to a label scan, which can then be refused itself.
const SOUGHT_VALUE_BYTES: usize = 64;
/// Left free when a list is charged, for the cursor the first seek opens.
const FIRST_CURSOR_BYTES: usize = 16 * 1024;
/// Values encoded between two looks at cancellation and the deadline.
const VALUES_PER_CHECK: usize = 1024;

/// The keys to seek for one list. A list that does not fit in the statement's memory is not
/// sought.
fn seek_each(
    from: &ListSource,
    items: Items<'_>,
    selected: SelectedIndex,
    limits: &Limits<'_>,
) -> Result<ResolvedSeek, ExecError> {
    limits.check()?;
    let bytes = items.iter().fold(0_usize, |bytes, item| {
        let text = match item {
            // A zero byte is two in a key.
            Value::Str(text) => text.len() + text.bytes().filter(|&b| b == 0).count(),
            _ => 0,
        };
        bytes
            .saturating_add(SOUGHT_VALUE_BYTES)
            .saturating_add(text)
    });
    let charge = match limits.governor {
        Some(governor) => {
            let charge = governor.try_reserve(MemoryOwner::Query, bytes);
            match (
                charge,
                governor.try_reserve(MemoryOwner::Query, FIRST_CURSOR_BYTES),
            ) {
                (Ok(charge), Ok(_)) => Some(charge),
                _ => return Ok(ResolvedSeek::ScanFallback),
            }
        }
        None => None,
    };
    let mut keys = Vec::with_capacity(items.len());
    for (i, item) in items.iter().enumerate() {
        if i % VALUES_PER_CHECK == 0 {
            limits.check()?;
        }
        // A value with no key is in no index, as for `=`.
        if can_equal(item) {
            let key = grax_storage::order_key::encode(item).ok();
            keys.extend(key.map(Vec::into_boxed_slice));
        }
    }
    keys.sort_unstable();
    keys.dedup();
    if keys.is_empty() {
        return Ok(ResolvedSeek::ProvablyEmpty);
    }
    Ok(ResolvedSeek::Each(Rc::new(Sought {
        selected,
        from: from.clone(),
        keys,
        _charge: charge,
    })))
}

fn resolve_seek_source_with<F, L>(
    source: &SeekSource,
    params: &HashMap<String, Value>,
    cache: &ParamCache,
    mut prepare: F,
    seek_list: L,
) -> Result<ResolvedSeek, ExecError>
where
    F: FnMut(&Predicate) -> Result<Option<PrepareOutcome>, grax_index::IndexError>,
    L: Fn(&ListSource, Items<'_>) -> Result<ResolvedSeek, ExecError>,
{
    let SeekSource::Conjuncts(atoms) = source;
    let resolved: Vec<ResolvedAtom> = atoms
        .iter()
        .enumerate()
        .map(|(atom_index, atom)| match atom {
            SeekAtom::Eq(source) => ResolvedAtom::Eq(resolve_value_source(source, params, cache)),
            SeekAtom::Prefix(source) => {
                ResolvedAtom::Prefix(resolve_value_source(source, params, cache))
            }
            SeekAtom::In(list) => ResolvedAtom::In(list),
            SeekAtom::Lower { value, inclusive } => ResolvedAtom::Lower {
                atom_index,
                value: resolve_value_source(value, params, cache),
                inclusive: *inclusive,
            },
            SeekAtom::Upper { value, inclusive } => ResolvedAtom::Upper {
                atom_index,
                value: resolve_value_source(value, params, cache),
                inclusive: *inclusive,
            },
        })
        .collect();

    let mut equality: Option<Value> = None;
    let mut prefix: Option<String> = None;
    let mut lists = Vec::new();
    for atom in &resolved {
        match atom {
            ResolvedAtom::In(list) => lists.push(*list),
            ResolvedAtom::Eq(value) => match &equality {
                Some(first) if cmp::total_cmp(first, value).is_ne() => {
                    return Ok(ResolvedSeek::ProvablyEmpty);
                }
                Some(_) => {}
                None => equality = Some(value.clone()),
            },
            ResolvedAtom::Prefix(value) => {
                let Value::Str(value) = value else {
                    return Ok(ResolvedSeek::ProvablyEmpty);
                };
                match &prefix {
                    Some(current) if current.starts_with(value) => {}
                    Some(current) if value.starts_with(current) => prefix = Some(value.clone()),
                    Some(_) => return Ok(ResolvedSeek::ProvablyEmpty),
                    None => prefix = Some(value.clone()),
                }
            }
            ResolvedAtom::Lower { value, .. } | ResolvedAtom::Upper { value, .. } => {
                if !valid_range_bound(value) {
                    return Ok(ResolvedSeek::ProvablyEmpty);
                }
            }
        }
    }

    // An equality wins over a list, and the shortest list is the one the planner priced.
    if equality.is_none() && !lists.is_empty() {
        let shortest = lists
            .iter()
            .filter_map(|&list| list.values(params).map(|items| (list, items)))
            .filter(|(_, items)| items.seekable())
            .min_by_key(|(_, items)| items.len());
        if let Some((list, items)) = shortest {
            return seek_list(list, items);
        }
    }

    let mut active = vec![true; resolved.len()];
    loop {
        let mut lower: Option<FoldedBound> = None;
        let mut upper: Option<FoldedBound> = None;
        for atom in &resolved {
            match atom {
                ResolvedAtom::Lower {
                    atom_index,
                    value,
                    inclusive,
                } if active[*atom_index] => {
                    fold_range_bound(&mut lower, *atom_index, value.clone(), *inclusive, true);
                }
                ResolvedAtom::Upper {
                    atom_index,
                    value,
                    inclusive,
                } if active[*atom_index] => {
                    fold_range_bound(&mut upper, *atom_index, value.clone(), *inclusive, false);
                }
                _ => {}
            }
        }
        if range_is_contradictory(lower.as_ref(), upper.as_ref()) {
            return Ok(ResolvedSeek::ProvablyEmpty);
        }
        let predicate = if let Some(value) = &equality {
            Predicate::Eq(value.clone())
        } else if let Some(prefix) = &prefix {
            Predicate::Prefix(prefix.clone())
        } else if lower.is_some() || upper.is_some() {
            let lo = lower.as_ref().map_or(Bound::Unbounded, |bound| {
                if bound.inclusive {
                    Bound::Included(bound.value.clone())
                } else {
                    Bound::Excluded(bound.value.clone())
                }
            });
            let hi = upper.as_ref().map_or(Bound::Unbounded, |bound| {
                if bound.inclusive {
                    Bound::Included(bound.value.clone())
                } else {
                    Bound::Excluded(bound.value.clone())
                }
            });
            Predicate::Range { lo, hi }
        } else {
            return Ok(ResolvedSeek::ScanFallback);
        };
        match prepare(&predicate)? {
            Some(PrepareOutcome::Prepared(prepared)) => {
                return Ok(ResolvedSeek::Prepared(prepared, predicate));
            }
            Some(PrepareOutcome::ProvablyEmpty) => return Ok(ResolvedSeek::ProvablyEmpty),
            None => return Ok(ResolvedSeek::ScanFallback),
            Some(PrepareOutcome::BoundUnusable { bound }) => {
                let atom_index = match bound {
                    RangeBound::Lower => {
                        lower
                            .as_ref()
                            .expect("lowering named the folded lower bound")
                            .atom_index
                    }
                    RangeBound::Upper => {
                        upper
                            .as_ref()
                            .expect("lowering named the folded upper bound")
                            .atom_index
                    }
                };
                active[atom_index] = false;
            }
        }
    }
}

/// The candidates of one seek after another, one cursor open at a time.
struct EachSeek<'read, R: IndexReadProduct + 'read> {
    view: &'read R,
    sought: Rc<Sought>,
    next: usize,
    open: Option<PropSeek<'read, R>>,
    governor: MemoryGovernor,
    cancel: Option<CancellationToken>,
    deadline: Option<Deadline>,
}

impl<'read, R: IndexReadProduct + 'read> EachSeek<'read, R> {
    fn open_next(&mut self) -> Result<bool, TraverseError> {
        let Some(key) = self.sought.keys.get(self.next) else {
            return Ok(false);
        };
        self.next += 1;
        // Values no node has yield nothing, so the caller does not see them pass.
        Limits {
            governor: None,
            cancel: self.cancel.as_ref(),
            deadline: self.deadline,
        }
        .check()?;
        let seek = prepare_encoded_eq_seek(self.sought.selected, key);
        let open = seek.open(self.view, Some(&self.governor));
        self.open = Some(open.map_err(index_error_to_traverse)?);
        Ok(true)
    }

    /// The same seeks from the first, for the next input row.
    fn restarted(&self) -> Self {
        Self {
            view: self.view,
            sought: self.sought.clone(),
            next: 0,
            open: None,
            governor: self.governor.clone(),
            cancel: self.cancel.clone(),
            deadline: self.deadline,
        }
    }
}

impl<'read, R: IndexReadProduct + 'read> Iterator for EachSeek<'read, R> {
    type Item = Result<NodeId, TraverseError>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            if let Some(found) = self.open.as_mut().and_then(Iterator::next) {
                return Some(found.map_err(index_error_to_traverse));
            }
            self.open = None;
            match self.open_next() {
                Ok(true) => {}
                Ok(false) => return None,
                Err(error) => {
                    self.next = self.sought.keys.len();
                    return Some(Err(error));
                }
            }
        }
    }
}

/// Resolve one ordinary seek against the exact generation retained by planning, then apply the
/// execution snapshot's once-only lifecycle disposition. Predicate/value folding still occurs for
/// an unavailable target so statement parameters keep their established once-per-execution
/// behavior, but unavailability wins over any prepared/empty outcome and selects the residual scan.
fn resolve_selected_seek_source<R: QueryReadProduct>(
    source: &SeekSource,
    params: &HashMap<String, Value>,
    cache: &ParamCache,
    view: &R,
    selected: SelectedIndex,
    limits: &Limits<'_>,
) -> Result<ResolvedSeek, ExecError> {
    let status = selected_index_status(view, selected)?;
    let resolved = resolve_seek_source_with(
        source,
        params,
        cache,
        |predicate| Ok(Some(prepare_selected_prop_seek(selected, predicate))),
        |from, items| seek_each(from, items, selected, limits),
    )?;
    Ok(match status {
        SelectedIndexStatus::Usable => resolved,
        SelectedIndexStatus::Unavailable => ResolvedSeek::ScanFallback,
    })
}

fn resolve_value_source(
    source: &ValueSource,
    params: &HashMap<String, Value>,
    cache: &ParamCache,
) -> Value {
    match source {
        ValueSource::Literal(value) => value.clone(),
        ValueSource::Parameter(name) => resolve_parameter(name, params, cache),
        ValueSource::Correlated(_) => unreachable!(
            "correlated seek sources are resolved only inside ApplySeek's per-row callback"
        ),
    }
}

fn valid_range_bound(value: &Value) -> bool {
    match value {
        Value::Int(_) | Value::Str(_) => true,
        Value::Float(value) => !value.is_nan(),
        Value::Null | Value::Bool(_) | Value::Bytes(_) | Value::List(_) | Value::Map(_) => false,
    }
}

fn canonical_range_value(value: Value) -> Value {
    let Value::Float(number) = value else {
        return value;
    };
    const TWO_63: f64 = 9_223_372_036_854_775_808.0;
    // A Rust `start..end` range includes `start`, so this admits exactly [-2^63, 2^63).
    if number.is_finite() && number.fract() == 0.0 && (-TWO_63..TWO_63).contains(&number) {
        Value::Int(number as i64)
    } else {
        Value::Float(number)
    }
}

fn fold_range_bound(
    current: &mut Option<FoldedBound>,
    atom_index: usize,
    value: Value,
    inclusive: bool,
    lower: bool,
) {
    let candidate = FoldedBound {
        atom_index,
        value: canonical_range_value(value),
        inclusive,
    };
    let replace = current.as_ref().is_none_or(|existing| {
        let order = cmp::total_cmp(&candidate.value, &existing.value);
        if lower {
            order.is_gt() || (order.is_eq() && !candidate.inclusive && existing.inclusive)
        } else {
            order.is_lt() || (order.is_eq() && !candidate.inclusive && existing.inclusive)
        }
    });
    if replace {
        *current = Some(candidate);
    }
}

fn range_domain(value: &Value) -> u8 {
    match value {
        Value::Int(_) | Value::Float(_) => 0,
        Value::Str(_) => 1,
        _ => unreachable!("range bounds were validated before domain comparison"),
    }
}

fn range_is_contradictory(lower: Option<&FoldedBound>, upper: Option<&FoldedBound>) -> bool {
    let (Some(lower), Some(upper)) = (lower, upper) else {
        return false;
    };
    if range_domain(&lower.value) != range_domain(&upper.value) {
        return true;
    }
    match cmp::total_cmp(&lower.value, &upper.value) {
        std::cmp::Ordering::Greater => true,
        std::cmp::Ordering::Equal => !lower.inclusive || !upper.inclusive,
        std::cmp::Ordering::Less => false,
    }
}

/// The [`ValueSource::Parameter`] half of [`resolve_seek_source`], split out because it is the only
/// part that needs the cache: a cache hit returns the already-resolved value with no further lookup
/// (and, deliberately, no test-counter increment — a hit is *reuse*, not a new resolution); a miss
/// resolves from `params` exactly once, records it, and only then increments the counter.
fn resolve_parameter(name: &str, params: &HashMap<String, Value>, cache: &ParamCache) -> Value {
    if let Some(cached) = cache.borrow().get(name) {
        return cached.clone();
    }
    #[cfg(test)]
    PARAMETER_RESOLUTION_COUNT.with(|c| c.set(c.get() + 1));
    let value = params.get(name).cloned().expect(
        "compile_query's own used_params pre-check already guarantees every referenced parameter \
         name is present in `params` before any operator compiles",
    );
    cache.borrow_mut().insert(name.to_string(), value.clone());
    value
}

/// Execute a read query. `scopes` is the binder's per-segment variable→[`Slot`] map (parallel to
/// `physical`'s segments); `topology` supplies both the traversal backend **and** (via
/// `topology.read()`) the single read snapshot every scan/seek/property-read shares.
///
/// A statement containing a write clause (`CREATE`/`SET`/`REMOVE`/`DELETE`) must go through
/// [`execute_write`], which supplies the
/// [`WriteTxn`] a write clause needs to actually mutate. This function's read-only callers are
/// completely unaffected by write execution existing: `write` is `None`, so every write-clause
/// [`PhysicalPlan`] node still surfaces the same clean deferral it always has.
#[allow(clippy::too_many_arguments)]
pub fn execute<'t, R>(
    physical: &PhysicalParsedStatement,
    scopes: &'t [BTreeMap<String, Slot>],
    topology: &'t StoreProductTopology<R>,
    catalog: &'t dyn Catalog,
    params: &'t HashMap<String, Value>,
    db: DatabaseId,
    governor: &'t MemoryGovernor,
    caps: Caps,
) -> Result<ResultSet, ExecError>
where
    R: QueryReadProduct + TopologyReadProduct,
{
    execute_product(
        physical,
        scopes,
        topology.read(),
        topology,
        catalog,
        params,
        db,
        governor,
        caps,
    )
}

/// [`execute`] over a committed snapshot, with the folds that can be split run on up to
/// `query_threads` threads. One thread is exactly [`execute`].
#[doc(hidden)]
#[allow(clippy::too_many_arguments)]
pub fn execute_on_threads<'t>(
    query_threads: usize,
    physical: &PhysicalParsedStatement,
    scopes: &'t [BTreeMap<String, Slot>],
    topology: &'t StoreProductTopology<SnapshotRead>,
    catalog: &'t dyn Catalog,
    params: &'t HashMap<String, Value>,
    db: DatabaseId,
    governor: &'t MemoryGovernor,
    caps: Caps,
    cancel: Option<&CancellationToken>,
    deadline: Option<Deadline>,
) -> Result<ResultSet, ExecError> {
    let read = topology.read();
    let _records = StatementRecords(read);
    let param_cache = ParamCache::default();
    let names = StatementCatalog::new(catalog, writes(physical));
    let compiled = compile_query_product::<_, _, _, LocalRead<'t>>(
        physical,
        scopes,
        read,
        topology,
        &names,
        params,
        &param_cache,
        db,
        governor,
        caps,
        None,
        None,
        cancel,
        deadline,
        &NoProfile,
        false,
        Threads::Each(query_threads),
    )?;
    let mut sink = CapturingSink::default();
    drive_into_sink_product(
        compiled, read, db, governor, caps, cancel, deadline, &NoProfile, &mut sink,
    )?;
    let (columns, batch) = sink
        .delivered
        .expect("a driven statement delivered one batch");
    Ok(ResultSet {
        columns,
        rows: batch.into_rows(),
    })
}

#[allow(clippy::too_many_arguments)]
pub fn execute_product<'t, R, T>(
    physical: &PhysicalParsedStatement,
    scopes: &'t [BTreeMap<String, Slot>],
    read: &'t R,
    topology: &'t T,
    catalog: &'t dyn Catalog,
    params: &'t HashMap<String, Value>,
    db: DatabaseId,
    governor: &'t MemoryGovernor,
    caps: Caps,
) -> Result<ResultSet, ExecError>
where
    R: QueryReadProduct,
    T: Topology + ?Sized,
{
    let profile = NoProfile;
    execute_inner_product::<_, _, _, LocalRead<'t>>(
        physical, scopes, read, topology, catalog, params, db, governor, caps, None, None, None,
        None, &profile, false,
    )
}

/// Execute a statement that may contain write clauses. `write` is the same [`WriteTxn`] `topology`/
/// `catalog` must themselves be backed by (`topology.read()` should be `write.local_read()`,
/// `catalog` should be `write.catalog()`, ADR-065's read-your-own-writes seam) — this function does
/// not itself begin or commit `write`; the caller owns that lifecycle, which is what lets several
/// statements share one explicit multi-statement `WriteTxn` before a single commit (ADR-065).
///
/// **On `Err`, the caller must not call `write.commit()` — full stop, regardless of *why* it
/// failed.** This is not merely "commit would refuse anyway": that only holds for a failure that
/// poisoned the txn (a Coordinator cap/encoding failure, `WriteTxn::commit` self-checks and
/// refuses). A statement can also fail **after some mutations already landed in the uncommitted
/// write txn but *without* poisoning it** — e.g. a later `CREATE` node's own property expression
/// errors (`TraverseError::NotAPropertyValue`) after an earlier node/edge in the *same* statement
/// was already created — and `commit()` would then durably persist that partial write. A caller
/// that only special-cases the poisoned path (trusting a `commit` retry to "self-protect") would
/// silently keep a partial write. There is no way to fix this from inside `WriteTxn` alone (it
/// would need every executor-level failure to poison it too, which this layer does not own) — so
/// the safe pattern is: **never call `commit` after any `Err`**, no exceptions. Single-statement
/// callers should prefer [`execute_write_and_commit`], which owns this discipline for them.
///
/// **Optional cooperative control (Phase 5 Slice 11a).** `cancel`/`deadline`, when `Some`, are
/// observed per-row by the write breakers ([`grax_traverse::Eager`]/[`grax_traverse::Delete`] and the
/// terminal [`MaterializeResults::into_batch`]) via [`ExecCtx::check_control`] (cancel-first): a fired
/// token aborts with [`grax_traverse::TraverseError::Cancelled`], an expired deadline with
/// `DeadlineExceeded`. Because a cancelled drive returns `Err`, the caller's commit-only-on-`Ok`
/// discipline rolls the transaction back and nothing durable lands (Halloween-safe). Both `None` =
/// byte-identical to the pre-11a write path (the opt-in invariant embedded writes rely on).
#[allow(clippy::too_many_arguments)]
pub fn execute_write<'t, R>(
    physical: &PhysicalParsedStatement,
    scopes: &'t [BTreeMap<String, Slot>],
    topology: &'t StoreProductTopology<R>,
    catalog: &'t dyn Catalog,
    write: &'t WriteTxn<'t>,
    params: &'t HashMap<String, Value>,
    db: DatabaseId,
    governor: &'t MemoryGovernor,
    caps: Caps,
    cancel: Option<&grax_core::CancellationToken>,
    deadline: Option<grax_core::Deadline>,
) -> Result<ResultSet, ExecError>
where
    R: QueryReadProduct + TopologyReadProduct + LocalTraversalReadProduct,
{
    execute_write_product(
        physical,
        scopes,
        topology.read(),
        topology,
        catalog,
        topology.read(),
        write,
        params,
        db,
        governor,
        caps,
        cancel,
        deadline,
    )
}

#[allow(clippy::too_many_arguments)]
pub fn execute_write_product<'t, R, T, LR>(
    physical: &PhysicalParsedStatement,
    scopes: &'t [BTreeMap<String, Slot>],
    read: &'t R,
    topology: &'t T,
    catalog: &'t dyn Catalog,
    local_read: &'t LR,
    write: &'t WriteTxn<'t>,
    params: &'t HashMap<String, Value>,
    db: DatabaseId,
    governor: &'t MemoryGovernor,
    caps: Caps,
    cancel: Option<&grax_core::CancellationToken>,
    deadline: Option<grax_core::Deadline>,
) -> Result<ResultSet, ExecError>
where
    R: QueryReadProduct,
    T: Topology + ?Sized,
    LR: LocalTraversalReadProduct,
{
    let profile = NoProfile;
    execute_inner_product(
        physical,
        scopes,
        read,
        topology,
        catalog,
        params,
        db,
        governor,
        caps,
        Some(write),
        Some(local_read),
        cancel,
        deadline,
        &profile,
        false,
    )
}

/// [`execute_write`] for the common single-statement case: takes ownership of `write` and manages
/// its whole commit/rollback lifecycle correctly — `commit()` on `Ok`, `rollback()` on any `Err`
/// (never a conditional "was it poisoned?" check, per [`execute_write`]'s own doc on why that would
/// be unsound). Callers that need several statements to share one `WriteTxn` before a single commit
/// (an explicit multi-statement transaction, ADR-065) must use [`execute_write`] directly and own
/// that discipline themselves — this wrapper's one-statement-per-commit shape does not fit that case.
///
/// Derives `topology`/`catalog` from `write` itself (rather than taking them as separate borrowed
/// parameters, the way [`execute_write`] does) — since this function owns `write` for the whole
/// call, a caller cannot *also* hold the borrows those params would need: `write` must be movable
/// into this function with no live borrow of it outstanding at the call site.
///
/// **Optional cooperative control (Phase 5 Slice 11a).** `cancel`/`deadline` are threaded into the
/// single [`execute_write`] drive and observed per-row (cancel-first). A cancelled/deadline-aborted
/// drive returns `Err`, so this function rolls `write` back — nothing durable lands (Halloween-safe).
/// Both `None` = byte-identical to the pre-11a auto-commit write.
#[allow(clippy::too_many_arguments)]
pub fn execute_write_and_commit<'t>(
    physical: &PhysicalParsedStatement,
    scopes: &[BTreeMap<String, Slot>],
    write: WriteTxn<'t>,
    params: &HashMap<String, Value>,
    db: DatabaseId,
    governor: &MemoryGovernor,
    caps: Caps,
    cancel: Option<&grax_core::CancellationToken>,
    deadline: Option<grax_core::Deadline>,
) -> Result<ResultSet, ExecError> {
    execute_write_and_commit_with(
        physical,
        scopes,
        write,
        params,
        db,
        governor,
        caps,
        cancel,
        deadline,
        |_, _| (),
    )
    .map(|(result, ())| result)
}

/// Execute one write, materialize an owned caller value while the write catalog is still live, and
/// only then commit. The mapper is invoked exactly once after a successful drive and before commit;
/// its return value must be owned and transaction-independent.
#[allow(clippy::too_many_arguments)]
pub fn execute_write_and_commit_with<'t, R>(
    physical: &PhysicalParsedStatement,
    scopes: &[BTreeMap<String, Slot>],
    write: WriteTxn<'t>,
    params: &HashMap<String, Value>,
    db: DatabaseId,
    governor: &MemoryGovernor,
    caps: Caps,
    cancel: Option<&grax_core::CancellationToken>,
    deadline: Option<grax_core::Deadline>,
    map: impl FnOnce(&ResultSet, &dyn Catalog) -> R,
) -> Result<(ResultSet, R), ExecError> {
    execute_write_and_commit_with_entry(
        physical,
        scopes,
        write,
        params,
        db,
        governor,
        caps,
        cancel,
        deadline,
        map,
        || Ok(()),
    )
}

/// Internal generalized execute/map/commit path that accepts a commit-entry callback
/// (Phase 5 Slice 20.3-Q19). The callback is invoked exactly once by
/// `WriteTxn::commit_with_fallible_entry` after storage's final controls pass and immediately before
/// the underlying storage transaction is taken; it is never called on a pre-commit error or rollback
/// path. Refusing (S3a-c Story 8) aborts before the durable commit and propagates the callback's own
/// `StorageError`.
#[allow(clippy::too_many_arguments)]
fn execute_write_and_commit_with_entry<'t, R>(
    physical: &PhysicalParsedStatement,
    scopes: &[BTreeMap<String, Slot>],
    write: WriteTxn<'t>,
    params: &HashMap<String, Value>,
    db: DatabaseId,
    governor: &MemoryGovernor,
    caps: Caps,
    cancel: Option<&grax_core::CancellationToken>,
    deadline: Option<grax_core::Deadline>,
    map: impl FnOnce(&ResultSet, &dyn Catalog) -> R,
    on_commit_entry: impl FnOnce() -> Result<(), grax_storage::StorageError>,
) -> Result<(ResultSet, R), ExecError> {
    let driven = {
        let topo = StoreProductTopology::new(write.local_read());
        let catalog = RefCatalog::new(topo.read());
        execute_write_product(
            physical,
            scopes,
            topo.read(),
            &topo,
            &catalog,
            topo.read(),
            &write,
            params,
            db,
            governor,
            caps,
            cancel,
            deadline,
        )
        .map(|rs| {
            let mapped = map(&rs, &catalog);
            (rs, mapped)
        })
    };
    match driven {
        Ok((rs, mapped)) => {
            write.commit_with_fallible_entry(on_commit_entry)?;
            Ok((rs, mapped))
        }
        Err(e) => {
            write.rollback();
            Err(e)
        }
    }
}

/// Execute `physical` with `PROFILE` instrumentation (ADR-064).
/// Unlike `EXPLAIN`'s plan-only [`render_plan`], this **runs** a read-only statement and returns a
/// [`ProfileOutcome`] carrying its [`ResultSet`] plus a
/// [`crate::profile::ProfiledPlanDocument`] annotated with each node's rows/work/coarse time.
/// Write profiling routes through [`execute_profile_and_commit`] instead, which owns the
/// [`WriteTxn`] and derives every read capability from that transaction.
///
/// Compiles `physical` **twice** — once throwaway (a plain `NoProfile` pass, discarded) purely to
/// learn the total operator count a [`CollectProfile`] must be sized for, then for real with that
/// correctly-sized sink — but **drives** the resulting tree exactly **once** (see `CompiledQuery`'s
/// doc). Both compiles use the same caller-selected snapshot product. Discarding the first pass's
/// tree before the second compile begins also releases any [`BoundSet`] governor reservation it
/// took.
#[allow(clippy::too_many_arguments)]
pub fn execute_profile<'t, R>(
    physical: &PhysicalParsedStatement,
    scopes: &'t [BTreeMap<String, Slot>],
    topology: &'t StoreProductTopology<R>,
    catalog: &'t dyn Catalog,
    params: &'t HashMap<String, Value>,
    db: DatabaseId,
    governor: &'t MemoryGovernor,
    caps: Caps,
) -> ProfileOutcome
where
    R: QueryReadProduct + TopologyReadProduct,
{
    execute_profile_inner(
        physical, scopes, topology, catalog, params, db, governor, caps, None, None,
    )
}

/// [`execute_profile`] plus opt-in cooperative cancellation/deadline control (Phase 6 Slice 6a,
/// sub-slice 6a Story 1) — the profiled-drive counterpart of [`execute_logged_controlled`]/
/// [`execute_write`]'s own `cancel`/`deadline` parameters. [`execute_profile`] is a `None, None`
/// call into [`execute_profile_inner`], so controlled and uncontrolled read-only profiled drives cannot
/// drift apart, and `Some`/`Some` is the only observable difference a cancellation-aware caller
/// sees. `execute_profile_logged`/`execute_profile_and_commit_logged` — and, through them,
/// `grax-query::dispatch`'s existing production `EXPLAIN`/`PROFILE` lanes — are untouched by this
/// addition and keep calling the bare, uncontrolled `execute_profile`.
#[allow(clippy::too_many_arguments)]
pub fn execute_profile_controlled<'t, R>(
    physical: &PhysicalParsedStatement,
    scopes: &'t [BTreeMap<String, Slot>],
    topology: &'t StoreProductTopology<R>,
    catalog: &'t dyn Catalog,
    params: &'t HashMap<String, Value>,
    db: DatabaseId,
    governor: &'t MemoryGovernor,
    caps: Caps,
    cancel: Option<&grax_core::CancellationToken>,
    deadline: Option<grax_core::Deadline>,
) -> ProfileOutcome
where
    R: QueryReadProduct + TopologyReadProduct,
{
    execute_profile_inner(
        physical, scopes, topology, catalog, params, db, governor, caps, cancel, deadline,
    )
}

/// The shared implementation [`execute_profile`]/[`execute_profile_controlled`] both call —
/// identical to [`execute_profile`]'s pre-6a body except that its one [`drive_into_sink`] call
/// threads `cancel`/`deadline` through instead of a hardcoded `None, None`. Kept private (like
/// [`compile_query`]/[`drive_into_sink`] themselves): both public callers live in this module, and a
/// crate-visible signature would needlessly duplicate two near-identical public entry points'
/// worth of doc comment for what is, underneath, one execution path.
#[allow(clippy::too_many_arguments)]
fn execute_profile_inner<'t, R>(
    physical: &PhysicalParsedStatement,
    scopes: &'t [BTreeMap<String, Slot>],
    topology: &'t StoreProductTopology<R>,
    catalog: &'t dyn Catalog,
    params: &'t HashMap<String, Value>,
    db: DatabaseId,
    governor: &'t MemoryGovernor,
    caps: Caps,
    cancel: Option<&grax_core::CancellationToken>,
    deadline: Option<grax_core::Deadline>,
) -> ProfileOutcome
where
    R: QueryReadProduct + TopologyReadProduct,
{
    execute_profile_inner_product::<_, _, LocalRead<'t>>(
        physical,
        scopes,
        topology.read(),
        topology,
        catalog,
        None,
        None,
        params,
        db,
        governor,
        caps,
        cancel,
        deadline,
    )
}

/// Product-parameterized PROFILE core. The optional `local_read` is deliberately separate from
/// the common read product so snapshot callers cannot acquire mutation-time traversal capability.
#[allow(clippy::too_many_arguments)]
pub fn execute_profile_product<'t, R, T, LR>(
    physical: &PhysicalParsedStatement,
    scopes: &'t [BTreeMap<String, Slot>],
    read: &'t R,
    topology: &'t T,
    catalog: &'t dyn Catalog,
    write: Option<&'t WriteTxn<'t>>,
    local_read: Option<&'t LR>,
    params: &'t HashMap<String, Value>,
    db: DatabaseId,
    governor: &'t MemoryGovernor,
    caps: Caps,
) -> ProfileOutcome
where
    R: QueryReadProduct,
    T: Topology + ?Sized,
    LR: LocalTraversalReadProduct,
{
    execute_profile_inner_product(
        physical, scopes, read, topology, catalog, write, local_read, params, db, governor, caps,
        None, None,
    )
}

#[allow(clippy::too_many_arguments)]
fn execute_profile_inner_product<'t, R, T, LR>(
    physical: &PhysicalParsedStatement,
    scopes: &'t [BTreeMap<String, Slot>],
    read: &'t R,
    topology: &'t T,
    catalog: &'t dyn Catalog,
    write: Option<&'t WriteTxn<'t>>,
    local_read: Option<&'t LR>,
    params: &'t HashMap<String, Value>,
    db: DatabaseId,
    governor: &'t MemoryGovernor,
    caps: Caps,
    cancel: Option<&grax_core::CancellationToken>,
    deadline: Option<grax_core::Deadline>,
) -> ProfileOutcome
where
    R: QueryReadProduct,
    T: Topology + ?Sized,
    LR: LocalTraversalReadProduct,
{
    // One shared cache across both compiles below, so a statement parameter is resolved from
    // `params` at most once for this whole execution -- never once per compile (`ParamCache`'s own
    // doc).
    let _records = StatementRecords(read);
    let param_cache = ParamCache::default();
    let names = StatementCatalog::new(catalog, writes(physical));

    let n_ops = {
        let dummy = NoProfile;
        match compile_query_product(
            physical,
            scopes,
            read,
            topology,
            &names,
            params,
            &param_cache,
            db,
            governor,
            caps,
            write,
            local_read,
            cancel,
            deadline,
            &dummy,
            false,
            Threads::Each(1),
        ) {
            Ok(compiled) => compiled.n_ops,
            Err(e) => return ProfileOutcome::Failed(e),
        }
    };

    let collect = CollectProfile::new(n_ops as usize);
    let compiled = match compile_query_product(
        physical,
        scopes,
        read,
        topology,
        &names,
        params,
        &param_cache,
        db,
        governor,
        caps,
        write,
        local_read,
        cancel,
        deadline,
        &collect,
        true,
        Threads::Each(1),
    ) {
        Ok(c) => c,
        Err(e) => return ProfileOutcome::Failed(e),
    };

    // Grab `node_groups` (needed for the `annotate` call below) *before* moving `compiled` into the
    // driver, which consumes it.
    let node_groups = compiled.node_groups.clone();
    // Drive the one real, already-`CollectProfile`-sized compiled tree through the same Slice 06b
    // reserve-before-hydrate seam `execute`/`execute_write` use — `drive_into_sink` →
    // `MaterializeResults::into_batch` — exactly once, capturing the sole delivered batch. This
    // replaces the pre-Slice-06c inline `drive_query` collect loop; the compile-twice/drive-once
    // discipline above is unchanged, so a `PROFILE`-wrapped write's mutations still never double-run.
    let mut sink = CapturingSink::default();
    // Phase 6 Slice 6a Story 1: `cancel`/`deadline`, when `Some`, are threaded into the same
    // `ExecCtx` seam `execute_write`'s own controlled drive uses; `None, None` (from `execute_profile`)
    // makes the built `ExecCtx` byte-identical to the pre-6a uncontrolled drive.
    let driven = drive_into_sink_product(
        compiled, read, db, governor, caps, cancel, deadline, &collect, &mut sink,
    );
    let result = match driven {
        // `drive_into_sink` returned `Ok`, so `accept_rows` fired exactly once (its exactly-once,
        // only-on-success contract) and `delivered` is `Some`. Convert the owned batch back to the
        // `Vec<ResultRow>` `ResultSet` shape via `RowBatch::into_rows` — which releases the
        // engine-owned `OutputChannel` charge as the host takes ownership of the rows (ADR-058) —
        // exactly the shape the old `drive_query` returned here.
        Ok(()) => {
            let (columns, batch) = sink
                .delivered
                .expect("drive_into_sink returned Ok, so accept_rows delivered exactly one batch");
            Ok(ResultSet {
                columns,
                rows: batch.into_rows(),
            })
        }
        Err(error) => Err(error),
    };
    let plan = annotate(
        &render_plan_with_caps(physical, caps),
        &node_groups,
        &collect,
    );
    match result {
        Ok(result) => ProfileOutcome::Complete { result, plan },
        Err(error) => ProfileOutcome::Partial { plan, error },
    }
}

/// The one-shot seam every profiled write commits through (05f4 review correction). `drive` is
/// bounded by `FnOnce`, never `Fn`/`FnMut`: calling a generic `F: FnOnce` parameter consumes it, so a
/// *second* `drive(&write)` written into this function's body is `error[E0382]: use of moved value`
/// — a straight compile error the borrow checker enforces from the bound alone, regardless of which
/// concrete closure a caller instantiates `F` with (even one that closes over nothing but `Copy`
/// data, and would therefore itself be `Copy`: the bound the body type-checks against is `FnOnce`,
/// not `Copy`, so the body may not rely on being able to call `drive` twice). `write` is likewise
/// taken **by value**, not by reference, so this is the only place that can call `.commit()`/
/// `.rollback()` on it: there is no way to hand two independent callers a live reference to the same
/// retained transaction. Together these make one specific retry class impossible *by construction*
/// rather than by convention: driving the operator tree a second time with a second, fresh
/// [`grax_traverse::CollectProfile`] from within [`execute_profile_and_commit`]'s own commit/rollback
/// decision, whether the second drive's outcome is kept or (as the Slice 05f4 review's counterexample
/// did) silently discarded in favor of the first. That specific mutation — recreated and reverted for
/// this correction, see the crate's test module below — no longer compiles here, closing the gap a
/// black-box rollback test could never observe (a discarded second drive leaves no trace in the
/// returned outcome for any such test to inspect).
fn drive_profile_write_once<'t>(
    write: WriteTxn<'t>,
    drive: impl FnOnce(&WriteTxn<'t>) -> ProfileOutcome,
) -> ProfileOutcome {
    let outcome = drive(&write);
    match outcome {
        ProfileOutcome::Complete { result, plan } => match write.commit() {
            Ok(_) => ProfileOutcome::Complete { result, plan },
            Err(e) => ProfileOutcome::Partial {
                plan,
                error: e.into(),
            },
        },
        ProfileOutcome::Partial { plan, error } => {
            write.rollback();
            ProfileOutcome::Partial { plan, error }
        }
        ProfileOutcome::Failed(e) => {
            write.rollback();
            ProfileOutcome::Failed(e)
        }
    }
}

/// Owned, deliberately non-`Copy` inputs for the one real profiled-write operator drive. Consuming
/// `self` makes the closure passed to `drive_profile_write_once` genuinely one-shot: attempting to
/// call `drive.run(write)` twice fails with E0382 even though most individual fields are references.
struct ProfileWriteDrive<'a> {
    physical: &'a PhysicalParsedStatement,
    scopes: &'a [BTreeMap<String, Slot>],
    params: &'a HashMap<String, Value>,
    db: DatabaseId,
    governor: &'a MemoryGovernor,
    caps: Caps,
    /// Phase 6 Slice 6a Story 1: opt-in cooperative control, threaded into the one real drive via
    /// [`execute_profile_controlled`] instead of the bare, always-uncontrolled [`execute_profile`].
    /// `None, None` (every pre-6a caller) makes `run` byte-identical to before this field existed.
    cancel: Option<&'a grax_core::CancellationToken>,
    deadline: Option<grax_core::Deadline>,
}

impl ProfileWriteDrive<'_> {
    fn run(self, write: &WriteTxn<'_>) -> ProfileOutcome {
        let topo = StoreProductTopology::new(write.local_read());
        let catalog = RefCatalog::new(topo.read());
        execute_profile_inner_product(
            self.physical,
            self.scopes,
            topo.read(),
            &topo,
            &catalog,
            Some(write),
            Some(topo.read()),
            self.params,
            self.db,
            self.governor,
            self.caps,
            self.cancel,
            self.deadline,
        )
    }
}

/// [`execute_profile`] for the common single-statement case: takes ownership of `write` and
/// auto-commits on [`ProfileOutcome::Complete`] (ADR-064: "`PROFILE CREATE (…)` performs +
/// auto-commits the write"), rolling back on [`ProfileOutcome::Partial`]/[`ProfileOutcome::Failed`]
/// — the same unconditional commit-only-on-full-success discipline as
/// [`execute_write_and_commit`], for the identical reason (a partial, non-poisoning mutation must
/// never be durably persisted). A commit failure *after* a `Complete` outcome downgrades it to
/// `Partial`, carrying the commit error, rather than discarding the already-fully-run profile.
/// Delegates the actual drive-then-decide step to the private `drive_profile_write_once`, the structural
/// one-shot seam (see its doc): this function's own body contains exactly one call into it, passing
/// `write` by value so no owned handle to it survives here for a second call to reuse.
pub fn execute_profile_and_commit<'t>(
    physical: &PhysicalParsedStatement,
    scopes: &[BTreeMap<String, Slot>],
    write: WriteTxn<'t>,
    params: &HashMap<String, Value>,
    db: DatabaseId,
    governor: &MemoryGovernor,
    caps: Caps,
) -> ProfileOutcome {
    let drive = ProfileWriteDrive {
        physical,
        scopes,
        params,
        db,
        governor,
        caps,
        cancel: None,
        deadline: None,
    };
    drive_profile_write_once(write, move |write| drive.run(write))
}

/// [`execute_profile_and_commit`] plus opt-in cooperative cancellation/deadline control (Phase 6
/// Slice 6a Story 1) — the commit-owning counterpart of [`execute_profile_controlled`], mirroring
/// how [`execute_write_and_commit`] already threads `cancel`/`deadline` alongside
/// [`execute_write`]'s own. [`execute_profile_and_commit`] is now a `None, None` call into the same
/// [`ProfileWriteDrive`]/[`drive_profile_write_once`] machinery this function uses, so the
/// uncontrolled and controlled auto-commit-write paths can never drift apart. A cancelled/
/// deadline-aborted drive still rolls back through `drive_profile_write_once`'s existing
/// `Partial`/`Failed` arms — no partial mutation is ever committed.
#[allow(clippy::too_many_arguments)]
pub fn execute_profile_and_commit_controlled<'t>(
    physical: &PhysicalParsedStatement,
    scopes: &[BTreeMap<String, Slot>],
    write: WriteTxn<'t>,
    params: &HashMap<String, Value>,
    db: DatabaseId,
    governor: &MemoryGovernor,
    caps: Caps,
    cancel: Option<&grax_core::CancellationToken>,
    deadline: Option<grax_core::Deadline>,
) -> ProfileOutcome {
    let drive = ProfileWriteDrive {
        physical,
        scopes,
        params,
        db,
        governor,
        caps,
        cancel,
        deadline,
    };
    drive_profile_write_once(write, move |write| drive.run(write))
}

/// [`execute`] plus one query-log event (ADR-038). `src` is the
/// statement's original source text — needed only for [`crate::redact::normalize`]; `execute`
/// itself never sees or needs it (it operates on the already-lowered `physical`:
/// planning is a pure function of the *normalized* statement, not the raw one).
/// Logs unconditionally, whether `execute` succeeds or fails — never silently skipping the log on
/// an error path (ADR-038: "this extends to error and panic logs"). A `None, None` call into
/// [`execute_logged_controlled`] (Phase 6 Slice 2c), so the uncontrolled and controlled paths share
/// one execution and one log emission point.
#[allow(clippy::too_many_arguments)]
pub fn execute_logged<'t, R>(
    src: &str,
    physical: &PhysicalParsedStatement,
    scopes: &'t [BTreeMap<String, Slot>],
    topology: &'t StoreProductTopology<R>,
    catalog: &'t dyn Catalog,
    params: &'t HashMap<String, Value>,
    db: DatabaseId,
    governor: &'t MemoryGovernor,
    caps: Caps,
    ctx: QueryLogCtx<'_>,
) -> Result<ResultSet, ExecError>
where
    R: QueryReadProduct + TopologyReadProduct,
{
    execute_logged_controlled(
        src, physical, scopes, topology, catalog, params, db, governor, caps, ctx, None, None,
    )
}

/// Product-backed read execution plus exactly one query-log event.
#[allow(clippy::too_many_arguments)]
pub fn execute_logged_product<'t, R, T>(
    src: &str,
    physical: &PhysicalParsedStatement,
    scopes: &'t [BTreeMap<String, Slot>],
    read: &'t R,
    topology: &'t T,
    catalog: &'t dyn Catalog,
    params: &'t HashMap<String, Value>,
    db: DatabaseId,
    governor: &'t MemoryGovernor,
    caps: Caps,
    ctx: QueryLogCtx<'_>,
) -> Result<ResultSet, ExecError>
where
    R: QueryReadProduct,
    T: Topology + ?Sized,
{
    execute_logged_controlled_product(
        src, physical, scopes, read, topology, catalog, params, db, governor, caps, ctx, None, None,
    )
}

/// [`execute_logged`] plus opt-in cooperative cancellation/deadline control (Phase 6 Slice 2c) — the
/// read-side counterpart of [`execute_write`]'s existing `cancel`/`deadline` parameters (Phase 5
/// Slice 11a). [`execute_logged`] is now a `None, None` call into this function, so a controlled and
/// an uncontrolled read can never drift apart, and `Some`/`Some` is the only observable difference a
/// cancellation-aware caller sees. Logs unconditionally on success, cancellation, or any other
/// failure — never silently skipping the log on an error path (ADR-038).
#[allow(clippy::too_many_arguments)]
pub fn execute_logged_controlled<'t, R>(
    src: &str,
    physical: &PhysicalParsedStatement,
    scopes: &'t [BTreeMap<String, Slot>],
    topology: &'t StoreProductTopology<R>,
    catalog: &'t dyn Catalog,
    params: &'t HashMap<String, Value>,
    db: DatabaseId,
    governor: &'t MemoryGovernor,
    caps: Caps,
    ctx: QueryLogCtx<'_>,
    cancel: Option<&grax_core::CancellationToken>,
    deadline: Option<grax_core::Deadline>,
) -> Result<ResultSet, ExecError>
where
    R: QueryReadProduct + TopologyReadProduct,
{
    execute_logged_controlled_product(
        src,
        physical,
        scopes,
        topology.read(),
        topology,
        catalog,
        params,
        db,
        governor,
        caps,
        ctx,
        cancel,
        deadline,
    )
}

/// Product-backed controlled read execution plus exactly one query-log event.
#[allow(clippy::too_many_arguments)]
pub fn execute_logged_controlled_product<'t, R, T>(
    src: &str,
    physical: &PhysicalParsedStatement,
    scopes: &'t [BTreeMap<String, Slot>],
    read: &'t R,
    topology: &'t T,
    catalog: &'t dyn Catalog,
    params: &'t HashMap<String, Value>,
    db: DatabaseId,
    governor: &'t MemoryGovernor,
    caps: Caps,
    ctx: QueryLogCtx<'_>,
    cancel: Option<&grax_core::CancellationToken>,
    deadline: Option<grax_core::Deadline>,
) -> Result<ResultSet, ExecError>
where
    R: QueryReadProduct,
    T: Topology + ?Sized,
{
    let start = Instant::now();
    let profile = NoProfile;
    let result = execute_inner_product::<_, _, _, LocalRead<'t>>(
        physical, scopes, read, topology, catalog, params, db, governor, caps, None, None, cancel,
        deadline, &profile, false,
    );
    let outcome = result.as_ref().map(|rs| rs.rows.len() as u64);
    log_query(src, params, physical, start.elapsed(), outcome, ctx);
    result
}

/// [`execute_write`] plus opt-in cooperative cancellation/deadline control (Phase 6 Slice 4c, Story
/// 5) -- the write-side counterpart of [`execute_logged_controlled`]. [`execute_write_logged`] is
/// now a `None, None` call into this function, so a controlled and an uncontrolled write can never
/// drift apart, and `Some`/`Some` is the only observable difference a cancellation-aware caller sees.
#[allow(clippy::too_many_arguments)]
pub fn execute_write_logged_controlled<'t, R>(
    src: &str,
    physical: &PhysicalParsedStatement,
    scopes: &'t [BTreeMap<String, Slot>],
    topology: &'t StoreProductTopology<R>,
    catalog: &'t dyn Catalog,
    write: &'t WriteTxn<'t>,
    params: &'t HashMap<String, Value>,
    db: DatabaseId,
    governor: &'t MemoryGovernor,
    caps: Caps,
    ctx: QueryLogCtx<'_>,
    cancel: Option<&grax_core::CancellationToken>,
    deadline: Option<grax_core::Deadline>,
) -> Result<ResultSet, ExecError>
where
    R: QueryReadProduct + TopologyReadProduct + LocalTraversalReadProduct,
{
    execute_write_logged_controlled_product(
        src,
        physical,
        scopes,
        topology.read(),
        topology,
        catalog,
        topology.read(),
        write,
        params,
        db,
        governor,
        caps,
        ctx,
        cancel,
        deadline,
    )
}

/// Product-backed controlled write execution plus exactly one query-log event.
#[allow(clippy::too_many_arguments)]
pub fn execute_write_logged_controlled_product<'t, R, T, LR>(
    src: &str,
    physical: &PhysicalParsedStatement,
    scopes: &'t [BTreeMap<String, Slot>],
    read: &'t R,
    topology: &'t T,
    catalog: &'t dyn Catalog,
    local_read: &'t LR,
    write: &'t WriteTxn<'t>,
    params: &'t HashMap<String, Value>,
    db: DatabaseId,
    governor: &'t MemoryGovernor,
    caps: Caps,
    ctx: QueryLogCtx<'_>,
    cancel: Option<&grax_core::CancellationToken>,
    deadline: Option<grax_core::Deadline>,
) -> Result<ResultSet, ExecError>
where
    R: QueryReadProduct,
    T: Topology + ?Sized,
    LR: LocalTraversalReadProduct,
{
    let start = Instant::now();
    let result = execute_write_product(
        physical, scopes, read, topology, catalog, local_read, write, params, db, governor, caps,
        cancel, deadline,
    );
    let outcome = result.as_ref().map(|rs| rs.rows.len() as u64);
    log_query(src, params, physical, start.elapsed(), outcome, ctx);
    result
}

/// [`execute_write`] plus one query-log event — same shape/rationale as [`execute_logged`]. A
/// `None, None` call into [`execute_write_logged_controlled`] (Phase 6 Slice 4c, Story 5), so the
/// uncontrolled and controlled write paths share one execution and one log emission point.
#[allow(clippy::too_many_arguments)]
pub fn execute_write_logged<'t, R>(
    src: &str,
    physical: &PhysicalParsedStatement,
    scopes: &'t [BTreeMap<String, Slot>],
    topology: &'t StoreProductTopology<R>,
    catalog: &'t dyn Catalog,
    write: &'t WriteTxn<'t>,
    params: &'t HashMap<String, Value>,
    db: DatabaseId,
    governor: &'t MemoryGovernor,
    caps: Caps,
    ctx: QueryLogCtx<'_>,
) -> Result<ResultSet, ExecError>
where
    R: QueryReadProduct + TopologyReadProduct + LocalTraversalReadProduct,
{
    execute_write_logged_controlled(
        src, physical, scopes, topology, catalog, write, params, db, governor, caps, ctx, None,
        None,
    )
}

/// [`execute_write_and_commit`] plus one query-log event — same shape/rationale as
/// [`execute_logged`]. Timed around the *whole* call, including the commit/rollback it performs, so
/// the logged duration reflects the statement's full cost, not just the read/write compile+drive.
///
/// **Log-final-once (unchanged) + optional cooperative control (Phase 5 Slice 11a).** It still logs
/// the FINAL execute+commit result exactly once (a commit failure logs as an error via `result`), and
/// still consumes+commits the caller-owned `write` **without ever opening or reacquiring the write
/// gate**. `cancel`/`deadline` are threaded into the single [`execute_write_and_commit`] drive; a
/// cancelled/deadline-aborted drive returns `Err`, so the transaction rolls back (nothing durable) and
/// the single log event records the failure. Both `None` = byte-identical to the pre-11a path.
#[allow(clippy::too_many_arguments)]
pub fn execute_write_and_commit_logged<'t>(
    src: &str,
    physical: &PhysicalParsedStatement,
    scopes: &[BTreeMap<String, Slot>],
    write: WriteTxn<'t>,
    params: &HashMap<String, Value>,
    db: DatabaseId,
    governor: &MemoryGovernor,
    caps: Caps,
    ctx: QueryLogCtx<'_>,
    cancel: Option<&grax_core::CancellationToken>,
    deadline: Option<grax_core::Deadline>,
) -> Result<ResultSet, ExecError> {
    execute_write_and_commit_logged_with(
        src,
        physical,
        scopes,
        write,
        params,
        db,
        governor,
        caps,
        ctx,
        cancel,
        deadline,
        |_, _| (),
    )
    .map(|(result, ())| result)
}

/// Logged counterpart of [`execute_write_and_commit_with`].
#[allow(clippy::too_many_arguments)]
pub fn execute_write_and_commit_logged_with<'t, R>(
    src: &str,
    physical: &PhysicalParsedStatement,
    scopes: &[BTreeMap<String, Slot>],
    write: WriteTxn<'t>,
    params: &HashMap<String, Value>,
    db: DatabaseId,
    governor: &MemoryGovernor,
    caps: Caps,
    ctx: QueryLogCtx<'_>,
    cancel: Option<&grax_core::CancellationToken>,
    deadline: Option<grax_core::Deadline>,
    map: impl FnOnce(&ResultSet, &dyn Catalog) -> R,
) -> Result<(ResultSet, R), ExecError> {
    let start = Instant::now();
    let result = execute_write_and_commit_with(
        physical, scopes, write, params, db, governor, caps, cancel, deadline, map,
    );
    let outcome = result.as_ref().map(|(rs, _)| rs.rows.len() as u64);
    log_query(src, params, physical, start.elapsed(), outcome, ctx);
    result
}

/// Logged entry-aware counterpart of [`execute_write_and_commit_logged_with`] (Phase 5 Slice
/// 20.3-Q19). The `on_commit_entry` callback is passed through to `commit_with_entry` unchanged;
/// all other timing and log semantics are identical.
#[doc(hidden)]
#[allow(clippy::too_many_arguments)]
pub fn execute_write_and_commit_logged_with_entry<'t, R>(
    src: &str,
    physical: &PhysicalParsedStatement,
    scopes: &[BTreeMap<String, Slot>],
    write: WriteTxn<'t>,
    params: &HashMap<String, Value>,
    db: DatabaseId,
    governor: &MemoryGovernor,
    caps: Caps,
    ctx: QueryLogCtx<'_>,
    cancel: Option<&grax_core::CancellationToken>,
    deadline: Option<grax_core::Deadline>,
    map: impl FnOnce(&ResultSet, &dyn Catalog) -> R,
    on_commit_entry: impl FnOnce(),
) -> Result<(ResultSet, R), ExecError> {
    execute_write_and_commit_logged_with_fallible_entry(
        src,
        physical,
        scopes,
        write,
        params,
        db,
        governor,
        caps,
        ctx,
        cancel,
        deadline,
        map,
        || {
            on_commit_entry();
            Ok(())
        },
    )
}

/// [`execute_write_and_commit_logged_with_entry`] whose commit-entry callback may refuse (S3a-c
/// Story 8). A refusal aborts before the durable commit and surfaces as the callback's own
/// `StorageError`; timing and log semantics are otherwise identical, because both functions share
/// one body.
#[doc(hidden)]
#[allow(clippy::too_many_arguments)]
pub fn execute_write_and_commit_logged_with_fallible_entry<'t, R>(
    src: &str,
    physical: &PhysicalParsedStatement,
    scopes: &[BTreeMap<String, Slot>],
    write: WriteTxn<'t>,
    params: &HashMap<String, Value>,
    db: DatabaseId,
    governor: &MemoryGovernor,
    caps: Caps,
    ctx: QueryLogCtx<'_>,
    cancel: Option<&grax_core::CancellationToken>,
    deadline: Option<grax_core::Deadline>,
    map: impl FnOnce(&ResultSet, &dyn Catalog) -> R,
    on_commit_entry: impl FnOnce() -> Result<(), grax_storage::StorageError>,
) -> Result<(ResultSet, R), ExecError> {
    let start = Instant::now();
    let result = execute_write_and_commit_with_entry(
        physical,
        scopes,
        write,
        params,
        db,
        governor,
        caps,
        cancel,
        deadline,
        map,
        on_commit_entry,
    );
    let outcome = result.as_ref().map(|(rs, _)| rs.rows.len() as u64);
    log_query(src, params, physical, start.elapsed(), outcome, ctx);
    result
}

/// [`execute_profile`] plus one query-log event — same shape/rationale as [`execute_logged`].
/// `ProfileOutcome` (not a `Result`) is projected to the same `Result<u64, &ExecError>` shape
/// `crate::querylog::log_query` expects: [`ProfileOutcome::Complete`]'s row count on success,
/// [`ProfileOutcome::Partial`]/[`ProfileOutcome::Failed`]'s error otherwise.
#[allow(clippy::too_many_arguments)]
pub fn execute_profile_logged<'t, R>(
    src: &str,
    physical: &PhysicalParsedStatement,
    scopes: &'t [BTreeMap<String, Slot>],
    topology: &'t StoreProductTopology<R>,
    catalog: &'t dyn Catalog,
    params: &'t HashMap<String, Value>,
    db: DatabaseId,
    governor: &'t MemoryGovernor,
    caps: Caps,
    ctx: QueryLogCtx<'_>,
) -> ProfileOutcome
where
    R: QueryReadProduct + TopologyReadProduct,
{
    execute_profile_logged_read_product(
        src,
        physical,
        scopes,
        topology.read(),
        topology,
        catalog,
        params,
        db,
        governor,
        caps,
        ctx,
    )
}

/// Product-backed PROFILE execution plus exactly one query-log event.
#[allow(clippy::too_many_arguments)]
pub fn execute_profile_logged_product<'t, R, T, LR>(
    src: &str,
    physical: &PhysicalParsedStatement,
    scopes: &'t [BTreeMap<String, Slot>],
    read: &'t R,
    topology: &'t T,
    catalog: &'t dyn Catalog,
    write: Option<&'t WriteTxn<'t>>,
    local_read: Option<&'t LR>,
    params: &'t HashMap<String, Value>,
    db: DatabaseId,
    governor: &'t MemoryGovernor,
    caps: Caps,
    ctx: QueryLogCtx<'_>,
) -> ProfileOutcome
where
    R: QueryReadProduct,
    T: Topology + ?Sized,
    LR: LocalTraversalReadProduct,
{
    let start = Instant::now();
    let outcome = execute_profile_inner_product(
        physical, scopes, read, topology, catalog, write, local_read, params, db, governor, caps,
        None, None,
    );
    let for_log: Result<u64, &ExecError> = match &outcome {
        ProfileOutcome::Complete { result, .. } => Ok(result.rows.len() as u64),
        ProfileOutcome::Partial { error, .. } => Err(error),
        ProfileOutcome::Failed(error) => Err(error),
    };
    log_query(src, params, physical, start.elapsed(), for_log, ctx);
    outcome
}

/// Product-backed controlled PROFILE execution plus exactly one query-log event.
#[allow(clippy::too_many_arguments)]
pub fn execute_profile_logged_controlled_product<'t, R, T, LR>(
    src: &str,
    physical: &PhysicalParsedStatement,
    scopes: &'t [BTreeMap<String, Slot>],
    read: &'t R,
    topology: &'t T,
    catalog: &'t dyn Catalog,
    write: Option<&'t WriteTxn<'t>>,
    local_read: Option<&'t LR>,
    params: &'t HashMap<String, Value>,
    db: DatabaseId,
    governor: &'t MemoryGovernor,
    caps: Caps,
    ctx: QueryLogCtx<'_>,
    cancel: Option<&grax_core::CancellationToken>,
    deadline: Option<grax_core::Deadline>,
) -> ProfileOutcome
where
    R: QueryReadProduct,
    T: Topology + ?Sized,
    LR: LocalTraversalReadProduct,
{
    let start = Instant::now();
    let outcome = execute_profile_inner_product(
        physical, scopes, read, topology, catalog, write, local_read, params, db, governor, caps,
        cancel, deadline,
    );
    let for_log: Result<u64, &ExecError> = match &outcome {
        ProfileOutcome::Complete { result, .. } => Ok(result.rows.len() as u64),
        ProfileOutcome::Partial { error, .. } => Err(error),
        ProfileOutcome::Failed(error) => Err(error),
    };
    log_query(src, params, physical, start.elapsed(), for_log, ctx);
    outcome
}

/// Read-only convenience for product-backed PROFILE logging; its signature takes no local-write
/// capability.
#[allow(clippy::too_many_arguments)]
pub fn execute_profile_logged_read_product<'t, R, T>(
    src: &str,
    physical: &PhysicalParsedStatement,
    scopes: &'t [BTreeMap<String, Slot>],
    read: &'t R,
    topology: &'t T,
    catalog: &'t dyn Catalog,
    params: &'t HashMap<String, Value>,
    db: DatabaseId,
    governor: &'t MemoryGovernor,
    caps: Caps,
    ctx: QueryLogCtx<'_>,
) -> ProfileOutcome
where
    R: QueryReadProduct,
    T: Topology + ?Sized,
{
    execute_profile_logged_product::<_, _, LocalRead<'t>>(
        src, physical, scopes, read, topology, catalog, None, None, params, db, governor, caps, ctx,
    )
}

/// [`execute_profile_logged`] plus opt-in cooperative cancellation/deadline control (Phase 6 Slice
/// 6a Story 1) — calls [`execute_profile_controlled`] instead of the bare, always-uncontrolled
/// [`execute_profile`], but is otherwise byte-identical: same timing, same `ProfileOutcome`-to-
/// `Result<u64, &ExecError>` projection, same one `log_query` emission on every path (ADR-038).
/// `execute_profile_logged` — and, through it, `grax-query::dispatch`'s existing production
/// `PROFILE` lane — is untouched and keeps calling the uncontrolled path.
#[allow(clippy::too_many_arguments)]
pub fn execute_profile_logged_controlled<'t, R>(
    src: &str,
    physical: &PhysicalParsedStatement,
    scopes: &'t [BTreeMap<String, Slot>],
    topology: &'t StoreProductTopology<R>,
    catalog: &'t dyn Catalog,
    params: &'t HashMap<String, Value>,
    db: DatabaseId,
    governor: &'t MemoryGovernor,
    caps: Caps,
    ctx: QueryLogCtx<'_>,
    cancel: Option<&grax_core::CancellationToken>,
    deadline: Option<grax_core::Deadline>,
) -> ProfileOutcome
where
    R: QueryReadProduct + TopologyReadProduct,
{
    let start = Instant::now();
    let outcome = execute_profile_controlled(
        physical, scopes, topology, catalog, params, db, governor, caps, cancel, deadline,
    );
    let for_log: Result<u64, &ExecError> = match &outcome {
        ProfileOutcome::Complete { result, .. } => Ok(result.rows.len() as u64),
        ProfileOutcome::Partial { error, .. } => Err(error),
        ProfileOutcome::Failed(error) => Err(error),
    };
    log_query(src, params, physical, start.elapsed(), for_log, ctx);
    outcome
}

/// [`execute_profile_and_commit`] plus one query-log event — same shape/rationale as
/// [`execute_write_and_commit_logged`].
#[allow(clippy::too_many_arguments)]
pub fn execute_profile_and_commit_logged<'t>(
    src: &str,
    physical: &PhysicalParsedStatement,
    scopes: &[BTreeMap<String, Slot>],
    write: WriteTxn<'t>,
    params: &HashMap<String, Value>,
    db: DatabaseId,
    governor: &MemoryGovernor,
    caps: Caps,
    ctx: QueryLogCtx<'_>,
) -> ProfileOutcome {
    let start = Instant::now();
    let outcome = execute_profile_and_commit(physical, scopes, write, params, db, governor, caps);
    let for_log: Result<u64, &ExecError> = match &outcome {
        ProfileOutcome::Complete { result, .. } => Ok(result.rows.len() as u64),
        ProfileOutcome::Partial { error, .. } => Err(error),
        ProfileOutcome::Failed(error) => Err(error),
    };
    log_query(src, params, physical, start.elapsed(), for_log, ctx);
    outcome
}

/// [`execute_profile_and_commit_logged`] plus opt-in cooperative cancellation/deadline control
/// (Phase 6 Slice 6a Story 1) — calls [`execute_profile_and_commit_controlled`] instead of the
/// bare, always-uncontrolled [`execute_profile_and_commit`], but is otherwise byte-identical.
/// `execute_profile_and_commit_logged` — and, through it, `grax-query::dispatch`'s existing
/// production `PROFILE`-wrapped-write lane — is untouched and keeps calling the uncontrolled path.
#[allow(clippy::too_many_arguments)]
pub fn execute_profile_and_commit_logged_controlled<'t>(
    src: &str,
    physical: &PhysicalParsedStatement,
    scopes: &[BTreeMap<String, Slot>],
    write: WriteTxn<'t>,
    params: &HashMap<String, Value>,
    db: DatabaseId,
    governor: &MemoryGovernor,
    caps: Caps,
    ctx: QueryLogCtx<'_>,
    cancel: Option<&grax_core::CancellationToken>,
    deadline: Option<grax_core::Deadline>,
) -> ProfileOutcome {
    let start = Instant::now();
    let outcome = execute_profile_and_commit_controlled(
        physical, scopes, write, params, db, governor, caps, cancel, deadline,
    );
    let for_log: Result<u64, &ExecError> = match &outcome {
        ProfileOutcome::Complete { result, .. } => Ok(result.rows.len() as u64),
        ProfileOutcome::Partial { error, .. } => Err(error),
        ProfileOutcome::Failed(error) => Err(error),
    };
    log_query(src, params, physical, start.elapsed(), for_log, ctx);
    outcome
}

/// The fully-compiled, not-yet-driven form of a statement: the operator tree plus everything
/// [`MaterializeResults`] needs to drive it, and (for [`crate::execute_profile`]'s benefit) the
/// [`Compiler::node_groups`] correlation table and the total allocated operator count. Splitting
/// "compile" from "drive" (below) is what lets profile execution compile *twice* — once throwaway,
/// just to learn `n_ops` before it can size a [`grax_traverse::CollectProfile`], once for real — and
/// drive the resulting tree exactly **once**.
struct CompiledQuery<'t, P: ProfileSink + 't> {
    root: BoxedOp<'t, P>,
    frame: Frame,
    mat_id: OpId,
    outputs: Vec<usize>,
    columns: Vec<String>,
    node_groups: Vec<Vec<OpId>>,
    n_ops: u16,
}

/// Compile (but do not drive) `physical` into a [`CompiledQuery`]. Pulled out of the old
/// `execute_inner` so [`crate::execute_profile`] can compile once throwaway (to size
/// [`grax_traverse::CollectProfile`], see [`CompiledQuery`]'s doc) and once for real, while
/// the ordinary read/write entrypoints still compile-then-drive in a single call.
/// `profile` has its own lifetime `'p`, independent of `'t`: it is only ever read *during*
/// compilation (`Compiler::profile`'s doc) and never stored into the returned [`CompiledQuery`], so
/// it need not live as long as `topology`/`scopes`/etc — this is what lets
/// [`crate::execute_profile`]'s throwaway first pass hand in a `NoProfile` local that is dropped at
/// the end of that pass, well before `'t`'s borrows (of `topology` and friends) end.
#[allow(clippy::too_many_arguments)]
#[cfg(test)]
fn compile_query_read_only<'t, 'p, P, R>(
    physical: &'t PhysicalParsedStatement,
    scopes: &'t [BTreeMap<String, Slot>],
    topology: &'t StoreProductTopology<R>,
    catalog: &'t dyn Catalog,
    params: &'t HashMap<String, Value>,
    param_cache: &'t ParamCache,
    db: DatabaseId,
    governor: &'t MemoryGovernor,
    caps: Caps,
    cancel: Option<&CancellationToken>,
    deadline: Option<Deadline>,
    profile: &'p P,
    timed: bool,
) -> Result<CompiledQuery<'t, P>, ExecError>
where
    P: ProfileSink + 't,
    R: QueryReadProduct + TopologyReadProduct,
{
    compile_query_product::<_, _, _, LocalRead<'t>>(
        physical,
        scopes,
        topology.read(),
        topology,
        catalog,
        params,
        param_cache,
        db,
        governor,
        caps,
        None,
        None,
        cancel,
        deadline,
        profile,
        timed,
        Threads::Each(1),
    )
}

/// What the parts of a split fold are compiled from.
pub(crate) struct SplitPlan {
    pub(crate) input: PhysicalPlan,
    items: Vec<AggregateItem>,
    /// The node grouped by, and the key that is unique to each, as the statement's own thread
    /// found it.
    by_node: Option<(Slot, Option<usize>)>,
    sorted: Vec<Expr>,
    base_slots: usize,
    read_slots: HashSet<usize>,
    /// The node whose keys the checks take to be read for every row once told so.
    keys_each_row: Option<usize>,
    /// Whether the input's last step closes the segment's pattern.
    closes: bool,
    terminal: bool,
}

/// One part's pipeline: the aggregation, its input over the label's nodes with ids in a range,
/// and the frame the two share.
pub(crate) struct PartPipeline<'t> {
    pub(crate) aggregate: Aggregate<'t, NoProfile>,
    pub(crate) input: Box<dyn Operator<NoProfile> + 't>,
    pub(crate) frame: Frame,
}

/// Compiles one part's pipeline, on the thread that folds it.
#[allow(clippy::too_many_arguments)]
pub(crate) fn compile_part<'t>(
    plan: &'t SplitPlan,
    ids: RangeInclusive<u64>,
    // What the part's scan of those ids gives.
    tally: &'t RangeTally,
    topology: &'t StoreProductTopology<SnapshotRead>,
    // The caching one: a bare catalog reads the dictionary for every row that reads a property.
    catalog: &'t StatementCatalog<'t>,
    scope: &'t BTreeMap<String, Slot>,
    next_scope: Option<&'t BTreeMap<String, Slot>>,
    params: &'t HashMap<String, Value>,
    param_cache: &'t ParamCache,
    db: DatabaseId,
    governor: &'t MemoryGovernor,
    caps: Caps,
    cancel: Option<CancellationToken>,
    deadline: Option<Deadline>,
    label_bitmaps: Rc<RefCell<LabelBitmaps<'t, SnapshotRead>>>,
    parameter_sets: ParameterSets,
) -> Result<PartPipeline<'t>, ExecError> {
    let mut cx: Compiler<'t, '_, NoProfile, SnapshotRead, _, LocalRead<'t>> = Compiler::over(
        topology.read(),
        topology,
        catalog,
        params,
        param_cache,
        db,
        governor,
        caps,
        &NoProfile,
        label_bitmaps,
        plan.read_slots.clone(),
        plan.base_slots,
    );
    cx.cancel = cancel;
    cx.deadline = deadline;
    cx.parameter_sets = parameter_sets;
    cx.scan_between = Some((ids, tally));
    cx.keys_each_row = plan.keys_each_row.map(|slot| (slot, Rc::default()));
    // Compared by address, so taken in the copy of the plan that is compiled here.
    if plan.closes {
        cx.last_step = last_step(&plan.input).map_or(std::ptr::null(), std::ptr::from_ref);
    }
    cx.cur_scope = scope;
    cx.next_scope = next_scope;
    cx.terminal = plan.terminal;
    let child = cx.compile_plan(&plan.input)?;
    cx.sorted_items = plan.sorted.clone();
    let group = cx.begin_node();
    let (mut aggregate, ..) = cx.build_aggregate(group, child, &plan.items, plan.by_node)?;
    let input = aggregate.take_input().expect("a new aggregation");
    let max_path_edges = caps.max_path_len.saturating_add(cx.rel_count);
    Ok(PartPipeline {
        aggregate,
        input,
        frame: Frame::new(cx.next_slot, max_path_edges),
    })
}

#[allow(clippy::too_many_arguments)]
fn compile_query_product<'t, 'p, P, R, T, LR>(
    physical: &'t PhysicalParsedStatement,
    scopes: &'t [BTreeMap<String, Slot>],
    read: &'t R,
    topology: &'t T,
    catalog: &'t dyn Catalog,
    params: &'t HashMap<String, Value>,
    param_cache: &'t ParamCache,
    db: DatabaseId,
    governor: &'t MemoryGovernor,
    caps: Caps,
    write: Option<&'t WriteTxn<'t>>,
    local_read: Option<&'t LR>,
    cancel: Option<&CancellationToken>,
    deadline: Option<Deadline>,
    profile: &'p P,
    timed: bool,
    threads: Threads,
) -> Result<CompiledQuery<'t, P>, ExecError>
where
    P: ProfileSink + 't,
    R: QueryReadProduct,
    T: Topology + ?Sized,
    LR: LocalTraversalReadProduct,
{
    let query = match &physical.statement {
        PhysicalStatement::Query(q) => q.as_ref(),
        PhysicalStatement::CreateIndex(_) | PhysicalStatement::DropIndex(_) => {
            // Any arrival here came through `execute`/`execute_write`/`execute_write_and_commit`/
            // `execute_profile`, all of which are `WriteTxn`/read-product-shaped — never the right
            // entrypoint for DDL (see `crate::ddl`'s top doc). A live `write` specifically means a
            // `WriteTxn` is in play, which index DDL must never touch (ADR: auto-commit only) —
            // surface that as the named boundary error rather than the generic `Unsupported`.
            return Err(if write.is_some() {
                ExecError::DdlRequiresAutoCommit
            } else {
                ExecError::Unsupported(DDL_VIA_NON_DDL_ENTRYPOINT)
            });
        }
    };

    // Every `$name` the statement uses must be bound now (the binder deferred this to execution).
    let mut uses = Uses::default();
    let mut read_slots = Vec::new();
    for (seg, scope) in query.segments.iter().zip(scopes) {
        collect_params_plan(seg, &mut uses);
        read_slots.push(
            uses.read
                .drain()
                .filter_map(|name| Some(scope.get(&name)?.0))
                .collect::<HashSet<_>>(),
        );
    }
    for name in &uses.params {
        if !params.contains_key(name) {
            return Err(ExecError::UnknownParameter(name.clone()));
        }
    }

    let base_slots = 1 + max_slot(query, scopes);
    // Only a read of one committed snapshot can be folded in parts.
    let split = if threads.may_split() && !writes(physical) && local_read.is_none() {
        read.as_snapshot().map(|read| SplitBy { read, threads })
    } else {
        None
    };
    let label_bitmaps = Rc::new(RefCell::new(LabelBitmaps::new(
        read,
        governor,
        cancel.cloned(),
        deadline,
        !writes(physical) && read.reads_one_snapshot(),
    )));
    let mut cx = Compiler::over(
        read,
        topology,
        catalog,
        params,
        param_cache,
        db,
        governor,
        caps,
        profile,
        label_bitmaps,
        HashSet::new(),
        base_slots,
    );
    cx.split = split;
    cx.write = write;
    cx.local_read = local_read;
    cx.cancel = cancel.cloned();
    cx.deadline = deadline;
    cx.writing = writes(physical);
    cx.timed = timed;

    let n = query.segments.len();
    let mut prev: Option<BoxedOp<'t, P>> = None;
    for (i, seg) in query.segments.iter().enumerate() {
        cx.incoming = prev.take();
        cx.read_slots = std::mem::take(&mut read_slots[i]);
        cx.last_step = last_step(seg).map_or(std::ptr::null(), std::ptr::from_ref);
        cx.keys_each_row = grouped_by_node(seg).map(|slot| (slot.0, Rc::default()));
        cx.cur_scope = &scopes[i];
        cx.next_scope = scopes.get(i + 1);
        cx.terminal = i + 1 == n;
        cx.ends_in_delete = cx.terminal && matches!(seg, PhysicalPlan::Delete { .. });
        prev = Some(cx.compile_plan(seg)?);
    }
    let mut root = prev.expect("a query has at least one segment");
    if !cx.writes.is_empty() {
        root = Box::new(AfterWrites::new(std::mem::take(&mut cx.writes), root));
    }

    let total_slots = cx.next_slot;
    let max_path_edges = cx.caps.max_path_len.saturating_add(cx.rel_count);
    let frame = Frame::new(total_slots, max_path_edges);
    // The terminal `MaterializeResults` is never rendered by `explain::render_plan` (the hydration
    // boundary is implicit, not a plan-document node) — its id is therefore never grouped/`Timed`,
    // matching that it has no `PlanNode` to annotate either.
    let mat_id = cx.fresh_id();
    let outputs = std::mem::take(&mut cx.outputs);
    let columns = std::mem::take(&mut cx.columns);
    let node_groups = std::mem::take(&mut cx.node_groups);
    let n_ops = cx.next_id;

    Ok(CompiledQuery {
        root,
        frame,
        mat_id,
        outputs,
        columns,
        node_groups,
        n_ops,
    })
}

/// The **one** place an [`ExecSink`] is delivered from a driven terminal (Phase 5 Slice 07c). Drives
/// a *prebuilt* [`MaterializeResults`] through the Slice 06b reserve-before-hydrate path
/// ([`MaterializeResults::into_batch`], which owns the [`Caps::max_rows`] enforcement the
/// pre-Slice-06c inline collect loop did) and calls [`ExecSink::accept_rows`] **exactly once** on
/// success — handing over the produced columns and the owned, `Send + 'static` [`grax_core::RowBatch`].
/// On any failure it returns `Err` without ever calling `accept_rows` (Slice 06b's own RAII releases
/// whatever partial `OutputChannel` reservation was taken).
///
/// This is the shared core behind **both** execution paths, so there is exactly one delivery
/// contract (one `into_batch`, one `accept_rows`), never a parallel one: the compiled-statement path
/// ([`drive_into_sink`], which builds the terminal from a [`CompiledQuery`]) and the fluent path
/// ([`drive_plan_into_sink`], which builds the terminal from a [`grax_traverse::Plan`]) both funnel
/// their [`MaterializeResults`] through here.
fn drive_materialize_into_sink<'t, P, R>(
    mat: MaterializeResults<'t, P, R>,
    columns: Vec<String>,
    ctx: &ExecCtx<'_, P>,
    sink: &mut impl ExecSink,
) -> Result<(), ExecError>
where
    P: ProfileSink + 't,
    R: QueryReadProduct,
{
    // `into_batch` enforces `Caps::max_rows` and the reserve-before-hydrate order internally; on
    // success it yields exactly one owned batch, delivered to the sink once. `?` converts a
    // `TraverseError` (including the `Cap("max_rows")` breach) into `ExecError::Traverse`.
    let batch = mat.into_batch(ctx)?;
    sink.accept_rows(columns, batch);
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn drive_into_sink_product<'t, 'p, P, R>(
    compiled: CompiledQuery<'t, P>,
    read: &'t R,
    db: DatabaseId,
    governor: &'t MemoryGovernor,
    caps: Caps,
    cancel: Option<&grax_core::CancellationToken>,
    deadline: Option<grax_core::Deadline>,
    profile: &'p P,
    sink: &mut impl ExecSink,
) -> Result<(), ExecError>
where
    P: ProfileSink + 't,
    R: QueryReadProduct,
{
    let mut ctx = ExecCtx::new(profile, governor, caps);
    if let Some(token) = cancel {
        ctx = ctx.with_cancel(token.clone());
    }
    if let Some(deadline) = deadline {
        ctx = ctx.with_deadline(deadline);
    }
    let mat = MaterializeResults::from_product(
        compiled.mat_id,
        compiled.root,
        read,
        db,
        compiled.outputs,
        compiled.frame,
    );
    drive_materialize_into_sink(mat, compiled.columns, &ctx, sink)
}

/// The public prebuilt-[`Plan`](grax_traverse::Plan)-to-[`ExecSink`] driver Phase 5 Slice 07c
/// introduces — the seam the `grax` facade's fluent API drives a raw fluent plan through. It
/// materializes the caller's already-built `plan` over `frame` and delivers the result through the
/// **same** `drive_materialize_into_sink` core `drive_into_sink` uses, so a fluent plan and a
/// compiled statement reach one identical reserve-before-hydrate + `ExecSink` contract (never a
/// second, parallel drive path). `plan.materialize` binds the terminal's `outputs` and hydration
/// happens exactly once inside `into_batch`; on any failure `accept_rows` is never called.
///
/// `pub`, like [`execute_into_sink`]: the facade (a separate crate) cannot reach the private
/// `drive_materialize_into_sink`, and every parameter type is already public ([`grax_traverse::Plan`]/
/// [`grax_traverse::Frame`]/[`Caps`]/[`ExecSink`] are all `pub`), so this leaks no new type. `profile`
/// carries its own lifetime `'p` (independent of the topology borrow `'t`), mirroring
/// `drive_into_sink`/`compile_query`.
#[allow(clippy::too_many_arguments)]
pub fn drive_plan_into_sink<'t, 'p, P, T>(
    plan: grax_traverse::Plan<'t, P, T>,
    db: DatabaseId,
    outputs: Vec<usize>,
    columns: Vec<String>,
    frame: Frame,
    governor: &'t MemoryGovernor,
    caps: Caps,
    profile: &'p P,
    sink: &mut impl ExecSink,
) -> Result<(), ExecError>
where
    P: ProfileSink + 't,
    T: grax_traverse::PlanTopology + ?Sized,
{
    let ctx = ExecCtx::new(profile, governor, caps);
    let mat = plan.materialize(db, outputs, frame);
    drive_materialize_into_sink(mat, columns, &ctx, sink)
}

/// The public compile-and-drive-into-a-sink seam Slice 06c introduces (ADR-033). Compiles the
/// already-bound `physical` via `compile_query`, then drives it through `drive_into_sink`,
/// delivering the sole produced [`grax_core::RowBatch`] to `sink` exactly once on success. This
/// convenience entry point is read-only; write execution uses the product API with capabilities
/// derived from one [`WriteTxn`]. It takes the same already-bound inputs [`execute`] does
/// (`physical`/`scopes` come straight off
/// a public [`crate::PreparedStatement`], built via the public [`crate::prepare_statement`]) plus the
/// profiling sink — every parameter type is already public, so an out-of-crate caller (an integration
/// test, or a future channel-backed adapter that converges on this one primitive rather than
/// reimplementing compile+drive+materialize) can call it directly. `pub` for exactly that
/// reachability reason.
///
/// `execute`/`execute_write` funnel through here (via `execute_inner`) with `P = NoProfile`,
/// `timed = false`, and a batch-capturing sink; [`execute_profile`] keeps its own compile-twice/
/// drive-once discipline and calls `drive_into_sink` directly (it cannot call this function
/// itself, which compiles only once) — which is why the two layers are split.
///
/// **Optional cooperative control (Phase 5 Slice 11a).** `cancel`/`deadline` are forwarded to the
/// [`drive_into_sink`] drive and observed per-row by [`MaterializeResults::into_batch`] /
/// [`ExecCtx::check_control`] (cancel-first); both `None` = byte-identical to pre-11a (the read path,
/// `execute`, always passes `None, None`).
#[allow(clippy::too_many_arguments)]
pub fn execute_into_sink<'t, 'p, P, R>(
    physical: &PhysicalParsedStatement,
    scopes: &'t [BTreeMap<String, Slot>],
    topology: &'t StoreProductTopology<R>,
    catalog: &'t dyn Catalog,
    params: &'t HashMap<String, Value>,
    db: DatabaseId,
    governor: &'t MemoryGovernor,
    caps: Caps,
    cancel: Option<&grax_core::CancellationToken>,
    deadline: Option<grax_core::Deadline>,
    profile: &'p P,
    timed: bool,
    sink: &mut impl ExecSink,
) -> Result<(), ExecError>
where
    P: ProfileSink + 't,
    R: QueryReadProduct + TopologyReadProduct,
{
    execute_into_sink_product::<_, _, _, LocalRead<'t>>(
        physical,
        scopes,
        topology.read(),
        topology,
        catalog,
        params,
        db,
        governor,
        caps,
        None,
        None,
        cancel,
        deadline,
        profile,
        timed,
        sink,
    )
}

#[allow(clippy::too_many_arguments)]
pub fn execute_into_sink_product<'t, 'p, P, R, T, LR>(
    physical: &PhysicalParsedStatement,
    scopes: &'t [BTreeMap<String, Slot>],
    read: &'t R,
    topology: &'t T,
    catalog: &'t dyn Catalog,
    params: &'t HashMap<String, Value>,
    db: DatabaseId,
    governor: &'t MemoryGovernor,
    caps: Caps,
    write: Option<&'t WriteTxn<'t>>,
    local_read: Option<&'t LR>,
    cancel: Option<&grax_core::CancellationToken>,
    deadline: Option<grax_core::Deadline>,
    profile: &'p P,
    timed: bool,
    sink: &mut impl ExecSink,
) -> Result<(), ExecError>
where
    P: ProfileSink + 't,
    R: QueryReadProduct,
    T: Topology + ?Sized,
    LR: LocalTraversalReadProduct,
{
    // One compile per call, so a call-local cache is sufficient here (see `ParamCache`'s own doc —
    // cross-compile sharing only matters for `execute_profile_inner`'s two independent compiles).
    let _records = StatementRecords(read);
    let param_cache = ParamCache::default();
    let names = StatementCatalog::new(catalog, writes(physical));
    let compiled = compile_query_product(
        physical,
        scopes,
        read,
        topology,
        &names,
        params,
        &param_cache,
        db,
        governor,
        caps,
        write,
        local_read,
        cancel,
        deadline,
        profile,
        timed,
        Threads::Each(1),
    )?;
    drive_into_sink_product(
        compiled, read, db, governor, caps, cancel, deadline, profile, sink,
    )
}

/// Drive an already-[`compile_query`]d tree as a bounded, cancellable **multi-batch** stream through
/// the SAME reserve-before-hydrate core the one-shot [`drive_into_sink`] uses — here via
/// [`MaterializeResults::drive_chunked`] instead of [`MaterializeResults::into_batch`]. Delivers the
/// columns to `sink` exactly once (up front, even for an empty result), then a
/// [`grax_core::RowBatch`] per non-empty chunk (each ≤ `batch_rows`). When `cancel` is `Some`, its
/// token is attached to the [`ExecCtx`] via [`ExecCtx::with_cancel`] and observed per-row/per-chunk
/// inside `drive_chunked`; on cancellation the drive stops with `TraverseError::Cancelled`, surfaced
/// here as [`ExecError::Traverse`] (whose `code()` is [`grax_core::ErrorCode::Cancelled`]).
///
/// Plain-private like [`drive_into_sink`]: its caller ([`execute_chunked_into_sink`]) lives in this
/// module, and a crate-visible signature would needlessly leak the module-private [`CompiledQuery`].
#[allow(clippy::too_many_arguments)]
fn drive_compiled_chunked_product<'t, 'p, P, R>(
    compiled: CompiledQuery<'t, P>,
    read: &'t R,
    db: DatabaseId,
    governor: &'t MemoryGovernor,
    caps: Caps,
    cancel: Option<grax_core::CancellationToken>,
    batch_rows: NonZeroUsize,
    profile: &'p P,
    sink: &mut impl ChunkSink,
) -> Result<(), ExecError>
where
    P: ProfileSink + 't,
    R: QueryReadProduct,
{
    let ctx = match cancel {
        Some(token) => ExecCtx::new(profile, governor, caps).with_cancel(token),
        None => ExecCtx::new(profile, governor, caps),
    };
    let mat = MaterializeResults::from_product(
        compiled.mat_id,
        compiled.root,
        read,
        db,
        compiled.outputs,
        compiled.frame,
    );
    // Columns are delivered exactly once, up front — before any batch, and regardless of row count
    // (an empty result yields zero batches from `drive_chunked` but still reports its columns), so a
    // streaming consumer always learns the shape of the result even when it is empty.
    sink.columns(compiled.columns);
    // `drive_chunked` reserve-before-hydrates each chunk independently and enforces `Caps::max_rows`
    // cumulatively; `?` converts a `TraverseError` (a `Cancelled`, `Cap`, or `Resource`/hydrate
    // failure) into `ExecError::Traverse`. `on_batch` is infallible (Slice 08a's single-stop-path
    // invariant): a chunked consumer that wants to stop early cancels the token, never fails the
    // callback.
    mat.drive_chunked(&ctx, batch_rows, |b| sink.batch(b))?;
    Ok(())
}

/// The public compile-and-drive-into-a-[`ChunkSink`] seam (Phase 5 Slice 08a) — the bounded,
/// cancellable, multi-batch analog of the one-shot [`execute_into_sink`]. Compiles the already-bound
/// `physical` via `compile_query` with **`write: None`**, then drives it as a stream through
/// `drive_compiled_chunked`: `sink.columns` once, then one [`grax_core::RowBatch`] per non-empty
/// chunk (each ≤ `batch_rows`).
///
/// **Read-only by construction.** Passing `write: None` to `compile_query` sends a write clause
/// (`CREATE`/`SET`/`REMOVE`/`DELETE`) and index DDL through the same typed deferral as the read pipeline
/// ([`execute`]) does — a [`WriteTxn`] is never threaded through the chunked seam, so streaming is
/// strictly a read capability (writes/fluent stay eager/collected). `cancel`, when `Some`, is
/// observed cooperatively per-row/per-chunk; a fired token stops the drive with an [`ExecError`]
/// whose `code()` is [`grax_core::ErrorCode::Cancelled`].
///
/// `pub` for the same reachability reason [`execute_into_sink`] is: Slice 08c's out-of-crate producer
/// calls it, and every parameter type (`&PhysicalParsedStatement`, scopes,
/// [`StoreProductTopology`], the
/// [`Catalog`] trait object, params, [`Caps`], [`grax_core::CancellationToken`], [`NonZeroUsize`], the
/// profiling sink, and the [`ChunkSink`] bound) is already public. `profile` carries its own lifetime
/// `'p` (independent of the topology borrow `'t`), mirroring [`execute_into_sink`]/`compile_query`.
#[allow(clippy::too_many_arguments)]
pub fn execute_chunked_into_sink<'t, 'p, P, R>(
    physical: &PhysicalParsedStatement,
    scopes: &'t [BTreeMap<String, Slot>],
    topology: &'t StoreProductTopology<R>,
    catalog: &'t dyn Catalog,
    params: &'t HashMap<String, Value>,
    db: DatabaseId,
    governor: &'t MemoryGovernor,
    caps: Caps,
    cancel: Option<grax_core::CancellationToken>,
    batch_rows: NonZeroUsize,
    profile: &'p P,
    sink: &mut impl ChunkSink,
) -> Result<(), ExecError>
where
    P: ProfileSink + 't,
    R: QueryReadProduct + TopologyReadProduct,
{
    execute_chunked_into_sink_product(
        physical,
        scopes,
        topology.read(),
        topology,
        catalog,
        params,
        db,
        governor,
        caps,
        cancel,
        batch_rows,
        profile,
        sink,
    )
}

#[allow(clippy::too_many_arguments)]
pub fn execute_chunked_into_sink_product<'t, 'p, P, R, T>(
    physical: &PhysicalParsedStatement,
    scopes: &'t [BTreeMap<String, Slot>],
    read: &'t R,
    topology: &'t T,
    catalog: &'t dyn Catalog,
    params: &'t HashMap<String, Value>,
    db: DatabaseId,
    governor: &'t MemoryGovernor,
    caps: Caps,
    cancel: Option<grax_core::CancellationToken>,
    batch_rows: NonZeroUsize,
    profile: &'p P,
    sink: &mut impl ChunkSink,
) -> Result<(), ExecError>
where
    P: ProfileSink + 't,
    R: QueryReadProduct,
    T: Topology + ?Sized,
{
    chunked_into_sink(
        physical,
        scopes,
        read,
        topology,
        catalog,
        params,
        db,
        governor,
        caps,
        cancel,
        batch_rows,
        profile,
        sink,
        Threads::Each(1),
    )
}

#[allow(clippy::too_many_arguments)]
fn chunked_into_sink<'t, 'p, P, R, T>(
    physical: &PhysicalParsedStatement,
    scopes: &'t [BTreeMap<String, Slot>],
    read: &'t R,
    topology: &'t T,
    catalog: &'t dyn Catalog,
    params: &'t HashMap<String, Value>,
    db: DatabaseId,
    governor: &'t MemoryGovernor,
    caps: Caps,
    cancel: Option<grax_core::CancellationToken>,
    batch_rows: NonZeroUsize,
    profile: &'p P,
    sink: &mut impl ChunkSink,
    threads: Threads,
) -> Result<(), ExecError>
where
    P: ProfileSink + 't,
    R: QueryReadProduct,
    T: Topology + ?Sized,
{
    // `write: None` — streaming is strictly read-only (see this function's doc); a write clause or DDL
    // takes `compile_query`'s typed deferral without mutation. One
    // compile per call, so a call-local cache is sufficient (see `ParamCache`'s own doc).
    let _records = StatementRecords(read);
    let param_cache = ParamCache::default();
    let names = StatementCatalog::new(catalog, writes(physical));
    let compiled = compile_query_product(
        physical,
        scopes,
        read,
        topology,
        &names,
        params,
        &param_cache,
        db,
        governor,
        caps,
        None,
        None::<&LocalRead<'t>>,
        cancel.as_ref(),
        None,
        profile,
        false,
        threads,
    )?;
    drive_compiled_chunked_product(
        compiled, read, db, governor, caps, cancel, batch_rows, profile, sink,
    )
}

/// A private [`ChunkSink`] wrapper for [`execute_chunked_into_sink_logged`]: it forwards every
/// `columns`/`batch` call to the wrapped sink unchanged while tallying the total delivered row count
/// (summing `batch.rows().len()` across all chunks) — the streaming analog of the eager path's
/// `rs.rows.len()`. Doing the tally here gives the query-log wrapper below a single, faithful row
/// count to log, so the streaming event matches `execute_logged`'s in KIND (one redacted event per
/// statement carrying row count + status + duration).
struct CountingChunkSink<'s, S: ChunkSink> {
    inner: &'s mut S,
    rows: u64,
}

impl<S: ChunkSink> ChunkSink for CountingChunkSink<'_, S> {
    fn columns(&mut self, columns: Vec<String>) {
        self.inner.columns(columns);
    }
    fn batch(&mut self, batch: grax_core::RowBatch) {
        self.rows = self.rows.saturating_add(batch.rows().len() as u64);
        self.inner.batch(batch);
    }
}

/// [`execute_chunked_into_sink`] plus one query-log event (ADR-038) — the bounded, cancellable,
/// multi-batch analog of [`execute_logged`], closing Slice 08b's deferred streaming query-log gap
/// (Phase 5 Slice 08c). Times the whole chunked drive, tallies the total delivered row count through
/// a private `CountingChunkSink`, and emits exactly one redacted event via `crate::querylog::log_query`
/// whether the drive succeeds or fails — the SAME single emission point inside `grax-query` that
/// [`execute_logged`] uses (`log_query` is `pub(crate)`, not facade-reachable), so streaming reaches
/// query-log parity in KIND without a second emitter. Logs unconditionally on both the `Ok` and `Err`
/// paths, never silently skipping the error path (ADR-038: "this extends to error and panic logs").
///
/// **Duration semantics.** The event fires when the drive finishes and its `duration` is the
/// producer's wall-clock — which, under a full bounded channel, INCLUDES time blocked on backpressure
/// waiting for the consumer to drain. This is the honest streaming execution time; parity with the
/// eager path is in KIND (one redacted event per statement carrying row count/status/duration), not a
/// byte-identical duration.
///
/// `pub` for the same reachability reason [`execute_chunked_into_sink`] is: Slice 08c's out-of-crate
/// producer thread drives through this variant so a streamed statement emits its query-log event, and
/// every parameter type is already public. `profile` carries its own lifetime `'p` (independent of the
/// topology borrow `'t`), mirroring [`execute_chunked_into_sink`].
#[allow(clippy::too_many_arguments)]
pub fn execute_chunked_into_sink_logged<'t, 'p, P, R>(
    src: &str,
    physical: &PhysicalParsedStatement,
    scopes: &'t [BTreeMap<String, Slot>],
    topology: &'t StoreProductTopology<R>,
    catalog: &'t dyn Catalog,
    params: &'t HashMap<String, Value>,
    db: DatabaseId,
    governor: &'t MemoryGovernor,
    caps: Caps,
    cancel: Option<grax_core::CancellationToken>,
    batch_rows: NonZeroUsize,
    profile: &'p P,
    ctx: QueryLogCtx<'_>,
    sink: &mut impl ChunkSink,
) -> Result<(), ExecError>
where
    P: ProfileSink + 't,
    R: QueryReadProduct + TopologyReadProduct,
{
    let start = Instant::now();
    let mut counting = CountingChunkSink {
        inner: sink,
        rows: 0,
    };
    let result = execute_chunked_into_sink(
        physical,
        scopes,
        topology,
        catalog,
        params,
        db,
        governor,
        caps,
        cancel,
        batch_rows,
        profile,
        &mut counting,
    );
    let outcome: Result<u64, &ExecError> = match &result {
        Ok(()) => Ok(counting.rows),
        Err(e) => Err(e),
    };
    log_query(src, params, physical, start.elapsed(), outcome, ctx);
    result
}

/// Product-backed bounded chunked execution plus exactly one query-log event.
#[allow(clippy::too_many_arguments)]
pub fn execute_chunked_into_sink_logged_product<'t, 'p, P, R, T>(
    src: &str,
    physical: &PhysicalParsedStatement,
    scopes: &'t [BTreeMap<String, Slot>],
    read: &'t R,
    topology: &'t T,
    catalog: &'t dyn Catalog,
    params: &'t HashMap<String, Value>,
    db: DatabaseId,
    governor: &'t MemoryGovernor,
    caps: Caps,
    cancel: Option<grax_core::CancellationToken>,
    batch_rows: NonZeroUsize,
    profile: &'p P,
    ctx: QueryLogCtx<'_>,
    sink: &mut impl ChunkSink,
) -> Result<(), ExecError>
where
    P: ProfileSink + 't,
    R: QueryReadProduct,
    T: Topology + ?Sized,
{
    execute_chunked_into_sink_logged_on(
        src, physical, scopes, read, topology, catalog, params, db, governor, caps, cancel,
        batch_rows, profile, ctx, sink, None,
    )
}

/// [`execute_chunked_into_sink_logged_product`], whose folds may take a server's free threads.
#[doc(hidden)]
#[allow(clippy::too_many_arguments)]
pub fn execute_chunked_into_sink_logged_on<'t, 'p, P, R, T>(
    src: &str,
    physical: &PhysicalParsedStatement,
    scopes: &'t [BTreeMap<String, Slot>],
    read: &'t R,
    topology: &'t T,
    catalog: &'t dyn Catalog,
    params: &'t HashMap<String, Value>,
    db: DatabaseId,
    governor: &'t MemoryGovernor,
    caps: Caps,
    cancel: Option<grax_core::CancellationToken>,
    batch_rows: NonZeroUsize,
    profile: &'p P,
    ctx: QueryLogCtx<'_>,
    sink: &mut impl ChunkSink,
    threads: Option<Arc<QueryThreads>>,
) -> Result<(), ExecError>
where
    P: ProfileSink + 't,
    R: QueryReadProduct,
    T: Topology + ?Sized,
{
    let start = Instant::now();
    let mut counting = CountingChunkSink {
        inner: sink,
        rows: 0,
    };
    let folded_on = Rc::new(Cell::new(1));
    let result = chunked_into_sink(
        physical,
        scopes,
        read,
        topology,
        catalog,
        params,
        db,
        governor,
        caps,
        cancel,
        batch_rows,
        profile,
        &mut counting,
        threads.map_or(Threads::Each(1), |threads| {
            Threads::Shared(threads, Rc::clone(&folded_on))
        }),
    );
    let outcome: Result<u64, &ExecError> = match &result {
        Ok(()) => Ok(counting.rows),
        Err(e) => Err(e),
    };
    let elapsed = start.elapsed();
    log_split_query(
        src,
        params,
        physical,
        elapsed,
        outcome,
        ctx,
        folded_on.get(),
    );
    result
}

/// The batch-capturing [`ExecSink`] behind `execute`/`execute_write`: the product core hands it to
/// [`execute_into_sink_product`], which calls [`ExecSink::accept_rows`] at most once (only on success),
/// stashing the delivered columns + [`grax_core::RowBatch`] here for conversion back to a
/// [`ResultSet`]. `Option` because on any failure `accept_rows` is never called and the field stays
/// `None`; on success it is set exactly once.
#[derive(Default)]
struct CapturingSink {
    delivered: Option<(Vec<String>, grax_core::RowBatch)>,
}

impl ExecSink for CapturingSink {
    fn accept_rows(&mut self, columns: Vec<String>, batch: grax_core::RowBatch) {
        self.delivered = Some((columns, batch));
    }
}

/// Shared product-parameterized compile-and-drive core behind read and write execution.
#[allow(clippy::too_many_arguments)]
fn execute_inner_product<'t, 'p, P, R, T, LR>(
    physical: &PhysicalParsedStatement,
    scopes: &'t [BTreeMap<String, Slot>],
    read: &'t R,
    topology: &'t T,
    catalog: &'t dyn Catalog,
    params: &'t HashMap<String, Value>,
    db: DatabaseId,
    governor: &'t MemoryGovernor,
    caps: Caps,
    write: Option<&'t WriteTxn<'t>>,
    local_read: Option<&'t LR>,
    cancel: Option<&grax_core::CancellationToken>,
    deadline: Option<grax_core::Deadline>,
    profile: &'p P,
    timed: bool,
) -> Result<ResultSet, ExecError>
where
    P: ProfileSink + 't,
    R: QueryReadProduct,
    T: Topology + ?Sized,
    LR: LocalTraversalReadProduct,
{
    let mut sink = CapturingSink::default();
    execute_into_sink_product(
        physical, scopes, read, topology, catalog, params, db, governor, caps, write, local_read,
        cancel, deadline, profile, timed, &mut sink,
    )?;
    // `execute_into_sink` returned `Ok`, so `accept_rows` fired exactly once (its exactly-once,
    // only-on-success contract) and `delivered` is `Some`. Convert the owned batch back to today's
    // `Vec<ResultRow>` shape via `RowBatch::into_rows` — which releases the engine-owned
    // `OutputChannel` charge as the host takes ownership of the rows (ADR-058) — returning exactly
    // what `execute`/`execute_write` returned before Slice 06c.
    let (columns, batch) = sink
        .delivered
        .expect("execute_into_sink returned Ok, so accept_rows delivered exactly one batch");
    Ok(ResultSet {
        columns,
        rows: batch.into_rows(),
    })
}

static EMPTY_SCOPE: BTreeMap<String, Slot> = BTreeMap::new();

type BoxedOp<'t, P> = Box<dyn Operator<P> + 't>;

/// A `Compiler` generic over the profiling sink `P`. Every `grax_traverse` operator is itself
/// generic over `P: ProfileSink` (ADR-064) — this compiler was hardcoded to `P = NoProfile` until
/// slice 17, which needed a second instantiation (`P = CollectProfile`) for `PROFILE` execution. The
/// existing `execute`/`execute_write`/`execute_write_and_commit` callers instantiate `Compiler<'t,
/// NoProfile>` exactly as before — this genericity is a zero-behavior-change type-level change for
/// them; only [`crate::execute_profile`] (slice 17c) instantiates `Compiler<'t, CollectProfile>`.
struct Compiler<'t, 'p, P, R, T, LR>
where
    P: ProfileSink + 't,
    R: QueryReadProduct,
    T: Topology + ?Sized,
    LR: LocalTraversalReadProduct,
{
    view: &'t R,
    /// Set when an aggregation may be folded on several threads.
    split: Option<SplitBy<'t>>,
    /// The first slot above those the plan names.
    base_slots: usize,
    /// The ids the label scan of one part of a split fold reads, and where it counts them.
    scan_between: Option<(RangeInclusive<u64>, &'t RangeTally)>,
    topology: &'t T,
    catalog: &'t dyn Catalog,
    params: &'t HashMap<String, Value>,
    /// Shared, execution-scoped statement-parameter resolution memoization (ADR-080) — see
    /// [`ParamCache`]'s own doc. The same instance is threaded into every `Compiler` built for one
    /// execution, so `execute_profile_inner`'s two independent compiles share it.
    param_cache: &'t ParamCache,
    db: DatabaseId,
    governor: &'t MemoryGovernor,
    caps: Caps,
    /// The same sink `ExecCtx` drives the compiled tree with — needed here too because the
    /// build-set candidate count (`Compiler::build_set`) is worked out entirely at compile time,
    /// before the id of the expansion operator that consumes the set is allocated.
    /// Lifetime `'p`, independent of `'t` — see [`compile_query`]'s doc on why.
    profile: &'p P,
    /// `Some` only when compiling via [`execute_write`] — the handle a write-clause `PhysicalPlan`
    /// node (`Create`/`SetProp`/`Remove`/`Delete`) needs to actually mutate. `None` for a plain
    /// [`execute`] call, so a write plan reaching [`Compiler::write_txn`] cleanly deflects to
    /// [`ExecError::Unsupported`] rather than panicking.
    write: Option<&'t WriteTxn<'t>>,
    /// The transaction-local point reader paired with `write`. Kept separate from the common read
    /// product so a snapshot compiler can reject write nodes without acquiring the local-only
    /// capability.
    local_read: Option<&'t LR>,
    /// Owned copies of the drive's cooperative-control inputs. Most operators observe these from
    /// `ExecCtx` while being driven; eager build-set construction happens during compilation, so it
    /// must poll the same authority while consuming its candidate iterator.
    cancel: Option<CancellationToken>,
    deadline: Option<Deadline>,
    /// Shared by every label check of the statement.
    label_bitmaps: Rc<RefCell<LabelBitmaps<'t, R>>>,
    /// The slots of the nodes whose properties the statement reads row by row.
    read_slots: HashSet<usize>,
    /// The segment's pattern step after which nothing drops a row, or null.
    last_step: *const PhysicalOp,
    /// Whether the checks being wrapped are that step's.
    closing_pattern: bool,
    /// The node the segment's aggregation groups by, and whether it has gone over to reading the
    /// keys of every row.
    keys_each_row: Option<(usize, Rc<Cell<bool>>)>,
    next_id: u16,
    next_slot: usize,
    rel_count: usize,
    /// The previous segment's output stream, plugged into this segment's pattern base (`Unit` leaf).
    incoming: Option<BoxedOp<'t, P>>,
    /// Every write clause compiled so far, in clause order. See [`Compiler::write_clause`].
    writes: Vec<WriteClause<'t, P>>,
    /// Whether the statement has a write clause, in any part.
    writing: bool,
    parameter_sets: ParameterSets,
    /// The work inside rows that all closures count before they look at the control.
    units: Rc<Cell<usize>>,
    cur_scope: &'t BTreeMap<String, Slot>,
    next_scope: Option<&'t BTreeMap<String, Slot>>,
    /// The sort keys of the projection being compiled that sort by the item written as they are.
    sorted_items: Vec<Expr>,
    /// What the next `ORDER BY` compiled has to keep.
    sort_keep: Option<u64>,
    terminal: bool,
    /// The statement ends in a `DELETE` whose node is still to be compiled, so nothing reads after
    /// it and it records nothing.
    ends_in_delete: bool,
    /// Set while compiling the terminal `RETURN` projection: the fresh output slots
    /// `MaterializeResults` hydrates, and their column names.
    outputs: Vec<usize>,
    columns: Vec<String>,
    /// Whether every freshly-allocated operator is additionally wrapped in [`Timed`] (ADR-064's
    /// per-node coarse time). `false` for every plain `execute`/`execute_write` call (the existing,
    /// unwrapped tree — no extra `Box` indirection on the hot path); `true` only for
    /// [`crate::execute_profile`]. A plain field rather than something derived from `P`, because
    /// `Timed<P>` type-checks for *any* `P: ProfileSink` (its `now()`/`record_time` calls are no-ops
    /// under `NoProfile`) — whether to pay the wrapping cost is a call-site policy, not a type fact.
    timed: bool,
    /// One entry per compiled `PhysicalPlan`/`PhysicalOp` node, in the exact pre-order
    /// [`crate::explain::render_plan`] visits them in (`begin_node` is called before recursing into
    /// children, mirroring `render_op`/`render_physical_plan`'s own `id = next(next_id)`-before-
    /// recursing order) — the `i`-th group here holds every [`OpId`] allocated while compiling the
    /// `i`-th [`crate::explain::PlanNode`] `render_plan` would produce for the same statement
    /// (`crate::profile`'s `annotate` zips the two 1:1). A node's *own* primary operator id plus any
    /// same-level auxiliary ids (a residual-check `Filter` from [`Compiler::wrap_checks`], a
    /// `DISTINCT` breaker from [`Compiler::maybe_distinct`], the write-clause `Eager` wraps) land in
    /// the same group — `render_plan` folds all of those into that one `PlanNode`'s args/identity too,
    /// never a separate node, so this mirrors that grouping rather than exposing implementation-level
    /// operators `EXPLAIN` never shows.
    node_groups: Vec<Vec<OpId>>,
}

impl<'t, 'p, P, R, T, LR> Compiler<'t, 'p, P, R, T, LR>
where
    P: ProfileSink + 't,
    R: QueryReadProduct,
    T: Topology + ?Sized,
    LR: LocalTraversalReadProduct,
{
    fn fresh_id(&mut self) -> OpId {
        let id = OpId(self.next_id);
        self.next_id += 1;
        id
    }
    fn fresh_slot(&mut self) -> usize {
        let s = self.next_slot;
        self.next_slot += 1;
        s
    }

    /// Reserve a fresh node-group, to be filled by every `fresh_id_for(group, ..)` call made while
    /// compiling one `PhysicalPlan`/`PhysicalOp` node — call this **before** recursing into that
    /// node's children (see [`Compiler::node_groups`]'s doc on why the order matters).
    fn begin_node(&mut self) -> usize {
        self.node_groups.push(Vec::new());
        self.node_groups.len() - 1
    }

    /// Allocate a fresh [`OpId`] and record it under `group` (see [`Compiler::node_groups`]).
    fn fresh_id_for(&mut self, group: usize) -> OpId {
        let id = self.fresh_id();
        self.node_groups[group].push(id);
        id
    }

    /// Wrap `op` in [`Timed`] under `id` iff [`Compiler::timed`] is set — the one call site every
    /// freshly-constructed operator threads through, so `PROFILE`'s coarse per-node time is
    /// attributed uniformly without `execute`/`execute_write`'s plain tree ever paying for it.
    fn maybe_timed(&self, id: OpId, op: BoxedOp<'t, P>) -> BoxedOp<'t, P> {
        if self.timed {
            Box::new(Timed::new(id, op))
        } else {
            op
        }
    }

    /// A compiler for a read, at the start of a statement.
    #[allow(clippy::too_many_arguments)]
    fn over(
        view: &'t R,
        topology: &'t T,
        catalog: &'t dyn Catalog,
        params: &'t HashMap<String, Value>,
        param_cache: &'t ParamCache,
        db: DatabaseId,
        governor: &'t MemoryGovernor,
        caps: Caps,
        profile: &'p P,
        label_bitmaps: Rc<RefCell<LabelBitmaps<'t, R>>>,
        read_slots: HashSet<usize>,
        base_slots: usize,
    ) -> Self {
        Self {
            split: None,
            base_slots,
            scan_between: None,
            view,
            topology,
            catalog,
            params,
            param_cache,
            db,
            governor,
            caps,
            profile,
            write: None,
            local_read: None,
            cancel: None,
            deadline: None,
            label_bitmaps,
            read_slots,
            last_step: std::ptr::null(),
            closing_pattern: false,
            keys_each_row: None,
            next_id: 0,
            next_slot: base_slots,
            rel_count: 0,
            incoming: None,
            writes: Vec::new(),
            writing: false,
            parameter_sets: ParameterSets::default(),
            units: Rc::default(),
            cur_scope: &EMPTY_SCOPE,
            next_scope: None,
            sorted_items: Vec::new(),
            sort_keep: None,
            terminal: false,
            ends_in_delete: false,
            outputs: Vec::new(),
            columns: Vec::new(),
            timed: false,
            node_groups: Vec::new(),
        }
    }

    fn compile_plan(&mut self, plan: &'t PhysicalPlan) -> Result<BoxedOp<'t, P>, ExecError> {
        match plan {
            PhysicalPlan::Scan(op) => self.compile_op(op),
            PhysicalPlan::Selection {
                input, predicate, ..
            } => {
                let group = self.begin_node();
                let child = self.compile_plan(input)?;
                // Above a projection tail this is a `WITH`'s own `WHERE`, which reads the names
                // that `WITH` introduces: the next segment's scope maps them to the slots the
                // projection wrote. Otherwise it is a `MATCH`'s `WHERE` and reads this segment's.
                let scope = if is_projection_tail(input) {
                    self.next_scope
                        .expect("a WITH is always followed by another segment")
                } else {
                    self.cur_scope
                };
                let pred = self.where_keep(predicate.clone(), scope);
                let id = self.fresh_id_for(group);
                Ok(self.maybe_timed(id, Box::new(Filter::new(id, child, pred))))
            }
            PhysicalPlan::Projection {
                input,
                items,
                distinct,
                ..
            } => {
                let group = self.begin_node();
                let child = self.compile_plan(input)?;
                let op = self.compile_projection(group, child, items)?;
                let slots = self.projection_identity_slots(items);
                Ok(self.maybe_distinct(group, op, *distinct, slots))
            }
            PhysicalPlan::Aggregate {
                input,
                items,
                distinct,
                by_node,
                ..
            } => {
                let group = self.begin_node();
                // A later segment's rows each drive its pattern again.
                let total = stored_total(input, items).filter(|_| self.incoming.is_none());
                let (op, slots) = match total {
                    Some(total) => self.compile_stored_count(group, total, items)?,
                    None => {
                        // Only the parts of a split fold use this copy.
                        let sorted = match self.split {
                            Some(_) => self.sorted_items.clone(),
                            None => Vec::new(),
                        };
                        let child = self.compile_plan(input)?;
                        let labels = by_node.map(|slot| checked_labels(input, slot));
                        let unique = match &labels {
                            Some(labels) => self.unique_key(labels, items)?,
                            None => None,
                        };
                        let by_node = by_node.map(|slot| (slot, unique));
                        let parts = self.parts_of(input, items, by_node, sorted);
                        let (mut aggregate, id, slots) =
                            self.build_aggregate(group, child, items, by_node)?;
                        if let Some(parts) = parts {
                            aggregate = aggregate.folding_in_parts(parts);
                        }
                        let op = self.maybe_timed(id, Box::new(aggregate));
                        (op, slots)
                    }
                };
                Ok(self.maybe_distinct(group, op, *distinct, slots))
            }
            PhysicalPlan::OrderBy { input, items, .. } => {
                let group = self.begin_node();
                self.sorted_items = keys_sorting_by_an_item(input, items);
                let keep = self.sort_keep.take();
                let child = self.compile_plan(input)?;
                self.compile_order_by(group, child, input, items, keep)
            }
            PhysicalPlan::Skip { input, expr, .. } => {
                let group = self.begin_node();
                let child = self.compile_plan(input)?;
                let n = self.const_u64(expr)?;
                let id = self.fresh_id_for(group);
                Ok(self.maybe_timed(id, Box::new(Skip::new(id, child, n))))
            }
            PhysicalPlan::Limit { input, expr, .. } => {
                let group = self.begin_node();
                self.sort_keep = self.rows_taken(input, expr);
                let child = self.compile_plan(input)?;
                let n = self.const_u64(expr)?;
                let id = self.fresh_id_for(group);
                Ok(self.maybe_timed(id, Box::new(Limit::new(id, child, n))))
            }
            PhysicalPlan::Create { input, clause, .. } => {
                let group = self.begin_node();
                // `ApplySeek` already breaks the read/write frontier under its own
                // `MemoryOwner::EagerFrontier` reservation (ADR-065's Halloween-problem freeze) --
                // wrapping it in a second, redundant input-side `Eager` would double-buffer the same
                // composed frontier under two different governor owners for no purpose.
                let already_frozen =
                    matches!(&**input, PhysicalPlan::Scan(PhysicalOp::ApplySeek { .. }));
                let child = self.compile_plan(input)?;
                let op = self.compile_create(group, child, clause, already_frozen)?;
                Ok(self.write_clause(op))
            }
            PhysicalPlan::SetProp { input, clause, .. } => {
                let group = self.begin_node();
                let child = self.compile_plan(input)?;
                let op = self.compile_set(group, child, clause)?;
                Ok(self.write_clause(op))
            }
            PhysicalPlan::Remove { input, clause, .. } => {
                let group = self.begin_node();
                let child = self.compile_plan(input)?;
                let op = self.compile_remove(group, child, clause)?;
                Ok(self.write_clause(op))
            }
            PhysicalPlan::Delete { input, clause, .. } => {
                let group = self.begin_node();
                // Taken before the input is compiled: a `DELETE` under this one is not the last.
                let last = std::mem::take(&mut self.ends_in_delete);
                let child = self.compile_plan(input)?;
                let op = self.compile_delete(group, child, clause, last)?;
                Ok(self.write_clause(op))
            }
        }
    }

    /// `:Label(property)` for each pair, as `CREATE INDEX ON` takes it.
    fn index_names(&self, pairs: &[(BoundLabel, BoundPropKey)]) -> Result<String, ExecError> {
        let mut names = Vec::with_capacity(pairs.len());
        for (label, property) in pairs {
            let label = match label {
                BoundLabel::Known(id) => self.catalog.label_name(*id)?,
                BoundLabel::Unknown(name) => Some(name.clone()),
            };
            let property = match property {
                BoundPropKey::Known(id) => self.catalog.propkey_name(*id)?,
                BoundPropKey::Unknown(name) => Some(name.clone()),
            };
            let (Some(label), Some(property)) = (label, property) else {
                return Err(TraverseError::Dangling("name").into());
            };
            let name = format!(":{label}({property})");
            if !names.contains(&name) {
                names.push(name);
            }
        }
        Ok(names.join(" or "))
    }

    /// The one place a write clause enters the plan. Whatever is compiled above it, the
    /// statement's root runs it first ([`AfterWrites`]), so it runs exactly once and every later
    /// part reads what it wrote. `op` must run its whole write on its first pull.
    fn write_clause(&mut self, op: BoxedOp<'t, P>) -> BoxedOp<'t, P> {
        let write = WriteClause::new(op);
        self.writes.push(write.clone());
        Box::new(write)
    }

    /// Each write exhausts or drops its driving cursors before changing the graph, because it first
    /// drains its input. Compiling a write may intern its new names before that. This check covers
    /// the driving seek and `build_set`, which the planner puts before every write clause; a plan
    /// with one after a write clause is refused. `ApplySeek` compiles its applied side apart and
    /// opens it row by row, so after a write clause it reads what was written.
    fn refuse_seek_after_write(&self) -> Result<(), ExecError> {
        if self.writes.is_empty() {
            return Ok(());
        }
        debug_assert!(false, "seek compiled after a write");
        Err(TraverseError::Dangling("seek compiled after a write").into())
    }

    fn compile_op(&mut self, op: &'t PhysicalOp) -> Result<BoxedOp<'t, P>, ExecError> {
        // The arms use `op` for the operator they build.
        let here = op;
        match op {
            // A carried/write-only base: consume the previous segment's stream if chaining, else a
            // single empty row (`RETURN 1`, or the anchor of a leading match-free segment). When
            // chaining, wrap the incoming stream in a `ScopeMark` so this segment's expansions
            // enforce relationship-uniqueness only against their own edges — standard Cypher resets
            // uniqueness across a `WITH` (the incoming stream is the prior segment).
            PhysicalOp::Unit { .. } => {
                let group = self.begin_node();
                match self.incoming.take() {
                    Some(op) => {
                        let id = self.fresh_id_for(group);
                        Ok(self.maybe_timed(id, Box::new(ScopeMark::new(id, op))))
                    }
                    None => {
                        let id = self.fresh_id_for(group);
                        Ok(self.maybe_timed(id, Box::new(SingleRow::new(id))))
                    }
                }
            }
            // Provably empty (an un-interned name in the pattern): a source that yields nothing.
            // That holds whether or not this same segment also opens with `UNWIND` (`child`,
            // Core-P6B sub-slice 4a) -- the generator drives the segment, but the pattern is
            // conjunctive with it and can never match, so no generated row survives either way.
            PhysicalOp::EmptyScan { child, .. } => {
                let group = self.begin_node();
                match child {
                    // The generator drives this segment, but the coexisting pattern still provably
                    // matches nothing, so the segment's own result is empty -- exactly as it is
                    // with no generator at all. `Limit` with a bound of 0 is that: it returns
                    // exhaustion without ever pulling, so the whole segment short-circuits rather
                    // than generating rows a provably-unmatchable pattern would immediately
                    // discard. Compiling `child` anyway (rather than dropping it) is what keeps
                    // this arm's node group aligned with `explain::render_op`, which renders
                    // `EmptyScan` and the generator beneath it as two pre-order nodes -- PROFILE
                    // attribution indexes straight from that pre-order into `node_groups`
                    // (`crate::profile::annotate_node`), so a missing group here would silently
                    // shift every later node onto a neighbour's.
                    //
                    // Before sub-slice 4b Pass 6 this arm returned the generator's own
                    // `Unsupported` instead, which masked both concerns: delegating to `child`
                    // alone would drop the emptiness and wrongly emit one row per generated item.
                    Some(c) => {
                        let child = self.compile_op(c)?;
                        let id = self.fresh_id_for(group);
                        Ok(self.maybe_timed(id, Box::new(Limit::new(id, child, 0))))
                    }
                    None => {
                        let id = self.fresh_id_for(group);
                        Ok(self.maybe_timed(id, Box::new(NodesByIds::new(id, Vec::new(), 0))))
                    }
                }
            }
            // Admitted at bind time (Core-P6B ADR-082, axis A or axis B), but this slice owns
            // admission only — refuse before compiling any child or reaching mutation, exactly like
            // the existing DDL-via-non-DDL-entrypoint precedent (`ddl.rs`).
            PhysicalOp::Unsupported {
                reason, unindexed, ..
            } => Err(if unindexed.is_empty() {
                ExecError::Unsupported(reason)
            } else {
                ExecError::MissingIndex(self.index_names(unindexed)?)
            }),
            // Core-P6B sub-slice 4b Pass 6 (R12): the admitted generator becomes executable.
            // `child` is `None` for a leading generator and `Some(Unit)` post-`WITH`, and `Unit`'s
            // own arm supplies the real carried stream out of `incoming` -- so the driving child is
            // re-pulled once per outer row, matching ADR-083's "once per row supplied by its
            // driving child". No slot is allocated here: `max_slot_op` already accounts for `slot`,
            // so the frame is already wide enough and a `fresh_slot` would silently widen every
            // frame. All governance -- list cap, byte reservation before the single clone,
            // cumulative `max_rows`, cancel-first control polling -- lives in the operator itself
            // (ADR-083/084, landed by Passes 1-5).
            PhysicalOp::ApplyUnwind {
                source,
                slot,
                child,
                ..
            } => {
                let group = self.begin_node();
                let child = match child {
                    Some(c) => Some(self.compile_op(c)?),
                    None => None,
                };
                let id = self.fresh_id_for(group);
                let unwind = self.lower_unwind(id, child, source, slot.0)?;
                Ok(self.maybe_timed(id, Box::new(unwind)))
            }
            PhysicalOp::ResidualFilter {
                child,
                slot,
                labels,
                prop_filters,
                pushed_where,
                ..
            } => {
                let group = self.begin_node();
                let child = self.compile_op(child)?;
                let checks = self.node_checks(slot.0, labels, prop_filters, pushed_where);
                Ok(self.wrap_checks(group, child, checks))
            }
            PhysicalOp::AllNodesScan {
                slot,
                prop_filters,
                pushed_where,
                ..
            } => {
                let group = self.begin_node();
                let id = self.fresh_id_for(group);
                let src: BoxedOp<'t, P> =
                    self.maybe_timed(id, Box::new(AllNodesScan::new(id, self.view, slot.0)));
                let checks = self.node_checks(slot.0, &[], prop_filters, pushed_where);
                Ok(self.wrap_checks(group, src, checks))
            }
            PhysicalOp::NodeByIdSeek {
                slot,
                ids,
                residual_labels,
                prop_filters,
                pushed_where,
                ..
            } => {
                let group = self.begin_node();
                let id = self.fresh_id_for(group);
                let conditions = ids.iter().map(|source| source.condition(self.params));
                let seek = NodeByIdSeek::new(id, self.view, self.db, conditions.collect(), slot.0);
                let src = self.maybe_timed(id, Box::new(seek));
                let checks = self.node_checks(slot.0, residual_labels, prop_filters, pushed_where);
                Ok(self.wrap_checks(group, src, checks))
            }
            PhysicalOp::LabelScan {
                label,
                residual_labels,
                slot,
                prop_filters,
                pushed_where,
                ..
            } => {
                let group = self.begin_node();
                let id = self.fresh_id_for(group);
                let src: BoxedOp<'t, P> = match (self.scan_between.clone(), self.view.as_snapshot())
                {
                    (Some((ids, tally)), Some(read)) => {
                        Box::new(LabelRangeScan::new(id, read, *label, ids, tally, slot.0))
                    }
                    _ => self
                        .maybe_timed(id, Box::new(LabelScan::new(id, self.view, *label, slot.0))),
                };
                let checks = self.node_checks(slot.0, residual_labels, prop_filters, pushed_where);
                Ok(self.wrap_checks(group, src, checks))
            }
            PhysicalOp::IndexSeekScan {
                key,
                selected,
                seek,
                residual_labels,
                slot,
                prop_filters,
                pushed_where,
                ..
            } => {
                let group = self.begin_node();
                let (src, proof) = self.compile_index_seek(group, *key, *selected, seek, slot.0)?;
                let checks = self.seek_checks(
                    slot.0,
                    residual_labels,
                    *key,
                    proof.as_ref(),
                    prop_filters,
                    pushed_where,
                );
                Ok(self.wrap_checks(group, src, checks))
            }
            // Core-P6B ADR-078/sub-slice 1c: `applied` is destructured directly, never compiled via
            // `compile_op` -- it describes *how* to re-seek the applied anchor once per driving row,
            // not a second live plan child (ADR-078: "never a right-hand plan child").
            PhysicalOp::ApplySeek { child, applied, .. } => {
                let group = self.begin_node();
                let child = self.compile_op(child)?;
                let (to_slot, seek, checks) = self.compile_applied_seek(applied)?;
                let residual = if checks.is_empty() {
                    None
                } else {
                    Some(self.residual_keep(checks))
                };
                let id = self.fresh_id_for(group);
                Ok(self.maybe_timed(
                    id,
                    Box::new(ApplySeek::new(id, child, to_slot, seek, residual)),
                ))
            }
            PhysicalOp::Expand {
                child,
                from,
                to,
                edge,
                rel_type,
                direction,
                edge_prop_filters,
                edge_pushed_where,
                to_prop_filters,
                to_pushed_where,
                to_labels,
                clause,
                ..
            } => {
                let group = self.begin_node();
                let child = self.compile_op(child)?;
                let edge_slot = self.edge_slot(*edge);
                self.rel_count += 1;
                let id = self.fresh_id_for(group);
                let op: BoxedOp<'t, P> = self.maybe_timed(
                    id,
                    Box::new(
                        Expand::new(
                            id,
                            child,
                            self.topology,
                            from.0,
                            to.0,
                            edge_slot,
                            *direction,
                            rel_ty(rel_type),
                        )
                        .in_clause(*clause),
                    ),
                );
                let mut checks =
                    self.node_checks(to.0, to_labels, to_prop_filters, to_pushed_where);
                checks.extend(self.edge_checks(edge_slot, edge_prop_filters, edge_pushed_where));
                self.closing_pattern = std::ptr::eq(here, self.last_step);
                let op = self.wrap_checks(group, op, checks);
                self.closing_pattern = false;
                Ok(op)
            }
            PhysicalOp::ExpandInto {
                child,
                from,
                target,
                edge,
                rel_type,
                direction,
                edge_prop_filters,
                edge_pushed_where,
                to_prop_filters,
                to_pushed_where,
                to_labels,
                clause,
                ..
            } => {
                let group = self.begin_node();
                let child = self.compile_op(child)?;
                let edge_slot = self.edge_slot(*edge);
                self.rel_count += 1;
                let (into_target, node_slot, set_proof) = match target {
                    PhysicalCloseTarget::Slot(s) => (IntoTarget::Node(s.0), s.0, None),
                    PhysicalCloseTarget::BuildSet {
                        key,
                        selected,
                        seek,
                        to_slot,
                    } => {
                        let (set, proof) = self.build_set(group, *key, *selected, seek)?;
                        (
                            IntoTarget::Set {
                                set,
                                to_slot: to_slot.0,
                            },
                            to_slot.0,
                            Some((*key, proof)),
                        )
                    }
                };
                let id = self.fresh_id_for(group);
                let op: BoxedOp<'t, P> = self.maybe_timed(
                    id,
                    Box::new(
                        ExpandInto::new(
                            id,
                            child,
                            self.topology,
                            from.0,
                            edge_slot,
                            *direction,
                            rel_ty(rel_type),
                            into_target,
                        )
                        .in_clause(*clause),
                    ),
                );
                let mut checks = self.target_checks(
                    node_slot,
                    to_labels,
                    set_proof,
                    to_prop_filters,
                    to_pushed_where,
                );
                checks.extend(self.edge_checks(edge_slot, edge_prop_filters, edge_pushed_where));
                Ok(self.wrap_checks(group, op, checks))
            }
            PhysicalOp::VarLengthExpand {
                child,
                from,
                to,
                target,
                edge,
                edge_order,
                min,
                max,
                rel_type,
                direction,
                edge_prop_filters,
                edge_pushed_where,
                to_prop_filters,
                to_pushed_where,
                to_labels,
                clause,
                ..
            } => {
                if !edge_prop_filters.is_empty() || !edge_pushed_where.is_empty() {
                    return Err(ExecError::Unsupported(
                        "per-hop edge-property filter on a variable-length relationship",
                    ));
                }
                let group = self.begin_node();
                let child = self.compile_op(child)?;
                let path_slot = self.fresh_slot();
                self.rel_count += 1;
                let vmin = min.unwrap_or(1).max(0) as usize;
                let vmax = match max {
                    Some(m) => (*m).max(0) as usize,
                    None => self.caps.max_path_len,
                };
                let mut set_proof = None;
                let var_target = match target {
                    PhysicalVarTarget::Any => VarTarget::Any,
                    PhysicalVarTarget::Node(s) => VarTarget::Node(s.0),
                    PhysicalVarTarget::Set {
                        key,
                        selected,
                        seek,
                    } => {
                        let (set, proof) = self.build_set(group, *key, *selected, seek)?;
                        set_proof = Some((*key, proof));
                        VarTarget::Set(set)
                    }
                };
                let id = self.fresh_id_for(group);
                let mut walk = VarLengthExpand::new(
                    id,
                    child,
                    self.topology,
                    from.0,
                    to.0,
                    path_slot,
                    *direction,
                    rel_ty(rel_type),
                    vmin,
                    vmax,
                    var_target,
                )
                .in_clause(*clause);
                if max.is_none() {
                    walk = walk.unbounded();
                }
                let op: BoxedOp<'t, P> = self.maybe_timed(id, Box::new(walk));
                let checks = self.target_checks(
                    to.0,
                    to_labels,
                    set_proof,
                    to_prop_filters,
                    to_pushed_where,
                );
                let op = self.wrap_checks(group, op, checks);
                let Some(edge_slot) = edge else {
                    return Ok(op);
                };
                let edge_order = *edge_order;
                let item: ProjectFn<'t> = Box::new(move |frame: &Frame| {
                    let mut edges = match frame.get(path_slot) {
                        grax_traverse::EvalCell::PathRef { edges, .. } => edges.clone(),
                        _ => {
                            return Err(TraverseError::Dangling("variable-length path slot"));
                        }
                    };
                    if edge_order == crate::physical::EdgeOrder::Reversed {
                        edges.reverse();
                    }
                    Ok(grax_traverse::EvalCell::List(
                        edges
                            .into_iter()
                            .map(grax_traverse::EvalCell::EdgeRef)
                            .collect(),
                    ))
                });
                let id = self.fresh_id_for(group);
                Ok(self.maybe_timed(
                    id,
                    Box::new(Project::new(id, op, vec![(edge_slot.0, item)])),
                ))
            }
        }
    }

    /// Core-P6B ADR-078/sub-slice 1c: builds the applied anchor's own per-driving-row seek closure
    /// plus its residual `Check`s, from whichever of the three seed-scan shapes physical lowering
    /// chose for it (`PhysicalOp::IndexSeekScan`/`LabelScan`/`AllNodesScan` -- the identical three
    /// variants an ordinary single-anchor seed can become, since [`crate::physical::lower_seed_scan`]
    /// is the one function that builds both this and the driving anchor's own scan). Deliberately
    /// keeps every `grax_index` reference inside `grax-query`: `grax-traverse` must not gain a
    /// dependency on `grax-index`, so
    /// `ApplySeek`'s own `seek` field is a plain closure that never leaks `IndexKey`/`Predicate`
    /// across the crate boundary -- only its already-`TraverseError`-safe, still-lazy
    /// `Box<dyn Iterator<Item = Result<NodeId, TraverseError>>>` result does (R02: each candidate is
    /// filtered/cap-checked/charged as it is pulled, never after being fully collected in memory).
    fn compile_applied_seek(
        &self,
        applied: &PhysicalOp,
    ) -> Result<(usize, AppliedSeekFn<'t, P>, Vec<Check>), ExecError> {
        Ok(match applied {
            PhysicalOp::IndexSeekScan {
                key,
                selected,
                seek,
                residual_labels,
                slot,
                prop_filters,
                pushed_where,
                ..
            } => {
                let view = self.view;
                let key = *key;
                let selected = *selected;
                debug_assert_eq!(key, selected.key);
                let SeekSource::Conjuncts(atoms) = seek;
                let correlated_sources: Option<Vec<_>> = (!atoms.is_empty())
                    .then(|| {
                        atoms
                            .iter()
                            .map(|atom| match atom {
                                SeekAtom::Eq(ValueSource::Correlated(source)) => {
                                    Some(source.clone())
                                }
                                _ => None,
                            })
                            .collect::<Option<Vec<_>>>()
                    })
                    .flatten();
                if let Some(sources) = correlated_sources {
                    let status = selected_index_status(view, selected)?;
                    let catalog = self.catalog;
                    let db = self.db;
                    let writing = self.writing;
                    let seek: AppliedSeekFn<'t, P> =
                        Box::new(move |frame, ctx: &ExecCtx<'_, P>| {
                            let Some(value) = correlated_equality_value(
                                &sources, frame, view, catalog, db, writing,
                            )?
                            else {
                                return Ok(
                                    Box::new(std::iter::empty()) as Box<dyn Iterator<Item = _>>
                                );
                            };
                            let predicate = Predicate::Eq(value);
                            match status {
                                SelectedIndexStatus::Usable => {
                                    match prepare_selected_prop_seek(selected, &predicate) {
                                        PrepareOutcome::Prepared(prepared) => {
                                            let cursor = prepared
                                                .open(view, Some(ctx.governor))
                                                .map_err(index_error_to_traverse)?;
                                            let iter =
                                                cursor.map(|r| r.map_err(index_error_to_traverse));
                                            Ok(Box::new(iter) as Box<dyn Iterator<Item = _>>)
                                        }
                                        PrepareOutcome::ProvablyEmpty
                                        | PrepareOutcome::BoundUnusable { .. } => {
                                            Ok(Box::new(std::iter::empty())
                                                as Box<dyn Iterator<Item = _>>)
                                        }
                                    }
                                }
                                SelectedIndexStatus::Unavailable => {
                                    let cursor =
                                        view.label_cursor(key.label.get(), Some(ctx.governor))?;
                                    let iter =
                                        cursor.map(|r| r.map(NodeId).map_err(TraverseError::from));
                                    Ok(Box::new(iter) as Box<dyn Iterator<Item = _>>)
                                }
                            }
                        });
                    let checks =
                        self.node_checks(slot.0, residual_labels, prop_filters, pushed_where);
                    return Ok((slot.0, seek, checks));
                }
                // Resolved exactly once, here, before this closure is ever invoked -- never once
                // per driving row, which would collapse ADR-080's statement-parameter tier into the
                // per-row correlated tier owned by sub-slice 3c.
                let resolved = resolve_selected_seek_source(
                    seek,
                    self.params,
                    self.param_cache,
                    self.view,
                    selected,
                    &self.limits(),
                )?;
                let proof = resolved.proof();
                let each = match &resolved {
                    ResolvedSeek::Each(sought) => Some(self.each_seek(sought.clone())),
                    _ => None,
                };
                let seek: AppliedSeekFn<'t, P> =
                    Box::new(move |_frame, ctx: &ExecCtx<'_, P>| match &resolved {
                        ResolvedSeek::Each(_) => {
                            let each = each.as_ref().expect("made with the seeks");
                            Ok(Box::new(each.restarted()) as Box<dyn Iterator<Item = _>>)
                        }
                        ResolvedSeek::Prepared(prepared, _) => {
                            match prepared.open(view, Some(ctx.governor)) {
                                Ok(seek) => {
                                    let iter = seek.map(|r| r.map_err(index_error_to_traverse));
                                    Ok(Box::new(iter) as Box<dyn Iterator<Item = _>>)
                                }
                                Err(e) => Err(index_error_to_traverse(e)),
                            }
                        }
                        ResolvedSeek::ProvablyEmpty => {
                            Ok(Box::new(std::iter::empty()) as Box<dyn Iterator<Item = _>>)
                        }
                        ResolvedSeek::ScanFallback => {
                            let cursor = view.label_cursor(key.label.get(), Some(ctx.governor))?;
                            let iter = cursor.map(|r| r.map(NodeId).map_err(TraverseError::from));
                            Ok(Box::new(iter) as Box<dyn Iterator<Item = _>>)
                        }
                    });
                let checks = self.seek_checks(
                    slot.0,
                    residual_labels,
                    key,
                    proof.as_ref(),
                    prop_filters,
                    pushed_where,
                );
                (slot.0, seek, checks)
            }
            PhysicalOp::LabelScan {
                label,
                residual_labels,
                slot,
                prop_filters,
                pushed_where,
                ..
            } => {
                let view = self.view;
                let label = *label;
                let seek: AppliedSeekFn<'t, P> = Box::new(move |_frame, ctx: &ExecCtx<'_, P>| {
                    let cursor = view.label_cursor(label.get(), Some(ctx.governor))?;
                    let iter = cursor.map(|r| r.map(NodeId).map_err(TraverseError::from));
                    Ok(Box::new(iter) as Box<dyn Iterator<Item = _>>)
                });
                let checks = self.node_checks(slot.0, residual_labels, prop_filters, pushed_where);
                (slot.0, seek, checks)
            }
            PhysicalOp::AllNodesScan {
                slot,
                prop_filters,
                pushed_where,
                ..
            } => {
                let view = self.view;
                let seek: AppliedSeekFn<'t, P> = Box::new(move |_frame, ctx: &ExecCtx<'_, P>| {
                    let cursor = view.all_nodes_cursor(Some(ctx.governor))?;
                    let iter = cursor.map(|r| r.map(NodeId).map_err(TraverseError::from));
                    Ok(Box::new(iter) as Box<dyn Iterator<Item = _>>)
                });
                let checks = self.node_checks(slot.0, &[], prop_filters, pushed_where);
                (slot.0, seek, checks)
            }
            // Only scans and index seeks are applied per row so far.
            PhysicalOp::NodeByIdSeek { .. } => {
                return Err(ExecError::Unsupported("a lookup by id inside ApplySeek"))
            }
            // `lower_seed_scan` (the only function that ever constructs an `ApplySeek::applied`
            // field) only ever returns one of the three variants above.
            _ => unreachable!("ApplySeek's applied anchor is always a seed scan"),
        })
    }

    fn each_seek(&self, sought: Rc<Sought>) -> EachSeek<'t, R> {
        EachSeek {
            view: self.view,
            sought,
            next: 0,
            open: None,
            governor: self.governor.clone(),
            cancel: self.cancel.clone(),
            deadline: self.deadline,
        }
    }

    fn limits(&self) -> Limits<'_> {
        Limits {
            governor: Some(self.governor),
            cancel: self.cancel.as_ref(),
            deadline: self.deadline,
        }
    }

    /// An `IndexSeekScan` compiles to an [`IndexSeek`] over the seek's candidates, with what the
    /// seek proves of them; the caller tests the rest as a residual ([`Self::seek_checks`]). If the
    /// index is no longer `Online` at execution time, fall back to a `LabelScan` on the key's label,
    /// which proves nothing, so every filter is tested — conservatively slower, never wrong
    /// (ADR-068).
    ///
    /// The index and its bounds are resolved here; the cursor is opened and read only as the plan is
    /// pulled, so each candidate examined is one unit of work (ADR-064's "db-hit") as it is read.
    fn compile_index_seek(
        &mut self,
        group: usize,
        key: IndexKey,
        selected: SelectedIndex,
        seek: &SeekSource,
        slot: usize,
    ) -> Result<(BoxedOp<'t, P>, Option<Proof>), ExecError> {
        debug_assert_eq!(key, selected.key);
        self.refuse_seek_after_write()?;
        let resolved = resolve_selected_seek_source(
            seek,
            self.params,
            self.param_cache,
            self.view,
            selected,
            &self.limits(),
        )?;
        let proof = resolved.proof();
        let op: BoxedOp<'t, P> = match resolved {
            ResolvedSeek::Each(sought) => {
                let each = self.each_seek(sought);
                let open: SeekOpenFn<'t, P> =
                    Box::new(move |_: &ExecCtx<'_, P>| Ok(Box::new(each) as SeekCandidates<'t>));
                let id = self.fresh_id_for(group);
                self.maybe_timed(id, Box::new(IndexSeek::new(id, slot, open)))
            }
            ResolvedSeek::Prepared(prepared, _) => {
                let view = self.view;
                let open: SeekOpenFn<'t, P> = Box::new(move |ctx: &ExecCtx<'_, P>| {
                    let cursor = prepared
                        .open(view, Some(ctx.governor))
                        .map_err(index_error_to_traverse)?;
                    let candidates = cursor.map(|r| r.map_err(index_error_to_traverse));
                    Ok(Box::new(candidates) as SeekCandidates<'t>)
                });
                let id = self.fresh_id_for(group);
                self.maybe_timed(id, Box::new(IndexSeek::new(id, slot, open)))
            }
            ResolvedSeek::ProvablyEmpty => {
                let id = self.fresh_id_for(group);
                self.profile.record_work(id, 0);
                self.maybe_timed(id, Box::new(NodesByIds::new(id, Vec::new(), slot)))
            }
            ResolvedSeek::ScanFallback => {
                let id = self.fresh_id_for(group);
                self.maybe_timed(id, Box::new(LabelScan::new(id, self.view, key.label, slot)))
            }
        };
        Ok((op, proof))
    }

    /// Build the ADR-067 bound set (memory-governed) from an index seek's candidates. If the index
    /// is no longer `Online` at execution time, fall back to enumerating *every* node carrying the
    /// key's label — a superset the caller's residual `to_prop_filters` then prunes (ADR-050/068) —
    /// exactly mirroring `compile_index_seek`. An *empty* set here would be silently wrong: the
    /// `BoundSet` is a membership filter, so `ExpandInto`/`VarLengthExpand` reject every neighbor
    /// missing from it, and a residual filter can only *remove* rows, never add them back — an
    /// offline index would drop the query to zero rows instead of returning the matching neighbors.
    ///
    /// Charges the candidate count as work against `group`'s own eventual `ExpandInto`/
    /// `VarLengthExpand` id — this build happens *before* that id is allocated, so it is recorded via
    /// a synthetic id reserved in `group` right here rather than threading the not-yet-existent id
    /// backward.
    fn build_set(
        &mut self,
        group: usize,
        key: IndexKey,
        selected: SelectedIndex,
        seek: &SeekSource,
    ) -> Result<(BoundSet, Option<Proof>), ExecError> {
        debug_assert_eq!(key, selected.key);

        // A build set is consumed during compilation, before the normal drive `ExecCtx` exists.
        // Construct and poll the drive's exact cancel-first control authority before even resolving
        // or opening a cursor: a pre-fired control signal must beat a simultaneous cursor-resource
        // refusal just as it does at every driven frontier.
        let mut control = ExecCtx::new(self.profile, self.governor, self.caps);
        if let Some(cancel) = &self.cancel {
            control = control.with_cancel(cancel.clone());
        }
        if let Some(deadline) = self.deadline {
            control = control.with_deadline(deadline);
        }
        control.check_control()?;
        self.refuse_seek_after_write()?;

        let resolved = resolve_selected_seek_source(
            seek,
            self.params,
            self.param_cache,
            self.view,
            selected,
            &self.limits(),
        )?;
        let proof = resolved.proof();
        let candidates: Box<dyn Iterator<Item = Result<NodeId, TraverseError>> + '_> =
            match resolved {
                ResolvedSeek::Each(sought) => Box::new(self.each_seek(sought)),
                ResolvedSeek::Prepared(prepared, _) => Box::new(
                    prepared
                        .open(self.view, Some(self.governor))?
                        .map(|result| result.map_err(index_error_to_traverse)),
                ),
                ResolvedSeek::ProvablyEmpty => Box::new(std::iter::empty()),
                ResolvedSeek::ScanFallback => Box::new(
                    self.view
                        .label_cursor(key.label.get(), Some(self.governor))?
                        .map(|result| result.map(NodeId).map_err(TraverseError::from)),
                ),
            };

        // Reserve the temporary raw-id vector before every explicit capacity growth. As in
        // `ApplySeek`, charge twice the requested capacity delta before fallible allocation to cover
        // allocator rounding; `Vec::push` can therefore never trigger an implicit uncharged grow.
        // `BoundSet::build` separately reserves the hashed set, and keeping this reservation alive
        // through that call accounts for their construction-time overlap.
        let mut raw_reservation = self
            .governor
            .try_reserve(MemoryOwner::Query, 0)
            .map_err(TraverseError::from)?;
        let mut ids = Vec::new();
        for candidate in candidates {
            control.check_control()?;
            let id = candidate?;
            if ids.len() == ids.capacity() {
                let additional = if ids.capacity() == 0 {
                    4
                } else {
                    ids.capacity()
                };
                let charged_units = additional
                    .checked_mul(2)
                    .ok_or(TraverseError::Cap("bound-set candidate capacity overflow"))?;
                let bytes = charged_units
                    .checked_mul(std::mem::size_of::<NodeId>())
                    .ok_or(TraverseError::Cap("bound-set candidate capacity overflow"))?;
                raw_reservation
                    .try_grow(bytes)
                    .map_err(TraverseError::from)?;
                ids.try_reserve_exact(additional).map_err(|_| {
                    TraverseError::Resource(ResourceLimit {
                        owner: MemoryOwner::Query,
                        requested: bytes,
                        in_use: self.governor.in_use(),
                        cap: self.governor.cap(),
                    })
                })?;
            }
            ids.push(id);
        }
        control.check_control()?;
        let examined = ids.len();
        let set = BoundSet::build(ids, self.governor)?;
        let build_id = self.fresh_id_for(group);
        self.profile.record_work(build_id, examined as u64);
        Ok((set, proof))
    }

    fn edge_slot(&mut self, edge: Option<Slot>) -> usize {
        match edge {
            Some(s) => s.0,
            None => self.fresh_slot(),
        }
    }

    fn node_checks(
        &self,
        slot: usize,
        labels: &[LabelId],
        prop_filters: &[(BoundPropKey, Expr)],
        pushed_where: &[Expr],
    ) -> Vec<Check> {
        let mut checks = Vec::new();
        for l in labels {
            checks.push(Check::Label { slot, label: *l });
        }
        for (k, v) in prop_filters {
            match k {
                BoundPropKey::Known(prop) => checks.push(Check::NodeProp {
                    slot,
                    prop: *prop,
                    value: v.clone(),
                }),
                BoundPropKey::Unknown(_) => checks.push(Check::Never),
            }
        }
        for w in pushed_where {
            checks.push(match self.tested_label(slot, w) {
                Some(label) => Check::WhereLabel {
                    slot,
                    label,
                    expr: w.clone(),
                },
                None => Check::Where { expr: w.clone() },
            });
        }
        checks
    }

    /// [`Self::node_checks`] for a node taken from an index seek on `key`, without what `proof`
    /// already answers: an inline property or a `WHERE` conjunct on the sought property that
    /// every entry read satisfies. With nothing left, the node is not read for the test.
    ///
    /// The entry is believed, as a label scan believes its own index: a node whose record is
    /// damaged or does not match the entry is not noticed here, only by a later read of it.
    fn seek_checks(
        &self,
        slot: usize,
        labels: &[LabelId],
        key: IndexKey,
        proof: Option<&Proof>,
        prop_filters: &[(BoundPropKey, Expr)],
        pushed_where: &[Expr],
    ) -> Vec<Check> {
        let Some(proof) = proof else {
            return self.node_checks(slot, labels, prop_filters, pushed_where);
        };
        let implied = |asked, value: &Expr| {
            if asked == Asked::In {
                return list_proven(proof, value, self.params);
            }
            let value = match value_source_candidate(value) {
                Some(Candidate::Literal(value)) => Some(value),
                Some(Candidate::Parameter(name)) => self.params.get(name),
                None => None,
            };
            value.is_some_and(|value| seek_implies(proof, asked, value))
        };
        let prop_filters: Vec<_> = prop_filters
            .iter()
            .filter(|(prop, value)| {
                *prop != BoundPropKey::Known(key.prop) || !implied(Asked::Eq, value)
            })
            .cloned()
            .collect();
        let pushed_where: Vec<_> = pushed_where
            .iter()
            .filter(|conjunct| {
                let Some((name, value, asked)) = match_pushed_equality(conjunct)
                    .map(|(name, value)| (name, value, Asked::Eq))
                    .or_else(|| {
                        match_pushed_prefix(conjunct)
                            .map(|(name, value)| (name, value, Asked::Prefix))
                    })
                    .or_else(|| {
                        match_pushed_in(conjunct).map(|(name, list)| (name, list, Asked::In))
                    })
                    .or_else(|| {
                        match_pushed_range(conjunct)
                            .map(|(name, value, kind)| (name, value, Asked::Range(kind)))
                    })
                else {
                    return true;
                };
                // A lookup that fails keeps the filter, which then reports it.
                self.catalog.propkey_id(name).ok().flatten() != Some(key.prop)
                    || !implied(asked, value)
            })
            .cloned()
            .collect();
        self.node_checks(slot, labels, &prop_filters, &pushed_where)
    }

    /// The checks on a relationship's far node. A node that is in a set built from an index, or
    /// from the scan that stands in for it, has the key's label.
    fn target_checks(
        &self,
        slot: usize,
        labels: &[LabelId],
        set: Option<(IndexKey, Option<Proof>)>,
        prop_filters: &[(BoundPropKey, Expr)],
        pushed_where: &[Expr],
    ) -> Vec<Check> {
        let Some((key, proof)) = set else {
            return self.node_checks(slot, labels, prop_filters, pushed_where);
        };
        let labels: Vec<_> = labels.iter().copied().filter(|&l| l != key.label).collect();
        self.seek_checks(
            slot,
            &labels,
            key,
            proof.as_ref(),
            prop_filters,
            pushed_where,
        )
    }

    /// The label `expr` asks of the node in `slot`, when that is all it asks. A statement that
    /// writes may create the name while it runs, so it looks the name up at each row; so does a
    /// name not found here, or one whose lookup fails, which [`eval`](crate::eval) then reports.
    fn tested_label(&self, slot: usize, expr: &Expr) -> Option<LabelId> {
        let ExprKind::LabelTest(base, labels) = &expr.kind else {
            return None;
        };
        let (false, ExprKind::Variable(name), [label]) = (self.writing, &base.kind, &labels[..])
        else {
            return None;
        };
        if self.cur_scope.get(name)?.0 != slot {
            return None;
        }
        self.catalog.label_id(label).ok().flatten()
    }

    fn edge_checks(
        &self,
        slot: usize,
        prop_filters: &[(BoundPropKey, Expr)],
        pushed_where: &[Expr],
    ) -> Vec<Check> {
        let mut checks = Vec::new();
        for (k, v) in prop_filters {
            match k {
                BoundPropKey::Known(prop) => checks.push(Check::EdgeProp {
                    slot,
                    prop: *prop,
                    value: v.clone(),
                }),
                BoundPropKey::Unknown(_) => checks.push(Check::Never),
            }
        }
        for w in pushed_where {
            checks.push(Check::Where { expr: w.clone() });
        }
        checks
    }

    /// Wrap `op` in a residual [`Filter`] enforcing `checks` (all must be `True`). No-op if empty.
    /// The allocated id (if any) joins `group` — `render_plan` folds this residual check into the
    /// same [`crate::explain::PlanNode`] as the scan/expand it guards, not a separate node.
    fn wrap_checks(
        &mut self,
        group: usize,
        op: BoxedOp<'t, P>,
        checks: Vec<Check>,
    ) -> BoxedOp<'t, P> {
        if checks.is_empty() {
            return op;
        }
        let keep = self.residual_keep(checks);
        let id = self.fresh_id_for(group);
        self.maybe_timed(id, Box::new(Filter::new(id, op, keep)))
    }

    /// The generator for an `UNWIND` of `source` into `slot`. A parameter, a variable and a
    /// property of a map are read in place; anything else is computed, and fails as a value
    /// carried on does.
    ///
    /// A variable resolves to its slot through [`Self::cur_scope`] at compile time; a name the
    /// binder admitted is always there, so the refusal is structurally unreachable.
    fn lower_unwind(
        &self,
        id: OpId,
        child: Option<BoxedOp<'t, P>>,
        source: &Expr,
        slot: usize,
    ) -> Result<ApplyUnwind<'t, P>, ExecError> {
        let slot_of = |name: &str| {
            self.cur_scope
                .get(name)
                .map(|slot| slot.0)
                .ok_or(ExecError::Unsupported(
                    crate::logical::APPLY_UNWIND_SOURCE_UNRESOLVED,
                ))
        };
        let read = |child, source| ApplyUnwind::new(id, child, source, self.params, slot);
        let computed = |child, source| ApplyUnwind::computed(id, child, source, self.params, slot);
        Ok(match &source.kind {
            ExprKind::Parameter(name) => read(child, UnwindSource::Parameter(name.clone())),
            ExprKind::Variable(name) => read(child, UnwindSource::Slot(slot_of(name)?)),
            ExprKind::PropertyAccess(base, key) => match &base.kind {
                ExprKind::Variable(name) => {
                    let property = UnwindSource::Property {
                        slot: slot_of(name)?,
                        key: key.clone(),
                    };
                    read(child, property).or_else(self.carried_fn(source.clone()))
                }
                _ => computed(child, UnwindExpr::Value(self.carried_fn(source.clone()))),
            },
            ExprKind::ListLiteral(items) => {
                let list = UnwindExpr::List {
                    len: items.len(),
                    item: self.item_of(items.clone()),
                };
                computed(child, list)
            }
            _ => computed(child, UnwindExpr::Value(self.carried_fn(source.clone()))),
        })
    }

    /// Where one compiled closure keeps the lists of `IN` that it hashes.
    fn in_sets(&self) -> InSets {
        InSets::new(
            self.governor.clone(),
            self.cancel.clone(),
            self.deadline,
            self.parameter_sets.clone(),
        )
    }

    /// What stops one compiled closure's work inside a row.
    fn control(&self) -> Control {
        let cancel = self.cancel.clone();
        Control::new(cancel, self.deadline, Rc::clone(&self.units))
    }

    /// [`Compiler::carried_fn`] over the items of a written list.
    fn item_of(&self, items: Vec<Expr>) -> ItemFn<'t> {
        let view = self.view;
        let catalog = self.catalog;
        let params = self.params;
        let scope = self.cur_scope;
        let db = self.db;
        let writing = self.writing;
        let in_sets = self.in_sets();
        let limits = self.value_limits();
        let control = self.control();
        Box::new(move |index, frame: &Frame, admit| {
            let ectx = EvalCtx {
                view,
                catalog,
                params,
                scope,
                db,
                strict: writing,
                strict_properties: writing,
                in_sets: Some(&in_sets),
                limits: limits.under(&control),
            };
            control.tick(1)?;
            // What is already held is admitted before it is copied.
            match held_value(&items[index], frame, &ectx) {
                Some(held) => admit.admit(ListItem::Held(held)),
                None => admit.admit(ListItem::Made(eval(&items[index], frame, &ectx)?)),
            }
        })
    }

    /// A [`KeepFn`] closure evaluating all `checks` over the shared frame + the read snapshot.
    fn residual_keep(&self, checks: Vec<Check>) -> KeepFn<'t> {
        let view = self.view;
        let catalog = self.catalog;
        let params = self.params;
        let scope = self.cur_scope;
        let db = self.db;
        let strict_properties = self.writing;
        let bitmaps = Rc::clone(&self.label_bitmaps);
        // For each check: whether it tests the label of a node whose record is read for every row
        // that passes, as far as the plan says, and the flag that can say so while the rows are
        // folded. Another test that can drop the row before the read makes a bitmap worth it.
        let read_anyway: Vec<(bool, Option<Rc<Cell<bool>>>)> = checks
            .iter()
            .map(|check| {
                let (Check::Label { slot, .. } | Check::WhereLabel { slot, .. }) = check else {
                    return (false, None);
                };
                // A property filter reads the node right after its one label test.
                let filtered = checks
                    .iter()
                    .any(|other| matches!(other, Check::NodeProp { slot: at, .. } if at == slot))
                    && checks
                        .iter()
                        .filter(|other| {
                            matches!(other, Check::Label { slot: at, .. }
                                | Check::WhereLabel { slot: at, .. } if at == slot)
                        })
                        .count()
                        == 1;
                // A later read is reached by every row only if this is the last test of all.
                let last = self.closing_pattern && checks.len() == 1;
                let grouped = self.keys_each_row.as_ref().filter(|_| last);
                (
                    filtered || (last && self.read_slots.contains(slot)),
                    grouped.and_then(|(at, told)| (at == slot).then(|| Rc::clone(told))),
                )
            })
            .collect();
        let in_sets = self.in_sets();
        let limits = self.value_limits();
        let control = self.control();
        Box::new(move |frame: &Frame| -> Result<bool, TraverseError> {
            let ectx = EvalCtx {
                view,
                catalog,
                params,
                scope,
                db,
                strict: false,
                strict_properties,
                in_sets: Some(&in_sets),
                limits: limits.under(&control),
            };
            for (c, (reads, told)) in checks.iter().zip(&read_anyway) {
                control.tick(1)?;
                let reads = *reads || told.as_ref().is_some_and(|told| told.get());
                let ok = match c {
                    Check::Never => false,
                    Check::Label { slot, label } => {
                        let id = frame.node_at(*slot)?;
                        bitmaps.borrow_mut().lists(*label, id, reads)?
                            || view
                                .node_has_label(id, *label)?
                                .ok_or(TraverseError::DanglingNode(id))?
                    }
                    Check::WhereLabel { slot, label, expr } => match frame.get(*slot) {
                        grax_traverse::EvalCell::NodeRef(id) => {
                            bitmaps.borrow_mut().lists(*label, *id, reads)?
                                || view
                                    .node_has_label(*id, *label)?
                                    .ok_or(TraverseError::DanglingNode(*id))?
                        }
                        _ => eval_predicate(expr, frame, &ectx)? == Trilean::True,
                    },
                    Check::NodeProp { slot, prop, value } => {
                        let id = frame.node_at(*slot)?;
                        let actual = read_node_prop(id, *prop, view)?;
                        prop_matches(actual, value, frame, &ectx)?
                    }
                    Check::EdgeProp { slot, prop, value } => {
                        let eid = frame
                            .get(*slot)
                            .as_edge()
                            .ok_or(TraverseError::SlotNotNode(*slot))?;
                        let actual = read_edge_prop(eid, *prop, view)?;
                        prop_matches(actual, value, frame, &ectx)?
                    }
                    Check::Where { expr } => eval_predicate(expr, frame, &ectx)? == Trilean::True,
                };
                if !ok {
                    return Ok(false);
                }
            }
            Ok(true)
        })
    }

    /// A `WHERE`/`WITH`-`WHERE` keep-closure: keep iff the predicate is definitely `True`.
    fn where_keep(&self, predicate: Expr, scope: &'t BTreeMap<String, Slot>) -> KeepFn<'t> {
        let view = self.view;
        let catalog = self.catalog;
        let params = self.params;
        let db = self.db;
        let strict_properties = self.writing;
        let in_sets = self.in_sets();
        let limits = self.value_limits();
        let control = self.control();
        Box::new(move |frame: &Frame| -> Result<bool, TraverseError> {
            let ectx = EvalCtx {
                view,
                catalog,
                params,
                scope,
                db,
                strict: false,
                strict_properties,
                in_sets: Some(&in_sets),
                limits: limits.under(&control),
            };
            control.tick(1)?;
            Ok(eval_predicate(&predicate, frame, &ectx)? == Trilean::True)
        })
    }

    fn compile_projection(
        &mut self,
        group: usize,
        child: BoxedOp<'t, P>,
        items: &[ReturnItem],
    ) -> Result<BoxedOp<'t, P>, ExecError> {
        let sorted = std::mem::take(&mut self.sorted_items);
        if self.terminal {
            // Terminal `RETURN`: each item projects into a fresh output slot the terminal
            // `MaterializeResults` hydrates; record the slots and column names.
            let mut proj_items: Vec<(usize, ProjectFn<'t>)> = Vec::with_capacity(items.len());
            let mut outputs = Vec::with_capacity(items.len());
            let mut columns = Vec::with_capacity(items.len());
            for item in items {
                let slot = self.fresh_slot();
                outputs.push(slot);
                columns.push(column_name(item));
                proj_items.push((slot, self.item_fn(&item.expr, &sorted, false)));
            }
            self.outputs = outputs;
            self.columns = columns;
            let id = self.fresh_id_for(group);
            Ok(self.maybe_timed(id, Box::new(Project::new(id, child, proj_items))))
        } else {
            // Intermediate `WITH`: only *computed* items need a projection node — a bare-variable
            // or pure-rename item carries its slot forward unchanged (the binder assigns the alias
            // the same slot), so it is a no-op here.
            let next_scope = self
                .next_scope
                .expect("a non-terminal segment is always followed by another");
            let mut proj_items: Vec<(usize, ProjectFn<'t>)> = Vec::new();
            for item in items {
                let Some(target) = target_slot(item, next_scope) else {
                    continue;
                };
                if let ExprKind::Variable(name) = &item.expr.kind {
                    if self.cur_scope.get(name).map(|s| s.0) == Some(target) {
                        continue; // pass-through: same slot on both sides
                    }
                }
                proj_items.push((target, self.item_fn(&item.expr, &sorted, true)));
            }
            if proj_items.is_empty() {
                return Ok(child);
            }
            let id = self.fresh_id_for(group);
            Ok(self.maybe_timed(id, Box::new(Project::new(id, child, proj_items))))
        }
    }

    fn value_limits(&self) -> ValueLimits<'t> {
        ValueLimits::new(self.governor)
    }

    fn project_fn(&self, expr: Expr) -> ProjectFn<'t> {
        self.eval_fn(expr, false)
    }

    /// [`Compiler::project_fn`] for a value a later part or a write clause takes: in a writing
    /// statement one that cannot be computed is an error.
    fn carried_fn(&self, expr: Expr) -> ProjectFn<'t> {
        self.eval_fn(expr, self.writing)
    }

    /// The closure for a projected item: one that a sort key is written as fails as that key does,
    /// and any other as a value `carried` on, or else returned.
    fn item_fn(&self, expr: &Expr, sorted: &[Expr], carried: bool) -> ProjectFn<'t> {
        if sorted.iter().any(|key| expr_struct_eq(key, expr)) {
            self.project_fn_scoped(expr.clone(), self.cur_scope.clone())
        } else if carried {
            self.carried_fn(expr.clone())
        } else {
            self.project_fn(expr.clone())
        }
    }

    fn eval_fn(&self, expr: Expr, strict: bool) -> ProjectFn<'t> {
        let view = self.view;
        let catalog = self.catalog;
        let params = self.params;
        let scope = self.cur_scope;
        let db = self.db;
        let strict_properties = self.writing;
        let in_sets = self.in_sets();
        let limits = self.value_limits();
        let control = self.control();
        Box::new(move |frame: &Frame| {
            let ectx = EvalCtx {
                view,
                catalog,
                params,
                scope,
                db,
                strict,
                strict_properties,
                in_sets: Some(&in_sets),
                limits: limits.under(&control),
            };
            control.tick(1)?;
            eval(&expr, frame, &ectx)
        })
    }

    /// The closure for a sort key, over an explicit **owned** scope: keys resolve against the
    /// projection's *output* columns / next-segment scope, not the pattern scope. A property that
    /// cannot be taken is an error; in a `WITH` of a writing statement so is any value that cannot
    /// be computed, since the order decides which rows are carried on.
    fn project_fn_scoped(&self, expr: Expr, scope: BTreeMap<String, Slot>) -> ProjectFn<'t> {
        let view = self.view;
        let catalog = self.catalog;
        let params = self.params;
        let db = self.db;
        let strict = self.writing && !self.terminal;
        let in_sets = self.in_sets();
        let limits = self.value_limits();
        let control = self.control();
        Box::new(move |frame: &Frame| {
            let ectx = EvalCtx {
                view,
                catalog,
                params,
                scope: &scope,
                db,
                strict,
                strict_properties: true,
                in_sets: Some(&in_sets),
                limits: limits.under(&control),
            };
            control.tick(1)?;
            eval(&expr, frame, &ectx)
        })
    }

    /// The slots that identify a projection's output rows, for a `DISTINCT` dedup: the terminal
    /// `RETURN`'s output slots, or an intermediate `WITH`'s next-segment target slots.
    fn projection_identity_slots(&self, items: &[ReturnItem]) -> Vec<usize> {
        if self.terminal {
            self.outputs.clone()
        } else {
            let next = self
                .next_scope
                .expect("a non-terminal segment has a successor");
            items
                .iter()
                .filter_map(|it| target_slot(it, next))
                .collect()
        }
    }

    /// Wrap `op` in a `DISTINCT` breaker over `slots` if `distinct`; otherwise pass it through. The
    /// allocated id (if any) joins `group` — `DISTINCT` is an arg on the same `Projection`/
    /// `Aggregate` [`crate::explain::PlanNode`], never its own node.
    fn maybe_distinct(
        &mut self,
        group: usize,
        op: BoxedOp<'t, P>,
        distinct: bool,
        slots: Vec<usize>,
    ) -> BoxedOp<'t, P> {
        if !distinct {
            return op;
        }
        let id = self.fresh_id_for(group);
        self.maybe_timed(id, Box::new(Distinct::new(id, op, slots)))
    }

    /// Compile a `RETURN`/`WITH` aggregation into a [`grax_traverse::Aggregate`] breaker: the
    /// non-aggregate items are grouping keys (`aggregate-semantics` §7), the aggregate items each a
    /// top-level function call. Returns the operator and its output slots (for a `DISTINCT` wrap).
    fn build_aggregate(
        &mut self,
        group: usize,
        child: BoxedOp<'t, P>,
        items: &[AggregateItem],
        by_node: Option<(Slot, Option<usize>)>,
    ) -> Result<(Aggregate<'t, P>, OpId, Vec<usize>), ExecError> {
        let mut groups: Vec<GroupColumn<'t>> = Vec::new();
        let mut aggs: Vec<AggColumn<'t>> = Vec::new();
        let mut out_slots: Vec<usize> = Vec::with_capacity(items.len());
        let mut columns: Vec<String> = Vec::with_capacity(items.len());
        let sorted = std::mem::take(&mut self.sorted_items);
        for item in items {
            let slot = self.aggregate_slot(item)?;
            out_slots.push(slot);
            columns.push(agg_column_name(item));
            if item.is_aggregate {
                let (kind, arg) = self.parse_aggregate(&item.expr, &sorted)?;
                aggs.push(AggColumn {
                    kind,
                    arg,
                    out_slot: slot,
                });
            } else {
                let key = self.item_fn(&item.expr, &sorted, !self.terminal);
                groups.push(GroupColumn {
                    key,
                    out_slot: slot,
                });
            }
        }
        if self.terminal {
            self.outputs = out_slots.clone();
            self.columns = columns;
        }
        let id = self.fresh_id_for(group);
        let mut aggregate = Aggregate::new(id, child, groups, aggs, self.db);
        if let Some((slot, unique)) = by_node {
            aggregate = aggregate.grouping_by_node(slot.0);
            if let Some(key) = unique {
                aggregate = aggregate.with_unique_key(key);
            }
            if let Some((_, told)) = &self.keys_each_row {
                aggregate = aggregate.telling_when_by_key(Rc::clone(told));
            }
        }
        Ok((aggregate, id, out_slots))
    }

    /// What folds this aggregation on several threads, if the statement may use them and the
    /// aggregation stands on a label scan and expansions, in the first segment.
    fn parts_of(
        &self,
        input: &PhysicalPlan,
        items: &[AggregateItem],
        by_node: Option<(Slot, Option<usize>)>,
        sorted: Vec<Expr>,
    ) -> Option<Box<dyn Parts<P> + 't>> {
        let split = self.split.as_ref()?;
        let label = parallel::anchor(input).filter(|_| self.incoming.is_none())?;
        let plan = SplitPlan {
            input: input.clone(),
            items: items.to_vec(),
            by_node,
            sorted,
            base_slots: self.base_slots,
            read_slots: self.read_slots.clone(),
            keys_each_row: self.keys_each_row.as_ref().map(|(at, _)| *at),
            closes: !self.last_step.is_null(),
            terminal: self.terminal,
        };
        Some(Box::new(parallel::Split {
            read: split.read,
            threads: split.threads.clone(),
            label,
            plan,
            scopes: self.cur_scope,
            next_scope: self.next_scope,
            params: self.params,
            db: self.db,
            governor: self.governor,
            caps: self.caps,
            cancel: self.cancel.clone(),
            deadline: self.deadline,
        }))
    }

    /// The grouping key, counted among `items`' keys, that no two nodes with one of `labels`
    /// share a value of: a property with an `Online` index on such a label that holds as many
    /// entries as different values. Equal values have one index key, so no value is then held
    /// twice. The counts are read from the snapshot that gives the rows and the keys, and are
    /// trusted as a seek trusts the index's entries.
    fn unique_key(
        &self,
        labels: &[LabelId],
        items: &[AggregateItem],
    ) -> Result<Option<usize>, ExecError> {
        if !self.view.reads_one_snapshot() {
            return Ok(None);
        }
        let indexes = grax_index::PropIndex::new(self.view);
        for (at, item) in items.iter().filter(|item| !item.is_aggregate).enumerate() {
            let ExprKind::PropertyAccess(_, name) = &item.expr.kind else {
                continue;
            };
            let Some(prop) = self.catalog.propkey_id(name)? else {
                continue;
            };
            for &label in labels {
                let key = IndexKey { label, prop };
                let Some(index) = grax_index::Index::selected_index(&indexes, key) else {
                    continue;
                };
                let (id, generation) = (index.index_id.get(), index.generation.get());
                if self.view.index_entry_count(id, generation)?
                    == self.view.index_distinct_count(id, generation)?
                {
                    #[cfg(test)]
                    crate::node_grouping::tests::PROVEN.set(Some(at));
                    return Ok(Some(at));
                }
            }
        }
        Ok(None)
    }

    /// Where an aggregation writes `item`: a fresh slot, or the next segment's for a `WITH`.
    fn aggregate_slot(&mut self, item: &AggregateItem) -> Result<usize, ExecError> {
        if self.terminal {
            return Ok(self.fresh_slot());
        }
        let scope = self
            .next_scope
            .expect("a non-terminal segment has a successor");
        agg_target_slot(item, scope).ok_or(ExecError::Unsupported(
            "WITH aggregate item without a carried alias",
        ))
    }

    /// [`Compiler::build_aggregate`] for counts that one stored total answers.
    fn compile_stored_count(
        &mut self,
        group: usize,
        total: Total,
        items: &[AggregateItem],
    ) -> Result<(BoxedOp<'t, P>, Vec<usize>), ExecError> {
        // PROFILE matches these groups to the plan's operators by position.
        for _ in 0..skipped_operators(total) {
            self.begin_node();
        }
        self.sorted_items.clear();
        let slots = items
            .iter()
            .map(|item| self.aggregate_slot(item))
            .collect::<Result<Vec<_>, _>>()?;
        if self.terminal {
            self.outputs = slots.clone();
            self.columns = items.iter().map(agg_column_name).collect();
        }
        let view = self.view;
        let read: TotalFn<'t> = Box::new(move || {
            Ok(match total {
                Total::Nodes => view.node_count(),
                Total::Label(label) => view.label_cardinality(label),
                Total::Relationships => view.edge_count(),
                Total::RelType(ty) => view.reltype_count(ty),
            }?)
        });
        let id = self.fresh_id_for(group);
        let op: BoxedOp<'t, P> =
            self.maybe_timed(id, Box::new(StoredCount::new(id, read, slots.clone())));
        Ok((op, slots))
    }

    /// Classify a single aggregate item's expression, which must be a **top-level** aggregate call
    /// (`count(*)`/`count(e)`/`sum(e)`/`avg(e)`/`min(e)`/`max(e)`/`collect(e)`). A compound
    /// expression around an aggregate (`sum(x)+1`) or a nested aggregate (`sum(count(x))`) is a
    /// documented v1 deferral, surfaced as [`ExecError::Unsupported`] rather than mis-evaluated.
    fn parse_aggregate(
        &self,
        expr: &Expr,
        sorted: &[Expr],
    ) -> Result<(AggKind, Option<ProjectFn<'t>>), ExecError> {
        let ExprKind::FunctionCall { name, args } = &expr.kind else {
            return Err(ExecError::Unsupported(
                "aggregate must be a top-level function call in v1",
            ));
        };
        // `count(*)` is the only zero-value-arg form.
        if name == "count" {
            if let [only] = args.as_slice() {
                if matches!(only.kind, ExprKind::Wildcard) {
                    return Ok((AggKind::CountStar, None));
                }
            }
        }
        let kind = match name.as_str() {
            "count" => AggKind::Count,
            "sum" => AggKind::Sum,
            "avg" => AggKind::Avg,
            "min" => AggKind::Min,
            "max" => AggKind::Max,
            "collect" => AggKind::Collect,
            _ => {
                return Err(ExecError::Unsupported(
                    "aggregate must be a top-level function call in v1",
                ))
            }
        };
        let [arg] = args.as_slice() else {
            return Err(ExecError::Unsupported("aggregate function arity"));
        };
        if crate::logical::expr_contains_aggregate(arg) {
            return Err(ExecError::Unsupported("nested aggregate"));
        }
        let arg = if sorted.iter().any(|key| expr_struct_eq(key, expr)) {
            self.project_fn_scoped(arg.clone(), self.cur_scope.clone())
        } else if self.terminal {
            self.project_fn(arg.clone())
        } else {
            self.carried_fn(arg.clone())
        };
        Ok((kind, Some(arg)))
    }

    /// The write handle a write-clause compile step needs. `None` (a plain [`execute`] call given a
    /// write-clause plan) returns the typed deferral rather than panicking —
    /// this can only happen if a caller mis-selects `execute` over `execute_write` for a statement
    /// that binding/planning already determined has a write clause.
    fn write_txn(&self) -> Result<&'t WriteTxn<'t>, ExecError> {
        self.write.ok_or(ExecError::Unsupported(
            "a write statement must be executed via execute_write",
        ))
    }

    fn local_read(&self) -> Result<&'t LR, ExecError> {
        self.local_read.ok_or(ExecError::Unsupported(
            "a write statement must be executed via execute_write",
        ))
    }

    /// A `CREATE`/`SET`/`REMOVE` label to a concrete [`LabelId`], interning it now (inside the same
    /// [`WriteTxn`] this statement is writing through) if the catalog never had this name before —
    /// unlike a `MATCH` pattern's `BoundLabel::Unknown`, which just means "matches nothing," a write
    /// clause genuinely needs the id to exist to write it (ADR: write-time names are interned only
    /// by actual Coordinator execution, never at bind/plan/`EXPLAIN` time). Interning is itself a
    /// mutation the Coordinator can refuse over-cap (`StorageError::WriteTooLarge`) — routed through
    /// [`map_write_error`] like every other Coordinator call in this module (review-caught: the
    /// bare `?` this used to be would convert via `ExecError`'s generic `#[from] StorageError`
    /// instead, so a cap breach that happened to land on an intern call surfaced as
    /// `ExecError::Storage` while every other cap breach surfaces the structured
    /// `ExecError::Traverse(TraverseError::WriteTooLarge(_))` — a caller matching on the latter
    /// would inconsistently miss this path).
    fn resolve_label(&self, l: &BoundLabel) -> Result<LabelId, ExecError> {
        match l {
            BoundLabel::Known(id) => Ok(*id),
            BoundLabel::Unknown(name) => {
                let id = self
                    .write_txn()?
                    .intern_label(name)
                    .map_err(map_write_error)?;
                Ok(id)
            }
        }
    }

    /// A `CREATE` relationship's type to a concrete [`RelTypeId`], interning an unseen name exactly
    /// like [`Compiler::resolve_label`] (including routing the cap-breach case through
    /// [`map_write_error`]). `BoundRelType::Any` (`CREATE (a)-[]->(b)`, no `:TYPE`
    /// written at all) is rejected — real Cypher requires an explicit type on a created
    /// relationship; the parser/binder share `Any` with `MATCH`'s legitimate "any type" reading, so
    /// this is the layer that actually owns the CREATE-specific requirement.
    fn resolve_rel_type(&self, r: &BoundRelType) -> Result<RelTypeId, ExecError> {
        match r {
            BoundRelType::Known(id) => Ok(*id),
            BoundRelType::Unknown(name) => {
                let id = self
                    .write_txn()?
                    .intern_reltype(name)
                    .map_err(map_write_error)?;
                Ok(id)
            }
            BoundRelType::Any => Err(ExecError::Unsupported(
                "CREATE requires an explicit relationship type",
            )),
        }
    }

    /// A property key written inline in a write clause to a concrete [`PropKeyId`], interning an
    /// unseen name exactly like [`Compiler::resolve_label`] (including the [`map_write_error`]
    /// routing for a cap breach).
    fn resolve_prop_key(&self, k: &BoundPropKey) -> Result<PropKeyId, ExecError> {
        match k {
            BoundPropKey::Known(id) => Ok(*id),
            BoundPropKey::Unknown(name) => {
                let id = self
                    .write_txn()?
                    .intern_propkey(name)
                    .map_err(map_write_error)?;
                Ok(id)
            }
        }
    }

    /// Compile each `(BoundPropKey, Expr)` pair of an inline write-clause property map into a
    /// resolved `(PropKeyId, ProjectFn)` list, evaluated fresh per buffered row.
    fn compile_write_props(
        &mut self,
        props: &[(BoundPropKey, Expr)],
    ) -> Result<Vec<(PropKeyId, ProjectFn<'t>)>, ExecError> {
        props
            .iter()
            .map(|(k, v)| Ok((self.resolve_prop_key(k)?, self.carried_fn(v.clone()))))
            .collect()
    }

    /// Compile a `CREATE` clause into a [`grax_traverse::Create`] operator over an [`Eager`]-wrapped
    /// `child` (ADR-065: the whole match-phase frontier is buffered before the first mutation runs).
    /// Walks each `BoundCreatePath` in its own written order — start node, then each
    /// (edge, node) step — so a later step's edge can reference an earlier step's freshly-created
    /// node by slot; a *reused* node (already `MATCH`-bound) contributes no [`CreateNodeSpec`], only
    /// its slot as an edge endpoint.
    ///
    /// **Wrapped in `Eager` on *both* sides — a review-caught blocker.** The input-side `Eager`
    /// (ADR-065) buffers the match phase before the first mutation runs; that alone is not enough,
    /// because `Create` itself is an ordinary *lazy* streaming operator, and `RETURN ... LIMIT`/
    /// `SKIP` are compiled ABOVE the write clause (`logical.rs`'s `lower_segment`: `wrap_write` runs
    /// before `wrap_projection_tail`). A `Limit` above a lazy `Create` stops pulling once it has
    /// enough *output* rows — so `Create::next` (and the mutation it performs) would simply never
    /// run for the remaining matched rows, silently dropping writes for `MATCH (a) CREATE (b:X)
    /// RETURN b LIMIT 1` (confirmed empirically: only 1 of N nodes got created). A write clause must
    /// run for **every** matched row regardless of what a downstream clause does with the *output*
    /// rows, so `Create` is wrapped in a second, output-side `Eager` too: it drains `Create` to
    /// exhaustion (running every mutation) on the very first pull, before any row — and therefore
    /// before any `Limit`/`Skip` above it — is ever yielded.
    fn compile_create(
        &mut self,
        group: usize,
        child: BoxedOp<'t, P>,
        clause: &BoundCreateClause,
        already_frozen: bool,
    ) -> Result<BoxedOp<'t, P>, ExecError> {
        let write = self.write_txn()?;
        let _local_read = self.local_read()?;
        let eager: BoxedOp<'t, P> = if already_frozen {
            child
        } else {
            let eager_id = self.fresh_id_for(group);
            self.maybe_timed(eager_id, Box::new(Eager::new(eager_id, child)))
        };

        let mut nodes: Vec<CreateNodeSpec<'t>> = Vec::new();
        let mut edges: Vec<CreateEdgeSpec<'t>> = Vec::new();

        for path in &clause.patterns {
            let mut prev_slot = self.compile_create_node(&path.start, &mut nodes)?;
            for (edge, node) in &path.steps {
                let node_slot = self.compile_create_node(node, &mut nodes)?;
                let rel_type = self.resolve_rel_type(&edge.rel_type)?;
                let props = self.compile_write_props(&edge.props)?;
                let edge_slot = edge.slot.map(|s| s.0);
                // The pattern's own written arrow direction decides src/dst; CREATE has no
                // "either direction" reading the way MATCH's undirected `-[]-` does.
                let (from_slot, to_slot) = match edge.direction {
                    PatternDirection::Outgoing => (prev_slot, node_slot),
                    PatternDirection::Incoming => (node_slot, prev_slot),
                    PatternDirection::Either => {
                        return Err(ExecError::Unsupported(
                            "CREATE requires a directed relationship",
                        ))
                    }
                };
                edges.push(CreateEdgeSpec {
                    from_slot,
                    to_slot,
                    edge_slot,
                    rel_type,
                    props,
                });
                prev_slot = node_slot;
            }
        }

        // The write's own id is allocated last: a plan node reports its last operator's rows, and
        // the write counts every row whatever the output side is asked for.
        let out_id = self.fresh_id_for(group);
        let id = self.fresh_id_for(group);
        let create: BoxedOp<'t, P> =
            self.maybe_timed(id, Box::new(Create::new(id, eager, nodes, edges, write)));
        Ok(self.maybe_timed(out_id, Box::new(Eager::new(out_id, create))))
    }

    /// Resolve one `CREATE` pattern node to its frame slot, pushing a [`CreateNodeSpec`] into `out`
    /// only if it is *fresh* (a reused node needs no spec — see [`Compiler::compile_create`]'s doc).
    fn compile_create_node(
        &mut self,
        node: &BoundCreateNode,
        out: &mut Vec<CreateNodeSpec<'t>>,
    ) -> Result<usize, ExecError> {
        let slot = match node.binding {
            NodeBinding::Fresh(s) => s.0,
            NodeBinding::Reused(s) => return Ok(s.0),
        };
        let mut labels = Vec::with_capacity(node.labels.len());
        for l in &node.labels {
            labels.push(self.resolve_label(l)?);
        }
        let props = self.compile_write_props(&node.props)?;
        out.push(CreateNodeSpec {
            slot,
            labels,
            props,
        });
        Ok(slot)
    }

    /// Compile a `SET` clause into a [`grax_traverse::SetProp`] operator over an [`Eager`]-wrapped
    /// `child`, itself wrapped in a second, output-side `Eager` — the same double-`Eager` shape
    /// [`Compiler::compile_create`] uses and for the identical reason (a review-caught blocker
    /// there): `SetProp` is an ordinary lazy streaming operator, and a downstream `RETURN ... LIMIT`/
    /// `SKIP` compiles *above* the write clause, so without the output-side breaker a `Limit` could
    /// stop pulling `SetProp` before every matched row's mutation ran — silently dropping writes.
    fn compile_set(
        &mut self,
        group: usize,
        child: BoxedOp<'t, P>,
        clause: &BoundSetClause,
    ) -> Result<BoxedOp<'t, P>, ExecError> {
        let write = self.write_txn()?;
        let local_read = self.local_read()?;
        let db = self.db;
        let eager_id = self.fresh_id_for(group);
        let eager: BoxedOp<'t, P> =
            self.maybe_timed(eager_id, Box::new(Eager::new(eager_id, child)));

        let items = clause
            .items
            .iter()
            .map(|item| self.compile_set_item(item))
            .collect::<Result<Vec<_>, _>>()?;

        // The write's own id is allocated last: a plan node reports its last operator's rows, and
        // the write counts every row whatever the output side is asked for.
        let out_id = self.fresh_id_for(group);
        let id = self.fresh_id_for(group);
        let set: BoxedOp<'t, P> = self.maybe_timed(
            id,
            Box::new(SetProp::new(id, eager, items, write, local_read, db)),
        );
        Ok(self.maybe_timed(out_id, Box::new(Eager::new(out_id, set))))
    }

    fn compile_set_item(&mut self, item: &BoundSetItem) -> Result<SetItemSpec<'t>, ExecError> {
        Ok(match item {
            BoundSetItem::Property {
                slot, key, value, ..
            } => SetItemSpec::Property {
                slot: slot.0,
                key: self.resolve_prop_key(key)?,
                value: self.carried_fn(value.clone()),
            },
            BoundSetItem::Label { slot, labels, .. } => {
                let mut ids = Vec::with_capacity(labels.len());
                for l in labels {
                    ids.push(self.resolve_label(l)?);
                }
                SetItemSpec::Label {
                    slot: slot.0,
                    labels: ids,
                }
            }
            BoundSetItem::ReplaceProperties { slot, props, .. } => SetItemSpec::Replace {
                slot: slot.0,
                props: self.compile_write_props(props)?,
            },
            BoundSetItem::MergeProperties { slot, props, .. } => SetItemSpec::Merge {
                slot: slot.0,
                props: self.compile_write_props(props)?,
            },
        })
    }

    /// Compile a `REMOVE` clause into a [`grax_traverse::Remove`] operator — same double-`Eager`
    /// wrap as [`Compiler::compile_set`]/[`Compiler::compile_create`], same reason.
    fn compile_remove(
        &mut self,
        group: usize,
        child: BoxedOp<'t, P>,
        clause: &BoundRemoveClause,
    ) -> Result<BoxedOp<'t, P>, ExecError> {
        let write = self.write_txn()?;
        let _local_read = self.local_read()?;
        let eager_id = self.fresh_id_for(group);
        let eager: BoxedOp<'t, P> =
            self.maybe_timed(eager_id, Box::new(Eager::new(eager_id, child)));

        let mut items = Vec::with_capacity(clause.items.len());
        for item in &clause.items {
            items.push(match item {
                BoundRemoveItem::Property { slot, key, .. } => RemoveItemSpec::Property {
                    slot: slot.0,
                    key: self.resolve_prop_key(key)?,
                },
                BoundRemoveItem::Label { slot, labels, .. } => {
                    let mut ids = Vec::with_capacity(labels.len());
                    for l in labels {
                        ids.push(self.resolve_label(l)?);
                    }
                    RemoveItemSpec::Label {
                        slot: slot.0,
                        labels: ids,
                    }
                }
            });
        }

        // The write's own id is allocated last: a plan node reports its last operator's rows, and
        // the write counts every row whatever the output side is asked for.
        let out_id = self.fresh_id_for(group);
        let id = self.fresh_id_for(group);
        let remove: BoxedOp<'t, P> =
            self.maybe_timed(id, Box::new(Remove::new(id, eager, items, write)));
        Ok(self.maybe_timed(out_id, Box::new(Eager::new(out_id, remove))))
    }

    /// Compile a `DELETE`/`DETACH DELETE` clause into a [`grax_traverse::Delete`] operator.
    ///
    /// **No `Eager` wrap needed, unlike every other write-clause compile step.** `Delete` itself is
    /// now a breaker (a review-caught fix to a real cross-row bug, see its own module doc): it drains
    /// its child to exhaustion — releasing every match-phase cursor and buffering each row's full
    /// slot snapshot — *before* bucketing every row's targets into one statement-wide edge/node set
    /// and deleting them, only then replaying the buffered rows. That single drain-then-mutate step
    /// already provides both things the input/output `Eager` pair existed for elsewhere (ADR-065
    /// Halloween safety, and immunity to a downstream `RETURN ... LIMIT`/`SKIP` truncating the
    /// mutation phase) — wrapping it in `Eager` on either side would only double-buffer the same rows.
    ///
    /// Each item is compiled to a plain [`ProjectFn`] (not a slot lookup) since a `DELETE` target,
    /// unlike `SET`/`REMOVE`'s, can be any expression the binder let through (`bind.rs`'s own doc:
    /// "whether it actually evaluates to a node/edge/path is a runtime type check") — in practice
    /// almost always a bare variable, but nothing here assumes that.
    fn compile_delete(
        &mut self,
        group: usize,
        child: BoxedOp<'t, P>,
        clause: &BoundDeleteClause,
        last: bool,
    ) -> Result<BoxedOp<'t, P>, ExecError> {
        let write = self.write_txn()?;
        let _local_read = self.local_read()?;
        let items: Vec<ProjectFn<'t>> = clause
            .items
            .iter()
            .map(|expr| self.carried_fn(expr.clone()))
            .collect();

        let id = self.fresh_id_for(group);
        let mut delete = Delete::new(id, child, clause.detach, items, write);
        if !last {
            delete = delete.recording(self.view, self.db);
        }
        Ok(self.maybe_timed(id, Box::new(delete)))
    }

    /// The most rows a `LIMIT` can take from the sort right under it, a `SKIP` between them
    /// included. Anything else between them, `DISTINCT` or a write, stands below the sort.
    fn rows_taken(&self, input: &PhysicalPlan, limit: &Expr) -> Option<u64> {
        // A count that is not one fails where it is compiled.
        let count = |expr: &Expr| self.const_u64(expr).ok();
        match input {
            PhysicalPlan::OrderBy { .. } => count(limit),
            PhysicalPlan::Skip { input, expr, .. }
                if matches!(**input, PhysicalPlan::OrderBy { .. }) =>
            {
                Some(count(limit)?.saturating_add(count(expr)?))
            }
            _ => None,
        }
    }

    /// Compile an `ORDER BY` into a [`grax_traverse::Sort`] breaker.
    ///
    /// Key resolution depends on the child. A plain `Projection` leaves its pattern variables bound
    /// (so `ORDER BY a.age` re-evaluates against the live row) alongside its output aliases, so its
    /// keys evaluate against `cur_scope` + aliases. An `Aggregate` **collapses** its inputs — only
    /// the grouped output columns survive — so each `ORDER BY` key must resolve to one of those
    /// columns (by output alias, or by matching a grouping-key/aggregate item's expression, e.g.
    /// `ORDER BY count(*)` or `ORDER BY a.city`); it then reads the already-computed output slot. A
    /// key that reads a renamed variable (`b AS a ... ORDER BY a.k`) does not match by expression,
    /// because the items are written in the old names. It, and a key matching no column, is
    /// evaluated against the output columns where they hold all its names. A key that fits neither
    /// is surfaced as [`ExecError::Unsupported`], never silently ordered by `NULL`; nor is a key
    /// that mixes old and new names, which [`Self::refuse_hidden_sort_name`] rejects first.
    fn compile_order_by(
        &mut self,
        group: usize,
        child: BoxedOp<'t, P>,
        input: &PhysicalPlan,
        items: &[OrderItem],
        keep: Option<u64>,
    ) -> Result<BoxedOp<'t, P>, ExecError> {
        self.refuse_hidden_sort_name(input, items)?;
        let cols: Vec<SortColumn<'t>> = if let PhysicalPlan::Aggregate {
            items: agg_items, ..
        } = input
        {
            let columns = self.aggregate_output_columns(agg_items);
            let output_scope: BTreeMap<String, Slot> = columns
                .iter()
                .filter_map(|(expr, alias, slot)| match (alias, &expr.kind) {
                    (Some(name), _) | (None, ExprKind::Variable(name)) => {
                        Some((name.clone(), Slot(*slot)))
                    }
                    _ => None,
                })
                .collect();
            let moved = |name: &str| {
                renames(
                    columns.iter().map(|(e, alias, _)| (alias.as_deref(), e)),
                    name,
                )
            };
            items
                .iter()
                .map(|it| {
                    // The identical item, unless a name in the key was handed to another variable.
                    // Any other key is read in the new names.
                    let item = match_projected(&it.expr, &columns);
                    let new_names = (item.is_none() || reads_name(&it.expr, &moved))
                        && !crate::logical::expr_contains_aggregate(&it.expr)
                        && !reads_name(&it.expr, &|name| !output_scope.contains_key(name));
                    let key = match item {
                        _ if new_names => {
                            self.project_fn_scoped(it.expr.clone(), output_scope.clone())
                        }
                        Some(slot) => slot_read_fn(slot),
                        None => {
                            return Err(ExecError::Unsupported(
                                "ORDER BY after aggregation must reference a grouping key or aggregate result",
                            ))
                        }
                    };
                    Ok(SortColumn {
                        key,
                        descending: it.descending,
                    })
                })
                .collect::<Result<_, ExecError>>()?
        } else {
            let order_scope = self.projection_order_scope(input);
            items
                .iter()
                .map(|it| {
                    // An aggregate appearing *only* in `ORDER BY` (not in the `RETURN`/`WITH` body)
                    // does not make this projection an `Aggregate`, so there is no grouped column to
                    // resolve against. Evaluating it as an ordinary function would fall through to
                    // `NULL` (eval.rs's function allow-list has no aggregates), silently disabling
                    // grouping and emitting ungrouped rows. Surface it as a deferral instead — never
                    // a silently-wrong result. (`RETURN a.x, count(*) ORDER BY count(*)`, where the
                    // aggregate *is* in the body, takes the `Aggregate` branch above and resolves.)
                    if crate::logical::expr_contains_aggregate(&it.expr) {
                        return Err(ExecError::Unsupported(
                            "aggregate in ORDER BY without a matching RETURN/WITH aggregate",
                        ));
                    }
                    let key = match self.hidden_item_slot(input, &it.expr) {
                        Some(slot) => slot_read_fn(slot),
                        None => self.project_fn_scoped(it.expr.clone(), order_scope.clone()),
                    };
                    Ok(SortColumn {
                        key,
                        descending: it.descending,
                    })
                })
                .collect::<Result<_, ExecError>>()?
        };
        let id = self.fresh_id_for(group);
        let sort = Sort::new(id, child, cols, self.db);
        Ok(self.maybe_timed(id, Box::new(sort.keeping(keep.unwrap_or(u64::MAX)))))
    }

    /// Refuse a sort key that has no clear meaning: written as an item, so in the old names, while
    /// reading a name handed to another variable, so in the new ones, and taking a property, label
    /// or function result from a name a computed item of this clause hides.
    fn refuse_hidden_sort_name(
        &self,
        input: &PhysicalPlan,
        keys: &[OrderItem],
    ) -> Result<(), ExecError> {
        let names: Vec<(Option<&str>, &Expr)> = match input {
            PhysicalPlan::Projection { items, .. } => items
                .iter()
                .map(|i| (i.alias.as_deref(), &i.expr))
                .collect(),
            PhysicalPlan::Aggregate { items, .. } => items
                .iter()
                .map(|i| (i.alias.as_deref(), &i.expr))
                .collect(),
            _ => return Ok(()),
        };
        let moved = |name: &str| renames(names.iter().copied(), name);
        for key in keys {
            let mixed = names.iter().any(|(_, e)| expr_struct_eq(e, &key.expr))
                && reads_name(&key.expr, &moved);
            if !mixed {
                continue;
            }
            let taken = names.iter().find_map(|&(alias, e)| {
                let alias = alias.filter(|a| {
                    !matches!(e.kind, ExprKind::Variable(_)) && self.cur_scope.contains_key(*a)
                })?;
                takes_from(&key.expr, &|name| name == alias).then_some(alias)
            });
            if let Some(name) = taken {
                return Err(ExecError::HiddenSortName(name.to_owned()));
            }
        }
        Ok(())
    }

    /// The slot of the projected item written exactly as `key`, where a computed item's alias hides
    /// a name `key` reads (`a.k AS a ... ORDER BY a.k`). A name handed to another variable
    /// (`b AS a`) keeps its new meaning.
    fn hidden_item_slot(&self, input: &PhysicalPlan, key: &Expr) -> Option<usize> {
        let PhysicalPlan::Projection { items, .. } = input else {
            return None;
        };
        let names = || items.iter().map(|i| (i.alias.as_deref(), &i.expr));
        let hidden = |name: &str| {
            names()
                .any(|(alias, e)| alias == Some(name) && !matches!(e.kind, ExprKind::Variable(_)))
        };
        if !reads_name(key, &hidden) || reads_name(key, &|name| renames(names(), name)) {
            return None;
        }
        let at = items.iter().position(|i| expr_struct_eq(&i.expr, key))?;
        if self.terminal {
            self.outputs.get(at).copied()
        } else {
            target_slot(&items[at], self.next_scope?)
        }
    }

    /// The scope a *projection's* `ORDER BY` keys resolve against: the live pattern variables
    /// (terminal `RETURN`) or the next-segment scope (intermediate `WITH`), plus the output aliases.
    /// The display name of a column is not a name a key can read.
    fn projection_order_scope(&self, input: &PhysicalPlan) -> BTreeMap<String, Slot> {
        if !self.terminal {
            return self.next_scope.cloned().unwrap_or_default();
        }
        let mut scope = self.cur_scope.clone();
        if let PhysicalPlan::Projection { items, .. } = input {
            for (item, slot) in items.iter().zip(&self.outputs) {
                // A bare variable is in scope already, and its alias elsewhere takes the name.
                if let Some(name) = &item.alias {
                    scope.insert(name.clone(), Slot(*slot));
                }
            }
        }
        scope
    }

    /// The aggregate's output columns as `(item expression, alias, output slot)`, for resolving an
    /// `ORDER BY` key against them. Uses the recorded terminal output slots, or the next-segment
    /// target slots for an intermediate `WITH` aggregate.
    fn aggregate_output_columns(
        &self,
        agg_items: &[AggregateItem],
    ) -> Vec<(Expr, Option<String>, usize)> {
        if self.terminal {
            agg_items
                .iter()
                .zip(&self.outputs)
                .map(|(it, &slot)| (it.expr.clone(), it.alias.clone(), slot))
                .collect()
        } else {
            let next = match self.next_scope {
                Some(s) => s,
                None => return Vec::new(),
            };
            agg_items
                .iter()
                .filter_map(|it| {
                    agg_target_slot(it, next).map(|slot| (it.expr.clone(), it.alias.clone(), slot))
                })
                .collect()
        }
    }

    /// Evaluate a `SKIP`/`LIMIT` expression to a non-negative `u64` constant (a literal or a
    /// parameter — it cannot reference row variables, so an empty frame/scope suffices).
    fn const_u64(&self, expr: &Expr) -> Result<u64, ExecError> {
        let frame = Frame::new(0, 0);
        let control = self.control();
        let ectx = EvalCtx {
            view: self.view,
            catalog: self.catalog,
            params: self.params,
            scope: &EMPTY_SCOPE,
            db: self.db,
            strict: false,
            strict_properties: self.writing,
            in_sets: None,
            limits: self.value_limits().under(&control),
        };
        match eval(expr, &frame, &ectx)? {
            grax_traverse::EvalCell::Value(Value::Int(n)) if n >= 0 => Ok(n as u64),
            grax_traverse::EvalCell::Value(v) => Err(ExecError::InvalidSkipLimit(v)),
            _ => Err(ExecError::InvalidSkipLimit(Value::Null)),
        }
    }
}

/// The sort keys that sort by the value of an item written as they are. A key that reads a name
/// handed to another variable is read in the new names instead, unless the projection aggregates
/// and does not project all the key's names.
fn keys_sorting_by_an_item(input: &PhysicalPlan, keys: &[OrderItem]) -> Vec<Expr> {
    let (names, aggregates): (Vec<(Option<&str>, &Expr)>, bool) = match input {
        PhysicalPlan::Projection { items, .. } => (
            items
                .iter()
                .map(|i| (i.alias.as_deref(), &i.expr))
                .collect(),
            false,
        ),
        PhysicalPlan::Aggregate { items, .. } => (
            items
                .iter()
                .map(|i| (i.alias.as_deref(), &i.expr))
                .collect(),
            true,
        ),
        _ => return Vec::new(),
    };
    let moved = |name: &str| renames(names.iter().copied(), name);
    let projected = |name: &str| {
        names.iter().any(|&(alias, e)| match (alias, &e.kind) {
            (Some(out), _) => out == name,
            (None, ExprKind::Variable(out)) => out == name,
            _ => false,
        })
    };
    keys.iter()
        .filter(|key| {
            let new_names = reads_name(&key.expr, &moved)
                && !(aggregates && reads_name(&key.expr, &|name| !projected(name)));
            !new_names && names.iter().any(|(_, e)| expr_struct_eq(e, &key.expr))
        })
        .map(|key| key.expr.clone())
        .collect()
}

/// Empties the read's record slots, and lets go of what it holds open, when the statement that
/// filled them ends: on success, on error and on unwinding. [`execute`] and its kin hold one; a
/// caller of [`drive_plan_into_sink`] whose plan reads through a snapshot holds its own.
pub struct StatementRecords<'a, R: QueryReadProduct>(pub &'a R);

impl<R: QueryReadProduct> Drop for StatementRecords<'_, R> {
    fn drop(&mut self) {
        self.0.forget_records();
    }
}

/// The node the aggregation of `plan` groups by first, where one does.
fn grouped_by_node(plan: &PhysicalPlan) -> Option<Slot> {
    match plan {
        PhysicalPlan::Aggregate { by_node, .. } => *by_node,
        PhysicalPlan::Selection { input, .. }
        | PhysicalPlan::Projection { input, .. }
        | PhysicalPlan::OrderBy { input, .. }
        | PhysicalPlan::Skip { input, .. }
        | PhysicalPlan::Limit { input, .. } => grouped_by_node(input),
        _ => None,
    }
}

/// The last step of a segment's pattern, where no predicate over the matched rows follows it.
fn last_step(plan: &PhysicalPlan) -> Option<&PhysicalOp> {
    match plan {
        PhysicalPlan::Scan(op) => Some(op),
        PhysicalPlan::Projection { input, .. }
        | PhysicalPlan::Aggregate { input, .. }
        | PhysicalPlan::OrderBy { input, .. }
        | PhysicalPlan::Skip { input, .. }
        | PhysicalPlan::Limit { input, .. } => last_step(input),
        _ => None,
    }
}

/// Whether the statement has a write clause.
pub(crate) fn writes(physical: &PhysicalParsedStatement) -> bool {
    match &physical.statement {
        PhysicalStatement::Query(query) => query.segments.iter().any(plan_writes),
        PhysicalStatement::CreateIndex(_) | PhysicalStatement::DropIndex(_) => false,
    }
}

/// Whether `plan` has a write clause.
fn plan_writes(plan: &PhysicalPlan) -> bool {
    match plan {
        PhysicalPlan::Scan(_) => false,
        PhysicalPlan::Create { .. }
        | PhysicalPlan::SetProp { .. }
        | PhysicalPlan::Remove { .. }
        | PhysicalPlan::Delete { .. } => true,
        PhysicalPlan::Selection { input, .. }
        | PhysicalPlan::Projection { input, .. }
        | PhysicalPlan::Aggregate { input, .. }
        | PhysicalPlan::OrderBy { input, .. }
        | PhysicalPlan::Skip { input, .. }
        | PhysicalPlan::Limit { input, .. } => plan_writes(input),
    }
}

/// Whether `plan` is the top of a `RETURN`/`WITH` projection body (see `wrap_projection_tail`).
fn is_projection_tail(plan: &PhysicalPlan) -> bool {
    matches!(
        plan,
        PhysicalPlan::Projection { .. }
            | PhysicalPlan::Aggregate { .. }
            | PhysicalPlan::OrderBy { .. }
            | PhysicalPlan::Skip { .. }
            | PhysicalPlan::Limit { .. }
    )
}

fn rel_ty(rt: &BoundRelType) -> Option<RelTypeId> {
    match rt {
        BoundRelType::Known(id) => Some(*id),
        // `Any` matches every type. `Unknown` reaches here only on a range that starts at zero, and
        // is read as untyped: that is safe only because `physical::longest_path` caps the range at
        // zero, so no relationship is followed. Any other unknown name makes an `EmptyScan`.
        BoundRelType::Any | BoundRelType::Unknown(_) => None,
    }
}

/// The output column name for a `RETURN` item: its explicit alias, else a best-effort rendering of
/// the expression (a bare variable or property access reads naturally; anything else is labelled
/// generically — Cypher's exact auto-naming of computed columns is not part of v1's locked scope).
fn column_name(item: &ReturnItem) -> String {
    if let Some(a) = &item.alias {
        return a.clone();
    }
    render_name(&item.expr)
}

fn render_name(expr: &Expr) -> String {
    match &expr.kind {
        ExprKind::Variable(n) => n.clone(),
        ExprKind::PropertyAccess(base, key) => format!("{}.{}", render_name(base), key),
        ExprKind::Parameter(n) => format!("${n}"),
        ExprKind::FunctionCall { name, .. } => format!("{name}(...)"),
        _ => "expr".to_string(),
    }
}

/// The slot a `WITH` item projects into in the next segment's scope, or `None` if the alias/name is
/// not carried forward (nothing downstream can reference it — treated as a no-op).
fn target_slot(item: &ReturnItem, next_scope: &BTreeMap<String, Slot>) -> Option<usize> {
    let name = match (&item.alias, &item.expr.kind) {
        (Some(a), _) => a.as_str(),
        (None, ExprKind::Variable(v)) => v.as_str(),
        _ => return None,
    };
    next_scope.get(name).map(|s| s.0)
}

/// [`column_name`] for an [`AggregateItem`] (an alias, else a best-effort rendering of its expr).
fn agg_column_name(item: &AggregateItem) -> String {
    item.alias
        .clone()
        .unwrap_or_else(|| render_name(&item.expr))
}

/// [`target_slot`] for an [`AggregateItem`] — the next-segment slot a `WITH` aggregate column
/// projects into.
fn agg_target_slot(item: &AggregateItem, next_scope: &BTreeMap<String, Slot>) -> Option<usize> {
    let name = match (&item.alias, &item.expr.kind) {
        (Some(a), _) => a.as_str(),
        (None, ExprKind::Variable(v)) => v.as_str(),
        _ => return None,
    };
    next_scope.get(name).map(|s| s.0)
}

/// A key/projection closure that simply reads slot `slot` — used for an `ORDER BY` key that resolves
/// to an already-computed aggregate output column (no re-evaluation, no scope).
fn slot_read_fn<'a>(slot: usize) -> ProjectFn<'a> {
    Box::new(move |frame: &Frame| Ok(frame.get(slot).clone()))
}

/// Whether an `(alias, expression)` item hands `name` to another variable, as `b AS a` does to `a`.
fn renames<'e>(mut items: impl Iterator<Item = (Option<&'e str>, &'e Expr)>, name: &str) -> bool {
    items.any(|(alias, expr)| {
        alias == Some(name) && matches!(&expr.kind, ExprKind::Variable(old) if old != name)
    })
}

/// Whether `expr` reads a variable `name` accepts, outside its aggregate calls (whose arguments
/// read the rows before grouping).
fn reads_name(expr: &Expr, name: &dyn Fn(&str) -> bool) -> bool {
    let reads = |e: &Expr| reads_name(e, name);
    match &expr.kind {
        ExprKind::Variable(v) => name(v),
        ExprKind::Literal(_) | ExprKind::Parameter(_) | ExprKind::Wildcard => false,
        ExprKind::PropertyAccess(base, _) | ExprKind::LabelTest(base, _) => reads(base),
        ExprKind::ListLiteral(items) => items.iter().any(reads),
        ExprKind::FunctionCall { args, .. } => {
            // Aggregate calls do not nest, so this call is one if only it, not an argument, is.
            let is_aggregate = crate::logical::expr_contains_aggregate(expr)
                && !args.iter().any(crate::logical::expr_contains_aggregate);
            !is_aggregate && args.iter().any(reads)
        }
        ExprKind::Unary { expr, .. } | ExprKind::IsNull { expr, .. } => reads(expr),
        ExprKind::Binary { lhs, rhs, .. } => reads(lhs) || reads(rhs),
        ExprKind::InList { expr, list } => reads(expr) || reads(list),
        ExprKind::Case {
            operand,
            branches,
            otherwise,
        } => case_parts(operand, branches, otherwise).any(reads),
    }
}

/// Whether `expr` takes a property, a label or a function result from a variable `name` accepts.
fn takes_from(expr: &Expr, name: &dyn Fn(&str) -> bool) -> bool {
    let takes = |e: &Expr| takes_from(e, name);
    match &expr.kind {
        ExprKind::Literal(_)
        | ExprKind::Parameter(_)
        | ExprKind::Variable(_)
        | ExprKind::Wildcard => false,
        ExprKind::PropertyAccess(base, _) | ExprKind::LabelTest(base, _) => reads_name(base, name),
        ExprKind::FunctionCall { args, .. } => args.iter().any(|a| reads_name(a, name)),
        ExprKind::ListLiteral(items) => items.iter().any(takes),
        ExprKind::Unary { expr, .. } | ExprKind::IsNull { expr, .. } => takes(expr),
        ExprKind::Binary { lhs, rhs, .. } => takes(lhs) || takes(rhs),
        ExprKind::InList { expr, list } => takes(expr) || takes(list),
        ExprKind::Case {
            operand,
            branches,
            otherwise,
        } => case_parts(operand, branches, otherwise).any(takes),
    }
}

/// Resolve an `ORDER BY` key against an aggregate's output columns `(expr, alias, slot)`: a bare
/// variable naming an output alias, or an expression structurally equal to a grouping-key/aggregate
/// item, maps to that column's output slot. `None` if it references neither.
fn match_projected(expr: &Expr, columns: &[(Expr, Option<String>, usize)]) -> Option<usize> {
    if let ExprKind::Variable(name) = &expr.kind {
        for (_, alias, slot) in columns {
            if alias.as_deref() == Some(name.as_str()) {
                return Some(*slot);
            }
        }
    }
    for (col_expr, _, slot) in columns {
        if expr_struct_eq(col_expr, expr) {
            return Some(*slot);
        }
    }
    None
}

/// Structural equality of two expressions (the AST deliberately omits `PartialEq`, ast.rs; this is a
/// purpose-built comparison for matching an `ORDER BY` key to a projection item). Literals compare by
/// **exact structure** (`1` and `1.0` are distinct — different variants), not the total order.
fn expr_struct_eq(a: &Expr, b: &Expr) -> bool {
    use ExprKind::*;
    match (&a.kind, &b.kind) {
        (Literal(x), Literal(y)) => value_struct_eq(x, y),
        (Parameter(x), Parameter(y)) => x == y,
        (Variable(x), Variable(y)) => x == y,
        (PropertyAccess(bx, kx), PropertyAccess(by, ky)) => kx == ky && expr_struct_eq(bx, by),
        (LabelTest(bx, lx), LabelTest(by, ly)) => lx == ly && expr_struct_eq(bx, by),
        (ListLiteral(xs), ListLiteral(ys)) => {
            xs.len() == ys.len() && xs.iter().zip(ys).all(|(x, y)| expr_struct_eq(x, y))
        }
        (FunctionCall { name: nx, args: ax }, FunctionCall { name: ny, args: ay }) => {
            nx == ny && ax.len() == ay.len() && ax.iter().zip(ay).all(|(x, y)| expr_struct_eq(x, y))
        }
        (Wildcard, Wildcard) => true,
        (Unary { op: ox, expr: ex }, Unary { op: oy, expr: ey }) => {
            ox == oy && expr_struct_eq(ex, ey)
        }
        (
            Binary {
                op: ox,
                lhs: lx,
                rhs: rx,
            },
            Binary {
                op: oy,
                lhs: ly,
                rhs: ry,
            },
        ) => ox == oy && expr_struct_eq(lx, ly) && expr_struct_eq(rx, ry),
        (
            IsNull {
                expr: ex,
                negated: nx,
            },
            IsNull {
                expr: ey,
                negated: ny,
            },
        ) => nx == ny && expr_struct_eq(ex, ey),
        (InList { expr: ex, list: lx }, InList { expr: ey, list: ly }) => {
            expr_struct_eq(ex, ey) && expr_struct_eq(lx, ly)
        }
        (
            Case {
                operand: ox,
                branches: bx,
                otherwise: ex,
            },
            Case {
                operand: oy,
                branches: by,
                otherwise: ey,
            },
        ) => {
            // Which parts there are first: the same list of parts could be split otherwise.
            ox.is_some() == oy.is_some()
                && bx.len() == by.len()
                && ex.is_some() == ey.is_some()
                && case_parts(ox, bx, ex)
                    .zip(case_parts(oy, by, ey))
                    .all(|(x, y)| expr_struct_eq(x, y))
        }
        _ => false,
    }
}

/// Exact structural equality of two literal [`Value`]s for [`expr_struct_eq`] — same variant and
/// same value (`Float` by bit pattern, so `1` ≠ `1.0` and no numeric unification). Lexer literals
/// are always scalars, but this stays total over every `Value` variant.
fn value_struct_eq(a: &Value, b: &Value) -> bool {
    use Value::*;
    match (a, b) {
        (Null, Null) => true,
        (Bool(x), Bool(y)) => x == y,
        (Int(x), Int(y)) => x == y,
        (Float(x), Float(y)) => x.to_bits() == y.to_bits(),
        (Str(x), Str(y)) => x == y,
        (Bytes(x), Bytes(y)) => x == y,
        (List(x), List(y)) => {
            x.len() == y.len() && x.iter().zip(y).all(|(a, b)| value_struct_eq(a, b))
        }
        (Map(x), Map(y)) => {
            x.len() == y.len()
                && x.iter()
                    .zip(y)
                    .all(|((ka, va), (kb, vb))| ka == kb && value_struct_eq(va, vb))
        }
        _ => false,
    }
}

// --------------------------------------------------------------------------------------------
// Slot sizing + parameter collection (static plan walks).
// --------------------------------------------------------------------------------------------

/// The highest [`Slot`] index any operator or scope references — scratch slots (unnamed edges,
/// var-length paths, `RETURN` outputs) are allocated strictly above it so they never collide with a
/// bound variable.
fn max_slot(query: &crate::physical::PhysicalQuery, scopes: &[BTreeMap<String, Slot>]) -> usize {
    let mut m = 0usize;
    for scope in scopes {
        for s in scope.values() {
            m = m.max(s.0);
        }
    }
    for seg in &query.segments {
        max_slot_plan(seg, &mut m);
    }
    m
}

fn max_slot_plan(plan: &PhysicalPlan, m: &mut usize) {
    match plan {
        PhysicalPlan::Scan(op) => max_slot_op(op, m),
        PhysicalPlan::Selection { input, .. }
        | PhysicalPlan::Projection { input, .. }
        | PhysicalPlan::Aggregate { input, .. }
        | PhysicalPlan::OrderBy { input, .. }
        | PhysicalPlan::Skip { input, .. }
        | PhysicalPlan::Limit { input, .. }
        | PhysicalPlan::SetProp { input, .. }
        | PhysicalPlan::Remove { input, .. }
        | PhysicalPlan::Delete { input, .. } => max_slot_plan(input, m),
        // `CREATE`'s own pattern allocates FRESH slots the match-phase `input` never sees (e.g. an
        // anonymous `CREATE (:Person)` node, or any node/edge variable only introduced by this
        // clause) — unlike `SET`/`REMOVE`/`DELETE`, which only ever reference already-`MATCH`-bound
        // slots `input`'s own walk already counts. Missing this undercounts `total_slots`,
        // producing an out-of-bounds `frame.set` the first time such a fresh slot is written.
        PhysicalPlan::Create { input, clause } => {
            for path in &clause.patterns {
                bump_create_node_slot(&path.start, m);
                for (edge, node) in &path.steps {
                    if let Some(s) = edge.slot {
                        *m = (*m).max(s.0);
                    }
                    bump_create_node_slot(node, m);
                }
            }
            max_slot_plan(input, m);
        }
    }
}

fn bump_create_node_slot(node: &BoundCreateNode, m: &mut usize) {
    let s = match node.binding {
        NodeBinding::Fresh(s) | NodeBinding::Reused(s) => s,
    };
    *m = (*m).max(s.0);
}

fn max_slot_op(op: &PhysicalOp, m: &mut usize) {
    let bump = |s: Slot, m: &mut usize| *m = (*m).max(s.0);
    match op {
        PhysicalOp::Unit { .. } => {}
        // Core-P6B sub-slice 4a: `child`, when present, is always a self-contained generator this
        // segment also opens with -- must still recurse so its own slot is counted.
        PhysicalOp::EmptyScan { child, .. } | PhysicalOp::Unsupported { child, .. } => {
            if let Some(c) = child {
                max_slot_op(c, m);
            }
        }
        PhysicalOp::ApplyUnwind { slot, child, .. } => {
            bump(*slot, m);
            if let Some(c) = child {
                max_slot_op(c, m);
            }
        }
        PhysicalOp::ResidualFilter { child, slot, .. } => {
            bump(*slot, m);
            max_slot_op(child, m);
        }
        PhysicalOp::AllNodesScan { slot, .. }
        | PhysicalOp::NodeByIdSeek { slot, .. }
        | PhysicalOp::LabelScan { slot, .. }
        | PhysicalOp::IndexSeekScan { slot, .. } => bump(*slot, m),
        // `applied` is one of the three seed-scan shapes above -- recursing into it bumps its own
        // slot exactly like it would as an ordinary seed.
        PhysicalOp::ApplySeek { child, applied, .. } => {
            max_slot_op(child, m);
            max_slot_op(applied, m);
        }
        PhysicalOp::Expand {
            child,
            from,
            to,
            edge,
            ..
        } => {
            bump(*from, m);
            bump(*to, m);
            if let Some(e) = edge {
                bump(*e, m);
            }
            max_slot_op(child, m);
        }
        PhysicalOp::ExpandInto {
            child,
            from,
            target,
            edge,
            ..
        } => {
            bump(*from, m);
            if let Some(e) = edge {
                bump(*e, m);
            }
            match target {
                PhysicalCloseTarget::Slot(s) => bump(*s, m),
                PhysicalCloseTarget::BuildSet { to_slot, .. } => bump(*to_slot, m),
            }
            max_slot_op(child, m);
        }
        PhysicalOp::VarLengthExpand {
            child,
            from,
            to,
            target,
            edge,
            ..
        } => {
            bump(*from, m);
            bump(*to, m);
            if let PhysicalVarTarget::Node(s) = target {
                bump(*s, m);
            }
            if let Some(e) = edge {
                bump(*e, m);
            }
            max_slot_op(child, m);
        }
    }
}

/// What the walk of a segment's expressions finds.
#[derive(Default)]
struct Uses {
    /// The `$name`s used.
    params: HashSet<String>,
    /// The variables whose properties are read row by row.
    read: HashSet<String>,
}

fn collect_params_plan(plan: &PhysicalPlan, out: &mut Uses) {
    match plan {
        PhysicalPlan::Scan(op) => collect_params_op(op, out),
        PhysicalPlan::Selection {
            input, predicate, ..
        } => {
            collect_params_expr(predicate, out);
            collect_params_plan(input, out);
        }
        PhysicalPlan::Projection { input, items, .. } => {
            for it in items {
                collect_params_expr(&it.expr, out);
            }
            collect_params_plan(input, out);
        }
        PhysicalPlan::Aggregate {
            input,
            items,
            by_node,
            ..
        } => {
            for it in items {
                // A key of a grouping by node is read once a node, not for each row. It is passed
                // over whole, which is right only because `key_variable` allows nothing but a plain
                // property as a key: it holds no parameter and no other variable.
                if by_node.is_some() && !it.is_aggregate {
                    continue;
                }
                collect_params_expr(&it.expr, out);
            }
            collect_params_plan(input, out);
        }
        PhysicalPlan::OrderBy { input, items, .. } => {
            let mut sort = Uses::default();
            for it in items {
                collect_params_expr(&it.expr, &mut sort);
            }
            out.params.extend(sort.params);
            // Over an aggregation the sort reads its output, a row a group, not the matched rows.
            if !matches!(**input, PhysicalPlan::Aggregate { .. }) {
                out.read.extend(sort.read);
            }
            collect_params_plan(input, out);
        }
        PhysicalPlan::Skip { input, expr, .. } | PhysicalPlan::Limit { input, expr, .. } => {
            collect_params_expr(expr, out);
            collect_params_plan(input, out);
        }
        PhysicalPlan::Create { input, clause } => {
            collect_params_create_clause(clause, out);
            collect_params_plan(input, out);
        }
        PhysicalPlan::SetProp { input, clause } => {
            collect_params_set_clause(clause, out);
            collect_params_plan(input, out);
        }
        PhysicalPlan::Remove { input, .. } => {
            // `REMOVE` items are bare keys/labels, never a value expression — nothing to collect.
            collect_params_plan(input, out);
        }
        PhysicalPlan::Delete { input, clause } => {
            for e in &clause.items {
                collect_params_expr(e, out);
            }
            collect_params_plan(input, out);
        }
    }
}

/// Every parameter a `CREATE` clause's own inline property-value expressions reference — the
/// write-clause counterpart of [`collect_params_op`]'s scan/expand `prop_filters`/`pushed_where`
/// walk. Without this, a parameter referenced *only* inside a write clause (never in the `MATCH`
/// it sits below) would never reach `out`, so [`execute_inner`]'s upfront "every `$name` must be
/// bound" pre-check would silently miss it — `eval`'s own `Parameter` arm defaults a missing
/// parameter to `NULL` rather than erroring (the total-evaluator design), so an uncaught-here
/// parameter doesn't crash, it silently writes a wrong value. This walk is what makes the pre-check
/// exhaustive over write clauses too.
fn collect_params_create_clause(clause: &BoundCreateClause, out: &mut Uses) {
    let props = |ps: &[(BoundPropKey, Expr)], out: &mut Uses| {
        for (_, e) in ps {
            collect_params_expr(e, out);
        }
    };
    for path in &clause.patterns {
        props(&path.start.props, out);
        for (edge, node) in &path.steps {
            props(&edge.props, out);
            props(&node.props, out);
        }
    }
}

/// [`collect_params_create_clause`]'s counterpart for `SET` (`Property`/`ReplaceProperties`/
/// `MergeProperties` all carry value expressions; `Label` does not).
fn collect_params_set_clause(clause: &BoundSetClause, out: &mut Uses) {
    for item in &clause.items {
        match item {
            BoundSetItem::Property { value, .. } => collect_params_expr(value, out),
            BoundSetItem::Label { .. } => {}
            BoundSetItem::ReplaceProperties { props, .. }
            | BoundSetItem::MergeProperties { props, .. } => {
                for (_, e) in props {
                    collect_params_expr(e, out);
                }
            }
        }
    }
}

fn collect_params_op(op: &PhysicalOp, out: &mut Uses) {
    let props = |ps: &[(BoundPropKey, Expr)], out: &mut Uses| {
        for (_, e) in ps {
            collect_params_expr(e, out);
        }
    };
    let wheres = |ws: &[Expr], out: &mut Uses| {
        for w in ws {
            collect_params_expr(w, out);
        }
    };
    match op {
        PhysicalOp::Unit { .. } => {}
        // Core-P6B sub-slice 4a: `child`, when present, is always a self-contained generator this
        // segment also opens with -- must still recurse so a missing admitted source parameter
        // still pre-validates as `ExecError::UnknownParameter`.
        PhysicalOp::EmptyScan { child, .. } | PhysicalOp::Unsupported { child, .. } => {
            if let Some(c) = child {
                collect_params_op(c, out);
            }
        }
        // Core-P6B sub-slice 4a: collecting `source`'s own parameter reference here, ahead of
        // `compile_op`, is exactly what makes a missing admitted source parameter surface as
        // `ExecError::UnknownParameter`. Since Pass 6 made the generator live this is load-bearing
        // rather than belt-and-braces: without it an absent parameter would resolve by reference to
        // `Value::Null` and *silently succeed with zero rows* (ADR-083's own null rule), not refuse.
        // The upfront pre-validation loop (this function's own caller chain) always runs before
        // `compile_query`'s per-segment `compile_plan` loop.
        PhysicalOp::ApplyUnwind { source, child, .. } => {
            collect_params_expr(source, out);
            if let Some(c) = child {
                collect_params_op(c, out);
            }
        }
        PhysicalOp::ResidualFilter {
            child,
            prop_filters,
            pushed_where,
            ..
        } => {
            props(prop_filters, out);
            wheres(pushed_where, out);
            collect_params_op(child, out);
        }
        PhysicalOp::AllNodesScan {
            prop_filters,
            pushed_where,
            ..
        }
        | PhysicalOp::LabelScan {
            prop_filters,
            pushed_where,
            ..
        }
        | PhysicalOp::IndexSeekScan {
            prop_filters,
            pushed_where,
            ..
        } => {
            props(prop_filters, out);
            wheres(pushed_where, out);
        }
        PhysicalOp::NodeByIdSeek {
            ids,
            prop_filters,
            pushed_where,
            ..
        } => {
            out.params
                .extend(ids.iter().flat_map(IdSource::parameters).cloned());
            props(prop_filters, out);
            wheres(pushed_where, out);
        }
        // `applied` is one of the three seed-scan shapes above -- recursing into it collects its
        // own parameter references exactly like it would as an ordinary seed.
        PhysicalOp::ApplySeek { child, applied, .. } => {
            collect_params_op(child, out);
            collect_params_op(applied, out);
        }
        PhysicalOp::Expand {
            child,
            edge_prop_filters,
            edge_pushed_where,
            to_prop_filters,
            to_pushed_where,
            ..
        }
        | PhysicalOp::ExpandInto {
            child,
            edge_prop_filters,
            edge_pushed_where,
            to_prop_filters,
            to_pushed_where,
            ..
        }
        | PhysicalOp::VarLengthExpand {
            child,
            edge_prop_filters,
            edge_pushed_where,
            to_prop_filters,
            to_pushed_where,
            ..
        } => {
            props(edge_prop_filters, out);
            wheres(edge_pushed_where, out);
            props(to_prop_filters, out);
            wheres(to_pushed_where, out);
            collect_params_op(child, out);
        }
    }
}

fn collect_params_expr(expr: &Expr, out: &mut Uses) {
    match &expr.kind {
        ExprKind::Parameter(name) => {
            out.params.insert(name.clone());
        }
        ExprKind::Literal(_) | ExprKind::Variable(_) | ExprKind::Wildcard => {}
        ExprKind::PropertyAccess(b, _) => {
            if let ExprKind::Variable(name) = &b.kind {
                out.read.insert(name.clone());
            }
            collect_params_expr(b, out);
        }
        ExprKind::LabelTest(b, _) => collect_params_expr(b, out),
        ExprKind::ListLiteral(items) => {
            for e in items {
                collect_params_expr(e, out);
            }
        }
        ExprKind::FunctionCall { args, .. } => {
            for e in args {
                collect_params_expr(e, out);
            }
        }
        ExprKind::Unary { expr, .. } => collect_params_expr(expr, out),
        ExprKind::Binary { lhs, rhs, .. } => {
            collect_params_expr(lhs, out);
            collect_params_expr(rhs, out);
        }
        ExprKind::IsNull { expr, .. } => collect_params_expr(expr, out),
        ExprKind::InList { expr, list } => {
            collect_params_expr(expr, out);
            collect_params_expr(list, out);
        }
        ExprKind::Case {
            operand,
            branches,
            otherwise,
        } => {
            for part in case_parts(operand, branches, otherwise) {
                collect_params_expr(part, out);
            }
        }
    }
}

// ---- Review correction (05f4, finding 1): the structural one-shot PROFILE-write drive seam -----
//
// `drive_profile_write_once`'s doc explains the *compile-time* half of this proof: a generic
// `F: FnOnce` parameter cannot be called twice from within the body that receives it, so the review's
// counterexample (call `execute_profile` a second time from inside the commit/rollback decision,
// keep the first outcome, discard the second) no longer compiles at that seam. That half was checked
// by hand for this correction, not left as an assertion here: a temporary local edit re-adding
// `let _second = drive(&write);` right after the existing `let outcome = drive(&write);` line in
// `drive_profile_write_once` was confirmed to fail with `error[E0382]: use of moved value: `drive``,
// then reverted before this commit -- exactly reproducing the reviewer's "call the drive twice,
// discard one outcome" mutation at the one seam `execute_profile_and_commit` now funnels through.
// The alternate mutation inside the production closure (`drive.run(write)` twice, discarding the
// second result) independently fails with E0382 because `run` consumes the non-`Copy` request.
//
// These tests check the runtime half a compile-time proof can't: the one call this seam does allow
// really does drive (never zero), never drives twice (a fresh call counter), and its outcome really
// does decide commit-vs-rollback correctly.
#[cfg(test)]
mod profile_write_once_tests {
    use super::*;
    use grax_storage::Database;
    use grax_testkit::{
        OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget,
    };
    use std::cell::Cell;

    fn empty_plan() -> crate::profile::ProfiledPlanDocument {
        crate::profile::ProfiledPlanDocument {
            modifier: None,
            segments: Vec::new(),
        }
    }

    #[test]
    fn drives_exactly_once_and_commits_only_on_complete() {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("complete").unwrap());
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let borrowed = owned.borrow();
        let db = borrowed.handle();
        let base_seq = db.commit_seq().unwrap();

        let calls = Cell::new(0u32);
        let write = db.begin_write().unwrap();
        let outcome = drive_profile_write_once(write, |_write| {
            calls.set(calls.get() + 1);
            ProfileOutcome::Complete {
                result: ResultSet {
                    columns: Vec::new(),
                    rows: Vec::new(),
                },
                plan: empty_plan(),
            }
        });
        assert_eq!(calls.get(), 1, "the drive closure must run exactly once");
        assert!(matches!(outcome, ProfileOutcome::Complete { .. }));
        assert!(
            db.commit_seq().unwrap() > base_seq,
            "a Complete outcome must commit"
        );
        assert!(!db.write_txn_active());

        drop(borrowed);
        owned.close().unwrap();
    }

    #[test]
    fn drives_exactly_once_and_rolls_back_on_partial() {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("partial").unwrap());
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let borrowed = owned.borrow();
        let db = borrowed.handle();
        let base_seq = db.commit_seq().unwrap();

        let calls = Cell::new(0u32);
        let write = db.begin_write().unwrap();
        let outcome = drive_profile_write_once(write, |_write| {
            calls.set(calls.get() + 1);
            ProfileOutcome::Partial {
                plan: empty_plan(),
                error: ExecError::UnknownParameter("x".to_string()),
            }
        });
        assert_eq!(calls.get(), 1, "the drive closure must run exactly once");
        assert!(matches!(outcome, ProfileOutcome::Partial { .. }));
        assert_eq!(
            db.commit_seq().unwrap(),
            base_seq,
            "a Partial outcome must roll back, never commit"
        );
        assert!(!db.write_txn_active());

        drop(borrowed);
        owned.close().unwrap();
    }

    #[test]
    fn drives_exactly_once_and_rolls_back_on_failed() {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("failed").unwrap());
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let borrowed = owned.borrow();
        let db = borrowed.handle();
        let base_seq = db.commit_seq().unwrap();

        let calls = Cell::new(0u32);
        let write = db.begin_write().unwrap();
        let outcome = drive_profile_write_once(write, |_write| {
            calls.set(calls.get() + 1);
            ProfileOutcome::Failed(ExecError::UnknownParameter("x".to_string()))
        });
        assert_eq!(calls.get(), 1, "the drive closure must run exactly once");
        assert!(matches!(outcome, ProfileOutcome::Failed(_)));
        assert_eq!(
            db.commit_seq().unwrap(),
            base_seq,
            "a Failed outcome must roll back, never commit"
        );
        assert!(!db.write_txn_active());

        drop(borrowed);
        owned.close().unwrap();
    }
}

/// Proves the named variable-length relationship conversion (`crate::physical::EdgeOrder`-driven
/// `Project`) extends only its own already-open plan-node group by exactly one id, leaving every
/// other node's group/id count identical to the anonymous baseline — the class of bug a plain
/// behavioral test cannot see, since a wrong id allocation silently shifts PROFILE attribution
/// rather than producing a wrong query result.
#[cfg(test)]
mod var_length_conversion_tests {
    use super::*;
    use grax_index::PropIndex;
    use grax_storage::{Database, StoreGraphStats};
    use grax_testkit::{
        OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget,
    };
    use std::collections::BTreeSet;

    /// The same bind -> logical -> pushdown -> seed/order -> physical pipeline
    /// `crate::prepare::prepare_statement` runs, spelled out here so the test can also inspect
    /// intermediate stages if it ever needs to; today it only needs the final physical/scopes pair.
    fn physical_and_scopes(
        db: &Database,
        src: &str,
    ) -> (PhysicalParsedStatement, Vec<BTreeMap<String, Slot>>) {
        let parsed = crate::parser::parse_statement(src).expect("must parse");
        let catalog = db.catalog().unwrap();
        let bound = crate::bind::bind_statement(&parsed, &catalog).expect("must bind");
        let logical = crate::logical::lower_statement(&bound);
        let (scopes, carried): (Vec<BTreeMap<String, Slot>>, Vec<BTreeSet<Slot>>) =
            match &bound.statement {
                crate::bind::BoundStatement::Query(q) => q
                    .segments
                    .iter()
                    .map(|s| (s.scope.clone(), s.carried.clone()))
                    .unzip(),
                crate::bind::BoundStatement::CreateIndex(_)
                | crate::bind::BoundStatement::DropIndex(_) => (Vec::new(), Vec::new()),
            };
        let pushed = crate::optimize::push_down_filters(logical, &scopes);
        let view = db.snapshot_read().unwrap();
        let stats = StoreGraphStats::new(&view);
        let index = PropIndex::new(&view);
        let seeded =
            crate::optimize::select_seed_and_order(pushed, &carried, &stats, &catalog, &index)
                .expect("plan ok");
        let physical = crate::physical::lower_physical(seeded, &index);
        (physical, scopes)
    }

    #[test]
    fn named_var_length_conversion_extends_only_its_node_group() {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("group").unwrap());
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let borrowed = owned.borrow();
        let db = borrowed.handle();
        let w = db.begin_write().unwrap();
        w.intern_reltype("KNOWS").unwrap();
        w.commit().unwrap();

        let (anon_physical, anon_scopes) =
            physical_and_scopes(db, "MATCH (a)-[:KNOWS*1..2]->(b) RETURN b");
        let (named_physical, named_scopes) =
            physical_and_scopes(db, "MATCH (a)-[p:KNOWS*1..2]->(b) RETURN p");

        {
            let topo = StoreProductTopology::new(db.snapshot_read().unwrap());
            let catalog = db.catalog().unwrap();
            let gov = MemoryGovernor::new(1 << 20);
            let params = HashMap::new();
            let param_cache = ParamCache::default();

            let anon = compile_query_read_only(
                &anon_physical,
                &anon_scopes,
                &topo,
                &catalog,
                &params,
                &param_cache,
                db.database_id(),
                &gov,
                Caps::default(),
                None,
                None,
                &NoProfile,
                false,
            )
            .expect("anonymous compile ok");

            let named = compile_query_read_only(
                &named_physical,
                &named_scopes,
                &topo,
                &catalog,
                &params,
                &param_cache,
                db.database_id(),
                &gov,
                Caps::default(),
                None,
                None,
                &NoProfile,
                false,
            )
            .expect("named compile ok");

            // Both plans are `Projection -> VarLengthExpand -> AllNodesScan`, so both have exactly
            // three node groups; the anonymous var-length node keeps its exact current single-id
            // group, and the named node appends exactly one final conversion id to that same group.
            assert_eq!(
                anon.node_groups,
                vec![vec![OpId(2)], vec![OpId(1)], vec![OpId(0)]],
                "anonymous baseline group shape must match today's compilation exactly"
            );
            assert_eq!(
                named.node_groups,
                vec![vec![OpId(3)], vec![OpId(1), OpId(2)], vec![OpId(0)]],
                "named compilation must add exactly one id, to the var-length node's own group"
            );
            assert_eq!(anon.node_groups.len(), named.node_groups.len());
            assert_eq!(anon.n_ops, 4);
            assert_eq!(named.n_ops, 5);
            assert_eq!(named.n_ops, anon.n_ops + 1);
        }

        drop(borrowed);
        owned.close().unwrap();
    }

    /// Sub-slice 4b Pass 6, Story 15: `node_groups` must stay index-aligned with
    /// [`crate::explain::render_op`]'s own pre-order numbering, because
    /// [`crate::profile::annotate_node`] attributes by plain index (`groups.get(node.id)`) and
    /// neither validates nor errors on a mismatch — a short group vector silently shifts every
    /// later node onto a neighbour's counters.
    ///
    /// `EmptyScan`-with-a-child is the one arm that could break that: conceptually it contributes no
    /// operator of its own (it short-circuits the segment), yet `EXPLAIN` renders it as a real node
    /// with the generator beneath it. This asserts the compiler reserves its group regardless.
    ///
    /// Deliberately a *compiler-level* assertion rather than a PROFILE-document comparison (Codex
    /// round-1 finding on this pass): `annotate_node` copies each node's `name`/`id` straight from
    /// the plan document whatever `node_groups` holds, so comparing a profiled tree's names/ids
    /// against `render_plan`'s cannot detect group drift at all. The group vector is the only place
    /// the invariant is observable.
    #[test]
    fn every_rendered_plan_node_reserves_its_own_group_including_an_unwind_bearing_empty_scan() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("groups-preorder").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let borrowed = owned.borrow();
        let db = borrowed.handle();
        let w = db.begin_write().unwrap();
        w.intern_label("Person").unwrap();
        w.commit().unwrap();

        fn count(n: &crate::explain::PlanNode) -> usize {
            1 + n.children.iter().map(count).sum::<usize>()
        }

        // Exact ordered group vectors, not merely a count. Codex round-2 finding: asserting only
        // `node_groups.len() == rendered_nodes` catches a *missing* group but not a *reordered*
        // one -- moving `begin_node()` after child compilation keeps the count identical while
        // swapping a parent's group with its child's, which is precisely the silent
        // mis-attribution R27 forbids. The neighbouring var-length test pins exact vectors for the
        // same reason.
        //
        // Reading these: ids are allocated depth-first as each arm finishes, so a parent's group
        // holds a *higher* id than its own child's. The leading empty group in every multi-segment
        // case is pre-existing and unrelated to this pass -- `MATCH (a) WITH a RETURN a`, with no
        // `UNWIND` at all, is included below precisely to pin that as the baseline rather than
        // something this flip introduced. `annotate_node` reports zeros for an empty group.
        //
        // The last source is the shape Pass 6 made compilable for the first time: `NeverInterned`
        // is never interned, so the pattern is provably unmatchable and the generator attaches to
        // `PhysicalOp::EmptyScan`, whose arm must reserve its own group *before* compiling `child`.
        for (src, expected) in [
            (
                "UNWIND $rows AS r RETURN r",
                vec![vec![OpId(1)], vec![OpId(0)]],
            ),
            (
                "MATCH (a) WITH a RETURN a",
                vec![vec![], vec![OpId(0)], vec![OpId(2)], vec![OpId(1)]],
            ),
            (
                "MATCH (a) WITH a UNWIND $rows AS r RETURN r",
                vec![
                    vec![],
                    vec![OpId(0)],
                    vec![OpId(3)],
                    vec![OpId(2)],
                    vec![OpId(1)],
                ],
            ),
            (
                "MATCH (a) WITH a UNWIND $rows AS r MATCH (a:NeverInterned) RETURN a, r",
                vec![
                    vec![],
                    vec![OpId(0)],
                    vec![OpId(4)],
                    vec![OpId(3)],
                    vec![OpId(2)],
                    vec![OpId(1)],
                ],
            ),
        ] {
            let (physical, scopes) = physical_and_scopes(db, src);
            let topo = StoreProductTopology::new(db.snapshot_read().unwrap());
            let catalog = db.catalog().unwrap();
            let gov = MemoryGovernor::new(1 << 20);
            let param_cache = ParamCache::default();
            let mut params = HashMap::new();
            params.insert(
                "rows".to_string(),
                grax_core::Value::List(vec![grax_core::Value::Int(1)]),
            );

            let compiled = compile_query_read_only(
                &physical,
                &scopes,
                &topo,
                &catalog,
                &params,
                &param_cache,
                db.database_id(),
                &gov,
                Caps::default(),
                None,
                None,
                &NoProfile,
                false,
            )
            .unwrap_or_else(|e| panic!("{src}: compile must succeed, got {e:?}"));

            let rendered_nodes: usize = crate::explain::render_plan(&physical)
                .segments
                .iter()
                .map(count)
                .sum();

            assert_eq!(
                compiled.node_groups, expected,
                "{src}: node_groups must match EXPLAIN's pre-order exactly, in order"
            );
            assert_eq!(
                compiled.node_groups.len(),
                rendered_nodes,
                "{src}: one group per rendered plan node"
            );
        }

        drop(borrowed);
        owned.close().unwrap();
    }
}

/// Core-P6B sub-slice 3a, Story 3: proves a statement parameter feeding an inline equality is
/// resolved from `params` at most once per execution — never once per driving/output row (which
/// would collapse ADR-080's per-statement tier into the per-row correlated tier sub-slice 3c owns),
/// and, thanks to the shared [`ParamCache`], not even once per independent `PROFILE` compile — using
/// the same-module [`PARAMETER_RESOLUTION_COUNT`] test hook (`grax-traverse::control_test` precedent).
#[cfg(test)]
mod inline_parameter_resolution_tests {
    use super::*;
    use crate::eval::SET_USE;
    use grax_core::PropMap;
    use grax_index::PropIndex;
    use grax_storage::{CatalogRow, Database, IndexState, StoreGraphStats};
    use grax_testkit::{
        OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget,
    };
    use std::collections::BTreeSet;

    fn seed_online_index(
        db: &Database,
        label: LabelId,
        prop: PropKeyId,
        value: Value,
        node: NodeId,
    ) {
        seed_online_index_entries(db, label, prop, &[(value, node)]);
    }

    fn seed_online_index_entries(
        db: &Database,
        label: LabelId,
        prop: PropKeyId,
        entries: &[(Value, NodeId)],
    ) {
        let w = db.begin_write().unwrap();
        let index_id = w.next_index_id().unwrap();
        let generation = w.next_generation(index_id).unwrap();
        w.set_index_definition(label, prop, index_id, generation)
            .unwrap();
        w.set_index_catalog(
            index_id,
            generation,
            &CatalogRow {
                state: IndexState::Online,
                error: None,
                watermark: None,
                job_id: None,
            },
        )
        .unwrap();
        for (value, node) in entries {
            let enc = grax_storage::order_key::encode(value).unwrap();
            w.prop_index_insert(index_id, generation, &enc, *node)
                .unwrap();
        }
        w.commit().unwrap();
    }

    fn physical_and_scopes(
        db: &Database,
        src: &str,
    ) -> (PhysicalParsedStatement, Vec<BTreeMap<String, Slot>>) {
        let parsed = crate::parser::parse_statement(src).expect("must parse");
        let catalog = db.catalog().unwrap();
        let bound = crate::bind::bind_statement(&parsed, &catalog).expect("must bind");
        let logical = crate::logical::lower_statement(&bound);
        let (scopes, carried): (Vec<BTreeMap<String, Slot>>, Vec<BTreeSet<Slot>>) =
            match &bound.statement {
                crate::bind::BoundStatement::Query(q) => q
                    .segments
                    .iter()
                    .map(|s| (s.scope.clone(), s.carried.clone()))
                    .unzip(),
                crate::bind::BoundStatement::CreateIndex(_)
                | crate::bind::BoundStatement::DropIndex(_) => (Vec::new(), Vec::new()),
            };
        let pushed = crate::optimize::push_down_filters(logical, &scopes);
        let view = db.snapshot_read().unwrap();
        let stats = StoreGraphStats::new(&view);
        let index = PropIndex::new(&view);
        let seeded =
            crate::optimize::select_seed_and_order(pushed, &carried, &stats, &catalog, &index)
                .expect("plan ok");
        let physical = crate::physical::lower_physical(seeded, &index);
        (physical, scopes)
    }

    /// One `Person` node, uniquely indexed by `key`, driving several outgoing `KNOWS` edges — so a
    /// downstream operator produces multiple output rows from the single index-seek candidate.
    fn multi_row_fixture(db: &Database, fan_out: usize) -> Value {
        let w = db.begin_write().unwrap();
        let person = w.intern_label("Person").unwrap();
        let knows = w.intern_reltype("KNOWS").unwrap();
        let key = w.intern_propkey("key").unwrap();
        w.commit().unwrap();

        // The `key` property is set on the node itself too, not only registered in the index, as a
        // maintained index has it: a scan, or a seek applied row by row, reads it from the node.
        let n = db
            .create_node(vec![person], PropMap::from([(key, Value::Int(7))]))
            .unwrap();
        for _ in 0..fan_out {
            let m = db.create_node(vec![], PropMap::new()).unwrap();
            db.create_edge(n, m, knows, PropMap::new()).unwrap();
        }
        seed_online_index(db, person, key, Value::Int(7), n);
        Value::Int(7)
    }

    #[test]
    fn a_list_is_charged_before_its_keys_and_stops_on_cancel() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("list-charge").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let borrowed = owned.borrow();
        let db = borrowed.handle();
        let w = db.begin_write().unwrap();
        let label = w.intern_label("Person").unwrap();
        let prop = w.intern_propkey("key").unwrap();
        w.commit().unwrap();
        let node = db
            .create_node(vec![label], PropMap::from([(prop, Value::Int(7))]))
            .unwrap();
        seed_online_index(db, label, prop, Value::Int(7), node);
        let view = db.snapshot_read().unwrap();
        let selected = grax_index::Index::selected_index(
            &grax_index::PropIndex::new(&view),
            IndexKey { label, prop },
        )
        .unwrap();

        let from = ListSource::Whole(ValueSource::Parameter("v".to_string()));
        let text = [Value::Str("a\0".repeat(500))];
        let numbers: Vec<Value> = (0..1000).map(Value::Int).collect();
        let prepare = |items, governor: &MemoryGovernor, cancel: &CancellationToken| {
            let limits = Limits {
                governor: Some(governor),
                cancel: Some(cancel),
                deadline: None,
            };
            seek_each(&from, Items::Whole(items), selected, &limits)
        };
        let token = CancellationToken::new();
        let numbers_cost = 1000 * SOUGHT_VALUE_BYTES;
        for (items, cost) in [
            (numbers.as_slice(), numbers_cost),
            (&text[..], SOUGHT_VALUE_BYTES + 1500),
        ] {
            // Room for the keys alone is not enough: the first cursor needs some too.
            let tight = MemoryGovernor::new(cost + FIRST_CURSOR_BYTES - 1);
            assert!(matches!(
                prepare(items, &tight, &token).unwrap(),
                ResolvedSeek::ScanFallback
            ));
            assert_eq!(tight.in_use(), 0);

            let enough = MemoryGovernor::new(cost + FIRST_CURSOR_BYTES);
            let sought = prepare(items, &enough, &token).unwrap();
            assert!(matches!(sought, ResolvedSeek::Each(_)));
            assert_eq!(enough.in_use(), cost);
            drop(sought);
            assert_eq!(enough.in_use(), 0);
        }

        token.cancel();
        let governor = MemoryGovernor::new(1 << 20);
        assert!(prepare(&numbers, &governor, &token).is_err());
        assert_eq!(governor.in_use(), 0);
    }

    #[test]
    fn equality_seek_resolution_folds_before_any_cursor_opens() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("equality-fold").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let borrowed = owned.borrow();
        let db = borrowed.handle();
        let w = db.begin_write().unwrap();
        let person = w.intern_label("Person").unwrap();
        let prop = w.intern_propkey("key").unwrap();
        w.commit().unwrap();
        let node = db
            .create_node(vec![person], PropMap::from([(prop, Value::Int(7))]))
            .unwrap();
        seed_online_index(db, person, prop, Value::Int(7), node);
        let view = db.snapshot_read().unwrap();
        let key = IndexKey {
            label: person,
            prop,
        };
        let cache = ParamCache::default();
        let params = HashMap::from([
            ("k".to_string(), Value::Float(7.0)),
            ("later_a".to_string(), Value::Int(9)),
            ("later_b".to_string(), Value::Int(10)),
        ]);

        reset_parameter_resolution_count();
        let equal = SeekSource::Conjuncts(vec![
            SeekAtom::Eq(ValueSource::Literal(Value::Int(7))),
            SeekAtom::Eq(ValueSource::Parameter("k".to_string())),
            SeekAtom::Eq(ValueSource::Parameter("k".to_string())),
        ]);
        let ResolvedSeek::Prepared(prepared, _) =
            resolve_seek_source(&equal, &params, &cache, &view, key).unwrap()
        else {
            panic!("equal order-key classes must produce a prepared seek");
        };
        assert_eq!(parameter_resolution_count(), 1);
        assert_eq!(
            prepared
                .open(&view, None)
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap(),
            vec![node]
        );

        let contradictory = SeekSource::Conjuncts(vec![
            SeekAtom::Eq(ValueSource::Literal(Value::Int(7))),
            SeekAtom::Eq(ValueSource::Literal(Value::Int(8))),
            SeekAtom::Eq(ValueSource::Parameter("later_a".to_string())),
            SeekAtom::Eq(ValueSource::Parameter("later_b".to_string())),
            SeekAtom::Eq(ValueSource::Parameter("later_a".to_string())),
        ]);
        reset_parameter_resolution_count();
        assert!(matches!(
            resolve_seek_source(&contradictory, &params, &cache, &view, key).unwrap(),
            ResolvedSeek::ProvablyEmpty
        ));
        assert_eq!(
            parameter_resolution_count(),
            2,
            "folding must eagerly substitute every atom, while caching each distinct parameter"
        );

        let unavailable = IndexKey {
            label: LabelId(person.get() + 1),
            prop,
        };
        assert!(matches!(
            resolve_seek_source(&equal, &params, &cache, &view, unavailable).unwrap(),
            ResolvedSeek::ScanFallback
        ));

        drop(view);
        drop(borrowed);
        owned.close().unwrap();
    }

    #[test]
    fn prefix_seek_resolution_folds_families_before_precedence() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("prefix-fold").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let borrowed = owned.borrow();
        let db = borrowed.handle();
        let w = db.begin_write().unwrap();
        let person = w.intern_label("Person").unwrap();
        let prop = w.intern_propkey("name").unwrap();
        w.commit().unwrap();
        let node = db
            .create_node(
                vec![person],
                PropMap::from([(prop, Value::Str("alphabet".to_string()))]),
            )
            .unwrap();
        let other = db
            .create_node(
                vec![person],
                PropMap::from([(prop, Value::Str("alpine".to_string()))]),
            )
            .unwrap();
        seed_online_index_entries(
            db,
            person,
            prop,
            &[
                (Value::Str("alphabet".to_string()), node),
                (Value::Str("alpine".to_string()), other),
            ],
        );
        let view = db.snapshot_read().unwrap();
        let key = IndexKey {
            label: person,
            prop,
        };
        let cache = ParamCache::default();
        let params = HashMap::from([
            ("nested".to_string(), Value::Str("alph".to_string())),
            ("wrong".to_string(), Value::Int(7)),
            ("later_a".to_string(), Value::Str("alphabet".to_string())),
            ("later_b".to_string(), Value::Str("beta".to_string())),
        ]);

        let nested = SeekSource::Conjuncts(vec![
            SeekAtom::Prefix(ValueSource::Literal(Value::Str("al".to_string()))),
            SeekAtom::Prefix(ValueSource::Parameter("nested".to_string())),
        ]);
        let ResolvedSeek::Prepared(prepared, _) =
            resolve_seek_source(&nested, &params, &cache, &view, key).unwrap()
        else {
            panic!("nested prefixes must prepare the longer prefix");
        };
        assert_eq!(
            prepared
                .open(&view, None)
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap(),
            vec![node]
        );

        let wrong_type = SeekSource::Conjuncts(vec![SeekAtom::Prefix(ValueSource::Parameter(
            "wrong".to_string(),
        ))]);
        assert!(matches!(
            resolve_seek_source(&wrong_type, &params, &cache, &view, key).unwrap(),
            ResolvedSeek::ProvablyEmpty
        ));

        let disjoint = SeekSource::Conjuncts(vec![
            SeekAtom::Prefix(ValueSource::Literal(Value::Str("a".to_string()))),
            SeekAtom::Prefix(ValueSource::Literal(Value::Str("b".to_string()))),
        ]);
        assert!(matches!(
            resolve_seek_source(&disjoint, &params, &cache, &view, key).unwrap(),
            ResolvedSeek::ProvablyEmpty
        ));

        let eager = SeekSource::Conjuncts(vec![
            SeekAtom::Prefix(ValueSource::Literal(Value::Str("a".to_string()))),
            SeekAtom::Prefix(ValueSource::Literal(Value::Str("b".to_string()))),
            SeekAtom::Prefix(ValueSource::Parameter("later_a".to_string())),
            SeekAtom::Prefix(ValueSource::Parameter("later_b".to_string())),
            SeekAtom::Prefix(ValueSource::Parameter("later_a".to_string())),
        ]);
        reset_parameter_resolution_count();
        assert!(matches!(
            resolve_seek_source(&eager, &params, &cache, &view, key).unwrap(),
            ResolvedSeek::ProvablyEmpty
        ));
        assert_eq!(
            parameter_resolution_count(),
            2,
            "all later prefix parameters are eagerly resolved and each distinct name is cached"
        );

        let absorbing = SeekSource::Conjuncts(vec![
            SeekAtom::Eq(ValueSource::Literal(Value::Str("alphabet".to_string()))),
            SeekAtom::Prefix(ValueSource::Literal(Value::Str("a".to_string()))),
            SeekAtom::Prefix(ValueSource::Literal(Value::Str("b".to_string()))),
        ]);
        assert!(matches!(
            resolve_seek_source(&absorbing, &params, &cache, &view, key).unwrap(),
            ResolvedSeek::ProvablyEmpty
        ));

        let eq_wins = SeekSource::Conjuncts(vec![
            SeekAtom::Eq(ValueSource::Literal(Value::Str("alphabet".to_string()))),
            SeekAtom::Prefix(ValueSource::Literal(Value::Str("a".to_string()))),
        ]);
        let ResolvedSeek::Prepared(prepared, _) =
            resolve_seek_source(&eq_wins, &params, &cache, &view, key).unwrap()
        else {
            panic!("a non-contradictory equality family has precedence");
        };
        assert_eq!(
            prepared
                .open(&view, None)
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap(),
            vec![node]
        );

        let incompatible_prefix_loses = SeekSource::Conjuncts(vec![
            SeekAtom::Eq(ValueSource::Literal(Value::Str("alphabet".to_string()))),
            SeekAtom::Prefix(ValueSource::Literal(Value::Str("z".to_string()))),
        ]);
        let ResolvedSeek::Prepared(prepared, _) =
            resolve_seek_source(&incompatible_prefix_loses, &params, &cache, &view, key).unwrap()
        else {
            panic!("cross-family incompatibility stays residual; equality still prepares");
        };
        assert_eq!(
            prepared
                .open(&view, None)
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap(),
            vec![node],
            "the resolver must not cross-check the losing Prefix against the winning Eq"
        );

        let incompatible_range_loses = SeekSource::Conjuncts(vec![
            SeekAtom::Prefix(ValueSource::Literal(Value::Str("al".to_string()))),
            SeekAtom::Lower {
                value: ValueSource::Literal(Value::Str("z".to_string())),
                inclusive: true,
            },
            SeekAtom::Upper {
                value: ValueSource::Literal(Value::Str("zz".to_string())),
                inclusive: false,
            },
        ]);
        let ResolvedSeek::Prepared(prepared, _) =
            resolve_seek_source(&incompatible_range_loses, &params, &cache, &view, key).unwrap()
        else {
            panic!("a valid losing Range stays residual; Prefix still prepares");
        };
        assert_eq!(
            prepared
                .open(&view, None)
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap(),
            vec![node, other],
            "the resolver must not intersect Prefix with the losing Range"
        );

        drop(view);
        drop(borrowed);
        owned.close().unwrap();
    }

    #[test]
    fn range_seek_resolution_handles_bounds_and_invalid_runtime_values() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("range-resolution").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let borrowed = owned.borrow();
        let db = borrowed.handle();
        let w = db.begin_write().unwrap();
        let person = w.intern_label("Person").unwrap();
        let prop = w.intern_propkey("key").unwrap();
        w.commit().unwrap();
        let mut entries = Vec::new();
        for value in 1..=3 {
            let node = db
                .create_node(vec![person], PropMap::from([(prop, Value::Int(value))]))
                .unwrap();
            entries.push((Value::Int(value), node));
        }
        seed_online_index_entries(db, person, prop, &entries);
        let view = db.snapshot_read().unwrap();
        let key = IndexKey {
            label: person,
            prop,
        };
        let cache = ParamCache::default();
        let params = HashMap::from([
            ("lo".to_string(), Value::Int(2)),
            ("hi".to_string(), Value::Int(3)),
            ("later".to_string(), Value::Int(9)),
        ]);

        let cases = [
            (
                SeekSource::Conjuncts(vec![SeekAtom::Lower {
                    value: ValueSource::Parameter("lo".to_string()),
                    inclusive: true,
                }]),
                vec![entries[1].1, entries[2].1],
            ),
            (
                SeekSource::Conjuncts(vec![SeekAtom::Upper {
                    value: ValueSource::Parameter("hi".to_string()),
                    inclusive: false,
                }]),
                vec![entries[0].1, entries[1].1],
            ),
            (
                SeekSource::Conjuncts(vec![
                    SeekAtom::Lower {
                        value: ValueSource::Literal(Value::Int(2)),
                        inclusive: true,
                    },
                    SeekAtom::Upper {
                        value: ValueSource::Literal(Value::Int(3)),
                        inclusive: false,
                    },
                ]),
                vec![entries[1].1],
            ),
        ];
        for (source, expected) in cases {
            let ResolvedSeek::Prepared(prepared, _) =
                resolve_seek_source(&source, &params, &cache, &view, key).unwrap()
            else {
                panic!("valid range must prepare");
            };
            assert_eq!(
                prepared
                    .open(&view, None)
                    .unwrap()
                    .collect::<Result<Vec<_>, _>>()
                    .unwrap(),
                expected
            );
        }

        for contradictory in [
            SeekSource::Conjuncts(vec![
                SeekAtom::Lower {
                    value: ValueSource::Literal(Value::Int(1)),
                    inclusive: true,
                },
                SeekAtom::Upper {
                    value: ValueSource::Literal(Value::Str("z".to_string())),
                    inclusive: true,
                },
            ]),
            SeekSource::Conjuncts(vec![
                SeekAtom::Lower {
                    value: ValueSource::Literal(Value::Int(3)),
                    inclusive: true,
                },
                SeekAtom::Upper {
                    value: ValueSource::Literal(Value::Int(2)),
                    inclusive: true,
                },
            ]),
            SeekSource::Conjuncts(vec![
                SeekAtom::Lower {
                    value: ValueSource::Literal(Value::Int(2)),
                    inclusive: false,
                },
                SeekAtom::Upper {
                    value: ValueSource::Literal(Value::Float(2.0)),
                    inclusive: true,
                },
            ]),
        ] {
            assert!(matches!(
                resolve_seek_source(&contradictory, &params, &cache, &view, key).unwrap(),
                ResolvedSeek::ProvablyEmpty
            ));
        }

        let inclusive_singleton = SeekSource::Conjuncts(vec![
            SeekAtom::Lower {
                value: ValueSource::Literal(Value::Int(2)),
                inclusive: true,
            },
            SeekAtom::Upper {
                value: ValueSource::Literal(Value::Float(2.0)),
                inclusive: true,
            },
        ]);
        let ResolvedSeek::Prepared(prepared, _) =
            resolve_seek_source(&inclusive_singleton, &params, &cache, &view, key).unwrap()
        else {
            panic!("inclusive equal endpoints prepare a singleton equivalence class");
        };
        assert_eq!(
            prepared
                .open(&view, None)
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap(),
            vec![entries[1].1]
        );

        for invalid in [
            Value::Null,
            Value::Bool(false),
            Value::Float(f64::NAN),
            Value::Bytes(vec![1]),
        ] {
            let source = SeekSource::Conjuncts(vec![SeekAtom::Lower {
                value: ValueSource::Literal(invalid),
                inclusive: true,
            }]);
            assert!(matches!(
                resolve_seek_source(&source, &params, &cache, &view, key).unwrap(),
                ResolvedSeek::ProvablyEmpty
            ));
        }

        let eager_invalid = SeekSource::Conjuncts(vec![
            SeekAtom::Lower {
                value: ValueSource::Literal(Value::Null),
                inclusive: true,
            },
            SeekAtom::Upper {
                value: ValueSource::Parameter("later".to_string()),
                inclusive: true,
            },
        ]);
        reset_parameter_resolution_count();
        assert!(matches!(
            resolve_seek_source(&eager_invalid, &params, &cache, &view, key).unwrap(),
            ResolvedSeek::ProvablyEmpty
        ));
        assert_eq!(parameter_resolution_count(), 1);

        drop(view);
        drop(borrowed);
        owned.close().unwrap();
    }

    #[test]
    fn oversized_range_bounds_remove_only_the_winner_and_refold_once_resolved_atoms() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("range-oversized-refold").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let borrowed = owned.borrow();
        let db = borrowed.handle();
        let w = db.begin_write().unwrap();
        let person = w.intern_label("Person").unwrap();
        let prop = w.intern_propkey("name").unwrap();
        w.commit().unwrap();
        let mut entries = Vec::new();
        for value in ["0", "alphabet", "alpine", "z"] {
            let node = db
                .create_node(
                    vec![person],
                    PropMap::from([(prop, Value::Str(value.to_string()))]),
                )
                .unwrap();
            entries.push((Value::Str(value.to_string()), node));
        }
        seed_online_index_entries(db, person, prop, &entries);
        let view = db.snapshot_read().unwrap();
        let key = IndexKey {
            label: person,
            prop,
        };
        let params = HashMap::from([
            (
                "huge_hi".to_string(),
                Value::Str("\u{10ffff}".repeat(3_000)),
            ),
            ("huge_lo".to_string(), Value::Str("\0".repeat(3_000))),
            (
                "huge_mid".to_string(),
                Value::Str(format!("a{}", "k".repeat(3_000))),
            ),
        ]);

        let prepared_nodes = |source: SeekSource, cache: &ParamCache| {
            let ResolvedSeek::Prepared(prepared, _) =
                resolve_seek_source(&source, &params, cache, &view, key).unwrap()
            else {
                panic!("a surviving range bound must still prepare a seek");
            };
            prepared
                .open(&view, None)
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap()
        };

        let upper_removed = SeekSource::Conjuncts(vec![
            SeekAtom::Lower {
                value: ValueSource::Literal(Value::Str("a".to_string())),
                inclusive: true,
            },
            SeekAtom::Upper {
                value: ValueSource::Parameter("huge_hi".to_string()),
                inclusive: false,
            },
        ]);
        assert_eq!(
            prepared_nodes(upper_removed, &ParamCache::default()),
            vec![entries[1].1, entries[2].1, entries[3].1],
            "the surviving lower bound must exclude the same-type value below `a`"
        );

        let lower_removed = SeekSource::Conjuncts(vec![
            SeekAtom::Lower {
                value: ValueSource::Parameter("huge_lo".to_string()),
                inclusive: false,
            },
            SeekAtom::Upper {
                value: ValueSource::Literal(Value::Str("z".to_string())),
                inclusive: false,
            },
        ]);
        assert_eq!(
            prepared_nodes(lower_removed, &ParamCache::default()),
            vec![entries[0].1, entries[1].1, entries[2].1],
            "the surviving upper bound must exclude the same-type value at `z`"
        );

        let weaker_sibling = SeekSource::Conjuncts(vec![
            SeekAtom::Lower {
                value: ValueSource::Parameter("huge_mid".to_string()),
                inclusive: false,
            },
            SeekAtom::Lower {
                value: ValueSource::Literal(Value::Str("a".to_string())),
                inclusive: false,
            },
        ]);
        let cache = ParamCache::default();
        reset_parameter_resolution_count();
        assert_eq!(
            prepared_nodes(weaker_sibling, &cache),
            vec![entries[1].1, entries[2].1, entries[3].1],
            "the weaker lower sibling must exclude the same-type value below `a`"
        );
        assert_eq!(
            parameter_resolution_count(),
            1,
            "re-folding must not resolve the removed parameter a second time"
        );

        let both_removed = SeekSource::Conjuncts(vec![
            SeekAtom::Lower {
                value: ValueSource::Parameter("huge_lo".to_string()),
                inclusive: false,
            },
            SeekAtom::Upper {
                value: ValueSource::Parameter("huge_hi".to_string()),
                inclusive: false,
            },
        ]);
        let cache = ParamCache::default();
        reset_parameter_resolution_count();
        assert!(matches!(
            resolve_seek_source(&both_removed, &params, &cache, &view, key).unwrap(),
            ResolvedSeek::ScanFallback
        ));
        assert_eq!(parameter_resolution_count(), 2);

        drop(view);
        drop(borrowed);
        owned.close().unwrap();
    }

    #[test]
    fn range_fold_is_canonical_and_detects_every_contradiction_shape() {
        fn fold(values: &[(Value, bool)], lower: bool) -> FoldedBound {
            let mut folded = None;
            for (atom_index, (value, inclusive)) in values.iter().enumerate() {
                fold_range_bound(&mut folded, atom_index, value.clone(), *inclusive, lower);
            }
            folded.unwrap()
        }

        let forward = [
            (Value::Float(1.0), true),
            (Value::Int(3), true),
            (Value::Int(2), false),
            (Value::Float(3.0), false),
        ];
        let reverse: Vec<_> = forward.iter().cloned().rev().collect();
        for values in [&forward[..], &reverse[..]] {
            let strongest = fold(values, true);
            assert!(matches!(strongest.value, Value::Int(3)));
            assert!(!strongest.inclusive, "exclusive wins an equal-bound tie");
        }
        assert!(matches!(
            fold(
                &[(Value::Float(-0.0), true), (Value::Float(0.0), true)],
                false
            )
            .value,
            Value::Int(0)
        ));
        assert!(matches!(
            canonical_range_value(Value::Float(i64::MIN as f64)),
            Value::Int(i64::MIN)
        ));

        let upper_forward = [
            (Value::Float(4.0), false),
            (Value::Int(2), true),
            (Value::Int(3), false),
            (Value::Float(2.0), false),
        ];
        let upper_reverse: Vec<_> = upper_forward.iter().cloned().rev().collect();
        for values in [&upper_forward[..], &upper_reverse[..]] {
            let strongest = fold(values, false);
            assert!(matches!(strongest.value, Value::Int(2)));
            assert!(!strongest.inclusive, "exclusive wins an equal upper tie");
        }

        let number = FoldedBound {
            atom_index: 0,
            value: Value::Int(2),
            inclusive: true,
        };
        let string = FoldedBound {
            atom_index: 1,
            value: Value::Str("z".to_string()),
            inclusive: true,
        };
        assert!(range_is_contradictory(Some(&number), Some(&string)));
        let crossed = FoldedBound {
            atom_index: 1,
            value: Value::Int(1),
            inclusive: true,
        };
        assert!(range_is_contradictory(Some(&number), Some(&crossed)));
        let equal_exclusive = FoldedBound {
            atom_index: 1,
            value: Value::Float(2.0),
            inclusive: false,
        };
        assert!(range_is_contradictory(
            Some(&number),
            Some(&equal_exclusive)
        ));
        let equal_inclusive = FoldedBound {
            atom_index: 1,
            value: Value::Float(2.0),
            inclusive: true,
        };
        assert!(!range_is_contradictory(
            Some(&number),
            Some(&equal_inclusive)
        ));
    }

    #[test]
    fn a_list_parameter_is_hashed_once_for_the_statement() {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("in-once").unwrap());
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let borrowed = owned.borrow();
        let db = borrowed.handle();
        let key_value = multi_row_fixture(db, 3);
        let (physical, scopes) = physical_and_scopes(
            db,
            "MATCH (n:Person {key: $k})-[:KNOWS]->(m) \
             RETURN 1 IN $list AS a, 2 IN $list AS b, [1 IN $list] AS c",
        );
        let topo = StoreProductTopology::new(db.snapshot_read().unwrap());
        let catalog = db.catalog().unwrap();
        let gov = MemoryGovernor::new(1 << 20);
        let params = HashMap::from([
            ("k".to_string(), key_value),
            ("list".to_string(), Value::List(vec![Value::Int(1); 100])),
        ]);

        SET_USE.with(|u| u.set((0, 0)));
        let rs = execute(
            &physical,
            &scopes,
            &topo,
            &catalog,
            &params,
            db.database_id(),
            &gov,
            Caps::default(),
        )
        .expect("execution ok");
        assert_eq!(rs.rows.len(), 3);
        assert_eq!(SET_USE.with(std::cell::Cell::get), (1, 9));

        drop(catalog);
        drop(topo);
        drop(borrowed);
        owned.close().unwrap();
    }

    #[test]
    fn resolved_once_per_compile_not_once_per_row() {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("execute").unwrap());
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let borrowed = owned.borrow();
        let db = borrowed.handle();
        let key_value = multi_row_fixture(db, 3);
        let (physical, scopes) =
            physical_and_scopes(db, "MATCH (n:Person {key: $k})-[:KNOWS]->(m) RETURN m");

        let topo = StoreProductTopology::new(db.snapshot_read().unwrap());
        let catalog = db.catalog().unwrap();
        let gov = MemoryGovernor::new(1 << 20);
        let mut params = HashMap::new();
        params.insert("k".to_string(), key_value);

        reset_parameter_resolution_count();
        let rs = execute(
            &physical,
            &scopes,
            &topo,
            &catalog,
            &params,
            db.database_id(),
            &gov,
            Caps::default(),
        )
        .expect("execution ok");
        assert_eq!(
            rs.rows.len(),
            3,
            "the fixture's fan-out must produce three output rows"
        );
        assert_eq!(
            parameter_resolution_count(),
            1,
            "one plain execute() must resolve the parameter exactly once, never once per output row"
        );

        drop(catalog);
        drop(topo);
        drop(borrowed);
        owned.close().unwrap();
    }

    #[test]
    fn applyseek_range_parameter_resolves_once_before_multiple_driving_rows() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("applyseek-range-once").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let borrowed = owned.borrow();
        let db = borrowed.handle();
        let w = db.begin_write().unwrap();
        let person = w.intern_label("Person").unwrap();
        let key = w.intern_propkey("key").unwrap();
        let tag = w.intern_propkey("tag").unwrap();
        w.commit().unwrap();
        let applied = db
            .create_node(vec![person], PropMap::from([(key, Value::Int(2))]))
            .unwrap();
        let driving_a = db
            .create_node(vec![person], PropMap::from([(tag, Value::Int(9))]))
            .unwrap();
        let driving_b = db
            .create_node(vec![person], PropMap::from([(tag, Value::Int(9))]))
            .unwrap();
        seed_online_index(db, person, key, Value::Int(2), applied);
        seed_online_index_entries(
            db,
            person,
            tag,
            &[(Value::Int(9), driving_a), (Value::Int(9), driving_b)],
        );

        let (physical, scopes) = physical_and_scopes(
            db,
            "MATCH (b:Person {tag: 9}), (a:Person) WHERE a.key >= $lo \
             CREATE (a)-[:R]->(b)",
        );
        let params = HashMap::from([("lo".to_string(), Value::Int(2))]);
        let governor = MemoryGovernor::new(1 << 20);

        reset_parameter_resolution_count();
        execute_write_and_commit(
            &physical,
            &scopes,
            db.begin_write().unwrap(),
            &params,
            db.database_id(),
            &governor,
            Caps::default(),
            None,
            None,
        )
        .expect("an uncorrelated parameter Range ApplySeek must execute");
        assert_eq!(db.edge_count().unwrap(), 2);
        assert_eq!(
            parameter_resolution_count(),
            1,
            "the applied Range source resolves before its closure is invoked for two driving rows"
        );

        drop(borrowed);
        owned.close().unwrap();
    }

    #[test]
    fn resolved_once_across_the_whole_execution_despite_profile_double_compile() {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("profile").unwrap());
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let borrowed = owned.borrow();
        let db = borrowed.handle();
        let key_value = multi_row_fixture(db, 3);
        let (physical, scopes) =
            physical_and_scopes(db, "MATCH (n:Person {key: $k})-[:KNOWS]->(m) RETURN m");

        let topo = StoreProductTopology::new(db.snapshot_read().unwrap());
        let catalog = db.catalog().unwrap();
        let gov = MemoryGovernor::new(1 << 20);
        let mut params = HashMap::new();
        params.insert("k".to_string(), key_value);

        reset_parameter_resolution_count();
        let outcome = execute_profile(
            &physical,
            &scopes,
            &topo,
            &catalog,
            &params,
            db.database_id(),
            &gov,
            Caps::default(),
        );
        assert!(
            matches!(outcome, ProfileOutcome::Complete { .. }),
            "expected a completed profile outcome, got {outcome:?}"
        );
        assert_eq!(
            parameter_resolution_count(),
            1,
            "execute_profile's two independent compiles (NoProfile sizing pass, then \
             CollectProfile) share one ParamCache, so the parameter is resolved from `params` \
             exactly once for the whole execution -- never once per compile and never once per \
             output row"
        );

        drop(catalog);
        drop(topo);
        drop(borrowed);
        owned.close().unwrap();
    }
}
