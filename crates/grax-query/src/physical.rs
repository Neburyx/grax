//! Physical lowering. Turns an *already-optimized* [`LogicalParsedStatement`] (filter
//! pushdown, then seed selection, both already run) into a [`PhysicalParsedStatement`] —
//! the first **backend-aware** stage (ADR-032): [`crate::PatternGraphPlan`]'s pattern
//! graph, together with its [`crate::PlanStep`] walk order, is linearized into a concrete
//! tree of [`PhysicalOp`] nodes, each naming a real (or soon-to-be-real, `grax-traverse`)
//! operator shape. **Nothing here executes anything** — this is still a pure data structure
//! (no read product or `ExecCtx`), so `EXPLAIN` (slice 12) can render it and the
//! read-executor (slice 13) can later compile it into a live operator tree, without either
//! needing the other to exist first.
//!
//! **Classification happens post-seed-selection, on purpose** (the architectural point of this whole
//! phase): a different seed yields a different spanning tree over the same pattern text, so *which*
//! relationship becomes the closing `ExpandInto` moves with it — see `triangle_index_changes_seed` in
//! `tests/phase4_gate.rs`. This module only reads the seed/order decision slices 9/10 already made;
//! it never second-guesses it.
//!
//! **Consumes the persisted seed-selection winner, never re-derives it (Core-P6B sub-slice 3a,
//! Story 4)**: when `crate::optimize::compute_order` already ran (`PatternGraphPlan::selection ==
//! SelectionState::Ran`, the cost-based path), this module's `seek_choice_for_slot` looks up that
//! slot's already-chosen `(IndexKey, SeekSource)` directly — no second `Catalog`-aware resolution,
//! and no re-derivation that could disagree with what planning already decided (that decision was
//! made by `crate::optimize::seed_rank`, which itself uses the `Catalog`-aware, inline-*and*-pushed
//! [`crate::optimize::seek_candidate`], not the narrower function below). This is what lets this
//! stage stay infallible and `Catalog`-free even though pushed Eq/Prefix/Range selection itself
//! is fallible and `Catalog`-aware. Only on `SelectionState::NotRun` (the naive-planner path,
//! `select_naive_seed_and_order`, which never calls `compute_order` at all) does this module fall
//! back to [`crate::optimize::index_seek_candidate`] — a full, but still `Catalog`-free and
//! infallible, inline-only recomputation (candidate enumeration, cardinality-estimate ranking, and
//! tie-breaking, not merely an `is_online` check) — the same sibling function
//! `crate::physical`'s naive-planner fallback has always used, cheap and deterministic, no
//! `GraphStats` dependency at this layer at all.

use std::collections::{BTreeSet, HashMap};

use grax_core::{Direction as TopoDirection, LabelId};
use grax_index::{Index, IndexKey, SelectedIndex};

use crate::ast::Expr;
use crate::bind::{
    BoundCreateClause, BoundCreateIndexStatement, BoundDeleteClause, BoundDropIndexStatement,
    BoundLabel, BoundPropKey, BoundRelType, BoundRemoveClause, BoundSetClause, BoundValueAnchor,
    Slot,
};
use crate::idlookup::{id_source, IdSource};
use crate::logical::{
    AggregateItem, LogicalParsedStatement, LogicalPlan, LogicalQuery, LogicalRelationship,
    LogicalStatement, PatternGraphPlan, PlanStep, SeedKind, SelectionState,
};
use crate::optimize::{
    index_seek_candidate, slot_known_labels, take_scanned_label, SeekAtom, SeekSource, ValueSource,
};
use crate::pattern::{Direction as PatternDirection, VarLength};
use crate::span::Span;
use crate::statement::{OrderItem, ReturnItem, StatementModifier};

/// How an [`PhysicalOp::ExpandInto`] or a variable-length [`PhysicalOp::VarLengthExpand`] closes
/// onto its already-bound target — mirrors `grax_traverse::IntoTarget`/`VarTarget`, minus the parts
/// that need a live read product/governor to actually build ([`grax_traverse::BoundSet`] is
/// constructed at execution time, slice 13; this only carries what building it later will need).
#[derive(Clone, Debug)]
pub enum PhysicalCloseTarget {
    /// A single already-bound slot — a cycle/repeated-variable back-edge (ADR-024/032), or two
    /// carried slots directly connected. Neither side ever needs a build set: both are already
    /// concrete per-row scalars.
    Slot(Slot),
    /// The ADR-067/slice-10 multi-anchor case: the other endpoint is a `SeedKind::Build` anchor,
    /// never bound via a per-row scan — its value is produced by *this* closing step, filtered by
    /// membership in a set built (at execution time) from `key`/`seek`, once resolved to a concrete
    /// `Predicate` (`crate::execute::resolve_seek_source`).
    BuildSet {
        key: IndexKey,
        selected: SelectedIndex,
        seek: SeekSource,
        to_slot: Slot,
    },
}

/// Mirrors `grax_traverse::VarTarget` for a variable-length relationship's terminal.
#[derive(Clone, Debug)]
pub enum PhysicalVarTarget {
    /// Fresh terminal (`VarTarget::Any`).
    Any,
    /// Bound-endpoint terminal — a single already-bound slot (`VarTarget::Node`).
    Node(Slot),
    /// Bound-set terminal (`VarTarget::Set`, ADR-067) — same build-set shape as
    /// [`PhysicalCloseTarget::BuildSet`].
    Set {
        key: IndexKey,
        selected: SelectedIndex,
        seek: SeekSource,
    },
}

/// Whether a variable-length relationship's named binding preserves the raw edge order
/// `grax_traverse::VarLengthExpand` records (which always starts from whichever physical endpoint
/// actually drove traversal), or must be reversed to restore the relationship's *written*
/// left-to-right pattern order. Deliberately not derived from `TopoDirection` (an undirected
/// relationship's direction is unchanged by inversion — `invert_direction(Both) == Both` — so it
/// carries no swap information) or from [`PhysicalVarTarget`] (`Any` is reachable from either
/// physical endpoint).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EdgeOrder {
    /// `driving_side` selected the relationship's own written `from`; the raw edge vector is
    /// already in written order.
    AsWritten,
    /// `driving_side` swapped to the relationship's written `to`; the raw edge vector must be
    /// reversed once to restore written order.
    Reversed,
}

/// One node of the physical operator tree lowered from one segment's [`PatternGraphPlan`]. Every
/// scan/expand variant carries its residual `prop_filters`/`pushed_where` through **unchanged**
/// (never resolved, never dropped — slice 13 owns the expression evaluator that turns these into
/// `Filter` keep-closures) — including the *specific* `prop_filters` entry an `IndexSeekScan` used
/// as its own seek predicate. The plan keeps it; the executor, which knows the values, leaves it
/// untested when the seek proves it.
#[derive(Clone, Debug)]
pub enum PhysicalOp {
    /// No `MATCH` at all (a write-only segment, e.g. bare `CREATE (n)`) — produces exactly one row
    /// with nothing bound, so the write clause above it runs exactly once.
    Unit { span: Span },
    /// [`PatternGraphPlan::has_unknown_name`] was true — some label/rel-type/prop-key the pattern
    /// names was never interned, so this segment's whole pattern is *provably* unmatchable (a name
    /// nothing in storage could ever carry). The exception is a relationship whose range starts at
    /// zero, which needs none of the names it gives. Short-circuits to zero rows instead of scanning at all.
    /// `child` (Core-P6B sub-slice 4a) is `Some` only when this same segment also opens with
    /// `UNWIND` (`PatternGraphPlan::driving`) — a fully self-contained `ApplyUnwind` node (its own
    /// `child` already correctly `None`/`Some(Unit)`), never overwritten or repurposed. `EmptyScan`
    /// itself never *pulls a row* from `child` — this leaf's own zero-row shape never changes. Since
    /// sub-slice 4b Pass 6 made the generator executable, `compile_op` compiles `child` and then
    /// wraps it in a zero-bound `Limit`, so the segment still short-circuits to zero rows: this
    /// pattern is provably unmatchable and the pattern is conjunctive with the generator, so no row
    /// can survive it. Compiling rather than discarding `child` is also what keeps this node's own
    /// pre-order group aligned with `EXPLAIN`'s, which PROFILE indexes by.
    /// `max_slot_op`/`collect_params_op`/`EXPLAIN` likewise recurse into `child`, so the generator's
    /// own `slot`/`source` are never dropped from those walks.
    EmptyScan {
        child: Option<Box<PhysicalOp>>,
        span: Span,
    },
    /// Mirrors [`crate::LogicalPlan::Unsupported`] unchanged (`lower_physical_plan`'s
    /// `LogicalPlan::Unsupported => PhysicalPlan::Scan(PhysicalOp::Unsupported { .. })` arm).
    /// Core-P6B sub-slice 3c executes eligible pure and two-component correlated equalities through
    /// R23 and the genuinely uncorrelated literal/parameter axis-A subset through R26. This marker
    /// remains for an admitted axis-B equality with no exact online-index winner and for the still-
    /// deferred bridge/mixed correlated shapes. Carries no slot: unlike every other scan variant,
    /// there is nothing this operator could correctly evaluate — `crate::execute`'s compiler
    /// refuses it outright rather than attempting a scan.
    /// `child` (Core-P6B sub-slice 4a) mirrors [`Self::EmptyScan`]'s own doc exactly -- a
    /// self-contained generator, present only when this segment also opens with `UNWIND`, never
    /// this marker's own execution-order concern (`compile_op`'s arm below refuses unconditionally
    /// on this marker's own `reason`, never reaching `child` either way -- unchanged by sub-slice 4b
    /// Pass 6, which activated the standalone `ApplyUnwind` arm but deliberately left every
    /// marker-routed shape refusing).
    Unsupported {
        reason: &'static str,
        /// The label and property pairs, any of which an online index would have to cover; empty
        /// when the refusal is not for want of an index.
        unindexed: Vec<(BoundLabel, BoundPropKey)>,
        child: Option<Box<PhysicalOp>>,
        span: Span,
    },
    /// Core-P6B ADR-078's `ApplySeek` family: R26's uncorrelated bridge uses the driving anchor's own
    /// seed scan as `child`, while R23's first correlated value anchor uses `Unit` to consume each
    /// incoming row and further components nest another apply. `applied` is one target anchor's
    /// seed-scan descriptor; for R23 it is necessarily an
    /// `IndexSeekScan` carrying the exact binder-produced correlated equality, and for R26 it may be
    /// any seed scan chosen by [`lower_seed_scan`]. It is data describing *how* to re-seek that
    /// anchor once per driving row, never a second live plan child. `crate::execute`'s compiler
    /// destructures `applied`'s typed fields directly; it is never compiled via `compile_op`.
    ApplySeek {
        child: Box<PhysicalOp>,
        applied: Box<PhysicalOp>,
        span: Span,
    },
    /// Core-P6B sub-slice 4a: mirrors [`crate::LogicalPlan::ApplyUnwind`]. Live since sub-slice 4b
    /// Pass 6 — `compile_op`'s own arm compiles `child` and constructs the real
    /// `grax_traverse::ApplyUnwind`. This is still never the path a real same-segment pattern's own
    /// slots/parameters get counted through: that pattern is this node's *ancestor* (e.g. `Expand`),
    /// not its `child`, and is counted by the ordinary recursion into that ancestor's own child,
    /// which happens to be this `ApplyUnwind` node. `child` here is always only `None` (leading
    /// position) or `Some(Unit)` (post-`WITH`, the ordinary carried-stream idiom, which pulls
    /// `Compiler::incoming`) — never the real pattern. `max_slot_op`/`collect_params_op` recurse
    /// into it for structural consistency with every other `child`-bearing node, and `EXPLAIN`
    /// renders it as a real child node rather than pretending the generator has no input.
    ApplyUnwind {
        source: Expr,
        slot: Slot,
        child: Option<Box<PhysicalOp>>,
        span: Span,
    },
    /// What the pattern says about a `SeedKind::Carried` slot: its labels and its own inline
    /// pattern-property filters (`WITH a MATCH (a:L {x:1})-[:R]->(b)`) — that slot gets no scan node of its own (its value is already in the row) and,
    /// unlike a `SeedKind::Build` slot, is not guaranteed to ever be the target of a later `Close`
    /// either (it can just as well drive an ordinary `Expand`), so there is nowhere else in the
    /// tree to attach them. `child` is `Unit` when this is the very first thing in the walk, or
    /// whatever `current` already was otherwise (see `crate::physical`'s `lower_pattern`).
    ResidualFilter {
        child: Box<PhysicalOp>,
        /// The carried slot these inline filters apply to — needed to actually evaluate them
        /// (`prop_filters` is `slot.key = value`, so the owning slot must be recorded; unlike a scan
        /// operator, this node has no other slot field). `pushed_where` conjuncts reference their
        /// variables by name and are self-contained, but `prop_filters` are keyed by property alone.
        slot: Slot,
        /// Every label the pattern requires on `slot`.
        labels: Vec<LabelId>,
        prop_filters: Vec<(BoundPropKey, Expr)>,
        pushed_where: Vec<Expr>,
        span: Span,
    },
    AllNodesScan {
        slot: Slot,
        prop_filters: Vec<(BoundPropKey, Expr)>,
        pushed_where: Vec<Expr>,
        span: Span,
    },
    /// The nodes whose ids every source in `ids` allows, looked up one by one.
    NodeByIdSeek {
        slot: Slot,
        ids: Vec<IdSource>,
        residual_labels: Vec<LabelId>,
        prop_filters: Vec<(BoundPropKey, Expr)>,
        /// The conditions on the node that `ids` does not already answer.
        pushed_where: Vec<Expr>,
        span: Span,
    },
    /// `label` is the one `Known` label actually used to seek `label_index`; `residual_labels` is
    /// every *other* `Known` label the pattern also required on this slot (a multi-label pattern,
    /// `(a:Person:Employee)`, is a conjunction — only one label can drive the scan method, so the
    /// rest must still be checked, the same residual principle ADR-050 applies to properties).
    LabelScan {
        label: LabelId,
        residual_labels: Vec<LabelId>,
        slot: Slot,
        prop_filters: Vec<(BoundPropKey, Expr)>,
        pushed_where: Vec<Expr>,
        span: Span,
    },
    /// `key`/`seek` came from `crate::physical::seek_choice_for_slot` — either the persisted winner
    /// `crate::optimize::compute_order` already chose (`PatternGraphPlan::selection == Ran`, which
    /// may be an inline equality or a pushed-`WHERE` Eq/Prefix/Range source), or, on the
    /// naive-planner path
    /// (`SelectionState::NotRun`), `crate::optimize::index_seek_candidate`'s inline-only
    /// re-derivation (`key.label`/`key.prop` name which `prop_filters` entry was consumed in that
    /// case; it stays in `prop_filters` regardless, per this module's residual policy above). `seek`
    /// is a deferred source (ADR-080/085) — `crate::execute` folds it to a concrete
    /// `Predicate::Eq`, `Prefix`, or `Range` exactly once at execution start, before any cursor opens.
    IndexSeekScan {
        key: IndexKey,
        selected: SelectedIndex,
        seek: SeekSource,
        residual_labels: Vec<LabelId>,
        slot: Slot,
        prop_filters: Vec<(BoundPropKey, Expr)>,
        pushed_where: Vec<Expr>,
        span: Span,
    },
    /// Fixed-length, fresh target. `edge_*` are the
    /// relationship's own filters (e.g. `-[:R {since:2020}]->`); `to_prop_filters`/`to_pushed_where`
    /// are the target node's own inline property filters; `to_labels` are its required labels — `to`
    /// is never a `Seed` (only a seed slot gets its own scan node), so this is the only place in
    /// the tree either its property filters *or* its labels can be attached; dropping any of them
    /// would silently produce wrong results (e.g. `MATCH (a)-[:R]->(b:Person)` would accept any
    /// neighbor, not only ones labeled `Person`).
    Expand {
        child: Box<PhysicalOp>,
        from: Slot,
        to: Slot,
        edge: Option<Slot>,
        rel_type: BoundRelType,
        direction: TopoDirection,
        edge_prop_filters: Vec<(BoundPropKey, Expr)>,
        edge_pushed_where: Vec<Expr>,
        to_prop_filters: Vec<(BoundPropKey, Expr)>,
        to_pushed_where: Vec<Expr>,
        /// Every `Known` label the pattern requires on `to`. Unlike a seed node (where one label
        /// drives the scan and the rest land in `residual_labels`), a non-seed target has no
        /// driving label at all — so *all* its required labels are residual and live here.
        to_labels: Vec<LabelId>,
        /// The `MATCH` clause it belongs to, within which it uses a relationship once.
        clause: u32,
        span: Span,
    },
    /// Fixed-length, both endpoints already bound when scheduled (a cycle/repeated-variable
    /// back-edge, or an ADR-067 multi-anchor closure). `to_prop_filters`/`to_pushed_where`/
    /// `to_labels` (the target's own inline property filters and required labels) are always
    /// attached here too, even for [`PhysicalCloseTarget::Slot`] where the target was already
    /// scanned/expanded (and its filters/labels already checked) earlier in this same tree — a
    /// harmless, deterministic re-check (the target is bound to the exact same node either way,
    /// so a filter already guaranteed true stays true), not a correctness issue; for
    /// [`PhysicalCloseTarget::BuildSet`] it is the *only* place those checks ever happen, since a
    /// `SeedKind::Build` slot never gets its own scan node.
    ExpandInto {
        child: Box<PhysicalOp>,
        from: Slot,
        target: PhysicalCloseTarget,
        edge: Option<Slot>,
        rel_type: BoundRelType,
        direction: TopoDirection,
        edge_prop_filters: Vec<(BoundPropKey, Expr)>,
        edge_pushed_where: Vec<Expr>,
        to_prop_filters: Vec<(BoundPropKey, Expr)>,
        to_pushed_where: Vec<Expr>,
        /// See [`Self::Expand::to_labels`] — same semantics for a closing step's target.
        to_labels: Vec<LabelId>,
        /// The `MATCH` clause it belongs to, within which it uses a relationship once.
        clause: u32,
        span: Span,
    },
    /// Variable-length, either target shape (`VarTarget::Any`/`Node`/`Set` — "`VarLengthExpandInto`"
    /// is only the `EXPLAIN`/plan-document label for the latter two, not a separate operator type).
    /// `min`/`max` are carried exactly as written (`None`
    /// meaning "not written," not a resolved default) — filling an absent `max` from `Caps::
    /// max_path_len` needs `ExecCtx`, so that resolution is slice 13's, not this data structure's.
    /// `edge_*`/`to_prop_filters`/`to_pushed_where`/`to_labels` mirror
    /// [`Self::Expand`]/[`Self::ExpandInto`] exactly.
    VarLengthExpand {
        child: Box<PhysicalOp>,
        from: Slot,
        to: Slot,
        target: PhysicalVarTarget,
        /// The query-visible binder slot for a named relationship variable (`[p:...*]`), or `None`
        /// for an anonymous one. Distinct from execution's own internal scratch `path_slot`, which
        /// this data structure does not represent.
        edge: Option<Slot>,
        /// Whether the raw edge order execution reads out of the traversal's internal path record
        /// matches the relationship's written pattern order, or must be reversed — see [`EdgeOrder`].
        edge_order: EdgeOrder,
        min: Option<i64>,
        max: Option<i64>,
        rel_type: BoundRelType,
        direction: TopoDirection,
        edge_prop_filters: Vec<(BoundPropKey, Expr)>,
        edge_pushed_where: Vec<Expr>,
        to_prop_filters: Vec<(BoundPropKey, Expr)>,
        to_pushed_where: Vec<Expr>,
        /// See [`Self::Expand::to_labels`] — same semantics for a variable-length step's terminal.
        to_labels: Vec<LabelId>,
        /// The `MATCH` clause it belongs to, within which it uses a relationship once.
        clause: u32,
        span: Span,
    },
}

/// Mirrors [`LogicalPlan`] one-for-one, except [`LogicalPlan::PatternScan`] becomes [`Self::Scan`]
/// (a linearized [`PhysicalOp`] tree instead of an unstructured pattern graph) — everything outside
/// the pattern graph is backend-agnostic already (this module's own top doc), so it passes through
/// unchanged, recursing only to reach the pattern graph underneath.
// `Scan(PhysicalOp)` is intentionally unboxed: this enum is an internal, short-lived IR (built and
// discarded within one pipeline call), so the heap allocation boxing would cost more than the stack
// size saves. The size difference from the other variants is accepted here.
#[allow(clippy::large_enum_variant)]
#[derive(Clone, Debug)]
pub enum PhysicalPlan {
    Scan(PhysicalOp),
    Selection {
        input: Box<PhysicalPlan>,
        predicate: Expr,
        span: Span,
    },
    Projection {
        input: Box<PhysicalPlan>,
        items: Vec<ReturnItem>,
        distinct: bool,
        span: Span,
    },
    Aggregate {
        input: Box<PhysicalPlan>,
        items: Vec<AggregateItem>,
        distinct: bool,
        /// Set by preparation where the rows can be folded by this slot's node first.
        by_node: Option<Slot>,
        span: Span,
    },
    OrderBy {
        input: Box<PhysicalPlan>,
        items: Vec<OrderItem>,
        span: Span,
    },
    Skip {
        input: Box<PhysicalPlan>,
        expr: Expr,
        span: Span,
    },
    Limit {
        input: Box<PhysicalPlan>,
        expr: Expr,
        span: Span,
    },
    Create {
        input: Box<PhysicalPlan>,
        clause: BoundCreateClause,
    },
    SetProp {
        input: Box<PhysicalPlan>,
        clause: BoundSetClause,
    },
    Remove {
        input: Box<PhysicalPlan>,
        clause: BoundRemoveClause,
    },
    Delete {
        input: Box<PhysicalPlan>,
        clause: BoundDeleteClause,
    },
}

#[derive(Clone, Debug)]
pub struct PhysicalQuery {
    pub segments: Vec<PhysicalPlan>,
    pub span: Span,
}

#[derive(Clone, Debug)]
pub enum PhysicalStatement {
    Query(Box<PhysicalQuery>),
    /// DDL bypasses the operator tree entirely (unchanged from [`LogicalStatement::CreateIndex`]/
    /// `DropIndex` — there is nothing to lower).
    CreateIndex(BoundCreateIndexStatement),
    DropIndex(BoundDropIndexStatement),
}

#[derive(Clone, Debug)]
pub struct PhysicalParsedStatement {
    pub modifier: Option<StatementModifier>,
    pub statement: PhysicalStatement,
    pub span: Span,
}

/// Lowers an already-optimized `stmt` (filter pushdown, then `select_seed_and_order`, both already
/// run — see this module's top doc) into its physical plan. Infallible and `Catalog`-free: on the
/// cost-based path (`PatternGraphPlan::selection == Ran`), every seek decision was already made,
/// fallibly, by `crate::optimize::compute_order`, and this stage only consumes the persisted result
/// (`seek_choice_for_slot`) — no recomputation at all; on the naive-planner path (`NotRun`), this
/// stage still performs the full inline-only recomputation itself
/// (`crate::optimize::index_seek_candidate`: candidate enumeration, cardinality-estimate ranking,
/// and tie-breaking), but every input it touches (`Index::is_online`, `Index::cardinality`) is a
/// plain, infallible read (`bool`/`Option`, never a storage-fallible `Result`) — either way, nothing
/// left at this layer that can fail.
pub fn lower_physical(stmt: LogicalParsedStatement, index: &impl Index) -> PhysicalParsedStatement {
    let statement = match stmt.statement {
        LogicalStatement::Query(q) => {
            PhysicalStatement::Query(Box::new(lower_physical_query(*q, index)))
        }
        LogicalStatement::CreateIndex(c) => PhysicalStatement::CreateIndex(c),
        LogicalStatement::DropIndex(d) => PhysicalStatement::DropIndex(d),
    };
    PhysicalParsedStatement {
        modifier: stmt.modifier,
        statement,
        span: stmt.span,
    }
}

fn lower_physical_query(query: LogicalQuery, index: &impl Index) -> PhysicalQuery {
    PhysicalQuery {
        segments: query
            .segments
            .into_iter()
            .map(|p| lower_physical_plan(p, index))
            .collect(),
        span: query.span,
    }
}

fn lower_physical_plan(plan: LogicalPlan, index: &impl Index) -> PhysicalPlan {
    match plan {
        LogicalPlan::PatternScan(graph) => PhysicalPlan::Scan(lower_pattern(&graph, index)),
        // Bind time already decided this part is admitted-but-unexecuted (Core-P6B ADR-082, axis A
        // or axis B) — no `PatternGraphPlan` was ever built for it (see `LogicalPlan::Unsupported`'s
        // doc), so lowering is a direct, near-infallible copy: the same leaf shape a `PatternScan`
        // becomes (`PhysicalPlan::Scan`), just carrying the inert marker instead of a real scan
        // tree. `driving` (Core-P6B sub-slice 4a) is lowered into this marker's own `child` field
        // unchanged -- never repurposing `ApplyUnwind`'s own `child` (which stays exactly `None`/
        // `Some(Unit)` regardless), and never discarding the generator's own `slot`/`source` from
        // `max_slot_op`/`collect_params_op`/`EXPLAIN`.
        LogicalPlan::Unsupported {
            reason,
            unindexed,
            driving,
            span,
        } => PhysicalPlan::Scan(PhysicalOp::Unsupported {
            reason,
            unindexed,
            child: lower_driving_unwind(&driving).map(Box::new),
            span,
        }),
        // Core-P6B sub-slice 4a: reached only for a leading/post-`WITH` generator with no
        // same-segment pattern at all (`crate::logical::lower_segment` never builds this as a
        // *top-level* segment leaf when a real pattern or marker also coexists — see this
        // variant's own doc). `child`, when present, is therefore always exactly the trivial
        // empty-`PatternScan` idiom, which this same function always turns into a bare
        // `PhysicalOp::Unit` via `lower_pattern`'s own `graph.scans.is_empty()` branch.
        LogicalPlan::ApplyUnwind {
            source,
            slot,
            child,
            span,
        } => {
            let child = child.map(|c| {
                let PhysicalPlan::Scan(op) = lower_physical_plan(*c, index) else {
                    unreachable!(
                        "ApplyUnwind's own child is always a leaf-position LogicalPlan, which \
                         lower_physical_plan always turns into a bare PhysicalPlan::Scan"
                    )
                };
                Box::new(op)
            });
            PhysicalPlan::Scan(PhysicalOp::ApplyUnwind {
                source,
                slot,
                child,
                span,
            })
        }
        // ADR-078's R26/R23 apply family. R26 lowers two statement-resolved bridge anchors; R23
        // consumes the incoming row through `Unit` and requires one exact persisted correlated
        // winner per applied component. Each `lower_seed_scan` result is descriptor data on one
        // nested apply, never a second live child.
        LogicalPlan::ApplySeek {
            graph,
            driving_slot,
            applied_slot,
            value_anchors,
            span,
        } => {
            if value_anchors.is_empty() {
                // Mirrors `lower_pattern`'s own identical, established check: a not-yet-interned
                // label/rel-type/prop-key anywhere in the pattern can't match anything that exists,
                // so this must short-circuit to a provably-empty plan (R03's "zero matches -> zero
                // rows, no error") -- never silently fall back to an unrestricted scan.
                // `slot_known_labels` (which `lower_seed_scan` calls internally) drops
                // `BoundLabel::Unknown` entries rather than treating them as "no label filter at
                // all," so without this check an anchor like `(a:Missing {key: 1})` would wrongly
                // lower to an `AllNodesScan` filtered only by `key`, matching every node regardless
                // of label.
                if graph.has_unknown_name() {
                    return PhysicalPlan::Scan(PhysicalOp::EmptyScan { child: None, span });
                }
                // Core-P6B sub-slice 1c Story 2: a cross-`WITH` bridge's driving anchor was matched
                // in an earlier part -- `graph` (built only from *this* segment's own
                // `BoundPatternGraph`) carries no `LogicalScan` for it at all, so `lower_seed_scan`
                // (whose `collect_scan_filters` call `.expect()`s at least one matching scan) would
                // panic if called for it. `Unit` is the identical "no local scan, take whatever is
                // incoming" leaf an ordinary carried-only part already lowers to (see
                // `lower_pattern`'s own `SeedKind::Carried`/`Build` handling) -- `compile_op`'s
                // existing `PhysicalOp::Unit` arm already streams the prior segment's own compiled
                // output through `ScopeMark` for exactly this case.
                let child = if graph.scans.iter().any(|s| s.slot == driving_slot) {
                    lower_seed_scan(&graph, driving_slot, index)
                } else {
                    PhysicalOp::Unit { span }
                };
                PhysicalPlan::Scan(PhysicalOp::ApplySeek {
                    child: Box::new(child),
                    applied: Box::new(lower_seed_scan(&graph, applied_slot, index)),
                    span,
                })
            } else if !value_anchor_selection_is_exact(&graph, &value_anchors) {
                PhysicalPlan::Scan(PhysicalOp::Unsupported {
                    reason: crate::logical::INDEPENDENT_ANCHOR_UNSUPPORTED,
                    unindexed: unindexed_anchors(&graph, &value_anchors, index),
                    // A same-segment generator must remain structurally visible on the refusal
                    // path too: missing/offline index selection cannot erase its parameter/slot
                    // from prevalidation, EXPLAIN, or bounded-plan walks.
                    child: lower_driving_unwind(&graph.driving).map(Box::new),
                    span,
                })
            } else if graph.has_unknown_name() {
                PhysicalPlan::Scan(PhysicalOp::EmptyScan {
                    child: lower_driving_unwind(&graph.driving).map(Box::new),
                    span,
                })
            } else {
                PhysicalPlan::Scan(lower_value_anchored_pattern(&graph, index))
            }
        }
        LogicalPlan::Selection {
            input,
            predicate,
            span,
        } => PhysicalPlan::Selection {
            input: Box::new(lower_physical_plan(*input, index)),
            predicate,
            span,
        },
        LogicalPlan::Projection {
            input,
            items,
            distinct,
            span,
        } => PhysicalPlan::Projection {
            input: Box::new(lower_physical_plan(*input, index)),
            items,
            distinct,
            span,
        },
        LogicalPlan::Aggregate {
            input,
            items,
            distinct,
            span,
        } => PhysicalPlan::Aggregate {
            input: Box::new(lower_physical_plan(*input, index)),
            items,
            distinct,
            by_node: None,
            span,
        },
        LogicalPlan::OrderBy { input, items, span } => PhysicalPlan::OrderBy {
            input: Box::new(lower_physical_plan(*input, index)),
            items,
            span,
        },
        LogicalPlan::Skip { input, expr, span } => PhysicalPlan::Skip {
            input: Box::new(lower_physical_plan(*input, index)),
            expr,
            span,
        },
        LogicalPlan::Limit { input, expr, span } => PhysicalPlan::Limit {
            input: Box::new(lower_physical_plan(*input, index)),
            expr,
            span,
        },
        LogicalPlan::Create { input, clause } => PhysicalPlan::Create {
            input: Box::new(lower_physical_plan(*input, index)),
            clause,
        },
        LogicalPlan::SetProp { input, clause } => PhysicalPlan::SetProp {
            input: Box::new(lower_physical_plan(*input, index)),
            clause,
        },
        LogicalPlan::Remove { input, clause } => PhysicalPlan::Remove {
            input: Box::new(lower_physical_plan(*input, index)),
            clause,
        },
        LogicalPlan::Delete { input, clause } => PhysicalPlan::Delete {
            input: Box::new(lower_physical_plan(*input, index)),
            clause,
        },
    }
}

/// R23 may lower only the exact persisted selection derived from its binder fact. Besides guarding
/// the no-index case, this prevents an inconsistent or accidentally broadened winner from turning a
/// carried-row equality into a different seek during infallible physical lowering.
fn value_anchor_winner_is_exact(
    graph: &PatternGraphPlan,
    anchors: &[BoundValueAnchor],
    applied_slot: Slot,
) -> bool {
    let SelectionState::Ran(winners) = &graph.selection else {
        return false;
    };
    let Some(winner) = winners.get(&applied_slot) else {
        return false;
    };
    if !slot_known_labels(graph, applied_slot).contains(&winner.key.label) {
        return false;
    }
    let mut expected: Vec<_> = anchors
        .iter()
        .filter(|anchor| {
            anchor.target_slot == applied_slot && anchor.target_property == winner.key.prop
        })
        .map(|anchor| anchor.source.clone())
        .collect();
    let SeekSource::Conjuncts(atoms) = &winner.seek;
    let mut actual = Vec::with_capacity(atoms.len());
    for atom in atoms {
        let SeekAtom::Eq(ValueSource::Correlated(source)) = atom else {
            return false;
        };
        actual.push(source.clone());
    }
    expected.sort_by_key(|source| format!("{source:?}"));
    actual.sort_by_key(|source| format!("{source:?}"));
    !expected.is_empty() && expected == actual
}

fn value_anchor_selection_is_exact(graph: &PatternGraphPlan, anchors: &[BoundValueAnchor]) -> bool {
    let mut seeds: Vec<Slot> = graph
        .order
        .iter()
        .filter_map(|step| match step {
            PlanStep::Seed {
                slot,
                kind: SeedKind::ValueAnchored,
            } => Some(*slot),
            _ => None,
        })
        .collect();
    seeds.sort();
    seeds.dedup();
    let SelectionState::Ran(_) = &graph.selection else {
        return false;
    };
    !seeds.is_empty()
        && seeds
            .iter()
            .all(|slot| value_anchor_winner_is_exact(graph, anchors, *slot))
}

/// The pairs that would serve the first anchored node that no online index covers. One node only,
/// so that the pairs are alternatives.
fn unindexed_anchors(
    graph: &PatternGraphPlan,
    anchors: &[BoundValueAnchor],
    index: &impl Index,
) -> Vec<(BoundLabel, BoundPropKey)> {
    for anchor in anchors {
        let slot = anchor.target_slot;
        let of_node = || {
            anchors
                .iter()
                .filter(move |other| other.target_slot == slot)
        };
        let served = slot_known_labels(graph, slot).into_iter().any(|label| {
            of_node().any(|other| {
                index.is_online(IndexKey {
                    label,
                    prop: other.target_property,
                })
            })
        });
        if served {
            continue;
        }
        let labels = graph
            .scans
            .iter()
            .filter(|scan| scan.slot == slot)
            .flat_map(|scan| scan.labels.iter());
        let wanted: Vec<_> = labels
            .flat_map(|label| {
                of_node().map(move |other| {
                    let property = BoundPropKey::Known(other.target_property);
                    (label.clone(), property)
                })
            })
            .collect();
        if !wanted.is_empty() {
            return wanted;
        }
    }
    Vec::new()
}

fn to_topology_direction(d: PatternDirection) -> TopoDirection {
    match d {
        PatternDirection::Outgoing => TopoDirection::Outgoing,
        PatternDirection::Incoming => TopoDirection::Incoming,
        PatternDirection::Either => TopoDirection::Both,
    }
}

fn invert_direction(d: TopoDirection) -> TopoDirection {
    match d {
        TopoDirection::Outgoing => TopoDirection::Incoming,
        TopoDirection::Incoming => TopoDirection::Outgoing,
        TopoDirection::Both => TopoDirection::Both,
    }
}

/// Every `prop_filters`/`pushed_where` entry attached to any [`crate::LogicalScan`] occurrence of
/// `slot`, plus that occurrence's span — used by every scan-lowering path (a slot with a repeated
/// pattern occurrence, e.g. a cyclic variable, is looked up once here regardless of how many
/// `LogicalScan` entries share its `Slot`).
fn collect_scan_filters(
    graph: &PatternGraphPlan,
    slot: Slot,
) -> (Vec<(BoundPropKey, Expr)>, Vec<Expr>, Span) {
    let mut prop_filters = Vec::new();
    let mut pushed_where = Vec::new();
    let mut span: Option<Span> = None;
    for scan in graph.scans.iter().filter(|s| s.slot == slot) {
        prop_filters.extend(scan.prop_filters.iter().cloned());
        pushed_where.extend(scan.pushed_where.iter().cloned());
        span = Some(match span {
            None => scan.span,
            Some(s) => Span::new(s.start.min(scan.span.start), s.end.max(scan.span.end)),
        });
    }
    (
        prop_filters,
        pushed_where,
        span.expect("collect_scan_filters is only called for a slot with ≥1 LogicalScan"),
    )
}

/// The `(key, seek)` this slot's index-seek scan/close should use, if any. `graph.selection` was
/// already populated by `crate::optimize::compute_order` (Core-P6B ADR-080/082) when the
/// cost-based planner ran, in which case this consumes that persisted winner directly rather than
/// re-deriving one -- re-deriving here would need a `Catalog` for pushed-`WHERE` candidates
/// (Story 4), which this Catalog-free lowering stage never takes. `SelectionState::NotRun` only
/// ever occurs on the naive-planner path (`select_naive_seed_and_order`, slice 19's "optimizer
/// off" differential half), which never calls `compute_order` at all -- there, this falls back to
/// the original inline-only `index_seek_candidate` recomputation, preserving that path unchanged.
fn seek_choice_for_slot(
    graph: &PatternGraphPlan,
    slot: Slot,
    index: &impl Index,
) -> Option<(SelectedIndex, SeekSource)> {
    match &graph.selection {
        SelectionState::Ran(winners) => winners.get(&slot).map(|w| (w.selected, w.seek.clone())),
        SelectionState::NotRun => index_seek_candidate(graph, slot, index)
            .map(|(selected, seek, _estimate)| (selected, seek)),
    }
}

fn lower_seed_scan(graph: &PatternGraphPlan, slot: Slot, index: &impl Index) -> PhysicalOp {
    let (prop_filters, pushed_where, span) = collect_scan_filters(graph, slot);
    if let Some((selected, seek)) = seek_choice_for_slot(graph, slot, index) {
        let key = selected.key;
        let residual_labels = slot_known_labels(graph, slot)
            .into_iter()
            .filter(|&l| l != key.label)
            .collect();
        return PhysicalOp::IndexSeekScan {
            key,
            selected,
            seek,
            residual_labels,
            slot,
            prop_filters,
            pushed_where,
            span,
        };
    }
    let mut labels = slot_known_labels(graph, slot);
    if labels.is_empty() {
        return PhysicalOp::AllNodesScan {
            slot,
            prop_filters,
            pushed_where,
            span,
        };
    }
    // Deterministic choice among several `Known` labels with no usable index: the smallest
    // `LabelId`. Not necessarily the cardinality-cheapest one (this module has no `GraphStats`,
    // only `Index::is_online` — see this module's top doc) — but every *other* known label lands
    // in `residual_labels` and is still checked, so this never affects correctness, only which of
    // several equally-valid label seeks gets used (ADR-068: suboptimal is only slower).
    let label = take_scanned_label(&mut labels).expect("a scan without labels returned above");
    PhysicalOp::LabelScan {
        label,
        residual_labels: labels,
        slot,
        prop_filters,
        pushed_where,
        span,
    }
}

/// The start of a walk at a node named by id: the conditions that name the id become the lookup,
/// and the others stay checks on the node.
fn lower_id_seek(graph: &PatternGraphPlan, slot: Slot) -> PhysicalOp {
    let (prop_filters, mut pushed_where, span) = collect_scan_filters(graph, slot);
    let mut ids = Vec::new();
    pushed_where.retain(|condition| {
        let source = id_source(condition);
        let kept = source.is_none();
        ids.extend(source);
        kept
    });
    debug_assert!(
        !ids.is_empty(),
        "a start by id without a condition on the id"
    );
    PhysicalOp::NodeByIdSeek {
        slot,
        ids,
        residual_labels: slot_known_labels(graph, slot),
        prop_filters,
        pushed_where,
        span,
    }
}

/// `rel`'s driving slot, the other endpoint, and the direction to search from the driving slot —
/// direction already inverted if the roles had to swap. `bound_slots` is *this replay's own*
/// physically-bound set (updated as `lower_pattern` walks `order`, distinct from `optimize.rs`'s
/// own same-named tracking during seed/order selection — the two must agree by construction, since
/// both are driven by the identical `PlanStep` sequence, but this module recomputes it rather than
/// threading optimize.rs's internal state across the module boundary).
///
/// For an `Expand` (fresh target), exactly one endpoint is ever in `bound_slots` — using the wrong
/// one as "from" would mean expanding from a slot nothing has bound yet. For a `Close`, ordinarily
/// *both* endpoints are already in `bound_slots` (a ordinary cyclic/repeated-variable back-edge, or
/// two carried anchors) and either could drive — this picks `rel.from` in that case, matching
/// `rel.direction` exactly as written. The one case where `bound_slots` deliberately does *not*
/// contain an endpoint despite it being logically "bound" is a `SeedKind::Build` anchor (never
/// bound via a per-row scan) — exactly the case this swap exists for (ADR-067: "drive from the
/// other [probe] side").
fn driving_side(
    rel: &LogicalRelationship,
    bound_slots: &BTreeSet<Slot>,
) -> (Slot, Slot, TopoDirection) {
    let written_dir = to_topology_direction(rel.direction);
    if bound_slots.contains(&rel.from) {
        (rel.from, rel.to, written_dir)
    } else {
        assert!(
            bound_slots.contains(&rel.to),
            "driving_side is only called once at least one endpoint is already bound"
        );
        (rel.to, rel.from, invert_direction(written_dir))
    }
}

/// The range's upper end. A type the store does not know matches no relationship, so a range that
/// reaches this point with one (it starts at zero) stops there.
fn longest_path(rel: &LogicalRelationship, range: &VarLength) -> Option<i64> {
    match rel.rel_type {
        BoundRelType::Unknown(_) => Some(0),
        _ => range.max,
    }
}

fn lower_expand(
    graph: &PatternGraphPlan,
    rel: &LogicalRelationship,
    child: PhysicalOp,
    bound_slots: &BTreeSet<Slot>,
) -> PhysicalOp {
    let (from, to, direction) = driving_side(rel, bound_slots);
    let (to_prop_filters, to_pushed_where, _) = collect_scan_filters(graph, to);
    let to_labels = slot_known_labels(graph, to);
    if let Some(var_length) = &rel.var_length {
        let edge_order = if from == rel.from {
            EdgeOrder::AsWritten
        } else {
            EdgeOrder::Reversed
        };
        return PhysicalOp::VarLengthExpand {
            child: Box::new(child),
            from,
            to,
            target: PhysicalVarTarget::Any,
            edge: rel.slot,
            edge_order,
            min: var_length.min,
            max: longest_path(rel, var_length),
            rel_type: rel.rel_type.clone(),
            direction,
            edge_prop_filters: rel.prop_filters.clone(),
            edge_pushed_where: rel.pushed_where.clone(),
            to_prop_filters,
            to_pushed_where,
            to_labels,
            span: rel.span,
            clause: rel.clause,
        };
    }
    PhysicalOp::Expand {
        child: Box::new(child),
        from,
        to,
        edge: rel.slot,
        rel_type: rel.rel_type.clone(),
        direction,
        edge_prop_filters: rel.prop_filters.clone(),
        edge_pushed_where: rel.pushed_where.clone(),
        to_prop_filters,
        to_pushed_where,
        to_labels,
        span: rel.span,
        clause: rel.clause,
    }
}

fn lower_close(
    graph: &PatternGraphPlan,
    rel: &LogicalRelationship,
    child: PhysicalOp,
    bound_slots: &BTreeSet<Slot>,
    build_targets: &HashMap<Slot, (SelectedIndex, SeekSource)>,
) -> PhysicalOp {
    let (from, to, direction) = driving_side(rel, bound_slots);
    // A build set stands in for `to` only until a hop has bound it: every later hop closes on that
    // node.
    let build = build_targets
        .get(&to)
        .filter(|_| !bound_slots.contains(&to));
    let target = match build {
        Some((selected, seek)) => PhysicalCloseTarget::BuildSet {
            key: selected.key,
            selected: *selected,
            seek: seek.clone(),
            to_slot: to,
        },
        None => PhysicalCloseTarget::Slot(to),
    };
    // `to`'s own inline filters and labels (see `PhysicalOp::ExpandInto`'s doc: necessary for a
    // `BuildSet` target since a `Build` slot never gets its own scan node; harmless-redundant for
    // a plain `Slot` target, whose filters/labels were already checked wherever it was originally
    // bound).
    let (to_prop_filters, mut to_pushed_where, _) = collect_scan_filters(graph, to);
    // A lookup of `to` by id has applied its id conditions: a cycle back to it need not again.
    let looked_up = graph
        .order
        .iter()
        .any(|step| matches!(step, PlanStep::Seed { slot, kind: SeedKind::ById } if *slot == to));
    if looked_up {
        to_pushed_where.retain(|condition| id_source(condition).is_none());
    }
    let to_labels = slot_known_labels(graph, to);
    if let Some(var_length) = &rel.var_length {
        let var_target = match &target {
            PhysicalCloseTarget::Slot(s) => PhysicalVarTarget::Node(*s),
            PhysicalCloseTarget::BuildSet {
                key,
                selected,
                seek,
                ..
            } => PhysicalVarTarget::Set {
                key: *key,
                selected: *selected,
                seek: seek.clone(),
            },
        };
        let edge_order = if from == rel.from {
            EdgeOrder::AsWritten
        } else {
            EdgeOrder::Reversed
        };
        return PhysicalOp::VarLengthExpand {
            child: Box::new(child),
            from,
            to,
            target: var_target,
            edge: rel.slot,
            edge_order,
            min: var_length.min,
            max: longest_path(rel, var_length),
            rel_type: rel.rel_type.clone(),
            direction,
            edge_prop_filters: rel.prop_filters.clone(),
            edge_pushed_where: rel.pushed_where.clone(),
            to_prop_filters,
            to_pushed_where,
            to_labels,
            span: rel.span,
            clause: rel.clause,
        };
    }
    PhysicalOp::ExpandInto {
        child: Box::new(child),
        from,
        target,
        edge: rel.slot,
        rel_type: rel.rel_type.clone(),
        direction,
        edge_prop_filters: rel.prop_filters.clone(),
        edge_pushed_where: rel.pushed_where.clone(),
        to_prop_filters,
        to_pushed_where,
        to_labels,
        span: rel.span,
        clause: rel.clause,
    }
}

fn combined_span(graph: &PatternGraphPlan) -> Span {
    let mut span: Option<Span> = None;
    for s in graph.scans.iter().map(|s| s.span) {
        span = Some(match span {
            None => s,
            Some(acc) => Span::new(acc.start.min(s.start), acc.end.max(s.end)),
        });
    }
    for s in graph.relationships.iter().map(|e| e.span) {
        span = Some(match span {
            None => s,
            Some(acc) => Span::new(acc.start.min(s.start), acc.end.max(s.end)),
        });
    }
    span.unwrap_or(Span::new(0, 0))
}

/// Core-P6B sub-slice 4a: lowers a segment's own opening generator (`PatternGraphPlan::driving`/
/// `LogicalPlan::Unsupported`'s own `driving` field), if any, into a `PhysicalOp::ApplyUnwind` node
/// structurally and semantically equivalent to what `LogicalPlan::ApplyUnwind`'s own dedicated
/// `lower_physical_plan` arm would produce for the same node — same `source`/`slot`, and `child` is
/// `None` iff the logical `child` was `None`. It is not byte-identical: the post-`WITH` `Some` case
/// hardcodes `PhysicalOp::Unit { span: *span }` using the generator's own `span` (so `EXPLAIN`/
/// diagnostics over this leaf show the real `UNWIND` clause's location), rather than recursing the
/// logical `child` (an empty `PatternGraphPlan::default()`) through the general `lower_pattern`
/// path, which would instead produce `PhysicalOp::Unit { span: combined_span(&graph) }` —
/// `combined_span` of an empty graph is `Span::new(0, 0)`, not this leaf's own span. Building it
/// directly from `driving`'s own typed fields sidesteps that mismatch entirely: there is nothing a
/// general recursion would add here that hardcoding `PhysicalOp::Unit` with the correct span
/// doesn't already give directly.
fn lower_driving_unwind(driving: &Option<Box<LogicalPlan>>) -> Option<PhysicalOp> {
    driving.as_ref().map(|d| {
        let LogicalPlan::ApplyUnwind {
            source,
            slot,
            child,
            span,
        } = d.as_ref()
        else {
            unreachable!(
                "a segment's own `driving` is always a bare LogicalPlan::ApplyUnwind, per \
                 crate::logical::lower_segment's own construction"
            )
        };
        PhysicalOp::ApplyUnwind {
            source: source.clone(),
            slot: *slot,
            child: child
                .as_ref()
                .map(|_| Box::new(PhysicalOp::Unit { span: *span })),
            span: *span,
        }
    })
}

/// Linearizes one segment's whole [`PatternGraphPlan`] (already seed/order-annotated by slices
/// 9/10) into a [`PhysicalOp`] tree, one flat pass over [`PatternGraphPlan::order`] regardless of
/// how many connected components it spans. A carried-scope part touching ≥2 disjoint carried
/// anchors (ADR-066 permits this — each component just needs its own ≥1 carried touch) needs no
/// special handling: neither a `SeedKind::Carried` nor a `SeedKind::Build` seed step ever produces
/// its own tree node (see [`PhysicalOp`]'s variants — a carried value is already in the row; a
/// build anchor is never bound via a per-row scan at all), so the running `current` tree simply
/// continues unbroken across a component boundary — the *next* component's first `Expand`/`Close`
/// step takes whatever `current` already is as its child, exactly as if it were one continuous
/// walk. This is sequential composition of independent per-row expansions, not a join (ADR-021):
/// every slot on either side of that boundary already has a concrete value in the current row.
fn lower_pattern(graph: &PatternGraphPlan, index: &impl Index) -> PhysicalOp {
    lower_pattern_inner(graph, index, false)
}

fn lower_value_anchored_pattern(graph: &PatternGraphPlan, index: &impl Index) -> PhysicalOp {
    lower_pattern_inner(graph, index, true)
}

fn lower_pattern_inner(
    graph: &PatternGraphPlan,
    index: &impl Index,
    value_anchored: bool,
) -> PhysicalOp {
    if graph.scans.is_empty() {
        // No same-segment pattern at all -- the generator, if any, *is* the entire physical op
        // (its own `child` already correctly represents whether an incoming stream exists), not
        // something to wrap a redundant `Unit` around.
        return lower_driving_unwind(&graph.driving).unwrap_or(PhysicalOp::Unit {
            span: combined_span(graph),
        });
    }
    if graph.has_unknown_name() {
        return PhysicalOp::EmptyScan {
            child: lower_driving_unwind(&graph.driving).map(Box::new),
            span: combined_span(graph),
        };
    }

    let mut build_targets: HashMap<Slot, (SelectedIndex, SeekSource)> = HashMap::new();
    for step in &graph.order {
        if let PlanStep::Seed {
            slot,
            kind: SeedKind::Build,
        } = step
        {
            if let Some((selected, seek)) = seek_choice_for_slot(graph, *slot, index) {
                build_targets.insert(*slot, (selected, seek));
            }
            // A `SeedKind::Build` step is produced *only* by `crate::optimize::compute_order`'s own
            // `select_multi_anchor_pair` (the cost-based path) -- `compute_naive_order` (the
            // naive-planner sibling) never calls it and only ever emits `Ranked`/`Carried` seeds. Any
            // graph reaching this loop with a `Build` step therefore always has
            // `graph.selection == SelectionState::Ran(..)` with `compute_order`'s own persisted
            // winner already recorded for that exact slot, by construction -- valid planner output
            // can never reach the `None` arm above. If it still did (a hand-constructed or otherwise
            // inconsistent `PatternGraphPlan`, never a legitimate online/offline transition -- there
            // is no live re-check on this path at all), `lower_close` below would fall back to a
            // plain `PhysicalCloseTarget::Slot(to)` for a slot that was never scanned (a `Build`
            // anchor's own doc: "never actually scanned") -- not a conservative degrade, but an
            // invalid close target the executor cannot satisfy (it would try to read a row value
            // that was never bound). This branch exists only because `build_targets` is populated by
            // walking `graph.order` first; it is not a supported fallback path.
        }
    }

    // Physically-bound slots so far, in this replay of `order` -- see `driving_side`'s doc. Starts
    // empty and grows exactly like `optimize.rs::compute_order`'s own `driveable` set (a `Build`
    // seed deliberately never joins it; every other step that produces or receives a real value
    // does).
    let mut bound_slots: BTreeSet<Slot> = BTreeSet::new();
    // Core-P6B sub-slice 4a: pre-seed `current` from this segment's own opening generator, if any,
    // instead of starting fresh -- a `SeedKind::Carried`/`Build` step's own existing
    // `current.take().unwrap_or(Unit)` fallback (below) then naturally consumes it as its own
    // "already bound" base on its first iteration, exactly as it already would consume a real
    // `Unit`. This is what makes the generator's own row exist *before* this pattern's operators
    // run (an inline filter reading the unwound value, in particular), never after.
    let mut current: Option<PhysicalOp> = lower_driving_unwind(&graph.driving);
    for step in &graph.order {
        match step {
            PlanStep::Seed {
                slot,
                kind: SeedKind::Carried,
            } => {
                // No scan node (the value is already in the row) -- but unlike a `Build` slot
                // (whose own filters are picked up at its eventual closing step, since `to_prop_
                // filters` is fetched unconditionally there), a carried slot may *never* be the
                // target of any `Close` in this pattern (it can just as well be the driving side of
                // an ordinary `Expand`) -- so its labels and inline filters, if any, have nowhere
                // else to attach and must be checked here, wrapping whatever `current` already is (or a
                // fresh `Unit` if this is the very first thing in the walk).
                bound_slots.insert(*slot);
                let (pf, pw, span) = collect_scan_filters(graph, *slot);
                let labels = slot_known_labels(graph, *slot);
                let base = current.take().unwrap_or(PhysicalOp::Unit { span });
                current = Some(if labels.is_empty() && pf.is_empty() && pw.is_empty() {
                    base
                } else {
                    PhysicalOp::ResidualFilter {
                        child: Box::new(base),
                        slot: *slot,
                        labels,
                        prop_filters: pf,
                        pushed_where: pw,
                        span,
                    }
                });
            }
            PlanStep::Seed {
                slot,
                kind: SeedKind::Build,
            } => {
                // No scan node either -- deliberately *not* added to `bound_slots` (that's the
                // whole point: it isn't physically bound yet) -- and a `Build` slot's own filters
                // are always checked later, at whichever `Close` step eventually targets it
                // (`lower_close`'s unconditional `to_prop_filters` fetch), so nothing to attach
                // here, only the `Unit` fallback.
                if current.is_none() {
                    let (_, _, span) = collect_scan_filters(graph, *slot);
                    current = Some(PhysicalOp::Unit { span });
                }
            }
            PlanStep::Seed {
                slot,
                kind: SeedKind::Ranked | SeedKind::Probe,
            } => {
                bound_slots.insert(*slot);
                let scan = lower_seed_scan(graph, *slot, index);
                if value_anchored {
                    let (_, _, span) = collect_scan_filters(graph, *slot);
                    let child = current.take().unwrap_or(PhysicalOp::Unit { span });
                    current = Some(PhysicalOp::ApplySeek {
                        child: Box::new(child),
                        applied: Box::new(scan),
                        span,
                    });
                } else {
                    current = Some(scan);
                }
            }
            PlanStep::Seed {
                slot,
                kind: SeedKind::ById,
            } => {
                bound_slots.insert(*slot);
                current = Some(lower_id_seek(graph, *slot));
            }
            PlanStep::Seed {
                slot,
                kind: SeedKind::ValueAnchored,
            } => {
                bound_slots.insert(*slot);
                if value_anchored {
                    let (_, _, span) = collect_scan_filters(graph, *slot);
                    let child = current.take().unwrap_or(PhysicalOp::Unit { span });
                    current = Some(PhysicalOp::ApplySeek {
                        child: Box::new(child),
                        applied: Box::new(lower_seed_scan(graph, *slot, index)),
                        span,
                    });
                } else {
                    current = Some(lower_seed_scan(graph, *slot, index));
                }
            }
            PlanStep::Expand { rel_index } => {
                let rel = &graph.relationships[*rel_index];
                let child = current.take().expect(
                    "an Expand step always has a prior Seed/Expand/Close in the same component",
                );
                current = Some(lower_expand(graph, rel, child, &bound_slots));
                bound_slots.insert(rel.from);
                bound_slots.insert(rel.to);
            }
            PlanStep::Close { rel_index } => {
                let rel = &graph.relationships[*rel_index];
                let child = current.take().expect(
                    "a Close step always has a prior Seed/Expand/Close in the same component",
                );
                current = Some(lower_close(graph, rel, child, &bound_slots, &build_targets));
                // The closing hop is exactly what makes a `Build` anchor physically bound from
                // here on (a no-op insert for an already-bound ordinary/carried endpoint).
                bound_slots.insert(rel.from);
                bound_slots.insert(rel.to);
            }
        }
    }
    current.expect(
        "graph.scans is non-empty and has_unknown_name() is false, so compute_order always \
         produces ≥1 Seed step",
    )
}

/// Exhaustive, no-wildcard walk mirroring `crate::execute::max_slot_op`'s own three-layer style —
/// adding a future `PhysicalOp` variant is a compile error here until this arm list is updated too.
fn op_contains_apply_unwind(op: &PhysicalOp) -> bool {
    match op {
        PhysicalOp::Unit { .. }
        | PhysicalOp::AllNodesScan { .. }
        | PhysicalOp::NodeByIdSeek { .. }
        | PhysicalOp::LabelScan { .. }
        | PhysicalOp::IndexSeekScan { .. } => false,
        PhysicalOp::ApplyUnwind { .. } => true,
        PhysicalOp::EmptyScan { child, .. } | PhysicalOp::Unsupported { child, .. } => {
            child.as_deref().is_some_and(op_contains_apply_unwind)
        }
        PhysicalOp::ApplySeek { child, applied, .. } => {
            op_contains_apply_unwind(child) || op_contains_apply_unwind(applied)
        }
        PhysicalOp::ResidualFilter { child, .. }
        | PhysicalOp::Expand { child, .. }
        | PhysicalOp::ExpandInto { child, .. }
        | PhysicalOp::VarLengthExpand { child, .. } => op_contains_apply_unwind(child),
    }
}

fn plan_contains_apply_unwind(plan: &PhysicalPlan) -> bool {
    match plan {
        PhysicalPlan::Scan(op) => op_contains_apply_unwind(op),
        PhysicalPlan::Selection { input, .. }
        | PhysicalPlan::Projection { input, .. }
        | PhysicalPlan::Aggregate { input, .. }
        | PhysicalPlan::OrderBy { input, .. }
        | PhysicalPlan::Skip { input, .. }
        | PhysicalPlan::Limit { input, .. }
        | PhysicalPlan::Create { input, .. }
        | PhysicalPlan::SetProp { input, .. }
        | PhysicalPlan::Remove { input, .. }
        | PhysicalPlan::Delete { input, .. } => plan_contains_apply_unwind(input),
    }
}

/// ADR-084's own named requirement: "the implementation that adds `ApplyUnwind` must also add
/// plan-shape-conditional construction at every real call site" — this is that single, reusable
/// decision point. Sub-slice 4b Pass 6 supplied that implementation, so these caps now bound a
/// genuinely live generator rather than a plan that refused before consulting them. Every plan without an `ApplyUnwind` node anywhere in it gets byte-identical
/// `Caps::default()`; a plan containing one anywhere gets both new finite defaults (`1_000_000`,
/// chosen to equal `WriteLimits::default().max_write_mutations`, ADR-084's own deliberate policy
/// alignment). `DropIndex`/`CreateIndex` (no op tree) trivially fall through to `Caps::default()`.
pub const DEFAULT_APPLY_UNWIND_LIMIT: u64 = 1_000_000;

pub fn default_caps_for(stmt: &PhysicalParsedStatement) -> grax_traverse::Caps {
    let has_unwind = match &stmt.statement {
        PhysicalStatement::Query(query) => query.segments.iter().any(plan_contains_apply_unwind),
        PhysicalStatement::CreateIndex(_) | PhysicalStatement::DropIndex(_) => false,
    };
    if has_unwind {
        grax_traverse::Caps {
            max_rows: DEFAULT_APPLY_UNWIND_LIMIT,
            max_unwind_list_len: DEFAULT_APPLY_UNWIND_LIMIT,
            ..grax_traverse::Caps::default()
        }
    } else {
        grax_traverse::Caps::default()
    }
}
