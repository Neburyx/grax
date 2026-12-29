//! Slice 7: the logical plan. Lowers a [`BoundParsedStatement`] into a
//! [`LogicalParsedStatement`] — a **pure, infallible** structural
//! transformation (every name is already resolved, every
//! connectivity/scope rule already checked by the binder; there is nothing
//! left here that can fail).
//!
//! **ADR-032's "logical plan is backend-agnostic (pattern graph + relational ops)" is taken
//! literally**: [`PatternGraphPlan`] embeds the segment's whole pattern graph as-is (one
//! [`LogicalScan`] per node occurrence, one [`LogicalRelationship`] per edge, both filter-pushdown
//! targets) rather than linearizing it into a tree of individual operators — that linearization
//! (seed choice + expansion order, ADR-068) is slice 9's job, and physical operator classification
//! (`Expand`/`ExpandInto`/`VarLengthExpand`, ADR-032/057) is slice 11's, both strictly *after* this
//! stage. Everything *outside* the pattern graph — `Selection`/`Projection`/`Aggregate`/`OrderBy`/
//! `Skip`/`Limit`/writes — genuinely is a linear chain already, since relational operators compose
//! that way regardless of backend.
//!
//! **`Remove` is lowered here alongside `Create`/`SetProp`/`Delete`**: slice 5 parsed `REMOVE`
//! and slice 6 bound it fully (`BoundRemoveClause`), so dropping it here would silently
//! discard real, already-implemented syntax rather than lowering it. It is part of the same
//! write-clause family and gets the same treatment.
//!
//! **Filter pushdown itself lives in [`crate::optimize`]**, not here — this module only builds the
//! *naive* plan (every `MATCH`-attached `WHERE` sitting as one combined [`LogicalPlan::Selection`]
//! directly above its part's [`LogicalPlan::PatternScan`]), matching ADR-068's "ordered pipeline of
//! small, individually-tested rules": build, then optimize, as two separately testable steps.

use std::collections::{HashMap, HashSet};

use crate::ast::{balanced_chain, case_parts, BinaryOp, Expr, ExprKind};
use crate::bind::{
    BoundCreateClause, BoundCreateIndexStatement, BoundDeleteClause, BoundDropIndexStatement,
    BoundLabel, BoundNode, BoundParsedStatement, BoundPatternGraph, BoundProjection, BoundPropKey,
    BoundQuery, BoundRelType, BoundRemoveClause, BoundSegment, BoundSetClause, BoundStatement,
    BoundValueAnchor, BoundValueAnchorSource, BoundWriteClause, IndependentAnchorAdmission,
    NodeBinding, Slot,
};
use crate::optimize::{
    match_pushed_equality, match_pushed_prefix, match_pushed_range, referenced_slots,
    split_conjuncts, value_source_candidate,
};
use crate::pattern::{Direction, VarLength};
use crate::span::Span;
use crate::statement::{OrderItem, ReturnItem, StatementModifier};

/// The six aggregate function names (`crate::bind`'s own `AGGREGATE_FUNCTIONS` list) — re-checked
/// here only to *classify* a projection item as a grouping key vs. an aggregate to compute, not to
/// re-validate anything (the binder already rejected an unrecognized name).
const AGGREGATE_FUNCTIONS: &[&str] = &["count", "collect", "sum", "avg", "min", "max"];

/// A node-pattern occurrence, filter-pushdown-ready: `prop_filters` is the inline `{key: expr}`
/// map from the pattern text (already exactly "pushed" — it was written directly on this
/// occurrence, nothing to move); `pushed_where` starts empty and receives `WHERE` conjuncts the
/// optimizer determines reference only this [`Slot`].
#[derive(Clone, Debug)]
pub struct LogicalScan {
    pub slot: Slot,
    pub labels: Vec<BoundLabel>,
    pub prop_filters: Vec<(BoundPropKey, Expr)>,
    pub pushed_where: Vec<Expr>,
    pub span: Span,
}

/// A relationship-pattern occurrence whose kind is still undetermined: `var_length` is
/// `None`/`Some` exactly as written, but whether a fixed-length edge here becomes `Expand` or
/// `ExpandInto`, or a variable-length one `VarLengthExpand{Any}` vs. `{Node,Set}`, is undecided
/// until seed selection (slice 9) picks a walk order over this same graph and physical lowering
/// (slice 11) classifies each edge against it.
#[derive(Clone, Debug)]
pub struct LogicalRelationship {
    pub slot: Option<Slot>,
    pub rel_type: BoundRelType,
    pub direction: Direction,
    pub var_length: Option<VarLength>,
    /// Residual on the expand regardless of what the optimizer does later (ADR-059: v1 has no
    /// relationship-property index) — carried through unchanged, not something filter pushdown
    /// needs to touch.
    pub prop_filters: Vec<(BoundPropKey, Expr)>,
    pub pushed_where: Vec<Expr>,
    pub from: Slot,
    pub to: Slot,
    pub span: Span,
    /// The `MATCH` clause that wrote it, see [`crate::BoundEdge::clause`].
    pub clause: u32,
}

/// What kind of seed a [`PlanStep::Seed`] is. Orthogonal to
/// whether the slot needs a physical scan operator at all: [`SeedKind::Carried`] never does
/// (ADR-066/068's "the post-`WITH` seed *is* the upstream stream"). `Ranked`, `Build`, and `Probe`
/// are fresh scan seeds chosen by estimated cardinality; `ValueAnchored` is fresh too, but its node
/// ids come from a per-row `ApplySeek` rather than ordinary seed ranking.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SeedKind {
    /// Arrived already bound from an outer `WITH` segment. No ranking, no scan.
    Carried,
    /// This component had fewer than two candidates qualifying for the index-seek tier, so exactly
    /// one seed was chosen by plain estimated-cardinality ranking (slice 9's original, single-seed
    /// case — ADR-067's multi-anchoring did not apply).
    Ranked,
    /// One of an ADR-067 multi-anchor pair (slice 10): a fresh component with **two** candidates
    /// both qualifying for the index-seek tier is anchored from both ends, not just the cheaper
    /// one. `Build` is the pair's lower-estimated-cardinality member (the side whose bound id-set
    /// gets materialized and probed against at execution time); `Probe` is the other. Always
    /// appears together with exactly one `Probe` in the same component — never alone, never in a
    /// triple (v1 admits pairs only, per ADR-067's own "two selective endpoints" framing; a third
    /// qualifying candidate, if any, falls back to being reached as an ordinary node by the walk).
    Build,
    /// See [`SeedKind::Build`].
    Probe,
    /// A fresh component whose indexed equality value comes from the current upstream row. The
    /// upstream slot is already bound, but this target slot is populated only by `ApplySeek`.
    ValueAnchored,
    /// A fresh component started at a node that its `WHERE` names by id.
    ById,
}

/// One step of the optimizer's chosen walk over a [`PatternGraphPlan`] (ADR-068). Populated by
/// `crate::optimize::select_seed_and_order`; empty in the naive, pre-optimization plan
/// `lower_statement` produces — nothing here commits to a physical operator
/// (`Expand`/`ExpandInto`/`AllNodesScan`/etc. are slice 11's job, strictly after this).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PlanStep {
    /// Starts (or joins) a connected component's bound frontier — see [`SeedKind`]. A component
    /// with ≥1 carried slot gets one `Seed{kind: Carried}` step per carried slot it touches (all
    /// pre-bound, no ranking contention — ADR-066 guarantees every component in a carried part
    /// touches at least one); a fully fresh component gets either one `Seed{kind: Ranked}` step or
    /// a `Build`/`Probe` pair (ADR-067/slice 10) — never both a carried and a ranked/anchor seed in
    /// the same component, since those two branches are mutually exclusive by construction.
    Seed { slot: Slot, kind: SeedKind },
    /// A fresh expansion along `relationships[rel_index]` — exactly one of its two endpoints is
    /// already bound when this step runs.
    Expand { rel_index: usize },
    /// A closing edge along `relationships[rel_index]` — both endpoints are already bound when this
    /// step runs (a cycle/repeated-variable back-edge, ADR-024/032, or two carried slots directly
    /// connected). Always scheduled before any `Expand` step still available at the same point in
    /// the walk (ADR-068: "closing edges... score as filters and are always taken before fresh
    /// expansions").
    Close { rel_index: usize },
}

/// Core-P6B sub-slices 3a/3b: one slot's persisted cost-based seek winner —
/// `crate::optimize::select_seed_and_order`'s own resolved decision, consumed as-is by
/// `crate::physical::lower_physical` (which must remain infallible and `Catalog`-free) rather than
/// being re-derived at lowering time.
#[derive(Clone, Debug)]
pub struct Winner {
    pub key: grax_index::IndexKey,
    pub selected: grax_index::SelectedIndex,
    pub seek: crate::optimize::SeekSource,
    pub estimate: u64,
}

/// Whether cost-based seek-candidate selection (`crate::optimize::select_seed_and_order`) has run
/// for this graph, and what it found — Core-P6B sub-slice 3a, Story 4's own explicit "ran and found
/// a winner / ran and found no candidate / never ran" distinction. `NotRun` covers both "not
/// yet optimized" and the naive planner's own deliberately cost-blind path
/// (`crate::optimize::select_naive_seed_and_order`); in either case, physical lowering falls back to
/// its pre-Story-4 inline-only recomputation via `crate::optimize::index_seek_candidate`, since it
/// has no `Catalog` to resolve a pushed property name with. `Ran`'s map holds one entry per
/// `Ranked`/`Build`/`Probe` seed slot cost-based selection found a winning candidate for — a seed
/// slot with no entry means selection ran and found no candidate, which is distinct from `NotRun`,
/// where the question was never asked at all.
#[derive(Clone, Debug, Default)]
pub enum SelectionState {
    #[default]
    NotRun,
    Ran(std::collections::BTreeMap<Slot, Winner>),
}

/// One query part's whole `MATCH`-derived pattern, embedded as-is (ADR-032) — see this module's
/// top doc for why this isn't a linear tree of individual scan/expand operators yet.
#[derive(Clone, Debug, Default)]
pub struct PatternGraphPlan {
    pub scans: Vec<LogicalScan>,
    pub relationships: Vec<LogicalRelationship>,
    /// The optimizer's chosen seed(s) + walk order over this graph — see [`PlanStep`]. Empty until
    /// `crate::optimize::select_seed_and_order` runs (and always empty for an empty graph, e.g. a
    /// write-only segment with no preceding `MATCH`).
    pub order: Vec<PlanStep>,
    /// Core-P6B sub-slice 4a: this segment's own opening `UNWIND`, if any — always exactly
    /// `Some(Box::new(LogicalPlan::ApplyUnwind { .. }))` when present, never any other shape.
    /// Carried *alongside* this pattern rather than wrapping it from outside: a generator's own
    /// row must exist *before* this pattern's own operators run (an inline filter reading the
    /// unwound value, in particular, per ADR-078's value-anchor amendment), never after, so
    /// `crate::physical::lower_pattern` pre-seeds its walk's `current` from this field instead of
    /// starting fresh — see that function's own doc. `crate::optimize`'s three rules (filter
    /// pushdown, seed/order selection, the naive alternative) never need to inspect this field:
    /// none of them make a decision that depends on what a fresh walk's own starting point will
    /// physically be, only on `scans`/`relationships`/`carried`, so it rides through their
    /// existing `PatternScan(mut graph) => { ...; PatternScan(graph) }` handling unexamined and
    /// unchanged, exactly like every other already-populated field they don't touch.
    pub driving: Option<Box<LogicalPlan>>,
    /// See [`SelectionState`]. `NotRun` until `crate::optimize::select_seed_and_order` runs.
    pub selection: SelectionState,
}

impl PatternGraphPlan {
    /// Mirrors [`crate::BoundPatternGraph::has_unknown_name`] over this same graph's own
    /// (structurally identical) `LogicalScan`/`LogicalRelationship` fields — the binder's own doc on
    /// that method names exactly this as "a later slice's planner short-circuits such a `Scan` to
    /// empty" (a name the catalog has never interned cannot match anything that exists in storage,
    /// so continuing to search would be wasted work at best and silently wrong — an unrestricted
    /// scan, not an empty one — at worst if a caller forgot to check labels specifically). Physical
    /// lowering (`crate::physical`) is that later slice.
    ///
    /// A relationship whose range starts at zero is not counted: it matches its start node with no
    /// relationship, whatever it names.
    pub fn has_unknown_name(&self) -> bool {
        self.scans.iter().any(|s| {
            s.labels.iter().any(|l| matches!(l, BoundLabel::Unknown(_)))
                || s.prop_filters
                    .iter()
                    .any(|(k, _)| matches!(k, BoundPropKey::Unknown(_)))
        }) || self.relationships.iter().any(|e| {
            // A range that starts at zero matches its start node with no relationship at all.
            !e.var_length.as_ref().is_some_and(|v| v.min == Some(0))
                && (matches!(e.rel_type, BoundRelType::Unknown(_))
                    || e.prop_filters
                        .iter()
                        .any(|(k, _)| matches!(k, BoundPropKey::Unknown(_))))
        })
    }
}

/// One `RETURN`/`WITH` projection item, tagged with whether it's a grouping key or an aggregate to
/// compute — [`LogicalPlan::Aggregate`]'s whole reason for existing instead of reusing
/// [`LogicalPlan::Projection`]. `is_aggregate` is `true` iff an aggregate function call appears
/// *anywhere* in `expr`'s tree (real Cypher's rule: one aggregate anywhere in the list puts the
/// *entire* list under grouped semantics, non-aggregate items become the implicit `GROUP BY` key).
/// Nested aggregates (`sum(count(x))`) are not rejected here — the binder's own stated deferral
/// (`crate::bind`'s top doc) carries forward: this slice classifies structure, slice 14 owns
/// aggregate *semantics*.
#[derive(Clone)]
pub struct AggregateItem {
    pub expr: Expr,
    pub alias: Option<String>,
    /// As [`ReturnItem::written`].
    pub written: String,
    pub is_aggregate: bool,
    pub span: Span,
}

/// As [`ReturnItem`]'s, without [`AggregateItem::written`].
impl std::fmt::Debug for AggregateItem {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AggregateItem")
            .field("expr", &self.expr)
            .field("alias", &self.alias)
            .field("is_aggregate", &self.is_aggregate)
            .field("span", &self.span)
            .finish()
    }
}

/// Core-P6B ADR-082: a leaf, like [`LogicalPlan::PatternScan`], but produced instead of it when
/// [`crate::BoundPatternGraph::unsupported_independent_anchor`] was `Some` — this part's pattern was
/// admitted at bind time via one of two independent routes. **Axis B** (clause 1): a component
/// satisfied the value-anchor clause; sub-slice 3c executes the eligible pure, single-target form
/// through a per-row R23 index seek. **Axis A** (clause 5): a
/// `CreateClause` bridged two whole-query-disjoint components in one hop; only its genuinely
/// uncorrelated, literal/parameter, no-common-driving-row subset gets real `ApplySeek`/durable-
/// `CREATE` execution (R26), with Eq admitted in sub-slice 1c/3a and Range/Prefix in 3b. A bridge
/// whose endpoint components are correlated gets stacked R23 applies; a mixed correlated and
/// statement-resolved bridge uses the same chain, while otherwise non-statement-resolved bridges
/// stay marker-backed, as do value anchors without an exact online-index winner.
/// Admission being axis-B-status-independent (ADR-082's own framing) does not make *execution*
/// status-independent. A dedicated leaf, not a flag inside `PatternGraphPlan`, so no
/// `PatternGraphPlan` is retained only for the executable R23/R26 subsets; marker-backed forms skip
/// fallible seed/order work and cannot be mistaken for a plannable scan.
pub const INDEPENDENT_ANCHOR_UNSUPPORTED: &str = "this independently anchored shape routes to \
    LogicalPlan::Unsupported (Core-P6B: eligible pure or two-component correlated equality uses R23 \
    ApplySeek; axis-A's uncorrelated literal/parameter Eq/Range/Prefix bridges use R26 ApplySeek; \
    missing-index and other deferred forms route here)";

/// See [`LogicalPlan::ApplyUnwind`]. Referenced directly by `crate::execute`'s `compile_op` (not
/// carried as plan data the way [`INDEPENDENT_ANCHOR_UNSUPPORTED`] is for [`LogicalPlan::Unsupported`],
/// since `ApplyUnwind` carries real structural fields — `source`/`slot`/`child` — rather than a
/// bare reason string).
///
/// Core-P6B sub-slice 4b Pass 6 changed the Passes 1-5 outcome into an internal-inconsistency guard.
/// The generator now executes, so the only
/// way to reach this is a source variable missing from its own segment scope, which binding makes
/// impossible; this refuses rather
/// than panicking, matching `Compiler::write_txn`'s own deflect-don't-panic discipline for a state
/// the binder is supposed to make unreachable.
pub const APPLY_UNWIND_SOURCE_UNRESOLVED: &str =
    "UNWIND source did not resolve to an admitted shape";

#[derive(Clone, Debug)]
pub enum LogicalPlan {
    PatternScan(PatternGraphPlan),
    /// See [`INDEPENDENT_ANCHOR_UNSUPPORTED`]. `driving` mirrors [`PatternGraphPlan::driving`] --
    /// Core-P6B sub-slice 4a's own opening generator, carried alongside this already-inert marker
    /// rather than wrapping it (wrapping order is immaterial *here* specifically, since nothing
    /// under this marker ever executes regardless -- but the generator's own `slot`/`source` must
    /// still reach `crate::execute`'s `max_slot_op`/`collect_params_op` walks so a missing admitted
    /// source parameter still pre-validates as `ExecError::UnknownParameter`, exactly as it would
    /// for an ordinary pattern).
    Unsupported {
        reason: &'static str,
        /// As [`crate::PhysicalOp::Unsupported`]'s own field.
        unindexed: Vec<(BoundLabel, BoundPropKey)>,
        driving: Option<Box<LogicalPlan>>,
        span: Span,
    },
    /// ADR-078's single-child apply family. R26 carries no `value_anchors` and uses the bridge's two
    /// reused endpoints. R23 carries every exact binder-produced candidate fact; the optimizer
    /// chooses one `SeedKind::ValueAnchored` slot per disconnected component and physical lowering
    /// nests one apply per chosen seed. `driving_slot`/`applied_slot` remain R26's compatibility
    /// pair; for R23 they retain the first fact only for stable diagnostics, while `graph.order` is
    /// authoritative. `graph` retains every target residual in both modes.
    /// `graph.driving` carries a same-segment `ApplyUnwind` for a pure R23 component and for R16's
    /// narrow two-component bridge when both endpoints have binder-authored value-anchor facts whose
    /// source is that same opening generator slot. Physical lowering starts the nested apply chain
    /// from the generator, so its row exists before either seek reads the unwound slot. Other bridge
    /// forms retain their narrower eligibility rules and are not widened by this composition.
    ApplySeek {
        graph: PatternGraphPlan,
        driving_slot: Slot,
        applied_slot: Slot,
        /// Non-empty for R23 and empty for R26.
        value_anchors: Vec<BoundValueAnchor>,
        span: Span,
    },
    /// Core-P6B sub-slice 4a: `UNWIND source AS name`, admitted at bind time (ADR-082/083) but
    /// inert until 4b's governed execution. Never produced as a *top-level* segment leaf by
    /// [`lower_segment`] -- always reached through [`PatternGraphPlan::driving`] or
    /// [`Self::Unsupported`]'s own `driving` field instead, so that a real, executable pattern (or
    /// an already-inert marker) this same segment also carries stays the outer node while this
    /// generator becomes its innermost one: a generator's own row must exist *before* whatever
    /// consumes it runs (an inline filter reading the unwound value, in particular), never after.
    /// `child` is `None` for a leading generator (the query's absolute first segment/part -- no
    /// upstream row stream exists at all) or `Some` for a post-`WITH` generator, carrying the
    /// ordinary empty-`PatternScan` "nothing new, take the incoming stream" idiom -- never a real
    /// pattern (a real coexisting pattern is the *outer* node pointing at this one via `driving`,
    /// never this node's own `child`). Distinct from `PatternScan`/`Self::Unsupported`/
    /// `Self::ApplySeek`; never a flag on [`PatternGraphPlan`] in its own right (though
    /// [`PatternGraphPlan::driving`] points *at* one).
    ApplyUnwind {
        source: Expr,
        slot: Slot,
        child: Option<Box<LogicalPlan>>,
        span: Span,
    },
    Selection {
        input: Box<LogicalPlan>,
        predicate: Expr,
        span: Span,
    },
    Projection {
        input: Box<LogicalPlan>,
        items: Vec<ReturnItem>,
        distinct: bool,
        span: Span,
    },
    Aggregate {
        input: Box<LogicalPlan>,
        items: Vec<AggregateItem>,
        distinct: bool,
        span: Span,
    },
    OrderBy {
        input: Box<LogicalPlan>,
        items: Vec<OrderItem>,
        span: Span,
    },
    Skip {
        input: Box<LogicalPlan>,
        expr: Expr,
        span: Span,
    },
    Limit {
        input: Box<LogicalPlan>,
        expr: Expr,
        span: Span,
    },
    Create {
        input: Box<LogicalPlan>,
        clause: BoundCreateClause,
    },
    SetProp {
        input: Box<LogicalPlan>,
        clause: BoundSetClause,
    },
    Remove {
        input: Box<LogicalPlan>,
        clause: BoundRemoveClause,
    },
    Delete {
        input: Box<LogicalPlan>,
        clause: BoundDeleteClause,
    },
}

impl LogicalPlan {
    /// Whether this part of a statement has a write clause.
    pub(crate) fn writes(&self) -> bool {
        match self {
            LogicalPlan::Create { .. }
            | LogicalPlan::SetProp { .. }
            | LogicalPlan::Remove { .. }
            | LogicalPlan::Delete { .. } => true,
            LogicalPlan::Selection { input, .. }
            | LogicalPlan::Projection { input, .. }
            | LogicalPlan::Aggregate { input, .. }
            | LogicalPlan::OrderBy { input, .. }
            | LogicalPlan::Skip { input, .. }
            | LogicalPlan::Limit { input, .. } => input.writes(),
            LogicalPlan::PatternScan(_)
            | LogicalPlan::Unsupported { .. }
            | LogicalPlan::ApplySeek { .. }
            | LogicalPlan::ApplyUnwind { .. } => false,
        }
    }
}

/// One entry per [`BoundQuery`] segment (already flattened by the binder to include the terminal
/// part — see [`BoundQuery`]'s own doc). **Not yet wired together**: how segment *N+1*'s pattern
/// expands from segment *N*'s output rows (the "`WITH`-segment fold", ADR-066) is slice 9's job,
/// named in its own slice title for exactly this reason — this type only records that each part
/// *has* its own plan, in order.
#[derive(Clone, Debug)]
pub struct LogicalQuery {
    pub segments: Vec<LogicalPlan>,
    pub span: Span,
}

#[derive(Clone, Debug)]
pub enum LogicalStatement {
    Query(Box<LogicalQuery>),
    /// DDL bypasses the operator tree entirely: it is kept here
    /// only as a pass-through of the already-bound statement, not
    /// lowered into anything.
    CreateIndex(BoundCreateIndexStatement),
    DropIndex(BoundDropIndexStatement),
}

#[derive(Clone, Debug)]
pub struct LogicalParsedStatement {
    pub modifier: Option<StatementModifier>,
    pub statement: LogicalStatement,
    pub span: Span,
}

/// Lower a bound statement into its naive logical plan. Infallible — see this module's top doc.
pub fn lower_statement(bound: &BoundParsedStatement) -> LogicalParsedStatement {
    let statement = match &bound.statement {
        BoundStatement::Query(q) => LogicalStatement::Query(Box::new(lower_query(q))),
        BoundStatement::CreateIndex(c) => LogicalStatement::CreateIndex(c.clone()),
        BoundStatement::DropIndex(d) => LogicalStatement::DropIndex(d.clone()),
    };
    LogicalParsedStatement {
        modifier: bound.modifier,
        statement,
        span: bound.span,
    }
}

fn lower_query(query: &BoundQuery) -> LogicalQuery {
    LogicalQuery {
        segments: (0..query.segments.len())
            .map(|idx| lower_segment(&query.segments, idx))
            .collect(),
        span: query.span,
    }
}

fn lower_pattern_graph(graph: &BoundPatternGraph) -> PatternGraphPlan {
    PatternGraphPlan {
        scans: graph
            .nodes
            .iter()
            .map(|n| LogicalScan {
                slot: n.slot,
                labels: n.labels.clone(),
                prop_filters: n.props.clone(),
                pushed_where: Vec::new(),
                span: n.span,
            })
            .collect(),
        relationships: graph
            .edges
            .iter()
            .map(|e| LogicalRelationship {
                slot: e.slot,
                rel_type: e.rel_type.clone(),
                direction: e.direction,
                var_length: e.var_length,
                prop_filters: e.props.clone(),
                pushed_where: Vec::new(),
                from: e.from,
                to: e.to,
                span: e.span,
                clause: e.clause,
            })
            .collect(),
        order: Vec::new(),
        driving: None,
        selection: SelectionState::NotRun,
    }
}

/// Core-P6B sub-slice 3a, Story 5: every conjunct across `seg`'s own `MATCH` clauses' combined
/// `WHERE` must reference **exactly one** name, and that name's slot must be one of `allowed_slots`
/// -- never zero (a stray boolean literal), never two-or-more (a genuinely cross-slot predicate),
/// and never some other in-scope name at all (a correlated source ADR-082/3c still owns). Uses
/// `seg`'s own `scope` (the same `BTreeMap<String, Slot>` `crate::optimize::push_down_filters` uses
/// for exactly this purpose), so a name outside this part's own visible scope cannot even be
/// expressed here -- the binder already rejected it. `true` (vacuously) when `seg` has no combined
/// `WHERE` at all.
fn where_conjuncts_reference_only(seg: &BoundSegment, allowed_slots: &[Slot]) -> bool {
    let Some(where_expr) = combine_match_where(seg) else {
        return true;
    };
    split_conjuncts(where_expr).into_iter().all(|conjunct| {
        let slots = referenced_slots(&conjunct, &seg.scope);
        slots.len() == 1 && allowed_slots.contains(slots.iter().next().expect("len == 1"))
    })
}

/// Core-P6B sub-slice 3a, Story 5: does `slot`'s own occurrence(s) in `seg`, together with any
/// `WHERE` conjunct(s) on `seg`'s own `MATCH` clauses that reference exactly `slot`, establish a
/// genuine uncorrelated literal/parameter seek anchor? Every inline property on every occurrence
/// of `slot` must itself be literal-or-parameter (`crate::optimize::value_source_candidate`'s own
/// eligibility line, shared with Stories 1-4's ordinary candidate extraction) -- a single
/// correlated/derived inline property (e.g. `age: c.age`) disqualifies the whole slot outright,
/// regardless of what its `WHERE` says. At least one *source* must then establish a concrete value:
/// an eligible inline property, **or** a `WHERE` conjunct that is a
/// supported pushed equality, prefix, or range whose value side is `value_source_candidate`-eligible
/// and whose property side resolves to exactly this slot -- a
/// bare, unfiltered `MATCH (a:Person)` with no `WHERE` at all still never qualifies as its own
/// anchor. Does **not** itself verify that *other* `WHERE` conjuncts (about some other slot) are safe
/// to leave around -- callers that admit more than one slot's own conjuncts into the same `seg` (see
/// [`classify_uncorrelated_literal_bridge`]) or that walk into an earlier part on `slot`'s own behalf
/// (see [`cross_with_origin`]) are responsible for [`where_conjuncts_reference_only`] themselves,
/// first. Shared by both `classify_uncorrelated_literal_bridge`'s same-part and cross-`WITH`
/// branches, via `same_part_bridge`/`local_only_endpoint`.
fn slot_established_as_anchor(seg: &BoundSegment, slot: Slot) -> bool {
    let occurrences: Vec<&BoundNode> = seg
        .pattern
        .nodes
        .iter()
        .filter(|n| n.slot == slot)
        .collect();
    if occurrences.is_empty() {
        return false;
    }
    let inline_all_eligible = occurrences.iter().all(|n| {
        n.props
            .iter()
            .all(|(_, expr)| value_source_candidate(expr).is_some())
    });
    if !inline_all_eligible {
        return false;
    }
    if occurrences.iter().any(|n| !n.props.is_empty()) {
        return true;
    }
    let Some(where_expr) = combine_match_where(seg) else {
        return false;
    };
    split_conjuncts(where_expr).into_iter().any(|conjunct| {
        referenced_slots(&conjunct, &seg.scope) == HashSet::from([slot])
            && match_pushed_equality(&conjunct)
                .map(|(_, value_expr)| value_expr)
                .or_else(|| match_pushed_prefix(&conjunct).map(|(_, value_expr)| value_expr))
                .or_else(|| match_pushed_range(&conjunct).map(|(_, value_expr, _)| value_expr))
                .is_some_and(|value_expr| value_source_candidate(value_expr).is_some())
    })
}

/// Core-P6B sub-slice 1c Story 1's original same-part check, extracted verbatim (no behavior
/// change) so Story 2's two new branches can share [`slot_established_as_anchor`] (Core-P6B
/// sub-slices 3a/3b's widened literal/parameter pushed-seek eligibility check) without
/// duplicating this one's own component-counting logic. `slot_x`/`slot_y` are the `CREATE` clause's
/// own written order; the return value is reordered to *source* (MATCH pattern) position -- see this
/// function's own final comment.
fn same_part_bridge(seg: &BoundSegment, slot_x: Slot, slot_y: Slot) -> Option<(Slot, Slot)> {
    // Round-1 Story 2 review correction: a nonempty `seg.carried` is not safe to allow here, even
    // though both bridge endpoints are locally matched. Physical lowering for this branch always
    // uses `lower_seed_scan` for *both* slots (never `PhysicalOp::Unit`), so it never consumes
    // `Compiler::incoming` -- the previous segment's own output row (e.g. a carried scalar `k`, or a
    // carried node re-matched here with weaker predicates) would be silently dropped, not merely
    // unread. `slot_established_as_anchor` alone cannot catch this: it only proves no local
    // *expression* reads a carried value, not that the incoming stream itself is safe to discard.
    // This is exactly
    // Story 1's original restriction, and the same-part branch never needs it relaxed -- only the
    // cross-`WITH` branch (`local_only_endpoint`'s caller) actually requires a nonempty carried set,
    // and its own physical lowering correctly threads `incoming` through `Unit`/`ScopeMark` instead.
    if !seg.carried.is_empty() {
        return None;
    }
    // The segment's read pattern contains **no relationships at all**. A first attempt allowed any
    // pattern whose two endpoints each owned a singleton raw component, but a self-loop such as
    // `MATCH (a {key: 1})-[:S]->(a), (b {key: 2}) CREATE (a)-[:R]->(b)` defeats that: `S`'s two ends
    // are the *same* slot, so it never enlarges `a`'s own BFS component (a self-loop edge adds no new
    // adjacent node) and `a`'s component stays a size-1 singleton despite `S` genuinely constraining
    // which `a` nodes qualify -- `ApplySeek`'s physical lowering has no way to enforce that
    // constraint, since it only ever seeks the one named slot's own scan. Requiring zero relationships
    // anywhere in the segment closes this (and the earlier `MATCH (x)-[:S]->(a {key: 1}), (b {key:
    // 2})` confound, which this also subsumes) categorically, not just for the shapes tested so far.
    if !seg.pattern.edges.is_empty() {
        return None;
    }
    // Both endpoints must occur in *this part's own* `MATCH` occurrences, and the segment's *entire*
    // pattern -- not just these two slots -- must reduce to exactly two components, with the two
    // endpoints in different ones. This closes the confound of an unrelated axis-B-admitted
    // component riding alongside an otherwise-eligible bridge: it must keep the *whole* segment
    // marker-backed rather than silently dropping it from execution. (With the edge-free check above
    // already true, every component here is trivially a singleton; the singleton check is kept
    // anyway as defense in depth in case that invariant is ever weakened without this comment being
    // noticed.)
    let edges: Vec<(Slot, Slot)> = seg.pattern.edges.iter().map(|e| (e.from, e.to)).collect();
    let components = pattern_components(seg.pattern.nodes.iter().map(|n| n.slot), &edges);
    if components.len() != 2 {
        return None;
    }
    let owning = |slot: Slot| {
        components
            .iter()
            .position(|members| members.contains(&slot))
    };
    let (Some(x_idx), Some(y_idx)) = (owning(slot_x), owning(slot_y)) else {
        return None;
    };
    if x_idx == y_idx {
        return None;
    }
    if components[x_idx].len() != 1 || components[y_idx].len() != 1 {
        return None;
    }
    if !slot_established_as_anchor(seg, slot_x) || !slot_established_as_anchor(seg, slot_y) {
        return None;
    }
    // The pair returned is ordered by *source* (MATCH pattern) position, never by which the
    // `CREATE` clause happened to name first -- so comma and chained layouts
    // of the same pattern normalize to an identical pair. A
    // `CREATE (b)-[:R]->(a)` written against `MATCH (a {...}), (b {...})` must
    // still drive from `a`.
    let source_index = |slot: Slot| {
        seg.pattern
            .nodes
            .iter()
            .position(|n| n.slot == slot)
            .expect(
                "the component check above already confirmed both slots occur in seg.pattern.nodes",
            )
    };
    if source_index(slot_y) < source_index(slot_x) {
        Some((slot_y, slot_x))
    } else {
        Some((slot_x, slot_y))
    }
}

/// Core-P6B sub-slice 1c Story 2: does `slot`'s own occurrence(s), locally matched in `seg`'s
/// pattern, qualify as a clean single-anchor bridge endpoint when the *other* endpoint is not local
/// to this same part (either the same-part branch's own two-component check, which no longer
/// applies when only one endpoint is local)? Requires: no relationship anywhere in this segment's
/// pattern (Story 1's own same-segment confound guard, unchanged rationale -- it applies to this
/// segment's shape regardless of where the other endpoint lives); no *other* node locally matched in
/// this part at all (closes the analogous "unrelated third local component" confound Story 1's
/// two-component check closed for the same-part case); `slot` is established as an anchor (Core-P6B
/// sub-slice 3a Story 5's `slot_established_as_anchor`: every inline property literal-or-parameter,
/// with at least one such property or a qualifying pushed-`WHERE` seek source present); and `slot` is
/// not *also* in `seg.carried` (round-2 review's re-match finding: a local occurrence
/// that is simultaneously carried into this same part is a re-match of an already-bound value, not a
/// fresh literal introduction -- physical lowering would treat it as a residual check on the
/// already-bound row, never a driving/seeking scan, so trusting its own inline literal here would be
/// wrong regardless of which caller reaches this function. Every current call site already cannot
/// produce this combination in practice -- see `classify_uncorrelated_literal_bridge`'s own branch
/// selection and `cross_with_origin`'s own explicit re-match check just before calling this function
/// -- but the guard is kept here too, defense in depth, so it cannot be reintroduced silently by a
/// future caller).
fn local_only_endpoint(seg: &BoundSegment, slot: Slot) -> Option<Slot> {
    if seg.carried.contains(&slot) {
        return None;
    }
    if !seg.pattern.edges.is_empty() {
        return None;
    }
    let local_slots: HashSet<Slot> = seg.pattern.nodes.iter().map(|n| n.slot).collect();
    if local_slots != HashSet::from([slot]) {
        return None;
    }
    if !slot_established_as_anchor(seg, slot) {
        return None;
    }
    Some(slot)
}

/// Core-P6B sub-slice 1c Story 2: is `slot` a clean `WITH`-carried literal anchor, walking backward
/// from `segments[idx - 1]` through zero or more pure pass-through parts until it finds the part
/// that actually matched `slot`? Round-1 review correctly read the division's "find the first
/// endpoint's `MATCH`-origin anchor in the earlier `BoundSegment`" as not implying adjacency --
/// `MATCH (a {key:1}) WITH a WITH a MATCH (b {key:2}) CREATE (a)-[:R]->(b)` (a bare `WITH a` hop with
/// no `MATCH` of its own in between) must reach the same `a` origin a single-hop `WITH` would. A
/// part on the walk that has its own `WHERE`, a write clause, its own `unsupported_independent_anchor`,
/// or (once `slot` is no longer locally present) *any* other local pattern node/edge breaks the
/// chain -- promotion stays out of scope for that shape, exactly as a same-part confound would.
fn cross_with_origin(segments: &[BoundSegment], idx: usize, slot: Slot) -> Option<Slot> {
    let mut i = idx;
    loop {
        if i == 0 {
            return None;
        }
        i -= 1;
        let seg = &segments[i];
        // Round-2 Story 2 review correction: a trailing `WITH ... WHERE ...` attaches its `WHERE` to
        // `BoundSegment::projection`, never to a `BoundMatchClause` -- `wrap_projection_tail` applies
        // it *after* this part's own pattern/writes, filtering exactly the rows this part forwards to
        // the next one as `carried` scope. The original check above only ever inspected
        // `BoundMatchClause::where_clause`, missing this case entirely: `MATCH (a {key: 1}) WITH a
        // WHERE a.age > 0 WITH a MATCH (b {key: 2}) CREATE (a)-[:R]->(b)` would otherwise walk straight
        // through the filtering `WITH` as if it were a harmless pass-through, silently admitting rows
        // the real query would have filtered out.
        if seg
            .projection
            .as_ref()
            .is_some_and(|p| p.where_clause.is_some())
        {
            return None;
        }
        if !seg.writes.is_empty() {
            return None;
        }
        if seg.pattern.unsupported_independent_anchor.is_some() {
            return None;
        }
        let locally_present = seg.pattern.nodes.iter().any(|n| n.slot == slot);
        let also_carried_here = seg.carried.contains(&slot);
        if locally_present {
            // Round-2 Story 2 review correction: a local occurrence of `slot` that is *also* still in
            // this same segment's own `carried` set is a **re-match** of an already-bound carried
            // node (e.g. `MATCH (a {key: $x}) WITH a MATCH (a {tag: 10}) WITH a MATCH (b {key: 2})
            // CREATE (a)-[:R]->(b)`), not a fresh literal introduction -- physical lowering treats a
            // re-matched carried slot's own inline filter as a `ResidualFilter` checked against the
            // already-bound value (`lower_pattern`'s own `SeedKind::Carried` handling), never as a
            // driving/seeking scan. Walking past it while trusting *this* occurrence's own literal
            // would silently substitute the re-match's filter for the true (possibly non-literal)
            // origin further back, and walking *through* it while ignoring the re-match's own filter
            // would silently drop a real constraint -- both are correctness bugs. `local_only_endpoint`
            // itself now rejects this combination (`seg.carried.contains(&slot)`), so this arm simply
            // delegates to it rather than duplicating the check: `Some` only for a genuine fresh
            // introduction, `None` for a re-match, exactly like any other non-pass-through local
            // structure. Core-P6B sub-slice 3a, Story 5: `slot`'s own `WHERE` conjuncts here, if any,
            // must reference `slot` alone (never some other in-scope name at all -- a pass-through
            // segment structurally cannot have a `MATCH ... WHERE ...` of its own, since any `MATCH`
            // clause contributes at least one pattern node, so this check only ever fires here, at
            // the genuine origin) -- `local_only_endpoint` itself only ever checks whether `slot`
            // *has* a qualifying source, not whether every other conjunct on this segment is safe to
            // leave around.
            if !where_conjuncts_reference_only(seg, &[slot]) {
                return None;
            }
            return local_only_endpoint(seg, slot);
        }
        // `slot` was not matched in this part at all -- it can only be a pure carried pass-through
        // (no local pattern of its own) forwarding `slot` from a still-earlier part. Anything else
        // (a real local pattern here, or `slot` not even carried through this part) breaks the chain.
        if !also_carried_here {
            return None;
        }
        if !seg.pattern.nodes.is_empty() || !seg.pattern.edges.is_empty() {
            return None;
        }
    }
}

/// Finds a clean earlier pure-R23 introduction of `slot`. Unlike [`cross_with_origin`], this origin
/// is already executable and its output row is the value carried into the later bridge, so the
/// bridge segment needs only apply its fresh statement-resolved endpoint.
fn cross_with_correlated_origin(segments: &[BoundSegment], idx: usize, slot: Slot) -> Option<Slot> {
    let mut i = idx;
    loop {
        if i == 0 {
            return None;
        }
        i -= 1;
        let seg = &segments[i];
        if seg
            .projection
            .as_ref()
            .is_some_and(|projection| projection.where_clause.is_some())
            || !seg.writes.is_empty()
        {
            return None;
        }
        let locally_present = seg.pattern.nodes.iter().any(|node| node.slot == slot);
        if locally_present {
            if seg.carried.contains(&slot) {
                return None;
            }
            let admission = seg.pattern.unsupported_independent_anchor.as_ref()?;
            if admission.bridge.is_some() || admission.value_anchors.is_empty() {
                return None;
            }
            let edges: Vec<_> = seg
                .pattern
                .edges
                .iter()
                .map(|edge| (edge.from, edge.to))
                .collect();
            let components =
                pattern_components(seg.pattern.nodes.iter().map(|node| node.slot), &edges);
            let [component] = components.as_slice() else {
                return None;
            };
            return admission
                .value_anchors
                .iter()
                .any(|anchor| component.contains(&slot) && component.contains(&anchor.target_slot))
                .then_some(slot);
        }
        if !seg.carried.contains(&slot)
            || !seg.pattern.nodes.is_empty()
            || !seg.pattern.edges.is_empty()
            || seg.pattern.unsupported_independent_anchor.is_some()
        {
            return None;
        }
    }
}

/// Core-P6B sub-slice 1c: does this axis-A/axis-B-admitted segment's pattern qualify for real
/// `ApplySeek` execution, and if so, which two slots are its endpoints? It
/// handles same-part bridges (comma or chained `MATCH`) and cross-`WITH`
/// bridges. `bind.rs`'s own admission decision (whether this pattern is
/// disjoint-but-bridgeable at all) is never re-derived here or second-guessed
/// -- the structured admission now retains the bridge endpoints and
/// correlated source facts for 3c. This older R26 classifier deliberately
/// does not consume those facts yet: it performs a strictly narrower
/// compatibility walk for the already-landed uncorrelated literal/parameter
/// subset, so only `None` can turn an admitted segment away from R26
/// execution, never the reverse. `segments` is the whole query's segment list
/// and `idx` names the current (`CREATE`-owning) one -- needed by the
/// cross-`WITH` R26 branch to find the earlier literal/parameter origin. The
/// 3c enabling pass will consume the binder-owned endpoints directly rather
/// than repeating this walk.
fn classify_uncorrelated_literal_bridge(
    segments: &[BoundSegment],
    idx: usize,
) -> Option<(Slot, Slot)> {
    let seg = &segments[idx];
    // (0) Core-P6B sub-slice 4a: a segment that also opens with `UNWIND` never promotes to real
    // `ApplySeek` execution here, regardless of whether it would otherwise qualify -- `ApplySeek`
    // already executes for real (sub-slice 1c), and its own seek machinery (`lower_seed_scan`,
    // keyed by slot) has no seam this pass could safely thread a driving generator through (unlike
    // `crate::physical::lower_pattern`'s generic walk, which `ApplySeek` never routes through at
    // all). Staying `LogicalPlan::Unsupported` instead keeps the generator's own `driving` fact
    // attached and inert, deferring the interaction to 4b rather than risking a real `ApplySeek`
    // execution that silently never populates the unwound variable's own frame slot.
    if seg.unwind.is_some() {
        return None;
    }
    // (1) Exactly one write clause, and it is a CREATE. A CREATE alongside a SET/REMOVE/DELETE in
    // the same part stays marker-backed -- this story's minimal eligible surface, not a permanent
    // restriction.
    let [BoundWriteClause::Create(create)] = seg.writes.as_slice() else {
        return None;
    };
    // (2) Exactly one pattern, exactly one relationship step, both endpoints `Reused`. Mirrors
    // `bind.rs::evaluate_axis_a`'s own qualifying-shape test structurally -- this is what actually
    // establishes which two slots this narrower R26 shape treats as driving/applied. The binder now
    // hands down the admitted endpoint pair, but this compatibility classifier is intentionally
    // unchanged until 3c's enabling pass replaces it for correlated forms.
    let [path] = create.patterns.as_slice() else {
        return None;
    };
    let [(edge, end_node)] = path.steps.as_slice() else {
        return None;
    };
    let NodeBinding::Reused(slot_x) = path.start.binding else {
        return None;
    };
    let NodeBinding::Reused(slot_y) = end_node.binding else {
        return None;
    };
    if slot_x == slot_y {
        return None;
    }
    // (3) An untyped (`CREATE (a)-[]->(b)`) or undirected (`CREATE (a)-[:R]-(b)`) relationship is
    // always rejected by `compile_create`'s own `resolve_rel_type`/direction check regardless of this
    // classifier -- promoting such a shape to `ApplySeek` would still ultimately fail identically to
    // today, but as a *different* physical shape (`ApplySeek` instead of the marker) for a form this
    // story was never meant to newly execute. Require an explicit type and a real direction so only
    // a shape that can actually complete promotes.
    if matches!(edge.rel_type, BoundRelType::Any) || matches!(edge.direction, Direction::Either) {
        return None;
    }
    // (4) Core-P6B sub-slice 3a, Story 5: every `WHERE` conjunct across this part's own `MATCH`
    // clauses must reference exactly one of the two bridge endpoints just resolved above -- never
    // zero, never both, never any other in-scope name (a genuinely correlated source, which stays
    // marker-backed until 3c). Chained `MATCH` folds into the identical `seg.pattern` as comma at
    // bind time (confirmed by
    // `phase6b_slice1.rs::same_part_chained_match_bridge_is_promoted_to_applyseek`'s own comment:
    // "must bind identically to comma"), so the clause *count* is not itself a distinguishing
    // criterion here either. Whether a qualifying conjunct is a supported equality, prefix, or range
    // with a literal/parameter value is not this check's job -- `slot_established_as_anchor` (used by
    // every branch below) decides that per slot; this check only guards against a conjunct that
    // couldn't possibly belong to either endpoint at all.
    if !where_conjuncts_reference_only(seg, &[slot_x, slot_y]) {
        return None;
    }
    // (5) Resolve each endpoint's own locality: matched in *this* part's own pattern, or carried in
    // from an earlier `WITH`-separated part. The old blanket `seg.carried.is_empty()` rule is gone:
    // `slot_established_as_anchor` (used by every branch below) already fully guarantees no local
    // occurrence can *reference* unrelated carried scope (an eligible inline value can never do so by
    // construction, and check (4) above already confirmed every `WHERE` conjunct is about slot_x or
    // slot_y alone), so an unrelated carried slot riding along in `seg.carried` is harmless and no
    // longer independently excluded here.
    let local = |slot: Slot| seg.pattern.nodes.iter().any(|n| n.slot == slot);
    let carried = |slot: Slot| seg.carried.contains(&slot);
    match (local(slot_x), local(slot_y)) {
        // Same-part (comma or chained-`MATCH`) bridge: both endpoints matched in this part's own
        // pattern.
        (true, true) => same_part_bridge(seg, slot_x, slot_y),
        // Cross-`WITH` bridge: `slot_x` is matched here, `slot_y` was carried in from some earlier
        // part's own `MATCH` (`cross_with_origin` walks back through any number of pure pass-through
        // parts to find it). The carried endpoint is unconditionally first in source order (its own
        // `MATCH` necessarily precedes the part that carries it in), so no separate reordering step is
        // needed here, unlike `same_part_bridge`.
        (true, false) if carried(slot_y) => {
            let driving = cross_with_origin(segments, idx, slot_y)
                .or_else(|| cross_with_correlated_origin(segments, idx, slot_y))?;
            let applied = local_only_endpoint(seg, slot_x)?;
            Some((driving, applied))
        }
        (false, true) if carried(slot_x) => {
            let driving = cross_with_origin(segments, idx, slot_x)
                .or_else(|| cross_with_correlated_origin(segments, idx, slot_x))?;
            let applied = local_only_endpoint(seg, slot_y)?;
            Some((driving, applied))
        }
        // Neither/both carried, or an endpoint that is neither locally matched nor carried (should
        // not arise given a `CREATE`'s `Reused` endpoints always resolve to *some* in-scope slot, but
        // defensively rejected rather than assumed unreachable): out of this story's scope.
        _ => None,
    }
}

/// Pass 4's mixed axis-A classifier. Admission and the bridge endpoint pair remain binder-owned;
/// this check only proves that every endpoint component without a correlated fact has an existing
/// statement-resolved way to enter the linear apply chain.
fn mixed_bridge_is_executable(
    segments: &[BoundSegment],
    idx: usize,
    endpoints: (Slot, Slot),
    anchors: &[BoundValueAnchor],
) -> bool {
    if anchors.is_empty() {
        return false;
    }
    let seg = &segments[idx];
    let [BoundWriteClause::Create(create)] = seg.writes.as_slice() else {
        return false;
    };
    let [path] = create.patterns.as_slice() else {
        return false;
    };
    let [(edge, end_node)] = path.steps.as_slice() else {
        return false;
    };
    let (NodeBinding::Reused(start), NodeBinding::Reused(end)) =
        (&path.start.binding, &end_node.binding)
    else {
        return false;
    };
    if start == end
        || HashSet::from([*start, *end]) != HashSet::from([endpoints.0, endpoints.1])
        || matches!(edge.rel_type, BoundRelType::Any)
        || matches!(edge.direction, Direction::Either)
    {
        return false;
    }

    let edges: Vec<_> = seg
        .pattern
        .edges
        .iter()
        .map(|edge| (edge.from, edge.to))
        .collect();
    let components = pattern_components(
        seg.pattern
            .nodes
            .iter()
            .map(|node| node.slot)
            .chain([endpoints.0, endpoints.1]),
        &edges,
    );
    if components.len() != 2 {
        return false;
    }
    let Some(left) = components
        .iter()
        .position(|component| component.contains(&endpoints.0))
    else {
        return false;
    };
    let Some(right) = components
        .iter()
        .position(|component| component.contains(&endpoints.1))
    else {
        return false;
    };
    if left == right {
        return false;
    }

    let has_correlated = |component: &[Slot]| {
        anchors
            .iter()
            .any(|anchor| component.contains(&anchor.target_slot))
    };
    let statement_resolved = |component: &[Slot], endpoint: Slot| {
        component
            .iter()
            .copied()
            .any(|slot| slot_established_as_anchor(seg, slot))
            || (seg.carried.contains(&endpoint)
                && !seg.pattern.nodes.iter().any(|node| node.slot == endpoint)
                && cross_with_origin(segments, idx, endpoint).is_some())
    };
    let left_correlated = has_correlated(&components[left]);
    let right_correlated = has_correlated(&components[right]);
    left_correlated != right_correlated
        && (left_correlated || statement_resolved(&components[left], endpoints.0))
        && (right_correlated || statement_resolved(&components[right], endpoints.1))
}

/// Plain BFS connected-components over an explicit node/edge list -- the identical shape
/// `bind.rs::compute_components` already uses for the same purpose (a generic graph BFS, not a
/// duplicated *decision*; `bind.rs`'s own helper is private and operates on `Binder`-internal state
/// this module cannot reach).
fn pattern_components(nodes: impl Iterator<Item = Slot>, edges: &[(Slot, Slot)]) -> Vec<Vec<Slot>> {
    let mut adjacency: HashMap<Slot, Vec<Slot>> = HashMap::new();
    let node_list: Vec<Slot> = nodes.collect();
    for &n in &node_list {
        adjacency.entry(n).or_default();
    }
    for &(from, to) in edges {
        adjacency.entry(from).or_default().push(to);
        adjacency.entry(to).or_default().push(from);
    }
    let mut visited: HashSet<Slot> = HashSet::new();
    let mut components = Vec::new();
    for &start in &node_list {
        if visited.contains(&start) {
            continue;
        }
        let mut members = Vec::new();
        let mut stack = vec![start];
        visited.insert(start);
        while let Some(slot) = stack.pop() {
            members.push(slot);
            for &next in adjacency.get(&slot).into_iter().flatten() {
                if visited.insert(next) {
                    stack.push(next);
                }
            }
        }
        components.push(members);
    }
    components
}

/// Combines every `MATCH` clause's own `WHERE` in this part (if any) into one `AND`-conjunction —
/// the naive, pre-pushdown shape; `crate::optimize::push_down_filters` is what splits this back
/// apart and relocates what it can.
fn combine_match_where(seg: &BoundSegment) -> Option<Expr> {
    let wheres: Vec<_> = seg
        .matches
        .iter()
        .filter_map(|m| m.where_clause.clone())
        .map(|e| (e, 1))
        .collect();
    (!wheres.is_empty()).then(|| balanced_chain(BinaryOp::And, wheres).0)
}

fn wrap_write(input: LogicalPlan, write: &BoundWriteClause) -> LogicalPlan {
    match write {
        BoundWriteClause::Create(c) => LogicalPlan::Create {
            input: Box::new(input),
            clause: c.clone(),
        },
        BoundWriteClause::Set(s) => LogicalPlan::SetProp {
            input: Box::new(input),
            clause: s.clone(),
        },
        BoundWriteClause::Remove(r) => LogicalPlan::Remove {
            input: Box::new(input),
            clause: r.clone(),
        },
        BoundWriteClause::Delete(d) => LogicalPlan::Delete {
            input: Box::new(input),
            clause: d.clone(),
        },
    }
}

pub(crate) fn expr_contains_aggregate(expr: &Expr) -> bool {
    first_aggregate(expr).is_some()
}

/// The span of the leftmost aggregate call in `expr`, or `None` if it calls none.
pub(crate) fn first_aggregate(expr: &Expr) -> Option<Span> {
    match &expr.kind {
        ExprKind::Literal(_)
        | ExprKind::Parameter(_)
        | ExprKind::Variable(_)
        | ExprKind::Wildcard => None,
        ExprKind::PropertyAccess(base, _) => first_aggregate(base),
        ExprKind::LabelTest(base, _) => first_aggregate(base),
        ExprKind::ListLiteral(items) => items.iter().find_map(first_aggregate),
        ExprKind::FunctionCall { name, args } => {
            if AGGREGATE_FUNCTIONS.contains(&name.as_str()) {
                Some(expr.span)
            } else {
                args.iter().find_map(first_aggregate)
            }
        }
        ExprKind::Unary { expr, .. } => first_aggregate(expr),
        ExprKind::Binary { lhs, rhs, .. } => first_aggregate(lhs).or_else(|| first_aggregate(rhs)),
        ExprKind::IsNull { expr, .. } => first_aggregate(expr),
        ExprKind::InList { expr, list } => first_aggregate(expr).or_else(|| first_aggregate(list)),
        ExprKind::Case {
            operand,
            branches,
            otherwise,
        } => case_parts(operand, branches, otherwise).find_map(first_aggregate),
    }
}

/// `Projection`/`Aggregate` -> `OrderBy` -> `Skip` -> `Limit` -> `WITH`'s own `WHERE` — matching
/// the grammar's own structure (`Where` sits *outside* `ProjectionBody` in `WithClause`, applied to
/// whatever the (already ordered/windowed) projection produced), confirmed against a concrete
/// user-checked example rather than assumed: with ages `{40, 20, 35}`, `WITH a ORDER BY a.age
/// LIMIT 2 WHERE a.age > 30 RETURN a` orders to `[20, 35, 40]`, takes the first two (`[20, 35]`),
/// *then* filters `> 30`, yielding `{35}` — not `{35, 40}` (what filtering before windowing would
/// give). This is also compositionally clean: `WITH ... ORDER BY o SKIP s LIMIT l WHERE p` behaves
/// exactly like two segments, `WITH ... ORDER BY o SKIP s LIMIT l WITH ... WHERE p`, with no
/// special-casing needed.
fn wrap_projection_tail(mut base: LogicalPlan, proj: &BoundProjection) -> LogicalPlan {
    let contains_aggregate = proj.items.iter().any(|i| expr_contains_aggregate(&i.expr));
    if contains_aggregate {
        let items = proj
            .items
            .iter()
            .map(|i| AggregateItem {
                expr: i.expr.clone(),
                alias: i.alias.clone(),
                written: i.written.clone(),
                is_aggregate: expr_contains_aggregate(&i.expr),
                span: i.span,
            })
            .collect();
        base = LogicalPlan::Aggregate {
            input: Box::new(base),
            items,
            distinct: proj.distinct,
            span: proj.span,
        };
    } else {
        base = LogicalPlan::Projection {
            input: Box::new(base),
            items: proj.items.clone(),
            distinct: proj.distinct,
            span: proj.span,
        };
    }
    if !proj.order_by.is_empty() {
        base = LogicalPlan::OrderBy {
            input: Box::new(base),
            items: proj.order_by.clone(),
            span: proj.span,
        };
    }
    if let Some(skip) = &proj.skip {
        base = LogicalPlan::Skip {
            input: Box::new(base),
            expr: skip.clone(),
            span: skip.span,
        };
    }
    if let Some(limit) = &proj.limit {
        base = LogicalPlan::Limit {
            input: Box::new(base),
            expr: limit.clone(),
            span: limit.span,
        };
    }
    if let Some(where_clause) = &proj.where_clause {
        base = LogicalPlan::Selection {
            input: Box::new(base),
            predicate: where_clause.clone(),
            span: where_clause.span,
        };
    }
    base
}

fn value_anchor_source_slot(anchor: &BoundValueAnchor) -> Slot {
    source_slot(&anchor.source)
}

fn source_slot(source: &BoundValueAnchorSource) -> Slot {
    match source {
        BoundValueAnchorSource::OtherSlot(slot)
        | BoundValueAnchorSource::OtherField { slot, .. }
        | BoundValueAnchorSource::NodeProperty { slot, .. } => *slot,
    }
}

/// The pairs for the first node anchored on a property name that no node has yet, which therefore
/// no index covers. Empty when an index would not serve the statement either: a segment's own
/// `UNWIND` drives a seek only by values from its own slot.
fn unknown_anchor_properties(
    pattern: &BoundPatternGraph,
    admission: &IndependentAnchorAdmission,
    unwound: Option<Slot>,
) -> Vec<(BoundLabel, BoundPropKey)> {
    let elsewhere = admission
        .unknown_properties
        .iter()
        .any(|(_, _, source)| unwound.is_some_and(|slot| source_slot(source) != slot));
    if !admission.value_anchors.is_empty() || elsewhere {
        return Vec::new();
    }
    let pairs_of = |slot: Slot| -> Vec<_> {
        admission
            .unknown_properties
            .iter()
            .filter(|(target, _, _)| *target == slot)
            .flat_map(|(_, name, _)| {
                pattern
                    .nodes
                    .iter()
                    .filter(move |node| node.slot == slot)
                    .flat_map(|node| node.labels.iter())
                    .map(move |label| (label.clone(), BoundPropKey::Unknown(name.clone())))
            })
            .collect()
    };
    admission
        .unknown_properties
        .iter()
        .map(|(slot, _, _)| pairs_of(*slot))
        .find(|pairs| !pairs.is_empty())
        .unwrap_or_default()
}

fn lower_segment(segments: &[BoundSegment], idx: usize) -> LogicalPlan {
    let seg = &segments[idx];
    // Core-P6B sub-slice 4a: this segment/part's own opening generator, if any, threaded in
    // *alongside* whatever leaf construction follows (via `PatternGraphPlan::driving`/
    // `LogicalPlan::Unsupported::driving`) rather than wrapping it from outside -- see
    // `LogicalPlan::ApplyUnwind`'s own doc for why. `child` is `None` exactly when `idx == 0`: the
    // query's absolute first segment/part has no upstream row stream at all to represent.
    let driving = seg.unwind.as_ref().map(|unwind| {
        Box::new(LogicalPlan::ApplyUnwind {
            source: unwind.source.clone(),
            slot: unwind.slot,
            child: if idx == 0 {
                None
            } else {
                Some(Box::new(LogicalPlan::PatternScan(
                    PatternGraphPlan::default(),
                )))
            },
            span: unwind.span,
        })
    });
    let mut base = match seg.pattern.unsupported_independent_anchor.as_ref() {
        Some(admission) => match classify_uncorrelated_literal_bridge(segments, idx) {
            Some((driving_slot, applied_slot)) => LogicalPlan::ApplySeek {
                graph: lower_pattern_graph(&seg.pattern),
                driving_slot,
                applied_slot,
                value_anchors: Vec::new(),
                span: admission.span,
            },
            None => {
                // A pure R23 component can be driven by this segment's own UNWIND: its structured
                // generator is retained in `graph.driving` below and physical lowering uses it as
                // the innermost child of the correlated seek. An R26/bridge interaction remains
                // outside this producer-sized composition surface.
                let correlated = !admission.value_anchors.is_empty()
                    && match admission.bridge {
                        None => match seg.unwind.as_ref() {
                            None => true,
                            Some(unwind) => admission
                                .value_anchors
                                .iter()
                                .all(|anchor| value_anchor_source_slot(anchor) == unwind.slot),
                        },
                        Some(endpoints) => match seg.unwind.as_ref() {
                            Some(unwind) => {
                                value_anchors_cover_bridge(
                                    &seg.pattern,
                                    endpoints,
                                    &admission.value_anchors,
                                ) && admission
                                    .value_anchors
                                    .iter()
                                    .all(|anchor| value_anchor_source_slot(anchor) == unwind.slot)
                            }
                            None => {
                                value_anchors_cover_bridge(
                                    &seg.pattern,
                                    endpoints,
                                    &admission.value_anchors,
                                ) || mixed_bridge_is_executable(
                                    segments,
                                    idx,
                                    endpoints,
                                    &admission.value_anchors,
                                )
                            }
                        },
                    };
                if correlated {
                    let mut value_anchors = admission.value_anchors.clone();
                    if let Some(endpoints) = admission.bridge {
                        order_value_anchors_for_bridge(&seg.pattern, endpoints, &mut value_anchors);
                    }
                    let first = &value_anchors[0];
                    let driving_slot = value_anchor_source_slot(first);
                    let mut graph = lower_pattern_graph(&seg.pattern);
                    graph.driving = driving;
                    LogicalPlan::ApplySeek {
                        graph,
                        driving_slot,
                        applied_slot: first.target_slot,
                        value_anchors,
                        span: admission.span,
                    }
                } else {
                    LogicalPlan::Unsupported {
                        reason: INDEPENDENT_ANCHOR_UNSUPPORTED,
                        unindexed: unknown_anchor_properties(
                            &seg.pattern,
                            admission,
                            seg.unwind.as_ref().map(|unwind| unwind.slot),
                        ),
                        driving,
                        span: admission.span,
                    }
                }
            }
        },
        None => {
            let mut graph = lower_pattern_graph(&seg.pattern);
            graph.driving = driving;
            LogicalPlan::PatternScan(graph)
        }
    };
    if let Some(predicate) = combine_match_where(seg) {
        base = LogicalPlan::Selection {
            input: Box::new(base),
            span: predicate.span,
            predicate,
        };
    }
    for write in &seg.writes {
        base = wrap_write(base, write);
    }
    if let Some(proj) = &seg.projection {
        base = wrap_projection_tail(base, proj);
    }
    base
}

/// Pass 3 promotes an axis-A bridge only when each of its two endpoint components has at least one
/// exact correlated anchor fact. Component membership comes from the already-bound match graph; this
/// is execution classification, not a second admission test.
fn value_anchors_cover_bridge(
    graph: &BoundPatternGraph,
    endpoints: (Slot, Slot),
    anchors: &[BoundValueAnchor],
) -> bool {
    let connected_to = |start: Slot| {
        let mut seen = HashSet::from([start]);
        let mut stack = vec![start];
        while let Some(slot) = stack.pop() {
            for edge in &graph.edges {
                let other = if edge.from == slot {
                    Some(edge.to)
                } else if edge.to == slot {
                    Some(edge.from)
                } else {
                    None
                };
                if let Some(other) = other {
                    if seen.insert(other) {
                        stack.push(other);
                    }
                }
            }
        }
        seen
    };
    let left = connected_to(endpoints.0);
    let right = connected_to(endpoints.1);
    left.is_disjoint(&right)
        && anchors
            .iter()
            .any(|anchor| left.contains(&anchor.target_slot))
        && anchors
            .iter()
            .any(|anchor| right.contains(&anchor.target_slot))
}

/// Put bridge facts in the binder-authored endpoint order. The optimizer uses the first fact owned
/// by each graph component as that component's stable ordering key, while retaining fact order
/// within each endpoint component for occurrence ranking.
fn order_value_anchors_for_bridge(
    graph: &BoundPatternGraph,
    endpoints: (Slot, Slot),
    anchors: &mut [BoundValueAnchor],
) {
    let connected_to = |start: Slot| {
        let mut seen = HashSet::from([start]);
        let mut stack = vec![start];
        while let Some(slot) = stack.pop() {
            for edge in &graph.edges {
                let other = if edge.from == slot {
                    Some(edge.to)
                } else if edge.to == slot {
                    Some(edge.from)
                } else {
                    None
                };
                if let Some(other) = other {
                    if seen.insert(other) {
                        stack.push(other);
                    }
                }
            }
        }
        seen
    };
    let left = connected_to(endpoints.0);
    let right = connected_to(endpoints.1);
    anchors.sort_by_key(|anchor| {
        if left.contains(&anchor.target_slot) {
            0
        } else if right.contains(&anchor.target_slot) {
            1
        } else {
            2
        }
    });
}

#[cfg(test)]
mod applyseek_classifier_tests {
    use super::*;
    use crate::bind::{
        BoundCreateEdge, BoundCreateNode, BoundCreatePath, BoundMatchClause,
        IndependentAnchorAdmission,
    };
    use std::collections::{BTreeMap, BTreeSet};

    fn lit(v: i64) -> Expr {
        Expr {
            kind: ExprKind::Literal(grax_core::Value::Int(v)),
            span: Span::new(0, 0),
        }
    }

    fn bound_node(slot: Slot, props: Vec<(BoundPropKey, Expr)>) -> BoundNode {
        BoundNode {
            slot,
            labels: vec![],
            props,
            span: Span::new(0, 0),
        }
    }

    fn eligible_create(driving: Slot, applied: Slot) -> BoundWriteClause {
        BoundWriteClause::Create(BoundCreateClause {
            patterns: vec![BoundCreatePath {
                start: BoundCreateNode {
                    binding: NodeBinding::Reused(driving),
                    labels: vec![],
                    props: vec![],
                    span: Span::new(0, 0),
                },
                steps: vec![(
                    BoundCreateEdge {
                        slot: None,
                        rel_type: BoundRelType::Unknown("R".to_string()),
                        direction: Direction::Outgoing,
                        props: vec![],
                        span: Span::new(0, 0),
                    },
                    BoundCreateNode {
                        binding: NodeBinding::Reused(applied),
                        labels: vec![],
                        props: vec![],
                        span: Span::new(0, 0),
                    },
                )],
                span: Span::new(0, 0),
            }],
            span: Span::new(0, 0),
        })
    }

    fn marker() -> IndependentAnchorAdmission {
        IndependentAnchorAdmission {
            span: Span::new(0, 0),
            bridge: None,
            value_anchors: Vec::new(),
            unknown_properties: Vec::new(),
        }
    }

    /// Bind-unreachable via real Cypher: any unexcluded third raw component always trips
    /// `BindError::PatternNotConnected` before `unsupported_independent_anchor` is ever set (see
    /// `phase6b_slice1.rs`'s `same_part_third_component_trips_ceiling`) -- the only way an admitted
    /// segment can carry a genuinely third, unrelated raw component is through a cross-`WITH`
    /// exclusion, and `same_part_bridge`'s own nonempty-`seg.carried` guard now independently
    /// forecloses that case for the same-part branch this fixture exercises. This directly
    /// constructs the `BoundSegment` to prove the classifier's own component-count guard holds
    /// regardless of whether `bind.rs` can currently reach this shape.
    #[test]
    fn three_raw_components_reject_even_when_every_other_criterion_holds() {
        let d = Slot(0);
        let a = Slot(1);
        let b = Slot(2);
        let key = BoundPropKey::Unknown("key".to_string());
        let seg = BoundSegment {
            unwind: None,
            matches: vec![BoundMatchClause {
                where_clause: None,
                span: Span::new(0, 0),
            }],
            pattern: BoundPatternGraph {
                nodes: vec![
                    bound_node(d, vec![(key.clone(), lit(3))]),
                    bound_node(a, vec![(key.clone(), lit(1))]),
                    bound_node(b, vec![(key.clone(), lit(2))]),
                ],
                edges: vec![],
                unsupported_independent_anchor: Some(marker()),
            },
            writes: vec![eligible_create(a, b)],
            projection: None,
            scope: BTreeMap::new(),
            carried: BTreeSet::new(),
            span: Span::new(0, 0),
        };
        assert_eq!(
            classify_uncorrelated_literal_bridge(std::slice::from_ref(&seg), 0),
            None
        );
    }

    /// Every other criterion holds for this same fixture minus `d` -- confirms the fixture-building
    /// helpers themselves are sound (the rejection above is really about the third component, not an
    /// unrelated mistake in the hand-built fixture).
    #[test]
    fn the_same_two_components_without_the_third_are_eligible() {
        let a = Slot(1);
        let b = Slot(2);
        let key = BoundPropKey::Unknown("key".to_string());
        let seg = BoundSegment {
            unwind: None,
            matches: vec![BoundMatchClause {
                where_clause: None,
                span: Span::new(0, 0),
            }],
            pattern: BoundPatternGraph {
                nodes: vec![
                    bound_node(a, vec![(key.clone(), lit(1))]),
                    bound_node(b, vec![(key.clone(), lit(2))]),
                ],
                edges: vec![],
                unsupported_independent_anchor: Some(marker()),
            },
            writes: vec![eligible_create(a, b)],
            projection: None,
            scope: BTreeMap::new(),
            carried: BTreeSet::new(),
            span: Span::new(0, 0),
        };
        assert_eq!(
            classify_uncorrelated_literal_bridge(std::slice::from_ref(&seg), 0),
            Some((a, b))
        );
    }

    /// A carried-free pure-`WITH`-pass-through segment, matching `slot`'s own `carried` set to
    /// exactly `{slot}` and contributing no local pattern of its own -- the shape `cross_with_origin`
    /// must walk straight through on its way to an earlier origin.
    fn pass_through_segment(slot: Slot) -> BoundSegment {
        BoundSegment {
            unwind: None,
            matches: vec![],
            pattern: BoundPatternGraph {
                nodes: vec![],
                edges: vec![],
                unsupported_independent_anchor: None,
            },
            writes: vec![],
            projection: None,
            scope: BTreeMap::new(),
            carried: BTreeSet::from([slot]),
            span: Span::new(0, 0),
        }
    }

    /// Round-1 Story 2 review correction: `cross_with_origin` must not require the driving anchor's
    /// own `MATCH` to sit in the *immediately* preceding segment -- it walks backward through any
    /// number of pure pass-through parts. Three segments: `a`'s own literal `MATCH`, a bare
    /// pass-through `WITH a`, then the `b`-matching, `CREATE`-owning part.
    #[test]
    fn cross_with_origin_walks_back_through_a_pure_pass_through_segment() {
        let a = Slot(0);
        let b = Slot(1);
        let key = BoundPropKey::Unknown("key".to_string());
        let origin = BoundSegment {
            unwind: None,
            matches: vec![BoundMatchClause {
                where_clause: None,
                span: Span::new(0, 0),
            }],
            pattern: BoundPatternGraph {
                nodes: vec![bound_node(a, vec![(key.clone(), lit(1))])],
                edges: vec![],
                unsupported_independent_anchor: None,
            },
            writes: vec![],
            projection: None,
            scope: BTreeMap::new(),
            carried: BTreeSet::new(),
            span: Span::new(0, 0),
        };
        let pass_through = pass_through_segment(a);
        let bridge = BoundSegment {
            unwind: None,
            matches: vec![BoundMatchClause {
                where_clause: None,
                span: Span::new(0, 0),
            }],
            pattern: BoundPatternGraph {
                nodes: vec![bound_node(b, vec![(key.clone(), lit(2))])],
                edges: vec![],
                unsupported_independent_anchor: Some(marker()),
            },
            writes: vec![eligible_create(a, b)],
            projection: None,
            scope: BTreeMap::new(),
            carried: BTreeSet::from([a]),
            span: Span::new(0, 0),
        };
        let segments = [origin, pass_through, bridge];
        assert_eq!(
            classify_uncorrelated_literal_bridge(&segments, 2),
            Some((a, b))
        );
    }

    /// The walk-back's own guard: an intervening part with a *real* local pattern of its own (not a
    /// pure pass-through) breaks the chain, even though `same_part_bridge`/`local_only_endpoint`'s
    /// other criteria would all otherwise hold. Bind-unreachable via real Cypher for an eligible
    /// bridge (ADR-082 clause 4's own direct-upstream-exclusion mechanism only excludes a component
    /// when the bridge's own anchor value directly *reads* that component's property -- which would
    /// make the anchor a correlated property read and already fail `slot_established_as_anchor`'s own
    /// eligibility check by a different route, exactly like
    /// `three_raw_components_reject_even_when_every_other_criterion_holds` above), so this directly
    /// constructs the segments to prove the guard regardless.
    #[test]
    fn cross_with_origin_rejects_when_an_intervening_part_has_its_own_local_pattern() {
        let a = Slot(0);
        let x = Slot(1);
        let b = Slot(2);
        let key = BoundPropKey::Unknown("key".to_string());
        let origin = BoundSegment {
            unwind: None,
            matches: vec![BoundMatchClause {
                where_clause: None,
                span: Span::new(0, 0),
            }],
            pattern: BoundPatternGraph {
                nodes: vec![bound_node(a, vec![(key.clone(), lit(1))])],
                edges: vec![],
                unsupported_independent_anchor: None,
            },
            writes: vec![],
            projection: None,
            scope: BTreeMap::new(),
            carried: BTreeSet::new(),
            span: Span::new(0, 0),
        };
        // Not a pure pass-through: `x` is a real local node matched in this middle part.
        let intervening = BoundSegment {
            unwind: None,
            matches: vec![BoundMatchClause {
                where_clause: None,
                span: Span::new(0, 0),
            }],
            pattern: BoundPatternGraph {
                nodes: vec![bound_node(x, vec![(key.clone(), lit(9))])],
                edges: vec![],
                unsupported_independent_anchor: None,
            },
            writes: vec![],
            projection: None,
            scope: BTreeMap::new(),
            carried: BTreeSet::from([a]),
            span: Span::new(0, 0),
        };
        let bridge = BoundSegment {
            unwind: None,
            matches: vec![BoundMatchClause {
                where_clause: None,
                span: Span::new(0, 0),
            }],
            pattern: BoundPatternGraph {
                nodes: vec![bound_node(b, vec![(key.clone(), lit(2))])],
                edges: vec![],
                unsupported_independent_anchor: Some(marker()),
            },
            writes: vec![eligible_create(a, b)],
            projection: None,
            scope: BTreeMap::new(),
            carried: BTreeSet::from([a, x]),
            span: Span::new(0, 0),
        };
        let segments = [origin, intervening, bridge];
        assert_eq!(classify_uncorrelated_literal_bridge(&segments, 2), None);
    }

    /// Round-2 Story 2 review finding: `a`'s true origin (segment 0) is parameter-anchored (never
    /// literal), then re-matched one hop later with an inline literal (`tag: 10`) while still carried
    /// -- `cross_with_origin` must not accept the re-match's own part as the origin (it is a residual
    /// check on the already-bound value, not a fresh literal seek).
    #[test]
    fn cross_with_origin_rejects_a_re_match_of_an_already_carried_slot() {
        let a = Slot(0);
        let b = Slot(1);
        let key = BoundPropKey::Unknown("key".to_string());
        let tag = BoundPropKey::Unknown("tag".to_string());
        let origin = BoundSegment {
            unwind: None,
            matches: vec![BoundMatchClause {
                where_clause: None,
                span: Span::new(0, 0),
            }],
            pattern: BoundPatternGraph {
                nodes: vec![BoundNode {
                    slot: a,
                    labels: vec![],
                    props: vec![(
                        key.clone(),
                        Expr {
                            kind: ExprKind::Parameter("x".to_string()),
                            span: Span::new(0, 0),
                        },
                    )],
                    span: Span::new(0, 0),
                }],
                edges: vec![],
                unsupported_independent_anchor: None,
            },
            writes: vec![],
            projection: None,
            scope: BTreeMap::new(),
            carried: BTreeSet::new(),
            span: Span::new(0, 0),
        };
        // Re-matches `a` (still carried from `origin`) with its own inline literal.
        let re_match = BoundSegment {
            unwind: None,
            matches: vec![BoundMatchClause {
                where_clause: None,
                span: Span::new(0, 0),
            }],
            pattern: BoundPatternGraph {
                nodes: vec![bound_node(a, vec![(tag.clone(), lit(10))])],
                edges: vec![],
                unsupported_independent_anchor: None,
            },
            writes: vec![],
            projection: None,
            scope: BTreeMap::new(),
            carried: BTreeSet::from([a]),
            span: Span::new(0, 0),
        };
        let bridge = BoundSegment {
            unwind: None,
            matches: vec![BoundMatchClause {
                where_clause: None,
                span: Span::new(0, 0),
            }],
            pattern: BoundPatternGraph {
                nodes: vec![bound_node(b, vec![(key.clone(), lit(2))])],
                edges: vec![],
                unsupported_independent_anchor: Some(marker()),
            },
            writes: vec![eligible_create(a, b)],
            projection: None,
            scope: BTreeMap::new(),
            carried: BTreeSet::from([a]),
            span: Span::new(0, 0),
        };
        let segments = [origin, re_match, bridge];
        assert_eq!(classify_uncorrelated_literal_bridge(&segments, 2), None);
    }

    /// Round-2 Story 2 review finding: a trailing `WITH ... WHERE ...` attaches its `WHERE` to
    /// `BoundSegment::projection`, never to a `BoundMatchClause` -- the walk-back's own `WHERE` guard
    /// must reject a pass-through part whose *projection* filters, not only one whose match clause
    /// does.
    #[test]
    fn cross_with_origin_rejects_a_pass_through_with_a_projection_where() {
        let a = Slot(0);
        let b = Slot(1);
        let key = BoundPropKey::Unknown("key".to_string());
        let origin = BoundSegment {
            unwind: None,
            matches: vec![BoundMatchClause {
                where_clause: None,
                span: Span::new(0, 0),
            }],
            pattern: BoundPatternGraph {
                nodes: vec![bound_node(a, vec![(key.clone(), lit(1))])],
                edges: vec![],
                unsupported_independent_anchor: None,
            },
            writes: vec![],
            projection: None,
            scope: BTreeMap::new(),
            carried: BTreeSet::new(),
            span: Span::new(0, 0),
        };
        // A pure pass-through by pattern shape, but its own trailing `WITH ... WHERE ...` filters
        // which `a` rows are actually carried forward.
        let filtering_pass_through = BoundSegment {
            unwind: None,
            matches: vec![],
            pattern: BoundPatternGraph {
                nodes: vec![],
                edges: vec![],
                unsupported_independent_anchor: None,
            },
            writes: vec![],
            projection: Some(BoundProjection {
                distinct: false,
                items: vec![],
                order_by: vec![],
                skip: None,
                limit: None,
                where_clause: Some(Expr {
                    kind: ExprKind::Literal(grax_core::Value::Bool(true)),
                    span: Span::new(0, 0),
                }),
                introduces: vec![],
                span: Span::new(0, 0),
            }),
            scope: BTreeMap::new(),
            carried: BTreeSet::from([a]),
            span: Span::new(0, 0),
        };
        let bridge = BoundSegment {
            unwind: None,
            matches: vec![BoundMatchClause {
                where_clause: None,
                span: Span::new(0, 0),
            }],
            pattern: BoundPatternGraph {
                nodes: vec![bound_node(b, vec![(key.clone(), lit(2))])],
                edges: vec![],
                unsupported_independent_anchor: Some(marker()),
            },
            writes: vec![eligible_create(a, b)],
            projection: None,
            scope: BTreeMap::new(),
            carried: BTreeSet::from([a]),
            span: Span::new(0, 0),
        };
        let segments = [origin, filtering_pass_through, bridge];
        assert_eq!(classify_uncorrelated_literal_bridge(&segments, 2), None);
    }
}
