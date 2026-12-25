//! Slice 6: the binder. Turns a [`crate::ParsedStatement`] into a
//! [`BoundParsedStatement`]: every variable reference resolved to a stable [`Slot`],
//! every label/rel-type/prop-key name in a graph *pattern* position resolved via
//! [`Catalog`] (unknown names there are not errors — see
//! [`BoundPatternGraph::has_unknown_name`]), every query segment's `MATCH`-derived
//! pattern checked for connectivity against its carried scope (ADR-066).
//!
//! **What this slice deliberately does NOT do**, so later slices' scope is clear:
//! - **No `Expand`/`ExpandInto` decision.** [`BoundPatternGraph`] records nodes/edges and which
//!   variables repeat/cycle back, nothing else — that classification is the physical planner's job,
//!   made *after* seed selection (slices 9-11), not baked in here.
//! - **No expression rewriting.** [`crate::Expr`] trees (`WHERE`, `RETURN`/`WITH` projections,
//!   `SET`'s values, `DELETE`'s targets) are walked only to check that every [`crate::ExprKind::Variable`]
//!   resolves and every [`crate::ExprKind::FunctionCall`] names a real v1 function — the trees
//!   themselves are copied through unchanged. In particular, `.key`/`:Label` occurring *inside* an
//!   expression (as opposed to directly inside a [`crate::pattern::NodePattern`]/
//!   [`crate::pattern::RelPattern`]) is **not** resolved via [`Catalog`] here — the evaluator
//!   (slice 13) needs a `Catalog` lookup at execution time anyway to index into a snapshot's
//!   interned property map, so resolving it twice (once here, speculatively, and again there) would
//!   be pure waste with no present consumer.
//! - **No "unknown parameter" check.** A `$name` is a name like any undefined
//!   variable or function, but binding is a function of `(AST, catalog)` — no parameter *values* —
//!   so there is nothing to check a `$name` against yet; that's an execution-time (slice 13) concern
//!   once an actual parameter map exists.
//! - **No nested-aggregate / grouping-key validation.** Recognizing that `count`/`collect`/`sum`/
//!   `avg`/`min`/`max` are valid v1 *names* is this slice's job (the same "genuinely malformed
//!   input" check as an unknown scalar function); their aggregation *semantics* (spec-pinned edge
//!   cases, implicit grouping, nesting rules) are slice 14's.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};

use grax_core::{Diagnostic, DiagnosticIdentity, DiagnosticSpan, LabelId, PropKeyId, RelTypeId};
use grax_storage::{Catalog, StorageError};

use crate::ast::{BinaryOp, Expr, ExprKind};
use crate::logical::first_aggregate;
use crate::optimize::collect_variable_names;
use crate::pattern::{Direction, NodePattern, PatternPath, RelPattern, VarLength};
use crate::span::Span;
use crate::statement::{
    CreateClause, CreateIndexStatement, DeleteClause, DropIndexStatement, MatchClause, OrderItem,
    Query, RemoveClause, RemoveItem, ReturnClause, ReturnItem, Segment, SetClause, SetItem,
    Statement, StatementModifier, UnwindClause, WithClause, WriteClause,
};
use crate::ParsedStatement;

/// The six scalar functions the v1 expression grammar allows (`ast.rs`'s own doc, restated here
/// as the binder's authoritative allow-list).
const SCALAR_FUNCTIONS: &[&str] = &["id", "labels", "type", "keys", "properties", "coalesce"];
/// The six aggregate functions (ADR-035).
const AGGREGATE_FUNCTIONS: &[&str] = &["count", "collect", "sum", "avg", "min", "max"];

/// A stable per-query identity for one bound variable. Assigned fresh, in first-introduction
/// order, by `Binder::fresh_slot` — **not** interned or reused by name across a `WITH` boundary
/// except by the deliberate rename/pass-through rule in `Binder::bind_with_clause` (`WITH a AS b`
/// and bare `WITH a` both carry `a`'s *original* slot forward; `WITH a.x AS a` allocates a *new*
/// slot for the shadowing `a`, since it's a different binding that merely reuses the surface name).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Slot(pub usize);

/// A resolved (or not-yet-interned) label name. `Unknown` is not an error — see
/// [`BoundPatternGraph::has_unknown_name`].
#[derive(Clone, Debug)]
pub enum BoundLabel {
    Known(LabelId),
    Unknown(String),
}

/// A resolved (or not-yet-interned) relationship-type name. `Any` means no `:TYPE` was written at
/// all (matches every type) — kept distinct from `Unknown` (a `:TYPE` *was* written but the
/// catalog has no such name yet) since only the latter counts toward
/// [`BoundPatternGraph::has_unknown_name`].
#[derive(Clone, Debug)]
pub enum BoundRelType {
    Any,
    Known(RelTypeId),
    Unknown(String),
}

/// A resolved (or not-yet-interned) property-key name, for keys written directly inside a pattern's
/// `{key: expr, …}` map — see this module's doc for why a `.key` expression elsewhere is not
/// resolved here.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BoundPropKey {
    Known(PropKeyId),
    Unknown(String),
}

/// The exact carried-row source accepted by ADR-082's value-anchor clause. The binder resolves the
/// source variable to a slot once; later planning/execution must consume this fact rather than
/// repeating name resolution or broadening the admitted expression grammar.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BoundValueAnchorSource {
    OtherSlot(Slot),
    OtherField { slot: Slot, field: String },
    NodeProperty { slot: Slot, property: BoundPropKey },
}

/// One executable value-anchor equality retained by the binder. `target_property` is necessarily
/// catalog-known: an unknown target may still justify syntactic ADR-082 admission, but cannot be an
/// index candidate and therefore never appears as a partially populated fact here.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BoundValueAnchor {
    pub target_slot: Slot,
    pub target_property: PropKeyId,
    pub source: BoundValueAnchorSource,
    pub span: Span,
}

/// Complete binder handoff for an ADR-082-admitted otherwise-disconnected pattern. `bridge` retains
/// the qualifying CREATE's two reused endpoint slots in source order; axis-B-only admissions have
/// no bridge. `value_anchors` may be empty for an uncorrelated bridge or for an admitted equality
/// whose target property is not catalog-known, but every element present is executable and complete.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IndependentAnchorAdmission {
    pub span: Span,
    pub bridge: Option<(Slot, Slot)>,
    pub value_anchors: Vec<BoundValueAnchor>,
}

/// A bind-time failure. Like [`crate::ParseError`], always span-tracked. Does not derive
/// `Clone`/`PartialEq` — [`StorageError`] (wrapped in [`BindError::Storage`]) doesn't either.
#[derive(Debug, thiserror::Error)]
pub enum BindError {
    #[error("undefined variable '{name}' at {span}")]
    UndefinedVariable { name: String, span: Span },
    #[error("unknown function '{name}' at {span}")]
    UnknownFunction { name: String, span: Span },
    #[error("'*' is only valid as count's argument, at {span}")]
    WildcardOnlyValidForCount { span: Span },
    /// An aggregate call where there is nothing for it to range over: `WHERE`, a property map,
    /// `SET`, `DELETE`, `SKIP` or `LIMIT`. `place` names the construct and `span` is the
    /// aggregate call.
    #[error("aggregate function is not allowed in {place} at {span}")]
    AggregateNotAllowed { place: &'static str, span: Span },
    /// A variable in `SKIP` or `LIMIT`. Both are counts fixed before any row exists, so only
    /// literals, parameters and expressions over them have a value there. `place` names the
    /// clause and `span` is the variable.
    #[error("variable '{name}' is not allowed in {place} at {span}")]
    VariableNotAllowed {
        name: String,
        place: &'static str,
        span: Span,
    },
    /// ADR-066: a `MATCH`-derived pattern graph, within one query part, has more than one
    /// connected component (carried-free part) or a component touching no carried variable
    /// (carried part) — a disjoint-pattern join, rejected rather than silently executed as a
    /// cartesian product.
    #[error("pattern at {span} is not connected to the rest of its query part (ADR-066)")]
    PatternNotConnected { span: Span },
    /// A `WITH` item is neither a bare variable reference nor aliased (`AS name`) — nothing later
    /// in the query could ever refer to it, so it cannot become part of the next part's scope.
    #[error(
        "WITH item at {span} needs an alias (AS name) since it isn't a bare variable reference"
    )]
    WithItemNeedsAlias { span: Span },
    /// A name was reused somewhere reuse isn't valid: a relationship variable reused for a second
    /// relationship, a name switching between node/edge/value kind, two items in the same
    /// `WITH`/`RETURN` claiming the same alias, or a `CREATE` pattern re-specifying labels/props on
    /// a variable that's already bound (real Cypher's "variable already declared"). Reusing a
    /// **node** variable across multiple *node* positions is the one case this is NOT for — that's
    /// an ordinary cyclic/repeated-variable pattern, explicitly in scope (ADR-024).
    #[error("variable '{name}' is already bound and cannot be redeclared at {span}")]
    VariableAlreadyBound { name: String, span: Span },
    /// `CREATE (a)-[:R*1..3]->(b)` — a variable-length relationship cannot be materialized in one
    /// `CREATE` (there is no upper bound on how many edges that would mean creating). Purely
    /// syntactic at parse time (`crate::pattern`'s own doc); this is where that deferred check
    /// actually happens.
    #[error("variable-length relationships cannot be created at {span}")]
    VarLengthNotAllowedInCreate { span: Span },
    /// Core-P6B ADR-083: `UNWIND`'s source-expression shapes are a bare statement parameter or a
    /// `PropertyAccess` whose base is a bare `UNWIND`-origin `Variable`, as identified by
    /// `cap.a4.unwind.subset` and `cap.a4.plan_shape.unwind_generator`.
    /// The structural check covers every other shape -- including a bare variable alone, a deeper
    /// property chain, a list literal, or a computed alias that lost its origin -- without letting
    /// one hide inside a permitted sub-expression.
    #[error("unsupported UNWIND source expression at {span}")]
    UnsupportedUnwindSource { span: Span },
    /// A label test on a literal, a list or a variable-length relationship's variable, none of
    /// which can be a node or a relationship. Any other value is checked when the statement runs.
    #[error("a label test takes a node or a relationship, at {span}")]
    LabelTestOnNonEntity { span: Span },
    #[error(transparent)]
    Storage(#[from] StorageError),
}

impl BindError {
    /// Phase 5 Slice 05e3c: exhaustive, no wildcard. `Storage` delegates to its typed source's own
    /// classification rather than duplicating storage's mapping here.
    pub const fn code(&self) -> grax_core::ErrorCode {
        match self {
            BindError::UndefinedVariable { .. } => grax_core::ErrorCode::UndefinedVariable,
            BindError::UnknownFunction { .. } => grax_core::ErrorCode::UnknownFunction,
            BindError::WildcardOnlyValidForCount { .. } => grax_core::ErrorCode::InvalidQuery,
            BindError::AggregateNotAllowed { .. } => grax_core::ErrorCode::InvalidQuery,
            BindError::VariableNotAllowed { .. } => grax_core::ErrorCode::InvalidQuery,
            BindError::PatternNotConnected { .. } => grax_core::ErrorCode::UnsupportedStatement,
            BindError::WithItemNeedsAlias { .. } => grax_core::ErrorCode::InvalidQuery,
            BindError::VariableAlreadyBound { .. } => grax_core::ErrorCode::InvalidQuery,
            BindError::VarLengthNotAllowedInCreate { .. } => grax_core::ErrorCode::InvalidQuery,
            BindError::UnsupportedUnwindSource { .. } => grax_core::ErrorCode::UnsupportedStatement,
            BindError::LabelTestOnNonEntity { .. } => grax_core::ErrorCode::TypeError,
            BindError::Storage(source) => source.code(),
        }
    }
}

/// A resolved node in a [`BoundPatternGraph`] — one entry per **occurrence** in the source pattern,
/// not one per distinct variable: a cyclic/repeated-variable pattern (`(a)-[:R]->(a)`) produces two
/// `BoundNode`s sharing one [`Slot`], each carrying whatever labels/props *that* occurrence wrote
/// (both apply, ANDed, to the one underlying entity — a later slice's job, not a bind-time merge).
#[derive(Clone, Debug)]
pub struct BoundNode {
    pub slot: Slot,
    pub labels: Vec<BoundLabel>,
    pub props: Vec<(BoundPropKey, Expr)>,
    pub span: Span,
}

/// A resolved relationship step in a [`BoundPatternGraph`].
#[derive(Clone, Debug)]
pub struct BoundEdge {
    /// `None` for an unnamed relationship (`-[:R]->`/`-[]->`).
    pub slot: Option<Slot>,
    pub rel_type: BoundRelType,
    pub direction: Direction,
    /// `None` for a fixed-length relationship; still purely the parsed `*min..max` text — resolving
    /// `None` bounds to concrete defaults is a later (physical-planner) step, per `crate::pattern`.
    pub var_length: Option<VarLength>,
    pub props: Vec<(BoundPropKey, Expr)>,
    pub from: Slot,
    pub to: Slot,
    pub span: Span,
    /// Which `MATCH` clause of its part wrote this relationship, from 0. A clause uses a
    /// relationship once (ADR-040); another clause may use it again.
    pub clause: u32,
}

/// A query part's whole `MATCH`-derived pattern graph — every `MATCH` clause in the part unioned
/// together, already connectivity-checked
/// ([`BindError::PatternNotConnected`]) by the time a caller sees
/// one, under the boundaries
/// `cap.legacy.plan_shape.disjoint_read_pattern` and
/// `cap.a1.relationship_create.uncorrelated_anchors`. Carries **no**
/// `Expand`/`ExpandInto` kind — see this module's top doc.
#[derive(Clone, Debug, Default)]
pub struct BoundPatternGraph {
    pub nodes: Vec<BoundNode>,
    pub edges: Vec<BoundEdge>,
    /// Core-P6B ADR-082: `Some(admission)` when this part was admitted despite containing disjoint
    /// pattern components. The payload preserves the original diagnostic span plus the exact facts
    /// later correlated planning needs, without asking a downstream layer to repeat admission.
    /// **Axis B** (clause 1): exactly one connected component was admitted only because a node's
    /// inline property equality or its **own** `MatchClause`'s top-level `WHERE` equality reads a
    /// carried non-entity value or a carried vertex's property — not because it shares vertex/
    /// relationship identity with anything carried. **Axis A** (clause 5): a single `CreateClause`
    /// bridges exactly two whole-query-disjoint, `MATCH`-origin components in one hop, regardless of
    /// which part(s) each endpoint was matched in (clause 8 -- same-part and cross-`WITH` forms admit
    /// identically), with the whole-query component count -- after clause 4 excludes any component
    /// that is pure upstream driving context for another's value-anchor equality, never a sibling
    /// anchor itself -- at most two. `span` locates the qualifying node or bridge, for diagnostics.
    /// Slice 1 owns the admission decision for both axes; execution is split narrowly: axis B's
    /// per-row/once correlated seek (R09/R23) belongs to Slice 3; axis A's genuinely uncorrelated,
    /// inline-literal, no-common-driving-row subset (R26) belongs to sub-slice 1c, but every other
    /// axis-A-admitted shape -- correlated/value-anchored, mixed literal/value-anchor, or
    /// parameter-seek-dependent -- stays marker-backed exactly like axis B until Slice 3, same as
    /// admission itself being axis-B-status-independent does not make its *execution*
    /// status-independent. Until 3c's later enabling pass consumes `value_anchors`, the existing
    /// logical path still produces either R26's narrow `ApplySeek` or the inert `Unsupported`
    /// marker; this handoff enrichment alone changes neither choice.
    pub unsupported_independent_anchor: Option<IndependentAnchorAdmission>,
}

impl BoundPatternGraph {
    /// The unknown-name marker: `true` iff some label/rel-type/prop-key this pattern
    /// references by name isn't in the catalog (yet) — a later slice's planner
    /// short-circuits such a `Scan` to empty rather than actually searching, since a
    /// not-yet-interned name cannot match anything that exists. This slice doesn't build
    /// that scan (there is no logical plan yet); it only needs to make the fact
    /// machine-checkable, which a plain `Option`-typed resolution already does — this method
    /// just names the derived condition.
    ///
    /// A relationship whose range starts at zero is not counted: it matches its start node with no
    /// relationship, whatever it names.
    pub fn has_unknown_name(&self) -> bool {
        self.nodes.iter().any(|n| {
            n.labels.iter().any(|l| matches!(l, BoundLabel::Unknown(_)))
                || n.props
                    .iter()
                    .any(|(k, _)| matches!(k, BoundPropKey::Unknown(_)))
        }) || self.edges.iter().any(|e| {
            // A range that starts at zero matches its start node with no relationship at all.
            !e.var_length.as_ref().is_some_and(|v| v.min == Some(0))
                && (matches!(e.rel_type, BoundRelType::Unknown(_))
                    || e.props
                        .iter()
                        .any(|(k, _)| matches!(k, BoundPropKey::Unknown(_))))
        })
    }
}

/// Whether a `CREATE` node pattern's variable introduces a brand-new node or attaches to one
/// that's already bound (`MATCH (a) CREATE (a)-[:R]->(b)` reuses `a`) — the only place a `CREATE`
/// pattern's node can legitimately share a [`Slot`] with something outside its own clause.
#[derive(Clone, Debug)]
pub enum NodeBinding {
    Fresh(Slot),
    Reused(Slot),
}

#[derive(Clone, Debug)]
pub struct BoundCreateNode {
    pub binding: NodeBinding,
    pub labels: Vec<BoundLabel>,
    pub props: Vec<(BoundPropKey, Expr)>,
    pub span: Span,
}

/// A `CREATE` relationship is always a brand-new edge — there is no existing edge to "attach to"
/// the way a reused node works, so a name that's already bound here is
/// [`BindError::VariableAlreadyBound`], never a `Reused` case.
#[derive(Clone, Debug)]
pub struct BoundCreateEdge {
    pub slot: Option<Slot>,
    pub rel_type: BoundRelType,
    pub direction: Direction,
    pub props: Vec<(BoundPropKey, Expr)>,
    pub span: Span,
}

/// `CREATE`'s own pattern-path shape is kept (not flattened into a [`BoundPatternGraph`], unlike
/// `MATCH`) because creation order and fresh-vs-reused status matter for execution in a way
/// `MATCH`'s undirected connectivity graph doesn't — and because `CREATE` patterns are explicitly
/// **not** connectivity-checked (creating disjoint new things is not a join; only reading
/// disjoint things is, ADR-066's own framing).
#[derive(Clone, Debug)]
pub struct BoundCreatePath {
    pub start: BoundCreateNode,
    pub steps: Vec<(BoundCreateEdge, BoundCreateNode)>,
    pub span: Span,
}

#[derive(Clone, Debug)]
pub struct BoundCreateClause {
    pub patterns: Vec<BoundCreatePath>,
    pub span: Span,
}

#[derive(Clone, Debug)]
pub enum BoundSetItem {
    Property {
        slot: Slot,
        key: BoundPropKey,
        value: Expr,
        span: Span,
    },
    Label {
        slot: Slot,
        labels: Vec<BoundLabel>,
        span: Span,
    },
    ReplaceProperties {
        slot: Slot,
        props: Vec<(BoundPropKey, Expr)>,
        span: Span,
    },
    MergeProperties {
        slot: Slot,
        props: Vec<(BoundPropKey, Expr)>,
        span: Span,
    },
}

#[derive(Clone, Debug)]
pub struct BoundSetClause {
    pub items: Vec<BoundSetItem>,
    pub span: Span,
}

#[derive(Clone, Debug)]
pub enum BoundRemoveItem {
    Property {
        slot: Slot,
        key: BoundPropKey,
        span: Span,
    },
    Label {
        slot: Slot,
        labels: Vec<BoundLabel>,
        span: Span,
    },
}

#[derive(Clone, Debug)]
pub struct BoundRemoveClause {
    pub items: Vec<BoundRemoveItem>,
    pub span: Span,
}

/// Each target's variable *references* are resolved (undefined-variable checked, via
/// `Binder::validate_expr`) but the expression itself is left as-is — whether it actually
/// evaluates to a node/edge/path is a runtime type check (evaluator, slice 13), not this slice's.
#[derive(Clone, Debug)]
pub struct BoundDeleteClause {
    pub detach: bool,
    pub items: Vec<Expr>,
    pub span: Span,
}

#[derive(Clone, Debug)]
pub enum BoundWriteClause {
    Create(BoundCreateClause),
    Set(BoundSetClause),
    Remove(BoundRemoveClause),
    Delete(BoundDeleteClause),
}

/// `RETURN`/`WITH`'s shared shape after binding. `items`/`order_by`/`skip`/`limit` are copied
/// through unchanged (see this module's top doc on why expressions aren't rewritten); `introduces`
/// is the one thing binding actually *derives*.
#[derive(Clone, Debug)]
pub struct BoundProjection {
    pub distinct: bool,
    pub items: Vec<ReturnItem>,
    pub order_by: Vec<OrderItem>,
    pub skip: Option<Expr>,
    pub limit: Option<Expr>,
    /// `Some` only when this projection came from a `WITH` (`RETURN` is terminal, no trailing
    /// `WHERE`).
    pub where_clause: Option<Expr>,
    /// Empty for a terminal `RETURN` (nothing follows it, so nothing needs to be "introduced" for
    /// a next scope); for `WITH`, exactly one `(name, slot)` per item, in item order — either that
    /// item's own alias, or (a bare-variable item with no alias) the name it passes through under.
    /// A pass-through/rename shares the *same* slot as the variable it refers to; any other
    /// (computed) item gets a fresh one. This is the *entire* scope the next part sees — `WITH`
    /// resets scope to exactly its own projection, per real Cypher and this crate's `WithClause`
    /// doc.
    pub introduces: Vec<(String, Slot)>,
    pub span: Span,
}

#[derive(Clone, Debug)]
pub struct BoundMatchClause {
    pub where_clause: Option<Expr>,
    pub span: Span,
}

/// A bound `UNWIND source AS name` — ADR-083's admitted-source-shape proof already ran (Core-P6B
/// sub-slice 4a Story 2); `source` is retained, not evaluated or cloned into a value, for Story 3's
/// parameter walk and 4b's by-reference evaluation. No row generation happens here — Story 3 owns
/// the plan shape, 4b owns execution.
#[derive(Clone, Debug)]
pub struct BoundApplyUnwind {
    pub source: Expr,
    pub slot: Slot,
    pub name: String,
    pub span: Span,
}

/// One query part: a segment's own opening `UNWIND` (if any), its `MATCH`* run (unioned into
/// `pattern`), its write clauses, and its projection. Flattens `crate::Query`'s slightly asymmetric
/// shape (`segments` plus a separate trailing `matches`/`writes`/`return_clause`) into one uniform
/// `Vec<BoundSegment>` — see [`BoundQuery`]'s doc for why.
#[derive(Clone, Debug)]
pub struct BoundSegment {
    pub unwind: Option<BoundApplyUnwind>,
    pub matches: Vec<BoundMatchClause>,
    pub pattern: BoundPatternGraph,
    pub writes: Vec<BoundWriteClause>,
    /// `None` only for the terminal part when it has ≥1 write clause (mirrors
    /// `Query::return_clause`).
    pub projection: Option<BoundProjection>,
    /// Every name in scope after this part's own `MATCH`* + write clauses (carried scope ∪ this
    /// part's own pattern/write variables), *before* `projection`'s own re-scoping — the same
    /// scope `matches`' own `where_clause`s were validated against. Exists so a later slice (the
    /// logical planner, which needs to map a `WHERE` conjunct's free variable *names* back to the
    /// [`Slot`]s a filter-pushdown rule can attach it to) doesn't have to re-derive name resolution
    /// the binder already did internally — this is that resolution's one durable output, not a
    /// speculative addition (`crate::Expr` trees deliberately keep `Variable(String)`, never
    /// slot-rewritten, so *something* has to carry the name→slot mapping forward).
    pub scope: BTreeMap<String, Slot>,
    /// The slots this part received already bound *before* its own `MATCH`* ran — empty for a
    /// carried-free (leading) part; for a post-`WITH` part, exactly the prior part's `introduces`
    /// slots. Exists for the same reason `scope` does: the
    /// optimizer's seed-selection rule needs to know which of *this* part's pattern-graph nodes
    /// arrived already bound (ADR-066/068's "the post-`WITH` seed *is* the upstream stream" — no
    /// scan needed, the row's own value anchors the walk) versus which are genuinely fresh and need
    /// a cardinality-ranked seed choice. `carried ⊆` the slot-set of `scope`, but `scope` alone
    /// can't answer "was this slot already bound *before* this part's own MATCH", since it's
    /// unioned with everything this part just introduced too.
    pub carried: BTreeSet<Slot>,
    pub span: Span,
}

/// **Every** query part (including what `crate::Query` calls its own trailing `matches`/`writes`/
/// `return_clause`) becomes one more [`BoundSegment`] here — `segments.last()` is always the
/// terminal part. The parsed AST keeps the final part special-cased because it alone can end in
/// `RETURN` instead of `WITH`; the bound form has no such asymmetry (a [`BoundSegment`]'s
/// `projection` already generalizes both), so flattening is a strict simplification with nothing
/// lost.
#[derive(Clone, Debug)]
pub struct BoundQuery {
    pub segments: Vec<BoundSegment>,
    pub span: Span,
}

#[derive(Clone, Debug)]
pub struct BoundCreateIndexStatement {
    pub label: BoundLabel,
    pub prop: BoundPropKey,
    /// The original `CREATE INDEX` source spellings, retained here regardless of whether `label`/
    /// `prop` bound as `Known` or `Unknown` (Phase 5 Slice 04d). `BoundLabel::Known(LabelId)` /
    /// `BoundPropKey::Known(PropKeyId)` do not carry the surface name, so `execute_create_index`
    /// keeps them here to drive the name-aware storage primitive `Database::create_index_named`
    /// without a query-time reverse dictionary lookup or a post-registration read snapshot.
    pub source_label: String,
    pub source_prop: String,
    pub span: Span,
}

#[derive(Clone, Debug)]
pub struct BoundDropIndexStatement {
    pub label: BoundLabel,
    pub prop: BoundPropKey,
    /// The source spellings, kept as on [`BoundCreateIndexStatement`] so that the drop resolves
    /// its names inside its own transaction.
    pub source_label: String,
    pub source_prop: String,
    pub span: Span,
}

#[derive(Clone, Debug)]
pub enum BoundStatement {
    Query(Box<BoundQuery>),
    CreateIndex(BoundCreateIndexStatement),
    DropIndex(BoundDropIndexStatement),
}

#[derive(Clone, Debug)]
pub struct BoundParsedStatement {
    pub modifier: Option<StatementModifier>,
    pub statement: BoundStatement,
    pub span: Span,
    /// Core-P6B R05: the success-diagnostic collection this binding produced. See [`Binder`]'s own
    /// field doc for the ordering/dedup-by-construction rationale.
    pub diagnostics: Vec<Diagnostic>,
}

/// Bind a parsed statement against `catalog`. A pure function of `(parsed, catalog snapshot)` — no
/// clock, no parameter map (see this module's top doc on why "unknown parameter" isn't checked
/// here) — matching the same determinism discipline the planner will need later (ADR-068).
pub fn bind_statement<C: Catalog>(
    parsed: &ParsedStatement,
    catalog: &C,
) -> Result<BoundParsedStatement, BindError> {
    let mut binder = Binder::new(catalog);
    let statement = match &parsed.statement {
        Statement::Query(q) => BoundStatement::Query(Box::new(binder.bind_query(q)?)),
        Statement::CreateIndex(c) => BoundStatement::CreateIndex(binder.bind_create_index(c)?),
        Statement::DropIndex(d) => BoundStatement::DropIndex(binder.bind_drop_index(d)?),
    };
    Ok(BoundParsedStatement {
        modifier: parsed.modifier,
        statement,
        span: parsed.span,
        diagnostics: binder.diagnostics,
    })
}

/// What a name is currently bound as — decides which kinds of reuse are legal
/// ([`BindError::VariableAlreadyBound`]'s doc spells out the exact rules).
#[derive(Clone, Copy, PartialEq, Eq)]
enum ScopeKind {
    Node,
    Edge,
    /// The variable of a variable-length relationship: a list of relationships.
    EdgeList,
    /// A `WITH`/`RETURN`-projected scalar/computed value with no graph-entity backing.
    Other,
}

/// The variables visible at one point in binding: name → (slot, kind). Cloned at each part/`WITH`
/// boundary rather than mutated in place, since a `WITH` fully replaces scope rather than extending
/// it (see [`BoundProjection::introduces`]'s doc) — cloning makes that reset trivially correct
/// (build a fresh `Scope`) instead of needing to carefully "forget" the old one.
#[derive(Clone, Default)]
struct Scope {
    by_name: HashMap<String, (Slot, ScopeKind)>,
}

/// The relationship variables of the `MATCH` clause being bound.
struct ClauseRels {
    clause: u32,
    names: HashSet<String>,
    /// The conditions for names bound before this clause.
    same: Vec<Expr>,
}

fn binary(op: BinaryOp, lhs: Expr, rhs: Expr) -> Expr {
    let span = Span::new(
        lhs.span.start.min(rhs.span.start),
        lhs.span.end.max(rhs.span.end),
    );
    Expr {
        kind: ExprKind::Binary {
            op,
            lhs: Box::new(lhs),
            rhs: Box::new(rhs),
        },
        span,
    }
}

/// [`Binder::bind_matches`]'s return shape: bound `MATCH` clauses, the part's pattern graph, the
/// scope immediately after pattern binding (before `bind_writes` runs), and each `WHERE`
/// expression paired with the node slots its own `MatchClause` introduced.
type BoundMatchesOutput = (
    Vec<BoundMatchClause>,
    BoundPatternGraph,
    Scope,
    Vec<(Expr, Vec<Slot>)>,
);

/// One part's fully bound matches/writes/projection, everything short of its final connectivity
/// decision -- `bind_query` collects one of these per part, folding each into the whole-query
/// accumulator as it goes, then resolves every part's connectivity only after the *entire*
/// statement has been folded in (Core-P6B ADR-082 clause 3's genuine whole-query graph, not a
/// prefix of it).
struct PendingSegment {
    unwind: Option<BoundApplyUnwind>,
    matches: Vec<BoundMatchClause>,
    pattern: BoundPatternGraph,
    writes: Vec<BoundWriteClause>,
    carried_set: HashSet<Slot>,
    incoming_scope: Scope,
    after_matches_scope: Scope,
    owned_where_clauses: Vec<(Expr, Vec<Slot>)>,
    projection: Option<BoundProjection>,
    name_scope: BTreeMap<String, Slot>,
    carried: BTreeSet<Slot>,
    span: Span,
}

/// Core-P6B ADR-082 clause 2: a node [`Slot`]'s provenance is fixed by its **first** binding
/// anywhere in the statement, never revised by a later re-match. Recorded exactly once, at the two
/// (and only two) sites a node slot is ever freshly minted: `bind_pattern_node`'s fresh-slot
/// branches record `Match`; `bind_create_node`'s `NodeBinding::Fresh` branch records `Create`. A
/// later re-match of the same name returns the existing slot without calling `fresh_slot` again, so
/// this map is never touched a second time for that slot — clause 9's "even after a later re-match"
/// permanence falls out of that by construction, with no special-casing needed here.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Provenance {
    Match,
    Create,
}

struct Binder<'c, C: Catalog> {
    catalog: &'c C,
    next_slot: usize,
    /// See [`Provenance`].
    node_provenance: HashMap<Slot, Provenance>,
    /// Core-P6B ADR-082 clause 3: the whole-query `MATCH`-origin match-graph, unioned across every
    /// part processed so far (never reset at a `WITH` boundary) — used only for axis-A's whole-query
    /// component *count* (Slice 1 sub-slice 1b Story 2); cross-part *bridging* is Story 3's job.
    /// Folded in, part by part, immediately after that part's own `bind_matches` completes and
    /// before its `bind_writes`/connectivity resolution runs, so the ceiling a `CreateClause` in
    /// this same part consults already includes this part's own nodes/edges. Shared `Slot`s across
    /// parts (a re-matched carried node) union for free — both sides push the identical `Slot`
    /// value, and `HashSet`/BFS naturally treat it as one node.
    whole_query_match_nodes: HashSet<Slot>,
    whole_query_match_edges: Vec<(Slot, Slot)>,
    /// Core-P6B ADR-082 clause 4's recursive case (Story 5): for every `Other` slot freshly minted by
    /// a computed `WITH ... AS alias` item (never a bare-variable rename/pass-through, which reuses
    /// an existing slot and needs no entry of its own), the set of raw `MATCH`-origin node `Slot`s its
    /// defining expression recursively reads -- via [`expr_free_reference_node_slots`]'s full,
    /// any-`ExprKind` walk, transitively expanding through any `Other` slot the expression itself
    /// references. Populated during Phase 1 (`bind_with_clause`, in source order, so a later `WITH`
    /// sees every earlier one's already-recorded entry) and consulted only in Phase 2, once
    /// `whole_query_components` exists, by `compute_axis_a_excluded_components` -- storing raw
    /// `Slot`s rather than component indices here is exactly why this can be built before the
    /// whole-query component structure is final.
    other_slot_sources: HashMap<Slot, HashSet<Slot>>,
    /// Core-P6B R05: the ordered success-diagnostic collection this statement's binding produced.
    /// Pushed to only from `bind_create_node`'s named/fresh/`has_shape` branch (the sole trigger
    /// condition); never read back or branched on by any other binder logic — recording a
    /// diagnostic never changes binding, planning, or admission. Traversal order already equals
    /// source order (no segment/part visits a later source position before an earlier one), so no
    /// separate sort step is needed, and each AST node position is bound at most once, so no
    /// separate dedup step is needed either — both properties hold by construction, not by extra
    /// code.
    diagnostics: Vec<Diagnostic>,
    /// Core-P6B ADR-083's own, new, orthogonal provenance marker — explicitly not
    /// `node_provenance` above, which is node-slot-only and serves a different, pre-existing
    /// purpose. Set exactly once, when `bind_unwind_clause` mints the fresh output slot. Preserved
    /// across a bare-variable `WITH` re-projection "for free": `bind_with_clause`'s bare-variable/
    /// rename branch reuses the identical `Slot` value, so this set's membership test needs no
    /// separate propagation logic; a computed projection mints a fresh `Slot` never inserted here,
    /// so provenance is lost exactly where ADR-083 requires it to be.
    unwind_origin_slots: HashSet<Slot>,
}

impl<'c, C: Catalog> Binder<'c, C> {
    fn new(catalog: &'c C) -> Self {
        Binder {
            catalog,
            next_slot: 0,
            node_provenance: HashMap::new(),
            whole_query_match_nodes: HashSet::new(),
            whole_query_match_edges: Vec::new(),
            other_slot_sources: HashMap::new(),
            diagnostics: Vec::new(),
            unwind_origin_slots: HashSet::new(),
        }
    }

    fn fresh_slot(&mut self) -> Slot {
        let slot = Slot(self.next_slot);
        self.next_slot += 1;
        slot
    }

    fn resolve_label(&self, name: &str) -> Result<BoundLabel, BindError> {
        Ok(match self.catalog.label_id(name)? {
            Some(id) => BoundLabel::Known(id),
            None => BoundLabel::Unknown(name.to_string()),
        })
    }

    fn resolve_reltype(&self, name: &str) -> Result<BoundRelType, BindError> {
        Ok(match self.catalog.reltype_id(name)? {
            Some(id) => BoundRelType::Known(id),
            None => BoundRelType::Unknown(name.to_string()),
        })
    }

    fn resolve_reltype_opt(&self, name: Option<&str>) -> Result<BoundRelType, BindError> {
        match name {
            None => Ok(BoundRelType::Any),
            Some(n) => self.resolve_reltype(n),
        }
    }

    fn resolve_propkey(&self, name: &str) -> Result<BoundPropKey, BindError> {
        Ok(match self.catalog.propkey_id(name)? {
            Some(id) => BoundPropKey::Known(id),
            None => BoundPropKey::Unknown(name.to_string()),
        })
    }

    /// Resolves each key via [`Catalog`] and validates each value the same way every other
    /// embedded expression is (`Self::validate_expr`) -- a prop-map value is exactly as much a real
    /// expression as a `WHERE` clause or a `RETURN` item (`{name: b}` embeds a genuine `Variable`
    /// reference), so it needs the same undefined-variable/unknown-function check.
    fn resolve_props(
        &self,
        props: &[(String, Expr)],
        scope: &Scope,
    ) -> Result<Vec<(BoundPropKey, Expr)>, BindError> {
        props
            .iter()
            .map(|(k, v)| {
                Self::validate_non_aggregating(v, scope, "a property map")?;
                Ok((self.resolve_propkey(k)?, v.clone()))
            })
            .collect()
    }

    // ============================================================================================
    // Expression validation: variable references resolve, function names are recognized. Never
    // rewrites the tree -- see this module's top doc.
    // ============================================================================================

    /// [`Self::validate_expr`] for an expression outside a projection body and its `ORDER BY`,
    /// which also may not call an aggregate: it would have no rows to range over and would
    /// evaluate to `NULL`. `place` names the construct in the error.
    fn validate_non_aggregating(
        expr: &Expr,
        scope: &Scope,
        place: &'static str,
    ) -> Result<(), BindError> {
        Self::validate_expr(expr, scope)?;
        match first_aggregate(expr) {
            Some(span) => Err(BindError::AggregateNotAllowed { place, span }),
            None => Ok(()),
        }
    }

    /// [`Self::validate_non_aggregating`] for a `SKIP` or `LIMIT` count, which is fixed before any
    /// row exists and so may not read a variable either. `scope` only decides that a name which
    /// is not in it is reported as undefined.
    fn validate_row_count(
        expr: &Expr,
        scope: &Scope,
        place: &'static str,
    ) -> Result<(), BindError> {
        Self::validate_non_aggregating(expr, scope, place)?;
        match first_variable(expr) {
            Some((name, span)) => Err(BindError::VariableNotAllowed {
                name: name.to_string(),
                place,
                span,
            }),
            None => Ok(()),
        }
    }

    fn validate_expr(expr: &Expr, scope: &Scope) -> Result<(), BindError> {
        match &expr.kind {
            ExprKind::Literal(_) | ExprKind::Parameter(_) | ExprKind::Wildcard => Ok(()),
            ExprKind::Variable(name) => {
                if scope.by_name.contains_key(name) {
                    Ok(())
                } else {
                    Err(BindError::UndefinedVariable {
                        name: name.clone(),
                        span: expr.span,
                    })
                }
            }
            ExprKind::PropertyAccess(base, _) => Self::validate_expr(base, scope),
            ExprKind::LabelTest(base, _) => {
                Self::validate_expr(base, scope)?;
                let no_entity = match &base.kind {
                    ExprKind::Literal(value) => !matches!(value, grax_core::Value::Null),
                    ExprKind::ListLiteral(_) => true,
                    ExprKind::Variable(name) => {
                        matches!(scope.by_name.get(name), Some((_, ScopeKind::EdgeList)))
                    }
                    _ => false,
                };
                if no_entity {
                    return Err(BindError::LabelTestOnNonEntity { span: expr.span });
                }
                Ok(())
            }
            ExprKind::ListLiteral(items) => {
                items.iter().try_for_each(|i| Self::validate_expr(i, scope))
            }
            ExprKind::FunctionCall { name, args } => {
                let is_wildcard_call =
                    matches!(args.as_slice(), [a] if matches!(a.kind, ExprKind::Wildcard));
                if is_wildcard_call && name != "count" {
                    return Err(BindError::WildcardOnlyValidForCount { span: expr.span });
                }
                if !SCALAR_FUNCTIONS.contains(&name.as_str())
                    && !AGGREGATE_FUNCTIONS.contains(&name.as_str())
                {
                    return Err(BindError::UnknownFunction {
                        name: name.clone(),
                        span: expr.span,
                    });
                }
                args.iter().try_for_each(|a| Self::validate_expr(a, scope))
            }
            ExprKind::Unary { expr, .. } => Self::validate_expr(expr, scope),
            ExprKind::Binary { lhs, rhs, .. } => {
                Self::validate_expr(lhs, scope)?;
                Self::validate_expr(rhs, scope)
            }
            ExprKind::IsNull { expr, .. } => Self::validate_expr(expr, scope),
            ExprKind::InList { expr, list } => {
                Self::validate_expr(expr, scope)?;
                Self::validate_expr(list, scope)
            }
        }
    }

    fn lookup_bound_variable(
        &self,
        name: &str,
        scope: &Scope,
        span: Span,
    ) -> Result<Slot, BindError> {
        scope
            .by_name
            .get(name)
            .map(|(slot, _)| *slot)
            .ok_or_else(|| BindError::UndefinedVariable {
                name: name.to_string(),
                span,
            })
    }

    // ============================================================================================
    // UNWIND: Core-P6B sub-slice 4a Story 2 (ADR-082/083's binder-owned admission contract).
    // ============================================================================================

    /// Binds this part's own opening `UnwindClause`, if any, against the scope carried in from
    /// before this part. Returns the scope the rest of this part's binding must use from here on —
    /// unaugmented (a clone of `scope`) when there is no opening `UNWIND`. Must run, and its output
    /// slot must be folded in, before the caller computes its own `carried`/`carried_set`: ADR-083
    /// requires `UNWIND`'s own slot to count as carried for axis B's value-anchor rule even within
    /// the same (leading) segment, not only across a `WITH` boundary.
    fn bind_unwind_clause(
        &mut self,
        unwind: &Option<UnwindClause>,
        scope: &Scope,
    ) -> Result<(Option<BoundApplyUnwind>, Scope), BindError> {
        let Some(u) = unwind else {
            return Ok((None, scope.clone()));
        };
        self.bind_unwind_source(&u.source, scope)?;
        if scope.by_name.contains_key(&u.name) {
            return Err(BindError::VariableAlreadyBound {
                name: u.name.clone(),
                span: u.name_span,
            });
        }
        let slot = self.fresh_slot();
        self.unwind_origin_slots.insert(slot);
        let mut next = scope.clone();
        next.by_name
            .insert(u.name.clone(), (slot, ScopeKind::Other));
        Ok((
            Some(BoundApplyUnwind {
                source: u.source.clone(),
                slot,
                name: u.name.clone(),
                span: u.span,
            }),
            next,
        ))
    }

    /// ADR-083's exact admitted-shape contract, checked structurally — not merely by top-level
    /// `ExprKind` tag, so a rejected variant cannot hide inside an admitted one's own
    /// sub-expression: this never recurses into a rejected shape looking for a different error
    /// underneath. Ordinary parameter existence is deliberately **not** checked here (this
    /// module's own top doc: bind time has no parameter map at all) — that is Story 3's
    /// `collect_params_op`/`ExecError::UnknownParameter` contract, at execution time.
    fn bind_unwind_source(&self, expr: &Expr, scope: &Scope) -> Result<(), BindError> {
        match &expr.kind {
            ExprKind::Parameter(_) => Ok(()),
            ExprKind::PropertyAccess(base, _) => {
                if let ExprKind::Variable(name) = &base.kind {
                    let slot = self.lookup_bound_variable(name, scope, base.span)?;
                    if self.unwind_origin_slots.contains(&slot) {
                        return Ok(());
                    }
                }
                Err(BindError::UnsupportedUnwindSource { span: expr.span })
            }
            _ => Err(BindError::UnsupportedUnwindSource { span: expr.span }),
        }
    }

    // ============================================================================================
    // MATCH: pattern binding + connectivity (ADR-066).
    // ============================================================================================

    /// Binds every `MATCH` clause's own patterns/`WHERE` into `graph`/`bound_matches`. Deliberately
    /// makes **no** connectivity decision — Core-P6B ADR-082 clause 7 requires axis-A admission to be
    /// evaluated using this part's `CREATE` pattern too, which isn't bound yet at this point
    /// (`bind_writes` runs after this returns); `resolve_connectivity` is the caller's job, once both
    /// have run. Only genuine bind errors from pattern/`WHERE` binding itself (undefined variables,
    /// etc.) propagate from here.
    fn bind_matches(
        &mut self,
        matches: &[MatchClause],
        scope: &Scope,
    ) -> Result<BoundMatchesOutput, BindError> {
        let mut working = scope.clone();
        let mut graph = BoundPatternGraph::default();

        let mut bound_matches = Vec::with_capacity(matches.len());
        // Core-P6B ADR-082 clause 1 anchors a node via "that node's own MatchClause.where_clause" --
        // a WHERE equality may only anchor a node its *own* clause introduces, never a node from an
        // earlier or later MatchClause in the same part. Pairing each WHERE with exactly the slots
        // its own clause's patterns bound (captured before/after that clause's own
        // `bind_pattern_path` calls) is what makes that ownership checkable downstream.
        let mut owned_where_clauses: Vec<(Expr, Vec<Slot>)> = Vec::new();
        for (clause, m) in (0u32..).zip(matches) {
            let nodes_before = graph.nodes.len();
            let mut named = ClauseRels {
                clause,
                names: HashSet::new(),
                same: Vec::new(),
            };
            for path in &m.patterns {
                self.bind_pattern_path(path, &mut named, &mut working, &mut graph)?;
            }
            let own_slots: Vec<Slot> = graph.nodes[nodes_before..].iter().map(|n| n.slot).collect();
            // Each clause's own WHERE only sees what's bound *up through this clause* (carried
            // scope + this and earlier MATCHes in the same part) -- not a later MATCH in the same
            // part, avoiding a forward-reference reading that no rule calls for.
            let where_clause = match &m.where_clause {
                Some(w) => {
                    Self::validate_non_aggregating(w, &working, "WHERE")?;
                    owned_where_clauses.push((w.clone(), own_slots));
                    Some(w.clone())
                }
                None => None,
            };
            // A relationship variable named again means the same relationship.
            let where_clause = named.same.into_iter().fold(where_clause, |acc, same| {
                Some(match acc {
                    Some(lhs) => binary(BinaryOp::And, lhs, same),
                    None => same,
                })
            });
            bound_matches.push(BoundMatchClause {
                where_clause,
                span: m.span,
            });
        }

        for predicate in self.defer_cross_references(&mut graph, &mut working, scope)? {
            bound_matches.push(BoundMatchClause {
                span: predicate.span,
                where_clause: Some(predicate),
            });
        }

        Ok((bound_matches, graph, working, owned_where_clauses))
    }

    /// An inline property entry is checked where its node or relationship is first produced. One
    /// that reads another variable this part's pattern binds may run before that variable is
    /// bound, so it is taken out of `graph` and returned as a `WHERE` predicate, which runs after
    /// the whole pattern. An unnamed element gets a name no statement can write. A
    /// variable-length relationship's map is left alone (it is refused later).
    fn defer_cross_references(
        &mut self,
        graph: &mut BoundPatternGraph,
        working: &mut Scope,
        incoming: &Scope,
    ) -> Result<Vec<Expr>, BindError> {
        let carried: HashSet<Slot> = incoming.by_name.values().map(|&(slot, _)| slot).collect();
        let local: HashSet<Slot> = graph
            .nodes
            .iter()
            .map(|n| n.slot)
            .chain(graph.edges.iter().filter_map(|e| e.slot))
            .filter(|slot| !carried.contains(slot))
            .collect();
        let mut predicates = Vec::new();
        let mut node_slots: Vec<Option<Slot>> = graph.nodes.iter().map(|n| Some(n.slot)).collect();
        let elements = graph
            .nodes
            .iter_mut()
            .zip(&mut node_slots)
            .map(|(n, slot)| (slot, ScopeKind::Node, &mut n.props))
            .chain(
                graph
                    .edges
                    .iter_mut()
                    .filter(|e| e.var_length.is_none())
                    .map(|e| (&mut e.slot, ScopeKind::Edge, &mut e.props)),
            );
        for (slot, kind, props) in elements {
            let mut kept = Vec::with_capacity(props.len());
            for (key, value) in std::mem::take(props) {
                let mut names = std::collections::HashSet::new();
                collect_variable_names(&value, &mut names);
                let reads_another = names.iter().any(|name| {
                    working
                        .by_name
                        .get(name)
                        .is_some_and(|&(read, _)| local.contains(&read) && Some(read) != *slot)
                });
                if !reads_another {
                    kept.push((key, value));
                    continue;
                }
                let owner = *slot.get_or_insert_with(|| self.fresh_slot());
                let named = working
                    .by_name
                    .iter()
                    .filter(|(_, &(s, _))| s == owner)
                    .map(|(name, _)| name)
                    .min()
                    .cloned();
                let name = match named {
                    Some(name) => name,
                    None => {
                        let name = format!(" {}", owner.0);
                        working.by_name.insert(name.clone(), (owner, kind));
                        name
                    }
                };
                let key = match key {
                    BoundPropKey::Known(id) => self.catalog.propkey_name(id)?.unwrap_or_default(),
                    BoundPropKey::Unknown(name) => name,
                };
                let span = value.span;
                let expr = |kind| Expr { kind, span };
                predicates.push(expr(ExprKind::Binary {
                    op: BinaryOp::Eq,
                    lhs: Box::new(expr(ExprKind::PropertyAccess(
                        Box::new(expr(ExprKind::Variable(name))),
                        key,
                    ))),
                    rhs: Box::new(value),
                }));
            }
            *props = kept;
        }
        Ok(predicates)
    }

    /// Core-P6B ADR-082 clause 3: folds this part's own `MATCH`-origin node/edge identities into the
    /// whole-query accumulator, unioned across every part processed so far. Called once per part,
    /// immediately after that part's own `bind_matches` returns and before its `bind_writes`/
    /// `resolve_connectivity` run, so a `CreateClause` bridge in *this* part sees a ceiling count
    /// that already includes this part's own nodes.
    fn fold_into_whole_query_graph(&mut self, graph: &BoundPatternGraph) {
        for n in &graph.nodes {
            if self.node_provenance.get(&n.slot) == Some(&Provenance::Match) {
                self.whole_query_match_nodes.insert(n.slot);
            }
        }
        for e in &graph.edges {
            let from_is_match = self.node_provenance.get(&e.from) == Some(&Provenance::Match);
            let to_is_match = self.node_provenance.get(&e.to) == Some(&Provenance::Match);
            if from_is_match && to_is_match {
                self.whole_query_match_edges.push((e.from, e.to));
            }
        }
    }

    fn bind_pattern_path(
        &mut self,
        path: &PatternPath,
        named: &mut ClauseRels,
        scope: &mut Scope,
        graph: &mut BoundPatternGraph,
    ) -> Result<(), BindError> {
        let mut prev_slot = self.bind_pattern_node(&path.start, scope, graph)?;
        for (rel, node) in &path.steps {
            let rel_slot = self.bind_match_rel(rel, named, scope)?;
            let rel_type = self.resolve_reltype_opt(rel.rel_type.as_deref())?;
            let props = self.resolve_props(&rel.props, scope)?;
            let next_slot = self.bind_pattern_node(node, scope, graph)?;
            graph.edges.push(BoundEdge {
                slot: rel_slot,
                rel_type,
                direction: rel.direction,
                var_length: rel.var_length,
                props,
                from: prev_slot,
                to: next_slot,
                span: rel.span,
                clause: named.clause,
            });
            prev_slot = next_slot;
        }
        Ok(())
    }

    /// The slot of a `MATCH` relationship's variable. A name that an earlier clause, or an earlier
    /// part, bound to one relationship gets a slot of its own under a name no statement can write,
    /// and the clause gains the condition that both hold the same relationship.
    fn bind_match_rel(
        &mut self,
        rel: &RelPattern,
        named: &mut ClauseRels,
        scope: &mut Scope,
    ) -> Result<Option<Slot>, BindError> {
        let Some(name) = rel.variable.as_deref() else {
            return Ok(None);
        };
        let first_here = named.names.insert(name.to_string());
        let earlier = match scope.by_name.get(name) {
            // A variable-length one holds a list, so naming it again is refused.
            Some(&(slot, ScopeKind::Edge)) if first_here && rel.var_length.is_none() => slot,
            _ => {
                let kind = match rel.var_length {
                    Some(_) => ScopeKind::EdgeList,
                    None => ScopeKind::Edge,
                };
                return self.bind_rel_variable(Some(name), kind, rel.span, scope);
            }
        };
        let again = self.fresh_slot();
        let hidden = format!("{name}#{}", again.0);
        debug_assert_ne!(again, earlier);
        scope
            .by_name
            .insert(hidden.clone(), (again, ScopeKind::Edge));
        let variable = |name: String| Expr {
            kind: ExprKind::Variable(name),
            span: rel.span,
        };
        named.same.push(binary(
            BinaryOp::Eq,
            variable(hidden),
            variable(name.to_string()),
        ));
        Ok(Some(again))
    }

    /// A new slot for a relationship variable that may not already be bound: one named twice in a
    /// `MATCH` clause, one in `CREATE`, or a variable-length one. Any name collision here is
    /// [`BindError::VariableAlreadyBound`], whatever kind the existing binding is. A later clause
    /// naming one relationship again is handled by `bind_match_rel`.
    fn bind_rel_variable(
        &mut self,
        variable: Option<&str>,
        kind: ScopeKind,
        span: Span,
        scope: &mut Scope,
    ) -> Result<Option<Slot>, BindError> {
        let Some(name) = variable else {
            return Ok(None);
        };
        if scope.by_name.contains_key(name) {
            return Err(BindError::VariableAlreadyBound {
                name: name.to_string(),
                span,
            });
        }
        let slot = self.fresh_slot();
        scope.by_name.insert(name.to_string(), (slot, kind));
        Ok(Some(slot))
    }

    fn bind_pattern_node(
        &mut self,
        node: &NodePattern,
        scope: &mut Scope,
        graph: &mut BoundPatternGraph,
    ) -> Result<Slot, BindError> {
        let slot = match &node.variable {
            Some(name) => match scope.by_name.get(name) {
                Some((slot, ScopeKind::Node)) => *slot,
                Some((_, ScopeKind::Edge | ScopeKind::EdgeList | ScopeKind::Other)) => {
                    return Err(BindError::VariableAlreadyBound {
                        name: name.clone(),
                        span: node.span,
                    });
                }
                None => {
                    let slot = self.fresh_slot();
                    scope.by_name.insert(name.clone(), (slot, ScopeKind::Node));
                    self.node_provenance.insert(slot, Provenance::Match);
                    slot
                }
            },
            None => {
                let slot = self.fresh_slot();
                self.node_provenance.insert(slot, Provenance::Match);
                slot
            }
        };
        let labels = node
            .labels
            .iter()
            .map(|l| self.resolve_label(l))
            .collect::<Result<_, _>>()?;
        let props = self.resolve_props(&node.props, scope)?;
        graph.nodes.push(BoundNode {
            slot,
            labels,
            props,
            span: node.span,
        });
        Ok(slot)
    }

    // ============================================================================================
    // Write clauses. CREATE keeps path shape and is never connectivity-checked; SET/REMOVE/DELETE
    // targets must already be bound (they never introduce a variable).
    // ============================================================================================

    fn bind_writes(
        &mut self,
        writes: &[WriteClause],
        scope: &mut Scope,
    ) -> Result<Vec<BoundWriteClause>, BindError> {
        writes
            .iter()
            .map(|w| self.bind_write_clause(w, scope))
            .collect()
    }

    fn bind_write_clause(
        &mut self,
        w: &WriteClause,
        scope: &mut Scope,
    ) -> Result<BoundWriteClause, BindError> {
        Ok(match w {
            WriteClause::Create(c) => BoundWriteClause::Create(self.bind_create_clause(c, scope)?),
            WriteClause::Set(s) => BoundWriteClause::Set(self.bind_set_clause(s, scope)?),
            WriteClause::Remove(r) => BoundWriteClause::Remove(self.bind_remove_clause(r, scope)?),
            WriteClause::Delete(d) => BoundWriteClause::Delete(self.bind_delete_clause(d, scope)?),
        })
    }

    fn bind_create_clause(
        &mut self,
        c: &CreateClause,
        scope: &mut Scope,
    ) -> Result<BoundCreateClause, BindError> {
        // A property map reads only what was bound before the clause: the entities the clause
        // creates do not exist when their maps are evaluated.
        let before = scope.clone();
        let patterns = c
            .patterns
            .iter()
            .map(|p| self.bind_create_path(p, &before, scope))
            .collect::<Result<_, _>>()?;
        Ok(BoundCreateClause {
            patterns,
            span: c.span,
        })
    }

    fn bind_create_path(
        &mut self,
        path: &PatternPath,
        before: &Scope,
        scope: &mut Scope,
    ) -> Result<BoundCreatePath, BindError> {
        let start = self.bind_create_node(&path.start, before, scope)?;
        let mut steps = Vec::with_capacity(path.steps.len());
        for (rel, node) in &path.steps {
            if rel.var_length.is_some() {
                return Err(BindError::VarLengthNotAllowedInCreate { span: rel.span });
            }
            let slot =
                self.bind_rel_variable(rel.variable.as_deref(), ScopeKind::Edge, rel.span, scope)?;
            let rel_type = self.resolve_reltype_opt(rel.rel_type.as_deref())?;
            let props = self.resolve_props(&rel.props, before)?;
            let bound_edge = BoundCreateEdge {
                slot,
                rel_type,
                direction: rel.direction,
                props,
                span: rel.span,
            };
            let bound_node = self.bind_create_node(node, before, scope)?;
            steps.push((bound_edge, bound_node));
        }
        Ok(BoundCreatePath {
            start,
            steps,
            span: path.span,
        })
    }

    fn bind_create_node(
        &mut self,
        node: &NodePattern,
        before: &Scope,
        scope: &mut Scope,
    ) -> Result<BoundCreateNode, BindError> {
        let has_shape = !node.labels.is_empty() || !node.props.is_empty();
        let binding = match &node.variable {
            Some(name) => match scope.by_name.get(name) {
                Some((slot, ScopeKind::Node)) => {
                    if has_shape {
                        return Err(BindError::VariableAlreadyBound {
                            name: name.clone(),
                            span: node.span,
                        });
                    }
                    NodeBinding::Reused(*slot)
                }
                Some((_, ScopeKind::Edge | ScopeKind::EdgeList | ScopeKind::Other)) => {
                    return Err(BindError::VariableAlreadyBound {
                        name: name.clone(),
                        span: node.span,
                    });
                }
                None => {
                    let slot = self.fresh_slot();
                    scope.by_name.insert(name.clone(), (slot, ScopeKind::Node));
                    self.node_provenance.insert(slot, Provenance::Create);
                    if has_shape {
                        self.diagnostics.push(Diagnostic::new(
                            DiagnosticIdentity::UnboundCreateNode,
                            DiagnosticSpan::new(node.span.start, node.span.end),
                        ));
                    }
                    NodeBinding::Fresh(slot)
                }
            },
            None => {
                let slot = self.fresh_slot();
                self.node_provenance.insert(slot, Provenance::Create);
                NodeBinding::Fresh(slot)
            }
        };
        let labels = node
            .labels
            .iter()
            .map(|l| self.resolve_label(l))
            .collect::<Result<_, _>>()?;
        let props = self.resolve_props(&node.props, before)?;
        Ok(BoundCreateNode {
            binding,
            labels,
            props,
            span: node.span,
        })
    }

    fn bind_set_clause(&self, s: &SetClause, scope: &Scope) -> Result<BoundSetClause, BindError> {
        let items = s
            .items
            .iter()
            .map(|item| self.bind_set_item(item, scope))
            .collect::<Result<_, _>>()?;
        Ok(BoundSetClause {
            items,
            span: s.span,
        })
    }

    fn bind_set_item(&self, item: &SetItem, scope: &Scope) -> Result<BoundSetItem, BindError> {
        Ok(match item {
            SetItem::Property {
                variable,
                key,
                value,
                span,
            } => {
                let slot = self.lookup_bound_variable(variable, scope, *span)?;
                Self::validate_non_aggregating(value, scope, "SET")?;
                BoundSetItem::Property {
                    slot,
                    key: self.resolve_propkey(key)?,
                    value: value.clone(),
                    span: *span,
                }
            }
            SetItem::Label {
                variable,
                labels,
                span,
            } => {
                let slot = self.lookup_bound_variable(variable, scope, *span)?;
                let labels = labels
                    .iter()
                    .map(|l| self.resolve_label(l))
                    .collect::<Result<_, _>>()?;
                BoundSetItem::Label {
                    slot,
                    labels,
                    span: *span,
                }
            }
            SetItem::ReplaceProperties {
                variable,
                props,
                span,
            } => {
                let slot = self.lookup_bound_variable(variable, scope, *span)?;
                BoundSetItem::ReplaceProperties {
                    slot,
                    props: self.resolve_props(props, scope)?,
                    span: *span,
                }
            }
            SetItem::MergeProperties {
                variable,
                props,
                span,
            } => {
                let slot = self.lookup_bound_variable(variable, scope, *span)?;
                BoundSetItem::MergeProperties {
                    slot,
                    props: self.resolve_props(props, scope)?,
                    span: *span,
                }
            }
        })
    }

    fn bind_remove_clause(
        &self,
        r: &RemoveClause,
        scope: &Scope,
    ) -> Result<BoundRemoveClause, BindError> {
        let items = r
            .items
            .iter()
            .map(|item| self.bind_remove_item(item, scope))
            .collect::<Result<_, _>>()?;
        Ok(BoundRemoveClause {
            items,
            span: r.span,
        })
    }

    fn bind_remove_item(
        &self,
        item: &RemoveItem,
        scope: &Scope,
    ) -> Result<BoundRemoveItem, BindError> {
        Ok(match item {
            RemoveItem::Property {
                variable,
                key,
                span,
            } => {
                let slot = self.lookup_bound_variable(variable, scope, *span)?;
                BoundRemoveItem::Property {
                    slot,
                    key: self.resolve_propkey(key)?,
                    span: *span,
                }
            }
            RemoveItem::Label {
                variable,
                labels,
                span,
            } => {
                let slot = self.lookup_bound_variable(variable, scope, *span)?;
                let labels = labels
                    .iter()
                    .map(|l| self.resolve_label(l))
                    .collect::<Result<_, _>>()?;
                BoundRemoveItem::Label {
                    slot,
                    labels,
                    span: *span,
                }
            }
        })
    }

    fn bind_delete_clause(
        &self,
        d: &DeleteClause,
        scope: &Scope,
    ) -> Result<BoundDeleteClause, BindError> {
        for item in &d.items {
            Self::validate_non_aggregating(item, scope, "DELETE")?;
        }
        Ok(BoundDeleteClause {
            detach: d.detach,
            items: d.items.clone(),
            span: d.span,
        })
    }

    // ============================================================================================
    // WITH / RETURN.
    // ============================================================================================

    fn bind_with_clause(
        &mut self,
        w: &WithClause,
        scope: &Scope,
    ) -> Result<(BoundProjection, Scope), BindError> {
        for item in &w.items {
            Self::validate_expr(&item.expr, scope)?;
        }

        let mut next = Scope::default();
        let mut introduces = Vec::with_capacity(w.items.len());
        let mut seen = HashSet::with_capacity(w.items.len());
        for item in &w.items {
            let source_name = match &item.expr.kind {
                ExprKind::Variable(name) => Some(name.as_str()),
                _ => None,
            };
            let (out_name, slot, kind) = match (&item.alias, source_name) {
                (alias, Some(orig)) => {
                    let out_name = alias.clone().unwrap_or_else(|| orig.to_string());
                    // SAFETY: the loop above already ran `validate_expr(&item.expr, scope)` over
                    // this exact `item.expr` (a bare `Variable(orig)`), whose `Variable` arm errors
                    // out if `orig` isn't in `scope.by_name` -- so by the time we get here `orig` is
                    // guaranteed present. This invariant depends on that validation loop running
                    // first and over this same `scope`; if either changes, this becomes a live panic
                    // risk instead of a truly-unreachable one.
                    let &(slot, kind) = scope
                        .by_name
                        .get(orig)
                        .expect("validate_expr already confirmed this variable is in scope");
                    (out_name, slot, kind)
                }
                (Some(alias), None) => {
                    let slot = self.fresh_slot();
                    // Core-P6B ADR-082 clause 4 (Story 5): a genuinely *computed* item (not a bare-
                    // variable rename, which reuses `orig`'s existing slot and entry above) gets its
                    // own source-component set recorded now, against `scope` (everything visible up
                    // to this `WITH`, exactly what `validate_expr` above already validated `item.expr`
                    // against) -- so a later part's value-anchor equality reading this alias can trace
                    // back through it.
                    let sources =
                        expr_free_reference_node_slots(&item.expr, scope, &self.other_slot_sources);
                    self.other_slot_sources.insert(slot, sources);
                    (alias.clone(), slot, ScopeKind::Other)
                }
                (None, None) => return Err(BindError::WithItemNeedsAlias { span: item.span }),
            };
            if !seen.insert(out_name.clone()) {
                return Err(BindError::VariableAlreadyBound {
                    name: out_name,
                    span: item.span,
                });
            }
            next.by_name.insert(out_name.clone(), (slot, kind));
            introduces.push((out_name, slot));
        }

        // ORDER BY/SKIP/LIMIT/WHERE bind against the *new* scope -- see `BoundProjection`'s doc.
        for oi in &w.order_by {
            Self::validate_expr(&oi.expr, &next)?;
        }
        if let Some(skip) = &w.skip {
            Self::validate_row_count(skip, &next, "SKIP")?;
        }
        if let Some(limit) = &w.limit {
            Self::validate_row_count(limit, &next, "LIMIT")?;
        }
        let where_clause = match &w.where_clause {
            Some(expr) => {
                Self::validate_non_aggregating(expr, &next, "WHERE")?;
                Some(expr.clone())
            }
            None => None,
        };

        Ok((
            BoundProjection {
                distinct: w.distinct,
                items: w.items.clone(),
                order_by: w.order_by.clone(),
                skip: w.skip.clone(),
                limit: w.limit.clone(),
                where_clause,
                introduces,
                span: w.span,
            },
            next,
        ))
    }

    fn bind_return_clause(
        &mut self,
        r: &ReturnClause,
        scope: &Scope,
    ) -> Result<BoundProjection, BindError> {
        for item in &r.items {
            Self::validate_expr(&item.expr, scope)?;
        }

        // RETURN is terminal, so unlike WITH it doesn't need to *hide* anything -- its own aliases
        // are additionally visible to its own ORDER BY (real Cypher allows `RETURN a.x AS n ORDER
        // BY n`), layered on top of (not replacing) the incoming scope.
        let mut combined = scope.clone();
        // Only *aliased* items are duplicate-checked here (unlike `bind_with_clause`, which tracks
        // every item's effective output name, aliased or not) -- deliberately narrower: this check
        // exists solely to keep `combined` (ORDER BY/SKIP/LIMIT's extra visibility into RETURN's own
        // aliases) unambiguous, not to guarantee RETURN's result columns are uniquely named.
        // `RETURN a, a` and `RETURN a, a.age AS a` both bind successfully -- two columns sharing a
        // display name is a presentation concern for a later slice (result-set column naming), not
        // a name-*resolution* bug: nothing here silently drops a binding or resolves a reference
        // incorrectly, since RETURN is terminal and introduces nothing into a further scope.
        let mut seen = HashSet::with_capacity(r.items.len());
        for item in &r.items {
            if let Some(alias) = &item.alias {
                if !seen.insert(alias.clone()) {
                    return Err(BindError::VariableAlreadyBound {
                        name: alias.clone(),
                        span: item.span,
                    });
                }
                let (slot, kind) = match &item.expr.kind {
                    // SAFETY: the loop above already ran `validate_expr(&item.expr, scope)` over
                    // this exact `item.expr` (a bare `Variable(name)`), whose `Variable` arm errors
                    // out if `name` isn't in `scope.by_name` -- so by the time we get here `name` is
                    // guaranteed present. This invariant depends on that validation loop running
                    // first and over this same `scope`; if either changes, this becomes a live panic
                    // risk instead of a truly-unreachable one.
                    ExprKind::Variable(name) => *scope
                        .by_name
                        .get(name)
                        .expect("validate_expr already confirmed this variable is in scope"),
                    _ => (self.fresh_slot(), ScopeKind::Other),
                };
                combined.by_name.insert(alias.clone(), (slot, kind));
            }
        }

        for oi in &r.order_by {
            Self::validate_expr(&oi.expr, &combined)?;
        }
        if let Some(skip) = &r.skip {
            Self::validate_row_count(skip, &combined, "SKIP")?;
        }
        if let Some(limit) = &r.limit {
            Self::validate_row_count(limit, &combined, "LIMIT")?;
        }

        Ok(BoundProjection {
            distinct: r.distinct,
            items: r.items.clone(),
            order_by: r.order_by.clone(),
            skip: r.skip.clone(),
            limit: r.limit.clone(),
            where_clause: None,
            introduces: Vec::new(),
            span: r.span,
        })
    }

    // ============================================================================================
    // Query parts + DDL.
    // ============================================================================================

    fn bind_segment(
        &mut self,
        seg: &Segment,
        scope: &Scope,
    ) -> Result<(PendingSegment, Scope), BindError> {
        let (unwind, scope) = self.bind_unwind_clause(&seg.unwind, scope)?;
        let carried: BTreeSet<Slot> = scope.by_name.values().map(|(slot, _)| *slot).collect();
        let carried_set: HashSet<Slot> = carried.iter().copied().collect();
        let (matches, pattern, after_matches_scope, owned_where_clauses) =
            self.bind_matches(&seg.matches, &scope)?;
        // Core-P6B ADR-082 clause 3: fold this part's own MATCH-origin nodes/edges into the
        // whole-query accumulator now. The final connectivity *decision* for this (or any) part is
        // deferred until every part in the statement has been folded in this same way (see
        // `bind_query`'s finalize pass) -- a later part's own components can retroactively affect an
        // earlier part's whole-query ceiling count, so no part's decision can be final until the
        // whole statement has been seen once.
        self.fold_into_whole_query_graph(&pattern);
        let mut inner_scope = after_matches_scope.clone();
        let writes = self.bind_writes(&seg.writes, &mut inner_scope)?;
        let name_scope = effective_scope(&inner_scope);
        let (projection, next_scope) = self.bind_with_clause(&seg.with_clause, &inner_scope)?;
        Ok((
            PendingSegment {
                unwind,
                matches,
                pattern,
                writes,
                carried_set,
                incoming_scope: scope.clone(),
                after_matches_scope,
                owned_where_clauses,
                projection: Some(projection),
                name_scope,
                carried,
                span: seg.span,
            },
            next_scope,
        ))
    }

    fn bind_final_part(
        &mut self,
        query: &Query,
        scope: &Scope,
    ) -> Result<PendingSegment, BindError> {
        let (unwind, scope) = self.bind_unwind_clause(&query.unwind, scope)?;
        let carried: BTreeSet<Slot> = scope.by_name.values().map(|(slot, _)| *slot).collect();
        let carried_set: HashSet<Slot> = carried.iter().copied().collect();
        let (matches, pattern, after_matches_scope, owned_where_clauses) =
            self.bind_matches(&query.matches, &scope)?;
        self.fold_into_whole_query_graph(&pattern);
        let mut inner_scope = after_matches_scope.clone();
        let writes = self.bind_writes(&query.writes, &mut inner_scope)?;
        let name_scope = effective_scope(&inner_scope);
        let projection = match &query.return_clause {
            Some(r) => Some(self.bind_return_clause(r, &inner_scope)?),
            None => None,
        };
        Ok(PendingSegment {
            unwind,
            matches,
            pattern,
            writes,
            carried_set,
            incoming_scope: scope.clone(),
            after_matches_scope,
            owned_where_clauses,
            projection,
            name_scope,
            carried,
            span: query.span,
        })
    }

    fn bind_query(&mut self, query: &Query) -> Result<BoundQuery, BindError> {
        let mut scope = Scope::default();
        let mut pending = Vec::with_capacity(query.segments.len() + 1);
        for seg in &query.segments {
            let (bound, next_scope) = self.bind_segment(seg, &scope)?;
            pending.push(bound);
            scope = next_scope;
        }
        pending.push(self.bind_final_part(query, &scope)?);

        // Core-P6B ADR-082 clause 3/5: every part has now folded its own MATCH-origin nodes/edges
        // into `self.whole_query_match_nodes`/`edges`, so the whole-query component structure is
        // finally complete (not a prefix) -- only now can any part's connectivity be finally
        // decided, in source order, propagating the first *connectivity* rejection exactly as
        // single-pass binding always has. This does change cross-category precedence versus the old
        // single-pass design: an ordinary bind error in a later part (e.g. an undefined variable) now
        // surfaces before an earlier part's connectivity error, because every part's matches/writes
        // are bound in the loop above -- and any of those calls can fail -- before this loop resolves
        // any part's connectivity at all. Source order is preserved only *within* the category of
        // connectivity errors, never across the two categories.
        let whole_query_components = compute_components(
            self.whole_query_match_nodes.iter().copied(),
            &self.whole_query_match_edges,
        );
        // Core-P6B ADR-082 clause 7/6 (Story 5 round-1 fix): the exclusion pass is only ever
        // *consulted* by `resolve_connectivity`'s `Bridge` arm, so it is only ever *computed* when
        // some part genuinely has one -- a statement with no `CreateClause` at all (axis A `NotInvoked`
        // everywhere) must leave the existing, unmodified clause-6 cap as the sole reason a no-bridge
        // statement's error, not merely as the sole reason its *result* goes unused. Cheaply checked
        // via the same `evaluate_axis_a` `resolve_connectivity` will call again per part -- a pure,
        // side-effect-free function, so evaluating it twice changes nothing but avoids doing clause-4's
        // (comparatively expensive) whole-query source-collection work in the common no-`CREATE` case.
        let any_bridge = pending.iter().any(|p| {
            matches!(
                evaluate_axis_a(&p.writes, &self.node_provenance, &whole_query_components),
                AxisAOutcome::Bridge { .. }
            )
        });
        // Core-P6B ADR-082 clause 4 (Story 4/5): computed once, over every part's already-bound state,
        // before any part's connectivity is resolved -- a component's exclusion depends on facts that
        // may live in a different part than the component itself (the flagship `d`/`a`/`b` shape's
        // value-anchor equalities live in a later part than `d`'s own binding).
        let excluded_components = if any_bridge {
            compute_axis_a_excluded_components(
                &pending,
                &self.node_provenance,
                &self.other_slot_sources,
                &whole_query_components,
            )
        } else {
            HashSet::new()
        };
        let mut segments = Vec::with_capacity(pending.len());
        // Core-P6B slice-1 holistic audit fix: ADR-082 clause 6's "at most one independently
        // value-anchored component when axis A never engages" is a WHOLE-QUERY cap, not a
        // per-part one -- `resolve_connectivity` runs once per part and cannot see a value anchor
        // an *earlier* part already spent on its own, unrelated component. `value_anchor_used`
        // threads that whole-query fact through the loop below, in source order, so a second
        // independent value-anchored component landing in a *different* `WITH`-separated part is
        // rejected exactly as the same pair would be if both sat in one part (already correctly
        // handled inside `resolve_connectivity` itself). Never consulted when `any_bridge` is
        // true: clause 6 states the cap applies only "when axis A never engages" at all, and axis
        // A's own whole-query ceiling (already implemented) governs component count in that case.
        let mut value_anchor_used = false;
        for mut p in pending {
            if !p.pattern.nodes.is_empty() {
                p.pattern.unsupported_independent_anchor = resolve_connectivity(
                    &p.pattern,
                    &p.carried_set,
                    &p.incoming_scope,
                    &p.after_matches_scope,
                    &p.owned_where_clauses,
                    &p.writes,
                    &self.node_provenance,
                    &whole_query_components,
                    &excluded_components,
                    any_bridge,
                    &mut value_anchor_used,
                    self.catalog,
                )?;
            }
            segments.push(BoundSegment {
                unwind: p.unwind,
                matches: p.matches,
                pattern: p.pattern,
                writes: p.writes,
                projection: p.projection,
                scope: p.name_scope,
                carried: p.carried,
                span: p.span,
            });
        }
        Ok(BoundQuery {
            segments,
            span: query.span,
        })
    }

    /// DDL names use the same lenient, `Option`-based resolution as a read pattern: `CREATE INDEX
    /// ON :Label(prop)` for a label/prop that doesn't exist yet is the ordinary case (you can index
    /// ahead of any data existing), not a bind error. Whether an index *actually* exists to drop is
    /// a stateful question against the index-job registry (`grax-storage`), not this trait's
    /// name-catalog lookup -- that check is slice 16's (index DDL execution), not this slice's.
    fn bind_create_index(
        &self,
        c: &CreateIndexStatement,
    ) -> Result<BoundCreateIndexStatement, BindError> {
        Ok(BoundCreateIndexStatement {
            label: self.resolve_label(&c.label)?,
            prop: self.resolve_propkey(&c.prop)?,
            // Retain the source spellings (Slice 04d): the name-aware storage primitive resolves or
            // interns them atomically, so execution needs no reverse lookup even when the ids above
            // bound as `Known`.
            source_label: c.label.clone(),
            source_prop: c.prop.clone(),
            span: c.span,
        })
    }

    fn bind_drop_index(
        &self,
        d: &DropIndexStatement,
    ) -> Result<BoundDropIndexStatement, BindError> {
        Ok(BoundDropIndexStatement {
            label: self.resolve_label(&d.label)?,
            prop: self.resolve_propkey(&d.prop)?,
            source_label: d.label.clone(),
            source_prop: d.prop.clone(),
            span: d.span,
        })
    }
}

/// The leftmost variable reference in `expr` and its span, or `None` if it reads none.
fn first_variable(expr: &Expr) -> Option<(&str, Span)> {
    match &expr.kind {
        ExprKind::Literal(_) | ExprKind::Parameter(_) | ExprKind::Wildcard => None,
        ExprKind::Variable(name) => Some((name, expr.span)),
        ExprKind::PropertyAccess(base, _) => first_variable(base),
        ExprKind::LabelTest(base, _) => first_variable(base),
        ExprKind::ListLiteral(items) => items.iter().find_map(first_variable),
        ExprKind::FunctionCall { args, .. } => args.iter().find_map(first_variable),
        ExprKind::Unary { expr, .. } => first_variable(expr),
        ExprKind::Binary { lhs, rhs, .. } => first_variable(lhs).or_else(|| first_variable(rhs)),
        ExprKind::IsNull { expr, .. } => first_variable(expr),
        ExprKind::InList { expr, list } => first_variable(expr).or_else(|| first_variable(list)),
    }
}

/// Drops [`ScopeKind`] (an internal-only bookkeeping detail) from a [`Scope`] snapshot, for
/// [`BoundSegment::scope`]'s public, plain name→[`Slot`] shape.
fn effective_scope(scope: &Scope) -> BTreeMap<String, Slot> {
    scope
        .by_name
        .iter()
        .map(|(name, (slot, _))| (name.clone(), *slot))
        .collect()
}

/// Core-P6B ADR-082 clause 4's recursive case (Story 5): every `MATCH`-origin node `Slot` `expr`
/// (transitively) reads, via a **full, any-`ExprKind` recursive walk** -- not the narrow, one-level
/// shape [`qualifying_carried_source`]/[`value_anchor_source_components`] recognize for an
/// *anchor's own* value-anchor equality. This is the walk clause 4 uses to compute a **freshly
/// computed** `WITH ... AS alias` item's own source-component set (`d.s + 1`, `f(d.s, $p)`, and `d.s`
/// alone must all read `{d}` identically) -- a bare `Variable` reference resolving to a node
/// contributes that node's slot directly; one resolving to an `Other` slot recursively expands
/// through `other_slot_sources`'s already-recorded entry for it (so a derivation chain of arbitrarily
/// many `WITH` hops composes for free, each hop's entry already containing everything the one before
/// it did); a carried edge, a literal, a parameter, and the bare `count(*)` wildcard contribute
/// nothing. Never called on the anchor equality itself -- only on the expression defining a fresh
/// `Other` slot.
fn expr_free_reference_node_slots(
    expr: &Expr,
    scope: &Scope,
    other_slot_sources: &HashMap<Slot, HashSet<Slot>>,
) -> HashSet<Slot> {
    let mut out = HashSet::new();
    collect_free_reference_node_slots(expr, scope, other_slot_sources, &mut out);
    out
}

fn collect_free_reference_node_slots(
    expr: &Expr,
    scope: &Scope,
    other_slot_sources: &HashMap<Slot, HashSet<Slot>>,
    out: &mut HashSet<Slot>,
) {
    match &expr.kind {
        ExprKind::Literal(_) | ExprKind::Parameter(_) | ExprKind::Wildcard => {}
        ExprKind::Variable(name) => match scope.by_name.get(name) {
            Some(&(slot, ScopeKind::Node)) => {
                out.insert(slot);
            }
            Some((slot, ScopeKind::Other)) => {
                if let Some(sources) = other_slot_sources.get(slot) {
                    out.extend(sources.iter().copied());
                }
            }
            Some((_, ScopeKind::Edge | ScopeKind::EdgeList)) | None => {}
        },
        ExprKind::PropertyAccess(base, _) | ExprKind::LabelTest(base, _) => {
            collect_free_reference_node_slots(base, scope, other_slot_sources, out);
        }
        ExprKind::ListLiteral(items) => {
            for item in items {
                collect_free_reference_node_slots(item, scope, other_slot_sources, out);
            }
        }
        ExprKind::FunctionCall { args, .. } => {
            for arg in args {
                collect_free_reference_node_slots(arg, scope, other_slot_sources, out);
            }
        }
        ExprKind::Unary { expr, .. } | ExprKind::IsNull { expr, .. } => {
            collect_free_reference_node_slots(expr, scope, other_slot_sources, out);
        }
        ExprKind::Binary { lhs, rhs, .. } => {
            collect_free_reference_node_slots(lhs, scope, other_slot_sources, out);
            collect_free_reference_node_slots(rhs, scope, other_slot_sources, out);
        }
        ExprKind::InList { expr, list } => {
            collect_free_reference_node_slots(expr, scope, other_slot_sources, out);
            collect_free_reference_node_slots(list, scope, other_slot_sources, out);
        }
    }
}

/// Core-P6B ADR-082 clause 1: does `expr` read a source axis-B's value-anchor clause admits — a
/// carried non-entity (`ScopeKind::Other`) variable, a one-level property access rooted in such a
/// variable, or a one-level property access rooted in an already-carried vertex
/// (`ScopeKind::Node`)? `scope` must be the *incoming* scope (what this part carried in), never the
/// post-pattern-binding scope -- a value-anchor source is by definition something carried from
/// outside this part, not a sibling bound within it. A carried edge (`ScopeKind::Edge`) never
/// qualifies (indexes are node-only, ADR-059, so an edge property can never seed a disconnected
/// component). No deeper chain (`r.a.b`) qualifies either -- only one property-access level.
fn qualifying_carried_source(
    expr: &Expr,
    scope: &Scope,
    catalog: &dyn Catalog,
) -> Result<Option<BoundValueAnchorSource>, StorageError> {
    Ok(match &expr.kind {
        ExprKind::Variable(name) => match scope.by_name.get(name) {
            Some(&(slot, ScopeKind::Other)) => Some(BoundValueAnchorSource::OtherSlot(slot)),
            _ => None,
        },
        ExprKind::PropertyAccess(base, field) => match &base.kind {
            ExprKind::Variable(name) => match scope.by_name.get(name) {
                Some(&(slot, ScopeKind::Other)) => Some(BoundValueAnchorSource::OtherField {
                    slot,
                    field: field.clone(),
                }),
                Some(&(slot, ScopeKind::Node)) => {
                    let property = match catalog.propkey_id(field)? {
                        Some(id) => BoundPropKey::Known(id),
                        None => BoundPropKey::Unknown(field.clone()),
                    };
                    Some(BoundValueAnchorSource::NodeProperty { slot, property })
                }
                _ => None,
            },
            _ => None,
        },
        _ => None,
    })
}

/// Does `expr`'s exact top AST node equate `slot` (via a bare-variable property access, checked
/// against `working_scope` so a name introduced by this same part's own pattern resolves) to a
/// qualifying carried source (checked against `incoming_scope`)? Checks both operand orderings --
/// ADR-082 says a value-anchor equality "equates the property to" a carried source, imposing no
/// operand order. Conjunctions and every other expression shape never qualify: nothing here should
/// wrongly recognize an equality merely *containing* the pattern, only one *being* it, matching the
/// binder-order requirement that this runs against the raw, as-written AST before any optimizer
/// rewrite could ever restructure it.
fn where_clause_anchor_source<'e>(
    expr: &'e Expr,
    slot: Slot,
    working_scope: &Scope,
) -> Option<(&'e str, &'e Expr)> {
    let ExprKind::Binary {
        op: BinaryOp::Eq,
        lhs,
        rhs,
    } = &expr.kind
    else {
        return None;
    };
    let side_names_slot = |side: &Expr| -> bool {
        let ExprKind::PropertyAccess(base, _) = &side.kind else {
            return false;
        };
        let ExprKind::Variable(name) = &base.kind else {
            return false;
        };
        working_scope.by_name.get(name).map(|(s, _)| *s) == Some(slot)
    };
    if side_names_slot(lhs) {
        let ExprKind::PropertyAccess(_, property) = &lhs.kind else {
            unreachable!("side_names_slot accepted only a property access")
        };
        return Some((property, rhs));
    }
    if side_names_slot(rhs) {
        let ExprKind::PropertyAccess(_, property) = &rhs.kind else {
            unreachable!("side_names_slot accepted only a property access")
        };
        return Some((property, lhs));
    }
    None
}

/// Does any node in this component qualify for ADR-082 clause 1's value-anchor admission -- an
/// inline property-map entry, or an associated top-level `WHERE` equality? Checks every
/// [`BoundNode`] occurrence for a member slot (a repeated-variable pattern can bind the same slot
/// more than once, each occurrence with its own inline props). A `WHERE` clause may anchor a slot
/// only when that slot is among the node slots its **own** `MatchClause` introduced -- ADR-082's
/// "that node's own `MatchClause.where_clause`" framing, not any `WHERE` clause anywhere in the
/// part. Returns the qualifying node's span for diagnostics.
struct ComponentValueAnchors {
    span: Span,
    facts: Vec<BoundValueAnchor>,
}

fn component_value_anchors(
    members: &[Slot],
    graph: &BoundPatternGraph,
    incoming_scope: &Scope,
    working_scope: &Scope,
    owned_where_clauses: &[(Expr, Vec<Slot>)],
    catalog: &dyn Catalog,
) -> Result<Option<ComponentValueAnchors>, StorageError> {
    let mut first_span = None;
    let mut facts = Vec::new();
    for n in &graph.nodes {
        if !members.contains(&n.slot) {
            continue;
        }
        for (target, expr) in &n.props {
            let Some(source) = qualifying_carried_source(expr, incoming_scope, catalog)? else {
                continue;
            };
            first_span.get_or_insert(n.span);
            if let BoundPropKey::Known(target_property) = target {
                facts.push(BoundValueAnchor {
                    target_slot: n.slot,
                    target_property: *target_property,
                    source,
                    span: n.span,
                });
            }
        }
        for (where_expr, own_slots) in owned_where_clauses {
            if !own_slots.contains(&n.slot) {
                continue;
            }
            let Some((target_name, source_expr)) =
                where_clause_anchor_source(where_expr, n.slot, working_scope)
            else {
                continue;
            };
            let Some(source) = qualifying_carried_source(source_expr, incoming_scope, catalog)?
            else {
                continue;
            };
            first_span.get_or_insert(n.span);
            if let Some(target_property) = catalog.propkey_id(target_name)? {
                facts.push(BoundValueAnchor {
                    target_slot: n.slot,
                    target_property,
                    source,
                    span: n.span,
                });
            }
        }
    }
    Ok(first_span.map(|span| ComponentValueAnchors { span, facts }))
}

/// Core-P6B ADR-082 clause 4, both the **direct** case (Story 4) and the **recursive**, `WITH`-derived
/// case (Story 5): if `expr` is exactly one of clause 1's own admitted value-anchor shapes -- a bare
/// `Variable` resolving to a carried `ScopeKind::Other` slot, or a one-level property access rooted in
/// a `Variable` resolving to a carried `Other` or **node** slot (mirroring
/// [`qualifying_carried_source`]'s exact shape; a deeper chain never qualifies, same as there) --
/// returns every whole-query component the reference (transitively) derives from. A node reference
/// contributes its own single component directly; an `Other` reference expands through
/// `other_slot_sources`'s already-recorded entry for it (built by `bind_with_clause` via
/// [`expr_free_reference_node_slots`]'s full recursive walk over that alias's *own* defining
/// expression), which is how a derivation chain of arbitrarily many `WITH` hops composes correctly.
/// Note this function's own top-level shape match is deliberately **not** recursive -- clause 1 itself
/// never admits a value-anchor equality whose RHS is a deep chain, so allowing one here would exclude
/// components clause 1 would never even let anchor in the first place.
fn value_anchor_source_components(
    expr: &Expr,
    incoming_scope: &Scope,
    other_slot_sources: &HashMap<Slot, HashSet<Slot>>,
    whole_query_components: &[Vec<Slot>],
) -> Vec<usize> {
    let owning_component = |slot: Slot| -> Option<usize> {
        whole_query_components
            .iter()
            .position(|members| members.contains(&slot))
    };
    let raw_slots: HashSet<Slot> = match &expr.kind {
        ExprKind::Variable(name) => match incoming_scope.by_name.get(name) {
            Some((slot, ScopeKind::Other)) => {
                other_slot_sources.get(slot).cloned().unwrap_or_default()
            }
            _ => HashSet::new(),
        },
        ExprKind::PropertyAccess(base, _) => match &base.kind {
            ExprKind::Variable(name) => match incoming_scope.by_name.get(name) {
                Some(&(slot, ScopeKind::Node)) => HashSet::from([slot]),
                Some((slot, ScopeKind::Other)) => {
                    other_slot_sources.get(slot).cloned().unwrap_or_default()
                }
                _ => HashSet::new(),
            },
            _ => HashSet::new(),
        },
        _ => HashSet::new(),
    };
    raw_slots.into_iter().filter_map(owning_component).collect()
}

/// Mirrors [`where_clause_anchor_source`]'s exact equality-shape/operand-order test, but returns every
/// qualifying source's whole-query component(s) (via [`value_anchor_source_components`]) instead of a
/// bare `bool` -- used only by the clause-4 exclusion pass, never by axis-B admission itself.
fn where_clause_source_components(
    expr: &Expr,
    slot: Slot,
    incoming_scope: &Scope,
    working_scope: &Scope,
    other_slot_sources: &HashMap<Slot, HashSet<Slot>>,
    whole_query_components: &[Vec<Slot>],
) -> Vec<usize> {
    let ExprKind::Binary {
        op: BinaryOp::Eq,
        lhs,
        rhs,
    } = &expr.kind
    else {
        return Vec::new();
    };
    let side_names_slot = |side: &Expr| -> bool {
        let ExprKind::PropertyAccess(base, _) = &side.kind else {
            return false;
        };
        let ExprKind::Variable(name) = &base.kind else {
            return false;
        };
        working_scope.by_name.get(name).map(|(s, _)| *s) == Some(slot)
    };
    if side_names_slot(lhs) {
        return value_anchor_source_components(
            rhs,
            incoming_scope,
            other_slot_sources,
            whole_query_components,
        );
    }
    if side_names_slot(rhs) {
        return value_anchor_source_components(
            lhs,
            incoming_scope,
            other_slot_sources,
            whole_query_components,
        );
    }
    Vec::new()
}

/// Core-P6B ADR-082 clause 4: every whole-query component that `node`'s own inline property map or
/// its owned `WHERE` equality (transitively) reads a value derived from -- including, if it occurs,
/// `node`'s *own* component (a repeated-variable re-match can read its own already-carried self, e.g.
/// `MATCH (d) MATCH (d {key: d.key})`). This function does **not** filter that self-reference case out
/// -- clause 4(b)'s "some *other* component" restriction is enforced by the caller
/// (`compute_axis_a_excluded_components`), which knows `node`'s own owning component and this function
/// does not need to. Mirrors [`component_value_anchors`]'s own node-level walk (inline props, then
/// the owned `WHERE` equality), but collects **every** qualifying source rather than stopping at the
/// first -- a node can carry more than one qualifying inline property (each potentially reading a
/// *different* upstream component, or the same `Other` alias deriving from several), and an early
/// return would silently drop every source after the first, wrongly leaving a genuinely-excludable
/// component counted. Returns the *sources'* components, never `node`'s own span.
fn node_value_anchor_source_components(
    node: &BoundNode,
    incoming_scope: &Scope,
    working_scope: &Scope,
    owned_where_clauses: &[(Expr, Vec<Slot>)],
    other_slot_sources: &HashMap<Slot, HashSet<Slot>>,
    whole_query_components: &[Vec<Slot>],
) -> Vec<usize> {
    let mut sources = Vec::new();
    for (_, expr) in &node.props {
        sources.extend(value_anchor_source_components(
            expr,
            incoming_scope,
            other_slot_sources,
            whole_query_components,
        ));
    }
    for (w, own_slots) in owned_where_clauses {
        if !own_slots.contains(&node.slot) {
            continue;
        }
        sources.extend(where_clause_source_components(
            w,
            node.slot,
            incoming_scope,
            working_scope,
            other_slot_sources,
            whole_query_components,
        ));
    }
    sources
}

/// Core-P6B ADR-082 clause 4: the whole-query set of component indices excluded from axis A's
/// counting -- pure upstream driving context, not a sibling anchor. Called **once** by `bind_query`'s
/// Phase 2, immediately after `whole_query_components` itself is computed, over every part's already-
/// bound (but not yet connectivity-resolved) state. A component is excluded when **both**: (a) no node
/// it owns is touched, as a `CreateClause` path endpoint, by **any** `CreateClause` anywhere in the
/// whole statement (not only ones that individually qualify as an axis-A bridge); and (b) at least one
/// *other* component's value-anchor equality (transitively) reads a value derived from it -- direct
/// (Story 4) or through arbitrarily many `WITH` hops (Story 5's recursive case -- see
/// [`node_value_anchor_source_components`]). Because (a) is a precondition, an excluded component can
/// never simultaneously be one `evaluate_axis_a` finds "touched" -- so this exclusion only ever
/// changes the **ceiling** comparison in `resolve_connectivity`, never the invocation-touch test
/// itself, which needs no change at all.
fn compute_axis_a_excluded_components(
    pending: &[PendingSegment],
    node_provenance: &HashMap<Slot, Provenance>,
    other_slot_sources: &HashMap<Slot, HashSet<Slot>>,
    whole_query_components: &[Vec<Slot>],
) -> HashSet<usize> {
    let owning_component = |slot: Slot| -> Option<usize> {
        whole_query_components
            .iter()
            .position(|members| members.contains(&slot))
    };

    let mut touched_by_any_create: HashSet<usize> = HashSet::new();
    let mut value_anchor_sources: HashSet<usize> = HashSet::new();
    for p in pending {
        for w in &p.writes {
            let BoundWriteClause::Create(create) = w else {
                continue;
            };
            for path in &create.patterns {
                let mut note_if_match_reused = |binding: &NodeBinding| {
                    if let NodeBinding::Reused(slot) = *binding {
                        if node_provenance.get(&slot) == Some(&Provenance::Match) {
                            if let Some(idx) = owning_component(slot) {
                                touched_by_any_create.insert(idx);
                            }
                        }
                    }
                };
                note_if_match_reused(&path.start.binding);
                for (_, node) in &path.steps {
                    note_if_match_reused(&node.binding);
                }
            }
        }
        for n in &p.pattern.nodes {
            // ADR-082 clause 4(b) requires "some *other*" -- of the whole-query match-graph's own
            // (clauses 2/3's MATCH-origin-only) components. A `CreateClause`-origin node re-matched
            // later (e.g. `CREATE (x) WITH x MATCH (x {key: d.key})`) was never itself one of those
            // components -- `owning_component` returns `None` for it -- so it can never be the
            // "anchoring" side of a clause-4(b) dependency at all; skip it entirely rather than let
            // every source vacuously satisfy an `Option`-vs-`Option` inequality against `None`.
            let Some(target) = owning_component(n.slot) else {
                continue;
            };
            // Clause 4(b) says "some *other* component" -- a node's own inline property or `WHERE`
            // equality can, in principle, re-read its *own* already-carried self (a repeated-variable
            // re-match with an inline filter, e.g. `MATCH (d) MATCH (d {key: d.key})`); that is not
            // upstream driving context for anything, so a source equal to the anchoring node's own
            // component is never collected.
            for idx in node_value_anchor_source_components(
                n,
                &p.incoming_scope,
                &p.after_matches_scope,
                &p.owned_where_clauses,
                other_slot_sources,
                whole_query_components,
            ) {
                if idx != target {
                    value_anchor_sources.insert(idx);
                }
            }
        }
    }
    value_anchor_sources
        .difference(&touched_by_any_create)
        .copied()
        .collect()
}

/// Plain BFS connected-components over an explicit node/edge list -- shared by the per-part
/// connectivity test and the whole-query ceiling count (Core-P6B ADR-082 clause 3), which differ
/// only in which nodes/edges they run over, never in the BFS itself.
fn compute_components(nodes: impl Iterator<Item = Slot>, edges: &[(Slot, Slot)]) -> Vec<Vec<Slot>> {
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
    let mut components: Vec<Vec<Slot>> = Vec::new();
    for &n in &node_list {
        if visited.contains(&n) {
            continue;
        }
        let mut members = Vec::new();
        let mut queue = VecDeque::from([n]);
        visited.insert(n);
        while let Some(cur) = queue.pop_front() {
            members.push(cur);
            for &next in adjacency.get(&cur).into_iter().flatten() {
                if visited.insert(next) {
                    queue.push_back(next);
                }
            }
        }
        components.push(members);
    }
    components
}

/// Core-P6B ADR-082 clause 5's admission outcome for a part's `writes`, computed against the
/// **final**, whole-query component structure (never a prefix of it). `NotInvoked` means no
/// `CreateClause` in this part structurally touches two or more topologically disjoint counted
/// components at all -- ordinary axis-B/carried-identity handling applies, unaffected. `Malformed`
/// means axis A **was** invoked (some `CreateClause` does touch two or more disjoint components) but
/// the exact one-hop, single-path, single-clause qualifying shape does not hold -- ADR-082 clause 5's
/// own "always rejected" language for this case: once invoked, the outcome is admit-or-reject, never
/// a silent fall-through to axis B (a component axis-A already claimed cannot be independently
/// rescued by axis B's unrelated value-anchor test). `Bridge` is the genuine, exactly-two-component,
/// one-hop qualifying shape, still subject to the (Story 4 exclusion-aware) ceiling check in
/// `resolve_connectivity`. The two touched endpoint slots are retained for the structured admission
/// handoff; later planning must not rediscover them from the CREATE clause.
enum AxisAOutcome {
    NotInvoked,
    Malformed { span: Span },
    Bridge { span: Span, endpoints: (Slot, Slot) },
}

/// Evaluates axis-A's *invocation* test (ADR-082 clause 5) **per `CreateClause`**, not aggregated
/// across every `CreateClause` in `writes`: invocation requires that some *single* `CreateClause`
/// structurally touch (as `path.start`, or a step's own node -- never a property *value* reference
/// elsewhere, per clause 4's "not touching X's pattern" distinction) two or more `Reused`,
/// `Provenance::Match` node slots that resolve to different components of `whole_query_components`.
/// Two sibling `CreateClause`s that each touch only *one* component (e.g. `CREATE (a)-[:R]->()
/// CREATE (b)-[:S]->()` where `a` and `b` sit in different components) never invoke axis A at all --
/// each clause is independently a no-op for this test, so the whole part correctly falls through to
/// axis B, even though the two clauses' touched slots *would* span two components if wrongly summed
/// together. If some single clause does invoke, the *shape* is then checked for the narrow
/// qualifying case (that clause is the part's only `CreateClause`, with one pattern, one step, and
/// exactly two touched components) -- anything else invoked-but-not-qualifying is `Malformed`, never
/// treated as "no bridge found."
fn evaluate_axis_a(
    writes: &[BoundWriteClause],
    node_provenance: &HashMap<Slot, Provenance>,
    whole_query_components: &[Vec<Slot>],
) -> AxisAOutcome {
    let owning_component = |slot: Slot| -> Option<usize> {
        whole_query_components
            .iter()
            .position(|members| members.contains(&slot))
    };

    let create_count = writes
        .iter()
        .filter(|w| matches!(w, BoundWriteClause::Create(_)))
        .count();

    struct Invocation {
        total_patterns: usize,
        total_steps: usize,
        touched: Vec<(Slot, Span)>,
        distinct_components: Vec<usize>,
    }

    let mut invoking: Option<Invocation> = None;
    for w in writes {
        let BoundWriteClause::Create(create) = w else {
            continue;
        };
        let mut total_patterns = 0usize;
        let mut total_steps = 0usize;
        let mut touched: Vec<(Slot, Span)> = Vec::new();
        for path in &create.patterns {
            total_patterns += 1;
            total_steps += path.steps.len();
            let mut push_if_match_reused = |binding: &NodeBinding| {
                if let NodeBinding::Reused(slot) = *binding {
                    if node_provenance.get(&slot) == Some(&Provenance::Match) {
                        touched.push((slot, path.span));
                    }
                }
            };
            push_if_match_reused(&path.start.binding);
            for (_, node) in &path.steps {
                push_if_match_reused(&node.binding);
            }
        }
        let mut distinct_components: Vec<usize> = Vec::new();
        for &(slot, _) in &touched {
            if let Some(idx) = owning_component(slot) {
                if !distinct_components.contains(&idx) {
                    distinct_components.push(idx);
                }
            }
        }
        if distinct_components.len() < 2 {
            // This clause alone touches at most one component -- not itself a cross-component
            // bridge (an ordinary connected/carried-identity CREATE, or a CREATE touching only one
            // disjoint component with no second to bridge to). This clause does not invoke axis A,
            // regardless of what any sibling CreateClause separately touches.
            continue;
        }
        if invoking.is_some() {
            // A second, independently invoking CreateClause -- two clauses each bridging two
            // components is never the single-clause qualifying shape; malformed, not "no bridge."
            return AxisAOutcome::Malformed { span: touched[0].1 };
        }
        invoking = Some(Invocation {
            total_patterns,
            total_steps,
            touched,
            distinct_components,
        });
    }

    let Some(invocation) = invoking else {
        return AxisAOutcome::NotInvoked;
    };

    // Invoked by exactly one clause. Now check the exact qualifying shape: that clause is the
    // part's *only* CreateClause, with one pattern, one step, and exactly two touched slots
    // resolving to exactly two distinct components.
    let qualifies = create_count == 1
        && invocation.total_patterns == 1
        && invocation.total_steps == 1
        && invocation.touched.len() == 2
        && invocation.distinct_components.len() == 2;
    if !qualifies {
        return AxisAOutcome::Malformed {
            span: invocation.touched[0].1,
        };
    }
    let (first, span) = invocation.touched[0];
    let (second, _) = invocation.touched[1];
    AxisAOutcome::Bridge {
        span,
        endpoints: (first, second),
    }
}

/// Replaces `check_connectivity` (Story 1). ADR-082 clauses 2/3/4/5/6/7/8/9: evaluates axis-A
/// admission (a `CreateClause` bridging two whole-query-disjoint, `MATCH`-origin components,
/// regardless of which part(s) each endpoint's component was originally matched in -- Story 3) before
/// falling back to Story 1's per-part axis-B/carried-identity handling, and re-scopes axis-B's
/// clause-6 cap to apply only when axis A was never invoked at all -- once invoked, the outcome is
/// admit or reject, never a fall-through to axis B (see [`AxisAOutcome`]). `writes` (this part's
/// already-bound write clauses), `whole_query_components` (the **final**, whole-statement component
/// structure, computed once by `bind_query` after every part has folded in), and
/// `excluded_components` (Story 4: the whole-query component indices clause 4 excludes from the
/// ceiling -- computed once by `compute_axis_a_excluded_components`) are the new inputs beyond
/// Story 1's `check_connectivity`; the per-part component BFS and the value-anchor helpers are
/// otherwise unchanged in behavior.
///
/// Core-P6B slice-1 holistic audit fix: `any_bridge` (whether *any* part in the whole query
/// invokes a qualifying axis-A bridge -- computed once by `bind_query`) and `value_anchor_used`
/// (whether an *earlier* part, in source order, already spent ADR-082 clause 6's one-per-query
/// value-anchor allowance) make clause 6's cap a genuine whole-query property instead of a
/// per-part one -- see the call site's own doc for why a per-part-only cap under-rejects a
/// statement whose two independently value-anchored, no-bridge siblings sit in different
/// `WITH`-separated parts.
#[allow(clippy::too_many_arguments)]
fn resolve_connectivity(
    graph: &BoundPatternGraph,
    carried: &HashSet<Slot>,
    incoming_scope: &Scope,
    working_scope: &Scope,
    owned_where_clauses: &[(Expr, Vec<Slot>)],
    writes: &[BoundWriteClause],
    node_provenance: &HashMap<Slot, Provenance>,
    whole_query_components: &[Vec<Slot>],
    excluded_components: &HashSet<usize>,
    any_bridge: bool,
    value_anchor_used: &mut bool,
    catalog: &dyn Catalog,
) -> Result<Option<IndependentAnchorAdmission>, BindError> {
    let this_part_edges: Vec<(Slot, Slot)> = graph.edges.iter().map(|e| (e.from, e.to)).collect();
    let this_part_components =
        compute_components(graph.nodes.iter().map(|n| n.slot), &this_part_edges);

    let offending_span = |members: &[Slot]| -> Span {
        graph
            .nodes
            .iter()
            .find(|n| members.contains(&n.slot))
            .map(|n| n.span)
            .unwrap_or_else(|| {
                unreachable!("a component's members must contain at least its own BFS-seeding node")
            })
    };

    // Axis A: evaluated before any per-part rejection, per ADR-082 clause 7 -- regardless of
    // whether this part is carried-free or carried (clause 5 imposes no such restriction; the
    // frozen workload's own literal probe form, a *leading*, carried-free two-anchor CREATE, is
    // exactly this case).
    match evaluate_axis_a(writes, node_provenance, whole_query_components) {
        AxisAOutcome::NotInvoked => {}
        AxisAOutcome::Malformed { span } => {
            // ADR-082 clause 5: an invoked-but-non-qualifying bridge (multi-hop, multiple paths,
            // multiple CreateClauses, ...) is always rejected -- it must never silently fall through
            // to axis B, which would let an unrelated value-anchor test rescue a component axis A
            // already claimed and disqualified.
            return Err(BindError::PatternNotConnected { span });
        }
        AxisAOutcome::Bridge { span, endpoints } => {
            // ADR-082 clause 4: a component excluded as pure upstream driving context (its own
            // pattern untouched by any CreateClause, and read only as another component's
            // value-anchor source) never counts toward the ceiling.
            let effective_component_count = whole_query_components
                .iter()
                .enumerate()
                .filter(|(idx, _)| !excluded_components.contains(idx))
                .count();
            if effective_component_count > 2 {
                // ADR-082 clause 5: an unused (non-excluded) third component anywhere in the whole
                // statement still trips the ceiling, unconditionally -- never falls back to axis B
                // instead.
                return Err(BindError::PatternNotConnected { span });
            }
            // ADR-082 clause 8 (Story 3): a bridge's two endpoints need not both be represented in
            // *this* part's own graph -- the whole-query union already crosses `WITH` boundaries, and
            // `writes` is already scoped to the one part that lexically contains this qualifying
            // CreateClause, so no further part-locality check is needed.
            let mut value_anchors = Vec::new();
            for members in &this_part_components {
                if members.iter().any(|slot| carried.contains(slot)) {
                    continue;
                }
                if let Some(component) = component_value_anchors(
                    members,
                    graph,
                    incoming_scope,
                    working_scope,
                    owned_where_clauses,
                    catalog,
                )? {
                    value_anchors.extend(component.facts);
                }
            }
            return Ok(Some(IndependentAnchorAdmission {
                span,
                bridge: Some(endpoints),
                value_anchors,
            }));
        }
    }

    // Story 1's per-part axis-B / carried-identity handling -- reached only when axis A was never
    // invoked at all for this part.
    if carried.is_empty() {
        if let Some(extra) = this_part_components.get(1) {
            return Err(BindError::PatternNotConnected {
                span: offending_span(extra),
            });
        }
        return Ok(None);
    }

    let mut value_anchor: Option<ComponentValueAnchors> = None;
    for members in &this_part_components {
        if members.iter().any(|s| carried.contains(s)) {
            continue;
        }
        match component_value_anchors(
            members,
            graph,
            incoming_scope,
            working_scope,
            owned_where_clauses,
            catalog,
        )? {
            Some(found) if value_anchor.is_none() => value_anchor = Some(found),
            Some(found) => {
                // ADR-082 clause 6: at most one independently value-anchored component when no
                // axis-A bridge exists (already ruled out above) -- a second one is reported, not
                // the first, matching this function's existing report-the-offending-one precedent.
                return Err(BindError::PatternNotConnected { span: found.span });
            }
            None => {
                return Err(BindError::PatternNotConnected {
                    span: offending_span(members),
                });
            }
        }
    }
    // ADR-082 clause 6, whole-query: at most one independently value-anchored component across
    // the *entire* statement when axis A never engages anywhere in it (`!any_bridge`) -- a second
    // one is rejected here even when it lives in a different, `WITH`-separated part than the
    // first (the within-one-part duplicate is already caught by the loop above). Never enforced
    // when `any_bridge` is true: clause 6 states this cap applies only when axis A never engages,
    // and axis A's own whole-query ceiling governs total component count in that case instead.
    if let Some(found) = value_anchor {
        if !any_bridge {
            if *value_anchor_used {
                return Err(BindError::PatternNotConnected { span: found.span });
            }
            *value_anchor_used = true;
        }
        return Ok(Some(IndependentAnchorAdmission {
            span: found.span,
            bridge: None,
            value_anchors: found.facts,
        }));
    }
    Ok(None)
}

#[cfg(test)]
mod unwind_scope_kind_tests {
    use super::*;

    struct NoCatalog;

    impl Catalog for NoCatalog {
        fn label_id(&self, _name: &str) -> Result<Option<LabelId>, StorageError> {
            Ok(None)
        }
        fn label_name(&self, _id: LabelId) -> Result<Option<String>, StorageError> {
            Ok(None)
        }
        fn reltype_id(&self, _name: &str) -> Result<Option<RelTypeId>, StorageError> {
            Ok(None)
        }
        fn reltype_name(&self, _id: RelTypeId) -> Result<Option<String>, StorageError> {
            Ok(None)
        }
        fn propkey_id(&self, _name: &str) -> Result<Option<PropKeyId>, StorageError> {
            Ok(None)
        }
        fn propkey_name(&self, _id: PropKeyId) -> Result<Option<String>, StorageError> {
            Ok(None)
        }
    }

    /// An `UNWIND`-bound output name is an ordinary
    /// `ScopeKind::Other` carried value slot, the same kind a computed `WITH ... AS alias` mints --
    /// never `Node`/`Edge`. `ScopeKind` is private to this module, so only an internal test can
    /// observe it directly (external tests can only prove the externally-visible `Slot`/provenance
    /// consequences of this, e.g. `phase6b_slice4a.rs`'s slot-freshness and provenance-preservation
    /// tests).
    #[test]
    fn bind_unwind_clause_binds_the_output_name_as_scope_kind_other() {
        let catalog = NoCatalog;
        let mut binder = Binder::new(&catalog);
        let scope = Scope::default();
        let unwind = UnwindClause {
            source: Expr {
                kind: ExprKind::Parameter("rows".to_string()),
                span: Span::new(0, 5),
            },
            name: "r".to_string(),
            name_span: Span::new(6, 7),
            span: Span::new(0, 7),
        };

        let (bound, next_scope) = binder
            .bind_unwind_clause(&Some(unwind), &scope)
            .expect("a bare `$rows` source and a fresh name always bind");

        let bound = bound.expect("Some(unwind) input always yields Some(BoundApplyUnwind)");
        assert!(
            next_scope.by_name.get("r") == Some(&(bound.slot, ScopeKind::Other)),
            "an UNWIND-bound name must be scoped as an ordinary carried value (ScopeKind::Other), \
             never Node/Edge"
        );
    }
}
