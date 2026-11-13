//! Slice 3: graph pattern AST — node/relationship patterns and the paths they chain into
//! (`plan/4/phase-4-query-language.md` scope: "node patterns `(v:Label {k: val})`, relationship
//! patterns `-[v:TYPE {k: val}]->`, `<-[..]-`, `-[..]-`, and variable-length `-[:TYPE*min..max]->`").
//! A separate concern from `ast.rs`'s expression grammar — patterns describe graph *shape* to
//! match, expressions describe *values* — even though property-map values and `WHERE` reuse the
//! same [`crate::Expr`].
//!
//! **Purely syntactic, like the rest of the parser so far**: whether a pattern is actually
//! connected (ADR-066), whether `Expand` vs `ExpandInto` applies to a given relationship step (a
//! *physical planner* decision made after seed selection, `plan/4/phase-4-query-language.md` design
//! detail step 6), and what `min`/`max` default to when omitted from `*min..max` are all binder/
//! planner questions (later slices) — this module only records what the source text says.

use crate::span::Span;
use crate::Expr;

/// `(variable? :Label* {k: v, …}?)`. `variable`/`labels` are `None`/empty for an anonymous node
/// (`()`, `(:Label)`).
#[derive(Clone, Debug)]
pub struct NodePattern {
    pub variable: Option<String>,
    pub labels: Vec<String>,
    /// An ordered `(key, value)` list, not a map — insertion order carries no meaning, but nothing
    /// here needs a map's lookup, and duplicate-key rejection is a binder concern, not a parse-time
    /// one.
    pub props: Vec<(String, Expr)>,
    pub span: Span,
}

/// Which way a relationship pattern's arrow points, *relative to the node pattern immediately to
/// its left* in the source text (`(a)<-[r]-(b)`: `Incoming` relative to `a`, meaning the edge's
/// source is `b`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Direction {
    /// `(a)-[r]->(b)`.
    Outgoing,
    /// `(a)<-[r]-(b)`.
    Incoming,
    /// `(a)-[r]-(b)` — either direction matches.
    Either,
}

/// The syntactic content of `*min..max` (or `*`, `*N`, `*..M`, `*N..`) — `None` on either side
/// means "not written," not a resolved default. `plan/4/phase-4-query-language.md`'s
/// `VarLengthExpand` takes concrete `usize` bounds; resolving `None` (e.g. a bare `*`'s min
/// defaults to 1 in Cypher) is the binder's job.
#[derive(Clone, Copy, Debug)]
pub struct VarLength {
    pub min: Option<i64>,
    pub max: Option<i64>,
}

/// `-[variable? :TYPE? (*min..max)? {k: v, …}?]-`, with [`Direction`] carried by which arrowhead(s)
/// (if any) were present.
#[derive(Clone, Debug)]
pub struct RelPattern {
    pub variable: Option<String>,
    pub rel_type: Option<String>,
    pub direction: Direction,
    /// `None` for a fixed-length (single-hop) relationship; `Some` for `-[:T*...]-`.
    pub var_length: Option<VarLength>,
    pub props: Vec<(String, Expr)>,
    pub span: Span,
}

/// A chain of node patterns joined by relationship patterns: `(a)-[r1]->(b)-[r2]->(c)`. Cycles and
/// repeated variables (`(a)-[:R]->(a)`) are ordinary paths at this layer — nothing here decides
/// `Expand` vs `ExpandInto`, so there is no special "back-edge" representation; that classification
/// happens post-seed-selection in the physical planner (later slice).
#[derive(Clone, Debug)]
pub struct PatternPath {
    pub start: NodePattern,
    pub steps: Vec<(RelPattern, NodePattern)>,
    pub span: Span,
}
