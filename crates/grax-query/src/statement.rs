//! The statement-level AST — `MATCH`/`WHERE`/`RETURN` (slice 3), extended in slice 4 with `WITH`
//! chaining, the `EXPLAIN`/`PROFILE` statement-modifier prefix (ADR-064), and `CREATE`/`DROP INDEX`
//! DDL syntax; extended in slice 5 with the write clauses (`CREATE`/`SET`/`REMOVE`/`DELETE`/`DETACH
//! DELETE`) that can follow a segment's `MATCH`* run.
//!
//! [`Statement`] keeps growing variants as later slices add statement kinds — not speculative
//! scaffolding: every addition here is a statement kind the language is already
//! committed to supporting.

use std::fmt;

use crate::pattern::PatternPath;
use crate::span::Span;
use crate::Expr;

/// The top-level parse result: an optional `EXPLAIN`/`PROFILE` prefix wrapping the statement it
/// modifies. A flat `{ modifier, statement }` pair rather than `Statement::Explain(Box<Statement>)`
/// — both are equally faithful to ADR-064's "wraps the inner statement" framing, but the flat shape
/// makes "at most one modifier" a structural guarantee instead of something the parser merely
/// happens to uphold (a wrapping-variant `Statement` could otherwise nest `Explain(Profile(...))`,
/// which isn't valid syntax).
#[derive(Clone, Debug)]
pub struct ParsedStatement {
    pub modifier: Option<StatementModifier>,
    pub statement: Statement,
    pub span: Span,
}

impl ParsedStatement {
    /// The effective [`StatementClass`], derived on demand from `modifier` and `statement`.
    ///
    /// This is a *derived accessor*, not a stored field: it keeps one source of truth (the AST) and
    /// so cannot drift the way a duplicated mutable class field would if a caller mutated this
    /// currently-public struct after construction.
    ///
    /// It takes the inner statement's own class (a private `Statement::class` helper that scans
    /// every segment), then applies the modifier exactly once: `EXPLAIN` overrides to [`StatementClass::Read`]
    /// (ADR-064 — it plans without executing), while `PROFILE` and the absence of a modifier both
    /// return the inner class unchanged (PROFILE executes and inherits the wrapped statement).
    pub fn class(&self) -> StatementClass {
        match self.modifier {
            Some(StatementModifier::Explain) => StatementClass::Read,
            Some(StatementModifier::Profile) | None => self.statement.class(),
        }
    }
}

/// `EXPLAIN`/`PROFILE`, the optional leading keyword ADR-064 parses as a statement modifier.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum StatementModifier {
    /// Plan-only, side-effect-free (design detail step 7's `EXPLAIN` semantics, ADR-064).
    ///
    /// **This is enforced at execution time, not merely parsed.** Within this crate,
    /// [`crate::execute_dispatched_statement`] (and [`crate::execute_statement`] through it) already
    /// render an `EXPLAIN` rather than driving it, rolling back an `EXPLAIN`-wrapped write
    /// unexecuted. Phase 6 Slice 6a extended the same guarantee outward through two new facade
    /// boundaries — `grax::Session::run_statement_controlled` and
    /// `grax::WriteTxn::run_statement_controlled`, which plan over a read snapshot or over the
    /// caller's own uncommitted transaction view and never invoke an executor — and through
    /// `grax-cli`'s idle-worker and active-backend consumers of those two.
    ///
    /// The *retained row-only* facade entry points (`Session::run`/`run_controlled`/`stream`,
    /// `ReadTxn::run`/`stream`, `WriteTxn::run`/`run_controlled`) reject the prefix outright instead,
    /// permanently and by design, and each names its outcome-capable alternative in the rejection.
    ///
    /// (An earlier revision of this doc said a "later slice" would make the guarantee true at
    /// execution time; a subsequent one over-corrected by claiming this crate only parses the
    /// prefix. Both were wrong — see above.)
    Explain,
    /// Executes the statement and annotates it with per-operator rows/work counters.
    Profile,
}

/// The effective execution class of a parsed statement, derived **purely from syntax** — the single
/// canonical decision later lane dispatch consumes. A caller holding one [`ParsedStatement`] gets
/// this via [`ParsedStatement::class`] with no catalog, database, transaction, parameter map,
/// planner, executor, or source-text reparse: every fact it needs is already in the AST.
///
/// It deliberately describes *what the statement's syntax is*, not a client's authorization or
/// transport mode — there is intentionally no `Auto`/`ReadOnly`/`WriteAllowed` request mode here.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum StatementClass {
    /// A query whose every part and `WITH`-terminated segment is free of write clauses, **or** any
    /// `EXPLAIN <statement>`: EXPLAIN plans without executing (ADR-064), so it is read-class even
    /// when it wraps a mutation or DDL.
    Read,
    /// A query carrying at least one `CREATE`/`SET`/`REMOVE`/`DELETE` clause in any part or segment.
    Write,
    /// `CREATE INDEX`/`DROP INDEX`. Kept distinct from [`StatementClass::Write`] because it is
    /// auto-commit-only (ADR-029) and produces a different public outcome, even though both
    /// eventually serialize through a writer-capable path.
    Ddl,
}

#[derive(Clone, Debug)]
pub enum Statement {
    /// Boxed since slice 5's write clauses (`writes: Vec<WriteClause>`, each holding its own
    /// pattern/expression trees) made `Query` significantly larger than `CreateIndexStatement`/
    /// `DropIndexStatement` — without this, every `Statement` value would pay `Query`'s size
    /// regardless of which variant it actually holds (`clippy::large_enum_variant`).
    Query(Box<Query>),
    CreateIndex(CreateIndexStatement),
    DropIndex(DropIndexStatement),
}

impl Statement {
    pub fn span(&self) -> Span {
        match self {
            Statement::Query(q) => q.span,
            Statement::CreateIndex(c) => c.span,
            Statement::DropIndex(d) => d.span,
        }
    }

    /// This statement's class **ignoring** any `EXPLAIN`/`PROFILE` modifier — the modifier is
    /// applied by [`ParsedStatement::class`], the one canonical accessor. Crate-private on purpose:
    /// downstream consumes only the effective class, never this pre-modifier one.
    fn class(&self) -> StatementClass {
        match self {
            // Both DDL forms are auto-commit-only (ADR-029) and stay `Ddl`, distinct from `Write`.
            Statement::CreateIndex(_) | Statement::DropIndex(_) => StatementClass::Ddl,
            Statement::Query(q) => q.class(),
        }
    }
}

/// Zero or more `WITH`-terminated [`Segment`]s, then a final segment's `UNWIND`? `MATCH`*
/// `WriteClause`* ending in `RETURN` (or, if it has at least one write clause, ending right there
/// — see `return_clause`'s doc) — a segment is the run of clauses between `WITH` boundaries,
/// with the query's own end being the last boundary. Core-P6B sub-slice 4a adds the optional
/// leading/post-`WITH` `unwind` field below (ADR-082); it carries no `MATCH`/`WriteClause`
/// ordering of its own since it always opens the part, before either.
///
/// **`matches` may be empty** even in the first segment (`RETURN 1`, no `MATCH` at all) — slice 3
/// required at least one `MATCH` only because there was no `WITH` yet to justify a match-free
/// segment; that constraint's own stated reason no longer holds once `WITH` (slice 4) or a write
/// clause (slice 5, this one) can start a segment/part on their own. Real Cypher permits this (a
/// query that projects only literals/parameters, no graph access) and nothing in the locked v1
/// scope forbids it.
#[derive(Clone, Debug)]
pub struct Query {
    pub segments: Vec<Segment>,
    /// This (final) part's own segment-opening `UNWIND`, if any — legal exactly when this part is
    /// the whole query's leading part (`segments` empty, ADR-082's first reserved position) or
    /// immediately follows the last [`Segment`]'s `WITH` boundary (ADR-082's second reserved
    /// position, this time landing on the terminal part rather than a non-terminal [`Segment`]).
    pub unwind: Option<UnwindClause>,
    pub matches: Vec<MatchClause>,
    /// This part's `CREATE`/`SET`/`REMOVE`/`DELETE`/`DETACH DELETE` clauses, in source order, any
    /// mix/count — mirrors openCypher's own `SinglePartQuery ::= ReadingClause* UpdatingClause*
    /// Return? ` shape: every `MATCH` in this part precedes every write clause (a further `MATCH`
    /// after a write needs a new part via `WITH` — [`crate::ParseError::ReadAfterWrite`]).
    pub writes: Vec<WriteClause>,
    /// `None` only when `writes` is non-empty — openCypher's grammar makes `RETURN` mandatory
    /// exactly when there is no updating clause to let the part end without one (a pure-read part
    /// with no projection would be a no-op, so the parser still requires `RETURN` there); a
    /// write-only part (`CREATE (n:Person)`) needs no projection to have done something.
    pub return_clause: Option<ReturnClause>,
    pub span: Span,
}

impl Query {
    /// [`StatementClass::Write`] if **any** part or `WITH`-terminated segment carries a write
    /// clause, otherwise [`StatementClass::Read`]. Scanning every `Segment` — not just the final
    /// part's `writes` — is what makes a write in an earlier `WITH` segment (e.g.
    /// `MATCH (a) CREATE (b) WITH a RETURN a`) classify the whole query as `Write` even when the
    /// final segment is read-only.
    fn class(&self) -> StatementClass {
        let has_write =
            !self.writes.is_empty() || self.segments.iter().any(|seg| !seg.writes.is_empty());
        if has_write {
            StatementClass::Write
        } else {
            StatementClass::Read
        }
    }
}

/// `UNWIND?  MATCH* WriteClause* WITH ...` — one non-terminal segment. Same `MATCH`-before-`writes`
/// ordering as [`Query`]'s final part.
#[derive(Clone, Debug)]
pub struct Segment {
    /// This segment's own opening `UNWIND`, if any — legal exactly when this segment immediately
    /// follows the previous segment's `WITH` boundary (or is the query's first segment), ADR-082's
    /// two reserved positions.
    pub unwind: Option<UnwindClause>,
    pub matches: Vec<MatchClause>,
    pub writes: Vec<WriteClause>,
    pub with_clause: WithClause,
    pub span: Span,
}

/// `CREATE`/`SET`/`REMOVE`/`DELETE`/`DETACH DELETE` — the slice 5 write-clause surface
/// (the write clauses that can follow a segment's `MATCH` run).
/// `MERGE` has no variant here; its parser branch returns
/// [`crate::ParseError::UnsupportedClause`] before constructing this AST.
#[derive(Clone, Debug)]
pub enum WriteClause {
    Create(CreateClause),
    Set(SetClause),
    Remove(RemoveClause),
    Delete(DeleteClause),
}

impl WriteClause {
    pub fn span(&self) -> Span {
        match self {
            WriteClause::Create(c) => c.span,
            WriteClause::Set(s) => s.span,
            WriteClause::Remove(r) => r.span,
            WriteClause::Delete(d) => d.span,
        }
    }
}

/// `CREATE path (, path)*` — the exact same [`PatternPath`] grammar `MATCH` uses (node/rel
/// patterns, property maps, direction, var-length syntax). Deliberately **not** restricted here:
/// whether a given pattern shape makes sense as something to *create* (e.g. a `*min..max`
/// variable-length relationship, which cannot be materialized in one shot) is left to the binder
/// (slice 6), matching this parser's established "purely syntactic" discipline
/// (`crate::pattern`'s own module doc) rather than smuggling a semantic check in here.
#[derive(Clone, Debug)]
pub struct CreateClause {
    pub patterns: Vec<PatternPath>,
    pub span: Span,
}

/// `SET item (, item)*`.
#[derive(Clone, Debug)]
pub struct SetClause {
    pub items: Vec<SetItem>,
    pub span: Span,
}

/// Four forms: `variable.key = expr` (single-property set), `variable:Label(:Label)*` (label
/// add), `variable = { key: expr, … }` (whole-property replace), `variable += { key: expr, … }`
/// (whole-property merge) — the last two are ADR-069's own examples, and that ADR
/// pins them as user-visible semantics, not an optional
/// extra: `SET n = {a: 1, b: null}` sets `a` and **removes** `b` (every key the map omits is also
/// removed — a full replace), `SET n += {p: null}` removes only `p` and leaves every other
/// existing property untouched (a merge). Both reuse the exact same `{key: expr, …}` syntax
/// `parse_prop_map` already parses for node/rel pattern property maps — deliberately **not** a
/// general [`Expr`] here (no `SET n = $props`, a parameter holding a whole map) since ADR-069's own
/// examples are literal-map syntax only; widening to a general expression is a later, separately
/// justified addition if needed, not silently assumed now.
///
/// `variable` is a bare identifier in every form, not a general `Expr` — a SET target is always a
/// single already-bound variable, never a property-access chain (`a.b.c = 1` isn't meaningful:
/// properties are flat maps, so there is no nested path to set through) — hand-parsing this shape
/// rather than reusing the postfix expression grammar rules out that whole nonsensical case by
/// construction.
#[derive(Clone, Debug)]
pub enum SetItem {
    Property {
        variable: String,
        key: String,
        value: Expr,
        span: Span,
    },
    Label {
        variable: String,
        labels: Vec<String>,
        span: Span,
    },
    /// `variable = { key: expr, … }` — ADR-069's whole-property replace.
    ReplaceProperties {
        variable: String,
        props: Vec<(String, Expr)>,
        span: Span,
    },
    /// `variable += { key: expr, … }` — ADR-069's whole-property merge.
    MergeProperties {
        variable: String,
        props: Vec<(String, Expr)>,
        span: Span,
    },
}

impl SetItem {
    pub fn span(&self) -> Span {
        match self {
            SetItem::Property { span, .. } => *span,
            SetItem::Label { span, .. } => *span,
            SetItem::ReplaceProperties { span, .. } => *span,
            SetItem::MergeProperties { span, .. } => *span,
        }
    }
}

/// `REMOVE item (, item)*` — the inverse of [`SetClause`]: `variable.key` drops a property,
/// `variable:Label` drops a label. No value on the property form (there is nothing to assign when
/// removing).
#[derive(Clone, Debug)]
pub struct RemoveClause {
    pub items: Vec<RemoveItem>,
    pub span: Span,
}

#[derive(Clone, Debug)]
pub enum RemoveItem {
    Property {
        variable: String,
        key: String,
        span: Span,
    },
    Label {
        variable: String,
        labels: Vec<String>,
        span: Span,
    },
}

impl RemoveItem {
    pub fn span(&self) -> Span {
        match self {
            RemoveItem::Property { span, .. } => *span,
            RemoveItem::Label { span, .. } => *span,
        }
    }
}

/// `(DETACH)? DELETE expr (, expr)*`. Each target is a general [`Expr`] (typically just a bound
/// variable, `DELETE n`, but real Cypher also allows a path variable or any expression that
/// evaluates to a node/relationship/path) — reusing the expression grammar here rather than
/// hand-parsing a narrower "variable only" shape, matching how every other clause that embeds a
/// value (property-map entries, `WHERE`, `RETURN`/`WITH` projections) already reuses it. Whether a
/// given target's *value* is actually deletable is a binder/evaluator type check, not this slice's.
#[derive(Clone, Debug)]
pub struct DeleteClause {
    pub detach: bool,
    pub items: Vec<Expr>,
    pub span: Span,
}

/// `MATCH pattern (, pattern)* (WHERE expr)?`. Parsing builds multiple comma-separated patterns and
/// consecutive `MATCH` clauses even when disjoint; connectivity is a binder check under
/// `cap.legacy.plan_shape.disjoint_read_pattern` and
/// `cap.a1.relationship_create.uncorrelated_anchors`, not a parse-time one. The earlier v1
/// disjoint-pattern cases are valid syntax that fails later with a clear error, never a silent
/// cartesian product.
#[derive(Clone, Debug)]
pub struct MatchClause {
    pub patterns: Vec<PatternPath>,
    pub where_clause: Option<Expr>,
    pub span: Span,
}

/// `RETURN DISTINCT? item (, item)* (ORDER BY …)? (SKIP expr)? (LIMIT expr)?`. No `RETURN *` — not
/// in the locked v1 expression/projection scope.
#[derive(Clone, Debug)]
pub struct ReturnClause {
    pub distinct: bool,
    pub items: Vec<ReturnItem>,
    /// Empty when there's no `ORDER BY`.
    pub order_by: Vec<OrderItem>,
    /// `SKIP`'s/`LIMIT`'s value is parsed as a general expression (real Cypher allows a parameter
    /// here, not just a literal) — whether it actually evaluates to a non-negative integer is an
    /// evaluator-time check, not this slice's.
    pub skip: Option<Expr>,
    pub limit: Option<Expr>,
    pub span: Span,
}

/// `WITH DISTINCT? item (, item)* (ORDER BY …)? (SKIP expr)? (LIMIT expr)? (WHERE expr)?` — the
/// same projection shape as `RETURN`, plus a trailing `WHERE` (real Cypher's `WITH` grammar puts
/// `WHERE` *after* `ORDER BY`/`SKIP`/`LIMIT`, not before: it filters on the segment's own projected/
/// aliased results, which must be bound first). `RETURN` has no `WHERE` at all — it's terminal.
#[derive(Clone, Debug)]
pub struct WithClause {
    pub distinct: bool,
    pub items: Vec<ReturnItem>,
    pub order_by: Vec<OrderItem>,
    pub skip: Option<Expr>,
    pub limit: Option<Expr>,
    pub where_clause: Option<Expr>,
    pub span: Span,
}

/// `expr (AS alias)?`.
#[derive(Clone)]
pub struct ReturnItem {
    pub expr: Expr,
    pub alias: Option<String>,
    /// The column name of an item without an alias: its source text (spec 5.4). Empty with one.
    pub written: String,
    pub span: Span,
}

/// Leaves out [`ReturnItem::written`]: a plan's `Debug` holds no source text.
impl fmt::Debug for ReturnItem {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ReturnItem")
            .field("expr", &self.expr)
            .field("alias", &self.alias)
            .field("span", &self.span)
            .finish()
    }
}

/// `UNWIND source AS name` — a segment-opening generator clause, legal only at ADR-082's two
/// reserved positions: leading in the query's first segment/part, or immediately after a `WITH`
/// boundary opening the next one. `source` is parsed here with the ordinary expression parser and
/// carries no shape restriction of its own — the binder owns which
/// expression shapes bind. Execution belongs to `cap.a4.unwind.subset` and
/// `cap.a4.plan_shape.unwind_generator`; this type owns syntax only.
#[derive(Clone, Debug)]
pub struct UnwindClause {
    pub source: Expr,
    pub name: String,
    /// The exact span of `name` alone, distinct from `span` (the whole clause) — a future
    /// duplicate-binding diagnostic over the introduced name needs to point at just that token.
    pub name_span: Span,
    pub span: Span,
}

/// `expr (ASC|DESC)?` — ascending when neither keyword is written.
#[derive(Clone, Debug)]
pub struct OrderItem {
    pub expr: Expr,
    pub descending: bool,
    pub span: Span,
}

/// `CREATE INDEX ON :Label(prop)`.
#[derive(Clone, Debug)]
pub struct CreateIndexStatement {
    pub label: String,
    pub prop: String,
    pub span: Span,
}

/// `DROP INDEX ON :Label(prop)`.
#[derive(Clone, Debug)]
pub struct DropIndexStatement {
    pub label: String,
    pub prop: String,
    pub span: Span,
}
