//! Slice 2: the v1 expression AST (`plan/4/phase-4-query-language.md` scope's locked "Minimal Cypher
//! core" — entity accessors `id/labels/type/keys/properties/coalesce`, arithmetic `+ - * / %`,
//! string concat via `+`, plus the full `WHERE` predicate grammar: comparisons, `AND/OR/NOT`,
//! `IS (NOT) NULL`, `IN`, `STARTS WITH`/`ENDS WITH`/`CONTAINS`, property access `v.key`, label test
//! `v:Label`, literals, parameters). Statement-level clauses (`MATCH`/`WHERE`/`RETURN`/…) are later
//! slices; this is only the expression sub-grammar they'll all embed.
//!
//! **Deliberately generic on function names and unknown identifiers**: [`ExprKind::FunctionCall`]
//! accepts any name — whether `coalesce` is one of the six allowed v1 functions, or `x`/`n` refer to
//! a variable actually bound somewhere, is a *semantic* question the binder (slice 6) answers, not a
//! syntactic one. This mirrors the lexer's own "stay context-free" discipline.
//!
//! **One addition beyond the doc's literal wording**: a list-literal expression `[expr, expr, …]`.
//! The doc's `WHERE` grammar lists `IN` but never spells out what a list *looks like* as an
//! expression — a bare `IN` is unusable without one. This is the minimal, direct implementation of
//! an already-in-scope grammar item, not new scope: no comprehensions (`[x IN y WHERE … | …]`,
//! explicitly rejected in v1) and no indexing/slicing are added alongside it.

use crate::span::Span;
use grax_core::Value;

/// One parsed expression: its shape plus the source span it came from.
///
/// No `PartialEq`, matching `grax_core::Value`'s own precedent (`Literal` embeds a `Value`, and
/// `Value` deliberately omits `PartialEq` — a derived `==` would be wrong under both the predicate
/// and grouping regimes, e.g. `Int(1) == Float(1.0)`; see `value.rs`). Structural AST comparison
/// isn't needed by anything in this slice — tests use `insta`'s `Debug`-based snapshots instead. A
/// later slice that genuinely needs AST equality should implement it deliberately through
/// `grax_core::cmp`, not by deriving.
#[derive(Clone, Debug)]
pub struct Expr {
    pub kind: ExprKind,
    pub span: Span,
}

#[derive(Clone, Debug)]
pub enum ExprKind {
    /// A literal value — reuses `grax_core::Value` directly rather than a parallel literal type.
    /// Note this is never `Value::List`/`Value::Map`/`Value::Bytes`: the lexer has no bytes/map
    /// literal syntax, and a *list* literal is [`ExprKind::ListLiteral`] (whose elements are full
    /// sub-expressions, not just values — `[x, y+1, $p]` — so it cannot reuse `Value::List`).
    Literal(Value),
    /// `$name`, without the leading `$`.
    Parameter(String),
    /// A bare identifier in expression position — a variable reference. The binder decides whether
    /// it's actually bound.
    Variable(String),
    /// `expr.key` — property access. Chains (`v.a.b`) parse as nested `PropertyAccess` nodes; the
    /// binder/evaluator (later slices) decide whether that's meaningful for the base's value shape.
    PropertyAccess(Box<Expr>, String),
    /// `expr:Label` or `expr:Label1:Label2:…` — one-or-more label test, syntactically constrained to
    /// follow a postfix position (so it composes only after an already-parsed primary/postfix
    /// chain, matching real Cypher's "label test only makes sense on a variable" restriction without
    /// needing a binder-level check).
    LabelTest(Box<Expr>, Vec<String>),
    /// `[expr, expr, …]`, including empty `[]`.
    ListLiteral(Vec<Expr>),
    /// `name(args)`, where `args` is empty for `name()`. A lone `*` argument (only meaningful for
    /// `count(*)`) is [`ExprKind::Wildcard`], not a variadic `args` marker — see its own doc.
    FunctionCall {
        name: String,
        args: Vec<Expr>,
    },
    /// The bare `*` argument inside `count(*)` (`plan/4/phase-4-query-language.md`: "`count` (as
    /// `count(*)` or `count(expr)`"). Syntactically valid only as a function-call argument; the
    /// binder rejects it appearing anywhere else, or as an argument to any function other than
    /// `count` — both semantic checks, not this slice's job.
    Wildcard,
    Unary {
        op: UnaryOp,
        expr: Box<Expr>,
    },
    Binary {
        op: BinaryOp,
        lhs: Box<Expr>,
        rhs: Box<Expr>,
    },
    /// `expr IS NULL` (`negated: false`) / `expr IS NOT NULL` (`negated: true`). Modeled separately
    /// from [`ExprKind::Unary`]/[`ExprKind::Binary`] because it has no right-hand *expression* — the
    /// grammar's `NULL` here is a fixed keyword suffix, not something to recurse into.
    IsNull {
        expr: Box<Expr>,
        negated: bool,
    },
    /// `expr IN list`. `NOT expr IN list` is `Unary { op: Not, .. }` wrapping this — there is no
    /// combined "NOT IN" token, matching real Cypher (which has none either).
    InList {
        expr: Box<Expr>,
        list: Box<Expr>,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum UnaryOp {
    /// Numeric negation, `-expr`.
    Neg,
    /// Boolean negation, `NOT expr`.
    Not,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BinaryOp {
    Add,
    Sub,
    Mul,
    Div,
    Mod,
    Eq,
    Neq,
    Lt,
    Lte,
    Gt,
    Gte,
    And,
    Or,
    StartsWith,
    EndsWith,
    Contains,
}
