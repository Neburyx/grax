//! Slice 2: the v1 expression AST — entity accessors `id/labels/type/keys/properties/coalesce`,
//! arithmetic `+ - * / %`, string concat via `+`, plus the full `WHERE` predicate grammar:
//! comparisons, `AND/OR/NOT`, `IS (NOT) NULL`, `IN`, `STARTS WITH`/`ENDS WITH`/`CONTAINS`,
//! property access `v.key`, label test `v:Label`, literals, parameters. Statement-level
//! clauses (`MATCH`/`WHERE`/`RETURN`/…) are later slices; this is only the expression
//! sub-grammar they'll all embed.
//!
//! **Deliberately generic on function names and unknown identifiers**: [`ExprKind::FunctionCall`]
//! accepts any name, except that `case` where it opens a `CASE` expression is not read as one —
//! whether `coalesce` is one of the six allowed v1 functions, or `x`/`n` refer to a variable actually
//! bound somewhere, is a *semantic* question the binder (slice 6) answers, not a syntactic one. This
//! mirrors the lexer's own "stay context-free" discipline.
//!
//! **One addition beyond the grammar listed above**: a list-literal expression `[expr, expr, …]`.
//! That `WHERE` grammar lists `IN` but never spells out what a list *looks like* as an
//! expression — a bare `IN` is unusable without one. This is the minimal, direct implementation of
//! an already-in-scope grammar item, not new scope: no comprehensions (`[x IN y WHERE … | …]`,
//! explicitly rejected in v1) and no indexing/slicing are added alongside it.

use crate::span::Span;
use grax_core::Value;
use std::fmt;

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

#[derive(Clone)]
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
    /// The bare `*` argument inside `count(*)` (as opposed to `count(expr)`).
    /// Syntactically valid only as a function-call argument; the binder rejects it
    /// appearing anywhere else, or as an argument to any function other than `count` —
    /// both semantic checks, not this slice's job.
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
    /// `CASE [operand] WHEN w THEN t [WHEN …] [ELSE otherwise] END`, with one branch or more.
    Case {
        operand: Option<Box<Expr>>,
        branches: Vec<(Expr, Expr)>,
        otherwise: Option<Box<Expr>>,
    },
}

/// Every expression a `CASE` holds, in the order written.
pub(crate) fn case_parts<'a>(
    operand: &'a Option<Box<Expr>>,
    branches: &'a [(Expr, Expr)],
    otherwise: &'a Option<Box<Expr>>,
) -> impl Iterator<Item = &'a Expr> {
    operand
        .as_deref()
        .into_iter()
        .chain(branches.iter().flat_map(|(when, then)| [when, then]))
        .chain(otherwise.as_deref())
}

/// Writes what a derived `Debug` would, except that a chain of three or more `AND`s or `OR`s is
/// written as one flat list, in the order written, and not as the tree that holds it.
impl fmt::Debug for ExprKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Literal(value) => f.debug_tuple("Literal").field(value).finish(),
            Self::Parameter(name) => f.debug_tuple("Parameter").field(name).finish(),
            Self::Variable(name) => f.debug_tuple("Variable").field(name).finish(),
            Self::PropertyAccess(base, key) => f
                .debug_tuple("PropertyAccess")
                .field(base)
                .field(key)
                .finish(),
            Self::LabelTest(base, labels) => f
                .debug_tuple("LabelTest")
                .field(base)
                .field(labels)
                .finish(),
            Self::ListLiteral(items) => f.debug_tuple("ListLiteral").field(items).finish(),
            Self::FunctionCall { name, args } => f
                .debug_struct("FunctionCall")
                .field("name", name)
                .field("args", args)
                .finish(),
            Self::Wildcard => f.write_str("Wildcard"),
            Self::Unary { op, expr } => f
                .debug_struct("Unary")
                .field("op", op)
                .field("expr", expr)
                .finish(),
            Self::Binary { op, lhs, rhs } => {
                let mut out = f.debug_struct("Binary");
                out.field("op", op);
                if matches!(op, BinaryOp::And | BinaryOp::Or) {
                    let mut operands = Vec::new();
                    chain_operands(*op, lhs, &mut operands);
                    chain_operands(*op, rhs, &mut operands);
                    if operands.len() > 2 {
                        return out.field("operands", &operands).finish();
                    }
                }
                out.field("lhs", lhs).field("rhs", rhs).finish()
            }
            Self::IsNull { expr, negated } => f
                .debug_struct("IsNull")
                .field("expr", expr)
                .field("negated", negated)
                .finish(),
            Self::InList { expr, list } => f
                .debug_struct("InList")
                .field("expr", expr)
                .field("list", list)
                .finish(),
            Self::Case {
                operand,
                branches,
                otherwise,
            } => f
                .debug_struct("Case")
                .field("operand", operand)
                .field("branches", branches)
                .field("otherwise", otherwise)
                .finish(),
        }
    }
}

fn chain_operands<'a>(chain: BinaryOp, expr: &'a Expr, out: &mut Vec<&'a Expr>) {
    match &expr.kind {
        ExprKind::Binary { op, lhs, rhs } if *op == chain => {
            chain_operands(chain, lhs, out);
            chain_operands(chain, rhs, out);
        }
        _ => out.push(expr),
    }
}

/// Joins `operands`, each with its height, by `op` (`AND` or `OR`) into a balanced tree, and
/// returns the tree with its height. The operands keep their order, so evaluation reaches them,
/// and stops, as it would in a left-deep tree. Up to three operands the two trees are the same.
///
/// `operands` must not be empty.
pub(crate) fn balanced_chain(op: BinaryOp, mut operands: Vec<(Expr, usize)>) -> (Expr, usize) {
    if operands.len() == 1 {
        return operands.remove(0);
    }
    let right = operands.split_off(operands.len().div_ceil(2));
    let (lhs, left_height) = balanced_chain(op, operands);
    let (rhs, right_height) = balanced_chain(op, right);
    let span = Span::new(
        lhs.span.start.min(rhs.span.start),
        lhs.span.end.max(rhs.span.end),
    );
    let kind = ExprKind::Binary {
        op,
        lhs: Box::new(lhs),
        rhs: Box::new(rhs),
    };
    (Expr { kind, span }, left_height.max(right_height) + 1)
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

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, HashMap};

    use grax_storage::{Database, RefCatalog};
    use grax_testkit::{
        OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget,
    };
    use grax_traverse::Frame;
    use proptest::prelude::*;
    use proptest::test_runner::TestRunner;

    use super::*;
    use crate::eval::{eval, EvalCtx, ValueLimits};

    /// An operand as written, and the tree of one `AND` or `OR` chain over others.
    #[derive(Clone, Debug)]
    enum Shape {
        True,
        False,
        Null,
        NotABoolean,
        /// Fails with the value nesting cap.
        TooDeep,
        Not(Box<Shape>),
        Chain(BinaryOp, Vec<Shape>),
    }

    fn expr(kind: ExprKind) -> Expr {
        Expr {
            kind,
            span: Span::new(0, 0),
        }
    }

    fn build(shape: &Shape, balanced: bool) -> Expr {
        match shape {
            Shape::True => expr(ExprKind::Literal(Value::Bool(true))),
            Shape::False => expr(ExprKind::Literal(Value::Bool(false))),
            Shape::Null => expr(ExprKind::Literal(Value::Null)),
            Shape::NotABoolean => expr(ExprKind::Literal(Value::Int(1))),
            Shape::TooDeep => (0..66).fold(expr(ExprKind::Literal(Value::Int(1))), |inner, _| {
                expr(ExprKind::ListLiteral(vec![inner]))
            }),
            Shape::Not(inner) => expr(ExprKind::Unary {
                op: UnaryOp::Not,
                expr: Box::new(build(inner, balanced)),
            }),
            Shape::Chain(op, operands) => {
                let mut built = operands.iter().map(|operand| build(operand, balanced));
                if balanced {
                    balanced_chain(*op, built.map(|e| (e, 1)).collect()).0
                } else {
                    let first = built.next().expect("an operand");
                    built.fold(first, |lhs, rhs| {
                        expr(ExprKind::Binary {
                            op: *op,
                            lhs: Box::new(lhs),
                            rhs: Box::new(rhs),
                        })
                    })
                }
            }
        }
    }

    fn shapes() -> impl Strategy<Value = Shape> {
        let leaf = prop_oneof![
            4 => Just(Shape::True),
            4 => Just(Shape::False),
            3 => Just(Shape::Null),
            1 => Just(Shape::NotABoolean),
            2 => Just(Shape::TooDeep),
        ];
        leaf.prop_recursive(3, 60, 12, |inner| {
            prop_oneof![
                inner.clone().prop_map(|s| Shape::Not(Box::new(s))),
                (
                    prop_oneof![Just(BinaryOp::And), Just(BinaryOp::Or)],
                    proptest::collection::vec(inner, 2..12),
                )
                    .prop_map(|(op, operands)| Shape::Chain(op, operands)),
            ]
        })
    }

    /// Evaluates expressions, which read no row.
    type Evaluate<'a> = dyn Fn(&[Expr]) -> Vec<String> + 'a;

    /// Runs `test` with one database for all that it evaluates.
    fn with_evaluator(test: impl FnOnce(&Evaluate<'_>)) {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("chain-eval").unwrap());
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let borrowed = owned.borrow();
        let db = borrowed.handle();
        let view = db.snapshot_read().unwrap();
        let catalog = RefCatalog::new(&view);
        let params = HashMap::new();
        let scope = BTreeMap::new();
        let ctx = EvalCtx {
            view: &view,
            catalog: &catalog,
            params: &params,
            scope: &scope,
            db: db.database_id(),
            strict: false,
            strict_properties: false,
            in_sets: None,
            limits: ValueLimits::NONE,
        };
        let frame = Frame::new(0, 0);
        test(&|exprs| {
            exprs
                .iter()
                .map(|expr| format!("{:?}", eval(expr, &frame, &ctx)))
                .collect()
        });
    }

    /// A balanced chain gives the value, or the error, that the left-deep chain of the same
    /// operands gives.
    #[test]
    fn a_balanced_chain_evaluates_as_a_left_deep_one() {
        let config = ProptestConfig {
            source_file: Some(file!()),
            ..ProptestConfig::with_cases(96)
        };
        with_evaluator(|evaluate| {
            let cases = proptest::collection::vec(shapes(), 32);
            let outcome = TestRunner::new(config).run(&cases, |shapes| {
                let balanced: Vec<_> = shapes.iter().map(|s| build(s, true)).collect();
                let left_deep: Vec<_> = shapes.iter().map(|s| build(s, false)).collect();
                prop_assert_eq!(evaluate(&balanced), evaluate(&left_deep));
                Ok(())
            });
            outcome.unwrap_or_else(|failure| panic!("{failure}"));
        });
    }

    /// An operand after the one that decides a chain is not evaluated: it would fail.
    #[test]
    fn a_decided_chain_leaves_the_rest_unevaluated() {
        with_evaluator(|evaluate| {
            for (op, neutral, deciding) in [
                (BinaryOp::And, Shape::True, Shape::False),
                (BinaryOp::Or, Shape::False, Shape::True),
            ] {
                for length in 2..20 {
                    for at in 0..length - 1 {
                        let mut operands = vec![neutral.clone(); at];
                        operands.push(deciding.clone());
                        operands.resize(length, Shape::TooDeep);
                        let got = evaluate(&[build(&Shape::Chain(op, operands), true)]);
                        assert!(got[0].starts_with("Ok"), "{op:?} {length} {at}: {}", got[0]);
                    }
                }
            }
            // The failure is reached when nothing before it decides the chain.
            let reached = Shape::Chain(
                BinaryOp::And,
                vec![Shape::True, Shape::Null, Shape::TooDeep],
            );
            assert!(evaluate(&[build(&reached, true)])[0].starts_with("Err"));
        });
    }

    #[test]
    fn a_chain_is_written_flat_in_the_order_written() {
        let written = format!("{:?}", crate::parse("a OR b OR c OR d OR e").unwrap());
        assert_eq!(written.matches("op: Or").count(), 1, "{written}");
        assert!(written.contains("operands: ["), "{written}");
        let positions: Vec<_> = ["a", "b", "c", "d", "e"]
            .iter()
            .map(|name| written.find(&format!("Variable(\"{name}\")")).unwrap())
            .collect();
        assert!(positions.is_sorted(), "{written}");
    }
}
