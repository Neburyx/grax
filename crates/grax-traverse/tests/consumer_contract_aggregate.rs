//! The aggregation surface `grax-query` uses (inventory §1d).
//!
//! - `AggKind` is imported at `execute.rs:42` and named by path, all seven variants, at
//!   `execute.rs:3872-3882` and `phase4_agg.rs:27-38`; it is printed with `{kind:?}` and reused after
//!   a by-value call (`phase4_agg.rs:748-753`), so it is `Copy + Debug`.
//! - `aggregate_over(kind, cells, db)` takes the kind, a `Vec<EvalCell>` and a `DatabaseId` by value
//!   and returns `Result<EvalCell, TraverseError>` (`phase4_agg.rs:21`, `:154`); an overflow is
//!   matched as `Err(TraverseError::Arithmetic(_))` (`:697-700`).
//!
//! A missing member, bound or signature is a compile error here; behaviour is proven by the
//! `aggregate` module's own tests.

use grax_core::{DatabaseId, Value};
use grax_traverse::{aggregate_over, AggKind, EvalCell, TraverseError};

/// `phase4_agg.rs:27-38`, reversed: every variant by path, no wildcard.
fn func_name(kind: AggKind) -> &'static str {
    match kind {
        AggKind::CountStar => "count_star",
        AggKind::Count => "count",
        AggKind::Sum => "sum",
        AggKind::Avg => "avg",
        AggKind::Min => "min",
        AggKind::Max => "max",
        AggKind::Collect => "collect",
    }
}

fn copy_debug<T: Copy + std::fmt::Debug>(_: T) {}

/// The consumer's exact call shape (`phase4_agg.rs:154`).
fn fold(kind: AggKind, cells: Vec<EvalCell>, db: DatabaseId) -> Result<EvalCell, TraverseError> {
    aggregate_over(kind, cells, db)
}

#[test]
fn agg_kind_and_aggregate_over_shapes() {
    let kinds = [
        AggKind::CountStar,
        AggKind::Count,
        AggKind::Sum,
        AggKind::Avg,
        AggKind::Min,
        AggKind::Max,
        AggKind::Collect,
    ];
    for kind in kinds {
        copy_debug(kind);
        let inputs = vec![EvalCell::Value(Value::Int(2)), EvalCell::Value(Value::Null)];
        let got = fold(kind, inputs, DatabaseId(0));
        let label = format!("{kind:?}");
        let fine = match (func_name(kind), &got) {
            ("count_star", Ok(EvalCell::Value(Value::Int(2)))) => true,
            ("count" | "min" | "max", Ok(EvalCell::Value(Value::Int(n)))) => {
                *n == if kind == AggKind::Count { 1 } else { 2 }
            }
            ("sum", Ok(EvalCell::Value(Value::Int(2)))) => true,
            ("avg", Ok(EvalCell::Value(Value::Float(x)))) => *x == 2.0,
            ("collect", Ok(EvalCell::List(items))) => {
                matches!(items.as_slice(), [EvalCell::Value(Value::Int(2))])
            }
            _ => false,
        };
        assert!(fine, "{label}: {got:?}");
    }
    let big = || EvalCell::Value(Value::Int(i64::MAX));
    assert!(matches!(
        fold(AggKind::Sum, vec![big(), big()], DatabaseId(0)),
        Err(TraverseError::Arithmetic(_))
    ));
}
