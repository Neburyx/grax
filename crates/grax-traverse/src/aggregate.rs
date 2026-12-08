//! The aggregate functions of `spec/aggregate-semantics.md` and their fold.

use grax_core::{DatabaseId, Value};

use crate::cell::EvalCell;
use crate::error::TraverseError;
use crate::order;

/// One aggregate function. `count` is two kinds: `count(*)` counts rows, `count(e)` non-null values.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AggKind {
    /// `count(*)`: every row, `NULL` included.
    CountStar,
    /// `count(e)`: the non-null inputs.
    Count,
    /// `sum(e)`: `Int` when every numeric input is an `Int`, otherwise `Float`.
    Sum,
    /// `avg(e)`: a `Float`, or `NULL` with no numeric input.
    Avg,
    /// `min(e)` under the total order.
    Min,
    /// `max(e)` under the total order.
    Max,
    /// `collect(e)`: the non-null inputs in arrival order.
    Collect,
}

/// One function's running state over one group.
struct Accumulator {
    kind: AggKind,
    state: State,
}

enum State {
    Count(i64),
    Sum {
        int: i128,
        float: f64,
        saw_float: bool,
    },
    Avg {
        sum: f64,
        count: i64,
    },
    Extreme(Option<EvalCell>),
    Collect(Vec<EvalCell>),
}

impl Accumulator {
    fn new(kind: AggKind) -> Self {
        let state = match kind {
            AggKind::CountStar | AggKind::Count => State::Count(0),
            AggKind::Sum => State::Sum {
                int: 0,
                float: 0.0,
                saw_float: false,
            },
            AggKind::Avg => State::Avg { sum: 0.0, count: 0 },
            AggKind::Min | AggKind::Max => State::Extreme(None),
            AggKind::Collect => State::Collect(Vec::new()),
        };
        Self { kind, state }
    }

    fn push(&mut self, cell: EvalCell, db: DatabaseId) -> Result<(), TraverseError> {
        if self.kind != AggKind::CountStar && is_null(&cell) {
            return Ok(());
        }
        match &mut self.state {
            State::Count(n) => *n = n.checked_add(1).ok_or(TraverseError::Arithmetic("count"))?,
            State::Sum {
                int,
                float,
                saw_float,
            } => match cell {
                EvalCell::Value(Value::Int(x)) => {
                    // An `i128` cannot overflow before 2^64 pushes; saturating then still fails
                    // the final range check.
                    *int = int.saturating_add(i128::from(x));
                    *float += x as f64;
                }
                EvalCell::Value(Value::Float(x)) => {
                    *float += x;
                    *saw_float = true;
                }
                _ => {}
            },
            State::Avg { sum, count } => {
                if let Some(x) = as_f64(&cell) {
                    *count = count
                        .checked_add(1)
                        .ok_or(TraverseError::Arithmetic("avg"))?;
                    *sum += x;
                }
            }
            State::Extreme(best) => {
                let replace = match best.as_ref() {
                    // Checked even unopposed, so a too-deep input fails whatever its position.
                    None => order::order_key(&cell, db).map(|_| true)?,
                    Some(incumbent) => {
                        let wanted = if self.kind == AggKind::Min {
                            std::cmp::Ordering::Less
                        } else {
                            std::cmp::Ordering::Greater
                        };
                        let ord = order::total_cmp(&cell, incumbent, db)?;
                        ord == wanted || (ord.is_eq() && ranks_before(&cell, incumbent))
                    }
                };
                if replace {
                    *best = Some(cell);
                }
            }
            State::Collect(items) => items.push(cell),
        }
        Ok(())
    }

    fn finish(self) -> Result<EvalCell, TraverseError> {
        Ok(match self.state {
            State::Count(n) => EvalCell::Value(Value::Int(n)),
            State::Sum {
                saw_float: true,
                float,
                ..
            } => EvalCell::Value(Value::Float(float)),
            State::Sum { int, .. } => EvalCell::Value(Value::Int(
                i64::try_from(int).map_err(|_| TraverseError::Arithmetic("sum"))?,
            )),
            State::Avg { count: 0, .. } => EvalCell::Value(Value::Null),
            State::Avg { sum, count } => EvalCell::Value(Value::Float(sum / count as f64)),
            State::Extreme(best) => best.unwrap_or(EvalCell::Value(Value::Null)),
            State::Collect(items) => EvalCell::List(items),
        })
    }
}

fn is_null(cell: &EvalCell) -> bool {
    matches!(cell, EvalCell::Empty | EvalCell::Value(Value::Null))
}

fn as_f64(cell: &EvalCell) -> Option<f64> {
    match cell {
        EvalCell::Value(Value::Int(x)) => Some(*x as f64),
        EvalCell::Value(Value::Float(x)) => Some(*x),
        _ => None,
    }
}

/// Which of two order-equal numbers `min`/`max` keep, whatever their arrival order: an `Int` over a
/// `Float`, then the lower bits (`+0.0` over `-0.0`). Non-numeric ties are not ranked.
fn numeric_rank(cell: &EvalCell) -> Option<(u8, u64)> {
    match cell {
        EvalCell::Value(Value::Int(_)) => Some((0, 0)),
        EvalCell::Value(Value::Float(x)) => Some((1, x.to_bits())),
        _ => None,
    }
}

fn ranks_before(candidate: &EvalCell, incumbent: &EvalCell) -> bool {
    matches!(
        (numeric_rank(candidate), numeric_rank(incumbent)),
        (Some(c), Some(i)) if c < i
    )
}

/// Folds `cells`, in order, into the value of `kind` (`spec/aggregate-semantics.md` §1–§6).
///
/// - `NULL` and `EvalCell::Empty` are skipped by every kind but `CountStar`. With nothing left,
///   `count` is `0`, `sum` is `Int 0`, `collect` is `[]` and the others are `NULL`.
/// - `sum` over `Int`s is exact: it keeps an `i128` total and checks only the final total against
///   `i64`, so a transient overflow recovers (`phase4_agg.rs:796-817`, which widens the spec's
///   per-step check as its §4 allows). Any `Float` input makes the result a `Float`. `sum` and `avg`
///   skip non-numeric inputs; `avg` is computed in `f64`, so its sum never overflows.
/// - `min`/`max` follow the total order (`NULL` skipped, `NaN` above every other number). Between
///   order-equal numbers an `Int` beats a `Float` and `+0.0` beats `-0.0` in either arrival order;
///   between order-equal non-numbers the first arrival is kept.
/// - `collect` keeps entities as references.
///
/// # Errors
///
/// `Arithmetic("count")` when a count leaves `i64`, `Arithmetic("avg")` when `avg`'s count does,
/// and `Arithmetic("sum")` when the final `Int` total does; `Cap("max_result_nesting_depth")` when
/// a `min`/`max` input nests past the bound.
pub fn aggregate_over(
    kind: AggKind,
    cells: Vec<EvalCell>,
    db: DatabaseId,
) -> Result<EvalCell, TraverseError> {
    let mut acc = Accumulator::new(kind);
    for cell in cells {
        acc.push(cell, db)?;
    }
    acc.finish()
}

#[cfg(test)]
mod tests {
    use grax_core::{DatabaseId, EdgeId, NodeId, Value};

    use super::{aggregate_over, Accumulator, AggKind, State};
    use crate::cell::EvalCell;
    use crate::error::TraverseError;
    use crate::order::tests::{depth_shapes, is_depth_cap};
    use AggKind::*;

    const DB: DatabaseId = DatabaseId(0);
    const MAX: i64 = i64::MAX;
    const MIN: i64 = i64::MIN;
    const NAN: f64 = f64::NAN;
    const INF: f64 = f64::INFINITY;

    fn int(x: i64) -> EvalCell {
        EvalCell::Value(Value::Int(x))
    }
    fn flt(x: f64) -> EvalCell {
        EvalCell::Value(Value::Float(x))
    }
    fn s(x: &str) -> EvalCell {
        EvalCell::Value(Value::Str(x.into()))
    }
    fn bool(x: bool) -> EvalCell {
        EvalCell::Value(Value::Bool(x))
    }
    fn null() -> EvalCell {
        EvalCell::Value(Value::Null)
    }
    fn empty() -> EvalCell {
        EvalCell::Empty
    }
    fn node(id: u64) -> EvalCell {
        EvalCell::NodeRef(NodeId(id))
    }
    fn edge(id: u64) -> EvalCell {
        EvalCell::EdgeRef(EdgeId(id))
    }
    fn path(n: u64) -> EvalCell {
        EvalCell::PathRef {
            nodes: vec![NodeId(n)],
            edges: Vec::new(),
        }
    }
    fn list(items: Vec<EvalCell>) -> EvalCell {
        EvalCell::List(items)
    }
    fn stored(xs: &[i64]) -> EvalCell {
        EvalCell::Value(Value::List(xs.iter().map(|&x| Value::Int(x)).collect()))
    }

    /// `EvalCell` has no `PartialEq`; its `Debug` text tells `Int(1)` from `Float(1.0)`, `0.0` from
    /// `-0.0` and a stored list from a runtime one, which is the strictness the consumer asserts
    /// (`phase4_agg.rs:101-137`).
    fn text(r: &Result<EvalCell, TraverseError>) -> String {
        format!("{r:?}")
    }

    fn ok(cell: EvalCell) -> Result<EvalCell, TraverseError> {
        Ok(cell)
    }

    fn overflow(tag: &'static str) -> Result<EvalCell, TraverseError> {
        Err(TraverseError::Arithmetic(tag))
    }

    fn check(kind: AggKind, inputs: Vec<EvalCell>, expected: Result<EvalCell, TraverseError>) {
        let label = format!("{kind:?} over {inputs:?}");
        let got = aggregate_over(kind, inputs, DB);
        assert_eq!(text(&got), text(&expected), "{label}");
    }

    /// Every permutation of `items`, each as its own `Vec`.
    fn orders(items: Vec<EvalCell>) -> Vec<Vec<EvalCell>> {
        if items.len() <= 1 {
            return vec![items];
        }
        let mut out = Vec::new();
        for i in 0..items.len() {
            let mut rest = items.clone();
            let head = rest.remove(i);
            for mut tail in orders(rest) {
                tail.insert(0, head.clone());
                out.push(tail);
            }
        }
        out
    }

    #[test]
    fn the_spec_table_holds_for_every_kind() {
        let cases = vec![
            // §2: empty input.
            (CountStar, vec![], ok(int(0))),
            (Count, vec![], ok(int(0))),
            (Sum, vec![], ok(int(0))),
            (Avg, vec![], ok(null())),
            (Min, vec![], ok(null())),
            (Max, vec![], ok(null())),
            (Collect, vec![], ok(list(vec![]))),
            // §2: all-`NULL` reduces to empty, except that `count(*)` counts the rows.
            (CountStar, vec![null(), empty()], ok(int(2))),
            (Count, vec![null(), empty()], ok(int(0))),
            (Sum, vec![null(), empty()], ok(int(0))),
            (Avg, vec![null(), empty()], ok(null())),
            (Min, vec![null(), empty()], ok(null())),
            (Max, vec![null(), empty()], ok(null())),
            (Collect, vec![null(), empty()], ok(list(vec![]))),
            // §1, §3: null elimination; `count(*)` against `count(e)`.
            (CountStar, vec![int(1), null(), int(2)], ok(int(3))),
            (Count, vec![int(1), null(), empty(), int(2)], ok(int(2))),
            (
                Count,
                vec![s("a"), node(1), list(vec![]), bool(false)],
                ok(int(4)),
            ),
            (Sum, vec![int(1), null(), int(2)], ok(int(3))),
            (Avg, vec![int(1), null(), int(2)], ok(flt(1.5))),
            (Max, vec![int(1), null(), int(2), empty()], ok(int(2))),
            (Min, vec![null(), int(2), int(1)], ok(int(1))),
            // §4: promotion and result types.
            (Sum, vec![int(1), int(2)], ok(int(3))),
            (Sum, vec![int(1), flt(0.5)], ok(flt(1.5))),
            (Sum, vec![int(2), flt(0.0)], ok(flt(2.0))),
            (Sum, vec![flt(1.0), flt(2.0)], ok(flt(3.0))),
            (Avg, vec![int(1), int(2), int(3)], ok(flt(2.0))),
            // §4: `Int` overflow, both signs; totals at the bounds fit.
            (Sum, vec![int(MAX), int(1)], overflow("sum")),
            (Sum, vec![int(MIN), int(-1)], overflow("sum")),
            (Sum, vec![int(MAX - 1), int(1)], ok(int(MAX))),
            (Sum, vec![int(MIN + 1), int(-1)], ok(int(MIN))),
            // §4: `NaN` and `±Inf` follow IEEE.
            (Sum, vec![int(1), flt(NAN)], ok(flt(NAN))),
            (Avg, vec![flt(NAN), int(1)], ok(flt(NAN))),
            (Sum, vec![flt(INF), int(1)], ok(flt(INF))),
            (Sum, vec![flt(INF), flt(-INF)], ok(flt(NAN))),
            (Avg, vec![flt(-INF), int(1)], ok(flt(-INF))),
            // §4: non-numeric inputs are skipped like `NULL`.
            (
                Sum,
                vec![s("x"), bool(true), node(1), stored(&[1])],
                ok(int(0)),
            ),
            (
                Sum,
                vec![s("x"), flt(2.5), list(vec![int(1)])],
                ok(flt(2.5)),
            ),
            (Avg, vec![s("x"), bool(true)], ok(null())),
            // §5: `NaN` is the numeric terminal-max.
            (Max, vec![flt(1.0), flt(NAN), int(2)], ok(flt(NAN))),
            (Min, vec![flt(NAN), int(2), flt(1.5)], ok(flt(1.5))),
            (Min, vec![flt(NAN), flt(NAN)], ok(flt(NAN))),
            (Max, vec![flt(INF), flt(NAN)], ok(flt(NAN))),
            (Min, vec![int(MIN), flt(-INF)], ok(flt(-INF))),
            // §5: mixed types and entities follow the total order.
            (Min, vec![s("a"), int(5), bool(true)], ok(bool(true))),
            (Max, vec![s("a"), int(5), bool(true)], ok(s("a"))),
            (Max, vec![int(5), node(1), s("z")], ok(node(1))),
            (Min, vec![node(2), node(1)], ok(node(1))),
            (Max, vec![edge(1), node(9)], ok(edge(1))),
            (Max, vec![path(1), edge(9), node(9)], ok(path(1))),
            (
                Min,
                vec![stored(&[2]), list(vec![int(1), int(5)])],
                ok(list(vec![int(1), int(5)])),
            ),
            // §6: `collect` keeps arrival order, duplicates, references and nested `NULL`s.
            (
                Collect,
                vec![node(1), null(), s("x"), empty(), node(1)],
                ok(list(vec![node(1), s("x"), node(1)])),
            ),
            (
                Collect,
                vec![list(vec![null()]), int(1)],
                ok(list(vec![list(vec![null()]), int(1)])),
            ),
        ];
        for (kind, inputs, expected) in cases {
            check(kind, inputs, expected);
        }
    }

    #[test]
    fn sum_with_a_float_is_float_in_every_order() {
        for inputs in orders(vec![int(MAX), int(1), flt(0.5)]) {
            let got = aggregate_over(Sum, inputs.clone(), DB);
            assert!(
                matches!(got, Ok(EvalCell::Value(Value::Float(_)))),
                "{inputs:?}: {got:?}"
            );
        }
        check(Sum, vec![int(MAX), int(1)], overflow("sum"));
    }

    #[test]
    fn min_max_tie_keeps_int_in_both_orders() {
        for kind in [Min, Max] {
            for inputs in orders(vec![int(1), flt(1.0)]) {
                check(kind, inputs, ok(int(1)));
            }
        }
    }

    #[test]
    fn min_max_signed_zero_keeps_positive_zero() {
        for kind in [Min, Max] {
            for inputs in orders(vec![flt(0.0), flt(-0.0)]) {
                let got = aggregate_over(kind, inputs, DB);
                let Ok(EvalCell::Value(Value::Float(x))) = got else {
                    panic!("{kind:?}: {got:?}");
                };
                assert_eq!(x.to_bits(), 0.0f64.to_bits(), "{kind:?}");
            }
        }
    }

    #[test]
    fn sum_and_avg_skip_non_numeric_inputs() {
        check(Sum, vec![s("x"), int(5), s("y")], ok(int(5)));
        check(Sum, vec![s("x"), s("y")], ok(int(0)));
        check(Avg, vec![s("x"), int(4), int(6)], ok(flt(5.0)));
    }

    #[test]
    fn transient_int_overflow_recovers_in_every_order() {
        for inputs in orders(vec![int(MAX), int(-1), int(1)]) {
            check(Sum, inputs, ok(int(MAX)));
        }
        for inputs in orders(vec![int(MIN), int(-1), int(1)]) {
            check(Sum, inputs, ok(int(MIN)));
        }
        check(Sum, vec![int(MAX), int(MAX)], overflow("sum"));
    }

    #[test]
    fn a_non_numeric_tie_keeps_the_first_arrival() {
        let runtime = || list(vec![int(1)]);
        for kind in [Min, Max] {
            check(kind, vec![stored(&[1]), runtime()], ok(stored(&[1])));
            check(kind, vec![runtime(), stored(&[1])], ok(runtime()));
        }
    }

    #[test]
    fn counters_are_checked() {
        let seeded = |kind, state, cell| {
            let mut acc = Accumulator { kind, state };
            acc.push(cell, DB).and_then(|()| acc.finish())
        };
        for kind in [CountStar, Count] {
            let got = seeded(kind, State::Count(MAX), int(1));
            assert_eq!(text(&got), text(&overflow("count")), "{kind:?}");
            let got = seeded(kind, State::Count(MAX - 1), int(1));
            assert_eq!(text(&got), text(&ok(int(MAX))), "{kind:?}");
        }
        let avg = State::Avg {
            sum: 0.0,
            count: MAX,
        };
        assert_eq!(text(&seeded(Avg, avg, int(1))), text(&overflow("avg")));
        let sum = State::Sum {
            int: i128::MAX,
            float: 0.0,
            saw_float: false,
        };
        assert_eq!(text(&seeded(Sum, sum, int(1))), text(&overflow("sum")));
    }

    #[test]
    fn min_max_nesting_is_bounded() {
        for kind in [Min, Max] {
            for deep in depth_shapes(65) {
                for inputs in [
                    vec![deep.clone(), int(1)],
                    vec![int(1), deep.clone()],
                    vec![deep],
                ] {
                    let got = aggregate_over(kind, inputs, DB);
                    assert!(is_depth_cap(&got), "{kind:?}: {got:?}");
                }
            }
        }
        for ok64 in depth_shapes(64) {
            check(Min, vec![ok64.clone(), int(1)], ok(int(1)));
            check(Max, vec![int(1), ok64.clone()], ok(ok64));
        }
    }
}
