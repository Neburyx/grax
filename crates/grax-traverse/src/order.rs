//! The one total order over [`EvalCell`]s (`resultcell-semantics.md` §3): the ordering source for
//! `min`/`max` and `Sort`.
//!
//! The order is that of `ResultCell::total_cmp` over an id-only conversion, which `Sort` makes its
//! keys by. The conversion bounds the nesting (`resultcell-semantics.md` §5): runtime wrappers and
//! stored levels add up. [`total_cmp`] compares the cells where they are, with the same bound.

use std::cmp::Ordering;
use std::mem::size_of;

use grax_core::{
    cmp, DatabaseId, EdgeSnapshot, NodeId, NodeSnapshot, PathSnapshot, PropMap, RelTypeId,
    ResultCell, Value,
};

use crate::cell::EvalCell;
use crate::cellref::{CellRef, View};
use crate::error::TraverseError;
use crate::frame::cell_bytes;
use crate::held::Staged;
use crate::preflight::{deeper, value_depth};

/// The `ResultCell` that orders as `cell`: `Empty` is `NULL`, and entities are id-only snapshots
/// under `db` (every entity of one statement shares it, and the order compares lineage then id).
/// Nesting past `MAX_RESULT_NESTING_DEPTH` is `Cap("max_result_nesting_depth")`.
#[cfg(test)]
pub(crate) fn order_key(cell: &EvalCell, db: DatabaseId) -> Result<ResultCell, TraverseError> {
    key_at(cell, db, 0)
}

fn key_at(cell: &EvalCell, db: DatabaseId, depth: usize) -> Result<ResultCell, TraverseError> {
    Ok(match cell {
        EvalCell::Empty => ResultCell::Value(Value::Null),
        EvalCell::Value(v) => {
            value_depth(v, depth)?;
            ResultCell::Value(v.clone())
        }
        EvalCell::NodeRef(id) => ResultCell::Node(NodeSnapshot {
            db,
            id: *id,
            labels: Vec::new(),
            props: PropMap::new(),
        }),
        EvalCell::EdgeRef(id) => ResultCell::Edge(EdgeSnapshot {
            db,
            id: *id,
            ty: RelTypeId(0),
            src: NodeId(0),
            dst: NodeId(0),
            props: PropMap::new(),
        }),
        EvalCell::PathRef { nodes, edges } => ResultCell::Path(PathSnapshot {
            db,
            nodes: nodes.clone(),
            edges: edges.clone(),
        }),
        EvalCell::List(items) => ResultCell::List(
            items
                .iter()
                .map(|item| key_at(item, db, deeper(depth)?))
                .collect::<Result<_, _>>()?,
        ),
        EvalCell::Map(map) => ResultCell::Map(
            map.iter()
                .map(|(k, v)| Ok((k.clone(), key_at(v, db, deeper(depth)?)?)))
                .collect::<Result<_, TraverseError>>()?,
        ),
    })
}

/// Converts a cell that is not needed after into the `ResultCell` that orders as it: `Empty` is
/// `NULL`, entities are id-only snapshots under `db`, and what the cell owns moves over. `held`,
/// which counts the cell, counts each new list or map before it is made and no longer counts the
/// old one once it is gone, so that it ends at what the key holds.
pub(crate) fn into_order_key(
    cell: EvalCell,
    db: DatabaseId,
    held: &mut Staged<'_>,
) -> Result<ResultCell, TraverseError> {
    into_key_at(cell, db, held, 0)
}

fn into_key_at(
    cell: EvalCell,
    db: DatabaseId,
    held: &mut Staged<'_>,
    depth: usize,
) -> Result<ResultCell, TraverseError> {
    Ok(match cell {
        EvalCell::Value(v) => {
            value_depth(&v, depth)?;
            ResultCell::Value(v)
        }
        EvalCell::PathRef { nodes, edges } => ResultCell::Path(PathSnapshot { db, nodes, edges }),
        EvalCell::List(items) => {
            let count = items.len();
            held.add(count.saturating_mul(size_of::<ResultCell>()))?;
            let keys = items
                .into_iter()
                .map(|item| into_key_at(item, db, held, deeper(depth)?))
                .collect::<Result<_, _>>()?;
            held.release(count.saturating_mul(size_of::<EvalCell>()));
            ResultCell::List(keys)
        }
        EvalCell::Map(map) => {
            let count = map.len();
            let entry = size_of::<String>() + size_of::<ResultCell>();
            held.add(count.saturating_mul(entry))?;
            let keys = map
                .into_iter()
                .map(|(k, v)| Ok((k, into_key_at(v, db, held, deeper(depth)?)?)))
                .collect::<Result<_, TraverseError>>()?;
            let old = size_of::<String>() + size_of::<EvalCell>();
            held.release(count.saturating_mul(old));
            ResultCell::Map(keys)
        }
        // Nothing to move.
        other => key_at(&other, db, depth)?,
    })
}

/// The total order of `a` and `b` (`NULL` last, `NaN` at the numeric terminal-max, stored and
/// runtime containers alike). Fails only on nesting past the bound, on either side, and copies
/// nothing. Every entity of one statement is of one database, so their ids order them.
pub(crate) fn total_cmp(
    a: &EvalCell,
    b: &EvalCell,
    _db: DatabaseId,
) -> Result<Ordering, TraverseError> {
    // Each side whole, before the comparison, which may stop early.
    cell_bytes(a, 0)?;
    cell_bytes(b, 0)?;
    Ok(match (a, b) {
        (EvalCell::Value(x), EvalCell::Value(y)) => cmp::total_cmp(x, y),
        _ => walk_cmp(CellRef::Cell(a), CellRef::Cell(b)),
    })
}

/// The rank of each kind in the order.
fn rank(view: View<'_>) -> u8 {
    match view {
        View::Scalar(Value::Bool(_)) => 0,
        View::Scalar(Value::Int(_) | Value::Float(_)) => 1,
        View::Scalar(Value::Str(_)) => 2,
        View::Scalar(Value::Bytes(_)) => 3,
        View::List(_) | View::Scalar(Value::List(_)) => 4,
        View::Map(_) | View::Scalar(Value::Map(_)) => 5,
        View::Node(_) => 6,
        View::Edge(_) => 7,
        View::Path(..) => 8,
        View::Empty | View::Scalar(Value::Null) => 9,
    }
}

fn walk_cmp(a: CellRef<'_>, b: CellRef<'_>) -> Ordering {
    let (a, b) = (a.view(), b.view());
    rank(a).cmp(&rank(b)).then_with(|| match (a, b) {
        (View::Scalar(x), View::Scalar(y)) => cmp::total_cmp(x, y),
        (View::List(x), View::List(y)) => (0..x.len().min(y.len()))
            .map(|i| walk_cmp(x.get(i), y.get(i)))
            .find(|order| order.is_ne())
            .unwrap_or_else(|| x.len().cmp(&y.len())),
        (View::Map(x), View::Map(y)) => x
            .entries()
            .zip(y.entries())
            .map(|((k, v), (l, w))| k.cmp(l).then_with(|| walk_cmp(v, w)))
            .find(|order| order.is_ne())
            .unwrap_or_else(|| x.len().cmp(&y.len())),
        (View::Node(x), View::Node(y)) => x.cmp(&y),
        (View::Edge(x), View::Edge(y)) => x.cmp(&y),
        (View::Path(n, e), View::Path(m, f)) => n.cmp(m).then_with(|| e.cmp(f)),
        // Both null.
        _ => Ordering::Equal,
    })
}

#[cfg(test)]
pub(crate) mod tests {
    use std::cmp::Ordering::{self, Equal, Greater, Less};
    use std::collections::BTreeMap;

    use grax_core::{
        DatabaseId, EdgeId, EdgeSnapshot, NodeId, NodeSnapshot, PathSnapshot, RelTypeId,
        ResultCell, Value,
    };

    use super::{order_key, total_cmp};
    use crate::cell::EvalCell;
    use crate::error::TraverseError;

    const DB: DatabaseId = DatabaseId(1);

    fn v(x: Value) -> EvalCell {
        EvalCell::Value(x)
    }
    fn int(x: i64) -> EvalCell {
        v(Value::Int(x))
    }
    fn flt(x: f64) -> EvalCell {
        v(Value::Float(x))
    }
    fn s(x: &str) -> EvalCell {
        v(Value::Str(x.into()))
    }
    fn null() -> EvalCell {
        v(Value::Null)
    }
    fn node(id: u64) -> EvalCell {
        EvalCell::NodeRef(NodeId(id))
    }
    fn edge(id: u64) -> EvalCell {
        EvalCell::EdgeRef(EdgeId(id))
    }
    fn path(nodes: &[u64], edges: &[u64]) -> EvalCell {
        EvalCell::PathRef {
            nodes: nodes.iter().map(|&n| NodeId(n)).collect(),
            edges: edges.iter().map(|&e| EdgeId(e)).collect(),
        }
    }
    fn stored(xs: &[i64]) -> EvalCell {
        v(Value::List(xs.iter().map(|&x| Value::Int(x)).collect()))
    }
    fn runtime(items: Vec<EvalCell>) -> EvalCell {
        EvalCell::List(items)
    }
    fn stored_map(k: &str, x: Value) -> EvalCell {
        v(Value::Map(BTreeMap::from([(k.to_owned(), x)])))
    }
    fn runtime_map(k: &str, x: EvalCell) -> EvalCell {
        EvalCell::Map(BTreeMap::from([(k.to_owned(), x)]))
    }

    /// The nesting shapes of `levels` wrapper levels around `Int(1)`: runtime lists only, one stored
    /// list chain, runtime lists over a stored chain (half each), and runtime maps only.
    pub(crate) fn depth_shapes(levels: usize) -> [EvalCell; 4] {
        let runtime =
            |n: usize, inner: EvalCell| (0..n).fold(inner, |c, _| EvalCell::List(vec![c]));
        let stored = |n: usize| (0..n).fold(Value::Int(1), |x, _| Value::List(vec![x]));
        let maps = (0..levels).fold(int(1), |c, _| runtime_map("k", c));
        [
            runtime(levels, int(1)),
            v(stored(levels)),
            runtime(levels / 2, v(stored(levels - levels / 2))),
            maps,
        ]
    }

    pub(crate) fn is_depth_cap(r: &Result<impl std::fmt::Debug, TraverseError>) -> bool {
        matches!(r, Err(TraverseError::Cap("max_result_nesting_depth")))
    }

    /// The consumer's own conversion (`phase4_agg.rs:70-100`), kept verbatim as the parity oracle.
    fn from_cell(c: &EvalCell, db: DatabaseId) -> ResultCell {
        match c {
            EvalCell::Empty => ResultCell::Value(Value::Null),
            EvalCell::Value(v) => ResultCell::Value(v.clone()),
            EvalCell::NodeRef(n) => ResultCell::Node(NodeSnapshot {
                db,
                id: *n,
                labels: Vec::new(),
                props: BTreeMap::new(),
            }),
            EvalCell::EdgeRef(e) => ResultCell::Edge(EdgeSnapshot {
                db,
                id: *e,
                ty: RelTypeId(0),
                src: NodeId(0),
                dst: NodeId(0),
                props: BTreeMap::new(),
            }),
            EvalCell::PathRef { nodes, edges } => ResultCell::Path(PathSnapshot {
                db,
                nodes: nodes.clone(),
                edges: edges.clone(),
            }),
            EvalCell::List(xs) => ResultCell::List(xs.iter().map(|x| from_cell(x, db)).collect()),
            EvalCell::Map(m) => ResultCell::Map(
                m.iter()
                    .map(|(k, v)| (k.clone(), from_cell(v, db)))
                    .collect(),
            ),
        }
    }

    fn table() -> Vec<(EvalCell, EvalCell, Ordering)> {
        let bytes = v(Value::Bytes(vec![0]));
        vec![
            (EvalCell::Empty, null(), Equal),
            (null(), int(i64::MAX), Greater),
            (null(), path(&[1], &[]), Greater),
            (EvalCell::Empty, node(1), Greater),
            (flt(f64::NAN), int(i64::MAX), Greater),
            (flt(f64::NAN), flt(f64::INFINITY), Greater),
            (flt(f64::NAN), s(""), Less),
            (flt(f64::NAN), flt(-f64::NAN), Equal),
            (flt(0.0), flt(-0.0), Equal),
            (int(1), flt(1.0), Equal),
            (int(1), flt(1.5), Less),
            (v(Value::Bool(true)), int(i64::MIN), Less),
            (v(Value::Bool(false)), v(Value::Bool(true)), Less),
            (s("b"), s("a"), Greater),
            (s("z"), bytes.clone(), Less),
            (bytes, stored(&[]), Less),
            (stored(&[1, 2]), runtime(vec![int(1), int(2)]), Equal),
            (stored(&[1]), runtime(vec![int(1), int(0)]), Less),
            (runtime(vec![flt(1.0)]), stored(&[1]), Equal),
            (stored(&[9]), runtime_map("a", int(1)), Less),
            (
                stored_map("a", Value::Int(1)),
                runtime_map("a", flt(1.0)),
                Equal,
            ),
            (runtime_map("a", int(1)), node(0), Less),
            (node(9), node(10), Less),
            (node(u64::MAX), edge(0), Less),
            (edge(2), edge(1), Greater),
            (edge(u64::MAX), path(&[0], &[]), Less),
            (path(&[1, 2], &[5]), path(&[1, 3], &[4]), Less),
            (path(&[1, 2], &[5]), path(&[1, 2], &[4]), Greater),
            (runtime(vec![node(1)]), runtime(vec![node(2)]), Less),
            (runtime(vec![null()]), runtime(vec![int(1)]), Greater),
            (runtime(vec![EvalCell::Empty]), runtime(vec![null()]), Equal),
            (stored(&[1, 2]), runtime(vec![int(1)]), Greater),
            (
                v(Value::List(vec![Value::List(vec![Value::Null])])),
                runtime(vec![runtime(vec![int(1)])]),
                Greater,
            ),
            (
                runtime(vec![stored(&[1])]),
                runtime(vec![stored(&[1, 0])]),
                Less,
            ),
            (
                stored_map("b", Value::Int(0)),
                runtime_map("a", int(1)),
                Greater,
            ),
            (
                stored_map("a", Value::Int(2)),
                runtime_map("a", node(1)),
                Less,
            ),
            (
                runtime_map("a", int(1)),
                EvalCell::Map(BTreeMap::from([
                    ("a".to_owned(), int(1)),
                    ("b".to_owned(), int(0)),
                ])),
                Less,
            ),
            (runtime(Vec::new()), stored(&[]), Equal),
            (edge(3), edge(3), Equal),
        ]
    }

    #[test]
    fn order_key_builds_the_id_only_shape() {
        let db = DatabaseId(7);
        let key = |c: EvalCell| order_key(&c, db).expect("key");
        assert!(matches!(
            key(EvalCell::Empty),
            ResultCell::Value(Value::Null)
        ));
        assert!(matches!(
            key(node(3)),
            ResultCell::Node(n) if n.db == db && n.id == NodeId(3) && n.labels.is_empty() && n.props.is_empty()
        ));
        assert!(matches!(
            key(edge(4)),
            ResultCell::Edge(e) if e.db == db && e.id == EdgeId(4) && e.ty == RelTypeId(0)
                && e.src == NodeId(0) && e.dst == NodeId(0) && e.props.is_empty()
        ));
        assert!(matches!(
            key(path(&[1, 2], &[3])),
            ResultCell::Path(p) if p.db == db && p.nodes == [NodeId(1), NodeId(2)] && p.edges == [EdgeId(3)]
        ));
        let ResultCell::List(items) = key(runtime(vec![node(5)])) else {
            panic!("a runtime list stays a list");
        };
        assert!(matches!(&items[..], [ResultCell::Node(n)] if n.db == db && n.id == NodeId(5)));
        assert!(matches!(
            key(stored(&[1])),
            ResultCell::Value(Value::List(_))
        ));
    }

    #[test]
    fn the_order_matches_the_literal_table() {
        for (a, b, expected) in table() {
            assert_eq!(
                total_cmp(&a, &b, DB).expect("cmp"),
                expected,
                "{a:?} vs {b:?}"
            );
            let reversed = total_cmp(&b, &a, DB).expect("cmp");
            assert_eq!(reversed, expected.reverse(), "{b:?} vs {a:?}");
        }
    }

    #[test]
    fn the_order_is_result_cell_total_cmp_over_every_pair() {
        let pool: Vec<EvalCell> = table().into_iter().flat_map(|(a, b, _)| [a, b]).collect();
        let mut seen = [0usize; 3];
        for a in &pool {
            for b in &pool {
                let oracle = from_cell(a, DB).total_cmp(&from_cell(b, DB));
                assert_eq!(total_cmp(a, b, DB).expect("cmp"), oracle, "{a:?} vs {b:?}");
                seen[(oracle as i8 + 1) as usize] += 1;
            }
        }
        assert!(
            seen.iter().all(|&n| n > 0),
            "all three outcomes occur: {seen:?}"
        );
    }

    #[test]
    fn nesting_is_bounded_at_64_on_either_side() {
        for (ok, deep) in depth_shapes(64).into_iter().zip(depth_shapes(65)) {
            total_cmp(&ok, &int(1), DB).expect("64 levels, left");
            total_cmp(&int(1), &ok, DB).expect("64 levels, right");
            assert!(is_depth_cap(&total_cmp(&deep, &int(1), DB)), "{deep:?}");
            assert!(is_depth_cap(&total_cmp(&int(1), &deep, DB)), "{deep:?}");
        }
        let empty_at = |n: usize| (0..n).fold(runtime(Vec::new()), |c, _| runtime(vec![c]));
        total_cmp(&empty_at(64), &empty_at(64), DB).expect("an empty list at depth 64");
        assert!(is_depth_cap(&total_cmp(&empty_at(65), &null(), DB)));
        let stored_empty_at =
            |n: usize| v((0..n).fold(Value::List(Vec::new()), |x, _| Value::List(vec![x])));
        total_cmp(&stored_empty_at(64), &null(), DB).expect("a stored empty list at depth 64");
        assert!(is_depth_cap(&total_cmp(&stored_empty_at(65), &null(), DB)));
    }
}
