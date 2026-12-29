//! Exact output sizing before hydration, and hydration into a reserved `RowBatch`.
//!
//! Sizing uses the same terms as `RowBatch::accounted_bytes_for`, reading entities through the
//! storage peeks (which allocate nothing), so a caller can reserve the full charge before any cell
//! is cloned or fetched.

use std::collections::BTreeMap;
use std::mem::size_of;

use grax_core::resultcell::value_extra_bytes;
use grax_core::{
    DatabaseId, EdgeId, NodeId, PathSnapshot, PropMap, Reservation, ResultCell, RowBatch, Value,
};
use grax_storage::QueryReadProduct;

use crate::cell::EvalCell;
use crate::error::TraverseError;
use crate::exec::Pace;
use crate::exec::{ExecCtx, OpId};
use crate::profile::ProfileSink;

/// The deepest accepted cell level; the top-level cell is depth 0 (`resultcell-semantics.md` §5,
/// aligned with `grax-wire`'s `MAX_NESTING_DEPTH`).
pub(crate) const MAX_RESULT_NESTING_DEPTH: usize = 64;

/// The depth of a child of a cell at `depth`, taken before each child is visited, so an empty
/// container at the bound is accepted (as in `grax-wire`).
pub(crate) fn deeper(depth: usize) -> Result<usize, TraverseError> {
    if depth < MAX_RESULT_NESTING_DEPTH {
        Ok(depth + 1)
    } else {
        Err(TraverseError::Cap("max_result_nesting_depth"))
    }
}

fn unbound() -> TraverseError {
    TraverseError::Dangling("unbound slot")
}

/// The exact `RowBatch::accounted_bytes_for` of `rows` once hydrated. Fails as hydration would: an
/// unbound cell is `Dangling`, a missing entity `DanglingNode` or `DanglingEdge`, and nesting past
/// the bound is `Cap("max_result_nesting_depth")`.
pub fn preflight_rows_extra_bytes_product<R: QueryReadProduct>(
    rows: &[Vec<EvalCell>],
    read: &R,
    db: DatabaseId,
) -> Result<usize, TraverseError> {
    let mut total = rows.len().saturating_mul(size_of::<Vec<ResultCell>>());
    for row in rows {
        total = total.saturating_add(row.len().saturating_mul(size_of::<ResultCell>()));
        for cell in row {
            total = total.saturating_add(cell_extra_bytes(cell, read, db, 0, &mut || Ok(()))?);
        }
    }
    Ok(total)
}

pub(crate) fn cell_extra_bytes<R: QueryReadProduct>(
    cell: &EvalCell,
    read: &R,
    db: DatabaseId,
    depth: usize,
    step: &mut dyn FnMut() -> Result<(), TraverseError>,
) -> Result<usize, TraverseError> {
    step()?;
    Ok(match cell {
        EvalCell::Empty => return Err(unbound()),
        EvalCell::Value(value) => {
            value_depth(value, depth)?;
            value_extra_bytes(value)
        }
        EvalCell::NodeRef(id) => read
            .peek_node_extra_bytes(*id, db)?
            .ok_or(TraverseError::DanglingNode(*id))?,
        EvalCell::EdgeRef(id) => read
            .peek_edge_extra_bytes(*id, db)?
            .ok_or(TraverseError::DanglingEdge(*id))?,
        EvalCell::PathRef { nodes, edges } => nodes
            .len()
            .saturating_mul(size_of::<NodeId>())
            .saturating_add(edges.len().saturating_mul(size_of::<EdgeId>())),
        EvalCell::List(items) => {
            let mut total = items.len().saturating_mul(size_of::<ResultCell>());
            for item in items {
                let inner = cell_extra_bytes(item, read, db, deeper(depth)?, step)?;
                total = total.saturating_add(inner);
            }
            total
        }
        EvalCell::Map(map) => {
            let mut total = 0usize;
            for (key, value) in map {
                total = total
                    .saturating_add(size_of::<String>())
                    .saturating_add(key.len())
                    .saturating_add(size_of::<ResultCell>())
                    .saturating_add(cell_extra_bytes(value, read, db, deeper(depth)?, step)?);
            }
            total
        }
    })
}

/// Checks a stored or runtime `Value` against the nesting bound, continuing from `depth`.
pub(crate) fn value_depth(value: &Value, depth: usize) -> Result<(), TraverseError> {
    match value {
        Value::List(items) => items
            .iter()
            .try_for_each(|item| value_depth(item, deeper(depth)?)),
        Value::Map(map) => map
            .values()
            .try_for_each(|item| value_depth(item, deeper(depth)?)),
        _ => Ok(()),
    }
}

/// A property map is one level, as `grax-wire`'s node and edge cells count it.
fn props_depth(props: &PropMap, depth: usize) -> Result<(), TraverseError> {
    if props.is_empty() {
        return Ok(());
    }
    let child = deeper(depth)?;
    props
        .values()
        .try_for_each(|value| value_depth(value, child))
}

/// Hydrates `rows` into a batch holding `reservation`, recording one unit of work under `op` per
/// entity fetched.
///
/// # Panics
///
/// Through `RowBatch::from_reserved_rows` when `reservation` is not exactly the hydrated rows'
/// accounted bytes under `OutputChannel`; the reservation is released in full as the panic unwinds.
/// On an `Err` it is dropped, so released, as well.
pub fn hydrate_reserved_rows_product<P: ProfileSink, R: QueryReadProduct>(
    rows: Vec<Vec<EvalCell>>,
    reservation: Reservation,
    read: &R,
    db: DatabaseId,
    op: OpId,
    ctx: &ExecCtx<'_, P>,
) -> Result<RowBatch, TraverseError> {
    let mut hydrated = Vec::with_capacity(rows.len());
    let mut pace = Pace::default();
    for row in rows {
        let mut cells = Vec::with_capacity(row.len());
        for cell in row {
            cells.push(hydrate_cell(cell, read, db, op, ctx, 0, &mut pace)?);
        }
        hydrated.push(cells);
    }
    Ok(RowBatch::from_reserved_rows(hydrated, reservation))
}

pub(crate) fn hydrate_cell<P: ProfileSink, R: QueryReadProduct>(
    cell: EvalCell,
    read: &R,
    db: DatabaseId,
    op: OpId,
    ctx: &ExecCtx<'_, P>,
    depth: usize,
    pace: &mut Pace,
) -> Result<ResultCell, TraverseError> {
    pace.turn(ctx)?;
    Ok(match cell {
        EvalCell::Empty => return Err(unbound()),
        EvalCell::Value(value) => {
            value_depth(&value, depth)?;
            ResultCell::Value(value)
        }
        EvalCell::NodeRef(id) => {
            let node = read.node(id, db)?.ok_or(TraverseError::DanglingNode(id))?;
            ctx.profile().record_work(op, 1);
            props_depth(&node.props, depth)?;
            ResultCell::Node(node)
        }
        EvalCell::EdgeRef(id) => {
            let edge = read.edge(id, db)?.ok_or(TraverseError::DanglingEdge(id))?;
            ctx.profile().record_work(op, 1);
            props_depth(&edge.props, depth)?;
            ResultCell::Edge(edge)
        }
        EvalCell::PathRef { nodes, edges } => ResultCell::Path(PathSnapshot { db, nodes, edges }),
        EvalCell::List(items) => ResultCell::List(
            items
                .into_iter()
                .map(|item| hydrate_cell(item, read, db, op, ctx, deeper(depth)?, pace))
                .collect::<Result<_, _>>()?,
        ),
        EvalCell::Map(map) => ResultCell::Map(
            map.into_iter()
                .map(|(key, value)| {
                    let value = hydrate_cell(value, read, db, op, ctx, deeper(depth)?, pace)?;
                    Ok((key, value))
                })
                .collect::<Result<BTreeMap<_, _>, TraverseError>>()?,
        ),
    })
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::panic::{catch_unwind, AssertUnwindSafe};

    use grax_core::{
        CancellationToken, EdgeId, ErrorCode, LabelId, MemoryGovernor, MemoryOwner, NodeId,
        PropKeyId, PropMap, RelTypeId, RowBatch, Value,
    };
    use grax_storage::Database;
    use grax_testkit::{
        OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget,
    };

    use super::{hydrate_reserved_rows_product, preflight_rows_extra_bytes_product};
    use crate::cell::EvalCell;
    use crate::error::TraverseError;
    use crate::exec::{Caps, ExecCtx, OpId};
    use crate::profile::{CollectProfile, NoProfile};

    struct Fixture {
        owned: OwnedTemporaryDatabase<Database>,
        node: NodeId,
        bare: NodeId,
        edge: EdgeId,
    }

    /// A labelled node with properties, a bare node, and an edge with a property between them.
    fn fixture(tag: &str) -> Fixture {
        let target = TemporaryDatabaseTarget::reserve(tag).expect("reserve a temporary target");
        let authority = TemporaryCleanupAuthority::new(target);
        let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path))
            .expect("create the database");
        let db = owned.handle();
        let mut props = PropMap::new();
        props.insert(PropKeyId(1), Value::Int(7));
        props.insert(PropKeyId(2), Value::Str("payload".to_owned()));
        let node = db
            .create_node(vec![LabelId(1), LabelId(2)], props)
            .expect("create");
        let bare = db.create_node(Vec::new(), PropMap::new()).expect("create");
        let mut edge_props = PropMap::new();
        edge_props.insert(PropKeyId(3), Value::Bytes(vec![1, 2, 3, 4]));
        let edge = db
            .create_edge(node, bare, RelTypeId(0), edge_props)
            .expect("create");
        Fixture {
            owned,
            node,
            bare,
            edge,
        }
    }

    fn wrapped_in_lists(levels: usize, inner: EvalCell) -> EvalCell {
        (0..levels).fold(inner, |cell, _| EvalCell::List(vec![cell]))
    }

    fn cap() -> TraverseError {
        TraverseError::Cap("max_result_nesting_depth")
    }

    /// Preflight, then hydration under a reservation of exactly the preflight total.
    fn size_and_hydrate(
        f: &Fixture,
        rows: Vec<Vec<EvalCell>>,
    ) -> (
        Result<usize, TraverseError>,
        Result<(), TraverseError>,
        usize,
    ) {
        let db = f.owned.handle();
        let read = db.snapshot_read().expect("snapshot");
        let sized = preflight_rows_extra_bytes_product(&rows, &read, db.database_id());
        let gov = MemoryGovernor::new(1 << 20);
        let ctx = ExecCtx::new(&NoProfile, &gov, Caps::default());
        let bytes = *sized.as_ref().unwrap_or(&0);
        let reservation = gov
            .try_reserve(MemoryOwner::OutputChannel, bytes)
            .expect("reserve");
        let hydrated = hydrate_reserved_rows_product(
            rows,
            reservation,
            &read,
            db.database_id(),
            OpId(0),
            &ctx,
        )
        .map(drop);
        (sized, hydrated, gov.in_use())
    }

    fn same_error(a: &TraverseError, b: &TraverseError) -> bool {
        match (a, b) {
            (TraverseError::Dangling(x), TraverseError::Dangling(y))
            | (TraverseError::Cap(x), TraverseError::Cap(y)) => x == y,
            (TraverseError::DanglingNode(x), TraverseError::DanglingNode(y)) => x == y,
            (TraverseError::DanglingEdge(x), TraverseError::DanglingEdge(y)) => x == y,
            _ => false,
        }
    }

    /// Every `EvalCell` variant (including nested `List`/`Map` mixing refs and values, and
    /// `NodeRef`/`EdgeRef` against a real persisted snapshot) sizes to exactly what the hydrated
    /// `ResultCell` accounts for.
    #[test]
    fn every_eval_cell_variant_sizes_exactly() {
        let f = fixture("preflight-exact");
        let db = f.owned.handle();
        let read = db.snapshot_read().expect("snapshot");
        let mut value_map = BTreeMap::new();
        value_map.insert("k".to_owned(), Value::List(vec![Value::Float(1.5)]));
        let mut cell_map = BTreeMap::new();
        cell_map.insert("node".to_owned(), EvalCell::NodeRef(f.bare));
        cell_map.insert(
            "bytes".to_owned(),
            EvalCell::Value(Value::Bytes(vec![9; 5])),
        );
        let rows = vec![
            vec![
                EvalCell::NodeRef(f.node),
                EvalCell::EdgeRef(f.edge),
                EvalCell::Value(Value::Str("hello".to_owned())),
                EvalCell::Value(Value::List(vec![Value::Int(1), Value::Str("z".to_owned())])),
                EvalCell::Value(Value::Map(value_map)),
                EvalCell::PathRef {
                    nodes: vec![f.node, f.bare],
                    edges: vec![f.edge],
                },
                EvalCell::List(vec![
                    EvalCell::NodeRef(f.node),
                    EvalCell::Value(Value::Int(3)),
                    EvalCell::List(vec![EvalCell::EdgeRef(f.edge)]),
                ]),
                EvalCell::Map(cell_map),
            ],
            vec![EvalCell::Value(Value::Null)],
            Vec::new(),
        ];
        let total =
            preflight_rows_extra_bytes_product(&rows, &read, db.database_id()).expect("preflight");

        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(1);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let reservation = gov
            .try_reserve(MemoryOwner::OutputChannel, total)
            .expect("reserve");
        let batch = hydrate_reserved_rows_product(
            rows,
            reservation,
            &read,
            db.database_id(),
            OpId(0),
            &ctx,
        )
        .expect("hydrate");
        assert_eq!(RowBatch::accounted_bytes_for(batch.rows()), total);
        assert_eq!(batch.reserved_bytes(), total);
        assert_eq!(gov.in_use_by(MemoryOwner::OutputChannel), total);
        assert_eq!(profile.work_for(OpId(0)), 5, "one unit per entity fetched");
        assert_eq!(profile.rows_for(OpId(0)), 0);
        drop(batch);
        assert_eq!(gov.in_use(), 0);
    }

    #[test]
    fn empty_and_dangling_refs_fail_alike() {
        let f = fixture("preflight-dangling");
        let missing_node = EvalCell::NodeRef(NodeId(9_999));
        let missing_edge = EvalCell::EdgeRef(EdgeId(9_999));
        let mut nested_map = BTreeMap::new();
        nested_map.insert("e".to_owned(), missing_edge.clone());
        let unbound = "dangling reference: unbound slot";
        let node = "dangling reference: node";
        let edge = "dangling reference: edge";
        let cases = [
            (EvalCell::Empty, unbound),
            (missing_node.clone(), node),
            (missing_edge, edge),
            (
                EvalCell::List(vec![EvalCell::Value(Value::Int(1)), missing_node]),
                node,
            ),
            (EvalCell::Map(nested_map), edge),
            (EvalCell::List(vec![EvalCell::Empty]), unbound),
        ];
        for (cell, text) in cases {
            let (sized, hydrated, in_use) = size_and_hydrate(&f, vec![vec![cell]]);
            let sized = sized.expect_err("preflight refuses");
            let hydrated = hydrated.expect_err("hydration refuses");
            assert_eq!(sized.to_string(), text);
            assert_eq!(sized.code(), ErrorCode::InternalError);
            assert!(same_error(&sized, &hydrated), "{sized:?} vs {hydrated:?}");
            assert_eq!(in_use, 0, "the reservation is released on the error");
        }
    }

    #[test]
    fn nesting_past_the_bound_is_refused_in_both_walks() {
        let f = fixture("preflight-depth");
        let int = || EvalCell::Value(Value::Int(1));

        let (sized, hydrated, in_use) =
            size_and_hydrate(&f, vec![vec![wrapped_in_lists(64, int())]]);
        assert!(sized.is_ok() && hydrated.is_ok() && in_use == 0);

        let (sized, hydrated, in_use) =
            size_and_hydrate(&f, vec![vec![wrapped_in_lists(65, int())]]);
        let sized = sized.expect_err("65 wrappers are refused");
        assert!(same_error(&sized, &cap()));
        assert!(same_error(&hydrated.expect_err("refused"), &cap()));
        assert_eq!(in_use, 0);
        assert_eq!(
            sized.to_string(),
            "resource cap exceeded: max_result_nesting_depth"
        );
        assert_eq!(sized.code(), ErrorCode::ResourceLimit);

        // An empty container at the bound has no child, so nothing is refused.
        let empty_runtime = wrapped_in_lists(64, EvalCell::List(Vec::new()));
        let empty_stored = wrapped_in_lists(64, EvalCell::Value(Value::List(Vec::new())));
        let empty_runtime_map = wrapped_in_lists(64, EvalCell::Map(BTreeMap::new()));
        let empty_stored_map = wrapped_in_lists(64, EvalCell::Value(Value::Map(BTreeMap::new())));
        for cell in [
            empty_runtime,
            empty_stored,
            empty_runtime_map,
            empty_stored_map,
        ] {
            let (sized, hydrated, _) = size_and_hydrate(&f, vec![vec![cell]]);
            assert!(sized.is_ok(), "{sized:?}");
            assert!(hydrated.is_ok(), "{hydrated:?}");
        }

        // 32 runtime maps around 32 stored lists: the count continues across the two types.
        let stored =
            |levels: usize| (0..levels).fold(Value::Int(1), |value, _| Value::List(vec![value]));
        let maps = |inner: EvalCell| {
            (0..32).fold(inner, |cell, _| {
                let mut map = BTreeMap::new();
                map.insert("m".to_owned(), cell);
                EvalCell::Map(map)
            })
        };
        let (sized, hydrated, _) =
            size_and_hydrate(&f, vec![vec![maps(EvalCell::Value(stored(32)))]]);
        assert!(sized.is_ok() && hydrated.is_ok());
        let (sized, hydrated, in_use) =
            size_and_hydrate(&f, vec![vec![maps(EvalCell::Value(stored(33)))]]);
        assert!(same_error(&sized.expect_err("refused"), &cap()));
        assert!(same_error(&hydrated.expect_err("refused"), &cap()));
        assert_eq!(in_use, 0);
    }

    #[test]
    fn an_entity_property_map_counts_as_one_level_in_hydration() {
        let f = fixture("preflight-entity-depth");
        let (_, hydrated, in_use) = size_and_hydrate(
            &f,
            vec![vec![wrapped_in_lists(64, EvalCell::NodeRef(f.node))]],
        );
        assert!(same_error(
            &hydrated.expect_err("props are one level deeper"),
            &cap()
        ));
        assert_eq!(in_use, 0);
        let (_, hydrated, _) = size_and_hydrate(
            &f,
            vec![vec![wrapped_in_lists(63, EvalCell::NodeRef(f.node))]],
        );
        assert!(hydrated.is_ok());
        let (_, hydrated, _) = size_and_hydrate(
            &f,
            vec![vec![wrapped_in_lists(64, EvalCell::NodeRef(f.bare))]],
        );
        assert!(hydrated.is_ok(), "a node without properties adds no level");
    }

    #[test]
    fn hydrating_a_long_row_stops_when_cancelled() {
        let f = fixture("hydrate-control");
        let view = f.owned.handle().snapshot_read().expect("snapshot");
        let governor = MemoryGovernor::new(1 << 20);
        let token = CancellationToken::new();
        token.cancel();
        let ctx = ExecCtx::new(&NoProfile, &governor, Caps::default()).with_cancel(token);
        let db = f.owned.handle().database_id();
        for (len, stops) in [(10, false), (1000, true)] {
            let cell = EvalCell::List(vec![EvalCell::Value(Value::Int(1)); len]);
            let rows = vec![vec![cell]];
            let bytes = preflight_rows_extra_bytes_product(&rows, &view, db).expect("size");
            let reservation = governor
                .try_reserve(MemoryOwner::OutputChannel, bytes)
                .expect("room");
            let got = hydrate_reserved_rows_product(rows, reservation, &view, db, OpId(1), &ctx);
            if stops {
                assert!(matches!(got, Err(TraverseError::Cancelled)), "{len}");
            } else {
                got.expect("a short row is not looked at");
            }
        }
        assert_eq!(governor.in_use(), 0);
    }

    fn panic_text(payload: Box<dyn std::any::Any + Send>) -> String {
        payload
            .downcast_ref::<String>()
            .cloned()
            .or_else(|| payload.downcast_ref::<&str>().map(|s| (*s).to_owned()))
            .unwrap_or_default()
    }

    #[test]
    fn a_wrong_reservation_panics_and_releases_in_full() {
        let f = fixture("preflight-wrong");
        let db = f.owned.handle();
        let read = db.snapshot_read().expect("snapshot");
        let rows = vec![vec![
            EvalCell::NodeRef(f.node),
            EvalCell::EdgeRef(f.edge),
            EvalCell::Value(Value::Str("hello".to_owned())),
        ]];
        let total =
            preflight_rows_extra_bytes_product(&rows, &read, db.database_id()).expect("preflight");
        for (bytes, message) in [
            (
                total - 1,
                "RowBatch::from_reserved_rows: reservation undercharges accounted_bytes_for(&rows)",
            ),
            (
                total + 1,
                "RowBatch::from_reserved_rows: reservation overcharges accounted_bytes_for(&rows)",
            ),
        ] {
            let gov = MemoryGovernor::new(1 << 20);
            let ctx = ExecCtx::new(&NoProfile, &gov, Caps::default());
            let wrong = gov
                .try_reserve(MemoryOwner::OutputChannel, bytes)
                .expect("reserve");
            let rows = rows.clone();
            let result = catch_unwind(AssertUnwindSafe(|| {
                hydrate_reserved_rows_product(rows, wrong, &read, db.database_id(), OpId(0), &ctx)
            }));
            let payload = result.err().expect("a wrong reservation panics");
            assert!(panic_text(payload).contains(message));
            assert_eq!(gov.in_use(), 0, "released in full on unwind");
            assert_eq!(gov.in_use_by(MemoryOwner::OutputChannel), 0);
        }
    }
}
