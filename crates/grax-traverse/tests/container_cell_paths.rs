//! Container and path cells through the breakers and the result preflight: `Sort` ordering,
//! `Distinct`/`Aggregate` grouping, `Eager`/`Aggregate` governor charges and `MaterializeResults`
//! reservations over `Empty`, `PathRef`, `List` and `Map` cells.

use std::cell::Cell;
use std::collections::BTreeMap;
use std::mem::size_of;

use grax_core::{
    DatabaseId, EdgeId, MemoryGovernor, MemoryOwner, NodeId, PropMap, ResultCell, RowBatch, Value,
};
use grax_storage::Database;
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_traverse::{
    cell_size, AggColumn, AggKind, Aggregate, Caps, CollectProfile, Distinct, Eager, EvalCell,
    ExecCtx, Frame, GroupColumn, MaterializeResults, NodesByIds, OpId, Operator, ProfileSink,
    Project, ProjectFn, Sort, SortColumn, TraverseError,
};

type BoxedOp<'t, P> = Box<dyn Operator<P> + 't>;

/// The deepest nesting a result cell may have.
const DEPTH: usize = 64;

/// Yields `n` rows without writing the frame; a `Project` above it writes the slots.
struct Times(usize);

impl<P: ProfileSink> Operator<P> for Times {
    fn next(&mut self, _frame: &mut Frame, _ctx: &ExecCtx<'_, P>) -> Result<bool, TraverseError> {
        let more = self.0 > 0;
        self.0 = self.0.saturating_sub(1);
        Ok(more)
    }
}

/// One row per cell: the cell in slot 0 and its row index in slot 1.
fn rows_of<'t, P: ProfileSink + 't>(cells: Vec<EvalCell>) -> BoxedOp<'t, P> {
    let count = cells.len();
    let cell_row = Cell::new(0usize);
    let cell: ProjectFn<'t> = Box::new(move |_frame| {
        let i = cell_row.get();
        cell_row.set(i + 1);
        Ok(cells[i].clone())
    });
    let index_row = Cell::new(0usize);
    let index: ProjectFn<'t> = Box::new(move |_frame| {
        let i = index_row.get();
        index_row.set(i + 1);
        Ok(EvalCell::Value(Value::Int(i as i64)))
    });
    Box::new(Project::new(
        OpId(1),
        Box::new(Times(count)),
        vec![(0, cell), (1, index)],
    ))
}

fn read_slot<'t>(slot: usize) -> ProjectFn<'t> {
    Box::new(move |frame: &Frame| Ok(frame.get(slot).clone()))
}

fn int(i: i64) -> EvalCell {
    EvalCell::Value(Value::Int(i))
}

fn path(nodes: &[u64], edges: &[u64]) -> EvalCell {
    EvalCell::PathRef {
        nodes: nodes.iter().map(|&n| NodeId(n)).collect(),
        edges: edges.iter().map(|&e| EdgeId(e)).collect(),
    }
}

fn list(items: Vec<EvalCell>) -> EvalCell {
    EvalCell::List(items)
}

fn map(entries: Vec<(&str, EvalCell)>) -> EvalCell {
    EvalCell::Map(
        entries
            .into_iter()
            .map(|(k, v)| (k.to_string(), v))
            .collect::<BTreeMap<_, _>>(),
    )
}

/// `depth` wrappers around `inner`, as lists or as single-entry maps.
fn nest(inner: EvalCell, depth: usize, maps: bool) -> EvalCell {
    (0..depth).fold(inner, |cell, _| {
        if maps {
            map(vec![("k", cell)])
        } else {
            list(vec![cell])
        }
    })
}

fn describe(cell: &EvalCell) -> String {
    format!("{cell:?}")
}

fn collect_slot<P: ProfileSink>(
    op: &mut BoxedOp<'_, P>,
    frame: &mut Frame,
    ctx: &ExecCtx<'_, P>,
    slot: usize,
) -> Result<Vec<EvalCell>, TraverseError> {
    let mut out = Vec::new();
    while op.next(frame, ctx)? {
        out.push(frame.get(slot).clone());
    }
    Ok(out)
}

fn int_of(cell: &EvalCell) -> i64 {
    match cell {
        EvalCell::Value(Value::Int(i)) => *i,
        other => panic!("expected an int, got {other:?}"),
    }
}

fn is_depth_cap(err: &TraverseError) -> bool {
    matches!(err, TraverseError::Cap("max_result_nesting_depth"))
}

fn sort_by_slot_zero<'t, P: ProfileSink + 't>(
    input: BoxedOp<'t, P>,
    descending: bool,
) -> BoxedOp<'t, P> {
    let cols = vec![SortColumn {
        key: read_slot(0),
        descending,
    }];
    Box::new(Sort::new(OpId(2), input, cols, DatabaseId(0)))
}

/// The cells in slot 0 after sorting `cells`, as their row indices (slot 1) in output order.
fn sorted_indices(cells: Vec<EvalCell>, descending: bool) -> Vec<i64> {
    let gov = MemoryGovernor::new(1 << 20);
    let profile = CollectProfile::new(3);
    let ctx = ExecCtx::new(&profile, &gov, Caps::default());
    let mut op = sort_by_slot_zero(rows_of(cells), descending);
    let mut frame = Frame::new(2, 0);
    let out = collect_slot(&mut op, &mut frame, &ctx, 1).expect("sorted");
    assert_eq!(gov.in_use(), 0, "released after the last row");
    out.iter().map(int_of).collect()
}

#[test]
fn sort_orders_empty_path_list_and_map_cells_by_the_total_order() {
    // Arrival order, by index: the total order ranks lists, then maps, then paths, then NULL.
    let cells = vec![
        EvalCell::Empty,                   // 0
        path(&[1, 2], &[7]),               // 1
        map(vec![("a", int(1))]),          // 2
        list(vec![int(1)]),                // 3
        path(&[1], &[]),                   // 4
        list(vec![]),                      // 5
        map(vec![]),                       // 6
        list(vec![EvalCell::Empty]),       // 7
        list(vec![int(5)]),                // 8
        map(vec![("a", EvalCell::Empty)]), // 9
        map(vec![("a", path(&[3], &[]))]), // 10
        map(vec![("a", int(2))]),          // 11
        EvalCell::Empty,                   // 12
        list(vec![int(1), int(0)]),        // 13
        path(&[1, 2], &[6]),               // 14
        map(vec![("b", int(0))]),          // 15
        list(vec![path(&[9], &[])]),       // 16
    ];
    let ascending = sorted_indices(cells.clone(), false);
    // Lists: [] < [1] < [1, 0] < [5] < [path] < [NULL]; maps by key then value: {} < {a: 1} <
    // {a: 2} < {a: path} < {a: NULL} < {b: 0}; paths by nodes then edges; NULL last, stable.
    assert_eq!(
        ascending,
        [5, 3, 13, 8, 16, 7, 6, 2, 11, 10, 9, 15, 4, 14, 1, 0, 12]
    );
    let descending = sorted_indices(cells, true);
    assert_eq!(
        descending,
        [0, 12, 1, 14, 4, 15, 9, 10, 11, 2, 6, 7, 16, 8, 13, 3, 5]
    );
}

#[test]
fn sort_keeps_arrival_order_among_equal_container_keys() {
    let cells = vec![
        map(vec![("a", list(vec![int(1)]))]),
        list(vec![path(&[1], &[2])]),
        map(vec![("a", list(vec![int(1)]))]),
        list(vec![path(&[1], &[2])]),
        EvalCell::Empty,
        EvalCell::Empty,
    ];
    assert_eq!(sorted_indices(cells.clone(), false), [1, 3, 0, 2, 4, 5]);
    assert_eq!(sorted_indices(cells, true), [4, 5, 0, 2, 1, 3]);
}

#[test]
fn sort_accepts_the_deepest_cell_and_refuses_one_level_more() {
    for maps in [false, true] {
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(3);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());

        let at_bound = nest(EvalCell::Empty, DEPTH, maps);
        let mut op = sort_by_slot_zero(rows_of(vec![at_bound.clone(), at_bound]), false);
        let mut frame = Frame::new(2, 0);
        let out = collect_slot(&mut op, &mut frame, &ctx, 1).expect("at the bound");
        assert_eq!(out.len(), 2);
        assert_eq!(gov.in_use(), 0);

        let too_deep = nest(EvalCell::Empty, DEPTH + 1, maps);
        let too_deep_bytes = cell_size(&too_deep);
        let mut op = sort_by_slot_zero(rows_of(vec![int(1), too_deep]), false);
        let mut frame = Frame::new(2, 0);
        let err = op.next(&mut frame, &ctx).expect_err("one past the bound");
        assert!(is_depth_cap(&err), "{err:?}");
        assert!(!op.next(&mut frame, &ctx).expect("fused"));
        assert_eq!(gov.in_use(), too_deep_bytes, "the projected row");
        drop(frame);
        assert_eq!(gov.in_use(), 0, "released on the error");
    }
}

fn distinct_over_slot_zero<'t, P: ProfileSink + 't>(cells: Vec<EvalCell>) -> BoxedOp<'t, P> {
    Box::new(Distinct::new(OpId(2), rows_of(cells), vec![0]))
}

/// Cells in groups of equal key, in first-occurrence order; `i` is the row index (slot 1).
fn grouping_input() -> Vec<EvalCell> {
    vec![
        EvalCell::Empty,                                      // 0: group A
        EvalCell::Empty,                                      // 1: A
        path(&[1], &[]),                                      // 2: group B
        path(&[1], &[]),                                      // 3: B
        path(&[1], &[2]),                                     // 4: group C
        path(&[2], &[]),                                      // 5: group D
        map(vec![("a", int(1))]),                             // 6: group E
        map(vec![("a", int(1))]),                             // 7: E
        map(vec![("a", EvalCell::Value(Value::Float(1.0)))]), // 8: E (1 == 1.0)
        map(vec![("a", int(2))]),                             // 9: group F
        map(vec![("b", int(1))]),                             // 10: group G
        map(vec![("a", path(&[1], &[]))]),                    // 11: group H
        map(vec![("a", path(&[1], &[]))]),                    // 12: H
        map(vec![]),                                          // 13: group I
        map(vec![]),                                          // 14: I
        list(vec![EvalCell::Empty]),                          // 15: group J
        list(vec![EvalCell::Empty]),                          // 16: J
        list(vec![int(1)]),                                   // 17: group K
        EvalCell::Value(Value::List(vec![Value::Int(1)])),    // 18: K (stored list)
        list(vec![int(1), int(1)]),                           // 19: group L
    ]
}

#[test]
fn distinct_merges_equal_container_and_path_keys() {
    let gov = MemoryGovernor::new(1 << 20);
    let profile = CollectProfile::new(3);
    let ctx = ExecCtx::new(&profile, &gov, Caps::default());
    let mut op = distinct_over_slot_zero(grouping_input());
    let mut frame = Frame::new(2, 0);
    let firsts: Vec<i64> = collect_slot(&mut op, &mut frame, &ctx, 1)
        .expect("distinct")
        .iter()
        .map(int_of)
        .collect();
    assert_eq!(firsts, [0, 2, 4, 5, 6, 9, 10, 11, 13, 15, 17, 19]);
    assert_eq!(profile.rows_for(OpId(2)), 12);
    assert_eq!(gov.in_use(), 0);
}

#[test]
fn distinct_refuses_a_key_nested_past_the_bound() {
    for maps in [false, true] {
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(3);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());

        let at_bound = nest(EvalCell::Empty, DEPTH, maps);
        let at_bound_bytes = cell_size(&at_bound);
        let mut op = distinct_over_slot_zero(vec![at_bound]);
        let mut frame = Frame::new(2, 0);
        assert!(op.next(&mut frame, &ctx).expect("at the bound"));
        drop(op);
        assert_eq!(gov.in_use(), at_bound_bytes, "the projected row");
        drop(frame);
        assert_eq!(gov.in_use(), 0, "released on drop");

        let too_deep = nest(EvalCell::Empty, DEPTH + 1, maps);
        let too_deep_bytes = cell_size(&too_deep);
        let mut op = distinct_over_slot_zero(vec![int(1), too_deep]);
        let mut frame = Frame::new(2, 0);
        assert!(op.next(&mut frame, &ctx).expect("first key"));
        let err = op.next(&mut frame, &ctx).expect_err("one past the bound");
        assert!(is_depth_cap(&err), "{err:?}");
        assert_eq!(gov.in_use(), too_deep_bytes, "the projected row");
        drop(frame);
        assert_eq!(gov.in_use(), 0);
    }
}

fn count_by_slot_zero<'t, P: ProfileSink + 't>(cells: Vec<EvalCell>) -> BoxedOp<'t, P> {
    let groups = vec![GroupColumn {
        key: read_slot(0),
        out_slot: 2,
    }];
    let aggs = vec![AggColumn {
        kind: AggKind::CountStar,
        arg: None,
        out_slot: 3,
    }];
    Box::new(Aggregate::new(
        OpId(2),
        rows_of(cells),
        groups,
        aggs,
        DatabaseId(0),
    ))
}

#[test]
fn aggregate_groups_by_container_and_path_keys() {
    let gov = MemoryGovernor::new(1 << 20);
    let profile = CollectProfile::new(3);
    let ctx = ExecCtx::new(&profile, &gov, Caps::default());
    // An unbound key groups with NULL under an aggregate.
    let mut cells = grouping_input();
    cells.push(EvalCell::Value(Value::Null)); // 20: group A
    let mut op = count_by_slot_zero(cells);
    let mut frame = Frame::new(4, 0);
    let mut groups = Vec::new();
    while op.next(&mut frame, &ctx).expect("group") {
        groups.push((describe(frame.get(2)), int_of(frame.get(3))));
    }
    let counts: Vec<i64> = groups.iter().map(|(_, n)| *n).collect();
    assert_eq!(counts, [3, 2, 1, 1, 3, 1, 1, 2, 2, 2, 2, 1]);
    // Each group's key is the first-seen cell, with an unbound key emitted as NULL.
    assert_eq!(groups[0].0, describe(&EvalCell::Value(Value::Null)));
    assert_eq!(groups[1].0, describe(&path(&[1], &[])));
    assert_eq!(groups[4].0, describe(&map(vec![("a", int(1))])));
    assert_eq!(groups[10].0, describe(&list(vec![int(1)])));
    assert_eq!(gov.in_use(), 0);
}

#[test]
fn aggregate_refuses_a_group_key_nested_past_the_bound() {
    for maps in [false, true] {
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(3);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());

        let mut op = count_by_slot_zero(vec![nest(int(1), DEPTH, maps)]);
        let mut frame = Frame::new(4, 0);
        assert!(op.next(&mut frame, &ctx).expect("within the bound"));
        drop(op);

        let too_deep = nest(EvalCell::Empty, DEPTH + 1, maps);
        let too_deep_bytes = cell_size(&too_deep);
        let mut op = count_by_slot_zero(vec![too_deep]);
        let mut frame = Frame::new(4, 0);
        let err = op.next(&mut frame, &ctx).expect_err("one past the bound");
        assert!(is_depth_cap(&err), "{err:?}");
        assert_eq!(gov.in_use(), too_deep_bytes, "the projected row");
        drop(frame);
        assert_eq!(gov.in_use(), 0);
    }
}

/// The `EagerFrontier` bytes held once the second row of `[first, second]` has been emitted, which
/// is that row's charge.
fn eager_held(second: EvalCell) -> usize {
    let gov = MemoryGovernor::new(1 << 20);
    let profile = CollectProfile::new(3);
    let ctx = ExecCtx::new(&profile, &gov, Caps::default());
    let mut op: BoxedOp<'_, CollectProfile> =
        Box::new(Eager::new(OpId(2), rows_of(vec![EvalCell::Empty, second])));
    let mut frame = Frame::new(2, 0);
    assert!(op.next(&mut frame, &ctx).expect("first row"));
    assert!(op.next(&mut frame, &ctx).expect("second row"));
    let held = gov.in_use_by(MemoryOwner::EagerFrontier);
    assert_eq!(gov.in_use(), held);
    assert!(!op.next(&mut frame, &ctx).expect("end"));
    assert_eq!(gov.in_use(), 0, "the end releases the charge");
    held
}

#[test]
fn eager_charges_path_list_and_map_cells_by_their_measure() {
    let slots = 2 * size_of::<EvalCell>();
    let id_bytes = size_of::<NodeId>() + size_of::<EdgeId>();
    let item = size_of::<EvalCell>();
    let entry = size_of::<String>() + size_of::<EvalCell>();

    assert_eq!(eager_held(EvalCell::Empty), slots);
    assert_eq!(eager_held(int(1)), slots);
    assert_eq!(
        eager_held(path(&[1, 2], &[3])),
        slots + 2 * size_of::<NodeId>() + size_of::<EdgeId>()
    );
    assert_eq!(eager_held(path(&[], &[])), slots);
    assert_eq!(
        eager_held(list(vec![EvalCell::Empty, int(1), path(&[1], &[2])])),
        slots + 3 * item + id_bytes
    );
    assert_eq!(
        eager_held(map(vec![("ab", int(1)), ("c", path(&[1], &[2]))])),
        slots + 2 * entry + "ab".len() + "c".len() + id_bytes
    );
    // A map holding a list holding a map: every level is charged.
    let nested = map(vec![(
        "key",
        list(vec![map(vec![("z", path(&[4], &[]))]), EvalCell::Empty]),
    )]);
    let expected =
        slots + (entry + "key".len()) + 2 * item + (entry + "z".len()) + size_of::<NodeId>();
    assert_eq!(eager_held(nested), expected);
}

#[test]
fn eager_refuses_a_cell_nested_past_the_bound_without_a_charge() {
    for maps in [false, true] {
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(3);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());

        let at_bound = nest(EvalCell::Empty, DEPTH, maps);
        let mut op: BoxedOp<'_, CollectProfile> =
            Box::new(Eager::new(OpId(2), rows_of(vec![at_bound])));
        let mut frame = Frame::new(2, 0);
        assert!(op.next(&mut frame, &ctx).expect("at the bound"));
        drop(op);

        let too_deep = nest(EvalCell::Empty, DEPTH + 1, maps);
        let too_deep_bytes = cell_size(&too_deep);
        let mut op: BoxedOp<'_, CollectProfile> =
            Box::new(Eager::new(OpId(2), rows_of(vec![int(1), too_deep])));
        let mut frame = Frame::new(2, 0);
        let err = op.next(&mut frame, &ctx).expect_err("one past the bound");
        assert!(is_depth_cap(&err), "{err:?}");
        assert_eq!(gov.in_use(), too_deep_bytes, "the projected row");
        drop(frame);
        assert_eq!(gov.in_use(), 0);
    }
}

/// The `Query` bytes an `Aggregate` holds over two groups keyed `key` and `Int(1)`, after its
/// first group has been emitted (the table is held until the pull after the last group).
fn aggregate_held(key: EvalCell) -> usize {
    let gov = MemoryGovernor::new(1 << 20);
    let profile = CollectProfile::new(3);
    let ctx = ExecCtx::new(&profile, &gov, Caps::default());
    let mut op = count_by_slot_zero::<CollectProfile>(vec![key, int(1)]);
    let mut frame = Frame::new(4, 0);
    assert!(op.next(&mut frame, &ctx).expect("first group"));
    let held = gov.in_use_by(MemoryOwner::Query);
    assert_eq!(gov.in_use(), held);
    assert!(op.next(&mut frame, &ctx).expect("second group"));
    assert!(!op.next(&mut frame, &ctx).expect("end"));
    assert_eq!(gov.in_use(), 0);
    held
}

#[test]
fn aggregate_charges_the_group_keys_it_holds() {
    let base = aggregate_held(int(0));
    let id_bytes = size_of::<NodeId>() + size_of::<EdgeId>();

    // A path key is charged twice: as the stored key cell and as the grouping key.
    assert_eq!(aggregate_held(path(&[1], &[2])) - base, 2 * id_bytes);
    assert_eq!(aggregate_held(path(&[], &[])), base);

    // A list or map key is charged per item or entry, in both the stored cell and the grouping key.
    let small_list = aggregate_held(list(vec![int(0)]));
    let big_list = aggregate_held(list(vec![int(0), path(&[1], &[2]), int(0)]));
    let item = small_list - base;
    assert!(item > size_of::<EvalCell>());
    assert_eq!(big_list - small_list, 2 * item + 2 * id_bytes);

    let small_map = aggregate_held(map(vec![("a", int(0))]));
    let big_map = aggregate_held(map(vec![("a", int(0)), ("bcd", path(&[1], &[2]))]));
    assert_eq!(
        small_map - base,
        item + 2 * (size_of::<String>() + "a".len())
    );
    assert_eq!(
        big_map - small_map,
        (small_map - base) + 2 * ("bcd".len() - "a".len()) + 2 * id_bytes
    );
}

fn with_database(name: &str, body: impl FnOnce(&Database)) {
    let target = TemporaryDatabaseTarget::reserve(name).expect("reserve");
    let authority = TemporaryCleanupAuthority::new(target);
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path))
        .expect("create the database");
    body(owned.handle());
    owned.close().expect("close");
}

fn materialize_with(
    db: &Database,
    cell: EvalCell,
    gov: &MemoryGovernor,
) -> Result<RowBatch, TraverseError> {
    let node = db.create_node(vec![], PropMap::new()).expect("create");
    let view = db.snapshot_read().expect("snapshot");
    let profile = CollectProfile::new(3);
    let ctx = ExecCtx::new(&profile, gov, Caps::default());
    let project: Project<'_, CollectProfile> = Project::new(
        OpId(1),
        Box::new(NodesByIds::new(OpId(0), vec![node], 0)),
        vec![(1, Box::new(move |_f: &Frame| Ok(cell.clone())))],
    );
    MaterializeResults::from_product(
        OpId(2),
        Box::new(project),
        &view,
        db.database_id(),
        vec![1],
        Frame::new(2, 0),
    )
    .into_batch(&ctx)
}

#[test]
fn materialize_reserves_bytes_for_maps_including_nested_ones() {
    with_database("container-cell-materialize", |db| {
        let row = size_of::<Vec<ResultCell>>() + size_of::<ResultCell>();
        let entry = size_of::<String>() + size_of::<ResultCell>();
        let id_bytes = size_of::<NodeId>() + size_of::<EdgeId>();

        let cases: Vec<(EvalCell, usize)> = vec![
            (map(vec![]), row),
            (map(vec![("ab", int(1))]), row + entry + 2),
            (
                map(vec![
                    ("a", map(vec![("bc", path(&[1], &[2]))])),
                    ("d", int(1)),
                ]),
                row + 2 * entry + 1 + 1 + (entry + 2 + id_bytes),
            ),
            (
                map(vec![(
                    "k",
                    list(vec![map(vec![("z", EvalCell::Value(Value::Int(1)))])]),
                )]),
                row + (entry + 1) + size_of::<ResultCell>() + (entry + 1),
            ),
        ];
        for (cell, expected) in cases {
            let gov = MemoryGovernor::new(1 << 20);
            let batch = materialize_with(db, cell, &gov).expect("materialized");
            assert_eq!(batch.reserved_bytes(), expected);
            assert_eq!(
                batch.reserved_bytes(),
                RowBatch::accounted_bytes_for(batch.rows())
            );
            assert_eq!(gov.in_use_by(MemoryOwner::OutputChannel), expected);
            drop(batch);
            assert_eq!(gov.in_use(), 0);
        }
    });
}

#[test]
fn materialize_refuses_a_nested_map_past_the_bound() {
    with_database("container-cell-materialize-depth", |db| {
        let gov = MemoryGovernor::new(1 << 20);
        let at_bound = nest(int(1), DEPTH, true);
        materialize_with(db, at_bound, &gov).expect("at the bound");
        assert_eq!(gov.in_use(), 0);

        let too_deep = nest(int(1), DEPTH + 1, true);
        let err = materialize_with(db, too_deep, &gov)
            .err()
            .expect("one past the bound");
        assert!(is_depth_cap(&err), "{err:?}");
        assert_eq!(gov.in_use(), 0);
    });
}

/// `Eager` above the `Aggregate` that collected a list: the list stays charged while the frame
/// holds it, after the aggregate has released its own charge.
#[test]
fn a_collected_list_is_charged_while_the_frame_holds_it() {
    let gov = MemoryGovernor::new(1 << 20);
    let profile = CollectProfile::new(4);
    let ctx = ExecCtx::new(&profile, &gov, Caps::default());
    let collect = AggColumn {
        kind: AggKind::Collect,
        arg: Some(read_slot(0)),
        out_slot: 2,
    };
    let rows = rows_of(vec![int(1); 1000]);
    let aggregate: BoxedOp<'_, CollectProfile> = Box::new(Aggregate::new(
        OpId(2),
        rows,
        Vec::new(),
        vec![collect],
        DatabaseId(0),
    ));
    let mut op = Eager::new(OpId(3), aggregate);
    let mut frame = Frame::new(3, 0);
    assert!(op.next(&mut frame, &ctx).expect("row"));
    assert!(matches!(frame.get(2), EvalCell::List(items) if items.len() == 1000));
    assert_eq!(gov.in_use_by(MemoryOwner::Query), 0);
    assert_eq!(
        gov.in_use_by(MemoryOwner::EagerFrontier),
        3 * size_of::<EvalCell>() + 1000 * size_of::<EvalCell>()
    );
    assert!(!op.next(&mut frame, &ctx).expect("end"));
    assert_eq!(gov.in_use(), 0);
}
