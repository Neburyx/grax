//! `SetProp`: the property and replace forms over real persisted databases, with
//! read-your-own-writes through the write's local read view. It also covers the label and merge
//! forms, the `SET` type errors, and the failure legs.
//!
//! `LocalTraversalReadProduct` is sealed and only the write transaction hands out a `LocalRead`;
//! J-6 keeps that call out of `src/`, so every `SetProp` proof lives here.

use std::cell::Cell;
use std::rc::Rc;

use grax_core::{
    DatabaseId, EdgeId, LabelId, MemoryGovernor, NodeId, PropKeyId, PropMap, RelTypeId, Value,
};
use grax_storage::{Database, LocalRead, StorageError, WriteLimits, WriteTxn};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_traverse::{
    Caps, CollectProfile, EvalCell, ExecCtx, Frame, NodesByIds, OpId, Operator, Project, ProjectFn,
    SetItemSpec, SetProp, TraverseError,
};

type Boxed<'t> = Box<dyn Operator<CollectProfile> + 't>;

const OP: OpId = OpId(0);

fn fresh(tag: &str) -> (TemporaryCleanupAuthority, OwnedTemporaryDatabase<Database>) {
    let target = TemporaryDatabaseTarget::reserve(tag).expect("reserve");
    let authority = TemporaryCleanupAuthority::new(target);
    let owned = OwnedTemporaryDatabase::create(&authority, |p| Database::create(p)).expect("db");
    (authority, owned)
}

/// Drops the handle and opens the same path again, so only committed state is read.
fn reopen(
    authority: &TemporaryCleanupAuthority,
    owned: OwnedTemporaryDatabase<Database>,
) -> OwnedTemporaryDatabase<Database> {
    drop(owned);
    OwnedTemporaryDatabase::create(authority, |p| Database::open(p)).expect("reopen")
}

fn props(entries: &[(u32, Value)]) -> PropMap {
    entries
        .iter()
        .map(|(k, v)| (PropKeyId(*k), v.clone()))
        .collect()
}

/// Committed: `a` `{0: 1, 1: 2}`, `b` `{}`, and `e = a -> b` `{0: 7}`.
fn seed(db: &Database) -> (NodeId, NodeId, EdgeId) {
    let a = db
        .create_node(
            vec![LabelId(1)],
            props(&[(0, Value::Int(1)), (1, Value::Int(2))]),
        )
        .expect("a");
    let b = db.create_node(vec![LabelId(1)], PropMap::new()).expect("b");
    let e = db
        .create_edge(a, b, RelTypeId(1), props(&[(0, Value::Int(7))]))
        .expect("e");
    (a, b, e)
}

/// `Value` has no `PartialEq`, so maps compare by their `Debug` text.
fn assert_props(actual: PropMap, expected: &[(u32, Value)]) {
    assert_eq!(format!("{actual:?}"), format!("{:?}", props(expected)));
}

fn node_props(db: &Database, id: NodeId) -> PropMap {
    db.node(id).expect("read").expect("node present").props
}

fn edge_props(db: &Database, id: EdgeId) -> PropMap {
    db.edge(id).expect("read").expect("edge present").props
}

fn lit<'t>(v: Value) -> ProjectFn<'t> {
    Box::new(move |_| Ok(EvalCell::Value(v.clone())))
}

fn prop<'t>(slot: usize, key: u32, value: Value) -> SetItemSpec<'t> {
    SetItemSpec::Property {
        slot,
        key: PropKeyId(key),
        value: lit(value),
    }
}

fn replace<'t>(slot: usize, entries: &[(u32, Value)]) -> SetItemSpec<'t> {
    let props = entries
        .iter()
        .map(|(k, v)| (PropKeyId(*k), lit(v.clone())))
        .collect();
    SetItemSpec::Replace { slot, props }
}

/// One row per id, the node in slot 0 and, when given, `edge` in slot 1.
fn rows(ids: Vec<NodeId>, edge: Option<EdgeId>) -> Boxed<'static> {
    let scan: Boxed<'static> = Box::new(NodesByIds::new(OpId(1), ids, 0));
    let bind = edge.map(|e| {
        let cell: ProjectFn<'static> = Box::new(move |_| Ok(EvalCell::EdgeRef(e)));
        (1, cell)
    });
    Box::new(Project::new(OpId(2), scan, bind.into_iter().collect()))
}

/// Counts the pulls its input receives.
struct Counted<'t> {
    input: Boxed<'t>,
    pulls: Rc<Cell<usize>>,
}

impl Operator<CollectProfile> for Counted<'_> {
    fn next(
        &mut self,
        frame: &mut Frame,
        ctx: &ExecCtx<'_, CollectProfile>,
    ) -> Result<bool, TraverseError> {
        self.pulls.set(self.pulls.get() + 1);
        self.input.next(frame, ctx)
    }
}

/// Drives `SetProp` over `input` to its terminal and returns each yielded row's slot-0 node with
/// the terminal. Checks on every drive: one `record_row` per row and no `record_work`, and the
/// fuse: a further `next` is `Ok(false)` and pulls nothing.
fn set_over<'t>(
    write: &'t WriteTxn<'_>,
    local: &'t LocalRead<'_>,
    db: DatabaseId,
    input: Boxed<'t>,
    items: Vec<SetItemSpec<'t>>,
) -> (Vec<NodeId>, Result<(), TraverseError>) {
    let gov = MemoryGovernor::new(1 << 20);
    let profile = CollectProfile::new(3);
    let ctx = ExecCtx::new(&profile, &gov, Caps::default());
    let pulls = Rc::new(Cell::new(0));
    let counted = Box::new(Counted {
        input,
        pulls: Rc::clone(&pulls),
    });
    let mut op = SetProp::new(OP, counted, items, write, local, db);
    let mut frame = Frame::new(2, 0);
    let mut yielded = Vec::new();
    let end = loop {
        match op.next(&mut frame, &ctx) {
            Ok(true) => yielded.push(frame.node_at(0).expect("slot 0 keeps its node")),
            Ok(false) => break Ok(()),
            Err(e) => break Err(e),
        }
    };
    let before = pulls.get();
    assert!(matches!(op.next(&mut frame, &ctx), Ok(false)), "fused");
    assert_eq!(pulls.get(), before, "a fused SetProp pulls nothing");
    assert_eq!(profile.rows_for(OP), yielded.len() as u64);
    assert_eq!(profile.work_for(OP), 0);
    (yielded, end)
}

/// Runs `items` over one row per id in a fresh write, which it commits.
fn set_and_commit(
    db: &Database,
    ids: Vec<NodeId>,
    edge: Option<EdgeId>,
    items: Vec<SetItemSpec<'static>>,
) -> Vec<NodeId> {
    let write = db.begin_write().expect("write");
    let yielded = {
        let local = write.local_read();
        let (yielded, end) = set_over(&write, &local, db.database_id(), rows(ids, edge), items);
        end.expect("the drive ends");
        yielded
    };
    write.commit().expect("commit");
    yielded
}

#[test]
fn set_a_node_property() {
    let (authority, owned) = fresh("setprop-node");
    let (a, b, _) = seed(owned.handle());
    // A list cell is converted element-wise (D-3), not taken as a stored value.
    let list: ProjectFn<'static> = Box::new(|_| {
        let ints = [1, 2].map(|i| EvalCell::Value(Value::Int(i)));
        Ok(EvalCell::List(ints.to_vec()))
    });
    let items = vec![
        prop(0, 2, Value::Int(9)),
        SetItemSpec::Property {
            slot: 0,
            key: PropKeyId(3),
            value: list,
        },
    ];
    let yielded = set_and_commit(owned.handle(), vec![a], None, items);
    assert_eq!(yielded, [a], "one row, its slot unchanged");
    let owned = reopen(&authority, owned);
    let ints = Value::List(vec![Value::Int(1), Value::Int(2)]);
    let expected = [
        (0, Value::Int(1)),
        (1, Value::Int(2)),
        (2, Value::Int(9)),
        (3, ints),
    ];
    assert_props(node_props(owned.handle(), a), &expected);
    assert_props(node_props(owned.handle(), b), &[]);
}

#[test]
fn set_an_edge_property() {
    let (authority, owned) = fresh("setprop-edge");
    let (a, _, e) = seed(owned.handle());
    let items = vec![prop(1, 1, Value::Str("x".into()))];
    set_and_commit(owned.handle(), vec![a], Some(e), items);
    let owned = reopen(&authority, owned);
    let expected = [(0, Value::Int(7)), (1, Value::Str("x".into()))];
    assert_props(edge_props(owned.handle(), e), &expected);
    assert_props(
        node_props(owned.handle(), a),
        &[(0, Value::Int(1)), (1, Value::Int(2))],
    );
}

#[test]
fn set_null_removes_the_key() {
    let (authority, owned) = fresh("setprop-null");
    let (a, _, e) = seed(owned.handle());
    let items = vec![prop(0, 1, Value::Null), prop(1, 0, Value::Null)];
    set_and_commit(owned.handle(), vec![a], Some(e), items);
    let owned = reopen(&authority, owned);
    assert_props(node_props(owned.handle(), a), &[(0, Value::Int(1))]);
    assert_props(edge_props(owned.handle(), e), &[]);
}

#[test]
fn items_apply_in_written_order_over_pending_keys() {
    let (authority, owned) = fresh("setprop-order");
    let db = owned.handle();
    let (a, b, _) = seed(db);
    let write = db.begin_write().expect("write");
    write
        .set_node_prop(a, PropKeyId(4), Value::Int(1))
        .expect("pending key");
    {
        let local = write.local_read();
        let items = vec![prop(0, 4, Value::Int(2)), prop(0, 4, Value::Int(3))];
        let (yielded, end) = set_over(
            &write,
            &local,
            db.database_id(),
            rows(vec![a, b], None),
            items,
        );
        end.expect("the drive ends");
        assert_eq!(yielded, [a, b], "rows in input order");
    }
    write.commit().expect("commit");
    let owned = reopen(&authority, owned);
    let expected = [(0, Value::Int(1)), (1, Value::Int(2)), (4, Value::Int(3))];
    assert_props(node_props(owned.handle(), a), &expected);
    assert_props(node_props(owned.handle(), b), &[(4, Value::Int(3))]);
}

#[test]
fn replace_clears_absent_keys() {
    let (authority, owned) = fresh("setprop-replace");
    let (a, _, _) = seed(owned.handle());
    let entries = [
        (2, Value::Int(20)),
        (0, Value::Int(10)),
        (2, Value::Int(21)),
    ];
    set_and_commit(owned.handle(), vec![a], None, vec![replace(0, &entries)]);
    let owned = reopen(&authority, owned);
    // Key 1 is cleared; the repeated key 2 keeps its last value.
    assert_props(
        node_props(owned.handle(), a),
        &[(0, Value::Int(10)), (2, Value::Int(21))],
    );
}

#[test]
fn replace_with_a_null_entry_leaves_it_absent() {
    let (authority, owned) = fresh("setprop-replace-null");
    let (a, _, _) = seed(owned.handle());
    let entries = [(0, Value::Null), (3, Value::Int(3)), (5, Value::Null)];
    set_and_commit(owned.handle(), vec![a], None, vec![replace(0, &entries)]);
    let owned = reopen(&authority, owned);
    assert_props(node_props(owned.handle(), a), &[(3, Value::Int(3))]);
}

#[test]
fn replace_an_edge() {
    let (authority, owned) = fresh("setprop-replace-edge");
    let (a, _, e) = seed(owned.handle());
    let items = vec![replace(1, &[(1, Value::Str("y".into()))])];
    set_and_commit(owned.handle(), vec![a], Some(e), items);
    let owned = reopen(&authority, owned);
    assert_props(
        edge_props(owned.handle(), e),
        &[(1, Value::Str("y".into()))],
    );
    assert_props(
        node_props(owned.handle(), a),
        &[(0, Value::Int(1)), (1, Value::Int(2))],
    );
}

#[test]
fn replace_sees_a_pending_key() {
    let (authority, owned) = fresh("setprop-ryow-key");
    let db = owned.handle();
    let (a, _, _) = seed(db);
    let write = db.begin_write().expect("write");
    write
        .set_node_prop(a, PropKeyId(5), Value::Int(5))
        .expect("pending key");
    {
        let local = write.local_read();
        let items = vec![replace(0, &[(0, Value::Int(10))])];
        let before = write.mutation_progress().0;
        let (_, end) = set_over(&write, &local, db.database_id(), rows(vec![a], None), items);
        end.expect("the drive ends");
        // Keys 1 and 5 removed, key 0 put: a removal of a kept key would be charged too.
        assert_eq!(write.mutation_progress().0 - before, 3);
    }
    write.commit().expect("commit");
    let owned = reopen(&authority, owned);
    // Key 5 exists only in this transaction: a committed read would have kept it.
    assert_props(node_props(owned.handle(), a), &[(0, Value::Int(10))]);
}

#[test]
fn replace_surfaces_a_refused_local_read() {
    let (authority, owned) = fresh("setprop-read-refused");
    let db = owned.handle();
    let (a, _, e) = seed(db);
    let write = db.begin_write().expect("write");
    {
        let local = write.local_read();
        // Inside an ingest the local read view refuses with `BulkIngestActive`: the node, then the
        // edge in slot 1.
        for (slot, edge) in [(0, None), (1, Some(e))] {
            let (yielded, end) = write
                .ingest(|_| {
                    let items = vec![replace(slot, &[(0, Value::Int(10))])];
                    let input = rows(vec![a], edge);
                    Ok(set_over(&write, &local, db.database_id(), input, items))
                })
                .expect("the ingest itself succeeds");
            assert!(yielded.is_empty());
            let refused = matches!(
                end,
                Err(TraverseError::Storage(StorageError::BulkIngestActive))
            );
            assert!(refused, "slot {slot}: {end:?}");
        }
    }
    write.rollback();
    let owned = reopen(&authority, owned);
    assert_props(
        node_props(owned.handle(), a),
        &[(0, Value::Int(1)), (1, Value::Int(2))],
    );
    assert_props(edge_props(owned.handle(), e), &[(0, Value::Int(7))]);
}

#[test]
fn replace_a_node_created_in_the_same_write() {
    let (authority, owned) = fresh("setprop-ryow-created");
    let db = owned.handle();
    let write = db.begin_write().expect("write");
    let c = write
        .create_node(vec![LabelId(1)], props(&[(3, Value::Int(3))]))
        .expect("pending node");
    {
        let local = write.local_read();
        let items = vec![replace(0, &[(4, Value::Int(4))])];
        let (yielded, end) = set_over(&write, &local, db.database_id(), rows(vec![c], None), items);
        end.expect("the drive ends");
        assert_eq!(yielded, [c]);
    }
    write.commit().expect("commit");
    let owned = reopen(&authority, owned);
    assert_props(node_props(owned.handle(), c), &[(4, Value::Int(4))]);
}

#[test]
fn replace_a_node_deleted_in_the_same_write_is_dangling() {
    let (authority, owned) = fresh("setprop-ryow-deleted");
    let db = owned.handle();
    let (a, b, e) = seed(db);
    let write = db.begin_write().expect("write");
    write.delete_edge(e).expect("pending edge delete");
    write.delete_node(b).expect("pending node delete");
    {
        let local = write.local_read();
        let items = vec![replace(0, &[(0, Value::Int(10))])];
        let (yielded, end) = set_over(
            &write,
            &local,
            db.database_id(),
            rows(vec![a, b], None),
            items,
        );
        assert_eq!(yielded, [a], "the first row is staged and yielded");
        assert!(
            matches!(end, Err(TraverseError::DanglingNode(id)) if id == b),
            "{end:?}"
        );
        assert!(!write.is_poisoned());
    }
    write.rollback();
    let owned = reopen(&authority, owned);
    assert_props(
        node_props(owned.handle(), a),
        &[(0, Value::Int(1)), (1, Value::Int(2))],
    );
    assert_props(node_props(owned.handle(), b), &[]);
    assert_props(edge_props(owned.handle(), e), &[(0, Value::Int(7))]);
}

// Story V6b-1b: the label and merge forms, type errors and failure legs.

/// A seeded database, reopened under `limits`.
fn fresh_limited(
    tag: &str,
    limits: WriteLimits,
) -> (
    TemporaryCleanupAuthority,
    OwnedTemporaryDatabase<Database>,
    (NodeId, NodeId, EdgeId),
) {
    let (authority, owned) = fresh(tag);
    let seeded = seed(owned.handle());
    drop(owned);
    let owned =
        OwnedTemporaryDatabase::create(&authority, |p| Database::open_with_limits(p, limits))
            .expect("reopen under limits");
    (authority, owned, seeded)
}

/// One row per id, the node in slot 0 and `bound` in slot 1.
fn bound(ids: Vec<NodeId>, bound: EvalCell) -> Boxed<'static> {
    let scan: Boxed<'static> = Box::new(NodesByIds::new(OpId(1), ids, 0));
    let cell: ProjectFn<'static> = Box::new(move |_| Ok(bound.clone()));
    Box::new(Project::new(OpId(2), scan, vec![(1, cell)]))
}

fn cell<'t>(c: EvalCell) -> ProjectFn<'t> {
    Box::new(move |_| Ok(c.clone()))
}

fn merge<'t>(slot: usize, entries: &[(u32, Value)]) -> SetItemSpec<'t> {
    let props = entries
        .iter()
        .map(|(k, v)| (PropKeyId(*k), lit(v.clone())))
        .collect();
    SetItemSpec::Merge { slot, props }
}

fn labels(db: &Database, id: NodeId) -> Vec<LabelId> {
    db.node(id).expect("read").expect("node present").labels
}

/// Yields its input's rows, then fails where the input would end.
struct Failing(Boxed<'static>);

impl Operator<CollectProfile> for Failing {
    fn next(
        &mut self,
        frame: &mut Frame,
        ctx: &ExecCtx<'_, CollectProfile>,
    ) -> Result<bool, TraverseError> {
        match self.0.next(frame, ctx)? {
            true => Ok(true),
            false => Err(TraverseError::Cap("probe")),
        }
    }
}

#[test]
fn set_labels_adds_each_label() {
    let (authority, owned) = fresh("setprop-labels");
    let (a, b, _) = seed(owned.handle());
    let items = vec![SetItemSpec::Label {
        slot: 0,
        labels: vec![LabelId(2), LabelId(3)],
    }];
    set_and_commit(owned.handle(), vec![a], None, items);
    let owned = reopen(&authority, owned);
    assert_eq!(
        labels(owned.handle(), a),
        [LabelId(1), LabelId(2), LabelId(3)]
    );
    assert_eq!(labels(owned.handle(), b), [LabelId(1)]);
}

#[test]
fn setting_a_present_label_is_a_no_op() {
    let (authority, owned) = fresh("setprop-label-again");
    let (a, _, _) = seed(owned.handle());
    let items = vec![SetItemSpec::Label {
        slot: 0,
        labels: vec![LabelId(1), LabelId(1)],
    }];
    let yielded = set_and_commit(owned.handle(), vec![a], None, items);
    assert_eq!(yielded, [a]);
    let owned = reopen(&authority, owned);
    assert_eq!(labels(owned.handle(), a), [LabelId(1)]);
    assert_props(
        node_props(owned.handle(), a),
        &[(0, Value::Int(1)), (1, Value::Int(2))],
    );
}

#[test]
fn merge_keeps_untouched_keys_and_overwrites() {
    let (authority, owned) = fresh("setprop-merge");
    let (a, _, _) = seed(owned.handle());
    let items = vec![merge(0, &[(1, Value::Int(20)), (4, Value::Int(4))])];
    set_and_commit(owned.handle(), vec![a], None, items);
    let owned = reopen(&authority, owned);
    let expected = [(0, Value::Int(1)), (1, Value::Int(20)), (4, Value::Int(4))];
    assert_props(node_props(owned.handle(), a), &expected);
}

#[test]
fn merge_puts_entries_in_written_order_and_null_removes() {
    let (authority, owned) = fresh("setprop-merge-edge");
    let (a, _, e) = seed(owned.handle());
    // Per entry in order: key 0 is put, then removed by the later null.
    let entries = [(0, Value::Int(8)), (0, Value::Null), (2, Value::Int(2))];
    set_and_commit(owned.handle(), vec![a], Some(e), vec![merge(1, &entries)]);
    let owned = reopen(&authority, owned);
    assert_props(edge_props(owned.handle(), e), &[(2, Value::Int(2))]);
}

#[test]
fn an_empty_merge_over_a_non_entity_is_a_no_op() {
    let (_authority, owned) = fresh("setprop-merge-empty");
    let db = owned.handle();
    let (a, _, _) = seed(db);
    let write = db.begin_write().expect("write");
    let local = write.local_read();
    let input = bound(vec![a], EvalCell::Value(Value::Int(5)));
    let (yielded, end) = set_over(&write, &local, db.database_id(), input, vec![merge(1, &[])]);
    end.expect("an empty merge checks nothing");
    assert_eq!(yielded, [a]);
    assert_eq!(write.mutation_progress().0, 0);
}

#[test]
fn a_refused_property_value_is_raised_before_storage() {
    let (authority, owned) = fresh("setprop-refused");
    let db = owned.handle();
    let (a, b, _) = seed(db);
    let write = db.begin_write().expect("write");
    {
        let local = write.local_read();
        let items = vec![SetItemSpec::Property {
            slot: 0,
            key: PropKeyId(5),
            value: cell(EvalCell::NodeRef(b)),
        }];
        let (yielded, end) = set_over(&write, &local, db.database_id(), rows(vec![a], None), items);
        assert!(yielded.is_empty());
        let refused = matches!(end, Err(TraverseError::NotAPropertyValue("a node")));
        assert!(refused, "{end:?}");
        assert_eq!(write.mutation_progress().0, 0, "storage was not called");
        assert!(!write.is_poisoned());
    }
    let c = write
        .create_node(vec![LabelId(2)], PropMap::new())
        .expect("the write goes on");
    write.commit().expect("commit");
    let owned = reopen(&authority, owned);
    assert_props(
        node_props(owned.handle(), a),
        &[(0, Value::Int(1)), (1, Value::Int(2))],
    );
    assert_eq!(labels(owned.handle(), c), [LabelId(2)]);
}

#[test]
fn a_refused_replace_value_is_raised_before_any_read_or_removal() {
    let (authority, owned) = fresh("setprop-replace-refused");
    let db = owned.handle();
    let (a, b, e) = seed(db);
    let write = db.begin_write().expect("write");
    {
        let local = write.local_read();
        let items = vec![SetItemSpec::Replace {
            slot: 0,
            props: vec![
                (PropKeyId(0), lit(Value::Int(10))),
                (PropKeyId(1), cell(EvalCell::EdgeRef(e))),
            ],
        }];
        let (_, end) = set_over(&write, &local, db.database_id(), rows(vec![a], None), items);
        assert!(
            matches!(end, Err(TraverseError::NotAPropertyValue("an edge"))),
            "{end:?}"
        );
        assert_eq!(write.mutation_progress().0, 0, "nothing removed or put");
        // The whole map is evaluated before the local read: `b`, gone in this write, is not `Dangling`.
        write.delete_edge(e).expect("pending edge delete");
        write.delete_node(b).expect("pending node delete");
        let items = vec![SetItemSpec::Replace {
            slot: 0,
            props: vec![(PropKeyId(0), cell(EvalCell::NodeRef(a)))],
        }];
        let (_, end) = set_over(&write, &local, db.database_id(), rows(vec![b], None), items);
        assert!(
            matches!(end, Err(TraverseError::NotAPropertyValue("a node"))),
            "{end:?}"
        );
    }
    write.rollback();
    let owned = reopen(&authority, owned);
    assert_props(
        node_props(owned.handle(), a),
        &[(0, Value::Int(1)), (1, Value::Int(2))],
    );
    assert_props(node_props(owned.handle(), b), &[]);
}

#[test]
fn non_entity_targets_are_type_errors() {
    let (authority, owned) = fresh("setprop-types");
    let db = owned.handle();
    let (a, b, e) = seed(db);
    let write = db.begin_write().expect("write");
    {
        let local = write.local_read();
        let refused = || cell(EvalCell::NodeRef(b));
        let cells = [
            EvalCell::Value(Value::Int(5)),
            EvalCell::Value(Value::Null),
            EvalCell::Empty,
        ];
        for target in cells {
            // A valid value, then a refused one: the target is checked first, so both refusals give
            // `SlotNotEntity` for every form.
            let items = [
                prop(1, 0, Value::Int(10)),
                SetItemSpec::Property {
                    slot: 1,
                    key: PropKeyId(0),
                    value: refused(),
                },
                SetItemSpec::Replace {
                    slot: 1,
                    props: vec![(PropKeyId(0), refused())],
                },
                SetItemSpec::Merge {
                    slot: 1,
                    props: vec![(PropKeyId(0), refused())],
                },
            ];
            for (form, item) in items.into_iter().enumerate() {
                let input = bound(vec![a], target.clone());
                let (yielded, end) = set_over(&write, &local, db.database_id(), input, vec![item]);
                assert!(yielded.is_empty());
                let typed = matches!(end, Err(TraverseError::SlotNotEntity(1)));
                assert!(typed, "{target:?}, form {form}: {end:?}");
            }
        }
        for target in [EvalCell::EdgeRef(e), EvalCell::Value(Value::Int(5))] {
            let items = vec![SetItemSpec::Label {
                slot: 1,
                labels: vec![LabelId(2)],
            }];
            let input = bound(vec![a], target.clone());
            let (_, end) = set_over(&write, &local, db.database_id(), input, items);
            let typed = matches!(end, Err(TraverseError::SlotNotNode(1)));
            assert!(typed, "{target:?}: {end:?}");
        }
        assert_eq!(write.mutation_progress().0, 0, "nothing staged");
    }
    write.rollback();
    let owned = reopen(&authority, owned);
    assert_eq!(labels(owned.handle(), a), [LabelId(1)]);
    assert_props(
        node_props(owned.handle(), a),
        &[(0, Value::Int(1)), (1, Value::Int(2))],
    );
    assert_props(edge_props(owned.handle(), e), &[(0, Value::Int(7))]);
}

#[test]
fn each_row_stages_its_own_value() {
    let (authority, owned) = fresh("setprop-rows");
    let (a, b, _) = seed(owned.handle());
    let c = owned
        .handle()
        .create_node(Vec::new(), PropMap::new())
        .expect("c");
    let own_id: ProjectFn<'static> = Box::new(|frame| {
        let id = i64::try_from(frame.node_at(0)?.get()).expect("small id");
        Ok(EvalCell::Value(Value::Int(id)))
    });
    let items = vec![SetItemSpec::Property {
        slot: 0,
        key: PropKeyId(6),
        value: own_id,
    }];
    let yielded = set_and_commit(owned.handle(), vec![a, b, c], None, items);
    assert_eq!(yielded, [a, b, c], "three rows, one record_row each");
    let owned = reopen(&authority, owned);
    for id in [a, b, c] {
        let stored = node_props(owned.handle(), id).remove(&PropKeyId(6));
        let own = i64::try_from(id.get()).expect("small id");
        assert!(matches!(stored, Some(Value::Int(v)) if v == own), "{id:?}");
    }
}

#[test]
fn an_input_error_is_returned_unchanged_and_fuses() {
    let (_authority, owned) = fresh("setprop-input-error");
    let db = owned.handle();
    let (a, _, _) = seed(db);
    let write = db.begin_write().expect("write");
    {
        let local = write.local_read();
        let input = Box::new(Failing(rows(vec![a], None)));
        let items = vec![prop(0, 6, Value::Int(6))];
        let (yielded, end) = set_over(&write, &local, db.database_id(), input, items);
        assert_eq!(yielded, [a], "the row before the failure is yielded");
        assert!(matches!(end, Err(TraverseError::Cap("probe"))), "{end:?}");
    }
    write.rollback();
}

#[test]
fn storage_refusals_go_through_map_write_error() {
    let limits = WriteLimits {
        max_write_mutations: 1,
        ..WriteLimits::default()
    };
    let (authority, owned, (a, _, _)) = fresh_limited("setprop-too-large", limits);
    let db = owned.handle();
    let forms = [
        vec![prop(0, 2, Value::Int(9)), prop(0, 3, Value::Int(9))],
        vec![SetItemSpec::Label {
            slot: 0,
            labels: vec![LabelId(2), LabelId(3)],
        }],
    ];
    for (form, items) in forms.into_iter().enumerate() {
        let write = db.begin_write().expect("write");
        {
            let local = write.local_read();
            let (yielded, end) =
                set_over(&write, &local, db.database_id(), rows(vec![a], None), items);
            assert!(yielded.is_empty());
            let structured = matches!(
                &end,
                Err(TraverseError::WriteTooLarge(reason)) if reason.contains("exceeds cap")
            );
            assert!(structured, "form {form}: {end:?}");
            assert!(write.is_poisoned());
        }
        write.rollback();
    }
    let owned = reopen(&authority, owned);
    assert_eq!(labels(owned.handle(), a), [LabelId(1)]);
    assert_props(
        node_props(owned.handle(), a),
        &[(0, Value::Int(1)), (1, Value::Int(2))],
    );
}

// Story V6b-4: `SetProp` passes one control checkpoint per row, after the pull and before any item
// is staged. `control_tests`' helpers are private to `src`, so these legs bring their own.

#[cfg(feature = "control-test")]
mod control {
    use std::time::Duration;

    use grax_core::{CancellationToken, Deadline};
    use grax_traverse::control_test::{set_deadline_forced, set_on_mutation, ResetGuard};

    use super::*;

    /// Counts the hook's calls; at call `at`, cancels `token` or forces the deadline.
    fn trip_at(at: usize, cancel: bool, token: &CancellationToken) -> Rc<Cell<usize>> {
        let calls = Rc::new(Cell::new(0));
        let observed = Rc::clone(&calls);
        let token = token.clone();
        set_on_mutation(Some(Box::new(move || {
            observed.set(observed.get() + 1);
            if observed.get() == at {
                if cancel {
                    token.cancel();
                } else {
                    set_deadline_forced(true);
                }
            }
        })));
        calls
    }

    /// What a controlled drive did: its terminal, the hook's calls, the rows yielded, and whether
    /// `a` and `b` hold `0: 9` after the write is committed (or rolled back) and the files reopened.
    type Controlled = (String, usize, usize, [bool; 2]);

    /// `SET n.0 = 9` over `a`, `b`, under a token and a deadline an hour away, tripped at checkpoint
    /// `at`.
    fn controlled(tag: &str, at: usize, cancel: bool, commit: bool) -> Controlled {
        let _reset = ResetGuard::new();
        let (authority, owned) = fresh(tag);
        let (a, b, _) = seed(owned.handle());
        let db = owned.handle();
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(3);
        let token = CancellationToken::new();
        let ctx = ExecCtx::new(&profile, &gov, Caps::default())
            .with_cancel(token.clone())
            .with_deadline(Deadline::after(Duration::from_secs(3600)));
        let calls = trip_at(at, cancel, &token);
        let write = db.begin_write().expect("write");
        let (end, hooked, yielded) = {
            let local = write.local_read();
            let items = vec![prop(0, 0, Value::Int(9))];
            let input = rows(vec![a, b], None);
            let mut op = SetProp::new(OP, input, items, &write, &local, db.database_id());
            let mut frame = Frame::new(2, 0);
            let mut yielded = 0;
            let end = loop {
                match op.next(&mut frame, &ctx) {
                    Ok(true) => yielded += 1,
                    Ok(false) => break Ok(()),
                    Err(e) => break Err(e),
                }
            };
            let hooked = calls.get();
            assert!(matches!(op.next(&mut frame, &ctx), Ok(false)), "fused");
            assert_eq!(calls.get(), hooked, "a fused SetProp passes no checkpoint");
            drop(op);
            (end, hooked, yielded)
        };
        if commit {
            write.commit().expect("the staged prefix commits");
        } else {
            write.rollback();
        }
        let owned = reopen(&authority, owned);
        let nine = |id| {
            let props = node_props(owned.handle(), id);
            matches!(props.get(&PropKeyId(0)), Some(Value::Int(9)))
        };
        (format!("{end:?}"), hooked, yielded, [nine(a), nine(b)])
    }

    #[test]
    fn a_forced_deadline_at_row_2_keeps_row_1() {
        let want = "Err(DeadlineExceeded)".to_owned();
        let committed = controlled("set-deadline-commit", 2, false, true);
        assert_eq!(committed, (want.clone(), 2, 1, [true, false]));
        let rolled_back = controlled("set-deadline-rollback", 2, false, false);
        assert_eq!(rolled_back, (want, 2, 1, [false, false]));
    }

    #[test]
    fn a_cancel_at_row_1_stages_nothing() {
        let got = controlled("set-cancel", 1, true, true);
        assert_eq!(got, ("Err(Cancelled)".to_owned(), 1, 0, [false, false]));
        let never = controlled("set-never", usize::MAX, true, true);
        assert_eq!(never, ("Ok(())".to_owned(), 2, 2, [true, true]));
    }

    /// `SET n.0 = 9, n.1 = 9` over `a`, `b`, with the hook tripping a forced deadline at checkpoint
    /// `at`; `controlled` attaches a deadline an hour away, otherwise the context has no control.
    /// Returns the hook's calls and, after commit and reopen, whether `a` and `b` hold both keys
    /// at 9 (`Some(true)`), neither (`Some(false)`) or only one (`None`).
    fn two_items(tag: &str, at: usize, controlled: bool) -> (usize, [Option<bool>; 2]) {
        let _reset = ResetGuard::new();
        let (authority, owned) = fresh(tag);
        let (a, b, _) = seed(owned.handle());
        let db = owned.handle();
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(3);
        let mut ctx = ExecCtx::new(&profile, &gov, Caps::default());
        if controlled {
            ctx = ctx.with_deadline(Deadline::after(Duration::from_secs(3600)));
        }
        let calls = trip_at(at, false, &CancellationToken::new());
        let write = db.begin_write().expect("write");
        {
            let local = write.local_read();
            let items = vec![prop(0, 0, Value::Int(9)), prop(0, 1, Value::Int(9))];
            let mut op = SetProp::new(
                OP,
                rows(vec![a, b], None),
                items,
                &write,
                &local,
                db.database_id(),
            );
            let mut frame = Frame::new(2, 0);
            while matches!(op.next(&mut frame, &ctx), Ok(true)) {}
            drop(op);
        }
        write.commit().expect("the staged prefix commits");
        let owned = reopen(&authority, owned);
        let both = |id| {
            let props = node_props(owned.handle(), id);
            let nine = |k| matches!(props.get(&PropKeyId(k)), Some(Value::Int(9)));
            (nine(0) == nine(1)).then_some(nine(0))
        };
        (calls.get(), [both(a), both(b)])
    }

    #[test]
    fn a_row_of_two_items_passes_one_checkpoint_controlled_or_not() {
        // Armed at checkpoint 2: row 1 is staged whole, row 2 not at all.
        let stopped = two_items("set-two-stopped", 2, true);
        assert_eq!(stopped, (2, [Some(true), Some(false)]));
        for controlled in [true, false] {
            let never = two_items(
                &format!("set-two-never-{controlled}"),
                usize::MAX,
                controlled,
            );
            assert_eq!(never, (2, [Some(true), Some(true)]), "{controlled}");
        }
    }
}
