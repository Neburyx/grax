//! `SetProp` (V6b division, story V6b-1: sub-criterion 2-i-a): the property and replace forms over
//! real persisted databases, with read-your-own-writes through the write's local read view.
//!
//! `LocalTraversalReadProduct` is sealed and only the write transaction hands out a `LocalRead`;
//! J-6 keeps that call out of `src/`, so every `SetProp` proof lives here (division F3, OQ-7).

use std::cell::Cell;
use std::rc::Rc;

use grax_core::{
    DatabaseId, EdgeId, LabelId, MemoryGovernor, NodeId, PropKeyId, PropMap, RelTypeId, Value,
};
use grax_storage::{Database, LocalRead, StorageError, WriteTxn};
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
    let local = write.local_read();
    let (yielded, end) = set_over(&write, &local, db.database_id(), rows(ids, edge), items);
    end.expect("the drive ends");
    drop(local);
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
    drop(local);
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
    let local = write.local_read();
    let items = vec![replace(0, &[(0, Value::Int(10))])];
    let before = write.mutation_progress().0;
    let (_, end) = set_over(&write, &local, db.database_id(), rows(vec![a], None), items);
    end.expect("the drive ends");
    // Keys 1 and 5 removed, key 0 put: a removal of a kept key would be charged too.
    assert_eq!(write.mutation_progress().0 - before, 3);
    drop(local);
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
    drop(local);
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
    let local = write.local_read();
    let items = vec![replace(0, &[(4, Value::Int(4))])];
    let (yielded, end) = set_over(&write, &local, db.database_id(), rows(vec![c], None), items);
    end.expect("the drive ends");
    assert_eq!(yielded, [c]);
    drop(local);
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
        matches!(end, Err(TraverseError::Dangling("SET target"))),
        "{end:?}"
    );
    assert!(!write.is_poisoned());
    drop(local);
    write.rollback();
    let owned = reopen(&authority, owned);
    assert_props(
        node_props(owned.handle(), a),
        &[(0, Value::Int(1)), (1, Value::Int(2))],
    );
    assert_props(node_props(owned.handle(), b), &[]);
    assert_props(edge_props(owned.handle(), e), &[(0, Value::Int(7))]);
}
