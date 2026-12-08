//! The composed liveness proof (V6a division, criterion 4): over a topology built once from the
//! write transaction's own read view, no cursor is live at any mutation `Create` stages, on the
//! streaming and the batched path, with or without an input-side `Eager`. J-6 keeps that read view
//! out of `src/`, so the proof lives here; it reads the live-cursor counter, hence the feature gate.

#![cfg(feature = "control-test")]

use std::cell::RefCell;
use std::rc::Rc;

use grax_core::{
    CancellationToken, DatabaseId, Direction, LabelId, MemoryGovernor, MemoryOwner, NodeId,
    PropKeyId, PropMap, RelTypeId, Value,
};
use grax_storage::{Database, IndexReadProduct, LocalRead};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_topology::StoreProductTopology;
use grax_traverse::cursor_liveness::{live_cursors, take_mutation_samples, LiveCursorGuard};
use grax_traverse::{
    AppliedSeekFn, ApplySeek, Caps, Create, CreateEdgeSpec, CreateNodeSpec, Eager, EvalCell,
    ExecCtx, Expand, Frame, LabelScan, NoProfile, NodesByIds, OpId, Operator, ProjectFn,
    TraverseError,
};

const PERSON: LabelId = LabelId(1);
const MET_LABEL: LabelId = LabelId(2);
const KNOWS: RelTypeId = RelTypeId(1);
const MET: RelTypeId = RelTypeId(2);
const K: PropKeyId = PropKeyId(0);
/// The fixture's `Person` count.
const N: usize = 6;

type Boxed<'t> = Box<dyn Operator<NoProfile> + 't>;

/// `in_use_by(Query)` at each row's property evaluation.
type Charged = Rc<RefCell<Vec<usize>>>;

/// A persisted database of `N` `Person` nodes keyed `k = i`, and a `KNOWS` ring `i -> i + 1`.
fn fixture(tag: &str) -> (TemporaryCleanupAuthority, OwnedTemporaryDatabase<Database>) {
    let target = TemporaryDatabaseTarget::reserve(tag).expect("reserve");
    let authority = TemporaryCleanupAuthority::new(target);
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path))
        .expect("create the database");
    let db = owned.handle();
    let people: Vec<NodeId> = (0..N)
        .map(|i| {
            let props = PropMap::from([(K, Value::Int(i as i64))]);
            db.create_node(vec![PERSON], props).expect("person")
        })
        .collect();
    for (i, &from) in people.iter().enumerate() {
        db.create_edge(from, people[(i + 1) % N], KNOWS, PropMap::new())
            .expect("knows");
    }
    (authority, owned)
}

/// The key of `id`, by a point read through the read view.
fn key_of(read: &LocalRead<'_>, db: DatabaseId, id: NodeId) -> Result<i64, TraverseError> {
    let node = read.node(id, db)?.ok_or(TraverseError::Dangling("node"))?;
    match node.props.get(&K) {
        Some(Value::Int(k)) => Ok(*k),
        _ => Err(TraverseError::Dangling("key")),
    }
}

/// Stand-in for an equality seek on `(Person, k)` (the consumer's index seek, out of reach under
/// J-5): the `Person` whose key follows the driving node's in slot `from`, answered from the label
/// cursor and each candidate's key. The iterator holds a `LiveCursorGuard`, so the seek's own
/// cursor is counted while it is live.
fn next_person<'t>(
    read: &'t LocalRead<'_>,
    db: DatabaseId,
    from: usize,
) -> AppliedSeekFn<'t, NoProfile> {
    Box::new(move |frame, ctx| {
        let want = (key_of(read, db, frame.node_at(from)?)? + 1) % N as i64;
        let cursor = read.label_cursor(PERSON.get(), Some(ctx.governor))?;
        let live = LiveCursorGuard::open();
        let hits = cursor.filter_map(move |candidate| {
            let _live = &live;
            let found = candidate
                .map_err(TraverseError::from)
                .and_then(|id| Ok((NodeId(id), key_of(read, db, NodeId(id))?)));
            match found {
                Ok((id, key)) => (key == want).then_some(Ok(id)),
                Err(error) => Some(Err(error)),
            }
        });
        Ok(Box::new(hits) as Box<dyn Iterator<Item = _>>)
    })
}

/// A property from the node in `slot`: its key, read through the read view (a read inside an
/// `ingest` is refused, so this also proves every evaluation is outside one), recording
/// `in_use_by(Query)` as it goes.
fn recorder<'t>(
    read: &'t LocalRead<'_>,
    db: DatabaseId,
    gov: &MemoryGovernor,
    slot: usize,
    charged: &Charged,
) -> Vec<(PropKeyId, ProjectFn<'t>)> {
    let (gov, charged) = (gov.clone(), Rc::clone(charged));
    let key: ProjectFn<'t> = Box::new(move |frame| {
        let key = key_of(read, db, frame.node_at(slot)?).expect("a read outside any ingest");
        charged.borrow_mut().push(gov.in_use_by(MemoryOwner::Query));
        Ok(EvalCell::Value(Value::Int(key)))
    });
    vec![(K, key)]
}

#[derive(Clone, Copy, Debug)]
enum Tree {
    /// `LabelScan` -> `ApplySeek` -> `Create` (an unnamed `MET` relationship; no input `Eager`).
    SeekOverScan,
    /// `LabelScan` -> `Expand` -> `ApplySeek` -> `Create`, the same relationship.
    SeekOverExpand,
    /// `LabelScan` -> `Expand` -> `Eager` -> `Create` (one `Met` node) -> `Eager`.
    Sandwich,
}

/// Builds `tree` over one topology from a fresh write's read view and drives it to the end: with a
/// never-fired token it streams, with no control a batchable shape batches. Returns the mutation
/// samples and the recorder's log; the write is rolled back.
fn leg(db: &Database, tree: Tree, streaming: bool) -> (Vec<usize>, Vec<usize>) {
    let gov = MemoryGovernor::new(1 << 30);
    let mut ctx = ExecCtx::new(&NoProfile, &gov, Caps::default());
    if streaming {
        ctx = ctx.with_cancel(CancellationToken::new());
    }
    let id = db.database_id();
    let write = db.begin_write().expect("write");
    let topo = StoreProductTopology::with_governor(write.local_read(), gov.clone());
    let read = topo.read();
    let charged = Charged::default();
    let scan: Boxed<'_> = Box::new(LabelScan::new(OpId(0), read, PERSON, 0));
    let expand = |input| -> Boxed<'_> {
        let out = Direction::Outgoing;
        Box::new(Expand::new(
            OpId(1),
            input,
            &topo,
            0,
            1,
            2,
            out,
            Some(KNOWS),
        ))
    };
    let met = |from_slot, to_slot| CreateEdgeSpec {
        from_slot,
        to_slot,
        edge_slot: None,
        rel_type: MET,
        props: recorder(read, id, &gov, to_slot, &charged),
    };
    let mut op: Boxed<'_> = match tree {
        Tree::SeekOverScan => {
            let seek = ApplySeek::new(OpId(2), scan, 1, next_person(read, id, 0), None);
            let edges = vec![met(0, 1)];
            Box::new(Create::new(
                OpId(3),
                Box::new(seek),
                Vec::new(),
                edges,
                &write,
            ))
        }
        Tree::SeekOverExpand => {
            let seek = ApplySeek::new(OpId(2), expand(scan), 3, next_person(read, id, 1), None);
            let edges = vec![met(0, 3)];
            Box::new(Create::new(
                OpId(3),
                Box::new(seek),
                Vec::new(),
                edges,
                &write,
            ))
        }
        Tree::Sandwich => {
            let frozen = Box::new(Eager::new(OpId(2), expand(scan)));
            let nodes = vec![CreateNodeSpec {
                slot: 3,
                labels: vec![MET_LABEL],
                props: recorder(read, id, &gov, 1, &charged),
            }];
            let create = Create::new(OpId(3), frozen, nodes, Vec::new(), &write);
            Box::new(Eager::new(OpId(4), Box::new(create)))
        }
    };
    let mut frame = Frame::new(4, 8);
    let mut rows = 0;
    while op.next(&mut frame, &ctx).expect("drive") {
        rows += 1;
    }
    assert_eq!(rows, N, "{tree:?}: one row per person");
    drop(op);
    drop(topo);
    write.rollback();
    assert_eq!((live_cursors(), gov.in_use()), (0, 0), "{tree:?}: released");
    let charged = charged.take();
    (take_mutation_samples(), charged)
}

/// Every staged mutation sampled zero live cursors, one sample per mutation, and the `Query` charge
/// (where every cursor here is charged) read zero at every row's evaluation, on both paths.
fn assert_no_live_cursor(tree: Tree) {
    let (_authority, owned) = fixture(&format!("create-local-{tree:?}"));
    for streaming in [true, false] {
        let (samples, charged) = leg(owned.handle(), tree, streaming);
        let tag = format!("{tree:?}, streaming {streaming}");
        assert_eq!(samples, [0; N], "{tag}: no live cursor at any mutation");
        assert_eq!(charged, [0; N], "{tag}: no Query charge at any evaluation");
    }
}

#[test]
fn seek_over_a_local_label_scan_then_create_samples_no_live_cursor() {
    assert_no_live_cursor(Tree::SeekOverScan);
}

#[test]
fn seek_over_a_local_expand_then_create_samples_no_live_cursor() {
    assert_no_live_cursor(Tree::SeekOverExpand);
}

#[test]
fn eager_create_eager_over_a_local_expand_samples_no_live_cursor() {
    assert_no_live_cursor(Tree::Sandwich);
}

/// Passes its input's rows through while owning a counted guard, from its creation until it is
/// dropped.
struct Held {
    _live: LiveCursorGuard,
    input: NodesByIds,
}

impl Operator<NoProfile> for Held {
    fn next(
        &mut self,
        frame: &mut Frame,
        ctx: &ExecCtx<'_, NoProfile>,
    ) -> Result<bool, TraverseError> {
        self.input.next(frame, ctx)
    }
}

#[test]
fn an_input_holding_a_counted_guard_is_sampled() {
    // One more row than a chunk: the guard is live through the first chunk's `ingest`, and the
    // input has ended (and been dropped) before the second's.
    const ROWS: usize = 4097;
    let (_authority, owned) = fixture("create-local-held");
    for streaming in [true, false] {
        let gov = MemoryGovernor::new(1 << 30);
        let mut ctx = ExecCtx::new(&NoProfile, &gov, Caps::default());
        if streaming {
            ctx = ctx.with_cancel(CancellationToken::new());
        }
        let write = owned.handle().begin_write().expect("write");
        let input = Held {
            _live: LiveCursorGuard::open(),
            input: NodesByIds::new(OpId(0), (0..ROWS as u64).map(NodeId).collect(), 0),
        };
        let one: ProjectFn<'_> = Box::new(|_| Ok(EvalCell::Value(Value::Int(1))));
        let nodes = vec![CreateNodeSpec {
            slot: 1,
            labels: vec![MET_LABEL],
            props: vec![(K, one)],
        }];
        let mut op = Create::new(OpId(1), Box::new(input), nodes, Vec::new(), &write);
        let mut frame = Frame::new(2, 0);
        let mut rows = 0;
        while op.next(&mut frame, &ctx).expect("drive") {
            rows += 1;
        }
        assert_eq!(
            (rows, live_cursors()),
            (ROWS, 0),
            "the input is gone at the end"
        );
        drop(op);
        write.rollback();
        let samples = take_mutation_samples();
        let live = samples.iter().filter(|&&s| s == 1).count();
        let want = if streaming { ROWS } else { ROWS - 1 };
        assert_eq!(samples.len(), ROWS, "one sample per mutation");
        assert_eq!(
            live, want,
            "streaming {streaming}: the guard is seen while live"
        );
        assert!(
            samples[..want].iter().all(|&s| s == 1),
            "streaming {streaming}"
        );
        assert!(
            samples[want..].iter().all(|&s| s == 0),
            "streaming {streaming}"
        );
    }
}
