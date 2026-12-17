//! The composed liveness proof for the writers: over one topology
//! built from the write transaction's own read view, no cursor is live at any mutation `Delete`
//! (behind a local `Expand`, no `Eager`), `SetProp` or `Remove` (each between two `Eager`s) stages,
//! and `in_use_by(Query)` reads zero at every control checkpoint. J-6 keeps that read view out of
//! `src/`, so the proof lives here; it reads the live-cursor counter, hence the feature gate.

#![cfg(feature = "control-test")]

use std::cell::RefCell;
use std::rc::Rc;

use grax_core::{
    CancellationToken, Direction, LabelId, MemoryGovernor, MemoryOwner, NodeId, PropKeyId, PropMap,
    RelTypeId, Value,
};
use grax_storage::{Database, WriteLimits};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_topology::StoreProductTopology;
use grax_traverse::control_test::{set_on_mutation, ResetGuard};
use grax_traverse::cursor_liveness::{live_cursors, take_mutation_samples, LiveCursorGuard};
use grax_traverse::{
    Caps, Delete, Eager, EvalCell, ExecCtx, Expand, Frame, LabelScan, NoProfile, NodesByIds, OpId,
    Operator, ProjectFn, Remove, RemoveItemSpec, SetItemSpec, SetProp, TraverseError,
};

const PERSON: LabelId = LabelId(1);
const TAG: LabelId = LabelId(2);
const KNOWS: RelTypeId = RelTypeId(1);
const K: PropKeyId = PropKeyId(0);
const J: PropKeyId = PropKeyId(1);
/// The fixture's `Person` count.
const N: usize = 6;

type Boxed<'t> = Box<dyn Operator<NoProfile> + 't>;

type Fixture = (
    TemporaryCleanupAuthority,
    OwnedTemporaryDatabase<Database>,
    Vec<NodeId>,
);

/// A persisted database of `N` `Person` nodes keyed `k = i` and a `KNOWS` ring `i -> i + 1`, opened
/// under `limits`; returns the people too.
fn fixture(tag: &str, limits: WriteLimits) -> Fixture {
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
    drop(owned);
    let open = |path: &_| Database::open_with_limits(path, limits);
    let owned = OwnedTemporaryDatabase::create(&authority, open).expect("reopen");
    (authority, owned, people)
}

#[derive(Clone, Copy, Debug)]
enum Writer {
    /// `DELETE r` over `(a)-[r:KNOWS]->(b)` (slots 0, 2, 1).
    Edges,
    /// `DELETE r, a` over the same.
    EdgesThenNodes,
    /// `DETACH DELETE a` over the same.
    Detach,
    /// `SET a.k = 9`.
    Property,
    /// `SET a:Tag:3`.
    Label,
    /// `SET a = {j: 1}`: `k` removed, `j` put.
    Replace,
    /// `SET a += {k: 1, j: 2}`.
    Merge,
    /// `REMOVE a.k`.
    RemoveProperty,
    /// `REMOVE a:Person:Tag`.
    RemoveLabels,
}

impl Writer {
    /// The mutations `writer` stages over the whole fixture, and its control checkpoints: one per
    /// deletion for `Delete`, one per row for `SetProp` and `Remove`.
    fn counts(self) -> (usize, usize) {
        match self {
            Writer::Edges | Writer::Detach => (N, N),
            Writer::EdgesThenNodes => (2 * N, 2 * N),
            Writer::Property | Writer::RemoveProperty => (N, N),
            Writer::Label | Writer::Replace | Writer::Merge | Writer::RemoveLabels => (2 * N, N),
        }
    }
}

fn lit<'t>(v: i64) -> ProjectFn<'t> {
    Box::new(move |_| Ok(EvalCell::Value(Value::Int(v))))
}

fn at<'t>(slot: usize) -> ProjectFn<'t> {
    Box::new(move |frame| Ok(frame.get(slot).clone()))
}

/// Records `in_use_by(Query)` at each control checkpoint (the hook runs only there) and cancels
/// `token` at checkpoint `stop`. The hook owns a clone of the governor (division forward note).
fn hook(gov: &MemoryGovernor, stop: usize, token: &CancellationToken) -> Rc<RefCell<Vec<usize>>> {
    let charged = Rc::new(RefCell::new(Vec::new()));
    let (gov, log, token) = (gov.clone(), Rc::clone(&charged), token.clone());
    set_on_mutation(Some(Box::new(move || {
        log.borrow_mut().push(gov.in_use_by(MemoryOwner::Query));
        if log.borrow().len() == stop {
            token.cancel();
        }
    })));
    charged
}

/// A drive's end (rows yielded, or the error), its mutation samples, and the hook's readings.
type Run = (Result<usize, TraverseError>, Vec<usize>, Vec<usize>);

/// Builds `writer` over one topology from a fresh write's read view, drives it under a token the
/// hook cancels at checkpoint `stop`, and rolls the write back.
fn run(db: &Database, writer: Writer, stop: usize) -> Run {
    let _reset = ResetGuard::new();
    let gov = MemoryGovernor::new(1 << 30);
    let token = CancellationToken::new();
    let ctx = ExecCtx::new(&NoProfile, &gov, Caps::default()).with_cancel(token.clone());
    let charged = hook(&gov, stop, &token);
    let write = db.begin_write().expect("write");
    let topo = StoreProductTopology::with_governor(write.local_read(), gov.clone());
    let read = topo.read();
    let scan: Boxed<'_> = Box::new(LabelScan::new(OpId(0), read, PERSON, 0));
    let out = Direction::Outgoing;
    let expand = |scan| -> Boxed<'_> {
        Box::new(Expand::new(OpId(1), scan, &topo, 0, 1, 2, out, Some(KNOWS)))
    };
    let delete = |scan, detach, items| -> Boxed<'_> {
        Box::new(Delete::new(OpId(3), expand(scan), detach, items, &write))
    };
    let set = |scan, items| {
        let inner = SetProp::new(OpId(3), eager(scan), items, &write, read, db.database_id());
        eager(Box::new(inner))
    };
    let remove = |scan, items| eager(Box::new(Remove::new(OpId(3), eager(scan), items, &write)));
    let mut op = match writer {
        Writer::Edges => delete(scan, false, vec![at(2)]),
        Writer::EdgesThenNodes => delete(scan, false, vec![at(2), at(0)]),
        Writer::Detach => delete(scan, true, vec![at(0)]),
        Writer::Property => set(
            scan,
            vec![SetItemSpec::Property {
                slot: 0,
                key: K,
                value: lit(9),
            }],
        ),
        Writer::Label => set(
            scan,
            vec![SetItemSpec::Label {
                slot: 0,
                labels: vec![TAG, LabelId(3)],
            }],
        ),
        Writer::Replace => set(
            scan,
            vec![SetItemSpec::Replace {
                slot: 0,
                props: vec![(J, lit(1))],
            }],
        ),
        Writer::Merge => set(
            scan,
            vec![SetItemSpec::Merge {
                slot: 0,
                props: vec![(K, lit(1)), (J, lit(2))],
            }],
        ),
        Writer::RemoveProperty => remove(scan, vec![RemoveItemSpec::Property { slot: 0, key: K }]),
        Writer::RemoveLabels => remove(
            scan,
            vec![RemoveItemSpec::Label {
                slot: 0,
                labels: vec![PERSON, TAG],
            }],
        ),
    };
    let mut frame = Frame::new(3, 0);
    let mut rows = 0;
    let end = loop {
        match op.next(&mut frame, &ctx) {
            Ok(true) => rows += 1,
            Ok(false) => break Ok(rows),
            Err(error) => break Err(error),
        }
    };
    drop(op);
    write.rollback();
    assert_eq!((live_cursors(), gov.in_use()), (0, 0), "{writer:?}");
    let charged = charged.take();
    (end, take_mutation_samples(), charged)
}

fn eager<'t>(input: Boxed<'t>) -> Boxed<'t> {
    Box::new(Eager::new(OpId(2), input))
}

/// Every staged mutation sampled zero live cursors, one sample per mutation, and `in_use_by(Query)`
/// read zero at every checkpoint.
fn assert_no_live_cursor(writers: &[Writer]) {
    let (_authority, owned, _) = fixture("write-local", WriteLimits::default());
    for &writer in writers {
        let (end, samples, charged) = run(owned.handle(), writer, usize::MAX);
        let (mutations, checkpoints) = writer.counts();
        assert_eq!(end.expect("drive"), N, "{writer:?}: every row replayed");
        assert_eq!(samples, vec![0; mutations], "{writer:?}: no live cursor");
        assert_eq!(charged, vec![0; checkpoints], "{writer:?}: no Query charge");
    }
}

#[test]
fn delete_over_a_local_expand_samples_no_live_cursor() {
    assert_no_live_cursor(&[Writer::Edges, Writer::EdgesThenNodes, Writer::Detach]);
}

#[test]
fn set_between_two_eagers_samples_no_live_cursor() {
    assert_no_live_cursor(&[
        Writer::Property,
        Writer::Label,
        Writer::Replace,
        Writer::Merge,
    ]);
}

#[test]
fn remove_between_two_eagers_samples_no_live_cursor() {
    assert_no_live_cursor(&[Writer::RemoveProperty, Writer::RemoveLabels]);
}

#[test]
fn a_stopped_deletion_is_not_sampled() {
    // Stopped at the second edge, then at the second node: only the deletions before are sampled.
    let (_authority, owned, _) = fixture("write-local-stopped", WriteLimits::default());
    for stop in [2, N + 2] {
        let (end, samples, charged) = run(owned.handle(), Writer::EdgesThenNodes, stop);
        assert!(matches!(end, Err(TraverseError::Cancelled)), "stop {stop}");
        assert_eq!((samples, charged.len()), (vec![0; stop - 1], stop));
    }
}

#[test]
fn a_refused_mutation_is_sampled_before_it_is_attempted() {
    // With no mutation allowed, each writer's first mutation is refused, and sampled first.
    let limits = WriteLimits {
        max_write_mutations: 0,
        ..WriteLimits::default()
    };
    let (_authority, owned, _) = fixture("write-local-refused", limits);
    let writers = [
        Writer::Edges,
        Writer::Detach,
        Writer::Property,
        Writer::Label,
        Writer::RemoveProperty,
        Writer::RemoveLabels,
    ];
    for writer in writers {
        let (end, samples, _) = run(owned.handle(), writer, usize::MAX);
        let refused = matches!(end, Err(TraverseError::WriteTooLarge(_)));
        assert!(refused, "{writer:?}: {end:?}");
        assert_eq!(samples, [0], "{writer:?}");
    }
}

#[test]
fn a_refused_target_is_not_sampled() {
    // A target or value refused before any mutation is attempted is not sampled: `REMOVE x.k`,
    // `SET x.k = 9`, `SET x += {k: 9}`, `SET x:Tag`, `REMOVE x:Tag` with `x` unbound, and
    // `SET a.k = a`, `SET a += {k: a}` (a node is not a property value).
    let (_authority, owned, people) = fixture("write-local-target", WriteLimits::default());
    let gov = MemoryGovernor::new(1 << 30);
    let ctx = ExecCtx::new(&NoProfile, &gov, Caps::default());
    let db = owned.handle();
    let write = db.begin_write().expect("write");
    let local = write.local_read();
    let ids = || Box::new(NodesByIds::new(OpId(0), people.clone(), 0));
    let id = db.database_id();
    let set = |item| -> Boxed<'_> {
        Box::new(SetProp::new(OpId(1), ids(), vec![item], &write, &local, id))
    };
    let remove = |item| -> Boxed<'_> { Box::new(Remove::new(OpId(1), ids(), vec![item], &write)) };
    let (unbound, node) = ("SlotNotEntity(1)", "NotAPropertyValue(\"a node\")");
    let cases = [
        (
            remove(RemoveItemSpec::Property { slot: 1, key: K }),
            unbound,
        ),
        (
            set(SetItemSpec::Property {
                slot: 1,
                key: K,
                value: lit(9),
            }),
            unbound,
        ),
        (
            set(SetItemSpec::Merge {
                slot: 1,
                props: vec![(K, lit(9))],
            }),
            unbound,
        ),
        (
            set(SetItemSpec::Label {
                slot: 1,
                labels: vec![TAG],
            }),
            "SlotNotNode(1)",
        ),
        (
            remove(RemoveItemSpec::Label {
                slot: 1,
                labels: vec![TAG],
            }),
            "SlotNotNode(1)",
        ),
        (
            set(SetItemSpec::Property {
                slot: 0,
                key: K,
                value: at(0),
            }),
            node,
        ),
        (
            set(SetItemSpec::Merge {
                slot: 0,
                props: vec![(K, at(0))],
            }),
            node,
        ),
    ];
    for (mut op, refusal) in cases {
        let end = op.next(&mut Frame::new(2, 0), &ctx);
        assert_eq!(format!("{end:?}"), format!("Err({refusal})"));
        assert!(take_mutation_samples().is_empty(), "{refusal}");
    }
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

/// Drives `op` to its end over `N` rows and returns its samples.
fn samples_of(mut op: Boxed<'_>, ctx: &ExecCtx<'_, NoProfile>) -> Vec<usize> {
    let mut frame = Frame::new(1, 0);
    let mut rows = 0;
    while op.next(&mut frame, ctx).expect("drive") {
        rows += 1;
    }
    assert_eq!(rows, N);
    take_mutation_samples()
}

#[test]
fn a_guard_live_at_each_mutation_is_sampled() {
    let (_authority, owned, people) = fixture("write-local-held", WriteLimits::default());
    let db = owned.handle();
    let gov = MemoryGovernor::new(1 << 30);
    let ctx = ExecCtx::new(&NoProfile, &gov, Caps::default());
    let write = db.begin_write().expect("write");
    {
        let local = write.local_read();
        let ids = || NodesByIds::new(OpId(0), people.clone(), 0);
        // `SET a.k = 9` directly over an input holding a guard.
        let input = Held {
            _live: LiveCursorGuard::open(),
            input: ids(),
        };
        let items = vec![SetItemSpec::Property {
            slot: 0,
            key: K,
            value: lit(9),
        }];
        let id = db.database_id();
        let set = SetProp::new(OpId(1), Box::new(input), items, &write, &local, id);
        assert_eq!(samples_of(Box::new(set), &ctx), [1; N], "SetProp");
        // `DETACH DELETE a` whose item closure holds a guard; its input holds none.
        let guard = LiveCursorGuard::open();
        let held: ProjectFn<'_> = Box::new(move |frame| {
            let _live = &guard;
            Ok(frame.get(0).clone())
        });
        let delete = Delete::new(OpId(2), Box::new(ids()), true, vec![held], &write);
        assert_eq!(samples_of(Box::new(delete), &ctx), [1; N], "Delete");
    }
    write.rollback();
    assert_eq!(live_cursors(), 0);
}
