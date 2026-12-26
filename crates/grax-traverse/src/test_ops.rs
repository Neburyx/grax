//! Synthetic operators for the unit tests.

use std::cell::{Cell, RefCell};
use std::collections::VecDeque;
use std::rc::Rc;
use std::time::Duration;

use grax_core::{
    CancellationToken, DatabaseId, Deadline, EdgeId, MemoryGovernor, MemoryOwner, NodeId, PropMap,
    RelTypeId, Reservation, ResourceLimit, Value,
};
use grax_storage::{Database, SnapshotRead, WriteLimits};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_topology::StoreProductTopology;

use crate::cell::EvalCell;
use crate::error::TraverseError;
use crate::exec::{Caps, ExecCtx, OpId, Operator};
use crate::frame::Frame;
use crate::pipe::ProjectFn;
use crate::profile::{NoProfile, ProfileSink};
use crate::scan::AllNodesScan;

/// What a [`Rows`] source saw, shared with the test after the source is boxed.
#[derive(Default)]
pub(crate) struct Seen {
    /// The scope base on entry to each pull.
    pub(crate) bases: RefCell<Vec<usize>>,
    pub(crate) pulls: Cell<usize>,
}

/// Yields `n` rows. Row `k` binds `NodeRef(k)` in slot 0, pushes `k + 1` edges onto the trail and
/// records one row under `id`.
pub(crate) struct Rows {
    pub(crate) id: OpId,
    pub(crate) n: u64,
    pub(crate) sleep: Duration,
    pub(crate) seen: Rc<Seen>,
    next_row: u64,
}

impl Rows {
    pub(crate) fn new(id: OpId, n: u64) -> Self {
        Self {
            id,
            n,
            sleep: Duration::ZERO,
            seen: Rc::default(),
            next_row: 0,
        }
    }
}

impl<P: ProfileSink> Operator<P> for Rows {
    fn next(&mut self, frame: &mut Frame, ctx: &ExecCtx<'_, P>) -> Result<bool, TraverseError> {
        self.seen.pulls.set(self.seen.pulls.get() + 1);
        self.seen.bases.borrow_mut().push(frame.scope_base());
        if self.next_row == self.n {
            return Ok(false);
        }
        let k = self.next_row;
        self.next_row += 1;
        std::thread::sleep(self.sleep);
        frame.set_slot(0, EvalCell::NodeRef(NodeId(k)));
        for e in 0..=k {
            frame.push_edge(EdgeId(k * 10 + e), 0);
        }
        ctx.profile().record_row(self.id);
        Ok(true)
    }
}

pub(crate) struct Failing;

impl<P: ProfileSink> Operator<P> for Failing {
    fn next(&mut self, _frame: &mut Frame, _ctx: &ExecCtx<'_, P>) -> Result<bool, TraverseError> {
        Err(TraverseError::Dangling("test"))
    }
}

/// What a [`Probe`] does on its pull numbered `k` (1-based) before yielding its row.
#[derive(Clone)]
pub(crate) enum Trip {
    Never,
    /// Fails with `Dangling("test")` instead of yielding.
    Fail(usize),
    /// Panics instead of yielding.
    Panic(usize),
    /// Cancels the token, then yields as usual.
    Cancel(usize, CancellationToken),
}

/// What a [`Probe`] saw, shared with the test after the probe is boxed: its pulls, and
/// `in_use_by(Query)` on entry to each.
#[derive(Default)]
pub(crate) struct Probed {
    pub(crate) pulls: Cell<usize>,
    pub(crate) charged: RefCell<Vec<usize>>,
}

/// Writes each row's cells into slots `0..`, then ends; acts on its [`Trip`].
pub(crate) struct Probe {
    rows: VecDeque<Vec<EvalCell>>,
    trip: Trip,
    seen: Rc<Probed>,
}

impl Probe {
    pub(crate) fn new(rows: Vec<Vec<EvalCell>>, trip: Trip) -> (Self, Rc<Probed>) {
        let seen = Rc::new(Probed::default());
        let probe = Self {
            rows: rows.into(),
            trip,
            seen: Rc::clone(&seen),
        };
        (probe, seen)
    }
}

impl<P: ProfileSink> Operator<P> for Probe {
    fn next(&mut self, frame: &mut Frame, ctx: &ExecCtx<'_, P>) -> Result<bool, TraverseError> {
        let k = self.seen.pulls.get() + 1;
        self.seen.pulls.set(k);
        let held = ctx.governor.in_use_by(MemoryOwner::Query);
        self.seen.charged.borrow_mut().push(held);
        match &self.trip {
            Trip::Fail(at) if *at == k => return Err(TraverseError::Dangling("test")),
            Trip::Panic(at) if *at == k => panic!("the probe panics on pull {k}"),
            Trip::Cancel(at, token) if *at == k => token.cancel(),
            _ => {}
        }
        let Some(row) = self.rows.pop_front() else {
            return Ok(false);
        };
        for (slot, cell) in row.into_iter().enumerate() {
            frame.set_slot(slot, cell);
        }
        Ok(true)
    }
}

/// On entry to each pull of a [`Watched`] child: `in_use_by(Unwind)` and the watched slot's cell.
pub(crate) type Watch = RefCell<Vec<(usize, EvalCell)>>;

/// A [`Probe`] that also records a [`Watch`] entry on entry to every pull.
pub(crate) struct Watched {
    probe: Probe,
    slot: usize,
    watch: Rc<Watch>,
}

impl Watched {
    pub(crate) fn new(rows: Vec<Vec<EvalCell>>, trip: Trip, slot: usize) -> (Self, Rc<Watch>) {
        let (probe, _) = Probe::new(rows, trip);
        let watch = Rc::new(Watch::default());
        let watched = Self {
            probe,
            slot,
            watch: Rc::clone(&watch),
        };
        (watched, watch)
    }
}

impl<P: ProfileSink> Operator<P> for Watched {
    fn next(&mut self, frame: &mut Frame, ctx: &ExecCtx<'_, P>) -> Result<bool, TraverseError> {
        let held = ctx.governor.in_use_by(MemoryOwner::Unwind);
        let cell = frame.get(self.slot).clone();
        self.watch.borrow_mut().push((held, cell));
        self.probe.next(frame, ctx)
    }
}

/// The `Query` bytes a governed case holds outside the operator, so "released" is checked against
/// a non-zero baseline.
pub(crate) const BASE: usize = 100;

/// A governor capped at `cap`, with `BASE` bytes of `Query` already held by the returned
/// reservation.
pub(crate) fn governed(cap: usize) -> (MemoryGovernor, Reservation) {
    let gov = MemoryGovernor::new(cap);
    let held = gov.try_reserve(MemoryOwner::Query, BASE).expect("baseline");
    (gov, held)
}

/// After an error: the charge is back at `BASE`, and the operator is fused: `Ok(false)` without
/// another pull.
pub(crate) fn assert_fused<P: ProfileSink>(
    op: &mut dyn Operator<P>,
    frame: &mut Frame,
    ctx: &ExecCtx<'_, P>,
    seen: &Probed,
) {
    assert_eq!(ctx.governor.in_use(), BASE, "released by the error");
    let pulls = seen.pulls.get();
    assert!(!op.next(frame, ctx).expect("fused"));
    assert_eq!(seen.pulls.get(), pulls, "not pulled again");
    assert_eq!(ctx.governor.in_use(), BASE);
}

/// Asserts `got` is exactly `Err(want)` (Debug text: `TraverseError` has no `PartialEq`).
pub(crate) fn assert_err<T: std::fmt::Debug>(got: &Result<T, TraverseError>, want: &TraverseError) {
    assert_eq!(format!("{got:?}"), format!("Err({want:?})"));
}

/// Asserts `unwound` is a panic whose message is exactly `want`, so a different panic (a failed
/// assertion inside the panicking closure) does not satisfy the caller.
pub(crate) fn assert_panicked_with<T: std::fmt::Debug>(
    unwound: std::thread::Result<T>,
    want: &str,
) {
    let payload = unwound.expect_err("the panic propagates");
    let message = payload
        .downcast_ref::<&str>()
        .copied()
        .or_else(|| payload.downcast_ref::<String>().map(String::as_str));
    assert_eq!(message, Some(want), "only the intended panic unwinds");
}

/// The `Query` refusal of a `requested` growth under `cap` with `cap + 1 - requested` in use, i.e.
/// one byte short.
pub(crate) fn refused(requested: usize, cap: usize) -> TraverseError {
    refused_by(MemoryOwner::Query, requested, cap)
}

/// As [`refused`], for `owner`.
pub(crate) fn refused_by(owner: MemoryOwner, requested: usize, cap: usize) -> TraverseError {
    TraverseError::Resource(ResourceLimit {
        owner,
        requested,
        in_use: cap + 1 - requested,
        cap,
    })
}

/// Reads slot `i`, failing with `Dangling("boom")` when it holds the string `"boom"`.
pub(crate) fn boom(i: usize) -> ProjectFn<'static> {
    Box::new(move |frame| match frame.get(i) {
        EvalCell::Value(Value::Str(x)) if x.as_str() == "boom" => {
            Err(TraverseError::Dangling("boom"))
        }
        cell => Ok(cell.clone()),
    })
}

/// A pre-cancelled context and an expired-deadline context, each with the error it reports.
pub(crate) fn stopped<'a, P>(
    profile: &'a P,
    gov: &'a MemoryGovernor,
) -> [(ExecCtx<'a, P>, TraverseError); 2] {
    let token = CancellationToken::new();
    token.cancel();
    let expired = Deadline::after(Duration::ZERO);
    [
        (
            ExecCtx::new(profile, gov, Caps::default()).with_cancel(token),
            TraverseError::Cancelled,
        ),
        (
            ExecCtx::new(profile, gov, Caps::default()).with_deadline(expired),
            TraverseError::DeadlineExceeded,
        ),
    ]
}

/// Runs `body` over a snapshot of a fresh persisted database holding `n` nodes.
pub(crate) fn over_nodes(name: &str, n: usize, body: impl FnOnce(&SnapshotRead)) {
    let target = TemporaryDatabaseTarget::reserve(name).expect("reserve");
    let authority = TemporaryCleanupAuthority::new(target);
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path))
        .expect("create the database");
    let db = owned.handle();
    for _ in 0..n {
        db.create_node(Vec::new(), PropMap::new()).expect("create");
    }
    body(&db.snapshot_read().expect("snapshot"));
}

/// A persisted graph as a statement reads it: a snapshot, its topology, the database id and the
/// nodes in creation order.
pub(crate) struct Graph {
    pub(crate) view: SnapshotRead,
    pub(crate) topo: StoreProductTopology<SnapshotRead>,
    pub(crate) db: DatabaseId,
    pub(crate) nodes: Vec<NodeId>,
}

/// Runs `body` over a fresh persisted database holding `n` nodes in a ring: each node has exactly
/// one outgoing edge, to the next node (the last to the first).
pub(crate) fn over_graph(name: &str, n: usize, body: impl FnOnce(&Graph)) {
    let target = TemporaryDatabaseTarget::reserve(name).expect("reserve");
    let authority = TemporaryCleanupAuthority::new(target);
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path))
        .expect("create the database");
    let db = owned.handle();
    let nodes: Vec<NodeId> = (0..n)
        .map(|_| db.create_node(Vec::new(), PropMap::new()).expect("node"))
        .collect();
    for (i, &from) in nodes.iter().enumerate() {
        db.create_edge(from, nodes[(i + 1) % n], RelTypeId(0), PropMap::new())
            .expect("edge");
    }
    body(&Graph {
        view: db.snapshot_read().expect("snapshot"),
        topo: StoreProductTopology::new(db.snapshot_read().expect("snapshot")),
        db: db.database_id(),
        nodes,
    });
}

pub(crate) type Owned = OwnedTemporaryDatabase<Database>;

/// A fresh persisted database under `limits`, and the authority that removes it.
pub(crate) fn fresh(tag: &str, limits: WriteLimits) -> (TemporaryCleanupAuthority, Owned) {
    let target = TemporaryDatabaseTarget::reserve(tag).expect("reserve");
    let authority = TemporaryCleanupAuthority::new(target);
    let owned =
        OwnedTemporaryDatabase::create(&authority, |p| Database::create_with_limits(p, limits))
            .expect("create the database");
    (authority, owned)
}

/// Closes the handle and opens the same files again, so reads see only what is durable.
pub(crate) fn reopen(authority: &TemporaryCleanupAuthority, owned: Owned) -> Owned {
    drop(owned);
    OwnedTemporaryDatabase::create(authority, |p| Database::open(p)).expect("reopen")
}

/// Every committed node, through a counted scan over a snapshot.
pub(crate) fn node_ids(db: &Database) -> Vec<NodeId> {
    let snapshot = db.snapshot_read().expect("snapshot");
    let gov = MemoryGovernor::new(1 << 20);
    let ctx = ExecCtx::new(&NoProfile, &gov, Caps::default());
    let mut scan = AllNodesScan::new(OpId(0), &snapshot, 0);
    let mut frame = Frame::new(1, 0);
    let mut ids = Vec::new();
    while scan.next(&mut frame, &ctx).expect("scan") {
        ids.push(frame.node_at(0).expect("a node"));
    }
    ids
}
