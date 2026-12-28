//! `DELETE` and `DETACH DELETE`: a write barrier of its own. The consumer puts no `Eager` on either
//! side (`execute.rs:4192-4226`), so this operator drains its whole input and drops it before the
//! first deletion, deletes every target of the statement (edges first), then replays the rows.

use std::collections::{HashSet, VecDeque};
use std::hash::Hash;
use std::mem::size_of;

use grax_core::{DatabaseId, EdgeId, MemoryOwner, NodeId, Reservation, Value};
use grax_storage::{QueryReadProduct, StorageError, WriteTxn};

use crate::cell::EvalCell;
use crate::error::{map_write_error, TraverseError};
use crate::exec::{ExecCtx, OpId, Operator};
use crate::frame::{Frame, FrameSnapshot};
use crate::pipe::ProjectFn;
use crate::profile::ProfileSink;

/// Whether a relationship has no record, as the write reads it.
type Gone<'t> = Box<dyn Fn(EdgeId) -> Result<bool, StorageError> + 't>;

/// Drains its input, evaluating every item of every row into one statement-wide set of edges and
/// one of nodes, each in first-seen order and holding an id once; then deletes every edge before any
/// node, so `DELETE a, r, b` and a node matched on several rows with different edges succeed; then
/// replays the buffered rows. Buffered rows and ids are charged to `EagerFrontier`; a replayed row
/// stays charged until the next pull. The frame's slots are cleared when the input ends, and by the
/// pull that finds no more rows, before the last charge is released.
///
/// A node that still has relationships, without `detach`, is [`TraverseError::NodeHasEdges`];
/// every other storage error goes through [`map_write_error`]. After an error whatever was already
/// deleted stays staged, and the caller must not commit.
///
/// Control is checked before each pull of the input and at a checkpoint before each deletion (a
/// detached node is one deletion). Under `test` or the `control-test` feature, the live-cursor
/// count is sampled after that checkpoint, before the deletion is attempted.
///
/// After an error, or at the end of the replay, every later `next` is `Ok(false)` without a pull.
pub struct Delete<'t, P> {
    id: OpId,
    input: Option<Box<dyn Operator<P> + 't>>,
    detach: bool,
    items: Vec<ProjectFn<'t>>,
    write: &'t WriteTxn<'t>,
    /// Set by [`Delete::recording`].
    gone: Option<Gone<'t>>,
    buffered: VecDeque<(FrameSnapshot, usize)>,
    reservation: Option<Reservation>,
    /// The bytes still charged for the row in the frame.
    emitted: usize,
}

impl<'t, P> Delete<'t, P> {
    /// Deletes what `items` evaluate to over every row of `input` through `write`, recording rows
    /// under `id`.
    pub fn new(
        id: OpId,
        input: Box<dyn Operator<P> + 't>,
        detach: bool,
        items: Vec<ProjectFn<'t>>,
        write: &'t WriteTxn<'t>,
    ) -> Self {
        Self {
            id,
            input: Some(input),
            detach,
            items,
            write,
            gone: None,
            buffered: VecDeque::new(),
            reservation: None,
            emitted: 0,
        }
    }

    /// Records what is deleted in the [`ExecCtx`], so that a later read of it is reported as a
    /// missing node or relationship and not as a broken invariant. `read` must be the view of
    /// `write`. The ids then stay charged to `EagerFrontier` for as long as the context lives.
    pub fn recording<R: QueryReadProduct>(mut self, read: &'t R, db: DatabaseId) -> Self {
        self.gone = Some(Box::new(move |edge| {
            Ok(read.peek_edge_extra_bytes(edge, db)?.is_none())
        }));
        self
    }

    /// One control checkpoint before each deletion; a detached node is one deletion.
    fn apply(&self, targets: &Targets, ctx: &ExecCtx<'_, P>) -> Result<(), TraverseError> {
        for &edge in &targets.edges {
            ctx.checkpoint()?;
            #[cfg(any(test, feature = "control-test"))]
            crate::cursor::sample_at_mutation();
            self.write.delete_edge(edge).map_err(delete_error)?;
        }
        for &node in &targets.nodes {
            ctx.checkpoint()?;
            #[cfg(any(test, feature = "control-test"))]
            crate::cursor::sample_at_mutation();
            let deleted = if self.detach {
                self.write.detach_delete(node)
            } else {
                self.write.delete_node(node)
            };
            deleted.map_err(delete_error)?;
        }
        Ok(())
    }
}

/// Storage refuses a node with relationships before staging anything; that refusal is the
/// operator's own error, not a wrapped storage one (consumers match `NodeHasEdges` directly).
fn delete_error(e: StorageError) -> TraverseError {
    match e {
        StorageError::NodeHasEdges(node) => TraverseError::NodeHasEdges(node),
        e => map_write_error(e),
    }
}

/// The ids to delete. They are charged to their own reservation, released when the targets are
/// dropped after the deletions, or kept with the ids if those are recorded.
struct Targets {
    edges: Vec<EdgeId>,
    nodes: Vec<NodeId>,
    seen_edges: HashSet<EdgeId>,
    seen_nodes: HashSet<NodeId>,
    reservation: Reservation,
}

/// The ids a statement's deletions removed, and what they stay charged to.
#[derive(Default)]
pub(crate) struct Deleted {
    pub(crate) nodes: HashSet<NodeId>,
    pub(crate) edges: HashSet<EdgeId>,
    reservations: Vec<Reservation>,
}

/// Adds `ids` to `into`, taking the set as it is, not copying it, where `into` holds none.
fn add_ids<T: Eq + Hash>(into: &mut HashSet<T>, ids: HashSet<T>) {
    if into.is_empty() {
        *into = ids;
    } else {
        into.extend(ids);
    }
}

/// Calls `each` with every relationship `cell` names.
fn edges_in(
    cell: &EvalCell,
    each: &mut impl FnMut(EdgeId) -> Result<(), TraverseError>,
) -> Result<(), TraverseError> {
    match cell {
        EvalCell::EdgeRef(id) => each(*id),
        EvalCell::PathRef { edges, .. } => edges.iter().try_for_each(|id| each(*id)),
        EvalCell::List(cells) => cells.iter().try_for_each(|cell| edges_in(cell, each)),
        EvalCell::Map(map) => map.values().try_for_each(|cell| edges_in(cell, each)),
        EvalCell::Empty | EvalCell::NodeRef(_) | EvalCell::Value(_) => Ok(()),
    }
}

/// Keeps `id` once, charging it before it is kept.
fn keep<T: Copy + Eq + Hash>(
    ids: &mut Vec<T>,
    seen: &mut HashSet<T>,
    id: T,
    reservation: &mut Reservation,
) -> Result<(), TraverseError> {
    if !seen.contains(&id) {
        reservation.try_grow(size_of::<T>())?;
        seen.insert(id);
        ids.push(id);
    }
    Ok(())
}

impl Targets {
    fn add(&mut self, cell: &EvalCell) -> Result<(), TraverseError> {
        match cell {
            EvalCell::NodeRef(id) => self.node(*id),
            EvalCell::EdgeRef(id) => self.edge(*id),
            EvalCell::PathRef { nodes, edges } => {
                edges.iter().try_for_each(|id| self.edge(*id))?;
                nodes.iter().try_for_each(|id| self.node(*id))
            }
            EvalCell::List(cells) => cells.iter().try_for_each(|cell| self.add(cell)),
            EvalCell::Value(Value::Null) => Ok(()),
            EvalCell::Value(_) => Err(TraverseError::NotAnEntity("a value")),
            EvalCell::Map(_) => Err(TraverseError::NotAnEntity("a map")),
            EvalCell::Empty => Err(TraverseError::NotAnEntity("an unbound value")),
        }
    }

    fn node(&mut self, id: NodeId) -> Result<(), TraverseError> {
        keep(
            &mut self.nodes,
            &mut self.seen_nodes,
            id,
            &mut self.reservation,
        )
    }

    fn edge(&mut self, id: EdgeId) -> Result<(), TraverseError> {
        keep(
            &mut self.edges,
            &mut self.seen_edges,
            id,
            &mut self.reservation,
        )
    }
}

impl<'t, P: ProfileSink> Delete<'t, P> {
    /// The relationships the buffered rows name that `DETACH DELETE` may remove although no item
    /// names them: those that are in no item and have a record before the first deletion.
    fn named_edges(
        &self,
        targets: &Targets,
        ctx: &ExecCtx<'_, P>,
    ) -> Result<Option<(HashSet<EdgeId>, Reservation)>, TraverseError> {
        let Some(gone) = &self.gone else {
            return Ok(None);
        };
        if !self.detach || targets.nodes.is_empty() {
            return Ok(None);
        }
        let mut edges = HashSet::new();
        let mut reservation = ctx.governor.try_reserve(MemoryOwner::EagerFrontier, 0)?;
        for (row, _) in &self.buffered {
            ctx.check_control()?;
            for cell in row.slots() {
                edges_in(cell, &mut |edge| {
                    if targets.seen_edges.contains(&edge) || edges.contains(&edge) {
                        return Ok(());
                    }
                    ctx.check_control()?;
                    if !gone(edge)? {
                        reservation.try_grow(size_of::<EdgeId>())?;
                        edges.insert(edge);
                    }
                    Ok(())
                })?;
            }
        }
        Ok(Some((edges, reservation)))
    }

    /// Moves the ids that were deleted, still charged, into the context.
    fn record(
        &self,
        targets: Targets,
        named: Option<(HashSet<EdgeId>, Reservation)>,
        ctx: &ExecCtx<'_, P>,
    ) -> Result<(), TraverseError> {
        let Some(gone) = &self.gone else {
            return Ok(());
        };
        let mut deleted = ctx.deleted.borrow_mut();
        add_ids(&mut deleted.nodes, targets.seen_nodes);
        add_ids(&mut deleted.edges, targets.seen_edges);
        deleted.reservations.push(targets.reservation);
        if let Some((edges, reservation)) = named {
            for edge in edges {
                ctx.check_control()?;
                if gone(edge)? {
                    deleted.edges.insert(edge);
                }
            }
            deleted.reservations.push(reservation);
        }
        Ok(())
    }

    /// Control is checked before each pull. The cap is checked before the row's items are evaluated
    /// or the row is measured, reserved or cloned. `input` is owned here, so it is dropped (its
    /// cursors released) when the drain returns, on success and on every error, before any deletion.
    fn drain(
        &mut self,
        mut input: Box<dyn Operator<P> + 't>,
        frame: &mut Frame,
        ctx: &ExecCtx<'_, P>,
    ) -> Result<Targets, TraverseError> {
        let mut reservation = ctx.governor.try_reserve(MemoryOwner::EagerFrontier, 0)?;
        let mut targets = Targets {
            edges: Vec::new(),
            nodes: Vec::new(),
            seen_edges: HashSet::new(),
            seen_nodes: HashSet::new(),
            reservation: ctx.governor.try_reserve(MemoryOwner::EagerFrontier, 0)?,
        };
        loop {
            ctx.check_control()?;
            if !input.next(frame, ctx)? {
                break;
            }
            if self.buffered.len() as u64 >= ctx.caps().max_rows {
                return Err(TraverseError::Cap("max_rows"));
            }
            for item in &self.items {
                targets.add(&item(frame)?)?;
            }
            let bytes = frame.measured_bytes()?;
            reservation.try_grow(bytes)?;
            self.buffered.push_back((frame.snapshot(), bytes));
        }
        // An input that ends without pulling its own input again leaves that row's cells here,
        // charged by an operator that the input's drop releases.
        frame.clear_slots();
        self.reservation = Some(reservation);
        Ok(targets)
    }

    fn step(&mut self, frame: &mut Frame, ctx: &ExecCtx<'_, P>) -> Result<bool, TraverseError> {
        if let Some(input) = self.input.take() {
            let targets = self.drain(input, frame, ctx)?;
            let named = self.named_edges(&targets, ctx)?;
            self.apply(&targets, ctx)?;
            self.record(targets, named, ctx)?;
            // Counted here, not as they are replayed: what runs above may take none of them.
            for _ in &self.buffered {
                ctx.profile().record_row(self.id);
            }
        }
        let Some((snapshot, bytes)) = self.buffered.pop_front() else {
            return Ok(false);
        };
        if let Some(reservation) = self.reservation.as_mut() {
            reservation.shrink(self.emitted);
        }
        frame.restore(snapshot);
        self.emitted = bytes;
        Ok(true)
    }
}

impl<P: ProfileSink> Operator<P> for Delete<'_, P> {
    fn next(&mut self, frame: &mut Frame, ctx: &ExecCtx<'_, P>) -> Result<bool, TraverseError> {
        let step = self.step(frame, ctx);
        if matches!(step, Ok(false)) && self.reservation.is_some() {
            frame.clear_slots();
            self.reservation = None;
        }
        if step.is_err() {
            self.buffered.clear();
            self.reservation = None;
        }
        step
    }
}

#[cfg(test)]
mod tests {
    use std::cell::{Cell, RefCell};
    use std::collections::BTreeMap;
    use std::mem::size_of;
    use std::rc::Rc;

    use grax_core::{
        CancellationToken, EdgeId, MemoryGovernor, MemoryOwner, NodeId, PropMap, RelTypeId,
        ResourceLimit, Value,
    };
    use grax_storage::{Database, StorageError, WriteLimits, WriteTxn};

    use super::Delete;
    use crate::cell::EvalCell;
    use crate::error::TraverseError;
    use crate::exec::{Caps, ExecCtx, OpId, Operator};
    use crate::frame::Frame;
    use crate::pipe::ProjectFn;
    use crate::profile::{CollectProfile, ProfileSink};
    use crate::test_ops::{
        assert_err, boom, fresh, node_ids, refused_by, reopen, Probe, Probed, Trip,
    };

    const OP: OpId = OpId(1);
    /// Every frame is this wide; a row binds its cells into slots `0..`.
    const WIDTH: usize = 4;

    /// Committed: `r1 = a -> b`, `r2 = a -> c`, and the isolated `i`, `j`, in that order.
    struct Seed {
        a: NodeId,
        b: NodeId,
        c: NodeId,
        i: NodeId,
        j: NodeId,
        r1: EdgeId,
        r2: EdgeId,
    }

    fn seed(db: &Database) -> Seed {
        let node = || db.create_node(Vec::new(), PropMap::new()).expect("node");
        let (a, b, c, i, j) = (node(), node(), node(), node(), node());
        let edge = |to| {
            db.create_edge(a, to, RelTypeId(0), PropMap::new())
                .expect("edge")
        };
        let (r1, r2) = (edge(b), edge(c));
        Seed {
            a,
            b,
            c,
            i,
            j,
            r1,
            r2,
        }
    }

    fn slot(i: usize) -> ProjectFn<'static> {
        Box::new(move |frame| Ok(frame.get(i).clone()))
    }

    /// Reads slot `i`, recording `in_use_by(EagerFrontier)` first.
    fn reading<'a>(
        gov: &'a MemoryGovernor,
        readings: &'a RefCell<Vec<usize>>,
        i: usize,
    ) -> ProjectFn<'a> {
        Box::new(move |frame| {
            let held = gov.in_use_by(MemoryOwner::EagerFrontier);
            readings.borrow_mut().push(held);
            Ok(frame.get(i).clone())
        })
    }

    type Input<'t> = (Box<dyn Operator<CollectProfile> + 't>, Rc<Probed>);

    fn probe<'t>(rows: Vec<Vec<EvalCell>>, trip: Trip) -> Input<'t> {
        let (probe, seen) = Probe::new(rows, trip);
        (Box::new(probe), seen)
    }

    /// A row as `delete_over` reports it: its cells padded to the frame width, as `Debug` text.
    fn row(mut cells: Vec<EvalCell>) -> String {
        cells.resize(WIDTH, EvalCell::Empty);
        format!("{cells:?}")
    }

    /// What a drive saw: each yielded row, and the write's mutation count and
    /// `in_use_by(EagerFrontier)` at each yield; then the terminal.
    struct Run {
        rows: Vec<String>,
        mutations: Vec<u64>,
        frontier: Vec<usize>,
        end: Result<(), TraverseError>,
    }

    /// Drives a plain `Delete` to its terminal under `gov`, as [`drive`].
    fn delete_over<'t>(
        write: &'t WriteTxn<'t>,
        gov: &MemoryGovernor,
        input: Input<'t>,
        items: Vec<ProjectFn<'t>>,
    ) -> Run {
        drive(write, gov, Caps::default(), false, input, items)
    }

    /// Drives a `Delete` to its terminal under `gov` and `caps`. Checks the fuse, attribution, and
    /// that nothing stays charged at the terminal.
    fn drive<'t>(
        write: &'t WriteTxn<'t>,
        gov: &MemoryGovernor,
        caps: Caps,
        detach: bool,
        (input, seen): Input<'t>,
        items: Vec<ProjectFn<'t>>,
    ) -> Run {
        let profile = CollectProfile::new(2);
        let ctx = ExecCtx::new(&profile, gov, caps);
        let mut op = Delete::new(OP, input, detach, items, write);
        let mut frame = Frame::new(WIDTH, 0);
        let mut run = Run {
            rows: Vec::new(),
            mutations: Vec::new(),
            frontier: Vec::new(),
            end: Ok(()),
        };
        run.end = loop {
            match op.next(&mut frame, &ctx) {
                Ok(true) => {}
                Ok(false) => break Ok(()),
                Err(e) => break Err(e),
            }
            let cells: Vec<EvalCell> = (0..WIDTH).map(|s| frame.get(s).clone()).collect();
            run.rows.push(format!("{cells:?}"));
            run.mutations.push(write.mutation_progress().0);
            let frontier = gov.in_use_by(MemoryOwner::EagerFrontier);
            assert_eq!(gov.in_use(), frontier, "only the frontier at a yield");
            run.frontier.push(frontier);
        };
        let pulls = seen.pulls.get();
        assert!(!op.next(&mut frame, &ctx).expect("fused"));
        assert_eq!(seen.pulls.get(), pulls, "not pulled again");
        assert_eq!(gov.in_use(), 0, "nothing stays charged");
        assert_eq!(profile.rows_for(OP), run.rows.len() as u64);
        assert_eq!(profile.work_for(OP), 0);
        run
    }

    fn edges_left(db: &Database, ids: &[EdgeId]) -> Vec<EdgeId> {
        let left = |e: &EdgeId| db.edge(*e).expect("read").is_some();
        ids.iter().copied().filter(left).collect()
    }

    fn gov() -> MemoryGovernor {
        MemoryGovernor::new(1 << 20)
    }

    #[test]
    fn deletes_and_replays_every_row_unchanged() {
        let (authority, owned) = fresh("delete-replay", WriteLimits::default());
        let s = seed(owned.handle());
        let write = owned.handle().begin_write().expect("write");
        let rows = vec![
            vec![EvalCell::NodeRef(s.i), EvalCell::Value(Value::Int(5))],
            vec![EvalCell::NodeRef(s.j), EvalCell::Value(Value::Int(6))],
        ];
        let want: Vec<String> = rows.iter().cloned().map(row).collect();
        let run = delete_over(&write, &gov(), probe(rows, Trip::Never), vec![slot(0)]);
        run.end.expect("deleted");
        assert_eq!(run.rows, want, "replayed unchanged, in input order");
        let staged = write.mutation_progress().0;
        assert!(staged > 0);
        assert_eq!(
            run.mutations,
            [staged, staged],
            "every deletion is staged before the first replay"
        );
        write.commit().expect("commit");
        let owned = reopen(&authority, owned);
        let db = owned.handle();
        assert_eq!(node_ids(db), [s.a, s.b, s.c]);
        assert_eq!(edges_left(db, &[s.r1, s.r2]), [s.r1, s.r2]);
    }

    #[test]
    fn one_pulled_row_still_deletes_every_target() {
        let (authority, owned) = fresh("delete-one-pull", WriteLimits::default());
        let s = seed(owned.handle());
        let write = owned.handle().begin_write().expect("write");
        let gov = gov();
        let profile = CollectProfile::new(2);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let rows = vec![vec![EvalCell::NodeRef(s.i)], vec![EvalCell::NodeRef(s.j)]];
        let (input, _) = probe(rows, Trip::Never);
        let mut op = Delete::new(OP, input, false, vec![slot(0)], &write);
        let mut frame = Frame::new(WIDTH, 0);
        assert!(op.next(&mut frame, &ctx).expect("the first row"));
        drop(op);
        assert_eq!(gov.in_use(), 0, "released by the drop mid-replay");
        write.commit().expect("commit");
        let owned = reopen(&authority, owned);
        assert_eq!(node_ids(owned.handle()), [s.a, s.b, s.c]);
    }

    #[test]
    fn a_node_with_edges_is_node_has_edges_unpoisoned() {
        let (authority, owned) = fresh("delete-has-edges", WriteLimits::default());
        let s = seed(owned.handle());
        let write = owned.handle().begin_write().expect("write");
        let input = probe(vec![vec![EvalCell::NodeRef(s.a)]], Trip::Never);
        let run = delete_over(&write, &gov(), input, vec![slot(0)]);
        assert!(run.rows.is_empty());
        assert_err(&run.end, &TraverseError::NodeHasEdges(s.a));
        assert_eq!(write.mutation_progress().0, 0, "refused before staging");
        assert!(!write.is_poisoned());
        write.rollback();
        let owned = reopen(&authority, owned);
        let db = owned.handle();
        assert_eq!(node_ids(db), [s.a, s.b, s.c, s.i, s.j]);
        assert_eq!(edges_left(db, &[s.r1, s.r2]), [s.r1, s.r2]);
    }

    #[test]
    fn node_has_edges_keeps_the_staged_prefix() {
        let (authority, owned) = fresh("delete-prefix", WriteLimits::default());
        let s = seed(owned.handle());
        let write = owned.handle().begin_write().expect("write");
        let rows = vec![vec![EvalCell::NodeRef(s.i)], vec![EvalCell::NodeRef(s.a)]];
        let run = delete_over(&write, &gov(), probe(rows, Trip::Never), vec![slot(0)]);
        assert!(run.rows.is_empty());
        assert_err(&run.end, &TraverseError::NodeHasEdges(s.a));
        assert!(!write.is_poisoned());
        write
            .commit()
            .expect("not poisoned, so the staged prefix commits");
        let owned = reopen(&authority, owned);
        let db = owned.handle();
        assert_eq!(
            node_ids(db),
            [s.a, s.b, s.c, s.j],
            "`i`, seen first, went first"
        );
        assert_eq!(edges_left(db, &[s.r1, s.r2]), [s.r1, s.r2]);
    }

    #[test]
    fn missing_edge_keeps_the_staged_edge_prefix() {
        let (authority, owned) = fresh("delete-edge-prefix", WriteLimits::default());
        let s = seed(owned.handle());
        let write = owned.handle().begin_write().expect("write");
        write.delete_edge(s.r1).expect("staged before the operator");
        let rows = vec![vec![EvalCell::EdgeRef(s.r2)], vec![EvalCell::EdgeRef(s.r1)]];
        let run = delete_over(&write, &gov(), probe(rows, Trip::Never), vec![slot(0)]);
        assert!(run.rows.is_empty());
        let want = StorageError::MissingEdge(s.r1);
        assert_err(&run.end, &TraverseError::Storage(want));
        assert!(!write.is_poisoned());
        write.commit().expect("not poisoned");
        let owned = reopen(&authority, owned);
        let left = edges_left(owned.handle(), &[s.r1, s.r2]);
        assert!(left.is_empty(), "`r2`, seen first, went first");
    }

    #[test]
    fn edges_are_deleted_before_nodes_in_one_row() {
        let (authority, owned) = fresh("delete-one-row", WriteLimits::default());
        let s = seed(owned.handle());
        let write = owned.handle().begin_write().expect("write");
        let rows = vec![vec![
            EvalCell::NodeRef(s.a),
            EvalCell::EdgeRef(s.r1),
            EvalCell::EdgeRef(s.r2),
            EvalCell::NodeRef(s.b),
        ]];
        let items = (0..WIDTH).map(slot).collect();
        let run = delete_over(&write, &gov(), probe(rows, Trip::Never), items);
        run.end.expect("`a`'s edges go first");
        assert_eq!(run.rows.len(), 1);
        write.commit().expect("commit");
        let owned = reopen(&authority, owned);
        let db = owned.handle();
        assert_eq!(node_ids(db), [s.c, s.i, s.j]);
        assert!(edges_left(db, &[s.r1, s.r2]).is_empty());
    }

    #[test]
    fn edges_are_deleted_before_nodes_across_rows() {
        let (authority, owned) = fresh("delete-cross-row", WriteLimits::default());
        let s = seed(owned.handle());
        let write = owned.handle().begin_write().expect("write");
        let rows = vec![
            vec![EvalCell::EdgeRef(s.r1), EvalCell::NodeRef(s.a)],
            vec![EvalCell::EdgeRef(s.r2), EvalCell::NodeRef(s.a)],
        ];
        let input = probe(rows, Trip::Never);
        let run = delete_over(&write, &gov(), input, vec![slot(0), slot(1)]);
        run.end.expect("row 2's edge goes before row 1's node");
        assert_eq!(run.rows.len(), 2);
        write.commit().expect("commit");
        let owned = reopen(&authority, owned);
        let db = owned.handle();
        assert_eq!(node_ids(db), [s.b, s.c, s.i, s.j]);
        assert!(edges_left(db, &[s.r1, s.r2]).is_empty());
    }

    #[test]
    fn an_input_or_item_error_during_the_drain_deletes_nothing() {
        let (authority, owned) = fresh("delete-drain-error", WriteLimits::default());
        let s = seed(owned.handle());
        let input_fails = probe(
            vec![
                vec![EvalCell::NodeRef(s.i), EvalCell::EdgeRef(s.r1)],
                vec![EvalCell::NodeRef(s.j), EvalCell::EdgeRef(s.r2)],
            ],
            Trip::Fail(3),
        );
        let bad = EvalCell::Value(Value::Str("boom".to_owned()));
        let item_fails = probe(
            vec![
                vec![EvalCell::NodeRef(s.i), EvalCell::EdgeRef(s.r1)],
                vec![EvalCell::NodeRef(s.j), bad],
            ],
            Trip::Never,
        );
        let cases = [
            (input_fails, TraverseError::Dangling("test")),
            (item_fails, TraverseError::Dangling("boom")),
        ];
        for (input, want) in cases {
            let write = owned.handle().begin_write().expect("write");
            let run = delete_over(&write, &gov(), input, vec![slot(0), boom(1)]);
            assert!(run.rows.is_empty());
            assert_err(&run.end, &want);
            assert_eq!(write.mutation_progress().0, 0, "nothing deleted");
            write.commit().expect("commit");
        }
        let owned = reopen(&authority, owned);
        let db = owned.handle();
        assert_eq!(node_ids(db), [s.a, s.b, s.c, s.i, s.j]);
        assert_eq!(edges_left(db, &[s.r1, s.r2]), [s.r1, s.r2]);
    }

    /// An input that records the write's mutation count when it is dropped.
    struct Dropped<'t> {
        probe: Probe,
        write: &'t WriteTxn<'t>,
        at_drop: Rc<Cell<Option<u64>>>,
    }

    impl<P: ProfileSink> Operator<P> for Dropped<'_> {
        fn next(&mut self, frame: &mut Frame, ctx: &ExecCtx<'_, P>) -> Result<bool, TraverseError> {
            self.probe.next(frame, ctx)
        }
    }

    impl Drop for Dropped<'_> {
        fn drop(&mut self) {
            self.at_drop.set(Some(self.write.mutation_progress().0));
        }
    }

    #[test]
    fn the_input_is_dropped_before_the_first_deletion() {
        let (_authority, owned) = fresh("delete-drop-first", WriteLimits::default());
        let s = seed(owned.handle());
        let write = owned.handle().begin_write().expect("write");
        let rows = vec![vec![EvalCell::NodeRef(s.i)], vec![EvalCell::NodeRef(s.j)]];
        let (probe, seen) = Probe::new(rows, Trip::Never);
        let at_drop = Rc::new(Cell::new(None));
        let input = Dropped {
            probe,
            write: &write,
            at_drop: Rc::clone(&at_drop),
        };
        let evaluated = RefCell::new(Vec::new());
        let item: ProjectFn<'_> = Box::new(|frame| {
            evaluated.borrow_mut().push(write.mutation_progress().0);
            Ok(frame.get(0).clone())
        });
        let run = delete_over(&write, &gov(), (Box::new(input), seen), vec![item]);
        run.end.expect("deleted");
        assert_eq!(at_drop.get(), Some(0), "dropped before the first deletion");
        assert_eq!(*evaluated.borrow(), [0, 0], "every row evaluated first");
        assert!(write.mutation_progress().0 > 0);
        write.rollback();
    }

    #[test]
    fn frontier_charges_rows_and_distinct_ids_and_falls_per_row() {
        let (_authority, owned) = fresh("delete-frontier", WriteLimits::default());
        let s = seed(owned.handle());
        let write = owned.handle().begin_write().expect("write");
        let gov = gov();
        let readings = RefCell::new(Vec::new());
        let rows = vec![
            vec![EvalCell::NodeRef(s.a), EvalCell::EdgeRef(s.r1)],
            vec![EvalCell::NodeRef(s.a), EvalCell::EdgeRef(s.r2)],
        ];
        let items = vec![reading(&gov, &readings, 0), reading(&gov, &readings, 1)];
        let run = delete_over(&write, &gov, probe(rows, Trip::Never), items);
        run.end.expect("deleted");
        let m = Frame::new(WIDTH, 0).measured_bytes().expect("measure");
        let id = size_of::<NodeId>();
        assert_eq!(
            *readings.borrow(),
            [0, id, 2 * id + m, 2 * id + m],
            "each new id is charged before it is kept; `a` again charges nothing"
        );
        assert_eq!(
            run.frontier,
            [2 * m, m],
            "ids released once deleted; each row's bytes at the pull after its replay"
        );
        write.rollback();
    }

    #[test]
    fn one_byte_short_is_an_eager_frontier_refusal_before_any_deletion() {
        let (_authority, owned) = fresh("delete-short", WriteLimits::default());
        let s = seed(owned.handle());
        let m = Frame::new(WIDTH, 0).measured_bytes().expect("measure");
        let id = size_of::<NodeId>();
        // Each cap is one byte short of a charge: `a`'s id (with `a` the only item, so no later id
        // charge reports the same refusal), `r2`'s id, row 2's bytes.
        let cases = [
            (1, id - 1, id),
            (2, 3 * id + m - 1, id),
            (2, 3 * id + 2 * m - 1, m),
        ];
        for (items, cap, requested) in cases {
            let write = owned.handle().begin_write().expect("write");
            let gov = MemoryGovernor::new(cap);
            let rows = vec![
                vec![EvalCell::NodeRef(s.a), EvalCell::EdgeRef(s.r1)],
                vec![EvalCell::NodeRef(s.a), EvalCell::EdgeRef(s.r2)],
            ];
            let input = probe(rows, Trip::Never);
            let run = delete_over(&write, &gov, input, (0..items).map(slot).collect());
            assert!(run.rows.is_empty());
            let want = refused_by(MemoryOwner::EagerFrontier, requested, cap);
            assert_err(&run.end, &want);
            assert_eq!(write.mutation_progress().0, 0, "nothing deleted");
            write.rollback();
        }
    }

    // ---- V6b-3b: path, null, list and non-entity targets; `DETACH`; failure sub-clauses ----

    /// Committed: `h -> x` (`out`), `y -> h` (`inn`) and the self-loop `h -> h` (`lp`).
    struct Hub {
        h: NodeId,
        x: NodeId,
        y: NodeId,
        out: EdgeId,
        inn: EdgeId,
        lp: EdgeId,
    }

    fn hub(db: &Database) -> Hub {
        let node = || db.create_node(Vec::new(), PropMap::new()).expect("node");
        let (h, x, y) = (node(), node(), node());
        let edge = |from, to| {
            db.create_edge(from, to, RelTypeId(0), PropMap::new())
                .expect("edge")
        };
        let (out, inn, lp) = (edge(h, x), edge(y, h), edge(h, h));
        Hub {
            h,
            x,
            y,
            out,
            inn,
            lp,
        }
    }

    /// Reads slot `i`, counting each evaluation.
    fn counted(evaluations: &Cell<usize>, i: usize) -> ProjectFn<'_> {
        Box::new(move |frame| {
            evaluations.set(evaluations.get() + 1);
            Ok(frame.get(i).clone())
        })
    }

    #[test]
    fn a_path_deletes_its_edges_then_its_nodes() {
        let (authority, owned) = fresh("delete-path", WriteLimits::default());
        let s = seed(owned.handle());
        let write = owned.handle().begin_write().expect("write");
        let path = EvalCell::PathRef {
            nodes: vec![s.b, s.a, s.c],
            edges: vec![s.r1, s.r2],
        };
        let input = probe(vec![vec![path]], Trip::Never);
        let run = delete_over(&write, &gov(), input, vec![slot(0)]);
        run.end.expect("`b` and `a` lose their edges first");
        assert_eq!(run.rows.len(), 1);
        write.commit().expect("commit");
        let owned = reopen(&authority, owned);
        let db = owned.handle();
        assert_eq!(node_ids(db), [s.i, s.j]);
        assert!(edges_left(db, &[s.r1, s.r2]).is_empty());
    }

    #[test]
    fn a_path_end_with_another_edge_needs_detach() {
        let (authority, owned) = fresh("delete-path-end", WriteLimits::default());
        let s = seed(owned.handle());
        let path = || EvalCell::PathRef {
            nodes: vec![s.a, s.b],
            edges: vec![s.r1],
        };
        let write = owned.handle().begin_write().expect("write");
        let input = probe(vec![vec![path()]], Trip::Never);
        let run = drive(&write, &gov(), Caps::default(), false, input, vec![slot(0)]);
        assert!(run.rows.is_empty());
        assert_err(&run.end, &TraverseError::NodeHasEdges(s.a));
        write.rollback();
        let write = owned.handle().begin_write().expect("write");
        let input = probe(vec![vec![path()]], Trip::Never);
        let run = drive(&write, &gov(), Caps::default(), true, input, vec![slot(0)]);
        run.end.expect("detached");
        assert_eq!(run.rows.len(), 1);
        write.commit().expect("commit");
        let owned = reopen(&authority, owned);
        let db = owned.handle();
        assert_eq!(node_ids(db), [s.c, s.i, s.j]);
        assert!(edges_left(db, &[s.r1, s.r2]).is_empty(), "`r2` detached");
    }

    #[test]
    fn null_deletes_nothing_and_the_row_is_replayed() {
        let (_authority, owned) = fresh("delete-null", WriteLimits::default());
        seed(owned.handle());
        let write = owned.handle().begin_write().expect("write");
        let rows = vec![vec![
            EvalCell::Value(Value::Null),
            EvalCell::Value(Value::Int(7)),
        ]];
        let want: Vec<String> = rows.iter().cloned().map(row).collect();
        let run = delete_over(&write, &gov(), probe(rows, Trip::Never), vec![slot(0)]);
        run.end.expect("null is no target");
        assert_eq!(run.rows, want);
        assert_eq!(write.mutation_progress().0, 0);
        write.rollback();
    }

    #[test]
    fn a_list_deletes_each_element_and_skips_null() {
        let (authority, owned) = fresh("delete-list", WriteLimits::default());
        let s = seed(owned.handle());
        let write = owned.handle().begin_write().expect("write");
        let list = EvalCell::List(vec![
            EvalCell::EdgeRef(s.r1),
            EvalCell::Value(Value::Null),
            EvalCell::EdgeRef(s.r2),
        ]);
        let input = probe(vec![vec![list]], Trip::Never);
        let run = delete_over(&write, &gov(), input, vec![slot(0)]);
        run.end.expect("deleted");
        write.commit().expect("commit");
        let owned = reopen(&authority, owned);
        let db = owned.handle();
        assert_eq!(node_ids(db), [s.a, s.b, s.c, s.i, s.j]);
        assert!(edges_left(db, &[s.r1, s.r2]).is_empty(), "both elements");
    }

    #[test]
    fn a_non_entity_is_refused_by_kind_before_any_deletion() {
        let (_authority, owned) = fresh("delete-non-entity", WriteLimits::default());
        let s = seed(owned.handle());
        let map = BTreeMap::from([("k".to_owned(), EvalCell::NodeRef(s.j))]);
        let cases = [
            (EvalCell::Value(Value::Int(1)), "a value"),
            (EvalCell::Map(map), "a map"),
            (EvalCell::Empty, "an unbound value"),
        ];
        for (cell, kind) in cases {
            let write = owned.handle().begin_write().expect("write");
            let rows = vec![vec![EvalCell::NodeRef(s.i), cell]];
            let input = probe(rows, Trip::Never);
            let run = delete_over(&write, &gov(), input, vec![slot(0), slot(1)]);
            assert!(run.rows.is_empty());
            assert_err(&run.end, &TraverseError::NotAnEntity(kind));
            assert_eq!(write.mutation_progress().0, 0, "`i` not deleted");
            write.rollback();
        }
    }

    #[test]
    fn detach_removes_out_in_and_self_loop_edges_with_the_node() {
        let (authority, owned) = fresh("delete-detach", WriteLimits::default());
        let hub = hub(owned.handle());
        let write = owned.handle().begin_write().expect("write");
        let input = probe(vec![vec![EvalCell::NodeRef(hub.h)]], Trip::Never);
        let run = drive(&write, &gov(), Caps::default(), true, input, vec![slot(0)]);
        run.end.expect("detached");
        assert_eq!(run.rows.len(), 1);
        let staging = owned
            .handle()
            .governor()
            .in_use_by(MemoryOwner::DetachStaging);
        assert_eq!(staging, 0, "storage's staging released at its return");
        write.commit().expect("commit");
        let owned = reopen(&authority, owned);
        let db = owned.handle();
        assert_eq!(node_ids(db), [hub.x, hub.y]);
        assert!(edges_left(db, &[hub.out, hub.inn, hub.lp]).is_empty());
    }

    #[test]
    fn max_detach_relationships_is_write_too_large_and_the_hub_survives() {
        let limits = WriteLimits {
            max_detach_relationships: 2,
            ..WriteLimits::default()
        };
        let (authority, owned) = fresh("delete-detach-cap", limits);
        let hub = hub(owned.handle());
        let write = owned.handle().begin_write().expect("write");
        let input = probe(vec![vec![EvalCell::NodeRef(hub.h)]], Trip::Never);
        let run = drive(&write, &gov(), Caps::default(), true, input, vec![slot(0)]);
        assert!(run.rows.is_empty());
        let reason = format!(
            "detach_delete on node {}: at least 3 distinct incident relationships exceeds \
             max_detach_relationships 2",
            hub.h
        );
        assert_err(&run.end, &TraverseError::WriteTooLarge(reason));
        assert_eq!(write.mutation_progress().0, 0, "refused before staging");
        assert!(!write.is_poisoned());
        write.commit().expect("not poisoned");
        let owned = reopen(&authority, owned);
        let db = owned.handle();
        assert_eq!(node_ids(db), [hub.h, hub.x, hub.y]);
        let all = [hub.out, hub.inn, hub.lp];
        assert_eq!(edges_left(db, &all), all);
    }

    #[test]
    fn detach_staging_is_refused_on_the_database_governor_unpoisoned() {
        let (authority, owned) = fresh("delete-detach-staging", WriteLimits::default());
        let hub = hub(owned.handle());
        let db = owned.handle();
        let write = db.begin_write().expect("write");
        let shared = db.governor();
        let before = shared.in_use();
        let cap = shared.cap();
        let filler = shared
            .try_reserve(MemoryOwner::Query, cap - before - 7)
            .expect("all but 7 bytes");
        let input = probe(vec![vec![EvalCell::NodeRef(hub.h)]], Trip::Never);
        let run = drive(&write, &gov(), Caps::default(), true, input, vec![slot(0)]);
        assert!(run.rows.is_empty());
        let limit = ResourceLimit {
            owner: MemoryOwner::DetachStaging,
            // The first relationship id's table: 4 buckets of an 8-byte id and a control byte.
            requested: 36,
            in_use: cap - 7,
            cap,
        };
        let want = TraverseError::Storage(StorageError::Resource(limit));
        assert_err(&run.end, &want);
        assert_eq!(write.mutation_progress().0, 0, "nothing deleted");
        assert!(!write.is_poisoned());
        assert_eq!(shared.in_use_by(MemoryOwner::DetachStaging), 0);
        drop(filler);
        assert_eq!(shared.in_use(), before, "every owner restored");
        write.commit().expect("not poisoned");
        let owned = reopen(&authority, owned);
        let db = owned.handle();
        assert_eq!(node_ids(db), [hub.h, hub.x, hub.y]);
        let all = [hub.out, hub.inn, hub.lp];
        assert_eq!(edges_left(db, &all), all);
    }

    #[test]
    fn a_target_seen_twice_is_deleted_once() {
        let (authority, owned) = fresh("delete-twice", WriteLimits::default());
        let s = seed(owned.handle());
        let write = owned.handle().begin_write().expect("write");
        let twice = vec![EvalCell::EdgeRef(s.r1), EvalCell::NodeRef(s.i)];
        let input = probe(vec![twice.clone(), twice], Trip::Never);
        let run = delete_over(&write, &gov(), input, vec![slot(0), slot(1)]);
        run.end.expect("no second `delete_edge` (`MissingEdge`)");
        assert_eq!(run.rows.len(), 2);
        write.commit().expect("commit");
        let owned = reopen(&authority, owned);
        let db = owned.handle();
        assert_eq!(node_ids(db), [s.a, s.b, s.c, s.j]);
        assert_eq!(edges_left(db, &[s.r1, s.r2]), [s.r2]);
    }

    #[test]
    fn max_rows_caps_the_drain_before_the_row_is_evaluated() {
        let (_authority, owned) = fresh("delete-cap", WriteLimits::default());
        let s = seed(owned.handle());
        // (max_rows, rows, governor cap, refused): exactly at the cap; one past it; one past a cap
        // of 0 under a zero-byte governor, so any charge before the check is a `Resource` instead.
        let cases = [
            (16, 16, 1 << 20, false),
            (16, 17, 1 << 20, true),
            (0, 1, 0, true),
        ];
        for (max_rows, n, cap, refused) in cases {
            let evaluations = Cell::new(0);
            let write = owned.handle().begin_write().expect("write");
            let caps = Caps {
                max_rows,
                ..Caps::default()
            };
            let input = probe(vec![vec![EvalCell::NodeRef(s.i)]; n], Trip::Never);
            let items = vec![counted(&evaluations, 0)];
            let run = drive(&write, &MemoryGovernor::new(cap), caps, false, input, items);
            assert_eq!(
                evaluations.get() as u64,
                max_rows,
                "row 17 is not evaluated"
            );
            if refused {
                assert!(run.rows.is_empty());
                assert_err(&run.end, &TraverseError::Cap("max_rows"));
                assert_eq!(write.mutation_progress().0, 0, "nothing deleted");
            } else {
                run.end.expect("16 rows fit");
                assert_eq!(run.rows.len(), 16);
            }
            write.rollback();
        }
    }

    #[test]
    fn an_empty_input_deletes_nothing_and_ends() {
        let (_authority, owned) = fresh("delete-empty", WriteLimits::default());
        seed(owned.handle());
        let write = owned.handle().begin_write().expect("write");
        let evaluations = Cell::new(0);
        let input = probe(Vec::new(), Trip::Never);
        let run = delete_over(&write, &gov(), input, vec![counted(&evaluations, 0)]);
        run.end.expect("ends");
        assert!(run.rows.is_empty());
        assert_eq!(evaluations.get(), 0);
        assert_eq!(write.mutation_progress().0, 0);
        write.rollback();
    }

    #[test]
    fn write_too_large_from_either_deletion_is_mapped() {
        // The cap is exactly one edge deletion, so `r1` deleted first fills it.
        let cost = {
            let (_authority, owned) = fresh("delete-cost", WriteLimits::default());
            let s = seed(owned.handle());
            let write = owned.handle().begin_write().expect("write");
            write.delete_edge(s.r1).expect("delete");
            write.mutation_progress().0
        };
        let limits = WriteLimits {
            max_write_mutations: cost,
            ..WriteLimits::default()
        };
        let (_authority, owned) = fresh("delete-too-large", limits);
        let s = seed(owned.handle());
        for target in [EvalCell::EdgeRef(s.r2), EvalCell::NodeRef(s.i)] {
            let twin = owned.handle().begin_write().expect("twin");
            twin.delete_edge(s.r1).expect("fills the cap");
            let refused = match &target {
                EvalCell::EdgeRef(e) => twin.delete_edge(*e),
                EvalCell::NodeRef(n) => twin.delete_node(*n),
                _ => unreachable!("a node or an edge"),
            };
            twin.rollback();
            let Err(StorageError::WriteTooLarge { reason }) = refused else {
                panic!("storage refuses the twin: {refused:?}");
            };
            let write = owned.handle().begin_write().expect("write");
            write.delete_edge(s.r1).expect("fills the cap");
            let input = probe(vec![vec![target]], Trip::Never);
            let run = delete_over(&write, &gov(), input, vec![slot(0)]);
            assert!(run.rows.is_empty());
            assert_err(&run.end, &TraverseError::WriteTooLarge(reason));
            assert!(write.is_poisoned());
            write.rollback();
        }
    }

    #[test]
    fn an_emitted_row_stays_charged_until_the_next_pull() {
        let (_authority, owned) = fresh("delete-emitted", WriteLimits::default());
        let s = seed(owned.handle());
        let write = owned.handle().begin_write().expect("write");
        let gov = gov();
        let profile = CollectProfile::new(2);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let held = || gov.in_use_by(MemoryOwner::EagerFrontier);
        let big = EvalCell::List(vec![EvalCell::Value(Value::Int(1)); 1000]);
        let rows = vec![
            vec![EvalCell::NodeRef(s.i), big.clone()],
            vec![EvalCell::NodeRef(s.j), big],
        ];
        let (input, _) = probe(rows, Trip::Never);
        let mut op = Delete::new(OP, input, false, vec![slot(0)], &write);
        let mut frame = Frame::new(WIDTH, 0);

        assert!(op.next(&mut frame, &ctx).expect("first"));
        let row = frame.measured_bytes().expect("measure");
        assert_eq!(held(), 2 * row, "the emitted row is still charged");
        assert!(op.next(&mut frame, &ctx).expect("second"));
        assert_eq!(held(), row, "the first row left at this pull");

        assert!(!op.next(&mut frame, &ctx).expect("end"));
        assert_eq!(gov.in_use(), 0);
        assert!((0..WIDTH).all(|s| matches!(frame.get(s), EvalCell::Empty)));
        frame.set_slot(0, EvalCell::NodeRef(s.a));
        for _ in 0..2 {
            assert!(!op.next(&mut frame, &ctx).expect("past the end"));
            assert!(matches!(frame.get(0), EvalCell::NodeRef(id) if *id == s.a));
        }
        drop(op);
        write.rollback();
    }

    #[test]
    fn the_frame_is_cleared_when_the_drain_ends_the_input() {
        let (_authority, owned) = fresh("delete-drain-clear", WriteLimits::default());
        let s = seed(owned.handle());
        let write = owned.handle().begin_write().expect("write");
        let gov = gov();
        let profile = CollectProfile::new(2);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let big = EvalCell::List(vec![EvalCell::Value(Value::Int(1)); 1000]);
        let (input, _) = probe(vec![vec![EvalCell::NodeRef(s.a), big]], Trip::Never);
        let mut op = Delete::new(OP, input, false, vec![slot(0)], &write);
        let mut frame = Frame::new(WIDTH, 0);
        // `a` has relationships, so the deletion fails before any row is replayed: the frame shows
        // what the drain left in it.
        assert_err(
            &op.next(&mut frame, &ctx),
            &TraverseError::NodeHasEdges(s.a),
        );
        assert!((0..WIDTH).all(|i| matches!(frame.get(i), EvalCell::Empty)));
        drop(op);
        write.rollback();
    }

    /// A recording `Delete` looks up each relationship its rows name before and after deleting, and
    /// checks control before each lookup.
    #[test]
    fn each_lookup_of_a_recording_delete_checks_control() {
        // Cancels during the first lookup before the deletion, then during the first one after it.
        for trip in [1, 3] {
            let (_authority, owned) = fresh("delete-record-cancel", WriteLimits::default());
            let db = owned.handle();
            let s = seed(db);
            let write = db.begin_write().expect("write");
            let gov = MemoryGovernor::new(1 << 30);
            let token = CancellationToken::new();
            let profile = CollectProfile::new(2);
            let ctx = ExecCtx::new(&profile, &gov, Caps::default()).with_cancel(token.clone());
            let named = EvalCell::List(vec![EvalCell::EdgeRef(s.r1), EvalCell::EdgeRef(s.r2)]);
            let (input, _) = probe(vec![vec![EvalCell::NodeRef(s.i), named]], Trip::Never);
            let mut op = Delete::new(OP, input, true, vec![slot(0)], &write);
            let lookups = Rc::new(Cell::new(0));
            let counted = lookups.clone();
            op.gone = Some(Box::new(move |_| {
                counted.set(counted.get() + 1);
                if counted.get() == trip {
                    token.cancel();
                }
                Ok(false)
            }));
            let end = op.next(&mut Frame::new(WIDTH, 0), &ctx);
            assert_err(&end, &TraverseError::Cancelled);
            assert_eq!(lookups.get(), trip, "no lookup after the cancel");
            let deleted = write.mutation_progress().0 > 0;
            assert_eq!(deleted, trip == 3, "the cancel after the deletion");
        }
    }
}
