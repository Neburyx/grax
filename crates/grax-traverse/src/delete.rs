//! `DELETE` and `DETACH DELETE`: a write barrier of its own. The consumer puts no `Eager` on either
//! side (`execute.rs:4192-4226`), so this operator drains its whole input and drops it before the
//! first deletion, deletes every target of the statement (edges first), then replays the rows.

use std::collections::{HashSet, VecDeque};
use std::hash::Hash;
use std::mem::size_of;

use grax_core::{EdgeId, MemoryOwner, NodeId, Reservation, Value};
use grax_storage::{StorageError, WriteTxn};

use crate::cell::EvalCell;
use crate::error::{map_write_error, TraverseError};
use crate::exec::{ExecCtx, OpId, Operator};
use crate::frame::{Frame, FrameSnapshot};
use crate::pipe::ProjectFn;
use crate::profile::ProfileSink;

/// Drains its input, evaluating every item of every row into one statement-wide set of edges and
/// one of nodes, each in first-seen order and holding an id once; then deletes every edge before any
/// node, so `DELETE a, r, b` and a node matched on several rows with different edges succeed; then
/// replays the buffered rows. Buffered rows and ids are charged to `EagerFrontier`.
///
/// A node that still has relationships, without `detach`, is [`TraverseError::NodeHasEdges`];
/// every other storage error goes through [`map_write_error`]. After an error whatever was already
/// deleted stays staged, and the caller must not commit.
///
/// After an error, or at the end of the replay, every later `next` is `Ok(false)` without a pull.
pub struct Delete<'t, P> {
    id: OpId,
    input: Option<Box<dyn Operator<P> + 't>>,
    detach: bool,
    items: Vec<ProjectFn<'t>>,
    write: &'t WriteTxn<'t>,
    buffered: VecDeque<(FrameSnapshot, usize)>,
    reservation: Option<Reservation>,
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
            buffered: VecDeque::new(),
            reservation: None,
        }
    }

    fn apply(&self, targets: &Targets) -> Result<(), TraverseError> {
        for &edge in &targets.edges {
            self.write.delete_edge(edge).map_err(delete_error)?;
        }
        for &node in &targets.nodes {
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
/// dropped after the deletions.
struct Targets {
    edges: Vec<EdgeId>,
    nodes: Vec<NodeId>,
    seen_edges: HashSet<EdgeId>,
    seen_nodes: HashSet<NodeId>,
    reservation: Reservation,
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
    /// The cap is checked before the row's items are evaluated or the row is measured, reserved or
    /// cloned. `input` is owned here, so it is dropped (its cursors released) when the drain
    /// returns, on success and on every error, before any deletion.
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
        while input.next(frame, ctx)? {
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
        self.reservation = Some(reservation);
        Ok(targets)
    }

    fn step(&mut self, frame: &mut Frame, ctx: &ExecCtx<'_, P>) -> Result<bool, TraverseError> {
        if let Some(input) = self.input.take() {
            let targets = self.drain(input, frame, ctx)?;
            self.apply(&targets)?;
        }
        let Some((snapshot, bytes)) = self.buffered.pop_front() else {
            return Ok(false);
        };
        frame.restore(snapshot);
        if let Some(reservation) = self.reservation.as_mut() {
            reservation.shrink(bytes);
        }
        Ok(true)
    }
}

impl<P: ProfileSink> Operator<P> for Delete<'_, P> {
    fn next(&mut self, frame: &mut Frame, ctx: &ExecCtx<'_, P>) -> Result<bool, TraverseError> {
        let step = self.step(frame, ctx);
        match step {
            Ok(true) => ctx.profile().record_row(self.id),
            Ok(false) => {}
            Err(_) => {
                self.buffered.clear();
                self.reservation = None;
            }
        }
        step
    }
}

#[cfg(test)]
mod tests {
    use std::cell::{Cell, RefCell};
    use std::mem::size_of;
    use std::rc::Rc;

    use grax_core::{EdgeId, MemoryGovernor, MemoryOwner, NodeId, PropMap, RelTypeId, Value};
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

    /// Drives a plain `Delete` to its terminal under `gov`. Checks the fuse, attribution, and that
    /// nothing stays charged at the terminal.
    fn delete_over<'t>(
        write: &'t WriteTxn<'t>,
        gov: &MemoryGovernor,
        (input, seen): Input<'t>,
        items: Vec<ProjectFn<'t>>,
    ) -> Run {
        let profile = CollectProfile::new(2);
        let ctx = ExecCtx::new(&profile, gov, Caps::default());
        let mut op = Delete::new(OP, input, false, items, write);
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
            run.frontier.push(gov.in_use_by(MemoryOwner::EagerFrontier));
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
            [m, 0],
            "ids released once deleted; each row's bytes at its replay"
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
}
