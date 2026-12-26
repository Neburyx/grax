//! Correlated seek application: for each driving row, re-seek an anchor with a caller-supplied
//! closure, and freeze the whole product before the first row is yielded.
//!
//! The freeze is what lets a write clause run directly above `ApplySeek` with no `Eager` between
//! them: when the first row is yielded no input cursor and no seek iterator is live.

use std::collections::VecDeque;
use std::mem::size_of;

use grax_core::{MemoryOwner, NodeId, Reservation, ResourceLimit};

use crate::cell::EvalCell;
use crate::error::TraverseError;
use crate::exec::{ExecCtx, OpId, Operator};
use crate::frame::{Frame, FrameSnapshot};
use crate::pipe::Predicate;
use crate::profile::ProfileSink;

/// Re-seeks the applied anchor for one driving row: the candidate node ids, in the order they are
/// to be paired. No `Send` bound: the closure and its iterator borrow the statement's read view.
pub type AppliedSeekFn<'t, P> = Box<
    dyn Fn(
            &Frame,
            &ExecCtx<'_, P>,
        )
            -> Result<Box<dyn Iterator<Item = Result<NodeId, TraverseError>> + 't>, TraverseError>
        + 't,
>;

/// One buffered pair: its frame and the bytes charged for it.
type Entry = (FrameSnapshot, usize);

/// Pairs every driving row with every candidate its seek returns, as the cross product in driving
/// order then candidate order. Duplicates are kept, and so is a candidate equal to a driving node.
///
/// The whole input is drained on the first `next`. Per driving row the seek closure is called once,
/// with the frame as the input left it; each candidate is bound into `to_slot` as a node, and the
/// pair is kept when the residual (if any) holds. The row's iterator is exhausted and dropped
/// before the next input pull, and the input is dropped after its end, so no row is yielded while
/// an input cursor or a seek iterator is live. Each emitted row replays its own buffered frame
/// (slots, trail and scope base).
///
/// The frontier is charged to `MemoryOwner::EagerFrontier` before it grows: each kept pair passes
/// the `max_rows` cap (`Cap("max_rows")`, the exact cap admitted), is measured, has its bytes and
/// any buffer growth charged, and only then is allocated and snapshotted. Buffer growth is charged
/// at twice the added capacity, so allocator rounding is covered. Each row's bytes are released at
/// the pull after the one that emits it; the rest at the pull that finds the buffer exhausted, which
/// clears the frame's slots first. Any error releases the input, every
/// iterator and the charge, and every later `next` returns `Ok(false)`.
///
/// Cancel and the deadline are checked before every input pull and every candidate pull, not while
/// rows are emitted.
pub struct ApplySeek<'t, P> {
    id: OpId,
    input: Option<Box<dyn Operator<P> + 't>>,
    to_slot: usize,
    seek: AppliedSeekFn<'t, P>,
    residual: Option<Predicate<'t>>,
    buffered: VecDeque<Entry>,
    reservation: Option<Reservation>,
    /// The bytes still charged for the row in the frame.
    emitted: usize,
}

impl<'t, P> ApplySeek<'t, P> {
    /// Applies `seek` to each of `input`'s rows, binding each candidate into `to_slot`.
    pub fn new(
        id: OpId,
        input: Box<dyn Operator<P> + 't>,
        to_slot: usize,
        seek: AppliedSeekFn<'t, P>,
        residual: Option<Predicate<'t>>,
    ) -> Self {
        Self {
            id,
            input: Some(input),
            to_slot,
            seek,
            residual,
            buffered: VecDeque::new(),
            reservation: None,
            emitted: 0,
        }
    }
}

impl<P: ProfileSink> ApplySeek<'_, P> {
    /// The input is taken first and each iterator is local to its row, so both are dropped on
    /// success and on every error alike; the buffer and the charge are kept only on success.
    fn drain(&mut self, frame: &mut Frame, ctx: &ExecCtx<'_, P>) -> Result<(), TraverseError> {
        let Some(mut input) = self.input.take() else {
            return Ok(());
        };
        let mut reservation = ctx.governor.try_reserve(MemoryOwner::EagerFrontier, 0)?;
        let mut buffered = Vec::new();
        loop {
            ctx.check_control()?;
            if !input.next(frame, ctx)? {
                break;
            }
            let mut candidates = (self.seek)(frame, ctx)?;
            loop {
                ctx.check_control()?;
                let Some(candidate) = candidates.next() else {
                    break;
                };
                let id = candidate?;
                ctx.profile().record_work(self.id, 1);
                frame.set_slot(self.to_slot, EvalCell::NodeRef(id));
                if let Some(keep) = &self.residual {
                    if !keep(frame)? {
                        continue;
                    }
                }
                admit(&mut buffered, &mut reservation, frame, ctx)?;
            }
        }
        self.buffered = buffered.into();
        self.reservation = Some(reservation);
        Ok(())
    }
}

/// Buffers `frame` as one kept pair, in stage order: the row cap, the measure (which refuses deep
/// frames), the charge for any buffer growth and then for the row, and only then the allocation
/// and the snapshot. A refused charge leaves the buffer, its capacity and `reservation` unchanged.
/// A failed allocation returns with `reservation` still holding the charge and the row's bytes; the
/// caller's drain-local reservation releases both when it drops on that return.
fn admit<P>(
    buffered: &mut Vec<Entry>,
    reservation: &mut Reservation,
    frame: &Frame,
    ctx: &ExecCtx<'_, P>,
) -> Result<(), TraverseError> {
    if buffered.len() as u64 >= ctx.caps().max_rows {
        return Err(TraverseError::Cap("max_rows"));
    }
    let bytes = frame.measured_bytes()?;
    let additional = if buffered.len() == buffered.capacity() {
        buffered.capacity().max(4)
    } else {
        0
    };
    let charge = growth_charge(additional);
    reservation.try_grow(charge)?;
    if let Err(limit) = reservation.try_grow(bytes) {
        reservation.shrink(charge);
        return Err(limit.into());
    }
    buffered.try_reserve_exact(additional).map_err(|_| {
        TraverseError::Resource(ResourceLimit {
            owner: MemoryOwner::EagerFrontier,
            requested: charge,
            in_use: ctx.governor.in_use(),
            cap: ctx.governor.cap(),
        })
    })?;
    buffered.push((frame.snapshot(), bytes));
    Ok(())
}

/// Twice the added capacity: an upper bound covering the allocator's rounding of the explicit
/// `try_reserve_exact` and the per-entry slot. `push` never grows: `admit` reserves first.
fn growth_charge(additional: usize) -> usize {
    additional
        .saturating_mul(2)
        .saturating_mul(size_of::<Entry>())
}

impl<P: ProfileSink> Operator<P> for ApplySeek<'_, P> {
    fn next(&mut self, frame: &mut Frame, ctx: &ExecCtx<'_, P>) -> Result<bool, TraverseError> {
        self.drain(frame, ctx)?;
        let Some((snapshot, bytes)) = self.buffered.pop_front() else {
            if self.reservation.is_some() {
                frame.clear_slots();
                self.reservation = None;
            }
            return Ok(false);
        };
        if let Some(reservation) = self.reservation.as_mut() {
            reservation.shrink(self.emitted);
        }
        frame.restore(snapshot);
        self.emitted = bytes;
        ctx.profile().record_row(self.id);
        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    use std::cell::{Cell, RefCell};
    use std::collections::{HashMap, VecDeque};
    use std::mem::size_of;
    use std::panic::{catch_unwind, AssertUnwindSafe};
    use std::rc::Rc;

    use grax_core::{CancellationToken, EdgeId, MemoryGovernor, MemoryOwner, NodeId, Value};
    use grax_storage::SnapshotRead;

    use super::{admit, AppliedSeekFn, ApplySeek, Entry};
    use crate::cell::EvalCell;
    use crate::cursor::{self, live_cursors};
    use crate::error::TraverseError;
    use crate::exec::{Caps, ExecCtx, OpId, Operator};
    use crate::frame::{Frame, TrailEdge};
    use crate::pipe::Predicate;
    use crate::profile::{CollectProfile, ProfileSink};
    use crate::scan::AllNodesScan;
    use crate::test_ops::{
        assert_err, assert_fused, assert_panicked_with, governed, over_nodes, refused_by, stopped,
        Probe, Probed, Trip, BASE,
    };

    const SRC: OpId = OpId(0);
    const APPLY: OpId = OpId(1);

    #[derive(Debug, PartialEq)]
    enum Event {
        Pulled(u64),
        Ended,
        InputDropped,
        Seek(u64),
        Candidate(u64),
        Exhausted,
        IterDropped,
        Yielded,
    }
    use Event::*;

    type Log = Rc<RefCell<Vec<Event>>>;

    /// Driving row `k` (0-based) binds `NodeRef(id)` in slot 0, pushes `EdgeId(id)` onto the trail
    /// and sets the scope base to `k`; pulls, the end and the drop are logged.
    struct Driver {
        ids: VecDeque<u64>,
        k: usize,
        log: Log,
    }

    impl<P: ProfileSink> Operator<P> for Driver {
        fn next(
            &mut self,
            frame: &mut Frame,
            _ctx: &ExecCtx<'_, P>,
        ) -> Result<bool, TraverseError> {
            let Some(id) = self.ids.pop_front() else {
                self.log.borrow_mut().push(Ended);
                return Ok(false);
            };
            self.log.borrow_mut().push(Pulled(id));
            frame.set_slot(0, EvalCell::NodeRef(NodeId(id)));
            frame.push_edge(EdgeId(id), 0);
            frame.set_scope_base(self.k);
            self.k += 1;
            Ok(true)
        }
    }

    impl Drop for Driver {
        fn drop(&mut self) {
            self.log.borrow_mut().push(InputDropped);
        }
    }

    /// One driving row's candidates, each pull, the exhaustion and the drop logged.
    struct Cands {
        ids: VecDeque<u64>,
        log: Log,
    }

    impl Iterator for Cands {
        type Item = Result<NodeId, TraverseError>;

        fn next(&mut self) -> Option<Self::Item> {
            let Some(id) = self.ids.pop_front() else {
                self.log.borrow_mut().push(Exhausted);
                return None;
            };
            self.log.borrow_mut().push(Candidate(id));
            Some(Ok(NodeId(id)))
        }
    }

    impl Drop for Cands {
        fn drop(&mut self) {
            self.log.borrow_mut().push(IterDropped);
        }
    }

    /// An `ApplySeek` binding slot 1 over `Driver(driving)`, seeking `table[driving id]`.
    fn apply_over(
        driving: &[u64],
        table: &[(u64, &[u64])],
        residual: Option<Predicate<'static>>,
        log: &Log,
    ) -> ApplySeek<'static, CollectProfile> {
        let table: HashMap<u64, Vec<u64>> = table.iter().map(|(k, v)| (*k, v.to_vec())).collect();
        let seek_log = Rc::clone(log);
        let seek: AppliedSeekFn<'static, CollectProfile> = Box::new(move |frame, _ctx| {
            let NodeId(id) = frame.node_at(0)?;
            seek_log.borrow_mut().push(Seek(id));
            let ids = table.get(&id).cloned().unwrap_or_default().into();
            let log = Rc::clone(&seek_log);
            Ok(Box::new(Cands { ids, log }) as Box<dyn Iterator<Item = _>>)
        });
        let input = Driver {
            ids: driving.iter().copied().collect(),
            k: 0,
            log: Rc::clone(log),
        };
        ApplySeek::new(APPLY, Box::new(input), 1, seek, residual)
    }

    /// Each emitted row: driving id, applied id, trail and scope base; `Yielded` is logged per row.
    fn drive(
        op: &mut dyn Operator<CollectProfile>,
        ctx: &ExecCtx<'_, CollectProfile>,
        log: &Log,
    ) -> Vec<(u64, u64, Vec<EdgeId>, usize)> {
        let mut frame = Frame::new(2, 4);
        let mut rows = Vec::new();
        while op.next(&mut frame, ctx).expect("row") {
            log.borrow_mut().push(Yielded);
            let node = |slot| frame.node_at(slot).expect("node").0;
            rows.push((node(0), node(1), frame.trail().to_vec(), frame.scope_base()));
        }
        rows
    }

    fn pairs(rows: &[(u64, u64, Vec<EdgeId>, usize)]) -> Vec<(u64, u64)> {
        rows.iter().map(|(d, a, _, _)| (*d, *a)).collect()
    }

    #[test]
    fn the_whole_frontier_is_frozen_before_the_first_row() {
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(2);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let log = Log::default();
        let not_nine: Predicate<'static> = Box::new(|frame| Ok(frame.node_at(1)? != NodeId(9)));
        let table: [(u64, &[u64]); 2] = [(1, &[5, 1]), (3, &[7, 7, 3, 9])];
        let mut op = apply_over(&[1, 2, 3], &table, Some(not_nine), &log);
        let rows = drive(&mut op, &ctx, &log);
        let expected = vec![
            Pulled(1),
            Seek(1),
            Candidate(5),
            Candidate(1),
            Exhausted,
            IterDropped,
            Pulled(2),
            Seek(2),
            Exhausted,
            IterDropped,
            Pulled(3),
            Seek(3),
            Candidate(7),
            Candidate(7),
            Candidate(3),
            Candidate(9),
            Exhausted,
            IterDropped,
            Ended,
            InputDropped,
            Yielded,
            Yielded,
            Yielded,
            Yielded,
            Yielded,
        ];
        assert_eq!(*log.borrow(), expected);
        assert_eq!(pairs(&rows), [(1, 5), (1, 1), (3, 7), (3, 7), (3, 3)]);
        assert_eq!(profile.rows_for(APPLY), 5);
        assert_eq!(
            profile.work_for(APPLY),
            6,
            "the rejected candidate is work too"
        );
        assert_eq!(gov.in_use(), 0);
        let mut frame = Frame::new(2, 4);
        assert!(!op.next(&mut frame, &ctx).expect("end"));
        assert_eq!(
            log.borrow().len(),
            expected.len(),
            "nothing pulled or sought again"
        );
    }

    #[test]
    fn each_row_replays_its_driving_frame() {
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(2);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let log = Log::default();
        let table: [(u64, &[u64]); 2] = [(1, &[5, 6]), (2, &[7])];
        let mut op = apply_over(&[1, 2], &table, None, &log);
        let rows = drive(&mut op, &ctx, &log);
        let (e1, e2) = (EdgeId(1), EdgeId(2));
        assert_eq!(
            rows,
            [
                (1, 5, vec![e1], 0),
                (1, 6, vec![e1], 0),
                (2, 7, vec![e1, e2], 1)
            ]
        );
    }

    #[test]
    fn empty_inputs_and_empty_seeks_yield_nothing() {
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(2);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());

        let log = Log::default();
        let mut op = apply_over(&[], &[], None, &log);
        assert!(drive(&mut op, &ctx, &log).is_empty());
        assert_eq!(*log.borrow(), [Ended, InputDropped]);

        let log = Log::default();
        let mut op = apply_over(&[1, 2], &[], None, &log);
        assert!(drive(&mut op, &ctx, &log).is_empty());
        let expected = [
            Pulled(1),
            Seek(1),
            Exhausted,
            IterDropped,
            Pulled(2),
            Seek(2),
            Exhausted,
            IterDropped,
            Ended,
            InputDropped,
        ];
        assert_eq!(*log.borrow(), expected);
        assert_eq!(profile.rows_for(APPLY), 0);
        assert_eq!(gov.in_use(), 0);
    }

    #[test]
    fn no_cursor_is_live_at_the_first_row() {
        over_nodes("applyseek-counter", 3, |view: &SnapshotRead| {
            let gov = MemoryGovernor::new(1 << 20);
            let profile = CollectProfile::new(2);
            let ctx = ExecCtx::new(&profile, &gov, Caps::default());
            let samples = Rc::new(RefCell::new(Vec::new()));
            let seen = Rc::clone(&samples);
            let seek: AppliedSeekFn<'_, CollectProfile> = Box::new(move |_frame, ctx| {
                let cursor = cursor::all_nodes(view, Some(ctx.governor))?;
                seen.borrow_mut().push(live_cursors());
                let iter = cursor.map(|r| r.map(NodeId).map_err(TraverseError::from));
                Ok(Box::new(iter) as Box<dyn Iterator<Item = _>>)
            });
            let scan = AllNodesScan::new(SRC, view, 0);
            let mut op = ApplySeek::new(APPLY, Box::new(scan), 1, seek, None);
            let mut frame = Frame::new(2, 0);
            let pre = live_cursors();
            assert!(op.next(&mut frame, &ctx).expect("first row"));
            assert_eq!(live_cursors(), pre, "nothing is live at the first row");
            assert_eq!(*samples.borrow(), [pre + 2; 3], "scan and seek were live");
            let mut rows = 1;
            while op.next(&mut frame, &ctx).expect("row") {
                rows += 1;
            }
            assert_eq!(rows, 9);
            assert_eq!(live_cursors(), pre);
        });
    }

    #[test]
    fn the_frontier_charge_is_exact_and_released() {
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(2);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let log = Log::default();
        let table: [(u64, &[u64]); 3] = [(1, &[4, 5, 6]), (2, &[4, 5, 6]), (3, &[4, 5, 6])];
        let mut op = apply_over(&[1, 2, 3], &table, None, &log);
        // Row `r` (0-based) was driven by driving row `r / 3`, whose trail holds `r / 3 + 1` edges.
        let row_bytes = |r: usize| 2 * size_of::<EvalCell>() + (r / 3 + 1) * size_of::<TrailEdge>();
        // Growths 0 -> 4 -> 8 -> 16, each charged at twice the added capacity of 64-byte entries.
        assert_eq!(size_of::<Entry>(), 64, "D-5 pins the entry size");
        let capacity = 2 * (4 + 4 + 8) * 64;
        let mut frame = Frame::new(2, 4);
        let mut held: usize = capacity + (0..9).map(row_bytes).sum::<usize>();
        for r in 0..9 {
            assert!(op.next(&mut frame, &ctx).expect("row"));
            if r > 0 {
                held -= row_bytes(r - 1);
            }
            assert_eq!(
                gov.in_use_by(MemoryOwner::EagerFrontier),
                held,
                "after row {r}"
            );
        }
        assert!(!op.next(&mut frame, &ctx).expect("end"));
        assert_eq!(gov.in_use(), 0, "released once the buffer is exhausted");

        // A lone pair still meets the first growth, 0 -> 4 entries, not 0 -> 1.
        let mut op = apply_over(&[1], &[(1, &[4])], None, &log);
        assert!(op.next(&mut frame, &ctx).expect("row"));
        // The frame keeps the trail of the run above, so the row is measured rather than computed.
        let lone = frame.measured_bytes().expect("measure");
        assert_eq!(gov.in_use_by(MemoryOwner::EagerFrontier), 2 * 4 * 64 + lone);
        assert!(!op.next(&mut frame, &ctx).expect("end"));
        assert_eq!(gov.in_use(), 0);
    }

    /// What the scripted seek does on its closure call `k` or its candidate pull `j` (both 1-based,
    /// counted across driving rows).
    #[derive(Clone)]
    enum Act {
        Never,
        CallFails(usize),
        CallPanics(usize),
        ItemFails(usize),
        ItemPanics(usize),
        /// Cancels the token, then yields the candidate as usual.
        Cancel(usize, CancellationToken),
    }

    /// What the scripted seek saw: its calls, its candidate pulls, its pulls that found it exhausted
    /// and `in_use_by(EagerFrontier)` on entry to each pull that yields a candidate.
    #[derive(Default)]
    struct Sought {
        calls: Cell<usize>,
        pulls: Cell<usize>,
        exhausted: Cell<usize>,
        charged: RefCell<Vec<usize>>,
    }

    struct Scripted {
        ids: VecDeque<u64>,
        act: Act,
        gov: MemoryGovernor,
        seen: Rc<Sought>,
    }

    impl Iterator for Scripted {
        type Item = Result<NodeId, TraverseError>;

        fn next(&mut self) -> Option<Self::Item> {
            let Some(id) = self.ids.pop_front() else {
                self.seen.exhausted.set(self.seen.exhausted.get() + 1);
                return None;
            };
            let j = self.seen.pulls.get() + 1;
            self.seen.pulls.set(j);
            let held = self.gov.in_use_by(MemoryOwner::EagerFrontier);
            self.seen.charged.borrow_mut().push(held);
            match &self.act {
                Act::ItemFails(at) if *at == j => {
                    return Some(Err(TraverseError::Dangling("item")))
                }
                Act::ItemPanics(at) if *at == j => panic!("the candidate panics on pull {j}"),
                Act::Cancel(at, token) if *at == j => token.cancel(),
                _ => {}
            }
            Some(Ok(NodeId(id)))
        }
    }

    /// An `ApplySeek` binding slot 1 over a `Probe` of `rows`; every driving row is offered the
    /// candidates 4, 5 and 6 by a seek acting on `act`.
    fn probed(
        rows: Vec<Vec<EvalCell>>,
        trip: Trip,
        act: Act,
        residual: Option<Predicate<'static>>,
        gov: &MemoryGovernor,
    ) -> (ApplySeek<'static, CollectProfile>, Rc<Probed>, Rc<Sought>) {
        let (input, pulled) = Probe::new(rows, trip);
        let sought = Rc::new(Sought::default());
        let (seen, gov) = (Rc::clone(&sought), gov.clone());
        let seek: AppliedSeekFn<'static, CollectProfile> = Box::new(move |_frame, _ctx| {
            let k = seen.calls.get() + 1;
            seen.calls.set(k);
            match &act {
                Act::CallFails(at) if *at == k => return Err(TraverseError::Dangling("seek")),
                Act::CallPanics(at) if *at == k => panic!("the seek panics on call {k}"),
                _ => {}
            }
            let iter = Scripted {
                ids: VecDeque::from([4, 5, 6]),
                act: act.clone(),
                gov: gov.clone(),
                seen: Rc::clone(&seen),
            };
            Ok(Box::new(iter) as Box<dyn Iterator<Item = _>>)
        });
        let op = ApplySeek::new(APPLY, Box::new(input), 1, seek, residual);
        (op, pulled, sought)
    }

    /// Driving rows 1, 2 and 3 in slot 0; row `deep` also holds a 65-deep cell in slot 2.
    fn driving(deep: Option<u64>) -> Vec<Vec<EvalCell>> {
        let row = |d| {
            let mut row = vec![EvalCell::NodeRef(NodeId(d))];
            if deep == Some(d) {
                let cell = (0..65).fold(EvalCell::Value(Value::Int(1)), |c, _| {
                    EvalCell::List(vec![c])
                });
                row.extend([EvalCell::Empty, cell]);
            }
            row
        };
        (1..=3).map(row).collect()
    }

    /// A residual keeping every pair but failing (or panicking) at driving `d`, candidate `a`.
    fn trips_at(d: u64, a: u64, panics: bool) -> Predicate<'static> {
        Box::new(move |frame| {
            if (frame.node_at(0)?, frame.node_at(1)?) != (NodeId(d), NodeId(a)) {
                return Ok(true);
            }
            if panics {
                panic!("the residual panics");
            }
            Err(TraverseError::Dangling("residual"))
        })
    }

    /// Every remaining row, each driven into a fresh frame.
    fn count(op: &mut dyn Operator<CollectProfile>, ctx: &ExecCtx<'_, CollectProfile>) -> usize {
        let mut frame = Frame::new(3, 0);
        let mut rows = 0;
        while op.next(&mut frame, ctx).expect("row") {
            rows += 1;
        }
        rows
    }

    /// One kept pair: three slots of node refs or `Empty`, no trail.
    const R: usize = 3 * size_of::<EvalCell>();

    /// The capacity charge held with `pairs` buffered: growths 0 -> 4 -> 8 -> 16 of 64-byte entries,
    /// each charged at twice the added capacity.
    fn growth(pairs: usize) -> usize {
        let capacity = match pairs {
            0 => 0,
            1..=4 => 4,
            5..=8 => 8,
            _ => 16,
        };
        2 * capacity * 64
    }

    #[test]
    fn the_charge_is_exact_mid_drain_and_released() {
        let (gov, _held) = governed(1 << 20);
        let profile = CollectProfile::new(2);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let (mut op, _, sought) = probed(driving(None), Trip::Never, Act::Never, None, &gov);
        let mut frame = Frame::new(3, 0);
        assert!(op.next(&mut frame, &ctx).expect("first row"));
        let mid: Vec<usize> = (0..9).map(|j| growth(j) + j * R).collect();
        assert_eq!(
            *sought.charged.borrow(),
            mid,
            "charged as the frontier grows"
        );
        let mut held = growth(9) + 9 * R;
        for r in 2..=9 {
            assert_eq!(gov.in_use_by(MemoryOwner::EagerFrontier), held);
            assert_eq!(gov.in_use(), BASE + held, "all of it is the frontier's");
            assert!(op.next(&mut frame, &ctx).expect("row"), "row {r}");
            held -= R;
        }
        assert_eq!(
            held,
            growth(9) + R,
            "the capacity is held until the buffer is exhausted"
        );
        assert_eq!(gov.in_use_by(MemoryOwner::EagerFrontier), held);
        assert!(!op.next(&mut frame, &ctx).expect("end"));
        assert_eq!(gov.in_use(), BASE);
    }

    #[test]
    fn every_error_is_returned_unchanged_and_fuses() {
        use TraverseError::{Cap, Dangling};
        let cases = [
            (
                driving(None),
                Trip::Never,
                Act::CallFails(2),
                None,
                (2, 3),
                Dangling("seek"),
            ),
            (
                driving(None),
                Trip::Never,
                Act::ItemFails(5),
                None,
                (2, 4), // the `Err` item is not work
                Dangling("item"),
            ),
            (
                driving(None),
                Trip::Never,
                Act::Never,
                Some(trips_at(2, 5, false)),
                (2, 5),
                Dangling("residual"),
            ),
            (
                driving(None),
                Trip::Fail(3),
                Act::Never,
                None,
                (3, 6),
                Dangling("test"),
            ),
            (
                driving(Some(2)),
                Trip::Never,
                Act::Never,
                None,
                (2, 4),
                Cap("max_result_nesting_depth"),
            ),
        ];
        for (rows, trip, act, residual, (pulls, work), want) in cases {
            let (gov, _held) = governed(1 << 20);
            let profile = CollectProfile::new(2);
            let ctx = ExecCtx::new(&profile, &gov, Caps::default());
            let (mut op, pulled, sought) = probed(rows, trip, act, residual, &gov);
            let mut frame = Frame::new(3, 0);
            assert_err(&op.next(&mut frame, &ctx), &want);
            let seen = (pulled.pulls.get(), profile.work_for(APPLY));
            assert_eq!(seen, (pulls, work), "{want:?}");
            assert_eq!(profile.rows_for(APPLY), 0);
            let calls = sought.calls.get();
            assert_fused(&mut op, &mut frame, &ctx, &pulled);
            assert_eq!(sought.calls.get(), calls, "not sought again");
        }
    }

    #[test]
    fn a_refusal_is_an_eager_frontier_resource_error() {
        // The first growth; the first row's bytes after it; the second growth, at the fifth pair.
        let cases = [
            (BASE + 511, 1, 512),
            (BASE + 512 + R - 1, 1, R),
            (BASE + 1024 + 4 * R - 1, 2, 512),
        ];
        for (cap, pulls, requested) in cases {
            let (gov, _held) = governed(cap);
            let profile = CollectProfile::new(2);
            let ctx = ExecCtx::new(&profile, &gov, Caps::default());
            let (mut op, pulled, _) = probed(driving(None), Trip::Never, Act::Never, None, &gov);
            let mut frame = Frame::new(3, 0);
            let want = refused_by(MemoryOwner::EagerFrontier, requested, cap);
            assert_err(&op.next(&mut frame, &ctx), &want);
            assert_eq!(pulled.pulls.get(), pulls, "{want:?}");
            assert_fused(&mut op, &mut frame, &ctx, &pulled);
        }
        let (gov, _held) = governed(BASE + growth(9) + 9 * R);
        let profile = CollectProfile::new(2);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let (mut op, _, _) = probed(driving(None), Trip::Never, Act::Never, None, &gov);
        assert_eq!(count(&mut op, &ctx), 9, "the whole frontier fits exactly");
    }

    #[test]
    fn a_refused_charge_mutates_nothing() {
        let profile = CollectProfile::new(2);
        let mut frame = Frame::new(3, 0);
        frame.set_slot(0, EvalCell::NodeRef(NodeId(1)));
        // Refused at the capacity charge, then at the row's bytes after the capacity was charged.
        for (cap, requested) in [(511, 512), (512 + R - 1, R)] {
            let gov = MemoryGovernor::new(cap);
            let ctx = ExecCtx::new(&profile, &gov, Caps::default());
            let mut reservation = gov.try_reserve(MemoryOwner::EagerFrontier, 0).expect("0");
            let mut buffered: Vec<Entry> = Vec::new();
            let got = admit(&mut buffered, &mut reservation, &frame, &ctx);
            assert_err(
                &got,
                &refused_by(MemoryOwner::EagerFrontier, requested, cap),
            );
            let state = (buffered.len(), buffered.capacity(), reservation.bytes());
            assert_eq!(state, (0, 0, 0), "nothing pushed, allocated or held");
        }
        let gov = MemoryGovernor::new(512 + R);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let mut reservation = gov.try_reserve(MemoryOwner::EagerFrontier, 0).expect("0");
        let mut buffered: Vec<Entry> = Vec::new();
        admit(&mut buffered, &mut reservation, &frame, &ctx).expect("admitted");
        let state = (buffered.len(), buffered.capacity(), reservation.bytes());
        assert_eq!(state, (1, 4, 512 + R));

        // The row cap and the measure both come before the first charge (512, refused here).
        let mut deep = Frame::new(3, 0);
        for (slot, cell) in driving(Some(1)).swap_remove(0).into_iter().enumerate() {
            deep.set_slot(slot, cell);
        }
        let none = Caps {
            max_rows: 0,
            ..Caps::default()
        };
        let cases = [
            (
                &deep,
                Caps::default(),
                TraverseError::Cap("max_result_nesting_depth"),
            ),
            (&frame, none, TraverseError::Cap("max_rows")),
        ];
        for (row, caps, want) in cases {
            let gov = MemoryGovernor::new(511);
            let ctx = ExecCtx::new(&profile, &gov, caps);
            let mut reservation = gov.try_reserve(MemoryOwner::EagerFrontier, 0).expect("0");
            let mut buffered: Vec<Entry> = Vec::new();
            assert_err(&admit(&mut buffered, &mut reservation, row, &ctx), &want);
            let state = (buffered.len(), buffered.capacity(), reservation.bytes());
            assert_eq!(state, (0, 0, 0), "{want:?}");
        }
    }

    #[test]
    fn control_is_checked_before_every_pull() {
        let (gov, _held) = governed(1 << 20);
        let profile = CollectProfile::new(2);
        let mut frame = Frame::new(3, 0);
        for (ctx, want) in stopped(&profile, &gov) {
            let (mut op, pulled, sought) =
                probed(driving(None), Trip::Never, Act::Never, None, &gov);
            assert_err(&op.next(&mut frame, &ctx), &want);
            let seen = (pulled.pulls.get(), sought.calls.get());
            assert_eq!(seen, (0, 0), "neither pulled nor sought: {want:?}");
            assert_fused(&mut op, &mut frame, &ctx, &pulled);
        }

        // Cancelled by the input's second pull: row 2 is sought, but none of its candidates pulled.
        let token = CancellationToken::new();
        let ctx = ExecCtx::new(&profile, &gov, Caps::default()).with_cancel(token.clone());
        let trip = Trip::Cancel(2, token);
        let (mut op, pulled, sought) = probed(driving(None), trip, Act::Never, None, &gov);
        assert_err(&op.next(&mut frame, &ctx), &TraverseError::Cancelled);
        let seen = (pulled.pulls.get(), sought.calls.get(), sought.pulls.get());
        assert_eq!(seen, (2, 2, 3));
        assert_fused(&mut op, &mut frame, &ctx, &pulled);

        // Cancelled by the last candidate of row 1: seen before the pull that would find the
        // iterator exhausted.
        let profile = CollectProfile::new(2);
        let token = CancellationToken::new();
        let ctx = ExecCtx::new(&profile, &gov, Caps::default()).with_cancel(token.clone());
        let act = Act::Cancel(3, token);
        let (mut op, pulled, sought) = probed(driving(None), Trip::Never, act, None, &gov);
        assert_err(&op.next(&mut frame, &ctx), &TraverseError::Cancelled);
        let seen = (
            pulled.pulls.get(),
            sought.pulls.get(),
            sought.exhausted.get(),
            profile.work_for(APPLY),
        );
        assert_eq!(seen, (1, 3, 0, 3));
        assert_fused(&mut op, &mut frame, &ctx, &pulled);

        // Not checked while emitting.
        let token = CancellationToken::new();
        let ctx = ExecCtx::new(&profile, &gov, Caps::default()).with_cancel(token.clone());
        let (mut op, _, _) = probed(driving(None), Trip::Never, Act::Never, None, &gov);
        assert!(op.next(&mut frame, &ctx).expect("first row"));
        token.cancel();
        assert_eq!(count(&mut op, &ctx), 8);
        assert_eq!(gov.in_use(), BASE);
    }

    #[test]
    fn the_row_cap_admits_exactly_max_rows() {
        let caps = |max_rows| Caps {
            max_rows,
            ..Caps::default()
        };
        let (gov, _held) = governed(1 << 20);
        let profile = CollectProfile::new(2);
        let ctx = ExecCtx::new(&profile, &gov, caps(9));
        let (mut op, _, _) = probed(driving(None), Trip::Never, Act::Never, None, &gov);
        assert_eq!(count(&mut op, &ctx), 9, "the exact cap is admitted");

        // The seventh pair is refused before it is measured: its frame is too deep.
        let (gov, _held) = governed(BASE + growth(6) + 6 * R);
        let ctx = ExecCtx::new(&profile, &gov, caps(6));
        let (mut op, pulled, _) = probed(driving(Some(3)), Trip::Never, Act::Never, None, &gov);
        let mut frame = Frame::new(3, 0);
        assert_err(&op.next(&mut frame, &ctx), &TraverseError::Cap("max_rows"));
        assert_fused(&mut op, &mut frame, &ctx, &pulled);
        drop(op);

        // Rejected pairs do not count, and the capped run left nothing behind.
        let not_six: Predicate<'static> = Box::new(|frame| Ok(frame.node_at(1)? != NodeId(6)));
        let (mut op, _, _) = probed(driving(None), Trip::Never, Act::Never, Some(not_six), &gov);
        let mut frame = Frame::new(3, 0);
        assert!(op.next(&mut frame, &ctx).expect("first row"));
        let fresh = growth(6) + 6 * R;
        assert_eq!(gov.in_use_by(MemoryOwner::EagerFrontier), fresh);
        assert_eq!(count(&mut op, &ctx), 5);
        assert_eq!(gov.in_use(), BASE);
    }

    #[test]
    fn the_residual_sees_the_binding_and_only_kept_pairs_are_charged() {
        let (gov, _held) = governed(1 << 20);
        let profile = CollectProfile::new(2);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let saw = Rc::new(RefCell::new(Vec::new()));
        let seen = Rc::clone(&saw);
        let fives: Predicate<'static> = Box::new(move |frame| {
            let pair = (frame.node_at(0)?.0, frame.node_at(1)?.0);
            seen.borrow_mut().push(pair);
            Ok(pair.1 == 5)
        });
        let (mut op, _, _) = probed(driving(None), Trip::Never, Act::Never, Some(fives), &gov);
        let mut frame = Frame::new(3, 0);
        assert!(op.next(&mut frame, &ctx).expect("first row"));
        let all: Vec<(u64, u64)> = (1..=3).flat_map(|d| [(d, 4), (d, 5), (d, 6)]).collect();
        assert_eq!(
            *saw.borrow(),
            all,
            "each pair, the driving row and the candidate bound"
        );
        let kept = growth(3) + 3 * R;
        assert_eq!(gov.in_use_by(MemoryOwner::EagerFrontier), kept);
        assert_eq!(count(&mut op, &ctx), 2);
        assert_eq!((profile.rows_for(APPLY), profile.work_for(APPLY)), (3, 9));
    }

    #[test]
    fn an_unwind_or_a_drop_releases_the_charge() {
        let (gov, _held) = governed(1 << 20);
        let profile = CollectProfile::new(2);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let mut frame = Frame::new(3, 0);
        let cases = [
            (Act::CallPanics(2), None, "the seek panics on call 2"),
            (Act::ItemPanics(5), None, "the candidate panics on pull 5"),
            (
                Act::Never,
                Some(trips_at(2, 5, true)),
                "the residual panics",
            ),
        ];
        for (act, residual, message) in cases {
            let (mut op, _, sought) = probed(driving(None), Trip::Never, act, residual, &gov);
            let unwound = catch_unwind(AssertUnwindSafe(|| op.next(&mut frame, &ctx)));
            assert_panicked_with(unwound, message);
            assert!(
                sought.charged.borrow()[2] > 0,
                "pairs were held when it unwound"
            );
            assert_eq!(gov.in_use(), BASE, "released by the unwind");
            drop(op);
            assert_eq!(gov.in_use(), BASE);
        }
        let (mut op, _, _) = probed(driving(None), Trip::Never, Act::Never, None, &gov);
        assert!(op.next(&mut frame, &ctx).expect("first row"));
        assert!(gov.in_use() > BASE, "eight rows are still held");
        drop(op);
        assert_eq!(gov.in_use(), BASE, "released on a drop mid-emission");
    }

    #[test]
    fn an_emitted_row_stays_charged_until_the_next_pull() {
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(2);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let held = || gov.in_use_by(MemoryOwner::EagerFrontier);
        let big = EvalCell::List(vec![EvalCell::Value(Value::Int(1)); 1000]);
        let (input, _) = Probe::new(vec![vec![big]], Trip::Never);
        let seek: AppliedSeekFn<'static, CollectProfile> = Box::new(|_, _| {
            Ok(Box::new([4, 5].into_iter().map(|id| Ok(NodeId(id))))
                as Box<dyn Iterator<Item = _>>)
        });
        let mut op = ApplySeek::new(APPLY, Box::new(input), 1, seek, None);
        let mut frame = Frame::new(2, 0);
        // One growth, 0 -> 4 entries, held until the end.
        let capacity = 2 * 4 * size_of::<Entry>();

        assert!(op.next(&mut frame, &ctx).expect("first"));
        let row = frame.measured_bytes().expect("measure");
        assert_eq!(
            held(),
            capacity + 2 * row,
            "the emitted row is still charged"
        );
        assert!(op.next(&mut frame, &ctx).expect("second"));
        assert_eq!(held(), capacity + row, "the first row left at this pull");

        assert!(!op.next(&mut frame, &ctx).expect("end"));
        assert_eq!(gov.in_use(), 0);
        assert!((0..2).all(|s| matches!(frame.get(s), EvalCell::Empty)));
        frame.set_slot(0, EvalCell::NodeRef(NodeId(7)));
        for _ in 0..2 {
            assert!(!op.next(&mut frame, &ctx).expect("past the end"));
            assert!(matches!(frame.get(0), EvalCell::NodeRef(NodeId(7))));
        }
    }
}
