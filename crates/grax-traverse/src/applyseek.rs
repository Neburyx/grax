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
/// at twice the added capacity, so allocator rounding is covered. Each row's bytes are released as
/// it is emitted; the rest when the buffer is exhausted. Any error releases the input, every
/// iterator and the charge, and every later `next` returns `Ok(false)`.
pub struct ApplySeek<'t, P> {
    id: OpId,
    input: Option<Box<dyn Operator<P> + 't>>,
    to_slot: usize,
    seek: AppliedSeekFn<'t, P>,
    residual: Option<Predicate<'t>>,
    buffered: VecDeque<Entry>,
    reservation: Option<Reservation>,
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
        while input.next(frame, ctx)? {
            for candidate in (self.seek)(frame, ctx)? {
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
            self.reservation = None;
            return Ok(false);
        };
        frame.restore(snapshot);
        if let Some(reservation) = self.reservation.as_mut() {
            reservation.shrink(bytes);
        }
        ctx.profile().record_row(self.id);
        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;
    use std::collections::{HashMap, VecDeque};
    use std::mem::size_of;
    use std::rc::Rc;

    use grax_core::{EdgeId, MemoryGovernor, MemoryOwner, NodeId};
    use grax_storage::SnapshotRead;

    use super::{AppliedSeekFn, ApplySeek};
    use crate::cell::EvalCell;
    use crate::cursor::{self, live_cursors};
    use crate::error::TraverseError;
    use crate::exec::{Caps, ExecCtx, OpId, Operator};
    use crate::frame::Frame;
    use crate::pipe::Predicate;
    use crate::profile::{CollectProfile, ProfileSink};
    use crate::scan::AllNodesScan;
    use crate::test_ops::over_nodes;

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
            frame.push_edge(EdgeId(id));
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
        let row_bytes = |r: usize| 2 * size_of::<EvalCell>() + (r / 3 + 1) * size_of::<EdgeId>();
        // Growths 0 -> 4 -> 8 -> 16, each charged at twice the added capacity of 64-byte entries.
        assert_eq!(size_of::<super::Entry>(), 64, "D-5 pins the entry size");
        let capacity = 2 * (4 + 4 + 8) * 64;
        let mut frame = Frame::new(2, 4);
        let mut held: usize = capacity + (1..9).map(row_bytes).sum::<usize>();
        for r in 0..9 {
            assert!(op.next(&mut frame, &ctx).expect("row"));
            if r > 0 {
                held -= row_bytes(r);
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
        assert_eq!(gov.in_use_by(MemoryOwner::EagerFrontier), 2 * 4 * 64);
        assert!(!op.next(&mut frame, &ctx).expect("end"));
        assert_eq!(gov.in_use(), 0);
    }
}
