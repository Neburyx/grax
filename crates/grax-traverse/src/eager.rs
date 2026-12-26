//! The write barrier: drains its input fully, then replays the buffered rows.
//!
//! Every write clause sits behind one, so no read cursor of the statement's own transaction is live
//! while a mutation is staged (ADR-065).

use std::collections::VecDeque;

use grax_core::{MemoryOwner, Reservation};

use crate::error::TraverseError;
use crate::exec::{ExecCtx, OpId, Operator};
use crate::frame::{Frame, FrameSnapshot};
use crate::profile::ProfileSink;

/// Buffers every input row under `EagerFrontier` before emitting the first, and drops its input
/// once drained, so the input's cursors are released before any downstream write runs. An emitted
/// row stays charged until the next pull; the pull that finds no more rows clears the frame's
/// slots before releasing the last.
pub struct Eager<'t, P> {
    id: OpId,
    input: Option<Box<dyn Operator<P> + 't>>,
    buffered: VecDeque<(FrameSnapshot, usize)>,
    reservation: Option<Reservation>,
    /// The bytes still charged for the row in the frame.
    emitted: usize,
}

impl<'t, P> Eager<'t, P> {
    pub fn new(id: OpId, input: Box<dyn Operator<P> + 't>) -> Self {
        Self {
            id,
            input: Some(input),
            buffered: VecDeque::new(),
            reservation: None,
            emitted: 0,
        }
    }
}

impl<P: ProfileSink> Eager<'_, P> {
    /// The cap is checked before the row is measured, reserved or cloned; the measure refuses deep
    /// frames before the reservation. The input is taken first, so it is dropped (its cursors
    /// released) on success and on every error alike, and an errored `Eager` is fused.
    fn drain(&mut self, frame: &mut Frame, ctx: &ExecCtx<'_, P>) -> Result<(), TraverseError> {
        let Some(mut input) = self.input.take() else {
            return Ok(());
        };
        let mut reservation = ctx.governor.try_reserve(MemoryOwner::EagerFrontier, 0)?;
        let mut buffered = VecDeque::new();
        loop {
            ctx.check_control()?;
            if !input.next(frame, ctx)? {
                break;
            }
            if buffered.len() as u64 >= ctx.caps().max_rows {
                return Err(TraverseError::Cap("max_rows"));
            }
            let bytes = frame.measured_bytes()?;
            reservation.try_grow(bytes)?;
            buffered.push_back((frame.snapshot(), bytes));
        }
        self.buffered = buffered;
        self.reservation = Some(reservation);
        Ok(())
    }
}

impl<P: ProfileSink> Operator<P> for Eager<'_, P> {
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
    use std::cell::Cell;
    use std::collections::VecDeque;
    use std::rc::Rc;

    use grax_core::{CancellationToken, MemoryGovernor, MemoryOwner, NodeId, PropMap, Value};
    use grax_storage::Database;
    use grax_testkit::{
        OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget,
    };

    use super::Eager;
    use crate::cell::EvalCell;
    use crate::cursor::live_cursors;
    use crate::error::TraverseError;
    use crate::exec::{Caps, ExecCtx, OpId, Operator};
    use crate::frame::Frame;
    use crate::pipe::{Filter, Limit, Predicate};
    use crate::profile::{CollectProfile, ProfileSink};
    use crate::scan::AllNodesScan;
    use crate::test_ops::{Failing, Rows};

    const SRC: OpId = OpId(0);
    const EAGER: OpId = OpId(1);

    /// `Rows`, with the scope base set to the row index on each row.
    struct Shifting {
        rows: Rows,
        k: usize,
    }

    impl<P: ProfileSink> Operator<P> for Shifting {
        fn next(&mut self, frame: &mut Frame, ctx: &ExecCtx<'_, P>) -> Result<bool, TraverseError> {
            if !self.rows.next(frame, ctx)? {
                return Ok(false);
            }
            frame.set_scope_base(self.k);
            self.k += 1;
            Ok(true)
        }
    }

    /// Yields `cells` into slot 0 in turn, then `then` (end, or an input error); counts pulls and
    /// cancels `cancel` on the row numbered `cancel_on` (1-based).
    struct Scripted {
        cells: VecDeque<EvalCell>,
        fail_at_end: bool,
        pulls: Rc<Cell<usize>>,
        cancel: Option<(usize, CancellationToken)>,
    }

    fn scripted(cells: Vec<EvalCell>) -> (Scripted, Rc<Cell<usize>>) {
        let pulls = Rc::new(Cell::new(0));
        let src = Scripted {
            cells: cells.into(),
            fail_at_end: false,
            pulls: Rc::clone(&pulls),
            cancel: None,
        };
        (src, pulls)
    }

    impl<P: ProfileSink> Operator<P> for Scripted {
        fn next(&mut self, frame: &mut Frame, ctx: &ExecCtx<'_, P>) -> Result<bool, TraverseError> {
            self.pulls.set(self.pulls.get() + 1);
            let Some(cell) = self.cells.pop_front() else {
                if self.fail_at_end {
                    return Failing.next(frame, ctx);
                }
                return Ok(false);
            };
            if let Some((row, token)) = &self.cancel {
                if *row == self.pulls.get() {
                    token.cancel();
                }
            }
            frame.set_slot(0, cell);
            Ok(true)
        }
    }

    fn ints(n: i64) -> Vec<EvalCell> {
        (0..n).map(|i| EvalCell::Value(Value::Int(i))).collect()
    }

    fn caps(max_rows: u64) -> Caps {
        Caps {
            max_rows,
            ..Caps::default()
        }
    }

    /// The measure of each of `Rows(n)`'s frames, as `Eager` will see them.
    fn row_measures(n: u64) -> Vec<usize> {
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(2);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let mut rows = Rows::new(SRC, n);
        let mut frame = Frame::new(1, 8);
        let mut out = Vec::new();
        while rows.next(&mut frame, &ctx).expect("pull") {
            out.push(frame.measured_bytes().expect("measure"));
        }
        out
    }

    #[test]
    fn drains_fully_before_the_first_emit_then_restores_each_frame() {
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(2);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let rows = Rows::new(SRC, 3);
        let seen = Rc::clone(&rows.seen);
        let mut eager = Eager::new(EAGER, Box::new(Shifting { rows, k: 0 }));
        let mut frame = Frame::new(1, 8);
        let mut trails = 0;
        for k in 0..3u64 {
            assert!(eager.next(&mut frame, &ctx).expect("emit"));
            assert_eq!(seen.pulls.get(), 4, "drained before the first emit");
            assert_eq!(frame.node_at(0).expect("node"), NodeId(k));
            // `Rows` pushes `k + 1` edges per row onto the same frame.
            trails += k as usize + 1;
            assert_eq!(frame.trail_len(), trails);
            assert_eq!(frame.scope_base(), k as usize);
        }
        assert!(!eager.next(&mut frame, &ctx).expect("end"));
        assert!(!eager.next(&mut frame, &ctx).expect("fused"));
        assert_eq!(seen.pulls.get(), 4);
        assert_eq!(profile.rows_for(EAGER), 3);
        assert_eq!(profile.work_for(EAGER), 0);
        assert_eq!(gov.in_use(), 0);
    }

    #[test]
    fn eager_enforces_max_rows_exact_boundary_succeeds() {
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(2);
        let ctx = ExecCtx::new(&profile, &gov, caps(3));
        let mut eager = Eager::new(EAGER, Box::new(Rows::new(SRC, 3)));
        let mut frame = Frame::new(1, 8);
        let mut emitted = 0;
        while eager.next(&mut frame, &ctx).expect("at the cap") {
            emitted += 1;
        }
        assert_eq!(emitted, 3);
    }

    #[test]
    fn eager_enforces_max_rows_one_past_the_cap_before_reserve_or_clone() {
        // Room for exactly the three rows under the cap: reserving the fourth would be a
        // `Resource` refusal, so `Cap` proves the cap is checked first.
        let room: usize = row_measures(3).iter().sum();
        let gov = MemoryGovernor::new(room);
        let profile = CollectProfile::new(2);
        let ctx = ExecCtx::new(&profile, &gov, caps(3));
        let mut eager = Eager::new(EAGER, Box::new(Rows::new(SRC, 4)));
        let mut frame = Frame::new(1, 8);
        let err = eager.next(&mut frame, &ctx).expect_err("one past the cap");
        assert!(matches!(err, TraverseError::Cap("max_rows")), "{err:?}");
        assert_eq!(gov.in_use(), 0);
        assert_eq!(profile.rows_for(EAGER), 0);
    }

    #[test]
    fn reserves_each_row_and_releases_on_emit_and_on_drop() {
        let m = row_measures(3);
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(2);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let mut frame = Frame::new(1, 8);

        let mut eager = Eager::new(EAGER, Box::new(Rows::new(SRC, 3)));
        assert!(eager.next(&mut frame, &ctx).expect("emit"));
        assert_eq!(
            gov.in_use_by(MemoryOwner::EagerFrontier),
            m[0] + m[1] + m[2]
        );
        assert!(eager.next(&mut frame, &ctx).expect("emit"));
        assert_eq!(gov.in_use_by(MemoryOwner::EagerFrontier), m[1] + m[2]);
        assert!(eager.next(&mut frame, &ctx).expect("emit"));
        assert_eq!(gov.in_use_by(MemoryOwner::EagerFrontier), m[2]);
        assert!(!eager.next(&mut frame, &ctx).expect("end"));
        assert_eq!(gov.in_use(), 0, "released by the pull after the last row");

        let mut eager = Eager::new(EAGER, Box::new(Rows::new(SRC, 3)));
        assert!(eager.next(&mut frame, &ctx).expect("emit"));
        assert!(gov.in_use() > 0);
        drop(eager);
        assert_eq!(gov.in_use(), 0, "released on drop");
    }

    #[test]
    fn a_governor_refusal_is_a_frontier_resource_error_before_the_clone() {
        let m = row_measures(2);
        let gov = MemoryGovernor::new(m[0] + 1);
        let profile = CollectProfile::new(2);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let mut eager = Eager::new(EAGER, Box::new(Rows::new(SRC, 2)));
        let mut frame = Frame::new(1, 8);
        let err = eager.next(&mut frame, &ctx).expect_err("refused");
        let TraverseError::Resource(limit) = err else {
            panic!("expected a governor refusal");
        };
        assert_eq!(limit.owner, MemoryOwner::EagerFrontier);
        assert_eq!(gov.in_use(), 0);
    }

    #[test]
    fn an_input_error_mid_drain_releases_everything() {
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(2);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let (mut src, pulls) = scripted(ints(2));
        src.fail_at_end = true;
        let mut eager = Eager::new(EAGER, Box::new(src));
        let mut frame = Frame::new(1, 0);
        let err = eager.next(&mut frame, &ctx).expect_err("input error");
        assert!(matches!(err, TraverseError::Dangling("test")), "{err:?}");
        assert_eq!(pulls.get(), 3);
        assert_eq!(gov.in_use(), 0);
    }

    fn wrapped(levels: usize) -> EvalCell {
        (0..levels).fold(EvalCell::Value(Value::Int(1)), |cell, _| {
            EvalCell::List(vec![cell])
        })
    }

    #[test]
    fn deep_frames_are_refused_by_the_measure() {
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(2);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let mut frame = Frame::new(1, 0);

        let (src, _) = scripted(vec![EvalCell::Value(Value::Int(0)), wrapped(65)]);
        let mut eager = Eager::new(EAGER, Box::new(src));
        let err = eager.next(&mut frame, &ctx).expect_err("too deep");
        assert!(
            matches!(err, TraverseError::Cap("max_result_nesting_depth")),
            "{err:?}"
        );
        assert_eq!(gov.in_use(), 0);

        let (src, _) = scripted(vec![wrapped(64)]);
        let mut eager = Eager::new(EAGER, Box::new(src));
        assert!(eager
            .next(&mut frame, &ctx)
            .expect("64 levels are buffered"));
        assert!(matches!(frame.get(0), EvalCell::List(_)));
    }

    #[test]
    fn control_is_checked_before_the_first_pull_and_during_the_drain() {
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(2);
        let mut frame = Frame::new(1, 0);

        let token = CancellationToken::new();
        token.cancel();
        let ctx = ExecCtx::new(&profile, &gov, Caps::default()).with_cancel(token);
        let (src, pulls) = scripted(ints(3));
        let mut eager = Eager::new(EAGER, Box::new(src));
        let err = eager.next(&mut frame, &ctx).expect_err("pre-cancelled");
        assert!(matches!(err, TraverseError::Cancelled));
        assert_eq!(pulls.get(), 0);

        let token = CancellationToken::new();
        let ctx = ExecCtx::new(&profile, &gov, Caps::default()).with_cancel(token.clone());
        let (mut src, pulls) = scripted(ints(4));
        src.cancel = Some((2, token));
        let mut eager = Eager::new(EAGER, Box::new(src));
        let err = eager
            .next(&mut frame, &ctx)
            .expect_err("cancelled mid-drain");
        assert!(matches!(err, TraverseError::Cancelled));
        assert_eq!(pulls.get(), 2, "the drain stops at the next pull");
        assert_eq!(gov.in_use(), 0);
    }

    #[test]
    fn an_error_mid_drain_releases_the_input_and_fuses() {
        let target = TemporaryDatabaseTarget::reserve("eager-fail-fuse").expect("reserve");
        let authority = TemporaryCleanupAuthority::new(target);
        let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path))
            .expect("create the database");
        let db = owned.handle();
        for _ in 0..4 {
            db.create_node(Vec::new(), PropMap::new()).expect("create");
        }
        let view = db.snapshot_read().expect("snapshot");
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(3);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());

        // The predicate fails on the second row, with the scan's cursor open below the `Filter`.
        let examined = Cell::new(0);
        let pred: Predicate<'_> = Box::new(|_frame| {
            examined.set(examined.get() + 1);
            if examined.get() == 2 {
                return Err(TraverseError::Dangling("test"));
            }
            Ok(true)
        });
        let scan = AllNodesScan::new(SRC, &view, 0);
        let filter = Filter::new(OpId(2), Box::new(scan), pred);
        let mut eager = Eager::new(EAGER, Box::new(filter));
        let mut frame = Frame::new(1, 0);
        let err = eager.next(&mut frame, &ctx).expect_err("predicate error");
        assert!(matches!(err, TraverseError::Dangling("test")), "{err:?}");
        assert_eq!(live_cursors(), 0, "the input is dropped on the error");
        assert_eq!(gov.in_use(), 0);
        assert!(!eager.next(&mut frame, &ctx).expect("fused"));
        assert_eq!(examined.get(), 2, "no re-drain after the error");
    }

    #[test]
    fn the_input_is_released_before_the_first_emit() {
        let target = TemporaryDatabaseTarget::reserve("eager-barrier").expect("reserve");
        let authority = TemporaryCleanupAuthority::new(target);
        let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path))
            .expect("create the database");
        let db = owned.handle();
        let ids: Vec<NodeId> = (0..5)
            .map(|_| db.create_node(Vec::new(), PropMap::new()).expect("create"))
            .collect();
        let view = db.snapshot_read().expect("snapshot");
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(3);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());

        // `Limit` stops pulling after two rows with the scan's cursor still open.
        let scan = AllNodesScan::new(SRC, &view, 0);
        let limit = Limit::new(OpId(2), Box::new(scan), 2);
        let mut eager = Eager::new(EAGER, Box::new(limit));
        let mut frame = Frame::new(1, 0);
        assert_eq!(live_cursors(), 0);
        assert!(eager.next(&mut frame, &ctx).expect("emit"));
        assert_eq!(
            live_cursors(),
            0,
            "the input is dropped before the first emit"
        );
        assert_eq!(frame.node_at(0).expect("node"), ids[0]);
        assert!(eager.next(&mut frame, &ctx).expect("emit"));
        assert_eq!(live_cursors(), 0);
        assert_eq!(frame.node_at(0).expect("node"), ids[1]);
        assert!(!eager.next(&mut frame, &ctx).expect("end"));
    }

    #[test]
    fn an_emitted_row_stays_charged_until_the_next_pull() {
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(2);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let held = || gov.in_use_by(MemoryOwner::EagerFrontier);
        let big = |n| EvalCell::List(vec![EvalCell::Value(Value::Int(1)); n]);
        let (src, _) = scripted(vec![big(1000), big(500)]);
        let mut eager = Eager::new(EAGER, Box::new(src));
        let mut frame = Frame::new(1, 0);

        assert!(eager.next(&mut frame, &ctx).expect("first"));
        let first = frame.measured_bytes().expect("measure");
        let both = held();
        assert!(eager.next(&mut frame, &ctx).expect("second"));
        let second = frame.measured_bytes().expect("measure");
        assert_eq!(both, first + second, "the emitted row is still charged");
        assert_eq!(held(), second, "the first row left at this pull");

        assert!(!eager.next(&mut frame, &ctx).expect("end"));
        assert_eq!(gov.in_use(), 0);
        assert!(matches!(frame.get(0), EvalCell::Empty));
        frame.set_slot(0, EvalCell::NodeRef(NodeId(7)));
        for _ in 0..2 {
            assert!(!eager.next(&mut frame, &ctx).expect("past the end"));
            assert!(matches!(frame.get(0), EvalCell::NodeRef(NodeId(7))));
        }
    }
}
