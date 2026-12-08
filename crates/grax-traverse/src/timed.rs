//! Per-operator timing for `PROFILE`.

use crate::error::TraverseError;
use crate::exec::{ExecCtx, OpId, Operator};
use crate::frame::Frame;
use crate::profile::ProfileSink;

/// Times every call to the wrapped operator, inclusive of its subtree, under `id`.
///
/// `id` is the wrapped operator's own id, so `Timed` records only time: recording rows or work as
/// well would count them twice. Under a sink whose `now()` is `None` (such as `NoProfile`), no
/// clock is read.
pub struct Timed<'t, P> {
    id: OpId,
    inner: Box<dyn Operator<P> + 't>,
    done: bool,
}

impl<'t, P> Timed<'t, P> {
    /// Times `inner` under its own `id`.
    pub fn new(id: OpId, inner: Box<dyn Operator<P> + 't>) -> Self {
        Self {
            id,
            inner,
            done: false,
        }
    }
}

impl<P: ProfileSink> Operator<P> for Timed<'_, P> {
    fn next(&mut self, frame: &mut Frame, ctx: &ExecCtx<'_, P>) -> Result<bool, TraverseError> {
        if self.done {
            return Ok(false);
        }
        let profile = ctx.profile();
        let start = profile.now();
        let outcome = self.inner.next(frame, ctx);
        profile.record_time(self.id, start);
        if matches!(outcome, Ok(false)) {
            self.done = true;
        }
        outcome
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;
    use std::rc::Rc;
    use std::time::{Duration, Instant};

    use grax_core::MemoryGovernor;

    use super::Timed;
    use crate::error::TraverseError;
    use crate::exec::{Caps, ExecCtx, OpId, Operator};
    use crate::frame::Frame;
    use crate::profile::{CollectProfile, ProfileSink};
    use crate::test_ops::{Failing, Rows};

    /// A sink that, like `NoProfile`, never starts a clock, and counts how it is consulted.
    #[derive(Default)]
    struct Counting {
        nows: Cell<usize>,
        times: Cell<usize>,
        timed_starts: Cell<usize>,
        rows: Cell<usize>,
    }

    impl ProfileSink for Counting {
        fn record_row(&self, _id: OpId) {
            self.rows.set(self.rows.get() + 1);
        }

        fn record_work(&self, _id: OpId, _units: u64) {}

        fn now(&self) -> Option<Instant> {
            self.nows.set(self.nows.get() + 1);
            None
        }

        fn record_time(&self, _id: OpId, start: Option<Instant>) {
            self.times.set(self.times.get() + 1);
            if start.is_some() {
                self.timed_starts.set(self.timed_starts.get() + 1);
            }
        }
    }

    #[test]
    fn timed_records_time_but_never_rows_or_work() {
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(1);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let mut rows = Rows::new(OpId(0), 2);
        rows.sleep = Duration::from_millis(2);
        let mut op = Timed::new(OpId(0), Box::new(rows));
        let mut frame = Frame::new(1, 0);
        assert!(matches!(op.next(&mut frame, &ctx), Ok(true)));
        assert!(matches!(op.next(&mut frame, &ctx), Ok(true)));
        assert!(matches!(op.next(&mut frame, &ctx), Ok(false)));
        // Only the inner source's two rows, under the shared id: none from `Timed`.
        assert_eq!(profile.rows_for(OpId(0)), 2);
        assert_eq!(profile.work_for(OpId(0)), 0);
        assert!(profile.time_coarse_for(OpId(0)) >= Duration::from_millis(4));
    }

    #[test]
    fn timed_consults_the_sink_once_per_call_and_respects_none() {
        let gov = MemoryGovernor::new(1 << 20);
        let sink = Counting::default();
        let ctx = ExecCtx::new(&sink, &gov, Caps::default());
        let mut op = Timed::new(OpId(0), Box::new(Rows::new(OpId(0), 2)));
        let mut frame = Frame::new(1, 0);
        while matches!(op.next(&mut frame, &ctx), Ok(true)) {}
        assert_eq!(sink.nows.get(), 3);
        assert_eq!(sink.times.get(), 3);
        assert_eq!(sink.timed_starts.get(), 0);
        assert_eq!(sink.rows.get(), 2);
    }

    #[test]
    fn timed_is_fused_after_the_end() {
        let gov = MemoryGovernor::new(1 << 20);
        let sink = Counting::default();
        let ctx = ExecCtx::new(&sink, &gov, Caps::default());
        let rows = Rows::new(OpId(0), 1);
        let seen = Rc::clone(&rows.seen);
        let mut op = Timed::new(OpId(0), Box::new(rows));
        let mut frame = Frame::new(1, 0);
        assert!(matches!(op.next(&mut frame, &ctx), Ok(true)));
        assert!(matches!(op.next(&mut frame, &ctx), Ok(false)));
        for _ in 0..3 {
            assert!(matches!(op.next(&mut frame, &ctx), Ok(false)));
        }
        assert_eq!(seen.pulls.get(), 2);
        assert_eq!(sink.nows.get(), 2, "no clock is consulted after the end");
    }

    #[test]
    fn timed_passes_errors_through_and_still_times_them() {
        let gov = MemoryGovernor::new(1 << 20);
        let sink = Counting::default();
        let ctx = ExecCtx::new(&sink, &gov, Caps::default());
        let mut op = Timed::new(OpId(0), Box::new(Failing));
        let mut frame = Frame::new(0, 0);
        assert!(matches!(
            op.next(&mut frame, &ctx),
            Err(TraverseError::Dangling("test"))
        ));
        assert_eq!(sink.times.get(), 1);
        assert_eq!(sink.rows.get(), 0);
    }
}
