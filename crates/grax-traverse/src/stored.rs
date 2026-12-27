//! A count that is already known to storage.

use grax_core::Value;

use crate::cell::EvalCell;
use crate::error::TraverseError;
use crate::exec::{ExecCtx, OpId, Operator};
use crate::frame::Frame;
use crate::profile::ProfileSink;

/// Reads one stored total.
pub type TotalFn<'t> = Box<dyn Fn() -> Result<u64, TraverseError> + 't>;

/// Yields one row holding a stored total in each of its slots.
pub struct StoredCount<'t> {
    id: OpId,
    total: TotalFn<'t>,
    slots: Vec<usize>,
    done: bool,
}

impl<'t> StoredCount<'t> {
    pub fn new(id: OpId, total: TotalFn<'t>, slots: Vec<usize>) -> Self {
        Self {
            id,
            total,
            slots,
            done: false,
        }
    }
}

impl<P: ProfileSink> Operator<P> for StoredCount<'_> {
    fn next(&mut self, frame: &mut Frame, ctx: &ExecCtx<'_, P>) -> Result<bool, TraverseError> {
        if std::mem::replace(&mut self.done, true) {
            return Ok(false);
        }
        ctx.check_control()?;
        let total = (self.total)()?;
        // One storage read, counted as a scan counts each of its own.
        ctx.profile().record_work(self.id, 1);
        let total = i64::try_from(total).map_err(|_| TraverseError::Arithmetic("count"))?;
        for &slot in &self.slots {
            frame.set_slot(slot, EvalCell::Value(Value::Int(total)));
        }
        ctx.profile().record_row(self.id);
        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;

    use grax_core::{CancellationToken, MemoryGovernor};

    use super::*;
    use crate::exec::Caps;
    use crate::profile::NoProfile;

    fn pulled(total: u64, cancelled: bool) -> (Result<bool, String>, u32, Frame) {
        let reads = Cell::new(0);
        let governor = MemoryGovernor::new(1 << 20);
        let token = CancellationToken::new();
        if cancelled {
            token.cancel();
        }
        let ctx = ExecCtx::new(&NoProfile, &governor, Caps::default()).with_cancel(token);
        let mut frame = Frame::new(2, 0);
        let read: TotalFn<'_> = Box::new(|| {
            reads.set(reads.get() + 1);
            Ok(total)
        });
        let mut op = StoredCount::new(OpId(0), read, vec![0, 1]);
        let first = op.next(&mut frame, &ctx).map_err(|e| e.to_string());
        if first == Ok(true) {
            assert!(!op.next(&mut frame, &ctx).unwrap());
        }
        drop(op);
        (first, reads.get(), frame)
    }

    #[test]
    fn yields_the_total_once_in_every_slot() {
        let (first, reads, frame) = pulled(7, false);
        assert_eq!((first, reads), (Ok(true), 1));
        for slot in 0..2 {
            assert!(matches!(frame.get(slot), EvalCell::Value(Value::Int(7))));
        }
    }

    #[test]
    fn a_cancelled_statement_reads_nothing() {
        let (first, reads, _) = pulled(7, true);
        assert!(first.is_err());
        assert_eq!(reads, 0);
    }

    #[test]
    fn a_total_past_the_integer_range_is_an_error() {
        assert!(pulled(u64::MAX, false).0.is_err());
    }
}
