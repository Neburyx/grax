//! Execution limits, operator identity, the execution context and the operator contract.

use std::cell::RefCell;

use grax_core::{CancellationToken, Deadline, MemoryGovernor};
use grax_storage::StorageError;

use crate::delete::Deleted;
use crate::error::TraverseError;
use crate::frame::Frame;
use crate::profile::ProfileSink;

/// Per-statement execution caps. Every field is public: consumers build the full literal and use
/// struct update over [`Caps::default`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Caps {
    /// The most rows a statement may materialize; exceeding it raises `Cap("max_rows")`.
    pub max_rows: u64,
    /// The longest list `UNWIND` may expand; exceeding it raises `Cap("max_unwind_list_len")`.
    pub max_unwind_list_len: u64,
    /// The longest variable-length path, in relationships; a larger requested bound raises
    /// `Cap("max_path_len")`. The default of 64 is the owner's decision (OV-7).
    pub max_path_len: usize,
}

impl Default for Caps {
    fn default() -> Self {
        Self {
            max_rows: u64::MAX,
            max_unwind_list_len: u64::MAX,
            max_path_len: 64,
        }
    }
}

/// The most memory one value that an expression builds may take under a large budget.
const MAX_VALUE_BYTES: usize = 64 << 20;

/// What a built value may take however small the budget is.
const MIN_VALUE_BYTES: usize = 4 << 20;

/// The most memory one value that an expression builds may take under `governor`'s budget: a
/// sixteenth of the budget, but not less than 4 MiB or more than 64 MiB.
pub fn value_limit(governor: &MemoryGovernor) -> usize {
    MAX_VALUE_BYTES.min(MIN_VALUE_BYTES.max(governor.cap() / 16))
}

/// An operator's position in a compiled plan; profiling records per `OpId`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct OpId(pub u16);

/// The turns of a loop between two control checks made through a [`Pace`].
const CONTROL_STRIDE: u16 = 256;

/// Spaces the control checks of a loop that may run on without yielding a row, so that no caller's
/// check is reached. Every [`CONTROL_STRIDE`]th turn checks, and the count carries over from one row
/// to the next. A loop that ends sooner is left to the caller's check.
#[derive(Default)]
pub(crate) struct Pace(u16);

impl Pace {
    /// Counts one turn and, when a check is due, returns [`ExecCtx::check_control`]'s result.
    pub(crate) fn turn<P>(&mut self, ctx: &ExecCtx<'_, P>) -> Result<(), TraverseError> {
        self.0 += 1;
        if self.0 < CONTROL_STRIDE {
            return Ok(());
        }
        self.0 = 0;
        ctx.check_control()
    }
}

/// What every operator sees while it runs: the profiling sink, the memory governor, the caps and
/// the optional cancellation token and deadline.
pub struct ExecCtx<'a, P> {
    /// The governor operators reserve working memory from.
    pub governor: &'a MemoryGovernor,
    profile: &'a P,
    caps: Caps,
    cancel: Option<CancellationToken>,
    deadline: Option<Deadline>,
    /// What the statement's deletions removed.
    pub(crate) deleted: RefCell<Deleted>,
}

/// [`ExecCtx::check_control`] for work that holds the token and the deadline but no context.
pub fn check_control(
    cancel: Option<&CancellationToken>,
    deadline: Option<Deadline>,
) -> Result<(), TraverseError> {
    if cancel.is_some_and(CancellationToken::is_cancelled) {
        return Err(TraverseError::Cancelled);
    }
    if deadline.is_some_and(|d| d.is_expired() || deadline_forced()) {
        return Err(TraverseError::DeadlineExceeded);
    }
    Ok(())
}

impl<'a, P> ExecCtx<'a, P> {
    /// A context with no cancellation token and no deadline.
    pub fn new(profile: &'a P, governor: &'a MemoryGovernor, caps: Caps) -> Self {
        Self {
            governor,
            profile,
            caps,
            cancel: None,
            deadline: None,
            deleted: RefCell::default(),
        }
    }

    /// Attaches a cancellation token; a later `cancel()` on any clone is observed.
    pub fn with_cancel(mut self, token: CancellationToken) -> Self {
        self.cancel = Some(token);
        self
    }

    /// Attaches a deadline, checked after the cancellation token.
    pub fn with_deadline(mut self, deadline: Deadline) -> Self {
        self.deadline = Some(deadline);
        self
    }

    /// `Cancelled` if the token was cancelled, else `DeadlineExceeded` if the deadline passed, else
    /// `Ok`. Cancel is checked first, so a cancelled run never reports a deadline. Drivers (V2
    /// onward) must check before their first pull as well as per row. Under `test` or the
    /// `control-test` feature, `control_test::set_deadline_forced(true)` makes an attached deadline
    /// read as passed.
    pub fn check_control(&self) -> Result<(), TraverseError> {
        check_control(self.cancel.as_ref(), self.deadline)
    }

    /// The checkpoint an operator passes before each row it generates or mutation it stages: under
    /// `test` or the `control-test` feature it first runs the `control_test` mutation hook, so
    /// whatever the hook arms is seen by this same check.
    pub(crate) fn checkpoint(&self) -> Result<(), TraverseError> {
        #[cfg(any(test, feature = "control-test"))]
        crate::control_test::on_mutation();
        self.check_control()
    }

    /// Whether a cancellation token or a deadline is attached, so the run may be stopped between
    /// rows.
    pub(crate) fn is_controlled(&self) -> bool {
        self.cancel.is_some() || self.deadline.is_some()
    }

    /// `error`, or the storage error for a missing entity if it is a dangling reference to one that
    /// this statement deleted.
    pub(crate) fn settle(&self, error: TraverseError) -> TraverseError {
        let deleted = self.deleted.borrow();
        match error {
            TraverseError::DanglingNode(id) if deleted.nodes.contains(&id) => {
                TraverseError::Storage(StorageError::MissingNode(id))
            }
            TraverseError::DanglingEdge(id) if deleted.edges.contains(&id) => {
                TraverseError::Storage(StorageError::MissingEdge(id))
            }
            error => error,
        }
    }

    /// The caps this statement runs under.
    pub fn caps(&self) -> Caps {
        self.caps
    }

    pub(crate) fn profile(&self) -> &'a P {
        self.profile
    }
}

#[cfg(any(test, feature = "control-test"))]
fn deadline_forced() -> bool {
    crate::control_test::forced()
}

/// Without the seam no deadline is forced.
#[cfg(not(any(test, feature = "control-test")))]
const fn deadline_forced() -> bool {
    false
}

/// A pull-based pipeline stage.
///
/// `next` returns `Ok(true)` when `frame` holds the next row and `Ok(false)` at end of input; after
/// the first `Ok(false)` every call returns `Ok(false)`. After an `Err` the driver stops, so an
/// operator need not be fused after an error.
pub trait Operator<P: ProfileSink> {
    /// Advances to the next row, writing it into `frame`; see the trait doc for the contract.
    fn next(&mut self, frame: &mut Frame, ctx: &ExecCtx<'_, P>) -> Result<bool, TraverseError>;
}

/// Yields exactly one row, leaving the frame as it is: the anchor of a statement with no `MATCH`.
/// It does no control check of its own; the drivers check control before the first pull.
#[derive(Debug)]
pub struct SingleRow {
    id: OpId,
    done: bool,
}

impl SingleRow {
    pub fn new(id: OpId) -> Self {
        Self { id, done: false }
    }
}

impl<P: ProfileSink> Operator<P> for SingleRow {
    fn next(&mut self, _frame: &mut Frame, ctx: &ExecCtx<'_, P>) -> Result<bool, TraverseError> {
        if self.done {
            return Ok(false);
        }
        self.done = true;
        ctx.profile().record_row(self.id);
        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    use grax_core::{CancellationToken, Deadline, MemoryGovernor};

    use super::{Caps, ExecCtx, OpId, Operator, SingleRow};
    use crate::error::TraverseError;
    use crate::frame::Frame;
    use crate::profile::{CollectProfile, NoProfile};

    #[test]
    fn caps_default_is_exact() {
        let Caps {
            max_rows,
            max_unwind_list_len,
            max_path_len,
        } = Caps::default();
        assert_eq!(
            (max_rows, max_unwind_list_len, max_path_len),
            (u64::MAX, u64::MAX, 64)
        );
        assert_eq!(
            Caps::default(),
            Caps {
                max_rows: u64::MAX,
                max_unwind_list_len: u64::MAX,
                max_path_len: 64,
            }
        );
    }

    #[test]
    fn caps_is_copy_and_supports_struct_update() {
        let base = Caps::default();
        let copied = base;
        let unwind = Caps {
            max_rows: 1_000,
            max_unwind_list_len: 1_000,
            ..base
        };
        assert_eq!(copied, base);
        assert_eq!(unwind.max_path_len, 64);
        assert_eq!(
            (unwind.max_rows, unwind.max_unwind_list_len),
            (1_000, 1_000)
        );
    }

    #[test]
    fn op_id_groups_compare_by_value() {
        let id = OpId(3);
        let copied = id;
        assert_eq!(copied, OpId(3));
        let groups = vec![vec![OpId(0), id], vec![]];
        assert_eq!(groups, vec![vec![OpId(0), OpId(3)], vec![]]);
        assert_ne!(groups, vec![vec![OpId(0), OpId(4)], vec![]]);
        assert!(OpId(2) < OpId(10));
    }

    fn expired() -> Deadline {
        Deadline::at_instant(
            Instant::now()
                .checked_sub(Duration::from_millis(1))
                .expect("clock is past 1ms"),
        )
    }

    fn control(cancelled: Option<bool>, deadline: Option<Deadline>) -> Result<(), TraverseError> {
        let gov = MemoryGovernor::new(1 << 20);
        let mut ctx = ExecCtx::new(&NoProfile, &gov, Caps::default());
        if let Some(cancelled) = cancelled {
            let token = CancellationToken::new();
            if cancelled {
                token.cancel();
            }
            ctx = ctx.with_cancel(token);
        }
        if let Some(deadline) = deadline {
            ctx = ctx.with_deadline(deadline);
        }
        ctx.check_control()
    }

    #[test]
    fn check_control_reports_cancel_first() {
        assert!(control(None, None).is_ok());
        assert!(control(
            Some(false),
            Some(Deadline::after(Duration::from_secs(3600)))
        )
        .is_ok());
        assert!(matches!(
            control(Some(true), None),
            Err(TraverseError::Cancelled)
        ));
        assert!(matches!(
            control(None, Some(expired())),
            Err(TraverseError::DeadlineExceeded)
        ));
        assert!(matches!(
            control(Some(true), Some(expired())),
            Err(TraverseError::Cancelled)
        ));
    }

    #[test]
    fn check_control_observes_a_later_cancel() {
        let gov = MemoryGovernor::new(1 << 20);
        let token = CancellationToken::new();
        let ctx = ExecCtx::new(&NoProfile, &gov, Caps::default()).with_cancel(token.clone());
        assert!(ctx.check_control().is_ok());
        token.cancel();
        assert!(matches!(ctx.check_control(), Err(TraverseError::Cancelled)));
    }

    #[test]
    fn builders_and_accessors() {
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(1);
        let caps = Caps {
            max_rows: 9,
            ..Caps::default()
        };
        let mut ctx = ExecCtx::new(&profile, &gov, caps);
        ctx = ctx.with_cancel(CancellationToken::new());
        ctx = ctx.with_deadline(Deadline::after(Duration::from_secs(3600)));
        assert!(std::ptr::eq(ctx.governor, &gov));
        assert!(std::ptr::eq(ctx.profile(), &profile));
        assert_eq!(ctx.caps(), caps);
        assert!(ctx.check_control().is_ok());
    }

    #[test]
    fn single_row_yields_once_then_is_fused() {
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(2);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let mut frame = Frame::new(1, 0);
        let mut op = SingleRow::new(OpId(1));
        assert!(matches!(op.next(&mut frame, &ctx), Ok(true)));
        for _ in 0..3 {
            assert!(matches!(op.next(&mut frame, &ctx), Ok(false)));
        }
        assert_eq!(profile.rows_for(OpId(1)), 1);
    }

    #[test]
    fn single_row_needs_no_control_check() {
        let gov = MemoryGovernor::new(1 << 20);
        let token = CancellationToken::new();
        token.cancel();
        let ctx = ExecCtx::new(&NoProfile, &gov, Caps::default()).with_cancel(token);
        let mut frame = Frame::new(0, 0);
        assert!(matches!(
            SingleRow::new(OpId(0)).next(&mut frame, &ctx),
            Ok(true)
        ));
    }
}
