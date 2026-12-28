//! The test-only control seam: a mutation hook run at every [`ExecCtx`] checkpoint, a flag that
//! makes an attached deadline read as expired, and a countdown that makes a `Create` row fail after
//! it is staged. All are per thread and exist only under `test` or the `control-test` feature.
//!
//! [`ExecCtx`]: crate::ExecCtx

use std::cell::{Cell, RefCell};

type Hook = Box<dyn FnMut()>;

thread_local! {
    /// The partial groups opened directly and those looked for by key.
    static OPENED: Cell<(u32, u32)> = const { Cell::new((0, 0)) };
}

/// How many partial groups opened a group directly, and how many looked for theirs by key, on the
/// calling thread since the last call.
pub fn take_group_openings() -> (u32, u32) {
    OPENED.replace((0, 0))
}

pub(crate) fn count_group_opening(direct: bool) {
    OPENED.with(|opened| {
        let (opened_directly, looked_for) = opened.get();
        opened.set((
            opened_directly + u32::from(direct),
            looked_for + u32::from(!direct),
        ));
    });
}

thread_local! {
    /// The installed mutation hook.
    static HOOK: RefCell<Option<Hook>> = const { RefCell::new(None) };
    /// Bumped by every [`set_on_mutation`], so [`on_mutation`] can tell its hook was replaced.
    static GEN: Cell<u64> = const { Cell::new(0) };
    /// Whether an attached deadline reads as expired.
    static FORCED: Cell<bool> = const { Cell::new(false) };
    /// The `Create` rows left to succeed before each later one fails; `None` when disarmed.
    static CREATE_FAILURE: Cell<Option<usize>> = const { Cell::new(None) };
}

/// Resets the calling thread's seam to its defaults (no hook, deadline not forced, no create
/// failure armed) when dropped, including during an unwind.
#[derive(Debug)]
pub struct ResetGuard(());

impl ResetGuard {
    /// A guard; creating it changes nothing.
    #[must_use]
    pub fn new() -> Self {
        Self(())
    }
}

impl Default for ResetGuard {
    fn default() -> Self {
        Self::new()
    }
}

impl Drop for ResetGuard {
    fn drop(&mut self) {
        set_on_mutation(None);
        set_deadline_forced(false);
        set_create_failure_after_successes(None);
    }
}

/// Installs `hook` (or clears it) on the calling thread, replacing any earlier one.
pub fn set_on_mutation(hook: Option<Box<dyn FnMut()>>) {
    GEN.with(|generation| generation.set(generation.get().wrapping_add(1)));
    // The replaced hook is dropped after the borrow ends, so its captures may touch the seam.
    let _replaced = HOOK.with(|slot| slot.replace(hook));
}

/// Runs the installed hook once; does nothing without one.
///
/// The hook is taken out while it runs, so it may call any seam function. It is put back only if
/// it did not call [`set_on_mutation`], so a hook that replaces or clears itself keeps that change.
pub fn on_mutation() {
    let Some(mut hook) = HOOK.with(RefCell::take) else {
        return;
    };
    let generation = GEN.with(Cell::get);
    hook();
    if GEN.with(Cell::get) == generation {
        HOOK.with(|slot| *slot.borrow_mut() = Some(hook));
    }
}

/// Makes every attached deadline on the calling thread read as expired (`true`), or not.
pub fn set_deadline_forced(forced: bool) {
    FORCED.with(|flag| flag.set(forced));
}

pub(crate) fn forced() -> bool {
    FORCED.with(Cell::get)
}

/// Arms (`Some(n)`) or disarms (`None`) an injected create failure on the calling thread: the next
/// `n` rows staged by any `Create` succeed, and every later row is staged and then fails with a
/// `TypeError` (`NotAPropertyValue`), until disarmed.
pub fn set_create_failure_after_successes(after: Option<usize>) {
    CREATE_FAILURE.with(|countdown| countdown.set(after));
}

/// Counts one staged `Create` row; `true` when that row must fail.
pub(crate) fn create_failure_due() -> bool {
    CREATE_FAILURE.with(|countdown| match countdown.get() {
        None => false,
        Some(0) => true,
        Some(left) => {
            countdown.set(Some(left - 1));
            false
        }
    })
}
