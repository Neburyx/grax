//! The test-only control seam: a mutation hook run at every [`ExecCtx`] checkpoint, and a flag that
//! makes an attached deadline read as expired. Both are per thread and exist only under `test` or
//! the `control-test` feature.
//!
//! [`ExecCtx`]: crate::ExecCtx

use std::cell::{Cell, RefCell};

type Hook = Box<dyn FnMut()>;

thread_local! {
    /// The installed mutation hook.
    static HOOK: RefCell<Option<Hook>> = const { RefCell::new(None) };
    /// Bumped by every [`set_on_mutation`], so [`on_mutation`] can tell its hook was replaced.
    static GEN: Cell<u64> = const { Cell::new(0) };
    /// Whether an attached deadline reads as expired.
    static FORCED: Cell<bool> = const { Cell::new(false) };
}

/// Resets the calling thread's seam to its defaults (no hook, deadline not forced) when dropped,
/// including during an unwind.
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
