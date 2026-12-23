//! Unit-test surface: one armed failure of an engine read, so that a test can fail any single read
//! of a family on its own thread, a cursor's step or a point read.

use std::cell::RefCell;

use super::family::CfId;
use crate::StorageError;

struct Armed {
    family: CfId,
    skip: u64,
    error: StorageError,
    on_fire: Box<dyn FnOnce()>,
}

thread_local! {
    static ARMED: RefCell<Option<Armed>> = const { RefCell::new(None) };
}

/// Fails the read of `family` that follows `skip` more of them with `error`, after `on_fire` ran.
pub(crate) fn arm(family: CfId, skip: u64, error: StorageError, on_fire: impl FnOnce() + 'static) {
    let on_fire = Box::new(on_fire);
    ARMED.set(Some(Armed {
        family,
        skip,
        error,
        on_fire,
    }));
}

pub(crate) fn disarm() {
    ARMED.set(None);
}

pub(crate) fn check(family: CfId) -> Result<(), StorageError> {
    let fired = ARMED.with_borrow_mut(|armed| match armed {
        Some(fault) if fault.family == family && fault.skip > 0 => {
            fault.skip -= 1;
            None
        }
        Some(fault) if fault.family == family => armed.take(),
        _ => None,
    });
    let Some(fault) = fired else {
        return Ok(());
    };
    (fault.on_fire)();
    Err(fault.error)
}
