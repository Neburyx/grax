//! A panic on a thread that works for another, caught there and raised again on the thread that
//! asked, so that everything that looks at a panic sees one of that thread.
//!
//! With `panic = "abort"` the process ends before the panic is raised again, and a hook as below
//! has said nothing of it.
//!
//! A panic hook has two things to do: nothing where [`held`] takes the panic, and elsewhere to
//! prefer [`raised_from`] to the location the hook is given.

use std::cell::{Cell, RefCell};
use std::panic::{catch_unwind, AssertUnwindSafe};

thread_local! {
    static HOLDING: Cell<bool> = const { Cell::new(false) };
    static LOCATION: RefCell<Option<String>> = const { RefCell::new(None) };
}

/// Where the panic that [`hold`] caught was, if a hook said.
#[derive(Debug)]
pub struct Caught(Option<String>);

/// Runs `work` on a thread of its own and catches its panic, for [`raise`]. What `work` shares
/// with other threads is not to be used further after a panic.
pub fn hold<T>(work: impl FnOnce() -> T) -> Result<T, Caught> {
    let earlier = HOLDING.replace(true);
    let result = catch_unwind(AssertUnwindSafe(work));
    HOLDING.set(earlier);
    // Taken either way: what was caught inside `work` is not to be found by a later panic.
    let location = LOCATION.take();
    result.map_err(|_payload| Caught(location))
}

/// Raises the caught panic on this thread. The hook runs as for any panic of this thread; the
/// message is not the one of the caught panic, which may quote a statement's values.
pub fn raise(caught: Caught) -> ! {
    LOCATION.set(caught.0);
    panic!("a query thread panicked")
}

/// For a panic hook: whether the panic under way is one that [`hold`] takes, keeping `location`
/// for where it is raised again.
pub fn held(location: impl FnOnce() -> Option<String>) -> bool {
    let holding = HOLDING.try_with(Cell::get).unwrap_or(false);
    if holding {
        let _ = LOCATION.try_with(|kept| kept.replace(location()));
    }
    holding
}

/// For a panic hook: where the panic that [`raise`] is raising was.
pub fn raised_from() -> Option<String> {
    LOCATION.try_with(RefCell::take).ok().flatten()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_hold_inside_another_leaves_it_and_no_location_behind() {
        let caught = hold(|| {
            hold(|| ()).unwrap();
            // As a hook does for a panic that is caught again inside the work.
            assert!(held(|| Some("inside".to_owned())));
        });
        assert!(caught.is_ok());
        assert!(!held(|| None));
        assert_eq!(raised_from(), None);
    }
}
