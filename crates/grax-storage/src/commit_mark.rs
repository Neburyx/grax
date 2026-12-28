//! Tells a caller that runs writes on a thread of its own whether the engine's commit was ever
//! begun for them, also when that thread panics and no result comes back.

use std::cell::RefCell;
use std::marker::PhantomData;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

thread_local! {
    static WATCHED: RefCell<Vec<CommitMark>> = const { RefCell::new(Vec::new()) };
}

/// Raised immediately before the engine's commit of a watched write transaction and never lowered.
/// Raised means the writes may be stored; lowered means they are not.
#[doc(hidden)]
#[derive(Clone, Debug, Default)]
pub struct CommitMark(Arc<AtomicBool>);

impl CommitMark {
    pub fn is_raised(&self) -> bool {
        self.0.load(Ordering::Acquire)
    }
}

/// Watches this thread's commits until dropped, an unwind included.
#[doc(hidden)]
#[must_use]
pub struct CommitWatch {
    previous: Vec<CommitMark>,
    /// The watch belongs to the thread that made it.
    _thread: PhantomData<*const ()>,
}

/// Have every commit this thread begins raise `marks`, in place of whatever was watched before,
/// which is watched again once the returned guard drops.
#[doc(hidden)]
pub fn watch_commits(marks: Vec<CommitMark>) -> CommitWatch {
    CommitWatch {
        previous: WATCHED.with(|watched| watched.replace(marks)),
        _thread: PhantomData,
    }
}

impl Drop for CommitWatch {
    fn drop(&mut self) {
        let previous = std::mem::take(&mut self.previous);
        let _ = WATCHED.try_with(|watched| watched.replace(previous));
    }
}

/// Called at the commit boundary. It allocates nothing and cannot fail.
pub(crate) fn raise() {
    let _ = WATCHED.try_with(|watched| {
        for mark in watched.borrow().iter() {
            mark.0.store(true, Ordering::Release);
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_nested_watch_restores_the_one_before_it() {
        let (outer, inner, later) = (
            CommitMark::default(),
            CommitMark::default(),
            CommitMark::default(),
        );
        let watching = watch_commits(vec![outer.clone()]);
        let nested = watch_commits(vec![inner.clone()]);
        raise();
        assert!(inner.is_raised() && !outer.is_raised());
        drop(nested);
        raise();
        assert!(outer.is_raised());
        drop(watching);
        let unwound = std::panic::catch_unwind(|| {
            let _watching = watch_commits(vec![later.clone()]);
            panic!("unwind through a watch");
        });
        assert!(unwound.is_err());
        raise();
        assert!(!later.is_raised());
    }
}
