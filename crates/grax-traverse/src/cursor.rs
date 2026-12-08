//! The live-cursor counter and the sample point: test-only evidence of how many cursors are open
//! when a write stages a mutation. Everything here exists only under `test` or the `control-test`
//! feature; a production build compiles this module empty.
//!
//! Counting is per opening thread: a guard keeps its opener's counter, so dropping it on another
//! thread still decrements the right count. V2 adds the counted cursor helper here, the one module
//! J-7 lets open cursors directly.

#[cfg(any(test, feature = "control-test"))]
use std::cell::RefCell;
#[cfg(any(test, feature = "control-test"))]
use std::sync::atomic::{AtomicUsize, Ordering};
#[cfg(any(test, feature = "control-test"))]
use std::sync::Arc;

#[cfg(any(test, feature = "control-test"))]
thread_local! {
    /// This thread's open-guard count, shared with every guard it opened.
    static LIVE: Arc<AtomicUsize> = Arc::new(AtomicUsize::new(0));
    /// This thread's sample log.
    static SAMPLES: RefCell<Vec<usize>> = const { RefCell::new(Vec::new()) };
}

/// One open cursor, counted against the thread that opened it until dropped.
///
/// `Send + Sync + 'static` with no `!Send` state, so wrapping a cursor in a guard never changes the
/// cursor's auto traits.
#[cfg(any(test, feature = "control-test"))]
#[derive(Debug)]
pub struct LiveCursorGuard {
    count: Arc<AtomicUsize>,
}

#[cfg(any(test, feature = "control-test"))]
impl LiveCursorGuard {
    /// Counts one more open cursor on the calling thread.
    pub fn open() -> Self {
        let count = LIVE.with(Arc::clone);
        count.fetch_add(1, Ordering::SeqCst);
        Self { count }
    }
}

#[cfg(any(test, feature = "control-test"))]
impl Drop for LiveCursorGuard {
    fn drop(&mut self) {
        self.count.fetch_sub(1, Ordering::SeqCst);
    }
}

/// The number of guards the calling thread has opened and not yet dropped.
#[cfg(any(test, feature = "control-test"))]
pub fn live_cursors() -> usize {
    LIVE.with(|count| count.load(Ordering::SeqCst))
}

/// Records [`live_cursors`] in the calling thread's sample log. Write operators call it at each
/// staged mutation; the samples are read back with [`take_mutation_samples`] on the same thread.
#[cfg(any(test, feature = "control-test"))]
pub fn sample_at_mutation() {
    let live = live_cursors();
    SAMPLES.with(|samples| samples.borrow_mut().push(live));
}

/// Drains the calling thread's sample log, oldest first.
#[cfg(any(test, feature = "control-test"))]
pub fn take_mutation_samples() -> Vec<usize> {
    SAMPLES.with(RefCell::take)
}

#[cfg(test)]
mod tests {
    use std::thread;

    use super::{live_cursors, sample_at_mutation, take_mutation_samples, LiveCursorGuard};

    fn assert_send_sync_static<T: Send + Sync + 'static>() {}

    #[test]
    fn guard_is_send_sync_static() {
        assert_send_sync_static::<LiveCursorGuard>();
    }

    #[test]
    fn open_increments_and_drop_decrements() {
        assert_eq!(live_cursors(), 0);
        let outer = LiveCursorGuard::open();
        assert_eq!(live_cursors(), 1);
        let inner = LiveCursorGuard::open();
        assert_eq!(live_cursors(), 2);
        drop(inner);
        assert_eq!(live_cursors(), 1);
        drop(outer);
        assert_eq!(live_cursors(), 0);
    }

    #[test]
    fn counts_are_per_thread() {
        let _a = LiveCursorGuard::open();
        let _b = LiveCursorGuard::open();
        let other = thread::spawn(|| {
            let before = live_cursors();
            let _c = LiveCursorGuard::open();
            (before, live_cursors())
        })
        .join()
        .expect("thread");
        assert_eq!(other, (0, 1));
        assert_eq!(live_cursors(), 2);
    }

    #[test]
    fn a_guard_dropped_elsewhere_decrements_its_opener() {
        let guard = LiveCursorGuard::open();
        assert_eq!(live_cursors(), 1);
        let elsewhere = thread::spawn(move || {
            drop(guard);
            live_cursors()
        })
        .join()
        .expect("thread");
        assert_eq!(elsewhere, 0, "the dropping thread's own count is untouched");
        assert_eq!(live_cursors(), 0);
    }

    #[test]
    fn samples_record_the_current_count() {
        let a = LiveCursorGuard::open();
        let b = LiveCursorGuard::open();
        sample_at_mutation();
        drop(b);
        sample_at_mutation();
        drop(a);
        sample_at_mutation();
        assert_eq!(take_mutation_samples(), [2, 1, 0]);
    }

    #[test]
    fn take_drains_the_log() {
        sample_at_mutation();
        thread::spawn(sample_at_mutation).join().expect("thread");
        assert_eq!(take_mutation_samples(), [0]);
        assert!(take_mutation_samples().is_empty());
    }
}
