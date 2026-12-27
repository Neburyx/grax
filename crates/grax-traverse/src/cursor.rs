//! Counted cursors and the live-cursor counter.
//!
//! [`Counted`] and its openers are the only place `src/` may open a storage cursor or a topology
//! stream (J-7). They are always compiled; in a production build `Counted` holds just the cursor.
//! The counter items (the guard, `live_cursors` and the sample point) exist only under `test` or
//! the `control-test` feature.
//!
//! Counting is per opening thread: a guard keeps its opener's counter, so dropping it on another
//! thread still decrements the right count.

use grax_core::{Direction, LabelId, MemoryGovernor, NodeId, RelTypeId};
use grax_storage::{IndexReadProduct, StorageError, TraversalScanProduct};
use grax_topology::{Share, Topology, TopologyError};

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

/// A cursor counted as live from [`Counted::new`] until it is dropped. Built only after a
/// successful open, so a refused open counts nothing.
pub(crate) struct Counted<C> {
    cursor: C,
    #[cfg(any(test, feature = "control-test"))]
    _live: LiveCursorGuard,
}

impl<C> Counted<C> {
    pub(crate) fn new(cursor: C) -> Self {
        Self {
            cursor,
            #[cfg(any(test, feature = "control-test"))]
            _live: LiveCursorGuard::open(),
        }
    }
}

impl<C: Iterator> Iterator for Counted<C> {
    type Item = C::Item;

    fn next(&mut self) -> Option<C::Item> {
        self.cursor.next()
    }
}

/// Every live node, in storage order.
pub(crate) fn all_nodes<'r, R: TraversalScanProduct>(
    read: &'r R,
    governor: Option<&MemoryGovernor>,
) -> Result<Counted<R::NodeCursor<'r>>, StorageError> {
    read.all_nodes_cursor(governor).map(Counted::new)
}

/// Every node carrying `label`, in storage order.
pub(crate) fn label<'r, R: IndexReadProduct>(
    read: &'r R,
    label: LabelId,
    governor: Option<&MemoryGovernor>,
) -> Result<Counted<R::LabelCursor<'r>>, StorageError> {
    read.label_cursor(label.get(), governor).map(Counted::new)
}

/// `node`'s relationships in `direction`, optionally of one type, in the topology's order.
pub(crate) fn adjacent<'t, T: Topology + ?Sized>(
    topology: &'t T,
    node: NodeId,
    direction: Direction,
    rel_type: Option<RelTypeId>,
) -> Result<Counted<T::Neighbors<'t>>, TopologyError> {
    topology
        .neighbors(node, direction, rel_type)
        .map(Counted::new)
}

/// As [`adjacent`], for one source of an expansion that holds `share`.
pub(crate) fn adjacent_sharing<'t, T: Topology + ?Sized>(
    topology: &'t T,
    share: &mut Share,
    node: NodeId,
    direction: Direction,
    rel_type: Option<RelTypeId>,
) -> Result<Counted<T::Neighbors<'t>>, TopologyError> {
    topology
        .neighbors_sharing(share, node, direction, rel_type)
        .map(Counted::new)
}

/// The relationships joining `from` and `into` in `direction`, optionally of one type.
pub(crate) fn connecting<'t, T: Topology + ?Sized>(
    topology: &'t T,
    from: NodeId,
    into: NodeId,
    direction: Direction,
    rel_type: Option<RelTypeId>,
) -> Result<Counted<T::Neighbors<'t>>, TopologyError> {
    topology
        .edges_between(from, into, direction, rel_type)
        .map(Counted::new)
}

#[cfg(test)]
mod tests {
    use std::thread;

    use super::{
        live_cursors, sample_at_mutation, take_mutation_samples, Counted, LiveCursorGuard,
    };

    fn assert_send_sync_static<T: Send + Sync + 'static>() {}

    fn assert_send<T: Send>() {}

    /// Compiles only if `Counted<C>: Send` for every `C: Send`.
    fn counted_is_send_for<C: Send>() {
        assert_send::<Counted<C>>();
    }

    #[test]
    fn counted_is_send_when_its_cursor_is() {
        counted_is_send_for::<std::vec::IntoIter<u64>>();
    }

    #[test]
    fn counted_counts_while_live_and_delegates() {
        assert_eq!(live_cursors(), 0);
        let mut counted = Counted::new(vec![1, 2].into_iter());
        assert_eq!(live_cursors(), 1);
        assert_eq!(counted.next(), Some(1));
        assert_eq!(counted.next(), Some(2));
        assert_eq!(counted.next(), None);
        assert_eq!(live_cursors(), 1, "exhaustion alone does not release it");
        drop(counted);
        assert_eq!(live_cursors(), 0);
    }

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
