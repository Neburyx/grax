//! Ending the background threads of a service: the stop is sent without waiting, and the wait for
//! the threads is bounded.

use std::sync::{
    atomic::{AtomicBool, Ordering},
    mpsc::{Receiver, RecvTimeoutError},
    Mutex, MutexGuard, OnceLock, PoisonError,
};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

/// How old a call under way may be for a dropped service to still wait it out. A sound one ends
/// well within it, so that the database is free once the service is gone; an older one is not
/// waited for.
pub(crate) const DROP_GRACE: Duration = Duration::from_secs(1);

struct Running<S> {
    signal: S,
    /// Closed once every thread has ended.
    ended: Receiver<()>,
    handles: Vec<JoinHandle<()>>,
}

/// The threads of one owner, and the signal of type `S` that ends them.
pub(crate) struct StopJoin<S> {
    /// How long after the stop was asked for a join may wait.
    join_limit: Duration,
    stopped_at: OnceLock<Instant>,
    /// A join has waited its limit: a drop does not wait again.
    gave_up: AtomicBool,
    running: Mutex<Option<Running<S>>>,
}

impl<S> StopJoin<S> {
    /// With no thread yet, which a join finds ended.
    pub(crate) fn new(join_limit: Duration) -> Self {
        StopJoin {
            join_limit,
            stopped_at: OnceLock::new(),
            gave_up: AtomicBool::new(false),
            running: Mutex::new(None),
        }
    }

    fn running(&self) -> MutexGuard<'_, Option<Running<S>>> {
        self.running.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Takes the threads that were started. `ended` closes once all of them have ended.
    pub(crate) fn started(
        &self,
        signal: S,
        ended: Receiver<()>,
        handles: impl Into<Vec<JoinHandle<()>>>,
    ) {
        *self.running() = Some(Running {
            signal,
            ended,
            handles: handles.into(),
        });
    }

    /// Has `send` ask the threads to end, without waiting for them.
    pub(crate) fn stop(&self, send: impl FnOnce(&S)) {
        self.stopped_at.get_or_init(Instant::now);
        // A join holds this lock only after a stop has been sent.
        if let Ok(running) = self.running.try_lock() {
            if let Some(running) = &*running {
                send(&running.signal);
            }
        }
    }

    /// Waits for the threads, until the limit after the stop was first asked for. The caller has
    /// asked for it. `None` if they have not all ended, else whether one of them had panicked.
    pub(crate) fn join(&self) -> Option<bool> {
        let asked = *self.stopped_at.get_or_init(Instant::now);
        let ended = self.collect(self.join_limit.saturating_sub(asked.elapsed()));
        if ended.is_none() {
            self.gave_up.store(true, Ordering::SeqCst);
        }
        ended
    }

    /// The wait of a drop, which has asked the threads to end. It waits out a call that began at
    /// `under_way` only while that call is young, and not at all after a join has given up.
    pub(crate) fn wait_at_drop(&self, under_way: impl FnOnce() -> Option<Instant>) {
        if self.gave_up.load(Ordering::SeqCst) {
            return;
        }
        let age = under_way().map_or(Duration::ZERO, |since| since.elapsed());
        self.collect(DROP_GRACE.saturating_sub(age));
    }

    fn collect(&self, wait: Duration) -> Option<bool> {
        let mut running = self.running();
        let Some(threads) = &*running else {
            return Some(false);
        };
        if threads.ended.recv_timeout(wait) != Err(RecvTimeoutError::Disconnected) {
            return None;
        }
        let mut panicked = false;
        for handle in running.take().into_iter().flat_map(|ended| ended.handles) {
            panicked |= handle.join().is_err();
        }
        Some(panicked)
    }
}
