//! The database's pause of its index scheduler, and its seal for shutdown. The gate belongs to the
//! database, not to a scheduler, so one spawned or replaced while a pause is held, or after the
//! seal, waits as well.

use grax_core::{CancelWaker, CancellationToken};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::Instant;

/// Its lock is a leaf: nothing else is locked, waited for or subscribed under it. The one cancel
/// made under it, in [`SchedulerGate::hold`], is of a tick's token, which carries engine wakers
/// only; otherwise only a waker's own latch is taken there.
#[derive(Default)]
pub(crate) struct SchedulerGate {
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    /// Pauses held now; no tick starts while there is one.
    holders: u32,
    /// The database is shutting down; no tick starts again.
    sealed: bool,
    /// A pause has cancelled a tick or turned the worker away, so the end of the last one wakes it.
    owed: bool,
    /// The tick in progress: its scheduler and its token.
    running: Option<(u64, CancellationToken)>,
    /// Pause callers waiting for the tick to end, each with a waker of its own, since a wait
    /// consumes the latch.
    waiters: Vec<(u64, CancelWaker)>,
    next_ticket: u64,
    /// Times a pause caller has looked for the tick's end.
    #[cfg(test)]
    looks: u64,
}

/// What a worker is told when it asks to run a tick.
pub(crate) enum Entry<'a> {
    /// The scheduler is stopping.
    Exit,
    /// A pause is held, or the database is sealed.
    Paused,
    Run(TickGuard<'a>),
}

/// One tick in progress. Dropping it, also on unwind, ends the tick and wakes the pause callers.
pub(crate) struct TickGuard<'a> {
    gate: &'a SchedulerGate,
    token: CancellationToken,
}

impl TickGuard<'_> {
    /// Cancelled by a pause or by the scheduler's shutdown; new for every tick.
    pub(crate) fn token(&self) -> &CancellationToken {
        &self.token
    }
}

impl Drop for TickGuard<'_> {
    fn drop(&mut self) {
        let mut state = self.gate.lock();
        state.running = None;
        for (_, waiter) in &state.waiters {
            waiter.wake();
        }
    }
}

/// Why a wait for the tick to end gave up.
pub(crate) enum PauseWait {
    Cancelled,
    Expired,
}

impl SchedulerGate {
    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// `stop` is read under the lock, so a stop asked before this is either seen here or finds
    /// the tick's token stored for [`Self::interrupt`].
    pub(crate) fn enter(&self, id: u64, stop: &AtomicBool) -> Entry<'_> {
        let mut state = self.lock();
        if stop.load(Ordering::Acquire) {
            return Entry::Exit;
        }
        if state.holders > 0 || state.sealed {
            // Under the lock of the decision, so the release that follows sees it.
            state.owed = true;
            return Entry::Paused;
        }
        let token = CancellationToken::new();
        state.running = Some((id, token.clone()));
        Entry::Run(TickGuard { gate: self, token })
    }

    /// Cancels the running tick if it is the one of the scheduler `id`.
    pub(crate) fn interrupt(&self, id: u64) {
        let token = match &self.lock().running {
            Some((running, token)) if *running == id => Some(token.clone()),
            _ => None,
        };
        if let Some(token) = token {
            token.cancel();
        }
    }

    /// Adds a pause and cancels the running tick, whichever scheduler's it is. The tick may still
    /// be running on return: see [`Self::wait_idle`].
    pub(crate) fn hold(&self) {
        let mut state = self.lock();
        state.holders += 1;
        // Cancelled under the lock, so no one sees the pause while the tick is not yet cancelled.
        if let Some((_, token)) = &state.running {
            token.cancel();
            state.owed = true;
        }
    }

    /// No tick starts from now on. A tick in progress is not cancelled and nobody is woken; a
    /// stop still ends a parked worker, which [`Self::enter`] answers first.
    pub(crate) fn seal(&self) {
        self.lock().sealed = true;
    }

    /// Ends one pause; true when none is left and the worker is owed a wake.
    pub(crate) fn release(&self) -> bool {
        let mut state = self.lock();
        state.holders -= 1;
        state.holders == 0 && std::mem::take(&mut state.owed)
    }

    pub(crate) fn paused(&self) -> bool {
        self.lock().holders > 0
    }

    /// Waits until no tick is running, until `deadline` (never, for `None`) or until `stop` is
    /// cancelled, which wins over the other two. A tick found absent at the first look passes even
    /// after the deadline. Once the call has waited, a passed deadline refuses it, even if the tick
    /// ended just before.
    pub(crate) fn wait_idle(
        &self,
        deadline: Option<Instant>,
        stop: Option<&CancellationToken>,
    ) -> Result<(), PauseWait> {
        let waker = CancelWaker::new();
        let ticket = {
            let mut state = self.lock();
            state.next_ticket += 1;
            let ticket = state.next_ticket;
            state.waiters.push((ticket, waker.clone()));
            ticket
        };
        // Subscribed before the first look at the token, so a cancellation cannot be missed.
        let _subscription = stop.map(|stop| stop.subscribe(waker.clone()));
        let mut waited = false;
        let result = loop {
            let state = self.lock();
            if stop.is_some_and(CancellationToken::is_cancelled) {
                break Err(PauseWait::Cancelled);
            }
            let left = deadline.map(|deadline| deadline.saturating_duration_since(Instant::now()));
            let expired = left.is_some_and(|left| left.is_zero());
            #[cfg(test)]
            let state = {
                let mut state = state;
                state.looks += 1;
                state
            };
            if state.running.is_none() && !(waited && expired) {
                break Ok(());
            }
            if expired {
                break Err(PauseWait::Expired);
            }
            drop(state);
            waker.wait(left);
            waited = true;
        };
        self.lock().waiters.retain(|(held, _)| *held != ticket);
        result
    }
}

#[cfg(test)]
mod tests {
    use super::{Entry, PauseWait, SchedulerGate};
    use std::sync::atomic::AtomicBool;
    use std::time::{Duration, Instant};

    #[test]
    fn a_stopping_scheduler_enters_no_tick() {
        let gate = SchedulerGate::default();
        assert!(matches!(gate.enter(1, &AtomicBool::new(true)), Entry::Exit));
    }

    #[test]
    fn a_sealed_gate_enters_no_tick_and_still_lets_a_stopping_scheduler_leave() {
        let gate = SchedulerGate::default();
        gate.seal();
        assert!(!gate.paused());
        assert!(matches!(
            gate.enter(1, &AtomicBool::new(false)),
            Entry::Paused
        ));
        assert!(matches!(gate.enter(1, &AtomicBool::new(true)), Entry::Exit));
    }

    #[test]
    fn a_finished_wait_leaves_no_waiter_behind() {
        let gate = SchedulerGate::default();
        assert!(gate.wait_idle(None, None).is_ok());
        assert!(gate.lock().waiters.is_empty());
    }

    #[test]
    fn a_tick_that_ends_after_the_deadline_refuses_the_caller_that_waited() {
        let gate = SchedulerGate::default();
        let Entry::Run(tick) = gate.enter(1, &AtomicBool::new(false)) else {
            panic!("a new gate runs a tick");
        };
        let deadline = Instant::now() + Duration::from_millis(200);
        std::thread::scope(|scope| {
            let waiter = scope.spawn(|| gate.wait_idle(Some(deadline), None));
            let mut state = loop {
                let state = gate.lock();
                if state.looks > 0 {
                    break state;
                }
                drop(state);
                std::thread::yield_now();
            };
            // The caller has seen the tick running and cannot look again while this lock is held,
            // so it next looks after the deadline, at a tick that has ended.
            std::thread::sleep(deadline.saturating_duration_since(Instant::now()));
            state.running = None;
            drop(state);
            assert!(matches!(waiter.join().unwrap(), Err(PauseWait::Expired)));
        });
        drop(tick);
    }

    #[test]
    fn one_of_two_pauses_ending_leaves_the_scheduler_paused() {
        let gate = SchedulerGate::default();
        gate.hold();
        gate.hold();
        assert!(!gate.release());
        assert!(gate.paused());
        assert!(matches!(
            gate.enter(1, &AtomicBool::new(false)),
            Entry::Paused
        ));
    }
}
