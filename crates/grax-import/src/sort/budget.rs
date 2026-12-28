//! One count of bytes for everything that holds memory.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use grax_core::{CancelWaker, CancellationToken};

use super::SortError;

/// Cloning shares the count. A user reserves all it needs in one call and splits the [`Grant`];
/// one that reserves again while it holds a grant can wait for itself.
#[derive(Clone)]
pub struct Budget(Arc<Shared>);

struct Shared {
    total: usize,
    state: Mutex<State>,
}

struct State {
    free: usize,
    /// Those waiting, served in the order they came, so that a large one is not passed over.
    queue: VecDeque<(u64, CancelWaker)>,
    next: u64,
}

impl Shared {
    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl State {
    fn wake_first(&self) {
        if let Some((_, waker)) = self.queue.front() {
            waker.wake();
        }
    }
}

impl Budget {
    pub fn new(total: usize) -> Self {
        let state = State {
            free: total,
            queue: VecDeque::new(),
            next: 0,
        };
        Self(Arc::new(Shared {
            total,
            state: Mutex::new(state),
        }))
    }

    #[cfg(test)]
    pub fn total(&self) -> usize {
        self.0.total
    }

    pub fn free(&self) -> usize {
        self.0.state().free
    }

    #[cfg(test)]
    pub(super) fn waiting(&self) -> usize {
        self.0.state().queue.len()
    }

    /// Waits until `bytes` are free. More than the whole budget is refused at once.
    pub fn reserve(&self, bytes: usize, cancel: &CancellationToken) -> Result<Grant, SortError> {
        if bytes > self.0.total {
            return Err(SortError::Budget {
                needed: bytes,
                available: self.0.total,
            });
        }
        let waker = CancelWaker::new();
        let _subscription = cancel.subscribe(waker.clone());
        let mut state = self.0.state();
        let ticket = state.next;
        state.next += 1;
        state.queue.push_back((ticket, waker.clone()));
        loop {
            if cancel.is_cancelled() {
                state.queue.retain(|&(waiting, _)| waiting != ticket);
                state.wake_first();
                return Err(SortError::Cancelled);
            }
            let first = state.queue.front().map(|&(waiting, _)| waiting);
            if first == Some(ticket) && state.free >= bytes {
                state.queue.pop_front();
                state.free -= bytes;
                state.wake_first();
                return Ok(Grant {
                    budget: self.clone(),
                    bytes,
                });
            }
            drop(state);
            // The waker remembers a wake that comes before the wait.
            waker.wait(None);
            state = self.0.state();
        }
    }
}

/// Reserved bytes, given back when dropped.
pub struct Grant {
    budget: Budget,
    bytes: usize,
}

impl Grant {
    pub fn bytes(&self) -> usize {
        self.bytes
    }

    /// Moves `bytes` of this grant into one of their own, if it has that many.
    pub fn split(&mut self, bytes: usize) -> Option<Grant> {
        self.bytes = self.bytes.checked_sub(bytes)?;
        Some(Grant {
            budget: self.budget.clone(),
            bytes,
        })
    }
}

impl Drop for Grant {
    fn drop(&mut self) {
        let mut state = self.budget.0.state();
        state.free += self.bytes;
        state.wake_first();
    }
}
