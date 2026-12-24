//! The worker's failed ticks, published so that the count and the back-off are read together.

use std::sync::atomic::{AtomicU64, Ordering};

/// The scheduler's failed ticks as of one moment.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SchedulerObservation {
    /// Consecutive failed ticks since the last successful one.
    pub consecutive_failures: u64,
    /// Whether the delay chosen after the latest failed tick, before jitter, was the configured
    /// maximum.
    pub backoff_at_ceiling: bool,
}

/// The count shifted over the flag, in one atomic. Only the worker writes it.
#[derive(Debug, Default)]
pub(super) struct FailureStreak(AtomicU64);

impl FailureStreak {
    pub(super) fn failed(&self, at_ceiling: bool) {
        let count = self.load(Ordering::Acquire) + 1;
        self.0
            .store(count << 1 | u64::from(at_ceiling), Ordering::Release);
    }

    pub(super) fn succeeded(&self) {
        self.0.store(0, Ordering::Release);
    }

    /// The count alone.
    pub(super) fn load(&self, order: Ordering) -> u64 {
        self.0.load(order) >> 1
    }

    pub(super) fn observe(&self) -> SchedulerObservation {
        let packed = self.0.load(Ordering::Acquire);
        SchedulerObservation {
            consecutive_failures: packed >> 1,
            backoff_at_ceiling: packed & 1 == 1,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{FailureStreak, SchedulerObservation};

    #[test]
    fn the_count_and_the_flag_are_one_reading_and_success_clears_both() {
        let streak = FailureStreak::default();
        let seen = |consecutive_failures, backoff_at_ceiling| SchedulerObservation {
            consecutive_failures,
            backoff_at_ceiling,
        };
        assert_eq!(streak.observe(), seen(0, false));
        streak.failed(false);
        assert_eq!(streak.observe(), seen(1, false));
        streak.failed(true);
        streak.failed(true);
        assert_eq!(streak.observe(), seen(3, true));
        streak.succeeded();
        assert_eq!(streak.observe(), seen(0, false));
    }
}
