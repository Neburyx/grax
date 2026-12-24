//! The request that asks a host run to stop.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use tokio::sync::watch;

/// Asks a host run to stop. Clones share one state, and a request is never lost or undone.
///
/// Give a clone to [`HostInput::with_stop`](crate::HostInput::with_stop) and keep one to call
/// [`request`](HostStop::request) on.
#[derive(Clone, Debug, Default)]
pub struct HostStop(Arc<State>);

#[derive(Debug, Default)]
struct State {
    /// How many times a stop was asked for.
    requests: watch::Sender<u32>,
    repeat_claimed: AtomicBool,
}

impl HostStop {
    /// A handle nothing has asked to stop.
    pub fn new() -> Self {
        Self::default()
    }

    /// Ask for a stop. It needs no runtime, and may be called before anything listens.
    pub fn request(&self) {
        self.0
            .requests
            .send_modify(|count| *count = count.saturating_add(1));
    }

    /// Whether a stop has been asked for.
    pub fn is_requested(&self) -> bool {
        *self.0.requests.borrow() >= 1
    }

    /// Whether a stop has been asked for more than once.
    pub fn is_repeated(&self) -> bool {
        *self.0.requests.borrow() >= 2
    }

    /// Wait until a stop has been asked for.
    #[allow(dead_code)] // the host's wait for a stop is not built yet
    pub(crate) async fn requested(&self) {
        self.reached(1).await;
    }

    /// Wait until a stop has been asked for a second time.
    #[allow(dead_code)] // the host's wait for a stop is not built yet
    pub(crate) async fn repeated(&self) {
        self.reached(2).await;
    }

    /// True for one caller, once a stop has been asked for a second time: the one to report it.
    #[allow(dead_code)] // the host's wait for a stop is not built yet
    pub(crate) fn claim_repeat_notice(&self) -> bool {
        self.is_repeated() && !self.0.repeat_claimed.swap(true, Ordering::SeqCst)
    }

    /// How many handles share the state.
    #[cfg(all(test, unix))]
    pub(super) fn shares(&self) -> usize {
        Arc::strong_count(&self.0)
    }

    async fn reached(&self, requests: u32) {
        let mut count = self.0.requests.subscribe();
        // The sender is held here, so the wait cannot find it gone.
        let _ = count.wait_for(|&count| count >= requests).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::future::Future;
    use std::pin::{pin, Pin};
    use std::task::{Context, Poll, Waker};

    fn poll<F: Future>(future: &mut Pin<&mut F>) -> Poll<F::Output> {
        future
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
    }

    #[test]
    fn a_request_made_before_the_wait_is_seen() {
        let stop = HostStop::new();
        let mut early = pin!(stop.requested());
        assert!(poll(&mut early).is_pending());
        assert!(!stop.is_requested());

        stop.request();

        assert!(stop.is_requested());
        assert!(poll(&mut early).is_ready());
        assert!(poll(&mut pin!(stop.requested())).is_ready());
    }

    #[test]
    fn a_second_request_is_claimed_once() {
        let stop = HostStop::new();
        let other = stop.clone();
        let mut second = pin!(stop.repeated());

        other.request();
        assert!(!stop.is_repeated());
        assert!(poll(&mut second).is_pending());
        assert!(!stop.claim_repeat_notice());

        other.request();
        assert!(stop.is_repeated());
        assert!(poll(&mut second).is_ready());
        assert!(other.claim_repeat_notice());
        assert!(!stop.claim_repeat_notice());

        stop.request();
        assert!(!other.claim_repeat_notice());
    }
}
