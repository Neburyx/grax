//! How long a connection may go with no request in progress: from its accept to its first one, from
//! the end of one to the next, and, for HTTP/1, from the start of a further request head until the
//! server has the request. Past any of these it is closed as it is to make room for another.
//!
//! An HTTP/1 request head that started to arrive while a request was still in progress, and every
//! HTTP/2 head, has the idle limit only.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::Context;
use std::time::Duration;

use tokio::time::{Instant, Sleep};

use crate::connections::{Connections, Gate};

#[derive(Clone, Copy)]
pub(crate) struct Limits {
    /// From the accept to the first request.
    pub(crate) first_request: Duration,
    /// From the end of a request to the next.
    pub(crate) idle: Duration,
    /// From the first byte of a further HTTP/1 request head to the request.
    pub(crate) head: Duration,
    /// From a request head to the end of its body: see [`crate::request_body`].
    pub(crate) body: Duration,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            first_request: Duration::from_secs(10),
            idle: Duration::from_secs(300),
            head: Duration::from_secs(10),
            body: Duration::from_secs(60),
        }
    }
}

/// The limit a connection passed.
#[derive(Clone, Copy)]
pub(crate) enum Limit {
    FirstRequest,
    Idle,
    Head,
}

/// The clock of one connection, polled by what drives it.
pub(crate) struct Clock {
    connections: Arc<Connections>,
    accepted: Instant,
    /// Since when bytes have been arriving with no request in progress.
    head_since: Option<Instant>,
    timer: Option<Pin<Box<Sleep>>>,
}

impl Clock {
    pub(crate) fn new(connections: Arc<Connections>) -> Self {
        Self {
            connections,
            accepted: Instant::now(),
            head_since: None,
            timer: None,
        }
    }

    /// The client has sent something.
    pub(crate) fn read(&mut self, gate: &Gate) {
        if gate.calls() == 0 {
            self.head_since.get_or_insert_with(Instant::now);
        }
    }

    /// The server has written: what had arrived has its answer, counted as a request or not.
    pub(crate) fn wrote(&mut self) {
        self.head_since = None;
    }

    /// Close the connection if one of its limits has passed, else set a wake for the next.
    pub(crate) fn poll(&mut self, cx: &mut Context<'_>, gate: &Gate, multiplexed: bool) {
        let Some((since, requested)) = gate.without_a_call() else {
            self.head_since = None;
            return;
        };
        let limits = self.connections.limits;
        let (mut due, mut limit) = if requested {
            (since + limits.idle, Limit::Idle)
        } else {
            (self.accepted + limits.first_request, Limit::FirstRequest)
        };
        // Before the first request its limit is the nearer one, so a head needs none of its own.
        let head = self.head_since.filter(|_| requested && !multiplexed);
        if let Some(head_due) = head.map(|head| head + limits.head) {
            if head_due < due {
                (due, limit) = (head_due, Limit::Head);
            }
        }
        if Instant::now() < due {
            let timer = self
                .timer
                .get_or_insert_with(|| Box::pin(tokio::time::sleep_until(due)));
            if timer.deadline() != due {
                timer.as_mut().reset(due);
            }
            if timer.as_mut().poll(cx).is_pending() {
                return;
            }
        }
        // Refused if a request has come and gone since the time was read.
        if gate.close(Some(since)) {
            self.connections.timed_out(limit);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::task::{Poll, Waker};

    use tokio::time::advance;

    use super::*;

    const SECOND: Duration = Duration::from_secs(1);

    /// A connection just accepted: its gate and its clock.
    fn accepted() -> (Arc<Gate>, Clock, impl FnMut(&mut Clock, bool) -> bool) {
        let connections = Connections::new(1);
        let (slot, admitted) = connections.admit().expect("room");
        let gate = admitted.gate();
        let clock = Clock::new(connections);
        let looked = Arc::clone(&gate);
        let open = move |clock: &mut Clock, multiplexed| {
            let _kept = &slot;
            let mut cx = Context::from_waker(Waker::noop());
            clock.poll(&mut cx, &looked, multiplexed);
            looked.closed_at().is_none()
        };
        (gate, clock, open)
    }

    fn request(gate: &Gate) {
        assert!(gate.enter());
        gate.leave();
    }

    #[tokio::test(start_paused = true)]
    async fn a_connection_that_sends_no_request_is_closed_at_its_limit() {
        let (_gate, mut clock, mut open) = accepted();
        advance(9 * SECOND).await;
        assert!(open(&mut clock, false));
        advance(SECOND).await;
        assert!(!open(&mut clock, false));
    }

    #[tokio::test(start_paused = true)]
    async fn the_idle_time_runs_from_the_end_of_a_request_and_not_during_one() {
        let (gate, mut clock, mut open) = accepted();
        assert!(gate.enter());
        advance(3600 * SECOND).await;
        assert!(open(&mut clock, false), "closed with a request in progress");
        gate.leave();
        advance(299 * SECOND).await;
        assert!(open(&mut clock, false));
        advance(SECOND).await;
        assert!(!open(&mut clock, false));
    }

    /// The last request ends between two looks, with nothing else to bring the driver back.
    #[tokio::test(start_paused = true)]
    async fn the_end_of_the_last_request_wakes_the_driver_to_set_the_idle_time() {
        let (gate, mut clock, _) = accepted();
        assert!(gate.enter());
        let watched = Arc::clone(&gate);
        let driver = tokio::spawn(std::future::poll_fn(move |cx| {
            watched.watch(cx);
            clock.poll(cx, &watched, false);
            match watched.closed_at() {
                Some(_) => Poll::Ready(()),
                None => Poll::Pending,
            }
        }));
        tokio::task::yield_now().await;
        gate.leave();
        let closed = tokio::time::timeout(3600 * SECOND, driver).await;
        closed.expect("it was never closed").expect("the driver");
    }

    #[tokio::test(start_paused = true)]
    async fn a_further_http1_head_has_its_own_limit_until_the_server_has_it() {
        for (multiplexed, answered, kept) in [
            (false, false, false),
            (true, false, true),
            (false, true, true),
        ] {
            let (gate, mut clock, mut open) = accepted();
            request(&gate);
            advance(20 * SECOND).await;
            clock.read(&gate);
            if answered {
                clock.wrote();
            }
            advance(9 * SECOND).await;
            clock.read(&gate);
            assert!(open(&mut clock, multiplexed));
            advance(SECOND).await;
            assert_eq!(open(&mut clock, multiplexed), kept);
        }
        // What arrives during a request is not a head of the next.
        let (gate, mut clock, mut open) = accepted();
        assert!(gate.enter());
        clock.read(&gate);
        gate.leave();
        advance(20 * SECOND).await;
        assert!(open(&mut clock, false));
    }
}
