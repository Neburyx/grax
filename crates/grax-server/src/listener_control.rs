//! The crate-internal, service-owned control that broadcasts a one-way stop request to registered
//! HTTP/gRPC listener serve loops (Phase 5 Slice 20.2-S3i).
//!
//! [`StopListeners::signal_stop`] is synchronous and bounded: it records and publishes the request
//! and classifies the immediate publication result, but never waits for a registered
//! [`ListenerStopReceiver`] to observe the request or for its serve loop to exit. This deliberately
//! separates D7 slot 1's synchronous stop-request publication (this module) from asynchronous
//! listener completion (the S3j/S3k serve-loop wiring and the S3t join boundary), removing the
//! current-thread deadlock risk of a slot-1 action that itself awaits listener exit.
//!
//! **Both receivers are real (Phase 5 Slice 20.2-S3k).** `StopListeners::new`, `subscribe`, and
//! `ListenerStopReceiver::wait_for_stop` are reachable from plain library construction/listener
//! code: S3j's HTTP `build_http_graceful` and S3k's gRPC `build_grpc_graceful` each register one
//! independent receiver and observe it.
//!
//! **The sender side is live in production (Phase 5 Slice 20.2-S3m, wired to a real caller by S3t).**
//! `SignalStopOutcome`, `SignalStopError`, and `StopListeners::signal_stop` are called from the real
//! D7 slot 1 shutdown action installed by `service.rs`'s `default_shutdown_coordinator`, which
//! exhaustively maps both outcome variants to success and `SignalStopError::DeliveryFailed` to a
//! typed `ShutdownActionError`. `ExecutionService::shutdown()` is that coordinator's real entry
//! point, and `crate::runtime_bridge::shutdown_and_join` is its real, live, non-test caller — so
//! this action runs on every production shutdown.

use std::fmt;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use tokio::sync::watch;

/// A cloneable handle to one service's listener stop-request channel. Clones share the same atomic
/// "successfully requested" bit and watch sender via one `Arc<StopListenersInner>` — they are not
/// independent stop requests. Cheap to clone so a later story can capture one in a `'static`
/// shutdown action without capturing the whole service.
#[derive(Clone)]
pub(crate) struct StopListeners {
    inner: Arc<StopListenersInner>,
}

struct StopListenersInner {
    /// Set exactly once, by whichever caller wins the compare-exchange in `signal_stop`. Used to
    /// classify a repeat call as `AlreadyStopped` without a second logical publication.
    stop_requested: AtomicBool,
    /// Historical channel metadata only (Phase 5 Slice 20.2-S3m) — not lifecycle state, not an
    /// active-listener count, and not a second stop authority. Set once to `true`, with
    /// `Ordering::Release`, by `subscribe()` after it creates the receiver; never reset when a
    /// receiver later drops. `signal_stop` takes an `Ordering::Acquire` snapshot of this bit
    /// BEFORE calling `send()` so it can distinguish a service that has never had a listener
    /// (benign: nothing to stop) from one whose previously registered receiver vanished (a real
    /// delivery anomaly). See `signal_stop`'s doc comment for the exact classification table and
    /// its race-free/best-effort split.
    ever_subscribed: AtomicBool,
    sender: watch::Sender<bool>,
    /// Set when the listeners' connections are to be closed as they are.
    cut: watch::Sender<bool>,
}

/// One serve loop's independently owned receiving end of the stop-request broadcast. A receiver
/// created after a successful publication still observes the retained `true` value, so a late
/// subscriber cannot miss a one-way request.
pub(crate) struct ListenerStopReceiver {
    receiver: watch::Receiver<bool>,
}

/// The immediate result of publishing a stop request. Both variants are success: the request is
/// published either way — including a never-subscribed service, whose retained request a later
/// subscriber still observes immediately. Neither reports whether any listener loop has observed
/// it or exited.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum SignalStopOutcome {
    /// This call performed the first, successful publication.
    Signalled,
    /// A prior call already published the request; this call sent no second logical stop.
    AlreadyStopped,
}

/// A failed stop-request publication: a receiver had previously registered but none remained at
/// publication time — a real delivery anomaly, distinct from a service that has never had a
/// listener (which retains `Signalled` instead; see `signal_stop`'s doc comment).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum SignalStopError {
    DeliveryFailed,
}

impl fmt::Display for SignalStopError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            SignalStopError::DeliveryFailed => {
                write!(
                    f,
                    "listener stop request could not be delivered: no registered receiver remained"
                )
            }
        }
    }
}

impl std::error::Error for SignalStopError {}

impl StopListeners {
    /// Create a fresh control with no stop requested yet. Creates a `watch` channel only — no
    /// runtime, task, thread, socket, listener, timer, join handle, mutex, or semaphore.
    pub(crate) fn new() -> Self {
        let (sender, _receiver) = watch::channel(false);
        Self {
            inner: Arc::new(StopListenersInner {
                stop_requested: AtomicBool::new(false),
                ever_subscribed: AtomicBool::new(false),
                sender,
                cut: watch::Sender::new(false),
            }),
        }
    }

    /// Close every connection of the listeners as it is, whatever it is working on: for a shutdown
    /// that has waited for them as long as it will.
    pub(crate) fn cut(&self) {
        self.inner.cut.send_replace(true);
    }

    /// Resolves once [`Self::cut`] has been called.
    pub(crate) fn cut_off(&self) -> impl std::future::Future<Output = ()> + Send + 'static {
        let mut receiver = self.inner.cut.subscribe();
        async move {
            // A control that has gone cuts nothing.
            if receiver.wait_for(|cut| *cut).await.is_err() {
                std::future::pending::<()>().await;
            }
        }
    }

    /// Register a new independent receiver. Each serve loop owns its receiver; one successful
    /// publication is visible to every registered receiver, including one subscribed after the
    /// publication (it observes the retained `true` value immediately).
    ///
    /// Creates the receiver FIRST, then stores `true` into the historical `ever_subscribed` bit
    /// with `Ordering::Release`. That order avoids a false "vanished receiver" classification
    /// while this subscription is still being established: a `signal_stop()` racing in the narrow
    /// interval before the store sees an actual receiver and its normal `send(true)` succeeds.
    pub(crate) fn subscribe(&self) -> ListenerStopReceiver {
        let receiver = self.inner.sender.subscribe();
        self.inner.ever_subscribed.store(true, Ordering::Release);
        ListenerStopReceiver { receiver }
    }

    /// Publish a one-way stop request, or classify that one was already published. Bounded and
    /// synchronous: no `.await`, `block_on`, runtime access/creation, spawn, join, listener-status
    /// read, sleep/yield, retry loop, or runtime-dependent blocking lock. Tokio watch's synchronous
    /// value publication is the whole channel operation — returning does not require the runtime to
    /// schedule a receiver.
    ///
    /// After winning the `stop_requested` compare-exchange, this loads `ever_subscribed` with
    /// `Ordering::Acquire` **before** attempting `sender.send(true)`, then classifies the first
    /// publication:
    ///
    /// | Snapshot before send | `send(true)` | Result and state |
    /// |---|---|---|
    /// | either | succeeds | `Ok(Signalled)`; existing receivers observe `true` |
    /// | `false` | fails (no receiver) | `send_replace(true)` retains the request; `Ok(Signalled)` |
    /// | `true` | fails (no receiver) | reset `stop_requested` to `false` (`Release`); `Err(DeliveryFailed)` |
    ///
    /// Taking the historical snapshot before `send` gives the operations a coherent race meaning,
    /// but only the `snapshot == true` direction is proven race-free. If the Acquire load here
    /// observes a specific `subscribe()` call's Release store, that call's receiver creation is
    /// sequenced before the store and is therefore transitively visible before the subsequent
    /// `send()`. A failed send after that `true` observation is consequently a genuine
    /// vanished-receiver anomaly, never a spurious failure caused by that subscription still being
    /// established. `ever_subscribed` is checked only BEFORE the send, not after a failed send: a
    /// receiver beginning between those two operations could otherwise turn a listener-less
    /// publication into a spurious historical failure.
    ///
    /// The converse is deliberately a best-effort, hint-level classification rather than a proven
    /// race-free result. Plain Acquire/Release does not require a signaling thread to promptly
    /// observe a causally earlier Release store by an unrelated thread when no other synchronizing
    /// edge connects the call sites. In the theoretical worst case, a stale `false` snapshot can
    /// route a genuinely previously-registered-then-vanished receiver through `send_replace(true)`
    /// and `Ok(Signalled)` instead of `Err(DeliveryFailed)`. This bounded imprecision affects only
    /// the success-versus-failure classification of that one D7 barrier: `send_replace(true)`
    /// still durably writes the retained stop value through Tokio's internally locked
    /// value/version state, so no stop request is ever lost or delayed. Tokio 1.53.1 documents its
    /// analogous `receiver_count()`/`send()` fast-path observation as a hint at
    /// `sync/watch.rs:1065`: "This is pretty much only useful as a hint anyway, so synchronization
    /// isn't critical." This design accepts the same class of classification imprecision only in
    /// this narrow stale-`false` branch.
    ///
    /// Every actual `subscribe()` call site in this codebase today (`listener.rs` and `grpc.rs`) is
    /// reached through a thread-spawn or task-scheduling boundary that establishes happens-before
    /// with later work, so this gap is not believed reachable through a current caller. That
    /// topology is supporting evidence, not a permanent design guarantee.
    ///
    /// `send_replace(true)` is limited to the failed-send branch whose pre-send snapshot is
    /// `false`. It does not mask a previously-subscribed/no-receiver anomaly after `true` was
    /// observed; only the narrow stale `false` case above can under-classify one. The existing
    /// compare-exchange and reset-and-retry behavior remain unchanged, so repeats after success are
    /// `AlreadyStopped`, while a fresh receiver after a real failure permits a later successful
    /// retry.
    pub(crate) fn signal_stop(&self) -> Result<SignalStopOutcome, SignalStopError> {
        let was_already_requested = self
            .inner
            .stop_requested
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err();
        if was_already_requested {
            return Ok(SignalStopOutcome::AlreadyStopped);
        }
        let previously_subscribed = self.inner.ever_subscribed.load(Ordering::Acquire);
        match self.inner.sender.send(true) {
            Ok(()) => Ok(SignalStopOutcome::Signalled),
            Err(_send_error) if !previously_subscribed => {
                // No receiver has ever existed: there is nothing to stop. Retain the request via
                // `send_replace` so a later subscriber still observes it immediately, and report
                // success rather than a spurious delivery failure.
                self.inner.sender.send_replace(true);
                Ok(SignalStopOutcome::Signalled)
            }
            Err(_send_error) => {
                // A receiver had previously registered but none remained to observe this
                // publication — a real delivery anomaly. Reset the flag so a later registered
                // receiver plus a retried `signal_stop()` can still succeed, rather than
                // permanently masking failed delivery as `AlreadyStopped`.
                self.inner.stop_requested.store(false, Ordering::Release);
                Err(SignalStopError::DeliveryFailed)
            }
        }
    }
}

impl ListenerStopReceiver {
    /// Resolve once a stop has been requested (or the sender has been dropped, which is treated as a
    /// request to stop rather than hanging forever). Never holds the watch borrow across `.await`.
    pub(crate) async fn wait_for_stop(&mut self) {
        loop {
            if *self.receiver.borrow_and_update() {
                return;
            }
            if self.receiver.changed().await.is_err() {
                // The sender was dropped; treat closure as a stop request.
                return;
            }
        }
    }
}

#[cfg(test)]
mod phase5_tests {
    use super::*;

    /// `signal_stop()` publishes and classifies a stop request without waiting for a
    /// listener loop to observe it or exit, on a current-thread runtime where no other task could
    /// make progress while `signal_stop()` itself runs; and a control whose last receiver was
    /// dropped before any signal reports typed delivery failure rather than either success variant.
    /// All ordering below is carried by one-shot channel state and a held latch — never by sleep,
    /// timeout-as-oracle, or elapsed duration.
    #[tokio::test(flavor = "current_thread")]
    async fn listener_stop_signal_is_nonblocking_on_current_thread() {
        // --- Part 1: successful non-blocking and idempotent path. ---
        let control = StopListeners::new();
        let mut receiver = control.subscribe();

        let (started_tx, started_rx) = tokio::sync::oneshot::channel::<()>();
        let (observed_tx, observed_rx) = tokio::sync::oneshot::channel::<()>();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel::<()>();
        let (exited_tx, mut exited_rx) = tokio::sync::oneshot::channel::<()>();

        let fake_listener = tokio::spawn(async move {
            started_tx.send(()).expect("test task still receiving");
            receiver.wait_for_stop().await;
            observed_tx.send(()).expect("test task still receiving");
            release_rx.await.expect("release sender still owned");
            exited_tx.send(()).expect("test task still receiving");
        });

        // Wait for the fake listener to actually register/enter before signaling, so the ordering
        // below is established rather than guessed from scheduling.
        started_rx.await.expect("fake listener still running");

        // The release sender is still owned and unsent at this point: `signal_stop()` returning here
        // (rather than after the fake listener exits) IS the non-blocking proof.
        assert_eq!(
            control.signal_stop(),
            Ok(SignalStopOutcome::Signalled),
            "first publication must succeed"
        );

        // Idempotent repeat before the fake listener is released: no second logical publication, and
        // still no wait for listener progress.
        assert_eq!(
            control.signal_stop(),
            Ok(SignalStopOutcome::AlreadyStopped),
            "repeat must not re-publish"
        );

        observed_rx.await.expect("fake listener still running");
        // The fake listener has observed the stop but is deterministically parked at the unreleased
        // latch, not merely presumed slow.
        assert!(matches!(
            exited_rx.try_recv(),
            Err(tokio::sync::oneshot::error::TryRecvError::Empty)
        ));

        release_tx
            .send(())
            .expect("fake listener still awaiting release");
        exited_rx
            .await
            .expect("fake listener must exit after release");
        fake_listener
            .await
            .expect("fake listener task must not panic");

        // --- Part 2: typed delivery-failure path on a separate fresh control. ---
        let failure_control = StopListeners::new();
        let failure_receiver = failure_control.subscribe();
        drop(failure_receiver);

        assert_eq!(
            failure_control.signal_stop(),
            Err(SignalStopError::DeliveryFailed),
            "first call with no receiver must fail delivery"
        );
        assert_eq!(
            failure_control.signal_stop(),
            Err(SignalStopError::DeliveryFailed),
            "repeat with no receiver must remain a delivery failure, not AlreadyStopped"
        );

        // Optional reset-and-retry proof: re-subscribing lets a later call succeed, without ever
        // having cached the earlier failure as success.
        let _failure_receiver = failure_control.subscribe();
        assert_eq!(
            failure_control.signal_stop(),
            Ok(SignalStopOutcome::Signalled),
            "retry after a fresh subscription must succeed"
        );
        assert_eq!(
            failure_control.signal_stop(),
            Ok(SignalStopOutcome::AlreadyStopped),
            "repeat after a successful retry must be idempotent"
        );
    }

    /// New S3m branch: a control that has never had a subscriber has nothing to stop, so its first
    /// `signal_stop()` must retain success (via the `send_replace(true)` fallback) rather than
    /// report `DeliveryFailed`. A subsequent late subscriber's `wait_for_stop()` resolves
    /// immediately from that retained value, and a repeat call is `AlreadyStopped`.
    #[tokio::test(flavor = "current_thread")]
    async fn listener_stop_without_subscribers_is_retained() {
        let control = StopListeners::new();

        assert_eq!(
            control.signal_stop(),
            Ok(SignalStopOutcome::Signalled),
            "a never-subscribed control must retain the request as a successful publication"
        );

        let mut late_receiver = control.subscribe();
        late_receiver.wait_for_stop().await;

        assert_eq!(
            control.signal_stop(),
            Ok(SignalStopOutcome::AlreadyStopped),
            "repeat must not re-publish"
        );
    }
}
