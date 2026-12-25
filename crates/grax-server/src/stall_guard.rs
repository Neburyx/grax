//! Releasing a streamed read whose client no longer takes the response.
//!
//! A transport asks a response body for its next piece only when it has room to send one, so a
//! client that stops reading stops the polls, and nothing the body does inside them can end the
//! read. [`Guarded`] therefore keeps the read where a timer task of its own can take it: once a
//! piece has been waiting to be taken for too long, the task records why the read ended, keeps the
//! few bytes that say so, and drops the read with its slot, memory and producer.
//!
//! What counts as the client taking the response differs by transport. An HTTP/1 connection
//! carries one response at a time, so bytes its socket takes are that response's. An HTTP/2 one
//! carries many: on the HTTP port each call says what has been sent of its own, and a gRPC response
//! is handed over in small pieces ([`Paced`]); and as the HTTP/2 stack keeps what it was handed
//! until the client makes room, a gRPC response whose pieces are no longer taken after its read
//! has gone fails its connection.
//!
//! The lock on the read is held for one synchronous poll or one release, never across an await.
//! The waker a poll leaves behind takes only the small locks of [`Progress`], so a wake from inside
//! a poll cannot wait on the lock that poll holds.

use std::collections::VecDeque;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};
use std::task::{Context, Poll, Wake, Waker};
use std::time::Duration;

use bytes::Bytes;
use grax_wire::WireTerminalReason;
use http_body::Frame;
use tokio::time::Instant;

use crate::config::NormalizedQueryDeadline;
use crate::query_registry::QueryTerminalOutcome;
use crate::write_limit::{Call, CallTurn, ConnectionHandle, TRIES_PER_LIMIT};
use crate::ServerReadHandle;

/// How long a piece may wait once the read has already ended for another reason: its deadline, a
/// cancel request or a shutdown.
const ENDED_GRACE: Duration = Duration::from_secs(1);

/// The bounds on how often the timer task looks.
const SHORTEST_TICK: Duration = Duration::from_millis(5);
const LONGEST_TICK: Duration = Duration::from_millis(250);

/// The most of an HTTP/2 response handed to its stack at once: the next piece is asked for only once
/// the client has made room, which is how one that is taking the response is seen to.
pub(crate) const PIECE: usize = 16 * 1024;

/// The state behind one streamed response.
pub(crate) trait StreamedRead: Send + 'static {
    /// One piece of the response body.
    type Item: Send + 'static;

    fn poll_item(&mut self, cx: &mut Context<'_>) -> Poll<Option<Self::Item>>;

    /// The read this response still holds; `None` once it has let go of it.
    fn handle(&self) -> Option<&ServerReadHandle>;

    /// Release the read, and give what is left to send: the pieces that say it ended with `outcome`.
    fn abandon(self, outcome: QueryTerminalOutcome) -> VecDeque<Self::Item>;
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// How the transport is getting on with one response.
#[derive(Default)]
pub(crate) struct Progress {
    /// Since when a piece has been there for the transport to take.
    waiting_since: Mutex<Option<Instant>>,
    transport: Mutex<Option<Waker>>,
    /// HTTP/1: the connection whose writes are this response's.
    written: Option<ConnectionHandle>,
    /// HTTP/2: the call whose pieces the client takes.
    taken: Option<Arc<CallTurn>>,
    /// gRPC: the connection to fail if the response stops being taken after its read has gone.
    closes: Option<ConnectionHandle>,
    delivered: AtomicBool,
    /// gRPC: tells the connection whether this call waits for the server or for the client.
    turn: Option<Arc<CallTurn>>,
    /// Keeps the read from being released while a test looks at it.
    #[cfg(test)]
    held: AtomicBool,
}

impl Progress {
    pub(crate) fn http(
        connection: Option<ConnectionHandle>,
        call: Option<Arc<CallTurn>>,
    ) -> Arc<Self> {
        Arc::new(Self {
            written: connection,
            taken: call,
            ..Self::default()
        })
    }

    pub(crate) fn grpc(
        connection: Option<ConnectionHandle>,
        turn: Option<Arc<CallTurn>>,
    ) -> Arc<Self> {
        Arc::new(Self {
            closes: connection,
            turn,
            ..Self::default()
        })
    }

    #[cfg(test)]
    pub(crate) fn hold(&self, held: bool) {
        self.held.store(held, Ordering::SeqCst);
    }

    fn server_turn(&self, serving: bool) {
        if let Some(turn) = &self.turn {
            turn.set_serving(serving);
        }
    }

    fn waiting(&self) {
        lock(&self.waiting_since).get_or_insert_with(Instant::now);
        self.server_turn(false);
    }

    /// The transport has just taken a piece.
    fn moved(&self) {
        *lock(&self.waiting_since) = Some(Instant::now());
        self.server_turn(false);
    }

    fn idle(&self) {
        *lock(&self.waiting_since) = None;
        self.server_turn(true);
    }

    fn waited(&self) -> Option<Duration> {
        lock(&self.waiting_since).map(|since| since.elapsed())
    }

    fn wake_transport(&self) {
        let waker = lock(&self.transport).take();
        if let Some(waker) = waker {
            waker.wake();
        }
    }
}

/// A wake says there is something to poll for, so the wait for the transport starts here too.
impl Wake for Progress {
    fn wake(self: Arc<Self>) {
        self.waiting();
        self.wake_transport();
    }
}

struct Shared<R: StreamedRead> {
    read: Option<R>,
    /// What is left to send after the read was taken away.
    ending: VecDeque<R::Item>,
}

/// A streamed response whose read is released when the transport stops taking it.
pub(crate) struct Guarded<R: StreamedRead> {
    shared: Arc<Mutex<Shared<R>>>,
    progress: Arc<Progress>,
}

impl<R: StreamedRead> Guarded<R> {
    /// Guard `read`, whose first piece is already waiting. Must be called on a Tokio runtime with
    /// its timer enabled.
    pub(crate) fn new(read: R, limit: Duration, progress: Arc<Progress>) -> Self {
        let deadline = read
            .handle()
            .and_then(ServerReadHandle::effective_deadline)
            .and_then(deadline_instant);
        let shared = Arc::new(Mutex::new(Shared {
            read: Some(read),
            ending: VecDeque::new(),
        }));
        progress.waiting();
        tokio::spawn(watch(
            Arc::downgrade(&shared),
            Arc::downgrade(&progress),
            limit,
            deadline,
        ));
        Guarded { shared, progress }
    }

    pub(crate) fn poll_item(&self, cx: &mut Context<'_>) -> Poll<Option<R::Item>> {
        *lock(&self.progress.transport) = Some(cx.waker().clone());
        let waker = Waker::from(Arc::clone(&self.progress));
        let mut shared = lock(&self.shared);
        self.progress.idle();
        let Some(read) = shared.read.as_mut() else {
            return Poll::Ready(shared.ending.pop_front());
        };
        let polled = read.poll_item(&mut Context::from_waker(&waker));
        if matches!(polled, Poll::Ready(Some(_))) {
            self.progress.waiting();
        }
        polled
    }

    /// Ask the guarded read, or `ended` once it is gone and nothing is left to send.
    pub(crate) fn is_end(&self, ended: impl FnOnce(&R) -> bool) -> bool {
        let shared = lock(&self.shared);
        match shared.read.as_ref() {
            Some(read) => ended(read),
            None => shared.ending.is_empty(),
        }
    }
}

fn deadline_instant(deadline: NormalizedQueryDeadline) -> Option<Instant> {
    deadline.deadline.instant().map(Instant::from_std)
}

/// Release the read once its client has stopped taking it, and then, where the connection can be
/// failed, do so if what is left of the response is not taken either. Ends with the response.
async fn watch<R: StreamedRead>(
    shared: Weak<Mutex<Shared<R>>>,
    progress: Weak<Progress>,
    limit: Duration,
    deadline: Option<Instant>,
) {
    let tick = (limit / 8).clamp(SHORTEST_TICK, LONGEST_TICK);
    let mut reading = true;
    loop {
        tokio::time::sleep(tick).await;
        let Some(progress) = progress.upgrade() else {
            return;
        };
        if reading {
            let state = shared.upgrade().map_or(ReadNow::Gone, |shared| {
                release_if_stalled(&shared, &progress, limit, deadline)
            });
            match state {
                ReadNow::Held => continue,
                // What is left has one more limit to be taken.
                ReadNow::Released => progress.moved(),
                ReadNow::Gone => {}
            }
            reading = false;
        }
        let Some(connection) = &progress.closes else {
            return;
        };
        if progress.delivered.load(Ordering::Acquire) {
            return;
        }
        if progress.waited().is_some_and(|waited| waited >= limit) {
            connection.close();
            return;
        }
    }
}

enum ReadNow {
    Held,
    /// Released here, its client having stopped taking it.
    Released,
    /// The response had already let go of it.
    Gone,
}

fn release_if_stalled<R: StreamedRead>(
    shared: &Mutex<Shared<R>>,
    progress: &Progress,
    limit: Duration,
    deadline: Option<Instant>,
) -> ReadNow {
    #[cfg(test)]
    if progress.held.load(Ordering::SeqCst) {
        return ReadNow::Held;
    }
    let mut shared = lock(shared);
    let Some(handle) = shared.read.as_ref().and_then(StreamedRead::handle) else {
        return ReadNow::Gone;
    };
    let Some(since) = *lock(&progress.waiting_since) else {
        return ReadNow::Held;
    };
    let cancelled = QueryTerminalOutcome::Reason(WireTerminalReason::Cancelled);
    let past_deadline = deadline.is_some_and(|at| Instant::now() >= at);
    let ended = match handle.terminal_outcome() {
        // The whole result has been read from the store; only the limit applies to sending it.
        Some(QueryTerminalOutcome::Clean) => None,
        Some(winner) => Some(winner),
        None => past_deadline.then_some(QueryTerminalOutcome::Reason(WireTerminalReason::Deadline)),
    };
    // A piece may be large enough to take a slow client longer than the limit to receive.
    let written = progress
        .written
        .as_ref()
        .and_then(ConnectionHandle::last_write)
        // A blocked connection is tried again only so often: room the client made since the last
        // send is seen up to that much later.
        .map(|sent| sent + limit / TRIES_PER_LIMIT)
        .max(progress.taken.as_deref().and_then(CallTurn::last_taken));
    let outcome = match ended {
        Some(outcome) if since.elapsed() >= limit.min(ENDED_GRACE) => outcome,
        // A result read to the end stays recorded as clean, but the client, which did not get all
        // of it, is told it was cancelled.
        _ if written
            .map_or(since, |written| written.max(since))
            .elapsed()
            >= limit =>
        {
            cancelled
        }
        _ => return ReadNow::Held,
    };
    if let Some(read) = shared.read.take() {
        shared.ending = read.abandon(outcome);
    }
    drop(shared);
    progress.wake_transport();
    ReadNow::Released
}

/// A gRPC response body handed over in pieces of at most [`PIECE`] bytes, so that a client taking a
/// large message is seen to be taking it.
pub(crate) struct Paced {
    body: tonic::body::Body,
    rest: Bytes,
    progress: Arc<Progress>,
    /// Counted on the connection for as long as the response lives.
    _call: Option<Call>,
}

impl Paced {
    pub(crate) fn new(
        body: tonic::body::Body,
        progress: Arc<Progress>,
        call: Option<Call>,
    ) -> Self {
        // The response is now the client's to take: the body is polled once it makes room.
        progress.server_turn(false);
        Self {
            _call: call,
            body,
            rest: Bytes::new(),
            progress,
        }
    }
}

impl http_body::Body for Paced {
    type Data = Bytes;
    type Error = tonic::Status;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
        let this = self.get_mut();
        while this.rest.is_empty() {
            let frame = match Pin::new(&mut this.body).poll_frame(cx) {
                Poll::Ready(Some(Ok(frame))) => frame,
                Poll::Ready(end) => {
                    this.progress.delivered.store(true, Ordering::Release);
                    return Poll::Ready(end);
                }
                Poll::Pending => {
                    this.progress.idle();
                    return Poll::Pending;
                }
            };
            match frame.into_data() {
                Ok(data) => this.rest = data,
                // The trailers, which are last.
                Err(trailers) => {
                    this.progress.delivered.store(true, Ordering::Release);
                    return Poll::Ready(Some(Ok(trailers)));
                }
            }
        }
        let piece = this.rest.split_to(this.rest.len().min(PIECE));
        this.progress.moved();
        Poll::Ready(Some(Ok(Frame::data(piece))))
    }

    fn is_end_stream(&self) -> bool {
        self.rest.is_empty() && self.body.is_end_stream()
    }
}
