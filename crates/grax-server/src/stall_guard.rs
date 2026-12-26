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
//! carries many, so each call says what has been sent of its own, and a gRPC response is handed
//! over in small pieces ([`Paced`]).
//!
//! The HTTP/2 stack asks a body for more only once the client has made room, so nothing can be
//! sent to a client that makes none. A released gRPC response therefore drops what it had still to
//! send: with nothing left of what it had been handed, the terminal that says why follows, and
//! otherwise the stream ends with a status instead, so it cannot end as a complete result and no
//! terminal counts rows that were dropped. The status is that of what ended the read, a failure
//! keeping its code. The connection is left to its own
//! rule, which fails it only when every call on it waits.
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

use axum::http::HeaderMap;
use bytes::Bytes;
use grax_core::{ErrorCode, Reservation};
use grax_wire::WireTerminalReason;
use http_body::Frame;
use tokio::time::Instant;
use tonic::Code;

use crate::config::NormalizedQueryDeadline;
use crate::query_registry::QueryTerminalOutcome;
use crate::write_limit::{piece_of, Call, CallTurn, ConnectionHandle, TRIES_PER_LIMIT};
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
    fn abandon(self, outcome: QueryTerminalOutcome) -> Abandoned<Self::Item>;
}

pub(crate) struct Abandoned<I> {
    pub ending: VecDeque<I>,
    /// Where a response may be cut before `ending` is sent: the end recorded for the read, and the
    /// status that says it.
    pub recorded: Option<(QueryTerminalOutcome, Ending)>,
}

/// How a gRPC response ends where no message can say why.
pub(crate) struct Ending {
    pub status: tonic::Status,
    /// The code its access line records, where the status carries one.
    pub code: Option<ErrorCode>,
}

impl Ending {
    /// The client's own stall.
    fn not_taken() -> Self {
        Self {
            status: tonic::Status::cancelled("the response was not taken in time"),
            code: None,
        }
    }
}

/// What was sent in place of the end the response was to have.
pub(crate) type Sent = (Code, Option<ErrorCode>);

/// Writes a response's access line, given what was sent in place of its own end, if anything was.
pub(crate) type AccessLine = Box<dyn FnOnce(Option<Sent>) + Send>;

/// Where a response's access line stands.
#[derive(Default)]
enum Access {
    /// Not yet handed over.
    #[default]
    Awaited,
    Kept(AccessLine),
    /// The paced response is over: a line handed over from now is written at once.
    Due,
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
    /// gRPC: what the response has still to send, given up when its read is released.
    response: Mutex<Weak<Mutex<Response>>>,
    /// gRPC: the status of a failure the read has put in a message still to be sent.
    failure: Mutex<Option<Ending>>,
    /// gRPC: what was sent in place of the response's own end.
    sent: Mutex<Option<Sent>>,
    /// gRPC: the access line, kept until the response is done with where one is paced.
    access: Mutex<Access>,
    paced: AtomicBool,
    /// gRPC: the room a write's answer holds, until the paced response is dropped. The response's
    /// own stream is gone sooner: the encoder drops it once it has a small message whole.
    answer: Mutex<Option<Reservation>>,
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

    pub(crate) fn grpc(turn: Option<Arc<CallTurn>>) -> Arc<Self> {
        Arc::new(Self {
            turn,
            ..Self::default()
        })
    }

    /// Write the access line now, or once the paced response has been sent or given up.
    pub(crate) fn log(&self, line: AccessLine) {
        let mut access = lock(&self.access);
        if self.paced.load(Ordering::SeqCst) && !matches!(*access, Access::Due) {
            *access = Access::Kept(line);
            return;
        }
        drop(access);
        line(lock(&self.sent).take());
    }

    /// Hold `room` for as long as the response is being sent.
    pub(crate) fn keep_answer(&self, room: Option<Reservation>) {
        *lock(&self.answer) = room;
    }

    pub(crate) fn failed(&self, ending: Ending) {
        *lock(&self.failure) = Some(ending);
    }

    /// The code of the failure recorded as still to be sent.
    #[cfg(test)]
    pub(crate) fn recorded_failure(&self) -> Option<ErrorCode> {
        lock(&self.failure).as_ref().and_then(|ending| ending.code)
    }

    /// Give up what a gRPC response has still to send; `released` says how its read ended, or is
    /// `None` where the response had let go of the read itself.
    fn give_up(&self, released: Option<Ending>) {
        let Some(response) = lock(&self.response).upgrade() else {
            return;
        };
        let ending = released
            .or_else(|| lock(&self.failure).take())
            .unwrap_or_else(Ending::not_taken);
        let sent = (ending.status.code(), ending.code);
        let body = lock(&response).give_up(ending);
        if body.is_some() {
            *lock(&self.sent) = Some(sent);
        }
        // Dropped outside the lock, and after what was sent is recorded for its access line.
        drop(body);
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

/// Release the read once its client has stopped taking it. Ends with the response.
async fn watch<R: StreamedRead>(
    shared: Weak<Mutex<Shared<R>>>,
    progress: Weak<Progress>,
    limit: Duration,
    deadline: Option<Instant>,
) {
    let tick = (limit / 8).clamp(SHORTEST_TICK, LONGEST_TICK);
    loop {
        tokio::time::sleep(tick).await;
        let Some(progress) = progress.upgrade() else {
            return;
        };
        let now = shared.upgrade().map_or(ReadNow::Gone, |shared| {
            release_if_stalled(&shared, &progress, limit, deadline)
        });
        let released = match now {
            ReadNow::Held => continue,
            ReadNow::Released(ending) => ending,
            // What a gRPC response still holds has the limit to be taken.
            ReadNow::Gone if lock(&progress.response).strong_count() == 0 => return,
            ReadNow::Gone if progress.waited().is_some_and(|waited| waited >= limit) => None,
            ReadNow::Gone => continue,
        };
        progress.give_up(released);
        progress.wake_transport();
        return;
    }
}

enum ReadNow {
    Held,
    /// Released here, its client having stopped taking it.
    Released(Option<Ending>),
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
    let mut recorded = None;
    if let Some(read) = shared.read.take() {
        let abandoned = read.abandon(outcome);
        shared.ending = abandoned.ending;
        recorded = abandoned.recorded;
    }
    drop(shared);
    // Another end may have been recorded between the choice and the release. A cancellation the
    // guard chose itself, with nothing recorded before it, is the client's own stall.
    ReadNow::Released(recorded.map(|(settled, ending)| {
        if ended.is_none() && settled == cancelled {
            Ending::not_taken()
        } else {
            ending
        }
    }))
}

/// What a gRPC response has still to send.
struct Response {
    /// `None` once a message has been cut short.
    body: Option<tonic::body::Body>,
    /// Whole messages, of which the first `open` bytes finish one already begun.
    rest: Bytes,
    open: usize,
    /// The status still to be sent in place of the rest of the body.
    end: Option<tonic::Status>,
}

/// The bytes before a gRPC message: a flag and its length.
const PREFIX: usize = 5;

impl Response {
    /// Take the next piece, copied so that it does not keep the rest of its message alive.
    fn piece(&mut self) -> Bytes {
        let taken = self.rest.len().min(PIECE);
        let mut ends = self.open;
        while ends < taken {
            let Some(&[_, a, b, c, d]) = self.rest.get(ends..ends + PREFIX) else {
                break;
            };
            ends += PREFIX + u32::from_be_bytes([a, b, c, d]) as usize;
        }
        self.open = ends.saturating_sub(taken);
        Bytes::copy_from_slice(&self.rest.split_to(taken))
    }

    /// Drop what is still to be sent, and give the body to be dropped with it where no further
    /// message may follow: something of what it had handed over is not sent.
    fn give_up(&mut self, ending: Ending) -> Option<tonic::body::Body> {
        let ends_here = self.open > 0 || !self.rest.is_empty();
        self.rest = Bytes::new();
        self.open = 0;
        if !ends_here {
            return None;
        }
        self.end = Some(ending.status);
        self.body.take()
    }
}

/// A gRPC response body handed over in pieces of at most [`PIECE`] bytes, so that a client taking a
/// large message is seen to be taking it.
pub(crate) struct Paced {
    response: Arc<Mutex<Response>>,
    progress: Arc<Progress>,
    /// Counted on the connection for as long as the response, or a piece of it, lives.
    call: Option<Arc<Call>>,
}

impl Paced {
    pub(crate) fn new(
        body: tonic::body::Body,
        progress: Arc<Progress>,
        call: Option<Call>,
    ) -> Self {
        // The server's part is done until the body is polled, which hyper does before it reserves
        // capacity for what it gets.
        progress.server_turn(false);
        let response = Arc::new(Mutex::new(Response {
            body: Some(body),
            rest: Bytes::new(),
            open: 0,
            end: None,
        }));
        *lock(&progress.response) = Arc::downgrade(&response);
        progress.paced.store(true, Ordering::SeqCst);
        Self {
            response,
            progress,
            call: call.map(Arc::new),
        }
    }
}

impl Drop for Paced {
    fn drop(&mut self) {
        self.progress.server_turn(false);
        // The body writes its access line as it goes.
        let body = lock(&self.response).body.take();
        drop(body);
        let answer = lock(&self.progress.answer).take();
        drop(answer);
        // The watcher may still be dropping the body; its line is then written as it arrives.
        let access = std::mem::replace(&mut *lock(&self.progress.access), Access::Due);
        if let Access::Kept(line) = access {
            line(lock(&self.progress.sent).take());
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
        let mut response = lock(&this.response);
        while response.rest.is_empty() {
            let Some(body) = response.body.as_mut() else {
                return Poll::Ready(response.end.take().map(|end| Ok(status_trailers(&end))));
            };
            let frame = match Pin::new(body).poll_frame(cx) {
                Poll::Ready(Some(Ok(frame))) => frame,
                Poll::Ready(end) => return Poll::Ready(end),
                Poll::Pending => {
                    this.progress.idle();
                    return Poll::Pending;
                }
            };
            match frame.into_data() {
                Ok(data) => response.rest = data,
                // The trailers, which are last.
                Err(trailers) => return Poll::Ready(Some(Ok(trailers))),
            }
        }
        let mut piece = response.piece();
        if let Some(call) = &this.call {
            piece = piece_of(call, piece);
        }
        this.progress.moved();
        Poll::Ready(Some(Ok(Frame::data(piece))))
    }

    fn is_end_stream(&self) -> bool {
        let response = lock(&self.response);
        response.rest.is_empty()
            && match &response.body {
                Some(body) => body.is_end_stream(),
                None => response.end.is_none(),
            }
    }
}

/// Trailers that end a response with `status`, where it cannot be said in a message.
fn status_trailers(status: &tonic::Status) -> Frame<Bytes> {
    let mut trailers = HeaderMap::new();
    // A status made by this server always fits its headers.
    let _ = status.add_header(&mut trailers);
    Frame::trailers(trailers)
}

#[cfg(test)]
mod tests {
    use super::*;
    use grax_wire::proto;
    use tonic::codec::{Codec as _, Streaming};

    /// All its messages at once.
    struct Whole(Option<Bytes>);

    impl http_body::Body for Whole {
        type Data = Bytes;
        type Error = tonic::Status;

        fn poll_frame(
            mut self: Pin<&mut Self>,
            _: &mut Context<'_>,
        ) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
            Poll::Ready(self.0.take().map(|data| Ok(Frame::data(data))))
        }
    }

    /// A response given up once its first piece has been taken.
    struct Cut {
        paced: Paced,
        /// As [`Progress::give_up`] takes it, until it has been given.
        released: Option<Option<Ending>>,
    }

    impl http_body::Body for Cut {
        type Data = Bytes;
        type Error = tonic::Status;

        fn poll_frame(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
        ) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
            let polled = Pin::new(&mut self.paced).poll_frame(cx);
            if let Some(released) = self.released.take() {
                self.paced.progress.give_up(released);
            }
            polled
        }
    }

    /// Messages of `lengths` bytes, prefixes included, given up after one piece: how many a client
    /// reads before the status it is then given.
    async fn read_of_a_cut_response(lengths: &[usize], ending: Ending) -> (usize, tonic::Status) {
        read_of(Progress::grpc(None), lengths, Some(ending)).await
    }

    async fn read_of(
        progress: Arc<Progress>,
        lengths: &[usize],
        released: Option<Ending>,
    ) -> (usize, tonic::Status) {
        let mut data = Vec::new();
        for length in lengths {
            let end = data.len() + length;
            data.push(0);
            data.extend(u32::try_from(length - PREFIX).unwrap().to_be_bytes());
            // One unknown length-delimited field, filling the message.
            let filler = end - data.len() - 4;
            data.extend([
                0x7a,
                filler as u8 | 0x80,
                (filler >> 7) as u8 | 0x80,
                (filler >> 14) as u8,
            ]);
            data.resize(end, 0);
        }
        let body = tonic::body::Body::new(Whole(Some(data.into())));
        let paced = Paced::new(body, progress, None);
        let decoder =
            tonic_prost::ProstCodec::<proto::RowBatch, proto::RowBatch>::default().decoder();
        let released = Some(released);
        let mut client = Streaming::new_response(
            decoder,
            Cut { paced, released },
            axum::http::StatusCode::OK,
            None,
            None,
        );
        let mut messages = 0;
        loop {
            match client.message().await {
                Ok(Some(_)) => messages += 1,
                Ok(None) => panic!("the response looks complete"),
                Err(status) => return (messages, status),
            }
        }
    }

    fn endings() -> [Ending; 3] {
        let of = |code: ErrorCode| Ending {
            status: crate::grpc::status_for(code, "0123456789abcdef", None),
            code: Some(code),
        };
        [
            Ending::not_taken(),
            of(ErrorCode::DeadlineExceeded),
            of(ErrorCode::ArithmeticOverflow),
        ]
    }

    #[tokio::test]
    async fn a_client_reads_the_status_of_a_response_cut_inside_a_message() {
        for ending in endings() {
            let expected = ending.status.clone();
            let (messages, status) = read_of_a_cut_response(&[3 * PIECE], ending).await;
            assert_eq!(messages, 0);
            assert_eq!(status.code(), expected.code());
            assert_eq!(status.message(), expected.message());
            assert_eq!(status.details(), expected.details());
        }
    }

    #[tokio::test]
    async fn a_failure_still_to_be_sent_is_the_status_of_a_response_cut_after_its_read_is_gone() {
        let [_, _, failure] = endings();
        let expected = failure.status.clone();
        let progress = Progress::grpc(None);
        progress.failed(failure);

        let (_, status) = read_of(progress, &[3 * PIECE], None).await;

        assert_eq!(status.code(), expected.code());
        assert_eq!(status.details(), expected.details());
    }

    #[tokio::test]
    async fn an_access_line_handed_over_after_the_response_is_written_at_once() {
        let progress = Progress::grpc(None);
        let body = tonic::body::Body::new(Whole(None));
        let paced = Paced::new(body, Arc::clone(&progress), None);
        let sent: Sent = (Code::Cancelled, Some(ErrorCode::Cancelled));
        *lock(&progress.sent) = Some(sent);
        // The body may be dropped, and its line handed over, by another thread after this.
        drop(paced);

        let written = Arc::new(Mutex::new(Vec::new()));
        let record = Arc::clone(&written);
        progress.log(Box::new(move |sent| lock(&record).push(sent)));

        assert_eq!(*lock(&written), [Some(sent)]);
    }

    #[tokio::test]
    async fn a_response_cut_between_messages_with_some_unsent_ends_with_a_status() {
        let ending = Ending::not_taken();
        let (messages, status) = read_of_a_cut_response(&[PIECE, PIECE], ending).await;
        assert_eq!(messages, 1);
        assert_eq!(status.code(), Code::Cancelled);
    }
}
