//! Limits on how long a connection is kept for a client that does nothing.
//!
//! The HTTP stacks keep bytes until the socket takes them. A client that does not read would keep
//! them, and whatever they still hold, for as long as the connection stays open; past the limit the
//! write fails and the connection is closed. A connection with nothing to write is not timed.
//!
//! The socket is not called writable again until much of its send buffer has drained, which takes a
//! slow client longer than the limit. While it is taking nothing, a send is therefore tried directly
//! a few times within the limit, and only a buffer with no room at all for that long counts.
//!
//! A stopping listener waits for its connections, so from then on a blocked write gets no longer than
//! lets its shutdown see the connection end. An HTTP/2 connection also stays open until its client
//! answers, and keeps a call whose client makes no room for it; an HTTP/1 connection with part of a
//! request, or none, stays open too. Both listeners count calls, and fail a connection with no call
//! that the server is still working on, on which nothing moves. An HTTP/2 connection, on either
//! listener, is failed at any time when it has calls, all of them wait for its client, and none of
//! them is taken from for the limit: it holds their answers, and the socket has nothing to write.
//!
//! How many connections are kept is [`crate::connections`]'s to say; what is accepted here takes its
//! slot from it.

use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll};
use std::time::Duration;

use axum::extract::connect_info::ConnectInfo;
use axum::extract::Request;
use axum::http::header::{HeaderValue, CONNECTION};
use axum::http::Version;
use axum::middleware::Next;
use axum::response::Response;
use bytes::Bytes;
use grax_core::ErrorCode;
use http_body::{Frame, SizeHint};
use socket2::SockRef;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::{Instant, Sleep};
use tokio_stream::wrappers::TcpListenerStream;
use tokio_stream::{Stream, StreamExt as _};

use crate::connection_clock::Clock;
use crate::connections::{
    pause_after, Admitted, Connections, Gate, Slot, CLOSE_GRACE, CLOSE_PAUSE,
};
use crate::http::{finalize_with_correlation, HttpAdapterError};
use crate::listener_control::StopListeners;
use crate::request_body::TimedBody;
use crate::stall_guard::PIECE;

/// How often within the limit a connection that is doing nothing is looked at.
pub(crate) const TRIES_PER_LIMIT: u32 = 4;
const SHORTEST_PAUSE: Duration = Duration::from_millis(1);

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// What a request can see of the connection it arrived on.
#[derive(Clone, Default)]
pub(crate) struct ConnectionHandle(Arc<Connection>);

#[derive(Default)]
struct Connection {
    /// The calls not yet over, and whether the connection is closing.
    gate: Arc<Gate>,
    /// Given back when the last holder of this record has gone.
    _slot: Option<Slot>,
    /// How long a request body may take to arrive.
    body_limit: Option<Duration>,
    /// Calls the server is working on, rather than waiting for the client to take.
    serving: AtomicUsize,
    /// Set for an HTTP/2 connection, where a connection whose every call waits for its client is
    /// failed whether or not the listener is stopping.
    multiplexed: AtomicBool,
    last_served: Mutex<Option<Instant>>,
    last_write: Mutex<Option<Instant>>,
    /// Set once the connection has seen its listener stopping: only then does it look at its calls.
    stopping: AtomicBool,
}

impl ConnectionHandle {
    pub(crate) fn body_limit(&self) -> Option<Duration> {
        self.0.body_limit
    }

    /// Start closing the connection, as is done to make room for another.
    #[cfg(test)]
    pub(crate) fn close_for_test(&self) -> bool {
        self.0.gate.close_if_idle()
    }

    /// Who has the connection's record: its socket and its requests.
    #[cfg(test)]
    pub(crate) fn holders(&self) -> usize {
        Arc::strong_count(&self.0)
    }

    /// The requests counted in and not out.
    #[cfg(test)]
    pub(crate) fn calls(&self) -> usize {
        self.0.gate.calls()
    }

    /// A call on the connection, which the server is working on until it says otherwise. `None` if
    /// the connection is being closed: the request must then not be run.
    pub(crate) fn call(&self) -> Option<Call> {
        let turn = Arc::new(CallTurn {
            connection: self.clone(),
            serving: Mutex::new(Some(false)),
            last_taken: Mutex::new(None),
        });
        // Stamped before the call is counted: a connection that sees the call before it is being
        // served must not measure it from the call before.
        *lock(&self.0.last_served) = Some(Instant::now());
        if !self.0.gate.enter() {
            return None;
        }
        turn.set_serving(true);
        Some(Call(turn))
    }

    /// When the socket last took bytes.
    pub(crate) fn last_write(&self) -> Option<Instant> {
        *lock(&self.0.last_write)
    }

    /// Whether the connection is being closed.
    pub(crate) fn closing(&self) -> bool {
        self.0.gate.closed_at().is_some()
    }

    /// Start closing the connection if it has no call, without waking it: for its driver.
    pub(crate) fn close_if_without_call(&self) -> bool {
        self.0.gate.close(None)
    }

    /// The connection carries many calls, so one whose every call waits for its client is failed
    /// when none of them is taken from, whether or not the listener is stopping.
    pub(crate) fn multiplexed(&self) {
        self.0.multiplexed.store(true, Ordering::SeqCst);
    }
}

/// Whose turn it is on one call: the server's, or the client's to take what there is.
pub(crate) struct CallTurn {
    connection: ConnectionHandle,
    /// `None` once the call has ended.
    serving: Mutex<Option<bool>>,
    /// When the client last took something of this call's answer, where that is seen per call.
    last_taken: Mutex<Option<Instant>>,
}

impl CallTurn {
    pub(crate) fn set_serving(&self, serving: bool) {
        let mut current = lock(&self.serving);
        if current.is_some_and(|current| current != serving) {
            *current = Some(serving);
            drop(current);
            self.count(serving);
        }
    }

    /// Stamp that the client has just taken something of the call's answer.
    fn taken(&self) {
        let now = Some(Instant::now());
        *lock(&self.last_taken) = now;
        *lock(&self.connection.0.last_served) = now;
    }

    /// When the client last took a piece of an HTTP/2 answer.
    pub(crate) fn last_taken(&self) -> Option<Instant> {
        *lock(&self.last_taken)
    }

    fn end(&self) {
        let serving = lock(&self.serving).take();
        if serving == Some(true) {
            self.count(false);
        }
    }

    fn count(&self, serving: bool) {
        let connection = &self.connection.0;
        if serving {
            connection.serving.fetch_add(1, Ordering::SeqCst);
            return;
        }
        *lock(&connection.last_served) = Some(Instant::now());
        // The count first: a connection that sees the stop only after this still reads it. A
        // connection that acts on its calls only then, or for HTTP/2, needs no wake otherwise.
        if connection.serving.fetch_sub(1, Ordering::SeqCst) == 1
            && (connection.stopping.load(Ordering::SeqCst)
                || connection.multiplexed.load(Ordering::SeqCst))
        {
            self.connection.0.gate.wake();
        }
    }
}

/// A call, counted until this is dropped.
pub(crate) struct Call(Arc<CallTurn>);

impl Call {
    pub(crate) fn turn(&self) -> Arc<CallTurn> {
        Arc::clone(&self.0)
    }
}

impl Drop for Call {
    fn drop(&mut self) {
        self.0.end();
        self.0.connection.0.gate.leave();
    }
}

/// Counts a request as a call on its connection from its head until the response has been sent or
/// dropped, the arrival of its body included.
pub(crate) async fn count_call(mut request: Request, next: Next) -> Response {
    let connection = request
        .extensions()
        .get::<ConnectInfo<ConnectionHandle>>()
        .map(|info| info.0.clone());
    let multiplexed = request.version() == Version::HTTP_2;
    let Some(connection) = connection else {
        return next.run(request).await;
    };
    if multiplexed {
        connection.multiplexed();
    }
    let Some(call) = connection.call() else {
        // The connection is being closed, so nothing is run.
        return finalize_with_correlation(
            &crate::service::request_id(),
            "connection closing",
            "none",
            std::time::Instant::now(),
            Err(HttpAdapterError::Control(ErrorCode::ResourceLimit)),
        );
    };
    let call = Arc::new(call);
    if multiplexed {
        request.extensions_mut().insert(call.turn());
    }
    let limit = connection.body_limit();
    let mut expired = None;
    let request = request.map(|body| {
        let body = TimedBody::new(body, limit);
        expired = Some(body.expired());
        axum::body::Body::new(body)
    });
    let mut response = next.run(request).await;
    // Over HTTP/1 the connection ends with a body that took too long, even if the rest has arrived.
    if !multiplexed && expired.is_some_and(|expired| expired.load(Ordering::SeqCst)) {
        let close = HeaderValue::from_static("close");
        response.headers_mut().insert(CONNECTION, close);
    }
    // The head holds the call until the transport takes it: a body with nothing to send, or one the
    // router drops, may be gone before that.
    response.extensions_mut().insert(Arc::clone(&call));
    let piece = if multiplexed { PIECE } else { usize::MAX };
    response.map(|body| axum::body::Body::new(Answer::new(body, call, piece)))
}

/// An HTTP response that keeps its call for as long as anything of it is still to be sent: the
/// transport holds what it was handed after it has finished with the body.
struct Answer {
    body: axum::body::Body,
    rest: Bytes,
    call: Arc<Call>,
    piece: usize,
}

/// A piece of an answer, held by the transport with its call.
struct Piece {
    bytes: Bytes,
    call: Arc<Call>,
}

/// `bytes` as a piece of `call`'s answer, which stamps the call once the transport lets it go.
pub(crate) fn piece_of(call: &Arc<Call>, bytes: Bytes) -> Bytes {
    Bytes::from_owner(Piece {
        bytes,
        call: Arc::clone(call),
    })
}

/// The transport may hold many pieces at once, and lets one go once it has sent it.
impl Drop for Piece {
    fn drop(&mut self) {
        self.call.turn().taken();
    }
}

impl AsRef<[u8]> for Piece {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

impl Answer {
    fn new(body: axum::body::Body, call: Arc<Call>, piece: usize) -> Self {
        // The response is now the client's to take: the body is polled once it makes room.
        call.turn().set_serving(false);
        Self {
            body,
            rest: Bytes::new(),
            call,
            piece,
        }
    }
}

impl Drop for Answer {
    fn drop(&mut self) {
        self.call.turn().set_serving(false);
    }
}

impl http_body::Body for Answer {
    type Data = Bytes;
    type Error = axum::Error;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
        let this = self.get_mut();
        this.call.turn().set_serving(true);
        while this.rest.is_empty() {
            let frame = match Pin::new(&mut this.body).poll_frame(cx) {
                Poll::Ready(Some(Ok(frame))) => frame,
                Poll::Ready(end) => {
                    this.call.turn().set_serving(false);
                    return Poll::Ready(end);
                }
                Poll::Pending => return Poll::Pending,
            };
            match frame.into_data() {
                Ok(data) => this.rest = data,
                Err(trailers) => {
                    this.call.turn().set_serving(false);
                    return Poll::Ready(Some(Ok(trailers)));
                }
            }
        }
        let bytes = this.rest.split_to(this.rest.len().min(this.piece));
        this.call.turn().set_serving(false);
        Poll::Ready(Some(Ok(Frame::data(piece_of(&this.call, bytes)))))
    }

    fn is_end_stream(&self) -> bool {
        self.rest.is_empty() && self.body.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        let held = self.rest.len() as u64;
        let body = self.body.size_hint();
        let mut hint = SizeHint::new();
        hint.set_lower(body.lower() + held);
        if let Some(upper) = body.upper() {
            hint.set_upper(upper + held);
        }
        hint
    }
}

/// Resolves once the listener has been told to stop.
pub(crate) type Stop = Pin<Box<dyn Future<Output = ()> + Send>>;

pub(crate) fn stop(listeners: &StopListeners) -> Stop {
    let mut receiver = listeners.subscribe();
    Box::pin(async move { receiver.wait_for_stop().await })
}

/// A [`TcpListener`] whose connections carry the limit.
pub(crate) struct WriteLimitedListener {
    pub(crate) listener: TcpListener,
    pub(crate) limit: Duration,
    pub(crate) listeners: StopListeners,
    /// The bound on a blocked write once the listener is stopping.
    pub(crate) stopping_limit: Duration,
    /// What is kept at most, with every listener that shares it.
    pub(crate) connections: Arc<Connections>,
}

/// An accepted connection of either listener.
fn limited(
    stream: TcpStream,
    limit: Duration,
    listeners: &StopListeners,
    stopping_limit: Duration,
    connections: Arc<Connections>,
    admitted: (Slot, Admitted),
) -> WriteLimited {
    WriteLimited::new(stream, limit)
        .admitted(connections, admitted)
        .closing_on(stop(listeners), stopping_limit)
        .counting_calls()
}

impl WriteLimitedListener {
    /// The accepted connections as a stream, the form the gRPC server takes them in.
    pub(crate) fn incoming(self) -> impl Stream<Item = io::Result<WriteLimited>> {
        let Self {
            listener,
            limit,
            listeners,
            stopping_limit,
            connections,
        } = self;
        TcpListenerStream::new(listener)
            .then(move |accepted| {
                let connections = Arc::clone(&connections);
                let listeners = listeners.clone();
                async move {
                    let stream = match accepted {
                        Ok(stream) => stream,
                        Err(error) => {
                            pause_after(&error).await;
                            return Some(Err(error));
                        }
                    };
                    // A refused one is dropped here, with nothing read or written.
                    let Some(admitted) = connections.admit() else {
                        tokio::task::yield_now().await;
                        return None;
                    };
                    let waits = admitted.1.waits();
                    // Nothing outside the gRPC server drops a connection: a cut fails its socket.
                    let limited = limited(
                        stream,
                        limit,
                        &listeners,
                        stopping_limit,
                        connections,
                        admitted,
                    )
                    .cut_on(Box::pin(listeners.cut_off()));
                    if waits {
                        // Lets the connection closed for it end before the next one is taken.
                        tokio::task::yield_now().await;
                    }
                    Some(Ok(limited))
                }
            })
            .filter_map(|accepted| accepted)
    }
}

impl axum::serve::Listener for WriteLimitedListener {
    type Io = WriteLimited;
    type Addr = SocketAddr;

    async fn accept(&mut self) -> (Self::Io, Self::Addr) {
        loop {
            // axum's own accept, which waits out the errors that pass.
            let (stream, addr) = axum::serve::Listener::accept(&mut self.listener).await;
            let Some(admitted) = self.connections.admit() else {
                tokio::task::yield_now().await;
                continue;
            };
            let waits = admitted.1.waits();
            let limited = limited(
                stream,
                self.limit,
                &self.listeners,
                self.stopping_limit,
                Arc::clone(&self.connections),
                admitted,
            );
            if waits {
                // Lets the connection closed for it end before the next one is taken.
                tokio::task::yield_now().await;
            }
            return (limited, addr);
        }
    }

    fn local_addr(&self) -> io::Result<Self::Addr> {
        self.listener.local_addr()
    }
}

impl tonic::transport::server::Connected for WriteLimited {
    type ConnectInfo = ConnectionHandle;

    fn connect_info(&self) -> Self::ConnectInfo {
        self.connection.clone()
    }
}

pub(crate) struct WriteLimited {
    stream: TcpStream,
    limit: Duration,
    connection: ConnectionHandle,
    /// Since when the socket has been taking nothing, and when to try it next.
    stalled: Option<(Instant, Pin<Box<Sleep>>)>,
    /// When bytes last moved, either way.
    last_moved: Instant,
    stop: Option<Stop>,
    stopped_at: Option<Instant>,
    /// Resolves when the connection is to be failed as it is.
    cut: Option<Stop>,
    is_cut: bool,
    /// Set where what drives the connection shuts it down when it is closing.
    driver_closes: bool,
    /// The bound once the listener is stopping, where it is shorter than `limit`.
    stopping_limit: Duration,
    /// Whether the connection's calls are counted, so that one without any may be failed.
    counts_calls: bool,
    /// When to look for a quiet connection next.
    quiet: Option<Pin<Box<Sleep>>>,
    /// Whether the connection may be used at all.
    usable: Admitted,
    /// Wakes a closing connection at its next step.
    closing: Option<Pin<Box<Sleep>>>,
    /// Set once a closing connection has had a read after its pause.
    end_due: bool,
    /// Set by a write, cleared by a read of a closing connection.
    wrote: bool,
    /// The limits on the time without a request, for a connection that has a slot.
    clock: Option<Clock>,
}

impl WriteLimited {
    pub(crate) fn new(stream: TcpStream, limit: Duration) -> Self {
        // The small last piece of an answer must not wait for the client to acknowledge the one
        // before it. A socket that refuses the option is served all the same.
        let _ = stream.set_nodelay(true);
        let usable = Admitted::default();
        let connection = ConnectionHandle(Arc::new(Connection {
            gate: usable.gate(),
            ..Connection::default()
        }));
        Self {
            stream,
            limit,
            connection,
            stalled: None,
            last_moved: Instant::now(),
            stop: None,
            stopped_at: None,
            cut: None,
            is_cut: false,
            driver_closes: false,
            stopping_limit: limit,
            counts_calls: false,
            quiet: None,
            usable,
            closing: None,
            end_due: false,
            wrote: false,
            clock: None,
        }
    }

    /// The connection holds `slot` for as long as anything of it lasts, and is used as `usable`
    /// says.
    fn admitted(mut self, connections: Arc<Connections>, (slot, usable): (Slot, Admitted)) -> Self {
        self.connection = ConnectionHandle(Arc::new(Connection {
            gate: usable.gate(),
            _slot: Some(slot),
            body_limit: Some(connections.limits.body),
            ..Connection::default()
        }));
        self.usable = usable;
        self.clock = Some(Clock::new(connections));
        self
    }

    /// Once `stop` has resolved, give a blocked write no longer than `stopping_limit`.
    pub(crate) fn closing_on(mut self, stop: Stop, stopping_limit: Duration) -> Self {
        self.stop = Some(stop);
        self.stopping_limit = stopping_limit.min(self.limit);
        self
    }

    /// Also fail a stopping connection that has no call the server is working on and on which
    /// nothing moves for the stopping limit.
    pub(crate) fn counting_calls(mut self) -> Self {
        self.counts_calls = true;
        self
    }

    fn current_limit(&self) -> Duration {
        match self.stopped_at {
            Some(_) => self.stopping_limit,
            None => self.limit,
        }
    }

    fn pause(&self) -> Duration {
        (self.current_limit() / TRIES_PER_LIMIT).max(SHORTEST_PAUSE)
    }

    fn notice_stop(&mut self, cx: &mut Context<'_>) {
        let stopped = self
            .stop
            .as_mut()
            .is_some_and(|stop| stop.as_mut().poll(cx).is_ready());
        if stopped {
            self.stop = None;
            self.connection.0.stopping.store(true, Ordering::SeqCst);
            let now = Instant::now();
            self.stopped_at = Some(now);
            self.last_moved = now;
            if let Some((_, next)) = self.stalled.as_mut() {
                next.as_mut().reset(now);
            }
        }
    }

    /// Fail the connection once `cut` resolves.
    fn cut_on(mut self, cut: Stop) -> Self {
        self.cut = Some(cut);
        self
    }

    /// What drives the connection shuts it down when it is closing, as its protocol has it: it goes
    /// on being read, until the grace of a closing connection is over.
    pub(crate) fn closed_by_its_driver(mut self) -> Self {
        self.driver_closes = true;
        self
    }

    /// Ready once the socket may be read and written. A connection that still waits for its place
    /// when the listener stops is closed.
    fn poll_usable(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.notice_stop(cx);
        if let Some(cut) = &mut self.cut {
            if cut.as_mut().poll(cx).is_ready() {
                (self.cut, self.is_cut) = (None, true);
            }
        }
        if self.is_cut {
            return Poll::Ready(Err(io::ErrorKind::ConnectionAborted.into()));
        }
        if self.usable.waits() && self.stopped_at.is_some() {
            return Poll::Ready(Err(io::ErrorKind::ConnectionAborted.into()));
        }
        std::task::ready!(self.usable.poll(cx))?;
        if let Some(clock) = &mut self.clock {
            let multiplexed = self.connection.0.multiplexed.load(Ordering::SeqCst);
            clock.poll(cx, &self.connection.0.gate, multiplexed);
        }
        Poll::Ready(Ok(()))
    }

    /// Whether a closing connection is still in its pause, `None` if it is not closing, with a wake
    /// set for the end of the step it is in. An error once its grace is over.
    fn poll_closing(&mut self, cx: &mut Context<'_>) -> io::Result<Option<bool>> {
        let Some(closed) = self.connection.0.gate.closed_at() else {
            return Ok(None);
        };
        // A stop leaves no step longer than the stopping limit. A connection closed long after the
        // stop, when its last call ended, still has its steps.
        let longest = self.stopped_at.map(|_| self.stopping_limit);
        let end = |step: Duration| closed + longest.map_or(step, |longest| step.min(longest));
        let (pause_end, grace_end) = (end(CLOSE_PAUSE), end(CLOSE_GRACE));
        loop {
            let now = Instant::now();
            if now >= grace_end {
                return Err(io::ErrorKind::ConnectionAborted.into());
            }
            let paused = now < pause_end;
            let due = if paused { pause_end } else { grace_end };
            let timer = self
                .closing
                .get_or_insert_with(|| Box::pin(tokio::time::sleep_until(due)));
            timer.as_mut().reset(due);
            // Ready already if the step has ended meanwhile: then look again.
            if timer.as_mut().poll(cx).is_pending() {
                return Ok(Some(paused));
            }
        }
    }

    fn check_quiet(&mut self, cx: &mut Context<'_>) -> io::Result<()> {
        let stopping = self.stopped_at.is_some();
        let multiplexed = self.connection.0.multiplexed.load(Ordering::SeqCst);
        if !self.counts_calls || !(stopping || multiplexed) {
            return Ok(());
        }
        let limit = self.current_limit();
        loop {
            // The task is noted before this count is read, so the last call cannot leave unseen.
            if self.connection.0.serving.load(Ordering::SeqCst) > 0 {
                return Ok(());
            }
            let waiting = multiplexed && self.connection.0.gate.calls() > 0;
            if !stopping && !waiting {
                return Ok(());
            }
            let served = *lock(&self.connection.0.last_served);
            // Calls that wait for their client are measured by what it takes of them: an HTTP/2
            // connection also moves bytes for a client that takes none.
            // A stop gives them the whole of the stopping limit from when it is seen.
            let since = if waiting {
                self.stopped_at
            } else {
                Some(self.last_moved)
            };
            let moved = served.max(since).unwrap_or(self.last_moved);
            let due = moved + limit;
            if Instant::now() >= due {
                return Err(io::ErrorKind::TimedOut.into());
            }
            let quiet = self
                .quiet
                .get_or_insert_with(|| Box::pin(tokio::time::sleep_until(due)));
            quiet.as_mut().reset(due);
            if quiet.as_mut().poll(cx).is_pending() {
                return Ok(());
            }
        }
    }

    fn write_timed(
        &mut self,
        cx: &mut Context<'_>,
        write: impl FnOnce(Pin<&mut TcpStream>, &mut Context<'_>) -> Poll<io::Result<usize>>,
        send: impl Fn(SockRef<'_>) -> io::Result<usize>,
    ) -> Poll<io::Result<usize>> {
        std::task::ready!(self.poll_usable(cx))?;
        let closing = self.poll_closing(cx)?.is_some();
        let (pause, limit, stopped_at) = (self.pause(), self.current_limit(), self.stopped_at);
        let mut polled = write(Pin::new(&mut self.stream), cx);
        if polled.is_pending() {
            let (since, next) = self
                .stalled
                .get_or_insert_with(|| (Instant::now(), Box::pin(tokio::time::sleep(pause))));
            while next.as_mut().poll(cx).is_ready() {
                match send(SockRef::from(&self.stream)) {
                    Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                        // A write blocked before the stop has the whole stopping limit.
                        let from = stopped_at.map_or(*since, |at| at.max(*since));
                        if from.elapsed() >= limit {
                            return Poll::Ready(Err(io::ErrorKind::TimedOut.into()));
                        }
                        next.as_mut().reset(Instant::now() + pause);
                    }
                    sent => {
                        polled = Poll::Ready(sent);
                        break;
                    }
                }
            }
        }
        self.connection
            .0
            .gate
            .set_write_stalled(polled.is_pending());
        if let Poll::Ready(written) = &polled {
            // A closing connection held its input back while this waited, and nothing else asks
            // for it again.
            if self.stalled.take().is_some() && closing {
                cx.waker().wake_by_ref();
            }
            if matches!(written, Ok(1..)) {
                self.wrote = true;
                if let Some(clock) = &mut self.clock {
                    clock.wrote();
                }
                self.last_moved = Instant::now();
                *lock(&self.connection.0.last_write) = Some(self.last_moved);
            }
        }
        polled
    }
}

impl AsyncRead for WriteLimited {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        std::task::ready!(self.poll_usable(cx))?;
        self.check_quiet(cx)?;
        // Also sets the wake for the end of the grace, which holds for a driver that closes too.
        let closing = self.poll_closing(cx)?;
        if let Some(paused) = closing.filter(|_| !self.driver_closes) {
            // Nothing is taken from the socket.
            if paused {
                return Poll::Pending;
            }
            // h2 writes what it has queued after a read that gives nothing, and drops it on the
            // end of the input. So the end waits for a turn in which nothing was written.
            let first = !std::mem::replace(&mut self.end_due, true);
            let wrote = std::mem::take(&mut self.wrote);
            if self.stalled.is_some() {
                return Poll::Pending;
            }
            if first || wrote {
                cx.waker().wake_by_ref();
                return Poll::Pending;
            }
            return Poll::Ready(Ok(()));
        }
        let before = buf.filled().len();
        let polled = Pin::new(&mut self.stream).poll_read(cx, buf);
        if buf.filled().len() > before {
            self.last_moved = Instant::now();
            let this = &mut *self;
            if let Some(clock) = &mut this.clock {
                clock.read(&this.connection.0.gate);
            }
        }
        polled
    }
}

impl AsyncWrite for WriteLimited {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.get_mut().write_timed(
            cx,
            |stream, cx| stream.poll_write(cx, buf),
            |socket| socket.send(buf),
        )
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        self.get_mut().write_timed(
            cx,
            |stream, cx| stream.poll_write_vectored(cx, bufs),
            |socket| socket.send_vectored(bufs),
        )
    }

    fn is_write_vectored(&self) -> bool {
        self.stream.is_write_vectored()
    }

    // A TCP stream holds nothing of its own back, so neither of these waits for the client.
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_shutdown(cx)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::AsyncReadExt as _;

    #[tokio::test]
    async fn a_running_listener_fails_an_http2_connection_only_when_every_call_waits() {
        const LIMIT: Duration = Duration::from_millis(50);
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let address = listener.local_addr().expect("address");
        let _client = TcpStream::connect(address).await.expect("connect");
        let (stream, _) = listener.accept().await.expect("accept");
        let mut server = WriteLimited::new(stream, LIMIT).counting_calls();
        server
            .connection
            .0
            .multiplexed
            .store(true, Ordering::SeqCst);
        let mut byte = [0];

        let idle = tokio::time::timeout(LIMIT * 4, server.read(&mut byte)).await;
        assert!(idle.is_err(), "a connection with no call was failed");

        let waiting = server.connection.call().expect("open");
        let served = server.connection.call().expect("open");
        waiting.turn().set_serving(false);
        let kept = tokio::time::timeout(LIMIT * 4, server.read(&mut byte)).await;
        assert!(
            kept.is_err(),
            "a connection with a call being served was failed"
        );

        served.turn().set_serving(false);
        let failed = tokio::time::timeout(Duration::from_secs(10), server.read(&mut byte))
            .await
            .expect("the connection was kept");
        assert_eq!(failed.expect_err("failed").kind(), io::ErrorKind::TimedOut);
    }

    #[tokio::test]
    async fn a_stopping_listener_keeps_a_quiet_connection_only_while_a_call_is_being_served() {
        const LIMIT: Duration = Duration::from_millis(50);
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let address = listener.local_addr().expect("address");
        let _client = TcpStream::connect(address).await.expect("connect");
        let (stream, _) = listener.accept().await.expect("accept");
        let mut server = WriteLimited::new(stream, LIMIT * 100)
            .closing_on(Box::pin(std::future::ready(())), LIMIT)
            .counting_calls();
        let call = server.connection.call().expect("open");
        let mut byte = [0];

        let kept = tokio::time::timeout(LIMIT * 4, server.read(&mut byte)).await;
        assert!(
            kept.is_err(),
            "a connection with a call being served was failed"
        );

        // The call now waits for the client.
        call.turn().set_serving(false);
        let failed = tokio::time::timeout(Duration::from_secs(10), server.read(&mut byte))
            .await
            .expect("the quiet connection was kept");
        assert_eq!(failed.expect_err("failed").kind(), io::ErrorKind::TimedOut);
    }

    /// A listener as both servers build it, and a client that has connected to it.
    async fn accepting() -> (WriteLimitedListener, TcpStream) {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let address = listener.local_addr().expect("address");
        let client = TcpStream::connect(address).await.expect("connect");
        let listener = WriteLimitedListener {
            listener,
            limit: Duration::from_secs(30),
            listeners: StopListeners::new(),
            stopping_limit: Duration::from_secs(30),
            connections: Connections::new(1),
        };
        (listener, client)
    }

    #[tokio::test]
    async fn the_http_listener_sends_what_it_accepts_without_delay() {
        let (mut listener, _client) = accepting().await;
        let (server, _) = axum::serve::Listener::accept(&mut listener).await;
        assert!(server.stream.nodelay().expect("the option"));
    }

    #[tokio::test]
    async fn the_grpc_listener_sends_what_it_accepts_without_delay() {
        let (listener, _client) = accepting().await;
        let mut incoming = std::pin::pin!(listener.incoming());
        let server = incoming.next().await.expect("open").expect("accept");
        assert!(server.stream.nodelay().expect("the option"));
    }

    #[tokio::test(start_paused = true)]
    async fn a_connection_waiting_for_its_place_is_closed_when_the_listener_stops() {
        let connections = Connections::new(1);
        let _idle = connections.admit().expect("room");
        let admitted = connections.admit().expect("the first is idle");
        let (listener, _client) = accepting().await;
        let (stream, _) = listener.listener.accept().await.expect("accept");
        let control = StopListeners::new();
        let limit = Duration::from_secs(30);
        let mut server = limited(
            stream,
            limit,
            &control,
            limit,
            Arc::clone(&connections),
            admitted,
        );
        let mut byte = [0; 1];
        let mut read = async |server: &mut WriteLimited| {
            std::future::poll_fn(|cx| {
                let mut buffer = ReadBuf::new(&mut byte);
                Poll::Ready(Pin::new(&mut *server).poll_read(cx, &mut buffer))
            })
            .await
        };

        assert!(read(&mut server).await.is_pending());
        control.signal_stop().expect("watched");
        let Poll::Ready(Err(error)) = read(&mut server).await else {
            panic!("it waits on");
        };
        assert_eq!(error.kind(), io::ErrorKind::ConnectionAborted);
    }

    /// A counting connection over a pair of sockets, and the client's end of them.
    async fn connection(limit: Duration) -> (WriteLimited, TcpStream) {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let address = listener.local_addr().expect("address");
        let client = TcpStream::connect(address).await.expect("connect");
        let (stream, _) = listener.accept().await.expect("accept");
        let server = WriteLimited::new(stream, limit).counting_calls();
        server
            .connection
            .0
            .multiplexed
            .store(true, Ordering::SeqCst);
        (server, client)
    }

    #[tokio::test]
    async fn a_connection_closed_long_after_the_stop_still_has_its_grace() {
        const LIMIT: Duration = Duration::from_millis(100);
        let (server, _client) = connection(LIMIT).await;
        let control = StopListeners::new();
        let mut server = server.closing_on(stop(&control), LIMIT);
        let handle = server.connection.clone();
        control.signal_stop().expect("watched");
        let mut send =
            async || std::future::poll_fn(|cx| Pin::new(&mut server).poll_write(cx, b"tail")).await;
        assert_eq!(send().await.expect("stopping"), 4);
        tokio::time::sleep(2 * LIMIT).await;

        assert!(handle.close_if_without_call());
        assert_eq!(send().await.expect("within its grace"), 4);
        tokio::time::sleep(2 * LIMIT).await;
        let error = send().await.expect_err("the grace is over");
        assert_eq!(error.kind(), io::ErrorKind::ConnectionAborted);
    }

    /// Sends with `write` until `Pending`, lets the client take all of it, and asks for one more
    /// send before the runtime has heard that there is room again. The pause between tries is
    /// replaced, so this does not test when the tries are made.
    async fn sends_directly(
        write: impl Fn(Pin<&mut WriteLimited>, &mut Context<'_>, &[u8]) -> Poll<io::Result<usize>>,
    ) {
        use std::io::Read as _;

        let (mut server, client) = connection(Duration::from_secs(600)).await;
        let mut client = client.into_std().expect("a blocking client");
        client.set_nonblocking(false).expect("a blocking client");
        client
            .set_read_timeout(Some(Duration::from_secs(10)))
            .expect("a read timeout");
        server.stream.writable().await.expect("writable");
        let bytes = vec![0; 64 * 1024];

        // One poll of this task, so the runtime cannot look at the socket in between.
        tokio::task::unconstrained(std::future::poll_fn(|cx| {
            let mut sent = 0;
            let mut full = false;
            // Far more than the two sockets' buffers hold.
            for _ in 0..4096 {
                let Poll::Ready(written) = write(Pin::new(&mut server), cx, &bytes) else {
                    full = true;
                    break;
                };
                let written = written.expect("send");
                assert!(written > 0, "a send of no bytes");
                sent += written;
            }
            assert!(full, "the socket never stopped taking");
            assert!(sent > 0, "the socket took nothing");
            client
                .read_exact(&mut vec![0; sent])
                .expect("what was sent");

            let tried_since = std::time::Instant::now();
            loop {
                // Retry until success: force the retry deadline, so the next try is due now.
                let due = Instant::now() - Duration::from_secs(1);
                let (_, next) = server.stalled.as_mut().expect("a blocked write");
                *next = Box::pin(tokio::time::sleep_until(due));
                if let Poll::Ready(written) = write(Pin::new(&mut server), cx, &bytes) {
                    assert!(written.expect("send") > 0);
                    break;
                }
                assert!(
                    tried_since.elapsed() < Duration::from_secs(10),
                    "nothing was sent to a socket with room"
                );
                std::thread::sleep(Duration::from_millis(1));
            }
            Poll::Ready(())
        }))
        .await;
    }

    #[tokio::test(start_paused = true)]
    async fn a_blocked_write_is_sent_directly_when_the_socket_has_room() {
        sends_directly(|server, cx, bytes| server.poll_write(cx, bytes)).await;
    }

    #[tokio::test(start_paused = true)]
    async fn a_blocked_vectored_write_is_sent_directly_when_the_socket_has_room() {
        sends_directly(|server, cx, bytes| {
            server.poll_write_vectored(cx, &[io::IoSlice::new(bytes)])
        })
        .await;
    }

    #[tokio::test(start_paused = true)]
    async fn a_closing_connection_is_given_nothing_to_read_for_its_pause() {
        let (mut server, _client) = connection(Duration::from_secs(30)).await;
        assert!(server.connection.close_for_test());
        let mut byte = [0];
        let almost = CLOSE_PAUSE - Duration::from_millis(1);
        let early = tokio::time::timeout(almost, server.read(&mut byte)).await;
        assert!(early.is_err(), "the end came within the pause");
        assert_eq!(server.read(&mut byte).await.expect("the end"), 0);
    }

    #[tokio::test]
    async fn an_http2_connection_is_kept_while_its_client_takes_what_is_queued() {
        const LIMIT: Duration = Duration::from_millis(200);
        let (mut server, _client) = connection(LIMIT).await;
        tokio::time::pause();
        let call = Arc::new(server.connection.call().expect("open"));
        let pieces: Vec<Piece> = (0..4)
            .map(|_| Piece {
                bytes: Bytes::new(),
                call: Arc::clone(&call),
            })
            .collect();
        call.turn().set_serving(false);

        let mut byte = [0];
        let read = tokio::time::timeout(LIMIT * 5 / 2, server.read(&mut byte));
        let taken = async {
            for piece in pieces {
                tokio::time::sleep(LIMIT / 2).await;
                drop(piece);
            }
        };
        let (kept, ()) = tokio::join!(read, taken);
        assert!(kept.is_err(), "a client that was taking was failed");
    }

    #[tokio::test]
    async fn a_stop_gives_a_waiting_http2_call_the_whole_stopping_limit() {
        const LIMIT: Duration = Duration::from_millis(200);
        let (server, _client) = connection(LIMIT * 100).await;
        tokio::time::pause();
        let mut server = server.closing_on(Box::pin(std::future::ready(())), LIMIT);
        let call = server.connection.call().expect("open");
        call.turn().set_serving(false);
        tokio::time::sleep(LIMIT * 2).await;

        let mut byte = [0];
        let kept = tokio::time::timeout(LIMIT / 2, server.read(&mut byte)).await;
        assert!(kept.is_err(), "failed with no time to take the answer");
        let failed = tokio::time::timeout(Duration::from_secs(10), server.read(&mut byte))
            .await
            .expect("the connection was kept");
        assert_eq!(failed.expect_err("failed").kind(), io::ErrorKind::TimedOut);
    }
}
