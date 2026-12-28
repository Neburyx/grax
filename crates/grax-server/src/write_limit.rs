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

use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use axum::extract::connect_info::{ConnectInfo, Connected};
use axum::extract::Request;
use axum::http::Version;
use axum::middleware::Next;
use axum::response::Response;
use axum::serve::IncomingStream;
use bytes::Bytes;
use http_body::{Frame, SizeHint};
use socket2::SockRef;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::{Instant, Sleep};
use tokio_stream::wrappers::TcpListenerStream;
use tokio_stream::{Stream, StreamExt as _};

use crate::listener_control::StopListeners;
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
    /// Calls not yet over.
    calls: AtomicUsize,
    /// Calls the server is working on, rather than waiting for the client to take.
    serving: AtomicUsize,
    /// Set for an HTTP/2 connection, where a connection whose every call waits for its client is
    /// failed whether or not the listener is stopping.
    multiplexed: AtomicBool,
    last_served: Mutex<Option<Instant>>,
    last_write: Mutex<Option<Instant>>,
    /// Set once the connection has seen its listener stopping: only then does it look at its calls.
    stopping: AtomicBool,
    /// The task driving the connection.
    task: Mutex<Option<Waker>>,
}

impl ConnectionHandle {
    /// A call on the connection, which the server is working on until it says otherwise.
    pub(crate) fn call(&self) -> Call {
        let turn = Arc::new(CallTurn {
            connection: self.clone(),
            serving: Mutex::new(Some(false)),
            last_taken: Mutex::new(None),
        });
        // Stamped before the call is counted: a connection that sees the call before it is being
        // served must not measure it from the call before.
        *lock(&self.0.last_served) = Some(Instant::now());
        self.0.calls.fetch_add(1, Ordering::SeqCst);
        turn.set_serving(true);
        Call(turn)
    }

    /// When the socket last took bytes.
    pub(crate) fn last_write(&self) -> Option<Instant> {
        *lock(&self.0.last_write)
    }

    fn wake(&self) {
        let task = lock(&self.0.task).take();
        if let Some(task) = task {
            task.wake();
        }
    }

    /// Note the task to wake when the last call leaves the server's turn.
    fn watch(&self, cx: &Context<'_>) {
        *lock(&self.0.task) = Some(cx.waker().clone());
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
            self.connection.wake();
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
        self.0.connection.0.calls.fetch_sub(1, Ordering::SeqCst);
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
    let call = Arc::new(connection.call());
    if multiplexed {
        request.extensions_mut().insert(call.turn());
    }
    let response = next.run(request).await;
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
}

/// An accepted connection of either listener.
fn limited(
    stream: TcpStream,
    limit: Duration,
    stopping: Stop,
    stopping_limit: Duration,
) -> WriteLimited {
    WriteLimited::new(stream, limit)
        .closing_on(stopping, stopping_limit)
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
        } = self;
        TcpListenerStream::new(listener).map(move |stream| {
            let stopping = stop(&listeners);
            stream.map(|stream| limited(stream, limit, stopping, stopping_limit))
        })
    }
}

impl axum::serve::Listener for WriteLimitedListener {
    type Io = WriteLimited;
    type Addr = SocketAddr;

    async fn accept(&mut self) -> (Self::Io, Self::Addr) {
        // axum's own accept, which waits out the errors that pass.
        let (stream, addr) = axum::serve::Listener::accept(&mut self.listener).await;
        let stopping = stop(&self.listeners);
        (
            limited(stream, self.limit, stopping, self.stopping_limit),
            addr,
        )
    }

    fn local_addr(&self) -> io::Result<Self::Addr> {
        self.listener.local_addr()
    }
}

impl Connected<IncomingStream<'_, WriteLimitedListener>> for ConnectionHandle {
    fn connect_info(stream: IncomingStream<'_, WriteLimitedListener>) -> Self {
        stream.io().connection.clone()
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
    /// The bound once the listener is stopping, where it is shorter than `limit`.
    stopping_limit: Duration,
    /// Whether the connection's calls are counted, so that one without any may be failed.
    counts_calls: bool,
    /// When to look for a quiet connection next.
    quiet: Option<Pin<Box<Sleep>>>,
}

impl WriteLimited {
    pub(crate) fn new(stream: TcpStream, limit: Duration) -> Self {
        // The small last piece of an answer must not wait for the client to acknowledge the one
        // before it. A socket that refuses the option is served all the same.
        let _ = stream.set_nodelay(true);
        Self {
            stream,
            limit,
            connection: ConnectionHandle::default(),
            stalled: None,
            last_moved: Instant::now(),
            stop: None,
            stopped_at: None,
            stopping_limit: limit,
            counts_calls: false,
            quiet: None,
        }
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
            let waiting = multiplexed && self.connection.0.calls.load(Ordering::SeqCst) > 0;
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
        self.notice_stop(cx);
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
        if let Poll::Ready(written) = &polled {
            self.stalled = None;
            if matches!(written, Ok(1..)) {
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
        self.connection.watch(cx);
        self.notice_stop(cx);
        self.check_quiet(cx)?;
        let before = buf.filled().len();
        let polled = Pin::new(&mut self.stream).poll_read(cx, buf);
        if buf.filled().len() > before {
            self.last_moved = Instant::now();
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

        let waiting = server.connection.call();
        let served = server.connection.call();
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
        let call = server.connection.call();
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

    #[tokio::test]
    async fn an_http2_connection_is_kept_while_its_client_takes_what_is_queued() {
        const LIMIT: Duration = Duration::from_millis(200);
        let (mut server, _client) = connection(LIMIT).await;
        tokio::time::pause();
        let call = Arc::new(server.connection.call());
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
        let call = server.connection.call();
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
