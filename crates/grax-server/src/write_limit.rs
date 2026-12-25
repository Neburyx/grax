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
//! that the server is still working on, on which nothing moves.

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
use axum::middleware::Next;
use axum::response::Response;
use axum::serve::IncomingStream;
use bytes::Bytes;
use http_body::{Frame, SizeHint};
use socket2::SockRef;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::{Instant, Sleep};

use crate::listener_control::StopListeners;

/// How often within the limit a connection that is doing nothing is looked at.
const TRIES_PER_LIMIT: u32 = 4;
const SHORTEST_PAUSE: Duration = Duration::from_millis(1);

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// What a request can see of the connection it arrived on.
#[derive(Clone, Default)]
pub(crate) struct ConnectionHandle(Arc<Connection>);

#[derive(Default)]
struct Connection {
    /// Calls the server is working on, rather than waiting for the client to take.
    serving: AtomicUsize,
    last_served: Mutex<Option<Instant>>,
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
        });
        turn.set_serving(true);
        Call(turn)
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
}

/// Whose turn it is on one call: the server's, or the client's to take what there is.
pub(crate) struct CallTurn {
    connection: ConnectionHandle,
    /// `None` once the call has ended.
    serving: Mutex<Option<bool>>,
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
        // The count first: a connection that sees the stop only after this still reads it.
        if connection.serving.fetch_sub(1, Ordering::SeqCst) == 1
            && connection.stopping.load(Ordering::SeqCst)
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
    }
}

/// A response body that keeps its call counted for as long as it lives, and says whose turn it is:
/// the server's while the body is working on a frame, the client's once one is there to be taken.
pub(crate) struct InCall<B = tonic::body::Body> {
    body: B,
    call: Option<Call>,
}

impl<B> InCall<B> {
    pub(crate) fn new(body: B, call: Option<Call>) -> Self {
        // The response is now the client's to take: the body is polled once it makes room.
        if let Some(call) = &call {
            call.turn().set_serving(false);
        }
        Self { body, call }
    }

    fn set_serving(&self, serving: bool) {
        if let Some(call) = &self.call {
            call.turn().set_serving(serving);
        }
    }
}

impl<B: http_body::Body<Data = Bytes> + Unpin> http_body::Body for InCall<B> {
    type Data = Bytes;
    type Error = B::Error;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
        let this = self.get_mut();
        this.set_serving(true);
        let polled = Pin::new(&mut this.body).poll_frame(cx);
        if polled.is_ready() {
            this.set_serving(false);
        }
        polled
    }

    fn is_end_stream(&self) -> bool {
        self.body.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.body.size_hint()
    }
}

/// Counts a request as a call on its connection from its head until the response has been sent or
/// dropped, the arrival of its body included.
pub(crate) async fn count_call(request: Request, next: Next) -> Response {
    let call = request
        .extensions()
        .get::<ConnectInfo<ConnectionHandle>>()
        .map(|info| info.0.call());
    let response = next.run(request).await;
    response.map(|body| axum::body::Body::new(InCall::new(body, call)))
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

impl axum::serve::Listener for WriteLimitedListener {
    type Io = WriteLimited;
    type Addr = SocketAddr;

    async fn accept(&mut self) -> (Self::Io, Self::Addr) {
        // axum's own accept, which waits out the errors that pass.
        let (stream, addr) = axum::serve::Listener::accept(&mut self.listener).await;
        let stream = WriteLimited::new(stream, self.limit)
            .closing_on(stop(&self.listeners), self.stopping_limit)
            .counting_calls();
        (stream, addr)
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
        if !self.counts_calls || self.stopped_at.is_none() {
            return Ok(());
        }
        let limit = self.stopping_limit;
        let quiet = self
            .quiet
            .get_or_insert_with(|| Box::pin(tokio::time::sleep(limit)));
        loop {
            // The task is noted before this count is read, so the last call cannot leave unseen.
            if self.connection.0.serving.load(Ordering::SeqCst) > 0 {
                return Ok(());
            }
            let moved = lock(&self.connection.0.last_served)
                .map_or(self.last_moved, |served| served.max(self.last_moved));
            let due = moved + limit;
            if Instant::now() >= due {
                return Err(io::ErrorKind::TimedOut.into());
            }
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
}
