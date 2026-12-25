//! Limits on how long a connection is kept for a client that does nothing.
//!
//! The HTTP stacks keep bytes until the socket takes them. A client that does not read would keep
//! them, and whatever they still hold, for as long as the connection stays open; past the limit the
//! write fails and the connection is closed. A connection with nothing to write is not timed, until
//! its listener is stopping: an HTTP/2 connection then stays open until its client answers, so one
//! with no call left on which nothing moves for the limit is failed.
//!
//! The socket is not called writable again until much of its send buffer has drained, which takes a
//! slow client longer than the limit. While it is taking nothing, a send is therefore tried directly
//! a few times within the limit, and only a buffer with no room at all for that long counts.

use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::Bytes;
use http_body::{Frame, SizeHint};
use socket2::SockRef;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::{Instant, Sleep};

/// How often within the limit a connection that is doing nothing is looked at.
const TRIES_PER_LIMIT: u32 = 4;
const SHORTEST_PAUSE: Duration = Duration::from_millis(1);

/// What a request can see of the connection it arrived on.
#[derive(Clone, Default)]
pub(crate) struct ConnectionHandle(Arc<Connection>);

#[derive(Default)]
struct Connection {
    calls: AtomicUsize,
}

impl ConnectionHandle {
    /// Count a call on the connection until what is returned is dropped.
    pub(crate) fn call(&self) -> Call {
        self.0.calls.fetch_add(1, Ordering::Relaxed);
        Call(self.clone())
    }

    fn has_calls(&self) -> bool {
        self.0.calls.load(Ordering::Relaxed) > 0
    }
}

pub(crate) struct Call(ConnectionHandle);

impl Drop for Call {
    fn drop(&mut self) {
        (self.0).0.calls.fetch_sub(1, Ordering::Relaxed);
    }
}

/// A response body that keeps its call counted for as long as it lives.
pub(crate) struct InCall {
    pub(crate) body: tonic::body::Body,
    pub(crate) _call: Option<Call>,
}

impl http_body::Body for InCall {
    type Data = Bytes;
    type Error = tonic::Status;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
        Pin::new(&mut self.get_mut().body).poll_frame(cx)
    }

    fn is_end_stream(&self) -> bool {
        self.body.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.body.size_hint()
    }
}

/// Resolves once the listener has been told to stop.
pub(crate) type Stop = Pin<Box<dyn Future<Output = ()> + Send>>;

/// A [`TcpListener`] whose connections carry the limit.
pub(crate) struct WriteLimitedListener {
    pub(crate) listener: TcpListener,
    pub(crate) limit: Duration,
}

impl axum::serve::Listener for WriteLimitedListener {
    type Io = WriteLimited;
    type Addr = SocketAddr;

    async fn accept(&mut self) -> (Self::Io, Self::Addr) {
        // axum's own accept, which waits out the errors that pass.
        let (stream, addr) = axum::serve::Listener::accept(&mut self.listener).await;
        (WriteLimited::new(stream, self.limit), addr)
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
    /// Set once the listener is stopping: when to look at the connection next.
    closing: Option<Pin<Box<Sleep>>>,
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
            closing: None,
        }
    }

    /// Fail the connection if, once `stop` has resolved, it has no call and nothing moves on it
    /// for the limit.
    pub(crate) fn closing_on(mut self, stop: Stop) -> Self {
        self.stop = Some(stop);
        self
    }

    fn pause(&self) -> Duration {
        (self.limit / TRIES_PER_LIMIT).max(SHORTEST_PAUSE)
    }

    fn check_wanted(&mut self, cx: &mut Context<'_>) -> io::Result<()> {
        let pause = self.pause();
        if self
            .stop
            .as_mut()
            .is_some_and(|stop| stop.as_mut().poll(cx).is_ready())
        {
            self.stop = None;
            self.last_moved = Instant::now();
            self.closing = Some(Box::pin(tokio::time::sleep(pause)));
        }
        let Some(look) = self.closing.as_mut() else {
            return Ok(());
        };
        while look.as_mut().poll(cx).is_ready() {
            if !self.connection.has_calls() && self.last_moved.elapsed() >= self.limit {
                return Err(io::ErrorKind::TimedOut.into());
            }
            look.as_mut().reset(Instant::now() + pause);
        }
        Ok(())
    }

    fn write_timed(
        &mut self,
        cx: &mut Context<'_>,
        write: impl FnOnce(Pin<&mut TcpStream>, &mut Context<'_>) -> Poll<io::Result<usize>>,
        send: impl Fn(SockRef<'_>) -> io::Result<usize>,
    ) -> Poll<io::Result<usize>> {
        let pause = self.pause();
        let mut polled = write(Pin::new(&mut self.stream), cx);
        if polled.is_pending() {
            let (since, next) = self
                .stalled
                .get_or_insert_with(|| (Instant::now(), Box::pin(tokio::time::sleep(pause))));
            while next.as_mut().poll(cx).is_ready() {
                match send(SockRef::from(&self.stream)) {
                    Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                        if since.elapsed() >= self.limit {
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
        self.check_wanted(cx)?;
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
    async fn a_stopping_listener_keeps_a_quiet_connection_only_while_it_has_a_call() {
        const LIMIT: Duration = Duration::from_millis(50);
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let address = listener.local_addr().expect("address");
        let _client = TcpStream::connect(address).await.expect("connect");
        let (stream, _) = listener.accept().await.expect("accept");
        let mut server =
            WriteLimited::new(stream, LIMIT).closing_on(Box::pin(std::future::ready(())));
        let call = server.connection.call();
        let mut byte = [0];

        let kept = tokio::time::timeout(LIMIT * 4, server.read(&mut byte)).await;
        assert!(kept.is_err(), "a connection with a call was failed");

        drop(call);
        let failed = tokio::time::timeout(Duration::from_secs(10), server.read(&mut byte))
            .await
            .expect("the quiet connection was kept");
        assert_eq!(failed.expect_err("failed").kind(), io::ErrorKind::TimedOut);
    }
}
