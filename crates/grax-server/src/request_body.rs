//! How long a request body may take to arrive, from the request head to its end. Past that the body
//! fails, which ends its own request only. The time is looked at when more of the body is awaited, so
//! one that is already there is read however late.

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::Bytes;
use http_body::{Body, Frame, SizeHint};
use tokio::time::{Instant, Sleep};

type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// The error of a body that did not arrive in time.
#[derive(Debug)]
pub(crate) struct BodyTimedOut;

impl std::fmt::Display for BodyTimedOut {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("the request body did not arrive in time")
    }
}

impl std::error::Error for BodyTimedOut {}

/// A body whose last bytes arrive just before the time runs out may still be refused, when it is next
/// looked at after it; nothing of the request has run then, and it can be sent again.
pub(crate) struct TimedBody<B> {
    body: B,
    /// `None` for a request with no limit.
    due: Option<Instant>,
    /// Made when the body is first waited for.
    timer: Option<Pin<Box<Sleep>>>,
    expired: Arc<AtomicBool>,
}

impl<B> TimedBody<B> {
    pub(crate) fn new(body: B, limit: Option<Duration>) -> Self {
        Self {
            body,
            due: limit.map(|limit| Instant::now() + limit),
            timer: None,
            expired: Arc::default(),
        }
    }

    /// Set once the body has failed for its time.
    pub(crate) fn expired(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.expired)
    }
}

impl<B> Body for TimedBody<B>
where
    B: Body<Data = Bytes> + Unpin,
    B::Error: Into<BoxError>,
{
    type Data = Bytes;
    type Error = BoxError;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, BoxError>>> {
        let this = self.get_mut();
        if let Poll::Ready(next) = Pin::new(&mut this.body).poll_frame(cx) {
            return Poll::Ready(next.map(|frame| frame.map_err(Into::into)));
        }
        let Some(due) = this.due else {
            return Poll::Pending;
        };
        let timer = this
            .timer
            .get_or_insert_with(|| Box::pin(tokio::time::sleep_until(due)));
        std::task::ready!(timer.as_mut().poll(cx));
        this.expired.store(true, Ordering::SeqCst);
        Poll::Ready(Some(Err(Box::new(BodyTimedOut))))
    }

    fn is_end_stream(&self) -> bool {
        self.body.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.body.size_hint()
    }
}

#[cfg(test)]
mod tests {
    use http_body_util::BodyExt;
    use tokio_stream::wrappers::ReceiverStream;

    use super::*;

    const SECOND: Duration = Duration::from_secs(1);

    #[tokio::test(start_paused = true)]
    async fn a_body_that_is_already_there_is_read_however_late() {
        let body = TimedBody::new(axum::body::Body::from("whole"), Some(SECOND));
        tokio::time::sleep(60 * SECOND).await;
        let read = body.collect().await.expect("read").to_bytes();
        assert_eq!(read, "whole");
    }

    #[tokio::test(start_paused = true)]
    async fn pieces_do_not_extend_the_time() {
        let (pieces, body) = tokio::sync::mpsc::channel::<Result<Bytes, std::io::Error>>(1);
        tokio::spawn(async move {
            while pieces.send(Ok(Bytes::from_static(b"."))).await.is_ok() {
                tokio::time::sleep(25 * SECOND).await;
            }
        });
        let body = axum::body::Body::from_stream(ReceiverStream::new(body));
        let body = TimedBody::new(body, Some(60 * SECOND));
        let expired = body.expired();
        let asked = Instant::now();
        let error = body.collect().await.expect_err("it never ends");
        assert!(error.is::<BodyTimedOut>());
        assert_eq!(asked.elapsed().as_secs(), 60);
        assert!(expired.load(Ordering::SeqCst));
    }
}
