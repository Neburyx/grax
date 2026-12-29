//! The one message of a gRPC call, received and charged to the memory ceiling before tonic sees any
//! of it, so that tonic makes no room for bytes that have not arrived or are not counted.

use std::collections::VecDeque;
use std::pin::Pin;
use std::sync::{Arc, Mutex, PoisonError};
use std::task::{Context, Poll};

use bytes::{Bytes, BytesMut};
use http_body::{Body, Frame};

use grax_core::{MemoryGovernor, MemoryOwner, Reservation};
use grax_wire::proto::{proto_request_memory_bound, ProtoRequest};

/// The compression flag and the message length ahead of each message.
pub(crate) const GRPC_HEADER_LEN: usize = 5;

type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// What tonic's own buffer can hold beside the message.
const TONIC_BUFFER: usize = 16 * 1024;

/// The room of a received message, for the handler that takes the decoded request on.
#[derive(Clone)]
pub(crate) struct Room(Arc<Mutex<Option<Reservation>>>);

impl Room {
    /// The room of this request, if it was charged and nothing has taken it.
    pub(crate) fn take(extensions: &tonic::Extensions) -> Option<Reservation> {
        let room = extensions.get::<Room>()?;
        room.0.lock().unwrap_or_else(PoisonError::into_inner).take()
    }
}

/// Why a call is answered without tonic.
pub(crate) enum Refused {
    NoRoom,
    /// The body ended inside its message; the text is what tonic answers to that.
    Cut(&'static str),
}

/// The body handed to tonic: what has been received, and then what of the request is still to come,
/// without its data.
struct Received<B> {
    frames: VecDeque<Result<Frame<Bytes>, BoxError>>,
    rest: Option<Pin<Box<B>>>,
}

impl<B> Body for Received<B>
where
    B: Body<Data = Bytes>,
    B::Error: Into<BoxError>,
{
    type Data = Bytes;
    type Error = BoxError;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, BoxError>>> {
        let this = self.get_mut();
        if let Some(frame) = this.frames.pop_front() {
            return Poll::Ready(Some(frame));
        }
        let Some(rest) = this.rest.as_mut() else {
            return Poll::Ready(None);
        };
        loop {
            match std::task::ready!(rest.as_mut().poll_frame(cx)) {
                Some(Ok(frame)) if frame.is_data() => {}
                next => return Poll::Ready(next.map(|frame| frame.map_err(Into::into))),
            }
        }
    }

    fn is_end_stream(&self) -> bool {
        self.frames.is_empty() && self.rest.as_ref().is_none_or(|rest| rest.is_end_stream())
    }
}

/// Receives the request up to the end of its first message, of `length` bytes, and keeps that. The
/// data that follows it is read and dropped as tonic reads on. A message of up to `free` bytes is not charged.
pub(crate) async fn receive<B>(
    mut body: Pin<Box<B>>,
    length: usize,
    request: ProtoRequest,
    governor: &MemoryGovernor,
    free: usize,
) -> Result<(tonic::body::Body, Option<Room>), Refused>
where
    B: Body<Data = Bytes> + Send + 'static,
    B::Error: Into<BoxError>,
{
    let no_room = |_| Refused::NoRoom;
    let whole = length.saturating_add(GRPC_HEADER_LEN);
    let mut room = governor
        .try_reserve(MemoryOwner::Query, 0)
        .map_err(no_room)?;
    let mut held = BytesMut::new();
    // A trailers frame or the body's error, which tonic is to see as it came.
    let mut tail = None;
    while let Some(next) = std::future::poll_fn(|cx| body.as_mut().poll_frame(cx)).await {
        let data = match next.map(Frame::into_data) {
            Ok(Ok(data)) => data,
            Ok(Err(trailers)) => {
                tail = Some(Ok(trailers));
                continue;
            }
            Err(error) => {
                tail = Some(Err(error.into()));
                break;
            }
        };
        let data = &data[..data.len().min(whole - held.len())];
        let arrived = held.len() + data.len();
        if arrived > held.capacity() {
            let capacity = held.capacity().saturating_mul(2).min(whole).max(arrived);
            let old = room.bytes();
            if length > free {
                // Both buffers are held while one is copied to the other.
                room.try_grow(capacity).map_err(no_room)?;
            }
            let mut grown = BytesMut::with_capacity(capacity);
            grown.extend_from_slice(&held);
            // The old buffer is freed before its room is given back.
            held = grown;
            room.shrink(old);
        }
        held.extend_from_slice(data);
        if held.len() == whole {
            break;
        }
    }
    let mut frames = VecDeque::new();
    if held.len() < whole {
        if !matches!(tail, Some(Err(_))) {
            return Err(Refused::Cut(if held.len() == GRPC_HEADER_LEN {
                "Missing request message."
            } else {
                "Unexpected EOF decoding stream."
            }));
        }
        frames.extend(tail);
        let cut: Received<B> = Received { frames, rest: None };
        return Ok((tonic::body::Body::new(cut), None));
    }
    let charged = length > free;
    if charged {
        let decoded = proto_request_memory_bound(request, &held[GRPC_HEADER_LEN..]);
        let buffered = length.saturating_add(TONIC_BUFFER);
        room.try_grow(buffered.saturating_add(decoded))
            .map_err(no_room)?;
    }
    // Apart, so that tonic sizes its buffer from the header before the message is in it.
    let header = held.split_to(GRPC_HEADER_LEN).freeze();
    frames.push_back(Ok(Frame::data(header)));
    frames.push_back(Ok(Frame::data(held.freeze())));
    let room = charged.then(|| Room(Arc::new(Mutex::new(Some(room)))));
    let rest = Some(body);
    Ok((tonic::body::Body::new(Received { frames, rest }), room))
}
