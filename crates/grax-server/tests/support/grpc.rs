//! In-process gRPC test harness (Phase 5 Slice 19.2, decision D5).
//!
//! Drives the generated `GraxServer<GrpcAdapter>` as a Tower service via `tower::ServiceExt::oneshot`
//! under an ordinary current-thread `#[tokio::test]` runtime — NO socket, NO tonic `Channel`, NO
//! generated production client, NO multi-thread runtime. It exercises the real generated routing,
//! prost codec integration, server streaming, response-body backpressure, metadata, and status
//! trailers.
//!
//! The request path prost-encodes a message, prepends the standard 5-byte gRPC length prefix, and
//! builds an HTTP/2 gRPC request to the exact `/grax.v1.Grax/{Method}` path. The response path
//! INCREMENTALLY deframes the body — a protobuf message may span HTTP body frames, and multiple gRPC
//! messages may share one frame — reassembling across frame boundaries via a running buffer, then
//! reads `grpc-status`/`grpc-message`/details/`x-request-id` from the trailers (or the trailers-only
//! headers of a pre-first-byte error) through `tonic::Status::from_header_map`.

// A shared test-support module grows across sub-slices; not every helper is used by the first
// consumer, so allow dead code rather than churn `#[allow]`s as later tests wire the rest in.
#![allow(dead_code)]

use std::future::poll_fn;
use std::pin::Pin;

use axum::http::{HeaderMap, Request, StatusCode, Version};
use bytes::{Buf, Bytes, BytesMut};
use http_body::Body as HttpBody;
use http_body_util::Full;
use prost::Message;
use tonic::{Code, Status};
use tower::ServiceExt as _;

use grax_server::GrpcAdapter;

/// The gRPC service path prefix.
pub const SERVICE: &str = "grax.v1.Grax";

/// Frame one already-encoded protobuf message with the standard uncompressed 5-byte gRPC length
/// prefix: a 1-byte compression flag (`0` = none) then a 4-byte big-endian message length.
pub fn frame(message: &[u8]) -> Bytes {
    let mut framed = BytesMut::with_capacity(5 + message.len());
    framed.extend_from_slice(&[0]);
    framed.extend_from_slice(&(message.len() as u32).to_be_bytes());
    framed.extend_from_slice(message);
    framed.freeze()
}

/// Build an HTTP/2 gRPC `POST /grax.v1.Grax/{method}` request carrying `framed` bytes.
pub fn request(method: &str, framed: Bytes) -> Request<Full<Bytes>> {
    Request::builder()
        .method("POST")
        .version(Version::HTTP_2)
        .uri(format!("/{SERVICE}/{method}"))
        .header("content-type", "application/grpc")
        .header("te", "trailers")
        .body(Full::new(framed))
        .expect("build gRPC request")
}

/// A live in-process gRPC call: the initial response head plus an incremental frame reader over the
/// response body. Deframes logical gRPC messages across HTTP body-frame boundaries.
pub struct GrpcCall {
    /// The HTTP status of the response head (always `200` for gRPC, even on error — the gRPC status
    /// rides the trailers, or the trailers-only headers of a pre-first-byte error).
    pub http_status: StatusCode,
    /// The response head metadata (carries `x-request-id`, and — for a trailers-only error — the
    /// `grpc-status`).
    pub headers: HeaderMap,
    body: Pin<Box<tonic::body::Body>>,
    buf: BytesMut,
    trailers: Option<HeaderMap>,
    ended: bool,
}

/// Drive one in-process gRPC call to its live reader. Consumes the adapter into its FULL production
/// Tower service via `GrpcAdapter::into_service()` — the `GrpcService` correlation + request-size
/// preflight wrapper around the generated `GraxServer<GrpcAdapter>` (Phase 5 Slice 19.3), so the harness
/// exercises the exact service `serve_grpc` drives — and drives it via `oneshot`.
pub async fn call(adapter: GrpcAdapter, method: &str, framed: Bytes) -> GrpcCall {
    let service = adapter.into_service();
    let response = service
        .oneshot(request(method, framed))
        .await
        .expect("gRPC service responds (Infallible)");
    let (parts, body) = response.into_parts();
    GrpcCall {
        http_status: parts.status,
        headers: parts.headers,
        body: Box::pin(body),
        buf: BytesMut::new(),
        trailers: None,
        ended: false,
    }
}

/// Encode + frame `message`, drive the call, and fully collect the outcome (the common case).
pub async fn call_message<M: Message>(
    adapter: GrpcAdapter,
    method: &str,
    message: &M,
) -> GrpcOutcome {
    call(adapter, method, frame(&message.encode_to_vec()))
        .await
        .finish()
        .await
}

/// Like [`call_message`], but with one extra request header (e.g. `grpc-timeout`) set before the call
/// is driven (Stage S3a, sub-slice S3a-a, Story 5b) — proves a rejection is not accidentally bypassed
/// or produced by a live deadline racing the request.
pub async fn call_message_with_header<M: Message>(
    adapter: GrpcAdapter,
    method: &str,
    message: &M,
    header_name: &str,
    header_value: &str,
) -> GrpcOutcome {
    let mut req = request(method, frame(&message.encode_to_vec()));
    req.headers_mut().insert(
        axum::http::HeaderName::from_bytes(header_name.as_bytes()).expect("valid header name"),
        header_value.parse().expect("valid header value"),
    );
    let service = adapter.into_service();
    let response = service
        .oneshot(req)
        .await
        .expect("gRPC service responds (Infallible)");
    let (parts, body) = response.into_parts();
    GrpcCall {
        http_status: parts.status,
        headers: parts.headers,
        body: Box::pin(body),
        buf: BytesMut::new(),
        trailers: None,
        ended: false,
    }
    .finish()
    .await
}

impl GrpcCall {
    /// Pull the next logical gRPC message, reassembling across body frames. Returns `None` once the
    /// body ends (trailers frame, clean EOF, or a mid-stream transport error). A mid-stream error ends
    /// the reader WITHOUT producing a synthetic message, so a truncated stream is never mistaken for a
    /// clean one — the caller inspects the resulting `grpc-status`.
    pub async fn next_message(&mut self) -> Option<Bytes> {
        loop {
            // A complete framed message already buffered?
            if self.buf.len() >= 5 {
                let len = u32::from_be_bytes(self.buf[1..5].try_into().unwrap()) as usize;
                if self.buf.len() >= 5 + len {
                    self.buf.advance(5);
                    return Some(self.buf.split_to(len).freeze());
                }
            }
            if self.ended {
                return None;
            }
            let frame = poll_fn(|cx| self.body.as_mut().poll_frame(cx)).await;
            match frame {
                Some(Ok(frame)) => match frame.into_data() {
                    Ok(data) => self.buf.extend_from_slice(&data),
                    // A non-data frame: trailers end the gRPC message stream.
                    Err(frame) => {
                        if let Ok(trailers) = frame.into_trailers() {
                            self.trailers = Some(trailers);
                        }
                        self.ended = true;
                    }
                },
                // A mid-stream transport error (e.g. a `Some(Err(_))` from an errored body): stop
                // without emitting a message.
                Some(Err(_)) => self.ended = true,
                None => self.ended = true,
            }
        }
    }

    /// Drain the remaining messages and resolve the final gRPC status/metadata.
    pub async fn finish(mut self) -> GrpcOutcome {
        let mut messages = Vec::new();
        while let Some(message) = self.next_message().await {
            messages.push(message);
        }
        // The gRPC status is in the trailers on a normal stream, or in the trailers-only response head
        // for a pre-first-byte error.
        let (status_headers, from) = match &self.trailers {
            Some(trailers) if trailers.contains_key("grpc-status") => {
                (trailers, StatusSource::Trailers)
            }
            _ => (&self.headers, StatusSource::Headers),
        };
        let (status, status_source) = match Status::from_header_map(status_headers) {
            Some(status) => (status, from),
            None => (Status::new(Code::Ok, ""), StatusSource::Synthesized),
        };
        let request_id = header_str(&self.headers, "x-request-id").or_else(|| {
            status
                .metadata()
                .get("x-request-id")
                .and_then(|v| v.to_str().ok())
                .map(str::to_owned)
        });
        GrpcOutcome {
            http_status: self.http_status,
            messages,
            status: status.code(),
            status_source,
            grpc_message: (!status.message().is_empty()).then(|| status.message().to_owned()),
            details: (!status.details().is_empty())
                .then(|| Bytes::copy_from_slice(status.details())),
            request_id,
        }
    }
}

fn header_str(headers: &HeaderMap, name: &str) -> Option<String> {
    headers
        .get(name)
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned)
}

/// Where [`GrpcOutcome::status`] came from, so a test can tell a real `grpc-status` from the
/// harness's `Ok` default for a response that carried none.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StatusSource {
    /// The trailers frame of a normal stream.
    Trailers,
    /// The response head (a trailers-only response).
    Headers,
    /// No `grpc-status` anywhere: `status` is the synthesized `Ok`.
    Synthesized,
}

/// The fully-collected outcome of one in-process gRPC call.
pub struct GrpcOutcome {
    pub http_status: StatusCode,
    /// The deframed logical protobuf message payloads, in order (decode per method).
    pub messages: Vec<Bytes>,
    pub status: Code,
    pub status_source: StatusSource,
    pub grpc_message: Option<String>,
    /// The decoded (base64-decoded) `grpc-status-details-bin` payload, if any — a prost-encoded
    /// `proto::ErrorDetail`.
    pub details: Option<Bytes>,
    pub request_id: Option<String>,
}

impl GrpcOutcome {
    /// Decode every collected message as `M`.
    pub fn decode_all<M: Message + Default>(&self) -> Vec<M> {
        self.messages
            .iter()
            .map(|m| M::decode(m.clone()).expect("decode gRPC message"))
            .collect()
    }

    /// Decode the single expected message as `M` (panics unless exactly one was collected).
    pub fn decode_one<M: Message + Default>(&self) -> M {
        assert_eq!(
            self.messages.len(),
            1,
            "expected exactly one gRPC message, got {}",
            self.messages.len()
        );
        M::decode(self.messages[0].clone()).expect("decode gRPC message")
    }
}
