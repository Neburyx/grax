//! The memory a request holds while it is received and decoded, and what is answered where there
//! is no room for it.

#![cfg(test)]

use std::collections::HashMap;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use axum::body::{to_bytes, Body, Bytes};
use axum::http::{header, Method, Request, Response, StatusCode};
use axum::Router;
use grax::Database;
use grax_core::{MemoryOwner, Value};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_wire::{
    decode_error_response, decode_memory_bound, decode_query_request, proto, WireCell,
    WireErrorCode, WireQueryHandle, WIRE_VERSION,
};
use http_body::Frame;
use http_body_util::BodyExt as _;
use tokio::sync::mpsc::{unbounded_channel, UnboundedReceiver};
use tonic::Code;
use tower::ServiceExt as _;

use crate::grpc::{GrpcAdapter, GrpcConfig};

use crate::http::router_with_request_limit;
use crate::param_bytes::param_bytes;
use crate::writer::{ChargedParams, Parameters};
use crate::{ExecutionService, ServerConfig};

const LIMIT: usize = 4 << 20;
const MESSAGE: &str = "The request needs more memory than is free now.";

struct Fixture {
    service: Arc<ExecutionService>,
    database: OwnedTemporaryDatabase<Database>,
}

impl Fixture {
    fn new(tag: &str) -> Self {
        let cleanup = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve(&format!("request-{tag}")).unwrap(),
        );
        let database = OwnedTemporaryDatabase::create(&cleanup, |path| Database::create(path))
            .expect("create database");
        let service = ExecutionService::start(database.handle().clone(), ServerConfig::default())
            .expect("start service");
        Self { service, database }
    }

    fn router(&self, operator_routes: bool) -> Router {
        router_with_request_limit(Arc::clone(&self.service), 1 << 20, LIMIT, operator_routes)
    }

    fn charged(&self) -> usize {
        self.service.governor().in_use_by(MemoryOwner::Query)
    }

    /// Holds all of the ceiling but `free` bytes.
    fn leave(&self, free: usize) -> grax_core::Reservation {
        let governor = self.service.governor();
        let rest = governor.cap() - governor.in_use() - free;
        governor.try_reserve(MemoryOwner::Query, rest).unwrap()
    }

    async fn wait_until(&self, what: &str, done: impl Fn() -> bool) {
        tokio::time::timeout(Duration::from_secs(20), async {
            while !done() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("{what}: {} bytes charged", self.charged()));
    }
}

fn http(method: Method, path: &str, body: Body) -> Request<Body> {
    Request::builder()
        .method(method)
        .uri(path)
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::HOST, "localhost")
        .body(body)
        .unwrap()
}

fn query(statement: &str, params: &str) -> String {
    format!(
        "{{\"format_version\":{},\"query_handle\":\"{}\",\"statement\":\"{statement}\",\
         \"mode\":\"auto\",\"framing\":\"json\",\"params\":{params}}}",
        WIRE_VERSION.0,
        WireQueryHandle::from_bytes([7; 16]).as_str(),
    )
}

/// The status of an answer, and its code and message if it is an error.
async fn ask(
    router: Router,
    request: Request<Body>,
) -> (StatusCode, Option<(WireErrorCode, String)>) {
    let response = router.oneshot(request).await.unwrap();
    let status = response.status();
    let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    let error = decode_error_response(&body).ok();
    (status, error.map(|e| (e.code, e.message)))
}

#[tokio::test]
async fn a_request_with_no_room_is_refused_on_every_route_that_reads_a_body() {
    let fixture = Fixture::new("refused");
    let routes = [
        (Method::POST, "/query"),
        (Method::POST, "/query/cancel"),
        (Method::POST, "/indexes"),
        (Method::DELETE, "/indexes"),
        (Method::POST, "/admin/compaction"),
        (Method::POST, "/admin/backup"),
    ];
    let refused = (
        StatusCode::SERVICE_UNAVAILABLE,
        Some((WireErrorCode::ResourceLimit, MESSAGE.to_owned())),
    );
    // No room to begin reading, then room for the body but not for decoding it.
    for free in [0, 10 * 1024] {
        let filler = fixture.leave(free);
        let held = fixture.charged();
        for (method, path) in routes.clone() {
            // Not well formed: that is not looked at before there is room to. A cancel body of up
            // to 4 KiB needs none.
            let request = http(method, path, Body::from("{".repeat(5_000)));
            assert_eq!(
                ask(fixture.router(true), request).await,
                refused,
                "{path} {free}"
            );
            assert_eq!(fixture.charged(), held, "{path} {free}");
        }
        drop(filler);
    }
    let filler = fixture.leave(0);
    for (length, status) in [(4096, StatusCode::BAD_REQUEST), (4097, refused.0)] {
        let short = http(
            Method::POST,
            "/query/cancel",
            Body::from("{".repeat(length)),
        );
        assert_eq!(ask(fixture.router(true), short).await.0, status, "{length}");
    }
    drop(filler);
    let filler = fixture.leave(0);
    let empty = http(Method::POST, "/query", Body::empty());
    assert_eq!(ask(fixture.router(false), empty).await, refused);
    drop(filler);
    // A body over the request limit is still refused as that, and a closed route as closed.
    let filler = fixture.leave(10 * 1024);
    let long = http(Method::POST, "/query", Body::from(vec![b' '; LIMIT + 1]));
    assert_eq!(
        ask(fixture.router(false), long).await.0,
        StatusCode::PAYLOAD_TOO_LARGE
    );
    let closed = http(Method::POST, "/admin/compaction", Body::from("{}"));
    assert_eq!(
        ask(fixture.router(false), closed).await.0,
        StatusCode::FORBIDDEN
    );
    drop(filler);
    let answered = http(Method::POST, "/query", Body::from(query("RETURN 1", "{}")));
    assert_eq!(ask(fixture.router(false), answered).await.0, StatusCode::OK);
    fixture
        .wait_until("released", || fixture.charged() == 0)
        .await;
}

/// A body that arrives as it is fed.
struct Fed(UnboundedReceiver<std::io::Result<Bytes>>);

impl http_body::Body for Fed {
    type Data = Bytes;
    type Error = std::io::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<std::io::Result<Frame<Bytes>>>> {
        self.0
            .poll_recv(cx)
            .map(|data| data.map(|data| data.map(Frame::data)))
    }
}

#[tokio::test]
async fn a_body_is_charged_as_it_grows_and_not_by_the_length_it_announces() {
    let fixture = Fixture::new("growing");
    let (feed, body) = unbounded_channel();
    let mut request = http(Method::POST, "/query", Body::new(Fed(body)));
    request
        .headers_mut()
        .insert(header::CONTENT_LENGTH, LIMIT.into());
    let answer = tokio::spawn(ask(fixture.router(false), request));
    // What has arrived, then exactly what is needed, then twice as much.
    for (sent, charged) in [(100, 100), (20_000, 20_100), (100, 40_200)] {
        feed.send(Ok(Bytes::from(vec![b' '; sent]))).unwrap();
        fixture
            .wait_until("growing", || fixture.charged() == charged)
            .await;
    }
    drop(feed);
    assert_eq!(answer.await.unwrap().0, StatusCode::BAD_REQUEST);
    assert_eq!(fixture.charged(), 0);
}

#[tokio::test]
async fn a_body_that_cannot_be_finished_gives_all_its_room_back() {
    let fixture = Fixture::new("unfinished");
    for end in ["no room to grow", "a read failure", "a disconnect"] {
        let (feed, body) = unbounded_channel();
        let request = http(Method::POST, "/query", Body::new(Fed(body)));
        let answer = tokio::spawn(ask(fixture.router(false), request));
        feed.send(Ok(Bytes::from(vec![b' '; 20_000]))).unwrap();
        fixture
            .wait_until(end, || fixture.charged() == 20_000)
            .await;
        match end {
            "no room to grow" => {
                // Room for the data, and none for the buffer that would take it.
                let filler = fixture.leave(25_000);
                feed.send(Ok(Bytes::from_static(b" "))).unwrap();
                assert_eq!(answer.await.unwrap().0, StatusCode::SERVICE_UNAVAILABLE);
                drop(filler);
            }
            "a read failure" => {
                feed.send(Err(std::io::ErrorKind::ConnectionReset.into()))
                    .unwrap();
                assert_eq!(answer.await.unwrap().0, StatusCode::BAD_REQUEST);
            }
            _ => answer.abort(),
        }
        fixture.wait_until(end, || fixture.charged() == 0).await;
    }
}

#[tokio::test]
async fn a_waiting_write_is_cancelled_when_nothing_is_free() {
    let fixture = Fixture::new("cancelled");
    let gate = fixture.database.handle().storage().begin_write().unwrap();
    let body = query("CREATE (n:N {v: $p})", "{\"p\":\"x\"}");
    let request = http(Method::POST, "/query", Body::from(body));
    let answer = tokio::spawn(ask(fixture.router(false), request));
    let governor = fixture.service.governor();
    fixture
        .wait_until("waiting", || {
            governor.in_use_by(MemoryOwner::WriteWaiter) > 0
        })
        .await;
    let filler = fixture.leave(0);
    let held = fixture.charged();
    let cancel = format!(
        "{{\"format_version\":{},\"handle\":\"{}\"}}",
        WIRE_VERSION.0,
        WireQueryHandle::from_bytes([7; 16]).as_str(),
    );
    let cancel = http(Method::POST, "/query/cancel", Body::from(cancel));
    assert_eq!(ask(fixture.router(false), cancel).await.0, StatusCode::OK);
    assert_eq!(answer.await.unwrap().0, StatusCode::SERVICE_UNAVAILABLE);
    fixture
        .wait_until("released", || fixture.charged() < held)
        .await;
    drop((gate, filler));
}

#[tokio::test]
async fn a_waiting_write_is_charged_for_its_parameters_once() {
    let fixture = Fixture::new("handover");
    let list = vec!["1"; 50_000].join(",");
    let body = query("CREATE (n:N {v: $p})", &format!("{{\"p\":[{list}]}}"));
    let request = decode_query_request(body.as_bytes()).unwrap();
    let expected = request.statement.capacity() + param_bytes(&request.params.unwrap());
    assert!(expected > 50_000 * size_of::<Value>());

    let gate = fixture.database.handle().storage().begin_write().unwrap();
    // The most ever charged is the body with the room to decode it: no charge lies beside that.
    let most = body.len() + decode_memory_bound(body.as_bytes());
    let request = http(Method::POST, "/query", Body::from(body));
    let answer = tokio::spawn(ask(fixture.router(false), request));
    let governor = fixture.service.governor();
    fixture
        .wait_until("waiting", || {
            governor.in_use_by(MemoryOwner::WriteWaiter) > 0
        })
        .await;
    assert_eq!(governor.peak_by(MemoryOwner::Query), most);
    // Neither the body, nor what decoding was given, nor a second charge for the parameters.
    assert_eq!(fixture.charged(), expected);
    drop(gate);
    assert_eq!(answer.await.unwrap().0, StatusCode::OK);
    fixture
        .wait_until("released", || fixture.charged() == 0)
        .await;
}

#[tokio::test]
async fn the_room_of_decoding_becomes_the_parameters_charge() {
    let fixture = Fixture::new("adopted");
    let governor = fixture.service.governor();
    let params = HashMap::from([("p".to_owned(), Value::Str("x".repeat(1_000)))]);
    let expected = param_bytes(&params);
    let room = governor
        .try_reserve(MemoryOwner::Query, 100 * expected)
        .unwrap();
    let decoded = Parameters::decoded(params, room, 0);
    assert_eq!(fixture.charged(), expected);
    // Nothing more is asked for, so a full ceiling does not refuse it.
    let filler = fixture.leave(0);
    let held = fixture.charged();
    let charged = ChargedParams::new(governor, decoded).unwrap();
    assert_eq!(fixture.charged(), held);
    drop(charged);
    assert_eq!(fixture.charged(), held - expected);
    drop(filler);
}

const RUN: &str = "/grax.v1.Grax/Run";

/// A message in its gRPC envelope.
fn envelope(message: &impl prost::Message) -> Vec<u8> {
    let message = message.encode_to_vec();
    let length = u32::try_from(message.len()).unwrap().to_be_bytes();
    [&[0][..], &length, &message].concat()
}

fn run(statement: &str, items: usize) -> proto::RunRequest {
    let list = WireCell::List(vec![WireCell::Int(1); items]);
    proto::RunRequest {
        format_version: WIRE_VERSION.0,
        statement: statement.into(),
        parameters: vec![proto::Parameter {
            name: "p".into(),
            value: Some(proto::wire_cell_to_value(&list)),
        }],
        mode: proto::ExecutionMode::Auto as i32,
        query_handle: Some(proto::QueryHandle {
            value: WireQueryHandle::from_bytes([7; 16]).as_str().to_owned(),
        }),
        requested_deadline: None,
    }
}

/// The answer to a call, its body not yet read.
async fn send(fixture: &Fixture, path: &str, body: Body) -> Response<tonic::body::Body> {
    let adapter = GrpcAdapter::new(Arc::clone(&fixture.service), GrpcConfig::default());
    let request = Request::post(path)
        .header(header::CONTENT_TYPE, "application/grpc")
        .body(body)
        .unwrap();
    adapter.into_service().oneshot(request).await.unwrap()
}

/// The gRPC status a call ends with, from its headers or else its trailers.
async fn call(fixture: &Fixture, path: &str, body: Body) -> (Code, String) {
    let (head, body) = send(fixture, path, body).await.into_parts();
    let status = match tonic::Status::from_header_map(&head.headers) {
        Some(status) => status,
        None => {
            let body = body.collect().await.unwrap();
            tonic::Status::from_header_map(body.trailers().unwrap()).unwrap()
        }
    };
    (status.code(), status.message().to_owned())
}

#[tokio::test]
async fn a_grpc_write_holds_its_parameters_charge_and_nothing_of_decoding_them() {
    let fixture = Arc::new(Fixture::new("grpc-handover"));
    let request = run("CREATE (n:N {v: $p})", 20_000);
    let statement = request.statement.len();
    let message = envelope(&request);
    let length = message.len() - 5;
    let bound = proto::proto_request_memory_bound(proto::ProtoRequest::Run, &message[5..]);
    let params = proto::run_request_values(request.parameters).unwrap();
    let expected = statement + param_bytes(&params);
    let gate = fixture.database.handle().storage().begin_write().unwrap();
    let calling = Arc::clone(&fixture);
    let answer = tokio::spawn(async move { call(&calling, RUN, Body::from(message)).await });
    let governor = fixture.service.governor();
    fixture
        .wait_until("waiting", || {
            governor.in_use_by(MemoryOwner::WriteWaiter) > 0
        })
        .await;
    // The message as received, tonic's copy of it, and what decoding it can take.
    let most = (length + 5) + (length + 16 * 1024) + bound;
    assert_eq!(governor.peak_by(MemoryOwner::Query), most);
    assert_eq!(fixture.charged(), expected);
    drop(gate);
    assert_eq!(answer.await.unwrap().0, Code::Ok);
    fixture
        .wait_until("released", || fixture.charged() == 0)
        .await;
}

// A Run is dispatched when its answer is first read, so until then its parameters are only waiting.
#[tokio::test]
async fn a_grpc_runs_parameters_stay_charged_until_it_is_dispatched() {
    let fixture = Fixture::new("grpc-deferred");
    // The waiting text is counted like the parameters.
    let request = run(&format!("RETURN '{}'", "x".repeat(100_000)), 1_000);
    let body = Body::from(envelope(&request));
    let statement = request.statement.len();
    let params = proto::run_request_values(request.parameters).unwrap();
    let expected = statement + param_bytes(&params);
    let answer = send(&fixture, RUN, body).await;
    assert_eq!(fixture.charged(), expected);
    drop(answer);
    assert_eq!(fixture.charged(), 0);
}

#[tokio::test]
async fn a_grpc_message_is_charged_as_it_arrives_and_not_collected_past_its_end() {
    let fixture = Arc::new(Fixture::new("grpc-arriving"));
    // A header announcing the whole limit, then a little of it.
    let (feed, body) = unbounded_channel();
    let calling = Arc::clone(&fixture);
    let answer = tokio::spawn(async move { call(&calling, RUN, Body::new(Fed(body))).await });
    let header = [&[0][..], &u32::try_from(LIMIT).unwrap().to_be_bytes()].concat();
    for (piece, charged) in [(header, 5), (vec![0; 20_000], 20_005)] {
        feed.send(Ok(Bytes::from(piece))).unwrap();
        fixture
            .wait_until("arriving", || fixture.charged() == charged)
            .await;
    }
    drop(feed);
    let (code, text) = answer.await.unwrap();
    assert_eq!(
        (code, text.as_str()),
        (Code::Internal, "Unexpected EOF decoding stream.")
    );
    assert_eq!(fixture.charged(), 0);
    // What follows the message would not fit, and is not held.
    let filler = fixture.leave(100 * 1024);
    let admin = proto::AdminRequest {
        format_version: WIRE_VERSION.0,
    };
    let body = Body::from([envelope(&admin), vec![0; 1 << 20]].concat());
    let health = call(&fixture, "/grax.v1.Grax/Health", body).await;
    assert_eq!(health.0, Code::Ok);
    drop(filler);
}

#[tokio::test]
async fn a_grpc_call_with_no_room_is_refused_and_a_short_cancel_is_not() {
    let fixture = Fixture::new("grpc-refused");
    // No query has this handle, which only the handler can answer.
    let cancel = proto::CancelRequest {
        format_version: WIRE_VERSION.0,
        handle: run("", 0).query_handle,
        control: None,
    };
    let cancel = envelope(&cancel);
    let path = "/grax.v1.Grax/Cancel";
    let unknown = call(&fixture, path, Body::from(cancel.clone())).await;
    assert_eq!(unknown.0, Code::InvalidArgument);
    let filler = fixture.leave(0);
    let admin = proto::AdminRequest {
        format_version: WIRE_VERSION.0,
    };
    for (path, message) in [
        (RUN, envelope(&run("RETURN 1", 0))),
        ("/grax.v1.Grax/Health", envelope(&admin)),
    ] {
        let answer = call(&fixture, path, Body::from(message)).await;
        assert_eq!(answer.0, Code::ResourceExhausted, "{path}");
    }
    assert_eq!(call(&fixture, path, Body::from(cancel)).await, unknown);
    drop(filler);
}

// Only the header has come, and the sender goes on waiting.
#[tokio::test]
async fn a_compressed_grpc_call_is_answered_by_its_headers_alone() {
    let fixture = Fixture::new("grpc-compressed");
    for (flag, encoding, code) in [
        (1, None, Code::Internal),
        (0, Some("gzip"), Code::Unimplemented),
    ] {
        let (feed, body) = unbounded_channel();
        feed.send(Ok(Bytes::from(vec![flag, 0, 0, 0, 1]))).unwrap();
        let mut request = Request::post(RUN).header(header::CONTENT_TYPE, "application/grpc");
        if let Some(encoding) = encoding {
            request = request.header("grpc-encoding", encoding);
        }
        let request = request.body(Body::new(Fed(body))).unwrap();
        let adapter = GrpcAdapter::new(Arc::clone(&fixture.service), GrpcConfig::default());
        let answer = adapter.into_service().oneshot(request);
        let answer = tokio::time::timeout(Duration::from_secs(20), answer)
            .await
            .expect("answered without the message")
            .unwrap();
        let status = tonic::Status::from_header_map(answer.headers()).unwrap();
        assert_eq!(status.code(), code);
        let accepted = answer.headers().get("grpc-accept-encoding");
        assert_eq!(accepted.is_some(), encoding.is_some());
        assert_eq!(fixture.charged(), 0);
    }
}

// Neither call's stream has ended when the first answer is due.
#[tokio::test]
async fn a_grpc_message_is_handed_over_when_it_is_complete() {
    let fixture = Arc::new(Fixture::new("grpc-complete"));
    let admin = envelope(&proto::AdminRequest {
        format_version: WIRE_VERSION.0,
    });
    let faulty = vec![0, 0, 0, 0, 1, 0];
    for (path, sent, code) in [
        (RUN, faulty, Code::Internal),
        ("/grax.v1.Grax/Health", admin.repeat(2), Code::Ok),
    ] {
        let (feed, body) = unbounded_channel();
        feed.send(Ok(Bytes::from(sent))).unwrap();
        // What tonic has to wait for after a good message.
        let ends = (code == Code::Ok).then_some(feed.clone());
        let calling = Arc::clone(&fixture);
        let answer = tokio::spawn(async move { call(&calling, path, Body::new(Fed(body))).await });
        if let Some(ends) = ends {
            ends.send(Ok(Bytes::from_static(&[0; 100]))).unwrap();
            drop((ends, feed));
            assert_eq!(answer.await.unwrap().0, code);
        } else {
            let answer = tokio::time::timeout(Duration::from_secs(20), answer).await;
            assert_eq!(answer.expect("answered at once").unwrap().0, code);
            drop(feed);
        }
        assert_eq!(fixture.charged(), 0);
    }
}
