//! What every HTTP request and gRPC call must satisfy before it is routed or its body is read,
//! and the headers of every HTTP answer to a request that could be parsed.
//!
//! [`layer`] goes on the router after its last route: a route added after it is not checked.
//! [`grpc_service`] goes around the service the gRPC listener serves, and applies the first two
//! rules alone.
//!
//! In this order:
//!
//! - the request is addressed to an IP address or to `localhost`, by exactly one `Host` or
//!   `:authority` (the two may both be there if they agree), else 403;
//! - it has no `Origin`, else 403;
//! - a method other than `GET` or `HEAD` needs `Content-Type: application/json`, else 415.
//!
//! gRPC refuses with `NOT_PERMITTED` in its own form, which is `PermissionDenied`.

use std::future::Future;
use std::net::{Ipv4Addr, Ipv6Addr};
use std::pin::Pin;
use std::sync::{Arc, Mutex, PoisonError};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use axum::extract::{Request, State};
use axum::http::{header, HeaderMap, HeaderName, HeaderValue, Method, Uri, Version};
use axum::middleware::{from_fn_with_state, FromFnLayer, Next};
use axum::response::Response;
use grax_core::ErrorCode;
use tonic::codegen::{BoxFuture, Service as TowerService};

use crate::http::{finalize_with_correlation, HttpAdapterError};
use crate::service::ExecutionService;

/// Headers of every answer to a request that could be parsed, refusals included. A `Cache-Control`
/// that the answer already has is kept. No cross-origin header is ever sent.
const ANSWER_HEADERS: [(HeaderName, &str); 3] = [
    (header::CACHE_CONTROL, "no-store"),
    (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
    (
        HeaderName::from_static("cross-origin-resource-policy"),
        "same-origin",
    ),
];

/// The least time between two warnings about one rule.
const WARNING_INTERVAL: Duration = Duration::from_secs(60);

/// A rule a request can be refused by.
#[derive(Clone, Copy)]
enum Rule {
    Host,
    Origin,
    ContentType,
}

impl Rule {
    const COUNT: usize = 3;

    fn name(self) -> &'static str {
        match self {
            Rule::Host => "host",
            Rule::Origin => "origin",
            Rule::ContentType => "content_type",
        }
    }

    /// What the rule accepts, for the server log.
    fn accepted(self) -> &'static str {
        match self {
            Rule::Host => "a request needs exactly one Host, an IP address or localhost",
            Rule::Origin => "a request with an Origin header is not accepted",
            Rule::ContentType => {
                "a method other than GET or HEAD needs Content-Type: application/json"
            }
        }
    }

    fn error(self) -> HttpAdapterError {
        match self {
            Rule::Host | Rule::Origin => HttpAdapterError::Control(ErrorCode::NotPermitted),
            Rule::ContentType => HttpAdapterError::UnsupportedMediaType,
        }
    }
}

#[derive(Clone, Copy, Default)]
struct Window {
    warned_at: Option<Instant>,
    unreported: u64,
}

/// Keeps refusals from filling the log: the first of a rule warns at once, later ones are counted
/// and reported by the next warning, at most one in [`WARNING_INTERVAL`].
#[derive(Default)]
struct RefusalLog([Mutex<Window>; Rule::COUNT]);

impl RefusalLog {
    /// Count one refusal at `now`. `Some` is the number to report: those since the last warning.
    fn count(&self, rule: Rule, now: Instant) -> Option<u64> {
        let mut window = self.0[rule as usize]
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        window.unreported += 1;
        let quiet = window
            .warned_at
            .is_some_and(|at| now.saturating_duration_since(at) < WARNING_INTERVAL);
        if quiet {
            return None;
        }
        window.warned_at = Some(now);
        Some(std::mem::take(&mut window.unreported))
    }

    /// Warn of a refusal at `now`, if one is due. Nothing from the request goes into the line.
    fn warn(&self, rule: Rule, now: Instant) {
        if let Some(refused) = self.count(rule, now) {
            tracing::warn!(
                rule = rule.name(),
                refused,
                "requests refused: {}",
                rule.accepted()
            );
        }
    }
}

#[derive(Clone)]
pub(crate) struct RequestChecks {
    service: Arc<ExecutionService>,
    refusals: Arc<RefusalLog>,
}

type Checked = Pin<Box<dyn Future<Output = Response> + Send>>;
type Check = fn(State<RequestChecks>, Request, Next) -> Checked;

impl RequestChecks {
    fn new(service: &Arc<ExecutionService>) -> Self {
        RequestChecks {
            service: Arc::clone(service),
            refusals: Arc::default(),
        }
    }
}

/// The checks as a layer over a router that serves `service`.
pub(crate) fn layer(
    service: &Arc<ExecutionService>,
) -> FromFnLayer<Check, RequestChecks, (State<RequestChecks>, Request)> {
    from_fn_with_state(RequestChecks::new(service), check as Check)
}

fn check(State(checks): State<RequestChecks>, request: Request, next: Next) -> Checked {
    Box::pin(async move {
        let mut response = match broken_rule(&request) {
            Some(rule) => refuse(&checks, rule),
            None => next.run(request).await,
        };
        protect(response.headers_mut());
        response
    })
}

/// Put [`ANSWER_HEADERS`] on an answer.
fn protect(headers: &mut HeaderMap) {
    for (name, value) in ANSWER_HEADERS {
        let value = HeaderValue::from_static(value);
        if name == header::CACHE_CONTROL {
            headers.entry(name).or_insert(value);
        } else {
            headers.insert(name, value);
        }
    }
}

/// The first rule `request` breaks, if any.
fn broken_rule(request: &Request) -> Option<Rule> {
    let reads = request.method() == Method::GET || request.method() == Method::HEAD;
    broken_sender_rule(request)
        .or_else(|| (!reads && !is_json(request.headers())).then_some(Rule::ContentType))
}

/// The first rule about where `request` comes from and whom it names that it breaks, if any.
fn broken_sender_rule<B>(request: &axum::http::Request<B>) -> Option<Rule> {
    let headers = request.headers();
    if !is_addressed_here(request.version(), request.uri(), headers) {
        Some(Rule::Host)
    } else if !is_origin_accepted(headers) {
        Some(Rule::Origin)
    } else {
        None
    }
}

/// A gRPC service that is called only for a call the checks accept.
#[derive(Clone)]
pub(crate) struct CheckedCalls<S> {
    checks: RequestChecks,
    inner: S,
}

/// `inner`, a gRPC service over `service`, behind the checks.
pub(crate) fn grpc_service<S>(service: &Arc<ExecutionService>, inner: S) -> CheckedCalls<S> {
    CheckedCalls {
        checks: RequestChecks::new(service),
        inner,
    }
}

impl<S, B> TowerService<axum::http::Request<B>> for CheckedCalls<S>
where
    S: TowerService<axum::http::Request<B>, Response = axum::http::Response<tonic::body::Body>>,
    S::Error: Send + 'static,
    S::Future: Send + 'static,
{
    type Response = S::Response;
    type Error = S::Error;
    type Future = BoxFuture<S::Response, S::Error>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), S::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, request: axum::http::Request<B>) -> Self::Future {
        let Some(rule) = broken_sender_rule(&request) else {
            return Box::pin(self.inner.call(request));
        };
        let start = Instant::now();
        self.checks.refusals.warn(rule, start);
        let request_id = self.checks.service.next_request_id();
        let refused = crate::grpc::not_permitted_response(&request_id, request.uri().path(), start);
        Box::pin(std::future::ready(Ok(refused)))
    }
}

/// Whether the request names this server in a way it accepts. HTTP/1 needs a `Host`; HTTP/2 names
/// the server in `:authority`, which the URI holds, or in `Host`.
fn is_addressed_here(version: Version, uri: &Uri, headers: &HeaderMap) -> bool {
    let mut values = headers.get_all(header::HOST).iter();
    let host = match (values.next(), values.next()) {
        (None, _) => None,
        (Some(value), None) => match value.to_str() {
            Ok(value) => Some(value),
            Err(_) => return false,
        },
        (Some(_), Some(_)) => return false,
    };
    let target = uri.authority().map(|authority| authority.as_str());
    match (host, target) {
        (Some(host), None) => is_accepted_authority(host),
        (Some(host), Some(target)) => {
            host.eq_ignore_ascii_case(target) && is_accepted_authority(host)
        }
        (None, Some(target)) => version == Version::HTTP_2 && is_accepted_authority(target),
        (None, None) => false,
    }
}

/// Whether `authority`, a host with or without a port, has an accepted host: an IP address or an
/// accepted name. The port is not checked, as a port mapping changes it.
fn is_accepted_authority(authority: &str) -> bool {
    let is_port =
        |port: &str| port.bytes().all(|byte| byte.is_ascii_digit()) && port.parse::<u16>().is_ok();
    if let Some(bracketed) = authority.strip_prefix('[') {
        return bracketed.split_once(']').is_some_and(|(address, rest)| {
            address.parse::<Ipv6Addr>().is_ok()
                && (rest.is_empty() || rest.strip_prefix(':').is_some_and(is_port))
        });
    }
    let (host, port) = match authority.split_once(':') {
        Some((host, port)) => (host, Some(port)),
        None => (authority, None),
    };
    port.is_none_or(is_port) && (host.parse::<Ipv4Addr>().is_ok() || is_accepted_name(host))
}

/// The names accepted besides IP addresses. A list of further names would be checked here.
fn is_accepted_name(name: &str) -> bool {
    name.strip_suffix('.')
        .unwrap_or(name)
        .eq_ignore_ascii_case("localhost")
}

/// A web page must not change anything or read an answer, and a browser names the page in `Origin`
/// on a request that could. The origin of a console the server itself serves would be accepted
/// here.
fn is_origin_accepted(headers: &HeaderMap) -> bool {
    !headers.contains_key(header::ORIGIN)
}

/// Whether there is exactly one `Content-Type` and its media type, parameters aside, is JSON.
fn is_json(headers: &HeaderMap) -> bool {
    let mut values = headers.get_all(header::CONTENT_TYPE).iter();
    let (Some(value), None) = (values.next(), values.next()) else {
        return false;
    };
    value.to_str().is_ok_and(|value| {
        let media_type = value.split(';').next().unwrap_or_default();
        media_type.trim().eq_ignore_ascii_case("application/json")
    })
}

/// The ordinary error answer and access line, and a warning if one is due.
fn refuse(checks: &RequestChecks, rule: Rule) -> Response {
    let start = Instant::now();
    checks.refusals.warn(rule, start);
    finalize_with_correlation(
        &checks.service.next_request_id(),
        "request check",
        "none",
        start,
        Err(rule.error()),
    )
}

#[cfg(test)]
mod tests {
    use axum::body::{to_bytes, Body};
    use axum::Router;
    use grax::Database;
    use grax_core::CancellationToken;
    use grax_testkit::{
        OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget,
    };
    use grax_wire::{
        decode_index_list, to_json, WireCancelRequest, WireControlMetadata, WireExecutionMode,
        WireFramingPreference, WireIndexState, WireQueryHandle, WireRequest, WIRE_VERSION,
    };
    use tower::ServiceExt as _;
    use tracing::field::{Field, Visit};
    use tracing::span::{Attributes, Id, Record};
    use tracing::{Event, Metadata, Subscriber};

    use super::*;
    use crate::config::ServerConfig;
    use crate::lifecycle::ShutdownResult;
    use crate::query_registry::QueryHandle;

    /// One in-process request with the header lines given besides its JSON type: status and body.
    async fn send(
        router: &Router,
        method: &str,
        path: &str,
        headers: &[(&str, &str)],
        body: &str,
    ) -> (u16, String) {
        let mut request = Request::builder()
            .method(method)
            .uri(path)
            .header("content-type", "application/json");
        for (name, value) in headers {
            request = request.header(*name, *value);
        }
        let request = request
            .body(Body::from(body.to_owned()))
            .expect("a request");
        let response = router.clone().oneshot(request).await.expect("an answer");
        let status = response.status().as_u16();
        let body = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("its body");
        (status, String::from_utf8(body.to_vec()).expect("text"))
    }

    /// Every route that can write or stop work, with a request the server would carry out.
    #[test]
    fn a_request_that_is_not_permitted_registers_and_changes_nothing() {
        let cleanup = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("request-checks-writes").expect("reserve"),
        );
        let db = OwnedTemporaryDatabase::create(&cleanup, |path| Database::create(path))
            .expect("create database");
        let service = ExecutionService::start(db.handle().clone(), ServerConfig::default())
            .expect("service starts");
        let router = crate::router(service.clone(), 1_000_000);
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime");

        let handle = |byte| WireQueryHandle::from_bytes([byte; 16]);
        let index = |property: &str| {
            format!(
                r#"{{"label":"Written","property":"{property}","format_version":{}}}"#,
                WIRE_VERSION.0
            )
        };
        let query = to_json(&WireRequest {
            query_handle: handle(2),
            requested_deadline: None,
            statement: "CREATE (:Written)".into(),
            params: Default::default(),
            mode: WireExecutionMode::Auto,
            framing: WireFramingPreference::Json,
            format_version: WIRE_VERSION,
        })
        .expect("encode");
        let cancel = to_json(&WireCancelRequest {
            format_version: WIRE_VERSION,
            handle: handle(1),
            control: WireControlMetadata::default(),
        })
        .expect("encode");
        let (created, dropped) = (index("created"), index("dropped"));
        let writes = [
            ("POST", "/query", query.as_str(), 200),
            ("POST", "/query/cancel", cancel.as_str(), 200),
            ("POST", "/indexes", created.as_str(), 202),
            ("DELETE", "/indexes", dropped.as_str(), 202),
        ];
        let not_permitted: [&[(&str, &str)]; 4] = [
            &[],
            &[("host", "evil.example")],
            &[("host", "localhost"), ("host", "localhost")],
            &[("host", "localhost"), ("origin", "null")],
        ];
        let local = [("host", "localhost")];

        runtime.block_on(async {
            // An index to drop and a running query to cancel.
            let (status, body) = send(&router, "POST", "/indexes", &local, &dropped).await;
            assert_eq!(status, 202, "{body}");
            // Built before it is listed below, so that only a request could change the listing.
            let deadline = Instant::now() + Duration::from_secs(30);
            loop {
                let (_, listed) = send(&router, "GET", "/indexes", &local, "").await;
                let listed = decode_index_list(listed.as_bytes()).expect("an index list");
                if listed.indexes[0].state == WireIndexState::Online {
                    break;
                }
                assert!(Instant::now() < deadline, "the index was not built");
                std::thread::sleep(Duration::from_millis(5));
            }
            let running = CancellationToken::new();
            let registration = service
                .register_query(QueryHandle::from_wire(handle(1)), running.clone())
                .expect("register");
            let indexes = send(&router, "GET", "/indexes", &local, "").await;
            let nodes = db.handle().storage().node_count().expect("count");
            // The index build above is retained; the registered query is the one active.
            let counts = service.query_registry_counts_for_test();
            assert_eq!(counts.0, 1);
            let retained = service.retained_query_handles_for_test();

            for headers in not_permitted {
                for (method, path, body, _) in writes {
                    let (status, answer) = send(&router, method, path, headers, body).await;
                    assert_eq!(status, 403, "{method} {path} {headers:?}: {answer}");
                    assert!(answer.contains("\"code\":\"NOT_PERMITTED\""), "{answer}");
                }
            }

            assert_eq!(service.query_registry_counts_for_test(), counts);
            assert_eq!(service.retained_query_handles_for_test(), retained);
            assert!(!running.is_cancelled());
            assert_eq!(db.handle().storage().node_count().expect("count"), nodes);
            assert_eq!(send(&router, "GET", "/indexes", &local, "").await, indexes);

            // The same requests, permitted, do each of those things.
            for (method, path, body, expected) in writes {
                let (status, answer) = send(&router, method, path, &local, body).await;
                assert_eq!(status, expected, "{method} {path}: {answer}");
            }
            assert!(running.is_cancelled());
            assert_eq!(
                db.handle().storage().node_count().expect("count"),
                nodes + 1
            );
            assert_ne!(send(&router, "GET", "/indexes", &local, "").await, indexes);
            drop(registration);
        });
        drop(router);
        assert_eq!(service.shutdown(), ShutdownResult::Stopped);
        drop(service);
        db.close().expect("close database");
    }

    #[test]
    fn an_answer_keeps_its_own_cache_control_and_gets_the_other_headers() {
        let all = |headers: &HeaderMap| {
            ANSWER_HEADERS.map(|(name, _)| headers.get(name).cloned().expect("a header"))
        };

        let mut headers = HeaderMap::new();
        protect(&mut headers);
        assert_eq!(all(&headers), ["no-store", "nosniff", "same-origin"]);

        let mut headers = HeaderMap::new();
        for (name, _) in ANSWER_HEADERS {
            headers.insert(name, HeaderValue::from_static("max-age=60"));
        }
        protect(&mut headers);
        assert_eq!(all(&headers), ["max-age=60", "nosniff", "same-origin"]);
    }

    #[test]
    fn refusals_through_the_router_are_counted_in_one_place() {
        let cleanup = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("request-checks").expect("reserve"),
        );
        let db = OwnedTemporaryDatabase::create(&cleanup, |path| Database::create(path))
            .expect("create database");
        let service = ExecutionService::start(db.handle().clone(), ServerConfig::default())
            .expect("service starts");
        let router = crate::router(service, 1_000_000);
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("runtime");

        let lines = Lines::default();
        tracing::subscriber::with_default(lines.clone(), || {
            for path in ["/query", "/indexes", "/nothing"] {
                let request = Request::post(path)
                    .header("host", "localhost")
                    .body(Body::empty())
                    .expect("a request");
                let answer = runtime.block_on(router.clone().oneshot(request));
                assert_eq!(answer.expect("an answer").status(), 415, "{path}");
            }
        });

        let lines = lines.0.lock().unwrap();
        let warned = lines.iter().filter(|line| line.starts_with("level=WARN;"));
        assert_eq!(warned.count(), 1, "{lines:?}");
        drop(router);
        drop(runtime);
        db.close().expect("close database");
    }

    #[test]
    fn the_first_refusal_warns_and_later_ones_are_counted_into_one_a_minute() {
        let log = RefusalLog::default();
        let start = Instant::now();
        let count = |after: u64| log.count(Rule::ContentType, start + Duration::from_secs(after));

        assert_eq!(count(0), Some(1));
        assert_eq!(count(1), None);
        assert_eq!(count(59), None);
        assert_eq!(count(60), Some(3));
        assert_eq!(count(119), None);
        assert_eq!(count(500), Some(2));
        assert_eq!(count(560), Some(1));
    }

    /// Every field of every event, rendered.
    #[derive(Clone, Default)]
    struct Lines(Arc<Mutex<Vec<String>>>);

    struct Line(String);

    impl Visit for Line {
        fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
            self.0.push_str(&format!("{}={value:?};", field.name()));
        }
    }

    impl Subscriber for Lines {
        fn enabled(&self, _: &Metadata<'_>) -> bool {
            true
        }
        fn new_span(&self, _: &Attributes<'_>) -> Id {
            Id::from_u64(1)
        }
        fn record(&self, _: &Id, _: &Record<'_>) {}
        fn record_follows_from(&self, _: &Id, _: &Id) {}
        fn event(&self, event: &Event<'_>) {
            let mut line = Line(format!("level={};", event.metadata().level()));
            event.record(&mut line);
            self.0.lock().unwrap().push(line.0);
        }
        fn enter(&self, _: &Id) {}
        fn exit(&self, _: &Id) {}
    }

    #[test]
    fn a_warning_names_the_rule_and_what_it_accepts() {
        let lines = Lines::default();
        let log = RefusalLog::default();
        let start = Instant::now();
        tracing::subscriber::with_default(lines.clone(), || {
            for rule in [Rule::Host, Rule::Origin, Rule::ContentType] {
                log.warn(rule, start);
                log.warn(rule, start);
            }
        });

        let lines = lines.0.lock().unwrap();
        assert_eq!(
            *lines,
            [
                "level=WARN;message=requests refused: a request needs exactly one Host, an IP \
              address or localhost;rule=\"host\";refused=1;",
                "level=WARN;message=requests refused: a request with an Origin header is not \
              accepted;rule=\"origin\";refused=1;",
                "level=WARN;message=requests refused: a method other than GET or HEAD needs \
              Content-Type: application/json;rule=\"content_type\";refused=1;"
            ]
        );
    }
}
