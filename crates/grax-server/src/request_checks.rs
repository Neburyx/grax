//! What every HTTP request must satisfy before it is routed or its body is read, and the headers
//! of every answer to a request that could be parsed.
//!
//! [`layer`] goes on the router after its last route: a route added after it is not checked.
//!
//! A method other than `GET` or `HEAD` needs `Content-Type: application/json`, else 415.

use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use axum::extract::{Request, State};
use axum::http::{header, HeaderMap, HeaderName, HeaderValue, Method};
use axum::middleware::{from_fn_with_state, FromFnLayer, Next};
use axum::response::Response;

use crate::http::{finalize_with_correlation, HttpAdapterError};
use crate::service::ExecutionService;

/// Headers of every answer to a request that could be parsed, refusals included. No cross-origin
/// header is ever sent.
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
    ContentType,
}

impl Rule {
    const COUNT: usize = 1;

    fn name(self) -> &'static str {
        match self {
            Rule::ContentType => "content_type",
        }
    }

    /// What the rule accepts, for the server log.
    fn accepted(self) -> &'static str {
        match self {
            Rule::ContentType => {
                "a method other than GET or HEAD needs Content-Type: application/json"
            }
        }
    }

    fn error(self) -> HttpAdapterError {
        match self {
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

/// The checks as a layer over a router that serves `service`.
pub(crate) fn layer(
    service: &Arc<ExecutionService>,
) -> FromFnLayer<Check, RequestChecks, (State<RequestChecks>, Request)> {
    let checks = RequestChecks {
        service: Arc::clone(service),
        refusals: Arc::default(),
    };
    from_fn_with_state(checks, check as Check)
}

fn check(State(checks): State<RequestChecks>, request: Request, next: Next) -> Checked {
    Box::pin(async move {
        let mut response = match broken_rule(request.method(), request.headers()) {
            Some(rule) => refuse(&checks, rule),
            None => next.run(request).await,
        };
        for (name, value) in ANSWER_HEADERS {
            response
                .headers_mut()
                .insert(name, HeaderValue::from_static(value));
        }
        response
    })
}

fn broken_rule(method: &Method, headers: &HeaderMap) -> Option<Rule> {
    let reads = method == Method::GET || method == Method::HEAD;
    (!reads && !is_json(headers)).then_some(Rule::ContentType)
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
    use axum::body::Body;
    use grax::Database;
    use grax_testkit::{
        OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget,
    };
    use tower::ServiceExt as _;
    use tracing::field::{Field, Visit};
    use tracing::span::{Attributes, Id, Record};
    use tracing::{Event, Metadata, Subscriber};

    use super::*;
    use crate::config::ServerConfig;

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
                let request = Request::post(path).body(Body::empty()).expect("a request");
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
            log.warn(Rule::ContentType, start);
            log.warn(Rule::ContentType, start);
        });

        let lines = lines.0.lock().unwrap();
        assert_eq!(
            *lines,
            [
                "level=WARN;message=requests refused: a method other than GET or HEAD needs \
              Content-Type: application/json;rule=\"content_type\";refused=1;"
            ]
        );
    }
}
