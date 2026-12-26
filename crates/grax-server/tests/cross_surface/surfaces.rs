//! Every surface that says whether the server should be given work, each read and held equal to one
//! expected answer at one generation.

// Each test binary that takes this in uses a part of it.
#![allow(dead_code)]

use std::collections::BTreeSet;
use std::io::Write;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::body::{to_bytes, Body};
use axum::http::{Request, StatusCode};
use serde_json::{json, Value};
use tower::ServiceExt as _;

use grax::{PressureState, StorageHealthState};
use grax_server::readiness::{ObservedCondition, Readiness, ReadinessSnapshot, Reason};
use grax_server::{router, ExecutionService, GrpcAdapter, GrpcConfig, ServiceState};
use grax_wire::{proto, WIRE_VERSION};

use crate::support;

/// The greatest age of a reading that still counts, as the server has it.
const FRESHNESS: Duration = Duration::from_secs(5);

const STOP_REQUESTED: &str = "store_scheduler_state{state=\"shutdown_requested\"} 1";

/// The answer every surface must give, written out by the test.
#[derive(Clone, Copy, Debug)]
pub struct Expected {
    pub readiness: Readiness,
    /// Most severe first.
    pub reasons: &'static [Reason],
    pub held: &'static [(Reason, ObservedCondition)],
    /// The health that is evaluated, and what the last poll found.
    pub health: StorageHealthState,
    pub observed: StorageHealthState,
    pub pressure: Option<PressureState>,
    pub service: ServiceState,
    /// The scheduler's state, its failed ticks in a row and whether it waits its longest.
    pub scheduler: &'static str,
    pub failures: u64,
    pub at_ceiling: bool,
    /// Whether the store was read within the freshness bound. Once the polls end, it ages.
    pub fresh: bool,
}

/// A running service that is ready, over a sound store and an idle scheduler.
pub const READY: Expected = Expected {
    readiness: Readiness::Ready,
    reasons: &[],
    held: &[],
    health: StorageHealthState::Healthy,
    observed: StorageHealthState::Healthy,
    pressure: Some(PressureState::Normal),
    service: ServiceState::Running,
    scheduler: "running",
    failures: 0,
    at_ceiling: false,
    fresh: true,
};

const READINESS: [(Readiness, &str); 3] = [
    (Readiness::Ready, "ready"),
    (Readiness::Degraded, "degraded"),
    (Readiness::NotReady, "not_ready"),
];

const REASONS: [Reason; 15] = [
    Reason::LifecycleFailed,
    Reason::Stopped,
    Reason::Stopping,
    Reason::Draining,
    Reason::StorageFailed,
    Reason::WriteUnavailable,
    Reason::WriteCheckFailing,
    Reason::ReadCheckFailing,
    Reason::StorageUnknown,
    Reason::Maintenance,
    Reason::WriterStopped,
    Reason::SchedulerStopped,
    Reason::Stalled,
    Reason::MemoryPressure,
    Reason::SchedulerFailing,
];

const HEALTH: [(StorageHealthState, &str); 5] = [
    (StorageHealthState::Healthy, "healthy"),
    (StorageHealthState::Stalled, "stalled"),
    (StorageHealthState::Unknown, "unknown"),
    (StorageHealthState::WriteUnavailable, "write_unavailable"),
    (StorageHealthState::Failed, "failed"),
];

fn readiness_name(readiness: Readiness) -> &'static str {
    let found = READINESS.iter().find(|(value, _)| *value == readiness);
    found.expect("a readiness").1
}

pub fn health_name(health: StorageHealthState) -> &'static str {
    let found = HEALTH.iter().find(|(value, _)| *value == health);
    found.expect("a health state").1
}

fn pressure_name(pressure: Option<PressureState>) -> &'static str {
    match pressure {
        Some(PressureState::Normal) => "clear",
        Some(PressureState::Pressure) => "pressured",
        None => "unknown",
    }
}

fn observed_name(observed: ObservedCondition) -> &'static str {
    match observed {
        ObservedCondition::Absent => "absent",
        ObservedCondition::Unknown => "unknown",
    }
}

fn state_name(state: ServiceState) -> &'static str {
    match state {
        ServiceState::Running => "running",
        ServiceState::Draining => "draining",
        ServiceState::Stopping => "stopping",
        ServiceState::Stopped => "stopped",
        ServiceState::Failed => "failed",
        _ => panic!("a new service state"),
    }
}

fn names(reasons: impl Iterator<Item = Reason>) -> Vec<&'static str> {
    reasons.map(Reason::as_str).collect()
}

/// The process's log. The service writes its lines on a thread of its own.
#[derive(Clone, Default)]
pub struct Log(Arc<Mutex<Vec<u8>>>);

impl Write for Log {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl Log {
    /// Takes the process's log. One test of a binary may call this.
    pub fn take() -> Self {
        let log = Self::default();
        let writer = log.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_ansi(false)
            .with_writer(move || writer.clone())
            .finish();
        tracing::subscriber::set_global_default(subscriber).unwrap();
        log
    }

    pub fn changes(&self) -> Vec<String> {
        let text = String::from_utf8(self.0.lock().unwrap().clone()).unwrap();
        text.lines()
            .filter(|line| line.contains("readiness changed"))
            .map(str::to_owned)
            .collect()
    }
}

/// The value of `name` in a line of the log, without the quotes of a string.
pub fn field<'a>(line: &'a str, name: &str) -> &'a str {
    let (_, rest) = line.split_once(&format!(" {name}=")).expect(name);
    rest.split(' ').next().unwrap_or_default().trim_matches('"')
}

async fn get(service: &Arc<ExecutionService>, path: &str) -> (StatusCode, String) {
    let request = Request::get(path)
        .header("host", "localhost")
        .body(Body::empty())
        .unwrap();
    let response = router(service.clone(), 1_000_000)
        .oneshot(request)
        .await
        .unwrap();
    let status = response.status();
    let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    (status, String::from_utf8(bytes.to_vec()).unwrap())
}

/// The body of a path that must answer with success.
async fn ok(service: &Arc<ExecutionService>, path: &str) -> String {
    let (status, body) = get(service, path).await;
    assert_eq!(status, StatusCode::OK, "{path}: {body}");
    body
}

async fn grpc_health(service: &Arc<ExecutionService>) -> Value {
    let adapter = GrpcAdapter::new(service.clone(), GrpcConfig::default());
    let admin = proto::AdminRequest {
        format_version: WIRE_VERSION.0,
    };
    let outcome = support::grpc::call_message(adapter, "Health", &admin).await;
    assert_eq!(outcome.status, tonic::Code::Ok);
    let health = proto::proto_health_to_wire(&outcome.decode_one::<proto::HealthResponse>())
        .expect("decode the gRPC health message");
    serde_json::to_value(health).unwrap()
}

/// Whether the snapshot is the expected answer. It gives the generation and the times left.
fn is_expected(snapshot: &ReadinessSnapshot, expected: &Expected) -> bool {
    let assessment = &snapshot.evaluation.assessment;
    let held = snapshot.evaluation.held.iter();
    snapshot.lifecycle == expected.service
        && assessment.readiness == expected.readiness
        && assessment.reasons == expected.reasons
        && assessment.health == expected.health
        && held
            .map(|held| (held.reason, held.observed))
            .eq(expected.held.iter().copied())
        && snapshot.last_reading.map(|last| last.health) == Some(expected.observed)
        && snapshot.published_pressure() == expected.pressure
}

fn remaining_ms(snapshot: &ReadinessSnapshot) -> Vec<u64> {
    let held = snapshot.evaluation.held.iter();
    held.map(|held| u64::try_from(held.remaining.as_nanos().div_ceil(1_000_000)).unwrap())
        .collect()
}

/// The holds as a health answer and the readiness document write them.
fn holds(expected: &Expected, snapshot: &ReadinessSnapshot) -> Value {
    expected
        .held
        .iter()
        .zip(remaining_ms(snapshot))
        .map(|((reason, observed), remaining)| {
            json!({
                "reason": reason.as_str(),
                "condition_observed": observed_name(*observed),
                "remaining_ms": remaining,
            })
        })
        .collect()
}

/// Holds `GET /ready` equal to the expected answer: its status and every member.
fn check_ready(status: StatusCode, body: &str, expected: &Expected, snapshot: &ReadinessSnapshot) {
    let wanted = if expected.readiness == Readiness::NotReady {
        StatusCode::SERVICE_UNAVAILABLE
    } else {
        StatusCode::OK
    };
    assert_eq!(status, wanted, "{body}");
    let document: Value = serde_json::from_str(body).unwrap();
    let whole = json!({
        "format_version": WIRE_VERSION.0,
        "readiness": readiness_name(expected.readiness),
        "reasons": names(expected.reasons.iter().copied()),
        "holds": holds(expected, snapshot),
        "generation": snapshot.generation,
    });
    assert_eq!(document, whole);
}

/// Holds a health answer, from either transport, equal to the expected one.
fn check_health(
    transport: &str,
    health: &Value,
    expected: &Expected,
    snapshot: &ReadinessSnapshot,
    background_errors: u64,
) {
    assert_eq!(health["generation"], snapshot.generation, "{transport}");
    let members = [
        ("state", json!(state_name(expected.service))),
        ("readiness", json!(readiness_name(expected.readiness))),
        ("reasons", json!(names(expected.reasons.iter().copied()))),
        ("holds", holds(expected, snapshot)),
        ("memory_pressure", json!(pressure_name(expected.pressure))),
    ];
    for (member, wanted) in members {
        assert_eq!(health[member], wanted, "{transport} {member}: {health}");
    }
    let storage = &health["storage_health"];
    assert_eq!(
        storage["state"],
        health_name(expected.health),
        "{transport}"
    );
    let observed = health_name(expected.observed);
    assert_eq!(storage["observed_state"], observed, "{transport}");
    let errors = &storage["background_errors"];
    assert_eq!(*errors, background_errors, "{transport}");
    let age = storage["observed_age_ms"].as_u64().expect("an age");
    let young = u128::from(age) < FRESHNESS.as_millis();
    assert_eq!(young, expected.fresh, "{transport}: read {age} ms ago");
}

/// The families of `GET /metrics` that are read from the readiness answer.
const FROM_THE_ANSWER: [&str; 9] = [
    "store_readiness",
    "store_service_state",
    "store_memory_pressure{",
    "store_observed_storage_health",
    "store_health_state",
    "store_background_errors",
    "store_scheduler_state",
    "store_scheduler_consecutive_failures",
    "store_scheduler_backoff_at_ceiling",
];

/// Every sample those families must have.
fn samples(
    expected: &Expected,
    snapshot: &ReadinessSnapshot,
    background_errors: u64,
) -> BTreeSet<String> {
    let mut wanted = BTreeSet::new();
    let mut flag = |series: String, set: bool| {
        wanted.insert(format!("{series} {}", u8::from(set)));
    };
    for (value, name) in READINESS {
        let set = value == expected.readiness;
        flag(format!("store_readiness{{state=\"{name}\"}}"), set);
    }
    for reason in REASONS {
        let series = format!("store_readiness_reason{{reason=\"{}\"}}", reason.as_str());
        flag(series, expected.reasons.contains(&reason));
    }
    for state in ["running", "draining", "stopping", "stopped", "failed"] {
        let series = format!("store_service_state{{state=\"{state}\"}}");
        flag(series, state == state_name(expected.service));
    }
    for state in ["clear", "pressured", "unknown"] {
        let series = format!("store_memory_pressure{{state=\"{state}\"}}");
        flag(series, state == pressure_name(expected.pressure));
    }
    for (value, name) in HEALTH {
        let series = format!("store_observed_storage_health{{state=\"{name}\"}}");
        flag(series, value == expected.observed);
        let series = format!("store_health_state{{state=\"{name}\"}}");
        flag(series, value == expected.health);
    }
    for state in ["running", "shutdown_requested", "stopped", "panicked"] {
        let series = format!("store_scheduler_state{{state=\"{state}\"}}");
        flag(series, state == expected.scheduler);
    }
    for (reason, observed) in expected.held {
        for of in ["absent", "unknown"] {
            let series = format!(
                "store_readiness_hold_condition_observed{{condition=\"{}\",observed=\"{of}\"}}",
                reason.as_str()
            );
            flag(series, of == observed_name(*observed));
        }
    }
    for ((reason, _), remaining) in expected.held.iter().zip(remaining_ms(snapshot)) {
        wanted.insert(format!(
            "store_readiness_hold_remaining_seconds{{condition=\"{}\"}} {}.{:03}",
            reason.as_str(),
            remaining / 1000,
            remaining % 1000
        ));
    }
    wanted.insert(format!(
        "store_readiness_generation {}",
        snapshot.generation
    ));
    wanted.insert(format!("store_background_errors {background_errors}"));
    let failures = expected.failures;
    wanted.insert(format!("store_scheduler_consecutive_failures {failures}"));
    let at_ceiling = u8::from(expected.at_ceiling);
    wanted.insert(format!("store_scheduler_backoff_at_ceiling {at_ceiling}"));
    wanted
}

fn check_metrics(
    metrics: &str,
    expected: &Expected,
    snapshot: &ReadinessSnapshot,
    background_errors: u64,
) {
    let generation = format!("store_readiness_generation {}", snapshot.generation);
    assert!(metrics.lines().any(|line| line == generation), "{metrics}");
    let shown: BTreeSet<String> = metrics
        .lines()
        .filter(|line| FROM_THE_ANSWER.iter().any(|name| line.starts_with(name)))
        .map(str::to_owned)
        .collect();
    assert_eq!(shown, samples(expected, snapshot, background_errors));
    let age = metrics
        .lines()
        .find_map(|line| line.strip_prefix("store_sample_age_seconds{group=\"health\"} "))
        .expect("an age of the health figures");
    let young = age.parse::<f64>().unwrap() < FRESHNESS.as_secs_f64();
    assert_eq!(young, expected.fresh, "read {age} s ago");
}

/// Whether the last logged change says what is expected. The generation is not part of this: it also
/// rises with no line.
fn is_told(line: &str, expected: &Expected) -> bool {
    let reasons = names(expected.reasons.iter().copied()).join(",");
    let held = names(expected.held.iter().map(|held| held.0)).join(",");
    field(line, "readiness") == readiness_name(expected.readiness)
        && field(line, "health") == health_name(expected.health)
        && field(line, "reasons") == reasons
        && field(line, "held") == held
}

/// A service that drains with its scheduler already stopped, which is a reason only while it runs,
/// as its last logged line says it.
pub const DRAINING: Expected = Expected {
    readiness: Readiness::NotReady,
    reasons: &[Reason::Draining],
    service: ServiceState::Draining,
    scheduler: "stopped",
    ..READY
};

/// What is left once the polls of a shut-down service have aged: nothing read of the store counts.
pub const fn ended(state: ServiceState, reasons: &'static [Reason]) -> Expected {
    Expected {
        reasons,
        health: StorageHealthState::Unknown,
        pressure: None,
        service: state,
        fresh: false,
        ..DRAINING
    }
}

/// A service that drains once its last poll has aged.
pub const DRAINING_AGED: Expected = ended(
    ServiceState::Draining,
    &[Reason::Draining, Reason::StorageUnknown],
);

/// Whether a line is the one a shutdown writes, with the last poll still fresh or already aged.
fn says_draining(line: &str) -> bool {
    is_told(line, &DRAINING) || is_told(line, &DRAINING_AGED)
}

/// What the generation of the logged change is held to.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Line {
    /// The change is all one poll brought and nothing is held, so nothing has moved since.
    AtTheAnswer,
    /// The answer has risen since without a line, as a hold counts down or a later poll reads more.
    NotAbove,
    /// A shutdown's one line, which says that the service drains.
    Drain,
    /// No line is written after that one, also for the states after draining.
    AfterDrain,
}

/// One service and its log, walked from condition to condition.
pub struct Walk<'a> {
    service: &'a Arc<ExecutionService>,
    log: &'a Log,
    /// The generation at which the condition before was compared.
    last: u64,
    /// The line that said `draining`, once a drain was compared.
    drained: Option<String>,
}

impl<'a> Walk<'a> {
    pub fn new(service: &'a Arc<ExecutionService>, log: &'a Log) -> Self {
        Walk {
            service,
            log,
            last: 0,
            drained: None,
        }
    }

    /// Holds every surface to `expected`, the logged change at the generation of the others.
    pub async fn same(&mut self, expected: Expected) {
        self.all_say(&[expected], Line::AtTheAnswer).await;
    }

    /// Holds every surface to `expected`, the logged change at a generation no higher than the
    /// others'.
    pub async fn not_above(&mut self, expected: Expected) {
        self.all_say(&[expected], Line::NotAbove).await;
    }

    /// Holds every surface to a draining service: each round to `fresh` or `aged`, whichever the
    /// service then gives, as the last poll ages while nothing follows it.
    pub async fn draining(&mut self, fresh: Expected, aged: Expected) {
        self.all_say(&[fresh, aged], Line::Drain).await;
    }

    /// Holds every surface to `expected`, a state after draining, for which no line is written.
    pub async fn after_draining(&mut self, expected: Expected) {
        self.all_say(&[expected], Line::AfterDrain).await;
    }

    /// Waits for one round in which the service gives one of `answers`, the last logged change
    /// says so and the generation is the same before and after every surface was asked; then holds
    /// each surface to that answer. A round that a change cut through compares nothing and is taken
    /// again. The logged change is a later one than the condition before was compared at, except
    /// after draining, where it is still the draining one.
    async fn all_say(&mut self, answers: &[Expected], at: Line) {
        let deadline = Instant::now() + Duration::from_secs(60);
        loop {
            let before = self.service.readiness();
            let found = answers.iter().find(|answer| is_expected(&before, answer));
            let line = self.log.changes().pop();
            if let (Some(expected), Some(line)) = (found, line) {
                let told: u64 = field(&line, "generation").parse().unwrap();
                let said = match (at, &self.drained) {
                    (Line::AfterDrain, Some(drained)) => {
                        assert_eq!(&line, drained, "a line after draining");
                        true
                    }
                    // A line written once the poll had aged says nothing of a fresh answer.
                    (Line::Drain | Line::AfterDrain, _) => {
                        let fresh_over_aged = expected.fresh && is_told(&line, &DRAINING_AGED);
                        says_draining(&line) && !fresh_over_aged && told > self.last
                    }
                    _ => is_told(&line, expected) && told > self.last,
                };
                if said {
                    let health = ok(self.service, "/health").await;
                    let http: Value = serde_json::from_str(&health).unwrap();
                    let grpc = grpc_health(self.service).await;
                    let metrics = ok(self.service, "/metrics").await;
                    let (status, ready) = get(self.service, "/ready").await;
                    // A stop is asked for before it is done, and only the metrics tell the two apart.
                    let stopping = expected.scheduler == "stopped"
                        && metrics.lines().any(|line| line == STOP_REQUESTED);
                    if !stopping && self.service.readiness().generation == before.generation {
                        let errors = before
                            .last_reading
                            .and_then(|last| last.background_errors)
                            .expect("a count of background errors");
                        check_health("HTTP", &http, expected, &before, errors);
                        check_health("gRPC", &grpc, expected, &before, errors);
                        check_metrics(&metrics, expected, &before, errors);
                        check_ready(status, &ready, expected, &before);
                        assert_eq!(field(&line, "engine_identity"), "rocksdb");
                        match at {
                            Line::AtTheAnswer => assert_eq!(told, before.generation, "{line}"),
                            Line::NotAbove | Line::Drain | Line::AfterDrain => {
                                assert!(told <= before.generation, "{line}")
                            }
                        }
                        if at == Line::Drain {
                            self.drained = Some(line);
                        }
                        self.last = before.generation;
                        return;
                    }
                }
            }
            if Instant::now() >= deadline {
                let (_, metrics) = get(self.service, "/metrics").await;
                let scheduler = metrics.lines().find(|line| {
                    line.starts_with("store_scheduler_state{") && line.ends_with(" 1")
                });
                panic!(
                    "after {}: {answers:?}\n{before:?}\n{:?}\n{scheduler:?}",
                    self.last,
                    self.log.changes().last()
                );
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
}
