//! The readiness, lifecycle, pressure and hold figures, against the answer they are read from.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::body::Body;
use axum::http::Request;
use grax::{Database, PressureState, StorageHealthState};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use http_body_util::BodyExt;
use tower::ServiceExt;

use super::catalogue::{Group, Signal, METRICS};
use super::registry::{Reading, Reason as Unread, Registry};
use super::sampler::over_ceiling;
use crate::admin::health_holds_to_wire;
use crate::readiness::{HeldCondition, ObservedCondition, Readiness, ReadinessSnapshot, Reason};
use crate::{router, ExecutionService, ServerConfig, ServiceState};

async fn service(tag: &str) -> (OwnedTemporaryDatabase<Database>, Arc<ExecutionService>) {
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
    let database =
        OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let service =
        ExecutionService::start(database.handle().clone(), ServerConfig::default()).unwrap();
    service.first_observation().await;
    (database, service)
}

/// Every sample line: series to value.
fn lines(text: &str) -> BTreeMap<String, String> {
    text.lines()
        .filter(|line| !line.starts_with('#'))
        .map(|line| {
            let (series, value) = line.rsplit_once(' ').unwrap();
            (series.to_owned(), value.to_owned())
        })
        .collect()
}

fn shown(snapshot: &ReadinessSnapshot) -> BTreeMap<String, String> {
    lines(&Registry::new().render_with(Instant::now(), Some(snapshot)))
}

/// The label values of `family` whose series is 1; every other series of it must be 0.
fn ones(shown: &BTreeMap<String, String>, family: &str) -> Vec<String> {
    let prefix = format!("{family}{{");
    let series = shown.iter().filter(|(name, _)| name.starts_with(&prefix));
    let mut ones = Vec::new();
    let mut count = 0;
    for (name, value) in series {
        count += 1;
        match value.as_str() {
            "1" => ones.push(name.split('"').nth(1).unwrap().to_owned()),
            "0" => {}
            other => panic!("{name} is {other}"),
        }
    }
    assert!(count > 1, "{family}");
    ones
}

#[tokio::test]
async fn each_value_of_the_answer_sets_its_own_series() {
    let (_database, service) = service("readiness-values").await;
    let taken = service.readiness();

    for (value, name) in [
        (Readiness::Ready, "ready"),
        (Readiness::Degraded, "degraded"),
        (Readiness::NotReady, "not_ready"),
    ] {
        let mut snapshot = taken.clone();
        snapshot.evaluation.assessment.readiness = value;
        assert_eq!(ones(&shown(&snapshot), "store_readiness"), [name]);
    }
    for state in [
        ServiceState::Running,
        ServiceState::Draining,
        ServiceState::Stopping,
        ServiceState::Stopped,
        ServiceState::Failed,
    ] {
        let mut snapshot = taken.clone();
        snapshot.lifecycle = state;
        let name = format!("{state:?}").to_lowercase();
        assert_eq!(ones(&shown(&snapshot), "store_service_state"), [name]);
    }
    for metric in METRICS {
        for series in metric.series {
            let Signal::ReasonHolds(reason) = series.signal else {
                continue;
            };
            let mut snapshot = taken.clone();
            snapshot.evaluation.assessment.reasons = vec![reason];
            let found = ones(&shown(&snapshot), "store_readiness_reason");
            assert_eq!(found, [reason.as_str()]);
        }
    }
    for (value, name) in [
        (Some(PressureState::Normal), "clear"),
        (Some(PressureState::Pressure), "pressured"),
        (None, "unknown"),
    ] {
        let mut snapshot = taken.clone();
        snapshot.last_reading.as_mut().unwrap().memory_pressure = value;
        assert_eq!(ones(&shown(&snapshot), "store_memory_pressure"), [name]);
    }
    let mut snapshot = taken.clone();
    snapshot.last_reading.as_mut().unwrap().health = StorageHealthState::Failed;
    snapshot.generation = 41;
    let found = shown(&snapshot);
    assert_eq!(ones(&found, "store_observed_storage_health"), ["failed"]);
    assert_eq!(found["store_readiness_generation"], "41");
    assert!(!found.contains_key("store_sample_age_seconds{group=\"readiness\"}"));
    crate::shutdown(service).await.unwrap();
}

/// Where each reason stands in the series list. A new one does not compile until it has a place.
fn place(reason: Reason) -> usize {
    match reason {
        Reason::LifecycleFailed => 0,
        Reason::Stopped => 1,
        Reason::Stopping => 2,
        Reason::Draining => 3,
        Reason::StorageFailed => 4,
        Reason::WriteUnavailable => 5,
        Reason::WriteCheckFailing => 6,
        Reason::ReadCheckFailing => 7,
        Reason::StorageUnknown => 8,
        Reason::Maintenance => 9,
        Reason::WriterStopped => 10,
        Reason::SchedulerStopped => 11,
        Reason::Stalled => 12,
        Reason::MemoryPressure => 13,
        Reason::SchedulerFailing => 14,
    }
}

#[test]
fn every_reason_has_one_series_in_order_of_severity() {
    let places: Vec<_> = METRICS
        .iter()
        .flat_map(|metric| metric.series)
        .filter_map(|series| match series.signal {
            Signal::ReasonHolds(reason) => Some(place(reason)),
            _ => None,
        })
        .collect();
    assert_eq!(places, (0..15).collect::<Vec<_>>());
}

// A new value of one of these does not compile until it has a place, and then its list is short
// until it has a series.
fn readiness_place(readiness: Readiness) -> usize {
    match readiness {
        Readiness::Ready => 0,
        Readiness::Degraded => 1,
        Readiness::NotReady => 2,
    }
}

fn state_place(state: ServiceState) -> usize {
    match state {
        ServiceState::Running => 0,
        ServiceState::Draining => 1,
        ServiceState::Stopping => 2,
        ServiceState::Stopped => 3,
        ServiceState::Failed => 4,
    }
}

fn observed_place(observed: ObservedCondition) -> usize {
    match observed {
        ObservedCondition::Absent => 0,
        ObservedCondition::Unknown => 1,
    }
}

#[test]
fn every_readiness_state_and_observation_has_one_series() {
    let signals = || {
        METRICS
            .iter()
            .flat_map(|metric| metric.series)
            .map(|series| series.signal)
    };
    let readiness: Vec<_> = signals()
        .filter_map(|signal| match signal {
            Signal::ReadinessIs(value) => Some(readiness_place(value)),
            _ => None,
        })
        .collect();
    assert_eq!(readiness, [0, 1, 2]);
    let states: Vec<_> = signals()
        .filter_map(|signal| match signal {
            Signal::ServiceStateIs(value) => Some(state_place(value)),
            _ => None,
        })
        .collect();
    assert_eq!(states, [0, 1, 2, 3, 4]);
    let observed: Vec<_> = signals()
        .filter_map(|signal| match signal {
            Signal::HoldObserved(_, value) => Some(observed_place(value)),
            _ => None,
        })
        .collect();
    assert_eq!(observed, [0, 1, 0, 1]);
}

/// The hold series the exposition must show for what health answers.
fn as_health_holds(snapshot: &ReadinessSnapshot) -> Vec<String> {
    let mut wanted = Vec::new();
    for hold in health_holds_to_wire(snapshot) {
        let condition = serde_json::to_value(hold.reason).unwrap();
        let condition = condition.as_str().unwrap();
        let observed = serde_json::to_value(hold.condition_observed).unwrap();
        for of in ["absent", "unknown"] {
            let value = u8::from(observed == of);
            wanted.push(format!(
                "store_readiness_hold_condition_observed{{condition=\"{condition}\",\
                 observed=\"{of}\"}} {value}"
            ));
        }
        wanted.push(format!(
            "store_readiness_hold_remaining_seconds{{condition=\"{condition}\"}} {}.{:03}",
            hold.remaining_ms / 1000,
            hold.remaining_ms % 1000
        ));
    }
    wanted.sort();
    wanted
}

fn hold_lines(snapshot: &ReadinessSnapshot) -> Vec<String> {
    shown(snapshot)
        .iter()
        .filter(|(series, _)| series.starts_with("store_readiness_hold"))
        .map(|(series, value)| format!("{series} {value}"))
        .collect()
}

#[tokio::test]
async fn held_conditions_show_as_health_shows_them_and_one_not_held_not_at_all() {
    let (_database, service) = service("readiness-holds").await;
    let mut snapshot = service.readiness();

    let text = Registry::new().render_with(Instant::now(), Some(&snapshot));
    assert!(!text
        .lines()
        .any(|line| !line.starts_with('#') && line.contains("readiness_hold")));

    let held = |reason, observed, micros| HeldCondition {
        reason,
        observed,
        remaining: Duration::from_micros(micros),
    };
    snapshot.evaluation.held = vec![
        held(Reason::Stalled, ObservedCondition::Absent, 9_000_000),
        held(Reason::MemoryPressure, ObservedCondition::Unknown, 1500),
    ];
    let found = hold_lines(&snapshot);
    assert_eq!(found, as_health_holds(&snapshot));
    assert_eq!(found.len(), 6);
    let rounded_up = "store_readiness_hold_remaining_seconds{condition=\"memory_pressure\"} 0.002";
    assert!(found.iter().any(|line| line == rounded_up), "{found:?}");

    snapshot.evaluation.held.remove(0);
    assert_eq!(hold_lines(&snapshot), as_health_holds(&snapshot));
    assert_eq!(hold_lines(&snapshot).len(), 3);
    crate::shutdown(service).await.unwrap();
}

#[tokio::test]
async fn before_a_poll_the_unknown_is_neither_zero_nor_clear() {
    let (_database, service) = service("readiness-unpolled").await;
    let mut snapshot = service.readiness();
    snapshot.last_reading = None;
    let text = Registry::new().render_with(Instant::now(), Some(&snapshot));
    let found = lines(&text);
    assert_eq!(ones(&found, "store_memory_pressure"), ["unknown"]);
    assert!(!found
        .keys()
        .any(|series| series.starts_with("store_observed_storage_health")));
    let missing = "store_metric_unavailable{metric=\"store_observed_storage_health\",\
                   series=\"state=healthy\",reason=\"not_sampled\"}";
    assert_eq!(found[missing], "1");
    crate::shutdown(service).await.unwrap();
}

#[test]
fn resident_memory_is_over_the_ceiling_only_above_it() {
    assert_eq!(over_ceiling(Reading::Value(9), 10), Reading::Value(0));
    assert_eq!(over_ceiling(Reading::Value(10), 10), Reading::Value(0));
    assert_eq!(over_ceiling(Reading::Value(11), 10), Reading::Value(1));
    let unread = Reading::Unavailable(Unread::UnsupportedPlatform);
    assert_eq!(over_ceiling(unread, 10), unread);
}

/// Two answers that differ in readiness and generation, rendered from one registry at once.
#[tokio::test]
async fn one_exposition_holds_one_answer() {
    let (_database, service) = service("readiness-interleaved").await;
    let mut ready = service.readiness();
    ready.generation = 1;
    ready.evaluation.assessment.readiness = Readiness::Ready;
    let mut not_ready = ready.clone();
    not_ready.generation = 2;
    not_ready.evaluation.assessment.readiness = Readiness::NotReady;

    let registry = Registry::new();
    std::thread::scope(|scope| {
        for (snapshot, name) in [(&ready, "ready"), (&not_ready, "not_ready")] {
            let registry = &registry;
            scope.spawn(move || {
                for _ in 0..200 {
                    let text = registry.render_with(Instant::now(), Some(snapshot));
                    let found = lines(&text);
                    assert_eq!(ones(&found, "store_readiness"), [name]);
                    let generation = snapshot.generation.to_string();
                    assert_eq!(found["store_readiness_generation"], generation);
                }
            });
        }
    });
    crate::shutdown(service).await.unwrap();
}

#[tokio::test]
async fn a_scrape_takes_one_answer() {
    let (_database, service) = service("readiness-once").await;
    let before = service.snapshots_asked();
    let request = Request::get("/metrics")
        .header("host", "localhost")
        .body(Body::empty())
        .unwrap();
    let app = router(service.clone(), grax_wire::MIN_RESPONSE_BYTES);
    let response = app.oneshot(request).await.unwrap();
    response.into_body().collect().await.unwrap();
    assert_eq!(service.snapshots_asked(), before + 1);
    crate::shutdown(service).await.unwrap();
}

#[test]
fn the_group_is_named_and_holds_only_the_answer() {
    let readiness = METRICS
        .iter()
        .filter(|metric| metric.group == Group::Readiness);
    assert_eq!(readiness.count(), 8);
    assert_eq!(Group::Readiness.label(), "readiness");
}
