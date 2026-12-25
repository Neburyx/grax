//! The scheduler's families: every label, and what is left out without a reading.

use std::time::{Duration, Instant};

use grax::{
    Database, ErrorCode, FailureSubject, SchedulerConfig, SchedulerFailure, SchedulerFailures,
    SchedulerObservation, SchedulerState, WriteLimits,
};
use grax_core::{LabelId, PropKeyId, PropMap, Value};
use grax_storage::{Database as StorageDatabase, IndexJobId};
use grax_testkit::{TemporaryCleanupAuthority, TemporaryDatabaseTarget};

use super::scheduler::{write, SchedulerReport};
use crate::readiness::ReadinessSnapshot;
use crate::{ExecutionService, ServerConfig};

fn text(
    reading: Option<(SchedulerState, SchedulerObservation)>,
    report: Option<&SchedulerReport>,
) -> String {
    let mut out = String::new();
    write(&mut out, reading, report);
    out
}

fn samples(text: &str) -> Vec<&str> {
    text.lines().filter(|line| !line.starts_with('#')).collect()
}

#[test]
fn every_figure_is_written_from_its_own_source() {
    let ticks = SchedulerObservation {
        consecutive_failures: 3,
        backoff_at_ceiling: true,
    };
    let failure = |id, code| SchedulerFailure {
        subject: FailureSubject::Job(IndexJobId(id)),
        code,
        consecutive: 9,
    };
    let report = SchedulerReport {
        failures: SchedulerFailures {
            entries: vec![
                failure(1, ErrorCode::WriteTooLarge),
                failure(2, ErrorCode::WriteTooLarge),
                failure(3, ErrorCode::Corruption),
                SchedulerFailure {
                    subject: FailureSubject::Pruning,
                    code: ErrorCode::WriteTooLarge,
                    consecutive: 1,
                },
            ],
            truncated: true,
            ended_by: Some(ErrorCode::IoError),
        },
        segments_started: 41,
        idle_waits: 42,
    };
    let shown = text(Some((SchedulerState::Panicked, ticks)), Some(&report));
    assert_eq!(
        samples(&shown),
        [
            "store_scheduler_state{state=\"running\"} 0",
            "store_scheduler_state{state=\"shutdown_requested\"} 0",
            "store_scheduler_state{state=\"stopped\"} 0",
            "store_scheduler_state{state=\"panicked\"} 1",
            "store_scheduler_consecutive_failures 3",
            "store_scheduler_backoff_at_ceiling 1",
            "store_scheduler_segments_started_total 41",
            "store_scheduler_idle_waits_total 42",
            "store_scheduler_failing_subjects{code=\"CORRUPTION\",kind=\"job\"} 1",
            "store_scheduler_failing_subjects{code=\"WRITE_TOO_LARGE\",kind=\"job\"} 2",
            "store_scheduler_failing_subjects{code=\"WRITE_TOO_LARGE\",kind=\"pruning\"} 1",
            "store_scheduler_failures_truncated 1",
            "store_scheduler_tick_ended_by{code=\"IO_ERROR\"} 1",
        ]
    );
}

#[test]
fn what_has_no_reading_is_left_out_and_not_zero() {
    assert_eq!(text(None, None), "");
    let shown = text(Some((SchedulerState::Running, Default::default())), None);
    assert_eq!(samples(&shown).len(), 6, "{shown}");
    assert!(!shown.contains("failing"));
}

/// Waits until `wanted` accepts the service's readiness.
fn readiness_when(
    service: &ExecutionService,
    wanted: impl Fn(&ReadinessSnapshot) -> bool,
) -> ReadinessSnapshot {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let snapshot = service.readiness();
        if wanted(&snapshot) {
            return snapshot;
        }
        assert!(Instant::now() < deadline, "{snapshot:?}");
        std::thread::sleep(Duration::from_millis(10));
    }
}

#[tokio::test]
async fn a_refused_index_build_shows_in_the_figures_of_a_running_service() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("metrics-scheduler").unwrap(),
    );
    let path = authority.path().unwrap();
    let storage = StorageDatabase::create(path).unwrap();
    let label = LabelId(1);
    for _ in 0..8 {
        let props = PropMap::from([(PropKeyId(1), Value::Int(1))]);
        storage.create_node(vec![label], props).unwrap();
    }
    let job = storage.create_index(label, PropKeyId(1)).unwrap();
    storage.close().unwrap();
    // Too few mutations for one segment of the build.
    let limits = WriteLimits {
        max_write_mutations: 1,
        ..WriteLimits::default()
    };
    let storage = StorageDatabase::open_with_limits(path, limits).unwrap();
    let database = Database::from_storage(storage, SchedulerConfig::default()).unwrap();
    let service = ExecutionService::start(database, ServerConfig::default()).unwrap();

    let snapshot = readiness_when(&service, |snapshot| {
        snapshot
            .scheduler
            .is_some_and(|(_, ticks)| ticks.consecutive_failures > 0)
    });
    let report = service.scheduler_report().unwrap();
    assert_eq!(report.failures.entries[0].subject, FailureSubject::Job(job));
    let shown = text(snapshot.scheduler, Some(&report));
    let wanted = "store_scheduler_failing_subjects{code=\"WRITE_TOO_LARGE\",kind=\"job\"} 1";
    assert!(samples(&shown).contains(&wanted), "{shown}");
    // A later failure is another answer.
    let seen = snapshot.scheduler;
    let next = readiness_when(&service, |next| next.scheduler != seen);
    assert!(next.generation > snapshot.generation);

    crate::shutdown(service).await.unwrap();
    authority.checked_cleanup().unwrap();
}
