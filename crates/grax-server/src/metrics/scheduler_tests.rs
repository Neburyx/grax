//! The scheduler's families: every label, and what is left out without a reading.

use grax::{
    ErrorCode, FailureSubject, SchedulerFailure, SchedulerFailures, SchedulerObservation,
    SchedulerState,
};
use grax_storage::IndexJobId;

use super::scheduler::{write, SchedulerReport};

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
    assert!(!shown.contains("failing_subjects"));
}
