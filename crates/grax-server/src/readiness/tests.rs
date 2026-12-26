//! The readiness table row by row, and every pair of conditions against the written order.

use grax::{PressureState, SchedulerObservation, SchedulerState, StallSignal, StorageHealthState};

use super::{
    assess, Assessment, Observation, ReadCheckOutcome, Readiness, Reason, StorageReading,
    WriteCheckOutcome,
};
use crate::ServiceState;

fn reading(health: StorageHealthState, stall: StallSignal) -> Option<StorageReading> {
    Some(StorageReading { health, stall })
}

fn healthy() -> Observation {
    Observation {
        lifecycle: ServiceState::Running,
        storage: reading(StorageHealthState::Healthy, StallSignal::Clear),
        write_check: WriteCheckOutcome::Passed,
        read_check: ReadCheckOutcome::Passed,
        maintenance: false,
        scheduler: SchedulerState::Running,
        scheduler_ticks: SchedulerObservation::default(),
        memory_pressure: Some(PressureState::Normal),
    }
}

fn ticks(consecutive_failures: u64, backoff_at_ceiling: bool) -> SchedulerObservation {
    SchedulerObservation {
        consecutive_failures,
        backoff_at_ceiling,
    }
}

/// The part of an observation a condition sets. The pair test does not combine two of one part,
/// since setting the second would undo the first. A store's state and stall signal are one part here
/// and can still differ together; those cases have their own test.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Part {
    Lifecycle,
    Storage,
    WriteCheck,
    ReadCheck,
    Maintenance,
    Scheduler,
    Ticks,
    Pressure,
}

struct Condition {
    name: &'static str,
    part: Part,
    set: fn(&mut Observation),
    reason: Reason,
    health: StorageHealthState,
}

/// Every condition the policy can be shown, most severe first.
fn conditions() -> Vec<Condition> {
    use StorageHealthState as Health;

    fn condition(
        name: &'static str,
        part: Part,
        set: fn(&mut Observation),
        reason: Reason,
        health: Health,
    ) -> Condition {
        Condition {
            name,
            part,
            set,
            reason,
            health,
        }
    }

    vec![
        condition(
            "lifecycle failed",
            Part::Lifecycle,
            |o| o.lifecycle = ServiceState::Failed,
            Reason::LifecycleFailed,
            Health::Healthy,
        ),
        condition(
            "stopped",
            Part::Lifecycle,
            |o| o.lifecycle = ServiceState::Stopped,
            Reason::Stopped,
            Health::Healthy,
        ),
        condition(
            "stopping",
            Part::Lifecycle,
            |o| o.lifecycle = ServiceState::Stopping,
            Reason::Stopping,
            Health::Healthy,
        ),
        condition(
            "draining",
            Part::Lifecycle,
            |o| o.lifecycle = ServiceState::Draining,
            Reason::Draining,
            Health::Healthy,
        ),
        condition(
            "store failed",
            Part::Storage,
            |o| o.storage = reading(Health::Failed, StallSignal::Clear),
            Reason::StorageFailed,
            Health::Failed,
        ),
        condition(
            "writes refused",
            Part::Storage,
            |o| o.storage = reading(Health::WriteUnavailable, StallSignal::Clear),
            Reason::WriteUnavailable,
            Health::WriteUnavailable,
        ),
        condition(
            "write check failed",
            Part::WriteCheck,
            |o| o.write_check = WriteCheckOutcome::Failed,
            Reason::WriteCheckFailing,
            Health::WriteUnavailable,
        ),
        condition(
            "read check failed",
            Part::ReadCheck,
            |o| o.read_check = ReadCheckOutcome::Failed,
            Reason::ReadCheckFailing,
            Health::Unknown,
        ),
        condition(
            "stall unread",
            Part::Storage,
            |o| o.storage = reading(Health::Unknown, StallSignal::Unknown),
            Reason::StorageUnknown,
            Health::Unknown,
        ),
        condition(
            "no reading",
            Part::Storage,
            |o| o.storage = None,
            Reason::StorageUnknown,
            Health::Unknown,
        ),
        condition(
            "maintenance",
            Part::Maintenance,
            |o| o.maintenance = true,
            Reason::Maintenance,
            Health::Healthy,
        ),
        condition(
            "scheduler stopped",
            Part::Scheduler,
            |o| o.scheduler = SchedulerState::Stopped,
            Reason::SchedulerStopped,
            Health::Healthy,
        ),
        condition(
            "scheduler panicked",
            Part::Scheduler,
            |o| o.scheduler = SchedulerState::Panicked,
            Reason::SchedulerStopped,
            Health::Healthy,
        ),
        condition(
            "scheduler shutdown requested",
            Part::Scheduler,
            |o| o.scheduler = SchedulerState::ShutdownRequested,
            Reason::SchedulerStopped,
            Health::Healthy,
        ),
        condition(
            "engine stall",
            Part::Storage,
            |o| o.storage = reading(Health::Stalled, StallSignal::Stalled),
            Reason::Stalled,
            Health::Stalled,
        ),
        condition(
            "write check stalled",
            Part::WriteCheck,
            |o| o.write_check = WriteCheckOutcome::Stalled,
            Reason::Stalled,
            Health::Stalled,
        ),
        condition(
            "memory pressure unread",
            Part::Pressure,
            |o| o.memory_pressure = None,
            Reason::MemoryPressure,
            Health::Healthy,
        ),
        condition(
            "memory pressure",
            Part::Pressure,
            |o| o.memory_pressure = Some(PressureState::Pressure),
            Reason::MemoryPressure,
            Health::Healthy,
        ),
        condition(
            "scheduler failing at the ceiling",
            Part::Ticks,
            |o| o.scheduler_ticks = ticks(3, true),
            Reason::SchedulerFailing,
            Health::Healthy,
        ),
    ]
}

fn expected_readiness(reasons: &[Reason]) -> Readiness {
    match reasons {
        [] => Readiness::Ready,
        [Reason::SchedulerFailing] => Readiness::Degraded,
        _ => Readiness::NotReady,
    }
}

#[test]
fn a_healthy_running_server_is_ready() {
    assert_eq!(
        assess(&healthy()),
        Assessment {
            readiness: Readiness::Ready,
            health: StorageHealthState::Healthy,
            reasons: Vec::new(),
        }
    );
}

#[test]
fn each_condition_alone_gives_its_row() {
    for condition in conditions() {
        let mut observation = healthy();
        (condition.set)(&mut observation);
        assert_eq!(
            assess(&observation),
            Assessment {
                readiness: expected_readiness(&[condition.reason]),
                health: condition.health,
                reasons: vec![condition.reason],
            },
            "{}",
            condition.name
        );
    }
}

#[test]
fn every_pair_of_conditions_lists_both_in_order() {
    let conditions = conditions();
    for (index, first) in conditions.iter().enumerate() {
        for second in &conditions[index + 1..] {
            if first.part == second.part {
                continue;
            }
            let mut observation = healthy();
            (first.set)(&mut observation);
            (second.set)(&mut observation);

            // The table is in order of severity, so `first` leads.
            let mut reasons = vec![first.reason];
            // A scheduler that stops while its service is shutting down is expected to.
            let expected_stop =
                first.part == Part::Lifecycle && second.reason == Reason::SchedulerStopped;
            if second.reason != first.reason && !expected_stop {
                reasons.push(second.reason);
            }

            assert_eq!(
                assess(&observation),
                Assessment {
                    readiness: expected_readiness(&reasons),
                    health: first.health.max(second.health),
                    reasons,
                },
                "{} with {}",
                first.name,
                second.name
            );
        }
    }
}

#[test]
fn all_conditions_of_different_parts_are_listed_together() {
    let mut observation = healthy();
    observation.storage = reading(StorageHealthState::WriteUnavailable, StallSignal::Stalled);
    observation.write_check = WriteCheckOutcome::Failed;
    observation.read_check = ReadCheckOutcome::Failed;
    observation.maintenance = true;
    observation.scheduler = SchedulerState::Panicked;
    observation.scheduler_ticks = ticks(1, true);
    observation.memory_pressure = Some(PressureState::Pressure);
    let assessment = assess(&observation);
    assert_eq!(assessment.health, StorageHealthState::WriteUnavailable);
    assert_eq!(
        assessment.reasons,
        [
            Reason::WriteUnavailable,
            Reason::WriteCheckFailing,
            Reason::ReadCheckFailing,
            Reason::Maintenance,
            Reason::SchedulerStopped,
            Reason::Stalled,
            Reason::MemoryPressure,
            Reason::SchedulerFailing,
        ]
    );
    assert!(assessment.reasons.is_sorted());
}

#[test]
fn a_recorded_failure_hides_neither_a_stall_nor_an_unread_one() {
    use StorageHealthState as Health;

    for (health, stall, reasons) in [
        (
            Health::Failed,
            StallSignal::Stalled,
            [Reason::StorageFailed, Reason::Stalled],
        ),
        (
            Health::Failed,
            StallSignal::Unknown,
            [Reason::StorageFailed, Reason::StorageUnknown],
        ),
        (
            Health::WriteUnavailable,
            StallSignal::Stalled,
            [Reason::WriteUnavailable, Reason::Stalled],
        ),
        (
            Health::WriteUnavailable,
            StallSignal::Unknown,
            [Reason::WriteUnavailable, Reason::StorageUnknown],
        ),
    ] {
        let mut observation = healthy();
        observation.storage = reading(health, stall);
        assert_eq!(
            assess(&observation),
            Assessment {
                readiness: Readiness::NotReady,
                health,
                reasons: reasons.to_vec(),
            },
            "{health:?} with {stall:?}"
        );
    }
}

#[test]
fn a_scheduler_is_failing_only_after_a_failure_and_at_the_ceiling() {
    for observed in [ticks(0, false), ticks(5, false), ticks(0, true)] {
        let mut observation = healthy();
        observation.scheduler_ticks = observed;
        assert_eq!(assess(&observation).readiness, Readiness::Ready);
    }
}

#[test]
fn the_identifiers_are_fixed() {
    // In order of severity.
    let reasons = [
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
    assert!(reasons.is_sorted());
    assert_eq!(
        reasons.map(Reason::as_str),
        [
            "lifecycle_failed",
            "stopped",
            "stopping",
            "draining",
            "storage_failed",
            "write_unavailable",
            "write_check_failing",
            "read_check_failing",
            "storage_unknown",
            "maintenance",
            "writer_stopped",
            "scheduler_stopped",
            "stalled",
            "memory_pressure",
            "scheduler_failing",
        ]
    );
}

/// The `readiness` of the `event=readiness` lines, which operators match on.
#[test]
fn the_lines_name_each_answer_with_one_word() {
    assert_eq!(Readiness::Ready.as_str(), "ready");
    assert_eq!(Readiness::Degraded.as_str(), "degraded");
    assert_eq!(Readiness::NotReady.as_str(), "not_ready");
}
